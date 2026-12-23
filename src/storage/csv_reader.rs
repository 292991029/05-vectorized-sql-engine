use crate::error::{EngineError, Result};
use crate::storage::schema::{ColumnDef, Schema};
use crate::types::{
    ColumnVector, DataChunk, FlatData, IntervalValue, LogicalType, StringBuffer, VECTOR_SIZE,
    ValidityMask, parse_date32, parse_decimal_str, rescale_decimal,
};
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

const CSV_BUF_CAPACITY: usize = 4 * 1024 * 1024;
const INFER_SAMPLE_ROWS: usize = 1000;

/// Whole and fractional widths may reach their maxima on different rows.
#[derive(Clone, Default)]
struct DecimalWidths {
    whole: usize,
    scale: usize,
    required_scale: usize,
}

impl DecimalWidths {
    fn observe(&mut self, text: &str) {
        let text = text.trim_start_matches(['-', '+']);
        let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
        self.whole = self.whole.max(whole.trim_start_matches('0').len());
        self.scale = self.scale.max(fraction.len());
        self.required_scale = self.required_scale.max(fraction.trim_end_matches('0').len());
    }
}

#[derive(Debug, Clone, Copy)]
pub struct CsvOptions {
    pub delimiter: u8,
    pub has_header: bool,
}

impl Default for CsvOptions {
    fn default() -> Self {
        Self {
            delimiter: b',',
            has_header: true,
        }
    }
}

#[derive(Debug, Clone)]
pub struct CsvTableSource {
    pub path: PathBuf,
    pub schema: Schema,
    pub has_header: bool,
    pub delimiter: u8,
    pub estimated_rows: Option<u64>,
}

impl CsvTableSource {
    pub fn open(path: impl Into<PathBuf>) -> Result<Self> {
        Self::open_with_options(path, CsvOptions::default())
    }

    pub fn open_with_options(path: impl Into<PathBuf>, opts: CsvOptions) -> Result<Self> {
        let path = path.into();
        let meta = std::fs::metadata(&path)?;
        let file_size = meta.len();
        let file = File::open(&path)?;
        let mut reader = BufReader::with_capacity(CSV_BUF_CAPACITY, file);
        let delimiter = opts.delimiter;

        let mut line_buf = String::new();
        let first_bytes = read_csv_record(&mut reader, &mut line_buf)?;
        if first_bytes == 0 {
            return Err(EngineError::StorageError(format!(
                "CSV file '{}' is empty",
                path.display()
            )));
        }
        // Strip leading UTF-8 BOM (common in Excel-exported CSV/TSV files).
        if let Some(stripped) = line_buf.strip_prefix('\u{FEFF}') {
            let owned = stripped.to_string();
            line_buf = owned;
        }

        let first_fields = parse_csv_fields_with_quote_flags(&line_buf, delimiter)?;
        let num_cols = first_fields.len();
        let headers: Vec<String> = if opts.has_header {
            first_fields.iter().map(|(s, _)| s.clone()).collect()
        } else {
            (0..num_cols).map(|i| format!("col_{i}")).collect()
        };
        let header_bytes = if opts.has_header { first_bytes } else { 0 };
        let mut inferred: Vec<Option<LogicalType>> = vec![None; num_cols];
        let mut widths = vec![DecimalWidths::default(); num_cols];
        let mut sample_rows: u64 = 0;
        let mut sample_bytes: u64 = 0;

        if !opts.has_header {
            sample_bytes += first_bytes as u64;
            for (i, (field, quoted)) in first_fields.iter().enumerate().take(num_cols) {
                let cell_ty = if *quoted && field.trim().is_empty() && !field.is_empty() {
                    LogicalType::Utf8
                } else {
                    let trimmed = field.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let ty = infer_cell_type(trimmed);
                    if matches!(ty, LogicalType::Int64 | LogicalType::Decimal64 { .. }) {
                        widths[i].observe(trimmed);
                    }
                    ty
                };
                inferred[i] = Some(cell_ty);
            }
            sample_rows += 1;
        }

        while sample_rows < INFER_SAMPLE_ROWS as u64 {
            let n = read_csv_record(&mut reader, &mut line_buf)?;
            if n == 0 {
                break;
            }
            sample_bytes += n as u64;
            let fields = parse_csv_fields_with_quote_flags(&line_buf, delimiter)?;
            for (i, (field, quoted)) in fields.iter().enumerate().take(num_cols) {
                let cell_ty = if *quoted && field.trim().is_empty() && !field.is_empty() {
                    LogicalType::Utf8
                } else {
                    let trimmed = field.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let ty = infer_cell_type(trimmed);
                    if matches!(ty, LogicalType::Int64 | LogicalType::Decimal64 { .. }) {
                        widths[i].observe(trimmed);
                    }
                    ty
                };
                inferred[i] = Some(match &inferred[i] {
                    None => cell_ty,
                    Some(prev) => widen_inferred_type(prev, &cell_ty),
                });
            }
            sample_rows += 1;
        }

        // Arithmetic and even LIMIT depend on the scale before execution begins.
        // Continue from the sample boundary only for files with decimal columns.
        let mut decimals: Vec<_> = inferred
            .iter()
            .enumerate()
            .filter_map(|(i, ty)| matches!(ty, Some(LogicalType::Decimal64 { .. })).then_some(i))
            .collect();
        if !decimals.is_empty() {
            while read_csv_record(&mut reader, &mut line_buf)? != 0 {
                let fields = parse_csv_fields(&line_buf, delimiter)?;
                let mut idx = 0;
                while idx < decimals.len() {
                    let i = decimals[idx];
                    if let Some(field) = fields.get(i) {
                        let text = field.trim();
                        if !text.is_empty() {
                            let cell_ty = infer_cell_type(text);
                            match cell_ty {
                                LogicalType::Int64 | LogicalType::Decimal64 { .. } => {
                                    widths[i].observe(text);
                                }
                                _ if is_decimal_shaped(text) => {
                                    parse_decimal_str(text).map_err(|e| {
                                        EngineError::StorageError(format!(
                                            "CSV '{}' col '{}': {e}",
                                            path.display(),
                                            headers[i]
                                        ))
                                    })?;
                                }
                                other => {
                                    inferred[i] = Some(match &inferred[i] {
                                        Some(prev) => widen_inferred_type(prev, &other),
                                        None => other,
                                    });
                                    decimals.swap_remove(idx);
                                    continue;
                                }
                            }
                        }
                    }
                    idx += 1;
                }
                if decimals.is_empty() {
                    break;
                }
            }
            for i in decimals {
                let width = &widths[i];
                if width.whole + width.required_scale > 18 {
                    return Err(EngineError::StorageError(format!(
                        "CSV '{}' col '{}': decimal overflow, need {} whole and {} fractional digits",
                        path.display(), headers[i], width.whole, width.required_scale
                    )));
                }
                // Preserve the largest declared scale unless dropping trailing
                // zeros is necessary to fit all whole digits in Decimal64.
                if let Some(LogicalType::Decimal64 { precision, scale }) = &mut inferred[i] {
                    *scale = width.scale.min(18 - width.whole) as u8;
                    *precision = (*precision).max(width.whole as u8 + *scale);
                }
            }
        }

        let columns = headers
            .into_iter()
            .enumerate()
            .map(|(i, name)| {
                let ty = inferred[i].clone().unwrap_or(LogicalType::Utf8);
                ColumnDef::new(name.trim().to_string(), ty, true)
            })
            .collect();

        let estimated_rows = if sample_rows > 0 && sample_bytes > 0 {
            let data_bytes = file_size.saturating_sub(header_bytes as u64);
            let avg = (sample_bytes as f64) / (sample_rows as f64);
            Some(((data_bytes as f64) / avg).round() as u64)
        } else {
            Some(0)
        };

        Ok(Self {
            path,
            schema: Schema::new(columns),
            has_header: opts.has_header,
            delimiter,
            estimated_rows,
        })
    }

    /// Opens a CSV with an explicit schema, completely bypassing sample inference
    /// and the full-file decimal scale rescan.
    pub fn open_with_schema(
        path: impl Into<PathBuf>,
        schema: Schema,
        has_header: bool,
    ) -> Result<Self> {
        Self::open_with_schema_and_options(
            path,
            schema,
            CsvOptions {
                delimiter: b',',
                has_header,
            },
        )
    }

    pub fn open_with_schema_and_options(
        path: impl Into<PathBuf>,
        schema: Schema,
        opts: CsvOptions,
    ) -> Result<Self> {
        let path = path.into();
        let meta = std::fs::metadata(&path)?;
        let file_size = meta.len();
        let estimated_rows = Some((file_size / 32).max(1));
        Ok(Self {
            path,
            schema,
            has_header: opts.has_header,
            delimiter: opts.delimiter,
            estimated_rows,
        })
    }

    pub fn file_size(&self) -> Result<u64> {
        Ok(std::fs::metadata(&self.path)?.len())
    }

    /// Computes disjoint, quote-aware record-aligned byte ranges `[start, end)` for parallel CSV scan.
    ///
    /// Tracks RFC-4180 `in_quotes` state from byte 0 so embedded newlines inside quoted fields
    /// (e.g. `"line1\nline2"`) are NEVER split across worker threads.
    pub fn plan_safe_byte_ranges(&self, num_chunks: usize) -> Result<Vec<(u64, u64)>> {
        let file_size = self.file_size()?;
        if file_size == 0 || num_chunks == 0 {
            return Ok(Vec::new());
        }
        let mut file = File::open(&self.path)?;
        let mut buf = vec![0_u8; 1024 * 1024];
        let mut offset = 0_u64;
        let mut in_quotes = false;
        let mut data_start = if self.has_header { None } else { Some(0_u64) };
        let mut splits: Vec<u64> = Vec::with_capacity(num_chunks + 1);
        let mut targets: Vec<u64> = Vec::new();
        let mut next_target = 0usize;

        let init_targets = |ds: u64, fs: u64, nc: usize| -> Vec<u64> {
            let data_len = fs.saturating_sub(ds);
            if nc <= 1 || data_len == 0 {
                return Vec::new();
            }
            (1..nc)
                .map(|k| ds + (data_len * (k as u64)) / (nc as u64))
                .collect()
        };
        if let Some(ds) = data_start {
            splits.push(ds);
            targets = init_targets(ds, file_size, num_chunks);
        }

        loop {
            let n = file.read(&mut buf)?;
            if n == 0 {
                break;
            }
            for &b in &buf[..n] {
                offset += 1;
                if b == b'"' {
                    in_quotes = !in_quotes;
                } else if b == b'\n' && !in_quotes {
                    if data_start.is_none() {
                        data_start = Some(offset);
                        splits.push(offset);
                        targets = init_targets(offset, file_size, num_chunks);
                    } else {
                        while next_target < targets.len() && offset >= targets[next_target] {
                            if splits.last().copied() != Some(offset) && offset < file_size {
                                splits.push(offset);
                            }
                            next_target += 1;
                        }
                    }
                }
            }
        }

        let Some(ds) = data_start else {
            // File had only a header line with no trailing newline.
            return Ok(Vec::new());
        };
        if ds >= file_size {
            return Ok(Vec::new());
        }
        if splits.last().copied() != Some(file_size) {
            splits.push(file_size);
        }

        let mut ranges = Vec::with_capacity(splits.len().saturating_sub(1));
        for pair in splits.windows(2) {
            if pair[0] < pair[1] {
                ranges.push((pair[0], pair[1]));
            }
        }
        Ok(ranges)
    }

    pub fn scan(&self, projection: Option<Vec<usize>>) -> Result<CsvBatchReader> {
        CsvBatchReader::new(self, projection)
    }

    /// Scans records whose starting byte offset lies within `[start_byte, end_byte)`.
    /// Used by parallel CSV Morsel workers.
    pub fn scan_byte_range(
        &self,
        start_byte: u64,
        end_byte: u64,
        projection: Option<Vec<usize>>,
    ) -> Result<CsvBatchReader> {
        CsvBatchReader::new_byte_range(self, start_byte, end_byte, projection)
    }
}

pub struct CsvBatchReader {
    reader: BufReader<File>,
    delimiter: u8,
    projected_indices: Vec<usize>,
    projected_schema: Schema,
    line_buf: String,
    pos: u64,
    end_byte: Option<u64>,
    eof: bool,
    strip_bom_first: bool,
    path_display: String,
}

impl CsvBatchReader {
    pub fn new(source: &CsvTableSource, projection: Option<Vec<usize>>) -> Result<Self> {
        let projected_indices = projection.unwrap_or_else(|| (0..source.schema.len()).collect());
        let projected_schema = source.schema.project(&projected_indices)?;

        let file = File::open(&source.path)?;
        let mut reader = BufReader::with_capacity(CSV_BUF_CAPACITY, file);
        let mut line_buf = String::new();
        let mut pos = 0_u64;
        if source.has_header {
            pos += read_csv_record(&mut reader, &mut line_buf)? as u64;
        }

        Ok(Self {
            reader,
            delimiter: source.delimiter,
            projected_indices,
            projected_schema,
            line_buf,
            pos,
            end_byte: None,
            eof: false,
            strip_bom_first: !source.has_header,
            path_display: source.path.display().to_string(),
        })
    }

    /// Creates a reader over an exact, quote-aware record-aligned byte range `[start_byte, end_byte)`
    /// produced by `CsvTableSource::plan_safe_byte_ranges`.
    pub fn new_byte_range(
        source: &CsvTableSource,
        start_byte: u64,
        end_byte: u64,
        projection: Option<Vec<usize>>,
    ) -> Result<Self> {
        let projected_indices = projection.unwrap_or_else(|| (0..source.schema.len()).collect());
        let projected_schema = source.schema.project(&projected_indices)?;

        let mut file = File::open(&source.path)?;
        file.seek(SeekFrom::Start(start_byte))?;
        let reader = BufReader::with_capacity(CSV_BUF_CAPACITY, file);
        let eof = start_byte >= end_byte;
        Ok(Self {
            reader,
            delimiter: source.delimiter,
            projected_indices,
            projected_schema,
            line_buf: String::new(),
            pos: start_byte,
            end_byte: Some(end_byte),
            eof,
            strip_bom_first: start_byte == 0 && !source.has_header,
            path_display: source.path.display().to_string(),
        })
    }

    pub fn schema(&self) -> &Schema {
        &self.projected_schema
    }

    pub fn next_chunk(&mut self) -> Result<Option<DataChunk>> {
        if self.eof {
            return Ok(None);
        }

        let mut builders: Vec<ColBuilder> = self
            .projected_schema
            .columns
            .iter()
            .map(|c| ColBuilder::new(c.data_type.clone()))
            .collect();

        let mut row_count = 0usize;
        while row_count < VECTOR_SIZE {
            let (skipped, rec_bytes) =
                read_csv_record_with_offset(&mut self.reader, &mut self.line_buf)?;
            if rec_bytes == 0 {
                self.eof = true;
                break;
            }
            let record_start = self.pos + skipped as u64;
            self.pos += (skipped + rec_bytes) as u64;
            if let Some(end) = self.end_byte
                && record_start >= end
            {
                self.eof = true;
                break;
            }
            if self.strip_bom_first {
                self.strip_bom_first = false;
                if let Some(stripped) = self.line_buf.strip_prefix('\u{FEFF}') {
                    let owned = stripped.to_string();
                    self.line_buf = owned;
                }
            }
            let fields = parse_csv_fields_with_quote_flags(&self.line_buf, self.delimiter)?;
            for (out_idx, &src_idx) in self.projected_indices.iter().enumerate() {
                let (raw, quoted) = fields
                    .get(src_idx)
                    .map(|(s, q)| (s.as_str(), *q))
                    .unwrap_or(("", false));
                let val = if quoted { raw } else { raw.trim() };
                builders[out_idx]
                    .push_str(val, quoted, row_count)
                    .map_err(|e| {
                        EngineError::StorageError(format!(
                            "CSV '{}' col '{}' row {}: {e}",
                            self.path_display, self.projected_schema.columns[out_idx].name, row_count
                        ))
                    })?;
            }
            row_count += 1;
        }

        if row_count == 0 {
            return Ok(None);
        }

        let cols = builders.into_iter().map(|b| b.finish(row_count)).collect();
        Ok(Some(DataChunk::new(cols, row_count)?))
    }
}

enum ColBuilder {
    Bool(Vec<u8>, ValidityMask),
    Int32(Vec<i32>, ValidityMask),
    Int64(Vec<i64>, ValidityMask),
    Float64(Vec<f64>, ValidityMask),
    Decimal64(Vec<i64>, u8, u8, ValidityMask),
    Date32(Vec<i32>, ValidityMask),
    Interval(Vec<IntervalValue>, ValidityMask),
    Utf8(StringBuffer, ValidityMask),
    Null(usize),
}

impl ColBuilder {
    fn new(ty: LogicalType) -> Self {
        match ty {
            LogicalType::Boolean => Self::Bool(Vec::with_capacity(VECTOR_SIZE), ValidityMask::all_valid()),
            LogicalType::Int32 => Self::Int32(Vec::with_capacity(VECTOR_SIZE), ValidityMask::all_valid()),
            LogicalType::Int64 => Self::Int64(Vec::with_capacity(VECTOR_SIZE), ValidityMask::all_valid()),
            LogicalType::Float64 => Self::Float64(Vec::with_capacity(VECTOR_SIZE), ValidityMask::all_valid()),
            LogicalType::Decimal64 { precision, scale } => Self::Decimal64(
                Vec::with_capacity(VECTOR_SIZE),
                precision,
                scale,
                ValidityMask::all_valid(),
            ),
            LogicalType::Decimal128 { precision, scale } => Self::Decimal64(
                Vec::with_capacity(VECTOR_SIZE),
                precision,
                scale,
                ValidityMask::all_valid(),
            ),
            LogicalType::Date32 => Self::Date32(Vec::with_capacity(VECTOR_SIZE), ValidityMask::all_valid()),
            LogicalType::Interval => {
                Self::Interval(Vec::with_capacity(VECTOR_SIZE), ValidityMask::all_valid())
            }
            LogicalType::Utf8 => Self::Utf8(
                StringBuffer::with_capacity(VECTOR_SIZE, VECTOR_SIZE * 8),
                ValidityMask::all_valid(),
            ),
            LogicalType::Null => Self::Null(0),
        }
    }

    fn push_str(&mut self, s: &str, quoted: bool, row_idx: usize) -> Result<()> {
        let trimmed = s.trim();
        let is_null = trimmed.is_empty();
        match self {
            Self::Bool(v, m) => {
                if is_null {
                    v.push(0);
                    m.set_null(row_idx);
                } else {
                    match trimmed.to_ascii_lowercase().as_str() {
                        "true" | "t" | "1" | "yes" => v.push(1),
                        "false" | "f" | "0" | "no" => v.push(0),
                        _ => {
                            return Err(EngineError::TypeError(format!(
                                "invalid boolean '{trimmed}'"
                            )));
                        }
                    }
                }
            }
            Self::Int32(v, m) => {
                if is_null {
                    v.push(0);
                    m.set_null(row_idx);
                } else {
                    let parsed = trimmed
                        .parse::<i32>()
                        .map_err(|_| EngineError::TypeError(format!("invalid INT32 '{trimmed}'")))?;
                    v.push(parsed);
                }
            }
            Self::Int64(v, m) => {
                if is_null {
                    v.push(0);
                    m.set_null(row_idx);
                } else {
                    let parsed = trimmed
                        .parse::<i64>()
                        .map_err(|_| EngineError::TypeError(format!("invalid INT64 '{trimmed}'")))?;
                    v.push(parsed);
                }
            }
            Self::Float64(v, m) => {
                if is_null {
                    v.push(0.0);
                    m.set_null(row_idx);
                } else {
                    let parsed = trimmed
                        .parse::<f64>()
                        .map_err(|_| EngineError::TypeError(format!("invalid FLOAT64 '{trimmed}'")))?;
                    v.push(parsed);
                }
            }
            Self::Decimal64(v, _p, target_scale, m) => {
                if is_null {
                    v.push(0);
                    m.set_null(row_idx);
                } else {
                    let (raw, _prec, fs) = parse_decimal_str(trimmed)?;
                    // Reject a stale or manually supplied schema rather than
                    // silently rounding input that changed after registration.
                    if fs > *target_scale && raw % 10_i64.pow(u32::from(fs - *target_scale)) != 0 {
                        return Err(EngineError::StorageError(format!(
                            "decimal '{trimmed}' would lose precision at scale {target_scale}"
                        )));
                    }
                    let scaled = rescale_decimal(raw, fs, *target_scale)?;
                    v.push(scaled);
                }
            }
            Self::Date32(v, m) => {
                if is_null {
                    v.push(0);
                    m.set_null(row_idx);
                } else {
                    v.push(parse_date32(trimmed)?);
                }
            }
            Self::Interval(v, m) => {
                if is_null {
                    v.push(IntervalValue::from_days(0));
                    m.set_null(row_idx);
                } else {
                    return Err(EngineError::TypeError(format!(
                        "cannot parse CSV interval '{trimmed}'"
                    )));
                }
            }
            Self::Utf8(buf, m) => {
                if s.is_empty() && !quoted {
                    buf.push_empty();
                    m.set_null(row_idx);
                } else {
                    buf.push(s);
                }
            }
            Self::Null(n) => {
                *n += 1;
            }
        }
        Ok(())
    }

    fn finish(self, len: usize) -> ColumnVector {
        match self {
            Self::Bool(v, mut m) => {
                m.compact(len);
                ColumnVector::flat(LogicalType::Boolean, FlatData::Bool(v), m)
            }
            Self::Int32(v, mut m) => {
                m.compact(len);
                ColumnVector::flat(LogicalType::Int32, FlatData::Int32(v), m)
            }
            Self::Int64(v, mut m) => {
                m.compact(len);
                ColumnVector::flat(LogicalType::Int64, FlatData::Int64(v), m)
            }
            Self::Float64(v, mut m) => {
                m.compact(len);
                ColumnVector::flat(LogicalType::Float64, FlatData::Float64(v), m)
            }
            Self::Decimal64(v, precision, scale, mut m) => {
                m.compact(len);
                ColumnVector::flat(
                    LogicalType::Decimal64 { precision, scale },
                    FlatData::Decimal64(v),
                    m,
                )
            }
            Self::Date32(v, mut m) => {
                m.compact(len);
                ColumnVector::flat(LogicalType::Date32, FlatData::Date32(v), m)
            }
            Self::Interval(v, mut m) => {
                m.compact(len);
                ColumnVector::flat(LogicalType::Interval, FlatData::Interval(v), m)
            }
            Self::Utf8(buf, mut m) => {
                m.compact(len);
                ColumnVector::flat(LogicalType::Utf8, FlatData::Utf8(buf), m)
            }
            Self::Null(n) => ColumnVector::flat(LogicalType::Null, FlatData::Null(n), ValidityMask::all_valid()),
        }
    }
}

/// Reads a single logical CSV record handling `\n`, `\r\n`, and quoted embedded newlines.
/// Returns total bytes read including any skipped blank lines (`0` on EOF).
fn read_csv_record(reader: &mut BufReader<File>, out: &mut String) -> Result<usize> {
    let (skipped, rec_bytes) = read_csv_record_with_offset(reader, out)?;
    Ok(if rec_bytes == 0 {
        0
    } else {
        skipped + rec_bytes
    })
}

/// Returns `(skipped_blank_bytes, record_bytes)`. When EOF is reached, `record_bytes == 0`.
fn read_csv_record_with_offset(
    reader: &mut BufReader<File>,
    out: &mut String,
) -> Result<(usize, usize)> {
    let mut skipped_bytes = 0usize;
    loop {
        out.clear();
        let mut total_bytes = 0usize;
        let mut in_quotes = false;
        loop {
            let mut chunk = String::new();
            let n = reader.read_line(&mut chunk)?;
            if n == 0 {
                break;
            }
            total_bytes += n;
            for &b in chunk.as_bytes() {
                if b == b'"' {
                    in_quotes = !in_quotes;
                }
            }
            out.push_str(&chunk);
            if !in_quotes {
                break;
            }
        }

        // Trim trailing line terminator(s).
        while out.ends_with('\n') || out.ends_with('\r') {
            out.pop();
        }

        if total_bytes == 0 {
            return Ok((skipped_bytes, 0));
        }
        // Skip blank lines while preserving exact cumulative byte offset.
        if out.is_empty() && !in_quotes {
            skipped_bytes += total_bytes;
            continue;
        }
        return Ok((skipped_bytes, total_bytes));
    }
}

/// Parses RFC-4180 CSV fields supporting double-quoted values and `""` escaped quotes.
pub fn parse_csv_fields(line: &str, delimiter: u8) -> Result<Vec<String>> {
    Ok(parse_csv_fields_with_quote_flags(line, delimiter)?
        .into_iter()
        .map(|(s, _)| s)
        .collect())
}

fn parse_csv_fields_with_quote_flags(line: &str, delimiter: u8) -> Result<Vec<(String, bool)>> {
    let bytes = line.as_bytes();
    let mut fields = Vec::new();
    let mut i = 0usize;
    let len = bytes.len();

    loop {
        if i < len && bytes[i] == b'"' {
            // Quoted field
            i += 1;
            let mut val = String::new();
            let mut closed = false;
            while i < len {
                if bytes[i] == b'"' {
                    if i + 1 < len && bytes[i + 1] == b'"' {
                        val.push('"');
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else {
                    let ch = line[i..].chars().next().ok_or_else(|| {
                        EngineError::StorageError("invalid UTF-8 in CSV field".to_string())
                    })?;
                    val.push(ch);
                    i += ch.len_utf8();
                }
            }
            if !closed {
                return Err(EngineError::StorageError(format!(
                    "unterminated quoted CSV field in line: {line}"
                )));
            }
            fields.push((val, true));
            while i < len && bytes[i] != delimiter && matches!(bytes[i], b' ' | b'\t') {
                i += 1;
            }
            if i < len && bytes[i] == delimiter {
                i += 1;
                if i == len {
                    fields.push((String::new(), false));
                    break;
                }
            } else if i < len {
                return Err(EngineError::StorageError(format!(
                    "unexpected characters after closing quote in CSV line: {line}"
                )));
            } else {
                break;
            }
        } else {
            let start = i;
            while i < len && bytes[i] != delimiter {
                i += 1;
            }
            fields.push((line[start..i].to_string(), false));
            if i < len && bytes[i] == delimiter {
                i += 1;
                if i == len {
                    fields.push((String::new(), false));
                    break;
                }
            } else {
                break;
            }
        }
    }

    Ok(fields)
}

fn is_decimal_shaped(s: &str) -> bool {
    let rest = s.strip_prefix(['-', '+']).unwrap_or(s);
    if rest.is_empty() {
        return false;
    }
    let mut dots = 0usize;
    let mut digits = 0usize;
    for b in rest.bytes() {
        if b.is_ascii_digit() {
            digits += 1;
        } else if b == b'.' {
            dots += 1;
            if dots > 1 {
                return false;
            }
        } else {
            return false;
        }
    }
    digits > 0
}

fn infer_cell_type(s: &str) -> LogicalType {
    match s.to_ascii_lowercase().as_str() {
        "true" | "false" => return LogicalType::Boolean,
        _ => {}
    }
    if s.parse::<i64>().is_ok() {
        return LogicalType::Int64;
    }
    if s.contains('.')
        && let Ok((_v, p, sc)) = parse_decimal_str(s)
    {
        return LogicalType::Decimal64 {
            precision: p,
            scale: sc,
        };
    }
    if (s.contains('e') || s.contains('E')) && s.parse::<f64>().is_ok() {
        return LogicalType::Float64;
    }
    if s.len() == 10 && parse_date32(s).is_ok() {
        return LogicalType::Date32;
    }
    LogicalType::Utf8
}

fn widen_inferred_type(a: &LogicalType, b: &LogicalType) -> LogicalType {
    if a == b {
        return a.clone();
    }
    match (a, b) {
        (LogicalType::Utf8, _) | (_, LogicalType::Utf8) => LogicalType::Utf8,
        (LogicalType::Int64, LogicalType::Decimal64 { precision, scale })
        | (LogicalType::Decimal64 { precision, scale }, LogicalType::Int64) => {
            LogicalType::Decimal64 {
                precision: (*precision).max(15).min(18),
                scale: *scale,
            }
        }
        (
            LogicalType::Decimal64 {
                precision: p1,
                scale: s1,
            },
            LogicalType::Decimal64 {
                precision: p2,
                scale: s2,
            },
        ) => {
            let scale = (*s1).max(*s2);
            let int1 = p1.saturating_sub(*s1);
            let int2 = p2.saturating_sub(*s2);
            let precision = int1.max(int2).saturating_add(scale).min(18);
            LogicalType::Decimal64 { precision, scale }
        }
        (LogicalType::Float64, LogicalType::Int64 | LogicalType::Decimal64 { .. })
        | (LogicalType::Int64 | LogicalType::Decimal64 { .. }, LogicalType::Float64) => {
            LogicalType::Float64
        }
        _ => LogicalType::Utf8,
    }
}

/// Parses an explicit schema spec like `"id:int64,price:decimal(15,2),dt:date,name:varchar"`.
pub fn parse_schema_spec(spec: &str) -> Result<Schema> {
    let mut columns = Vec::new();
    let mut chars = spec.trim();
    while !chars.is_empty() {
        // Split at top-level comma (ignore comma inside decimal(p,s))
        let mut depth = 0usize;
        let mut split_at = chars.len();
        for (idx, b) in chars.bytes().enumerate() {
            match b {
                b'(' => depth += 1,
                b')' => depth = depth.saturating_sub(1),
                b',' if depth == 0 => {
                    split_at = idx;
                    break;
                }
                _ => {}
            }
        }
        let item = chars[..split_at].trim();
        chars = if split_at < chars.len() {
            chars[split_at + 1..].trim()
        } else {
            ""
        };
        if item.is_empty() {
            continue;
        }
        let (name, ty_str) = item.split_once(':').ok_or_else(|| {
            EngineError::StorageError(format!(
                "invalid schema item '{item}', expected <name>:<type>"
            ))
        })?;
        let name = name.trim();
        let ty = parse_schema_type(ty_str.trim())?;
        columns.push(ColumnDef::new(name.to_string(), ty, true));
    }
    if columns.is_empty() {
        return Err(EngineError::StorageError("empty schema specification".to_string()));
    }
    Ok(Schema::new(columns))
}

fn parse_schema_type(s: &str) -> Result<LogicalType> {
    let lower = s.to_ascii_lowercase();
    if let Some(inner) = lower
        .strip_prefix("decimal(")
        .or_else(|| lower.strip_prefix("numeric("))
        .and_then(|r| r.strip_suffix(')'))
    {
        let (p_str, s_str) = inner.split_once(',').unwrap_or((inner, "0"));
        let p = p_str.trim().parse::<u8>().map_err(|_| {
            EngineError::StorageError(format!("invalid decimal precision in '{s}'"))
        })?;
        let sc = s_str.trim().parse::<u8>().map_err(|_| {
            EngineError::StorageError(format!("invalid decimal scale in '{s}'"))
        })?;
        if p == 0 || p > 18 || sc > p {
            return Err(EngineError::StorageError(format!(
                "DECIMAL({p},{sc}) out of supported Decimal64 bounds (1 <= p <= 18, s <= p)"
            )));
        }
        return Ok(LogicalType::Decimal64 {
            precision: p,
            scale: sc,
        });
    }
    match lower.as_str() {
        "bool" | "boolean" => Ok(LogicalType::Boolean),
        "int" | "int32" | "integer" => Ok(LogicalType::Int32),
        "bigint" | "int64" | "long" => Ok(LogicalType::Int64),
        "float" | "float64" | "double" => Ok(LogicalType::Float64),
        "date" | "date32" => Ok(LogicalType::Date32),
        "varchar" | "text" | "string" | "utf8" => Ok(LogicalType::Utf8),
        _ => Err(EngineError::StorageError(format!(
            "unsupported type '{s}' in schema specification"
        ))),
    }
}

/// Convenience helper returning the filename stem as a default table name.
pub fn default_table_name(path: &Path) -> String {
    path.file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("table")
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ScalarValue;
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[test]
    fn test_csv_crlf_quotes_nulls_and_inference() {
        let mut tmp = NamedTempFile::new().unwrap();
        write!(
            tmp,
            "id,price,dt,note,flag\r\n\
             1,12.50,1994-01-01,\"hello, \"\"world\"\"\",true\r\n\
             2,,1995-03-15,,false\r\n\
             3,100,1996-02-29,plain,true\r\n"
        )
        .unwrap();

        let source = CsvTableSource::open(tmp.path()).unwrap();
        assert_eq!(source.schema.columns[0].data_type, LogicalType::Int64);
        assert_eq!(
            source.schema.columns[1].data_type,
            LogicalType::Decimal64 {
                precision: 15,
                scale: 2
            }
        );
        assert_eq!(source.schema.columns[2].data_type, LogicalType::Date32);
        assert_eq!(source.schema.columns[3].data_type, LogicalType::Utf8);
        assert_eq!(source.schema.columns[4].data_type, LogicalType::Boolean);

        // Read with projection [0, 3]
        let mut reader = source.scan(Some(vec![0, 3])).unwrap();
        let chunk = reader.next_chunk().unwrap().unwrap();
        assert_eq!(chunk.len(), 3);
        assert_eq!(chunk.value_at(0, 0), ScalarValue::Int64(1));
        assert_eq!(chunk.value_at(1, 0), ScalarValue::Utf8("hello, \"world\"".to_string()));
        assert_eq!(chunk.value_at(1, 1), ScalarValue::Null);
        assert_eq!(chunk.value_at(1, 2), ScalarValue::Utf8("plain".to_string()));
        assert!(reader.next_chunk().unwrap().is_none());
    }

    #[test]
    fn test_csv_multi_batch() {
        let mut tmp = NamedTempFile::new().unwrap();
        writeln!(tmp, "x,y").unwrap();
        for i in 0..2500 {
            writeln!(tmp, "{i},row_{i}").unwrap();
        }
        let source = CsvTableSource::open(tmp.path()).unwrap();
        let mut reader = source.scan(None).unwrap();
        let c1 = reader.next_chunk().unwrap().unwrap();
        let c2 = reader.next_chunk().unwrap().unwrap();
        assert_eq!(c1.len(), VECTOR_SIZE);
        assert_eq!(c2.len(), 2500 - VECTOR_SIZE);
        assert_eq!(c2.value_at(0, 0), ScalarValue::Int64(VECTOR_SIZE as i64));
        assert!(reader.next_chunk().unwrap().is_none());
    }
}
