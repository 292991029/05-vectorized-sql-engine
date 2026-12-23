use crate::error::{EngineError, Result};
use crate::storage::schema::{ColumnDef, Schema};
use crate::storage::stats::{RowGroupPruningDecision, TableFilter, evaluate_min_max};
use crate::types::{
    ColumnVector, DataChunk, FlatData, LogicalType, ScalarValue, StringBuffer, VECTOR_SIZE,
    ValidityMask,
};
use parquet::basic::{ConvertedType, LogicalType as ParquetLogicalType, Type as PhysicalType};
use parquet::column::reader::ColumnReader;
use parquet::data_type::{ByteArray, FixedLenByteArray};
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::file::statistics::Statistics;
use parquet::schema::types::ColumnDescriptor;
use std::fs::File;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct ParquetTableSource {
    pub path: PathBuf,
    pub schema: Schema,
    pub num_rows: u64,
    pub num_row_groups: usize,
}

impl ParquetTableSource {
    pub fn open(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        let file = File::open(&path)?;
        let reader = SerializedFileReader::new(file)
            .map_err(|e| EngineError::StorageError(format!("parquet open '{}': {e}", path.display())))?;
        let meta = reader.metadata().file_metadata();
        let schema_descr = meta.schema_descr();

        let mut cols = Vec::with_capacity(schema_descr.num_columns());
        for i in 0..schema_descr.num_columns() {
            let desc = schema_descr.column(i);
            if desc.max_rep_level() > 0 {
                return Err(EngineError::StorageError(format!(
                    "repeated/nested Parquet column '{}' is not supported (max_rep_level={})",
                    desc.name(),
                    desc.max_rep_level()
                )));
            }
            let logical_type = parquet_to_logical_type(&desc)?;
            let nullable = desc.max_def_level() > 0;
            cols.push(ColumnDef::new(desc.name().to_string(), logical_type, nullable));
        }

        Ok(Self {
            path,
            schema: Schema::new(cols),
            num_rows: meta.num_rows().max(0) as u64,
            num_row_groups: reader.num_row_groups(),
        })
    }

    pub fn scan(
        &self,
        projection: Option<Vec<usize>>,
        filters: Vec<TableFilter>,
    ) -> Result<ParquetBatchReader> {
        ParquetBatchReader::new(self, projection, filters)
    }

    /// Evaluates RowGroup Min/Max pruning once and returns `(active_rg_indices, total, pruned)`.
    pub fn plan_row_groups(&self, filters: &[TableFilter]) -> Result<(Vec<usize>, u64, u64)> {
        let file = File::open(&self.path)?;
        let reader = SerializedFileReader::new(file).map_err(|e| {
            EngineError::StorageError(format!("parquet open '{}': {e}", self.path.display()))
        })?;
        let total = reader.num_row_groups();
        let mut active = Vec::with_capacity(total);
        let mut pruned = 0_u64;
        for rg_idx in 0..total {
            let rg_meta = reader.metadata().row_group(rg_idx);
            if should_prune_row_group_with(rg_meta, filters) {
                pruned += 1;
            } else if rg_meta.num_rows() > 0 {
                active.push(rg_idx);
            }
        }
        Ok((active, total as u64, pruned))
    }

    /// Creates a reader restricted to an explicit list of RowGroup indices (used by Morsel workers).
    pub fn scan_row_groups(
        &self,
        projection: Option<Vec<usize>>,
        row_groups: Vec<usize>,
    ) -> Result<ParquetBatchReader> {
        ParquetBatchReader::new_with_row_groups(self, projection, row_groups)
    }
}

pub struct ParquetBatchReader {
    reader: SerializedFileReader<File>,
    projected_indices: Vec<usize>,
    projected_schema: Schema,
    filters: Vec<TableFilter>,
    explicit_rgs: Option<Vec<usize>>,
    next_rg: usize,
    total_rgs: usize,
    active_readers: Vec<ColumnReader>,
    active_max_defs: Vec<i16>,
    rg_rows_remaining: usize,
    pub row_groups_total: u64,
    pub row_groups_pruned: u64,
}

impl ParquetBatchReader {
    pub fn new(
        source: &ParquetTableSource,
        projection: Option<Vec<usize>>,
        filters: Vec<TableFilter>,
    ) -> Result<Self> {
        let projected_indices = projection.unwrap_or_else(|| (0..source.schema.len()).collect());
        let projected_schema = source.schema.project(&projected_indices)?;
        let file = File::open(&source.path)?;
        let reader = SerializedFileReader::new(file).map_err(|e| {
            EngineError::StorageError(format!("parquet open '{}': {e}", source.path.display()))
        })?;
        let total_rgs = reader.num_row_groups();

        Ok(Self {
            reader,
            projected_indices,
            projected_schema,
            filters,
            explicit_rgs: None,
            next_rg: 0,
            total_rgs,
            active_readers: Vec::new(),
            active_max_defs: Vec::new(),
            rg_rows_remaining: 0,
            row_groups_total: total_rgs as u64,
            row_groups_pruned: 0,
        })
    }

    pub fn new_with_row_groups(
        source: &ParquetTableSource,
        projection: Option<Vec<usize>>,
        row_groups: Vec<usize>,
    ) -> Result<Self> {
        let projected_indices = projection.unwrap_or_else(|| (0..source.schema.len()).collect());
        let projected_schema = source.schema.project(&projected_indices)?;
        let file = File::open(&source.path)?;
        let reader = SerializedFileReader::new(file).map_err(|e| {
            EngineError::StorageError(format!("parquet open '{}': {e}", source.path.display()))
        })?;
        let total_rgs = row_groups.len();
        Ok(Self {
            reader,
            projected_indices,
            projected_schema,
            filters: Vec::new(),
            explicit_rgs: Some(row_groups),
            next_rg: 0,
            total_rgs,
            active_readers: Vec::new(),
            active_max_defs: Vec::new(),
            rg_rows_remaining: 0,
            row_groups_total: total_rgs as u64,
            row_groups_pruned: 0,
        })
    }

    pub fn schema(&self) -> &Schema {
        &self.projected_schema
    }

    pub fn next_chunk(&mut self) -> Result<Option<DataChunk>> {
        while self.rg_rows_remaining == 0 {
            if !self.advance_row_group()? {
                return Ok(None);
            }
        }

        let to_read = self.rg_rows_remaining.min(VECTOR_SIZE);
        let mut columns = Vec::with_capacity(self.projected_indices.len());
        let mut actual_rows: Option<usize> = None;

        for (out_idx, (col_reader, max_def)) in self
            .active_readers
            .iter_mut()
            .enumerate()
            .map(|(i, r)| (i, (r, self.active_max_defs[i])))
        {
            let logical_type = &self.projected_schema.columns[out_idx].data_type;
            let (vec, read_len) = read_column_batch(col_reader, logical_type, max_def, to_read)?;
            if let Some(prev) = actual_rows {
                if prev != read_len {
                    return Err(EngineError::StorageError(format!(
                        "parquet column row count mismatch: expected {prev}, got {read_len}"
                    )));
                }
            } else {
                actual_rows = Some(read_len);
            }
            columns.push(vec);
        }

        let rows = actual_rows.unwrap_or(0);
        if rows == 0 {
            self.rg_rows_remaining = 0;
            return self.next_chunk();
        }
        self.rg_rows_remaining = self.rg_rows_remaining.saturating_sub(rows);

        Ok(Some(DataChunk::new(columns, rows)?))
    }

    fn advance_row_group(&mut self) -> Result<bool> {
        while self.next_rg < self.total_rgs {
            let rg_idx = match &self.explicit_rgs {
                Some(list) => list[self.next_rg],
                None => self.next_rg,
            };
            self.next_rg += 1;

            let rg_meta = self.reader.metadata().row_group(rg_idx);
            if self.explicit_rgs.is_none() && self.should_prune_row_group(rg_meta) {
                self.row_groups_pruned += 1;
                continue;
            }

            let num_rows = rg_meta.num_rows().max(0) as usize;
            if num_rows == 0 {
                continue;
            }

            let rg_reader = self.reader.get_row_group(rg_idx).map_err(|e| {
                EngineError::StorageError(format!("parquet read row group {rg_idx}: {e}"))
            })?;
            let mut col_readers = Vec::with_capacity(self.projected_indices.len());
            let mut max_defs = Vec::with_capacity(self.projected_indices.len());
            let schema_descr = rg_meta.schema_descr_ptr();
            for &col_idx in &self.projected_indices {
                let cr = rg_reader.get_column_reader(col_idx).map_err(|e| {
                    EngineError::StorageError(format!(
                        "parquet get column reader rg={rg_idx} col={col_idx}: {e}"
                    ))
                })?;
                max_defs.push(schema_descr.column(col_idx).max_def_level());
                col_readers.push(cr);
            }

            self.active_readers = col_readers;
            self.active_max_defs = max_defs;
            self.rg_rows_remaining = num_rows;
            return Ok(true);
        }

        self.active_readers.clear();
        self.active_max_defs.clear();
        self.rg_rows_remaining = 0;
        Ok(false)
    }

    fn should_prune_row_group(&self, rg_meta: &RowGroupMetaData) -> bool {
        should_prune_row_group_with(rg_meta, &self.filters)
    }
}

fn should_prune_row_group_with(rg_meta: &RowGroupMetaData, filters: &[TableFilter]) -> bool {
    let num_rows = rg_meta.num_rows().max(0) as u64;
    for filter in filters {
        if filter.col_idx >= rg_meta.num_columns() {
            continue;
        }
        let chunk_meta = rg_meta.column(filter.col_idx);
        let col_descr = chunk_meta.column_descr();
        let Ok(col_type) = parquet_to_logical_type(col_descr) else {
            continue;
        };
        let Some(stats) = chunk_meta.statistics() else {
            continue;
        };
        let null_count = stats.null_count_opt();
        let (min_val, max_val) = extract_min_max(stats, &col_type);
        if evaluate_min_max(filter, min_val.as_ref(), max_val.as_ref(), null_count, num_rows)
            == RowGroupPruningDecision::AllSkip
        {
            return true;
        }
    }
    false
}

fn parquet_to_logical_type(desc: &ColumnDescriptor) -> Result<LogicalType> {
    let base = desc.self_type();
    let logical = base.get_basic_info().logical_type_ref().cloned();
    let converted = base.get_basic_info().converted_type();
    let physical = desc.physical_type();

    if let Some(ParquetLogicalType::Decimal(dec)) = logical {
        let p = u8::try_from(dec.precision.clamp(1, 38)).unwrap_or(18);
        let s = u8::try_from(dec.scale.clamp(0, i32::from(p))).unwrap_or(0);
        return if p <= 18 {
            Ok(LogicalType::Decimal64 {
                precision: p,
                scale: s,
            })
        } else {
            Ok(LogicalType::Decimal128 {
                precision: p,
                scale: s,
            })
        };
    }
    if converted == ConvertedType::DECIMAL {
        let p = u8::try_from(desc.type_precision().clamp(1, 38)).unwrap_or(18);
        let s = u8::try_from(desc.type_scale().clamp(0, i32::from(p))).unwrap_or(0);
        return if p <= 18 {
            Ok(LogicalType::Decimal64 {
                precision: p,
                scale: s,
            })
        } else {
            Ok(LogicalType::Decimal128 {
                precision: p,
                scale: s,
            })
        };
    }
    if matches!(logical, Some(ParquetLogicalType::Date)) || converted == ConvertedType::DATE {
        return Ok(LogicalType::Date32);
    }
    if matches!(logical, Some(ParquetLogicalType::String)) || converted == ConvertedType::UTF8 {
        return Ok(LogicalType::Utf8);
    }

    match physical {
        PhysicalType::BOOLEAN => Ok(LogicalType::Boolean),
        PhysicalType::INT32 => Ok(LogicalType::Int32),
        PhysicalType::INT64 => Ok(LogicalType::Int64),
        PhysicalType::FLOAT | PhysicalType::DOUBLE => Ok(LogicalType::Float64),
        PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY => Ok(LogicalType::Utf8),
        other => Err(EngineError::StorageError(format!(
            "unsupported Parquet physical type {other:?} for column '{}'",
            desc.name()
        ))),
    }
}

fn decode_be_twos_complement_i128(bytes: &[u8]) -> Result<i128> {
    if bytes.is_empty() {
        return Ok(0);
    }
    let negative = (bytes[0] & 0x80) != 0;
    let fill = if negative { 0xFF } else { 0x00 };
    if bytes.len() <= 16 {
        let mut buf = [fill; 16];
        buf[16 - bytes.len()..].copy_from_slice(bytes);
        Ok(i128::from_be_bytes(buf))
    } else {
        Err(EngineError::StorageError(
            "parquet decimal byte width exceeds 16 bytes".to_string(),
        ))
    }
}

fn decode_be_twos_complement_i64(bytes: &[u8]) -> Result<i64> {
    let v = decode_be_twos_complement_i128(bytes)?;
    i64::try_from(v)
        .map_err(|_| EngineError::StorageError(format!("decimal value {v} overflows Decimal64")))
}

fn extract_min_max(
    stats: &Statistics,
    logical_type: &LogicalType,
) -> (Option<ScalarValue>, Option<ScalarValue>) {
    match stats {
        Statistics::Boolean(s) => (
            s.min_opt().map(|&b| ScalarValue::Boolean(b)),
            s.max_opt().map(|&b| ScalarValue::Boolean(b)),
        ),
        Statistics::Int32(s) => (
            s.min_opt().map(|&v| int32_to_scalar(v, logical_type)),
            s.max_opt().map(|&v| int32_to_scalar(v, logical_type)),
        ),
        Statistics::Int64(s) => (
            s.min_opt().map(|&v| int64_to_scalar(v, logical_type)),
            s.max_opt().map(|&v| int64_to_scalar(v, logical_type)),
        ),
        Statistics::Float(s) => (
            s.min_opt().map(|&v| ScalarValue::Float64(f64::from(v))),
            s.max_opt().map(|&v| ScalarValue::Float64(f64::from(v))),
        ),
        Statistics::Double(s) => (
            s.min_opt().map(|&v| ScalarValue::Float64(v)),
            s.max_opt().map(|&v| ScalarValue::Float64(v)),
        ),
        Statistics::ByteArray(s) => (
            if !matches!(logical_type, LogicalType::Utf8) || s.min_is_exact() {
                s.min_opt().and_then(|b| bytes_to_scalar(b.data(), logical_type))
            } else {
                None
            },
            if !matches!(logical_type, LogicalType::Utf8) || s.max_is_exact() {
                s.max_opt().and_then(|b| bytes_to_scalar(b.data(), logical_type))
            } else {
                None
            },
        ),
        Statistics::FixedLenByteArray(s) => (
            if !matches!(logical_type, LogicalType::Utf8) || s.min_is_exact() {
                s.min_opt().and_then(|b| bytes_to_scalar(b.data(), logical_type))
            } else {
                None
            },
            if !matches!(logical_type, LogicalType::Utf8) || s.max_is_exact() {
                s.max_opt().and_then(|b| bytes_to_scalar(b.data(), logical_type))
            } else {
                None
            },
        ),
        Statistics::Int96(_) => (None, None),
    }
}

fn int32_to_scalar(v: i32, ty: &LogicalType) -> ScalarValue {
    match ty {
        LogicalType::Date32 => ScalarValue::Date32(v),
        LogicalType::Decimal64 { precision, scale } => ScalarValue::Decimal64 {
            value: i64::from(v),
            precision: *precision,
            scale: *scale,
        },
        _ => ScalarValue::Int32(v),
    }
}

fn int64_to_scalar(v: i64, ty: &LogicalType) -> ScalarValue {
    match ty {
        LogicalType::Decimal64 { precision, scale } => ScalarValue::Decimal64 {
            value: v,
            precision: *precision,
            scale: *scale,
        },
        _ => ScalarValue::Int64(v),
    }
}

fn bytes_to_scalar(bytes: &[u8], ty: &LogicalType) -> Option<ScalarValue> {
    match ty {
        LogicalType::Decimal64 { precision, scale } => {
            decode_be_twos_complement_i64(bytes)
                .ok()
                .map(|value| ScalarValue::Decimal64 {
                    value,
                    precision: *precision,
                    scale: *scale,
                })
        }
        LogicalType::Decimal128 { precision, scale } => {
            decode_be_twos_complement_i128(bytes)
                .ok()
                .map(|value| ScalarValue::Decimal128 {
                    value,
                    precision: *precision,
                    scale: *scale,
                })
        }
        LogicalType::Utf8 => std::str::from_utf8(bytes)
            .ok()
            .map(|s| ScalarValue::Utf8(s.to_string())),
        _ => None,
    }
}

fn read_column_batch(
    reader: &mut ColumnReader,
    logical_type: &LogicalType,
    max_def: i16,
    batch_size: usize,
) -> Result<(ColumnVector, usize)> {
    match reader {
        ColumnReader::BoolColumnReader(r) => {
            let mut vals = Vec::with_capacity(batch_size);
            let mut def_levels = if max_def > 0 {
                Vec::with_capacity(batch_size)
            } else {
                Vec::new()
            };
            let (records_read, _vals_read, levels_read) = r
                .read_records(
                    batch_size,
                    if max_def > 0 {
                        Some(&mut def_levels)
                    } else {
                        None
                    },
                    None,
                    &mut vals,
                )
                .map_err(|e| EngineError::StorageError(format!("parquet read bool: {e}")))?;

            let mut out = Vec::with_capacity(records_read);
            let mut validity = ValidityMask::all_valid();
            if max_def > 0 {
                let mut vi = 0usize;
                for (row, &dl) in def_levels.iter().take(levels_read).enumerate() {
                    if dl == max_def {
                        out.push(u8::from(vals[vi]));
                        vi += 1;
                    } else {
                        out.push(0);
                        validity.set_null(row);
                    }
                }
            } else {
                for &b in vals.iter().take(records_read) {
                    out.push(u8::from(b));
                }
            }
            validity.compact(records_read);
            Ok((
                ColumnVector::flat(LogicalType::Boolean, FlatData::Bool(out), validity),
                records_read,
            ))
        }
        ColumnReader::Int32ColumnReader(r) => {
            let mut vals = Vec::with_capacity(batch_size);
            let mut def_levels = if max_def > 0 {
                Vec::with_capacity(batch_size)
            } else {
                Vec::new()
            };
            let (records_read, _vals_read, levels_read) = r
                .read_records(
                    batch_size,
                    if max_def > 0 {
                        Some(&mut def_levels)
                    } else {
                        None
                    },
                    None,
                    &mut vals,
                )
                .map_err(|e| EngineError::StorageError(format!("parquet read int32: {e}")))?;

            let mut validity = ValidityMask::all_valid();
            let flat = match logical_type {
                LogicalType::Date32 => {
                    let out = unpack_primitive(records_read, levels_read, max_def, &def_levels, &vals, 0_i32, &mut validity);
                    FlatData::Date32(out)
                }
                LogicalType::Decimal64 { .. } => {
                    let mut out = Vec::with_capacity(records_read);
                    if max_def > 0 {
                        let mut vi = 0usize;
                        for (row, &dl) in def_levels.iter().take(levels_read).enumerate() {
                            if dl == max_def {
                                out.push(i64::from(vals[vi]));
                                vi += 1;
                            } else {
                                out.push(0);
                                validity.set_null(row);
                            }
                        }
                    } else {
                        out.extend(vals.iter().take(records_read).map(|&v| i64::from(v)));
                    }
                    FlatData::Decimal64(out)
                }
                _ => {
                    let out = unpack_primitive(records_read, levels_read, max_def, &def_levels, &vals, 0_i32, &mut validity);
                    FlatData::Int32(out)
                }
            };
            validity.compact(records_read);
            Ok((
                ColumnVector::flat(logical_type.clone(), flat, validity),
                records_read,
            ))
        }
        ColumnReader::Int64ColumnReader(r) => {
            let mut vals = Vec::with_capacity(batch_size);
            let mut def_levels = if max_def > 0 {
                Vec::with_capacity(batch_size)
            } else {
                Vec::new()
            };
            let (records_read, _vals_read, levels_read) = r
                .read_records(
                    batch_size,
                    if max_def > 0 {
                        Some(&mut def_levels)
                    } else {
                        None
                    },
                    None,
                    &mut vals,
                )
                .map_err(|e| EngineError::StorageError(format!("parquet read int64: {e}")))?;

            let mut validity = ValidityMask::all_valid();
            let out = unpack_primitive(records_read, levels_read, max_def, &def_levels, &vals, 0_i64, &mut validity);
            validity.compact(records_read);
            let flat = match logical_type {
                LogicalType::Decimal64 { .. } => FlatData::Decimal64(out),
                _ => FlatData::Int64(out),
            };
            Ok((
                ColumnVector::flat(logical_type.clone(), flat, validity),
                records_read,
            ))
        }
        ColumnReader::FloatColumnReader(r) => {
            let mut vals = Vec::with_capacity(batch_size);
            let mut def_levels = if max_def > 0 {
                Vec::with_capacity(batch_size)
            } else {
                Vec::new()
            };
            let (records_read, _vals_read, levels_read) = r
                .read_records(
                    batch_size,
                    if max_def > 0 {
                        Some(&mut def_levels)
                    } else {
                        None
                    },
                    None,
                    &mut vals,
                )
                .map_err(|e| EngineError::StorageError(format!("parquet read float: {e}")))?;

            let mut validity = ValidityMask::all_valid();
            let mut out = Vec::with_capacity(records_read);
            if max_def > 0 {
                let mut vi = 0usize;
                for (row, &dl) in def_levels.iter().take(levels_read).enumerate() {
                    if dl == max_def {
                        out.push(f64::from(vals[vi]));
                        vi += 1;
                    } else {
                        out.push(0.0);
                        validity.set_null(row);
                    }
                }
            } else {
                out.extend(vals.iter().take(records_read).map(|&v| f64::from(v)));
            }
            validity.compact(records_read);
            Ok((
                ColumnVector::flat(LogicalType::Float64, FlatData::Float64(out), validity),
                records_read,
            ))
        }
        ColumnReader::DoubleColumnReader(r) => {
            let mut vals = Vec::with_capacity(batch_size);
            let mut def_levels = if max_def > 0 {
                Vec::with_capacity(batch_size)
            } else {
                Vec::new()
            };
            let (records_read, _vals_read, levels_read) = r
                .read_records(
                    batch_size,
                    if max_def > 0 {
                        Some(&mut def_levels)
                    } else {
                        None
                    },
                    None,
                    &mut vals,
                )
                .map_err(|e| EngineError::StorageError(format!("parquet read double: {e}")))?;

            let mut validity = ValidityMask::all_valid();
            let out = unpack_primitive(records_read, levels_read, max_def, &def_levels, &vals, 0.0_f64, &mut validity);
            validity.compact(records_read);
            Ok((
                ColumnVector::flat(LogicalType::Float64, FlatData::Float64(out), validity),
                records_read,
            ))
        }
        ColumnReader::ByteArrayColumnReader(r) => {
            let mut vals: Vec<ByteArray> = Vec::with_capacity(batch_size);
            let mut def_levels = if max_def > 0 {
                Vec::with_capacity(batch_size)
            } else {
                Vec::new()
            };
            let (records_read, _vals_read, levels_read) = r
                .read_records(
                    batch_size,
                    if max_def > 0 {
                        Some(&mut def_levels)
                    } else {
                        None
                    },
                    None,
                    &mut vals,
                )
                .map_err(|e| EngineError::StorageError(format!("parquet read byte_array: {e}")))?;

            let mut validity = ValidityMask::all_valid();
            if matches!(logical_type, LogicalType::Decimal64 { .. }) {
                let mut out = Vec::with_capacity(records_read);
                if max_def > 0 {
                    let mut vi = 0usize;
                    for (row, &dl) in def_levels.iter().take(levels_read).enumerate() {
                        if dl == max_def {
                            out.push(decode_be_twos_complement_i64(vals[vi].data())?);
                            vi += 1;
                        } else {
                            out.push(0);
                            validity.set_null(row);
                        }
                    }
                } else {
                    for ba in vals.iter().take(records_read) {
                        out.push(decode_be_twos_complement_i64(ba.data())?);
                    }
                }
                validity.compact(records_read);
                Ok((
                    ColumnVector::flat(logical_type.clone(), FlatData::Decimal64(out), validity),
                    records_read,
                ))
            } else if matches!(logical_type, LogicalType::Decimal128 { .. }) {
                let mut out = Vec::with_capacity(records_read);
                if max_def > 0 {
                    let mut vi = 0usize;
                    for (row, &dl) in def_levels.iter().take(levels_read).enumerate() {
                        if dl == max_def {
                            out.push(decode_be_twos_complement_i128(vals[vi].data())?);
                            vi += 1;
                        } else {
                            out.push(0);
                            validity.set_null(row);
                        }
                    }
                } else {
                    for ba in vals.iter().take(records_read) {
                        out.push(decode_be_twos_complement_i128(ba.data())?);
                    }
                }
                validity.compact(records_read);
                Ok((
                    ColumnVector::flat(logical_type.clone(), FlatData::Decimal128(out), validity),
                    records_read,
                ))
            } else {
                let mut buf = StringBuffer::with_capacity(records_read, records_read * 8);
                if max_def > 0 {
                    let mut vi = 0usize;
                    for (row, &dl) in def_levels.iter().take(levels_read).enumerate() {
                        if dl == max_def {
                            let s = vals[vi].as_utf8().map_err(|e| {
                                EngineError::StorageError(format!("invalid UTF-8 in parquet: {e}"))
                            })?;
                            buf.push(s);
                            vi += 1;
                        } else {
                            buf.push_empty();
                            validity.set_null(row);
                        }
                    }
                } else {
                    for ba in vals.iter().take(records_read) {
                        let s = ba.as_utf8().map_err(|e| {
                            EngineError::StorageError(format!("invalid UTF-8 in parquet: {e}"))
                        })?;
                        buf.push(s);
                    }
                }
                validity.compact(records_read);
                Ok((
                    ColumnVector::flat(LogicalType::Utf8, FlatData::Utf8(buf), validity),
                    records_read,
                ))
            }
        }
        ColumnReader::FixedLenByteArrayColumnReader(r) => {
            let mut vals: Vec<FixedLenByteArray> = Vec::with_capacity(batch_size);
            let mut def_levels = if max_def > 0 {
                Vec::with_capacity(batch_size)
            } else {
                Vec::new()
            };
            let (records_read, _vals_read, levels_read) = r
                .read_records(
                    batch_size,
                    if max_def > 0 {
                        Some(&mut def_levels)
                    } else {
                        None
                    },
                    None,
                    &mut vals,
                )
                .map_err(|e| {
                    EngineError::StorageError(format!("parquet read fixed_len_byte_array: {e}"))
                })?;

            let mut validity = ValidityMask::all_valid();
            if matches!(logical_type, LogicalType::Decimal64 { .. }) {
                let mut out = Vec::with_capacity(records_read);
                if max_def > 0 {
                    let mut vi = 0usize;
                    for (row, &dl) in def_levels.iter().take(levels_read).enumerate() {
                        if dl == max_def {
                            out.push(decode_be_twos_complement_i64(vals[vi].data())?);
                            vi += 1;
                        } else {
                            out.push(0);
                            validity.set_null(row);
                        }
                    }
                } else {
                    for ba in vals.iter().take(records_read) {
                        out.push(decode_be_twos_complement_i64(ba.data())?);
                    }
                }
                validity.compact(records_read);
                Ok((
                    ColumnVector::flat(logical_type.clone(), FlatData::Decimal64(out), validity),
                    records_read,
                ))
            } else if matches!(logical_type, LogicalType::Decimal128 { .. }) {
                let mut out = Vec::with_capacity(records_read);
                if max_def > 0 {
                    let mut vi = 0usize;
                    for (row, &dl) in def_levels.iter().take(levels_read).enumerate() {
                        if dl == max_def {
                            out.push(decode_be_twos_complement_i128(vals[vi].data())?);
                            vi += 1;
                        } else {
                            out.push(0);
                            validity.set_null(row);
                        }
                    }
                } else {
                    for ba in vals.iter().take(records_read) {
                        out.push(decode_be_twos_complement_i128(ba.data())?);
                    }
                }
                validity.compact(records_read);
                Ok((
                    ColumnVector::flat(logical_type.clone(), FlatData::Decimal128(out), validity),
                    records_read,
                ))
            } else {
                let mut buf = StringBuffer::with_capacity(records_read, records_read * 8);
                if max_def > 0 {
                    let mut vi = 0usize;
                    for (row, &dl) in def_levels.iter().take(levels_read).enumerate() {
                        if dl == max_def {
                            let s = std::str::from_utf8(vals[vi].data()).map_err(|e| {
                                EngineError::StorageError(format!("invalid UTF-8 in parquet: {e}"))
                            })?;
                            buf.push(s);
                            vi += 1;
                        } else {
                            buf.push_empty();
                            validity.set_null(row);
                        }
                    }
                } else {
                    for ba in vals.iter().take(records_read) {
                        let s = std::str::from_utf8(ba.data()).map_err(|e| {
                            EngineError::StorageError(format!("invalid UTF-8 in parquet: {e}"))
                        })?;
                        buf.push(s);
                    }
                }
                validity.compact(records_read);
                Ok((
                    ColumnVector::flat(LogicalType::Utf8, FlatData::Utf8(buf), validity),
                    records_read,
                ))
            }
        }
        ColumnReader::Int96ColumnReader(_) => Err(EngineError::StorageError(
            "INT96 parquet columns are not supported".to_string(),
        )),
    }
}

fn unpack_primitive<T: Copy>(
    records_read: usize,
    levels_read: usize,
    max_def: i16,
    def_levels: &[i16],
    vals: &[T],
    null_placeholder: T,
    validity: &mut ValidityMask,
) -> Vec<T> {
    let mut out = Vec::with_capacity(records_read);
    if max_def > 0 {
        let mut vi = 0usize;
        for (row, &dl) in def_levels.iter().take(levels_read).enumerate() {
            if dl == max_def {
                out.push(vals[vi]);
                vi += 1;
            } else {
                out.push(null_placeholder);
                validity.set_null(row);
            }
        }
    } else {
        out.extend_from_slice(&vals[..records_read]);
    }
    out
}

/// Convenience helper returning the filename stem as a default table name.
pub fn parquet_default_table_name(path: &Path) -> String {
    path.file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("table")
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::stats::TableFilterOp;
    use crate::types::parse_date32;
    use parquet::basic::{Compression, Repetition};
    use parquet::column::writer::ColumnWriter;
    use parquet::data_type::{ByteArray, FixedLenByteArray};
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;
    use std::sync::Arc;
    use tempfile::NamedTempFile;

    fn write_test_parquet(path: &Path) {
        let schema_str = "
            message test_schema {
                REQUIRED INT64 id;
                OPTIONAL INT32 shipdate (DATE);
                OPTIONAL FIXED_LEN_BYTE_ARRAY (8) price (DECIMAL(15, 2));
                OPTIONAL BYTE_ARRAY note (UTF8);
                REQUIRED DOUBLE score;
            }
        ";
        let schema = Arc::new(parse_message_type(schema_str).unwrap());
        let props = Arc::new(
            WriterProperties::builder()
                .set_compression(Compression::SNAPPY)
                .build(),
        );
        let file = File::create(path).unwrap();
        let mut writer = SerializedFileWriter::new(file, schema, props).unwrap();

        let rg_data = [
            // RowGroup 0: id 1..=3, dates in 1994
            (
                vec![1_i64, 2, 3],
                vec![parse_date32("1994-01-10").unwrap(), parse_date32("1994-06-15").unwrap()],
                vec![1_i16, 0, 1],
                vec![10050_i64, 20025],
                vec![1_i16, 1, 0],
                vec!["alpha", "gamma"],
                vec![1_i16, 0, 1],
                vec![1.5_f64, 2.5, 3.5],
            ),
            // RowGroup 1: id 10..=12, dates in 1996
            (
                vec![10_i64, 11, 12],
                vec![parse_date32("1996-02-29").unwrap(), parse_date32("1996-07-01").unwrap(), parse_date32("1996-12-31").unwrap()],
                vec![1_i16, 1, 1],
                vec![30000_i64, 40000, 50000],
                vec![1_i16, 1, 1],
                vec!["x", "y", "z"],
                vec![1_i16, 1, 1],
                vec![10.0_f64, 20.0, 30.0],
            ),
        ];

        let _ = Repetition::REQUIRED;
        for (ids, dates, date_def, prices, price_def, notes, note_def, scores) in rg_data {
            let mut rg = writer.next_row_group().unwrap();
            {
                let mut col = rg.next_column().unwrap().unwrap();
                if let ColumnWriter::Int64ColumnWriter(w) = col.untyped() {
                    w.write_batch(&ids, None, None).unwrap();
                }
                col.close().unwrap();
            }
            {
                let mut col = rg.next_column().unwrap().unwrap();
                if let ColumnWriter::Int32ColumnWriter(w) = col.untyped() {
                    w.write_batch(&dates, Some(&date_def), None).unwrap();
                }
                col.close().unwrap();
            }
            {
                let mut col = rg.next_column().unwrap().unwrap();
                let ba: Vec<FixedLenByteArray> = prices
                    .into_iter()
                    .map(|p| FixedLenByteArray::from(p.to_be_bytes().to_vec()))
                    .collect();
                if let ColumnWriter::FixedLenByteArrayColumnWriter(w) = col.untyped() {
                    w.write_batch(&ba, Some(&price_def), None).unwrap();
                }
                col.close().unwrap();
            }
            {
                let mut col = rg.next_column().unwrap().unwrap();
                let ba: Vec<ByteArray> = notes.into_iter().map(ByteArray::from).collect();
                if let ColumnWriter::ByteArrayColumnWriter(w) = col.untyped() {
                    w.write_batch(&ba, Some(&note_def), None).unwrap();
                }
                col.close().unwrap();
            }
            {
                let mut col = rg.next_column().unwrap().unwrap();
                if let ColumnWriter::DoubleColumnWriter(w) = col.untyped() {
                    w.write_batch(&scores, None, None).unwrap();
                }
                col.close().unwrap();
            }
            rg.close().unwrap();
        }
        writer.close().unwrap();
    }

    #[test]
    fn test_parquet_read_nulls_types_and_pruning() {
        let tmp = NamedTempFile::new().unwrap();
        write_test_parquet(tmp.path());

        let source = ParquetTableSource::open(tmp.path()).unwrap();
        assert_eq!(source.num_rows, 6);
        assert_eq!(source.num_row_groups, 2);
        assert_eq!(source.schema.columns[0].data_type, LogicalType::Int64);
        assert_eq!(source.schema.columns[1].data_type, LogicalType::Date32);
        assert_eq!(
            source.schema.columns[2].data_type,
            LogicalType::Decimal64 {
                precision: 15,
                scale: 2
            }
        );
        assert_eq!(source.schema.columns[3].data_type, LogicalType::Utf8);
        assert_eq!(source.schema.columns[4].data_type, LogicalType::Float64);

        // Full scan checks NULL alignment across nullable columns
        let mut reader = source.scan(None, Vec::new()).unwrap();
        let c0 = reader.next_chunk().unwrap().unwrap();
        assert_eq!(c0.len(), 3);
        assert_eq!(c0.value_at(0, 1), ScalarValue::Int64(2));
        assert_eq!(c0.value_at(1, 1), ScalarValue::Null);
        assert_eq!(
            c0.value_at(2, 1),
            ScalarValue::Decimal64 {
                value: 20025,
                precision: 15,
                scale: 2
            }
        );
        assert_eq!(c0.value_at(2, 2), ScalarValue::Null);
        assert_eq!(c0.value_at(3, 1), ScalarValue::Null);
        assert_eq!(c0.value_at(3, 2), ScalarValue::Utf8("gamma".to_string()));
        let c1 = reader.next_chunk().unwrap().unwrap();
        assert_eq!(c1.len(), 3);
        assert_eq!(c1.value_at(0, 0), ScalarValue::Int64(10));
        assert!(reader.next_chunk().unwrap().is_none());

        // RowGroup Min/Max pruning: id >= 10 should prune RowGroup 0
        let filter = TableFilter::new(0, TableFilterOp::GtEq, ScalarValue::Int64(10));
        let mut pruned_reader = source.scan(Some(vec![0, 2]), vec![filter]).unwrap();
        let pc = pruned_reader.next_chunk().unwrap().unwrap();
        assert_eq!(pc.len(), 3);
        assert_eq!(pc.num_columns(), 2);
        assert_eq!(pc.value_at(0, 0), ScalarValue::Int64(10));
        assert_eq!(pruned_reader.row_groups_total, 2);
        assert_eq!(pruned_reader.row_groups_pruned, 1);
        assert!(pruned_reader.next_chunk().unwrap().is_none());
    }
}
