use crate::storage::Schema;
use crate::types::DataChunk;
use std::fmt::Write;

/// Formats query output as an aligned terminal table.
/// Numeric columns are right-aligned; others left-aligned.
pub fn format_table(schema: &Schema, chunks: &[DataChunk], max_rows: Option<usize>) -> String {
    let total_rows: usize = chunks.iter().map(DataChunk::len).sum();
    let show_rows = max_rows.map_or(total_rows, |m| total_rows.min(m));
    let num_cols = schema.len();

    let mut widths: Vec<usize> = schema.columns.iter().map(|c| c.name.len()).collect();
    let mut rows: Vec<Vec<String>> = Vec::with_capacity(show_rows);

    let mut collected = 0usize;
    'outer: for chunk in chunks {
        for r in 0..chunk.len() {
            if collected >= show_rows {
                break 'outer;
            }
            let mut row = Vec::with_capacity(num_cols);
            for (c, w) in widths.iter_mut().enumerate().take(num_cols) {
                let text = chunk.value_at(c, r).format_display();
                *w = (*w).max(text.len());
                row.push(text);
            }
            rows.push(row);
            collected += 1;
        }
    }

    let mut out = String::new();
    let sep = build_separator(&widths);
    let _ = writeln!(out, "{sep}");

    // Header
    out.push('|');
    for (c, col) in schema.columns.iter().enumerate() {
        let _ = write!(out, " {:<width$} |", col.name, width = widths[c]);
    }
    out.push('\n');
    let _ = writeln!(out, "{sep}");

    // Rows
    for row in &rows {
        out.push('|');
        for (c, cell) in row.iter().enumerate() {
            let right_align = schema.columns[c].data_type.is_right_aligned();
            if right_align {
                let _ = write!(out, " {:>width$} |", cell, width = widths[c]);
            } else {
                let _ = write!(out, " {:<width$} |", cell, width = widths[c]);
            }
        }
        out.push('\n');
    }
    let _ = writeln!(out, "{sep}");

    if total_rows > show_rows {
        let omitted = total_rows - show_rows;
        let _ = writeln!(
            out,
            "({total_rows} rows total, showing first {show_rows}; {omitted} rows omitted)"
        );
    } else {
        let _ = writeln!(out, "({total_rows} rows)");
    }
    out
}

fn build_separator(widths: &[usize]) -> String {
    let mut s = String::from("+");
    for &w in widths {
        for _ in 0..(w + 2) {
            s.push('-');
        }
        s.push('+');
    }
    s
}

/// Formats full query output as RFC-4180 CSV for automated diffing against DuckDB/SQLite.
pub fn format_csv(schema: &Schema, chunks: &[DataChunk]) -> String {
    let mut out = String::new();
    let header: Vec<String> = schema
        .columns
        .iter()
        .map(|c| escape_csv_cell(&c.name))
        .collect();
    let _ = writeln!(out, "{}", header.join(","));

    for chunk in chunks {
        let _ = write_csv_chunk_string(schema, chunk, &mut out);
    }
    out
}

pub fn write_csv_header<W: std::io::Write>(schema: &Schema, out: &mut W) -> std::io::Result<()> {
    let header: Vec<String> = schema
        .columns
        .iter()
        .map(|c| escape_csv_cell(&c.name))
        .collect();
    writeln!(out, "{}", header.join(","))
}

pub fn write_csv_chunk<W: std::io::Write>(
    schema: &Schema,
    chunk: &DataChunk,
    out: &mut W,
) -> std::io::Result<()> {
    let mut buf = String::new();
    write_csv_chunk_string(schema, chunk, &mut buf);
    out.write_all(buf.as_bytes())
}

fn write_csv_chunk_string(schema: &Schema, chunk: &DataChunk, out: &mut String) {
    let width = schema.len();
    for r in 0..chunk.len() {
        for c in 0..width {
            if c > 0 {
                out.push(',');
            }
            let val = chunk.value_at(c, r);
            if !val.is_null() {
                out.push_str(&escape_csv_cell(&val.format_display()));
            }
        }
        out.push('\n');
    }
}

fn escape_csv_cell(s: &str) -> String {
    if s.contains(',') || s.contains('"') || s.contains('\n') || s.contains('\r') {
        let escaped = s.replace('"', "\"\"");
        format!("\"{escaped}\"")
    } else {
        s.to_string()
    }
}
