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
        for r in 0..chunk.len() {
            let mut cells = Vec::with_capacity(schema.len());
            for c in 0..schema.len() {
                let val = chunk.value_at(c, r);
                if val.is_null() {
                    cells.push(String::new());
                } else {
                    cells.push(escape_csv_cell(&val.format_display()));
                }
            }
            let _ = writeln!(out, "{}", cells.join(","));
        }
    }
    out
}

fn escape_csv_cell(s: &str) -> String {
    if s.contains(',') || s.contains('"') || s.contains('\n') || s.contains('\r') {
        let escaped = s.replace('"', "\"\"");
        format!("\"{escaped}\"")
    } else {
        s.to_string()
    }
}
