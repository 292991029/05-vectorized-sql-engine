use crate::cli::formatter::{format_csv, format_table, write_csv_chunk, write_csv_header};
use crate::error::format_error_with_sql;
use crate::{Engine, ExecutionEngine, QueryResult};
use std::io::{BufRead, Write};
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputFormat {
    Table,
    Csv,
}

pub struct ReplConfig {
    pub format: OutputFormat,
    pub timer: bool,
    pub max_table_rows: Option<usize>,
}

impl Default for ReplConfig {
    fn default() -> Self {
        Self {
            format: OutputFormat::Table,
            timer: true,
            max_table_rows: Some(100),
        }
    }
}

pub fn run_repl<R: BufRead, W: Write>(
    engine: &mut Engine,
    input: R,
    mut output: W,
    mut cfg: ReplConfig,
    interactive: bool,
) -> std::io::Result<()> {
    if interactive {
        writeln!(
            output,
            "vec-sql v0.1.0 (DuckDB-style vectorized OLAP engine)"
        )?;
        writeln!(
            output,
            "Type SQL ending with ';' or meta-commands (.register, .open, .tables, .schema, .engine, .threads, .timer, .explain, .exit)."
        )?;
    }

    let mut buffer = String::new();
    for line_res in input.lines() {
        if interactive {
            if buffer.is_empty() {
                write!(output, "vec-sql> ")?;
            } else {
                write!(output, "   ...> ")?;
            }
            output.flush()?;
        }
        let line = line_res?;
        let trimmed = line.trim();

        if buffer.is_empty() && trimmed.starts_with('.') {
            if handle_meta_command(engine, trimmed, &mut output, &mut cfg)? {
                break;
            }
            continue;
        }
        if buffer.is_empty() && trimmed.is_empty() {
            continue;
        }

        if !buffer.is_empty() {
            buffer.push('\n');
        }
        buffer.push_str(&line);

        if trimmed.ends_with(';') {
            let sql = buffer.trim().trim_end_matches(';').trim().to_string();
            buffer.clear();
            if !sql.is_empty() {
                execute_and_print(engine, &sql, &mut output, &cfg)?;
            }
        }
    }

    if !buffer.trim().is_empty() {
        let sql = buffer.trim().trim_end_matches(';').trim().to_string();
        if !sql.is_empty() {
            execute_and_print(engine, &sql, &mut output, &cfg)?;
        }
    }
    Ok(())
}

fn handle_meta_command<W: Write>(
    engine: &mut Engine,
    cmd: &str,
    output: &mut W,
    cfg: &mut ReplConfig,
) -> std::io::Result<bool> {
    let parts: Vec<&str> = cmd.split_whitespace().collect();
    let Some(&head) = parts.first() else {
        return Ok(false);
    };

    match head.to_ascii_lowercase().as_str() {
        ".exit" | ".quit" => return Ok(true),
        ".tables" => {
            let tables = engine.catalog().list_tables();
            if tables.is_empty() {
                writeln!(output, "(no tables registered)")?;
            } else {
                for (name, src) in tables {
                    let est = src
                        .estimated_rows()
                        .map(|n| format!("~{n} rows"))
                        .unwrap_or_else(|| "unknown rows".to_string());
                    writeln!(
                        output,
                        "{name}\t{}\t{est}\t{}",
                        src.format_name(),
                        src.path().display()
                    )?;
                }
            }
        }
        ".register" => {
            if parts.len() < 3 {
                writeln!(output, "Usage: .register <name> <path> [--schema <col:type,...>]")?;
            } else {
                let name = parts[1];
                let rest = cmd
                    .strip_prefix(parts[0])
                    .map(str::trim_start)
                    .and_then(|r| r.strip_prefix(name))
                    .map(str::trim)
                    .unwrap_or(parts[2]);
                if let Some((path_part, schema_part)) = rest.split_once("--schema") {
                    let clean_path = path_part.trim().trim_matches('"').trim_matches('\'');
                    let schema_spec = schema_part.trim().trim_matches('"').trim_matches('\'');
                    match crate::storage::parse_schema_spec(schema_spec).and_then(|s| {
                        engine
                            .catalog_mut()
                            .register_csv_with_schema(name, Path::new(clean_path), s)
                    }) {
                        Ok(()) => writeln!(
                            output,
                            "Registered table '{name}' from {clean_path} (explicit schema)"
                        )?,
                        Err(e) => writeln!(output, "Error: {e}")?,
                    }
                } else {
                    let clean_path = rest.trim_matches('"').trim_matches('\'');
                    match engine.catalog_mut().register_file(name, Path::new(clean_path)) {
                        Ok(()) => writeln!(output, "Registered table '{name}' from {clean_path}")?,
                        Err(e) => writeln!(output, "Error: {e}")?,
                    }
                }
            }
        }
        ".open" => {
            if parts.len() < 2 {
                writeln!(output, "Usage: .open <dir>")?;
            } else {
                let dir = cmd
                    .split_once(parts[0])
                    .map(|(_, rest)| rest.trim())
                    .unwrap_or(parts[1]);
                let clean_dir = dir.trim_matches('"').trim_matches('\'');
                match engine.catalog_mut().register_dir(Path::new(clean_dir)) {
                    Ok(n) => writeln!(output, "Registered {n} table(s) from {clean_dir}")?,
                    Err(e) => writeln!(output, "Error: {e}")?,
                }
            }
        }
        ".schema" => {
            if parts.len() < 2 {
                writeln!(output, "Usage: .schema <table>")?;
            } else if let Some(src) = engine.catalog().get_table(parts[1]) {
                writeln!(output, "Table '{}' ({}):", parts[1], src.format_name())?;
                for col in &src.schema().columns {
                    let null_str = if col.nullable { "NULL" } else { "NOT NULL" };
                    writeln!(output, "  {} {} {null_str}", col.name, col.data_type)?;
                }
            } else {
                writeln!(output, "Error: unknown table '{}'", parts[1])?;
            }
        }
        ".engine" => {
            if let Some(&arg) = parts.get(1) {
                match arg.to_ascii_lowercase().as_str() {
                    "vectorized" => {
                        engine.set_engine(ExecutionEngine::Vectorized);
                        writeln!(output, "engine: vectorized")?;
                    }
                    "row" => {
                        engine.set_engine(ExecutionEngine::Row);
                        writeln!(output, "engine: row")?;
                    }
                    _ => writeln!(output, "Usage: .engine vectorized|row")?,
                }
            } else {
                writeln!(output, "engine: {:?}", engine.engine_mode())?;
            }
        }
        ".threads" => {
            if let Some(&arg) = parts.get(1) {
                match arg.parse::<usize>() {
                    Ok(n) if n >= 1 => {
                        engine.set_threads(n);
                        writeln!(output, "threads: {n}")?;
                    }
                    _ => writeln!(output, "Usage: .threads <n> (n >= 1)")?,
                }
            } else {
                writeln!(output, "threads: {}", engine.threads())?;
            }
        }
        ".timer" => {
            if let Some(&arg) = parts.get(1) {
                match arg.to_ascii_lowercase().as_str() {
                    "on" => {
                        cfg.timer = true;
                        writeln!(output, "timer: on")?;
                    }
                    "off" => {
                        cfg.timer = false;
                        writeln!(output, "timer: off")?;
                    }
                    _ => writeln!(output, "Usage: .timer on|off")?,
                }
            } else {
                writeln!(output, "timer: {}", if cfg.timer { "on" } else { "off" })?;
            }
        }
        ".explain" => {
            let sql = cmd
                .split_once(parts[0])
                .map(|(_, rest)| rest.trim().trim_end_matches(';').trim())
                .unwrap_or("");
            if sql.is_empty() {
                writeln!(output, "Usage: .explain <sql>")?;
            } else {
                let explain_sql = format!("EXPLAIN ANALYZE {sql}");
                execute_and_print(engine, &explain_sql, output, cfg)?;
            }
        }
        _ => {
            writeln!(output, "Unknown meta-command '{head}'")?;
        }
    }
    Ok(false)
}

pub fn execute_and_print<W: Write>(
    engine: &mut Engine,
    sql: &str,
    output: &mut W,
    cfg: &ReplConfig,
) -> std::io::Result<()> {
    if cfg.format == OutputFormat::Csv
        && !sql.trim_start().len().eq(&0)
        && !sql
            .split_whitespace()
            .next()
            .is_some_and(|w| w.eq_ignore_ascii_case("EXPLAIN"))
    {
        let t0 = std::time::Instant::now();
        match engine.execute_stream(sql) {
            Ok(mut stream) => {
                let schema = stream.schema().clone();
                write_csv_header(&schema, output)?;
                for chunk_res in &mut stream {
                    match chunk_res {
                        Ok(chunk) => write_csv_chunk(&schema, &chunk, output)?,
                        Err(err) => {
                            writeln!(output, "{}", format_error_with_sql(sql, &err))?;
                            return Ok(());
                        }
                    }
                }
                if cfg.timer {
                    writeln!(output, "Time: {:.2}ms", (t0.elapsed().as_nanos() as f64) / 1_000_000.0)?;
                }
            }
            Err(err) => {
                writeln!(output, "{}", format_error_with_sql(sql, &err))?;
            }
        }
        return Ok(());
    }
    match engine.execute_sql(sql) {
        Ok(QueryResult::Rows {
            schema,
            chunks,
            elapsed_ns,
        }) => {
            match cfg.format {
                OutputFormat::Table => {
                    write!(output, "{}", format_table(&schema, &chunks, cfg.max_table_rows))?;
                }
                OutputFormat::Csv => {
                    write!(output, "{}", format_csv(&schema, &chunks))?;
                }
            }
            if cfg.timer {
                writeln!(output, "Time: {:.2}ms", (elapsed_ns as f64) / 1_000_000.0)?;
            }
        }
        Ok(QueryResult::Explain(tree)) => {
            write!(output, "{tree}")?;
        }
        Err(err) => {
            writeln!(output, "{}", format_error_with_sql(sql, &err))?;
        }
    }
    Ok(())
}
