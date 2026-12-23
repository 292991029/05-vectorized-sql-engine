use std::io::{self, IsTerminal};
use std::path::Path;
use vec_sql::cli::{OutputFormat, ReplConfig, execute_and_print, run_repl};
use vec_sql::{Engine, ExecutionEngine};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut engine = Engine::new();
    let mut cfg = ReplConfig::default();
    let mut query: Option<String> = None;
    let mut i = 0usize;

    while i < args.len() {
        match args[i].as_str() {
            "-c" => {
                i += 1;
                if let Some(q) = args.get(i) {
                    query = Some(q.clone());
                } else {
                    eprintln!("Error: -c requires a SQL query argument");
                    std::process::exit(1);
                }
            }
            "--register" => {
                i += 1;
                if let Some(spec) = args.get(i) {
                    let Some((name, path)) = spec.split_once('=') else {
                        eprintln!("Error: --register expects <name>=<path>");
                        std::process::exit(1);
                    };
                    if let Err(e) = engine.catalog_mut().register_file(name, Path::new(path)) {
                        eprintln!("Error registering '{name}': {e}");
                        std::process::exit(1);
                    }
                } else {
                    eprintln!("Error: --register requires <name>=<path>");
                    std::process::exit(1);
                }
            }
            "--open" => {
                i += 1;
                if let Some(dir) = args.get(i) {
                    if let Err(e) = engine.catalog_mut().register_dir(Path::new(dir)) {
                        eprintln!("Error opening directory '{dir}': {e}");
                        std::process::exit(1);
                    }
                } else {
                    eprintln!("Error: --open requires a directory path");
                    std::process::exit(1);
                }
            }
            "--format" => {
                i += 1;
                match args.get(i).map(|s| s.to_ascii_lowercase()).as_deref() {
                    Some("table") => cfg.format = OutputFormat::Table,
                    Some("csv") => {
                        cfg.format = OutputFormat::Csv;
                        cfg.max_table_rows = None;
                        cfg.timer = false;
                    }
                    _ => {
                        eprintln!("Error: --format expects 'table' or 'csv'");
                        std::process::exit(1);
                    }
                }
            }
            "--engine" => {
                i += 1;
                match args.get(i).map(|s| s.to_ascii_lowercase()).as_deref() {
                    Some("vectorized") => engine.set_engine(ExecutionEngine::Vectorized),
                    Some("row") => engine.set_engine(ExecutionEngine::Row),
                    _ => {
                        eprintln!("Error: --engine expects 'vectorized' or 'row'");
                        std::process::exit(1);
                    }
                }
            }
            "--threads" => {
                i += 1;
                match args.get(i).and_then(|s| s.parse::<usize>().ok()) {
                    Some(n) if n >= 1 => engine.set_threads(n),
                    _ => {
                        eprintln!("Error: --threads expects a positive integer");
                        std::process::exit(1);
                    }
                }
            }
            "--no-opt" => {
                engine.set_optimize(false);
            }
            "--timer" => {
                cfg.timer = true;
            }
            "--no-timer" => {
                cfg.timer = false;
            }
            "--help" | "-h" => {
                println!(
                    "vec-sql v0.1.0 - Vectorized columnar SQL engine\n\
                     Usage: vec-sql [OPTIONS]\n\
                     \n\
                     Options:\n\
                       -c <sql>                 Execute a single SQL query and exit\n\
                       --register <name>=<path> Register a CSV or Parquet file (repeatable)\n\
                       --open <dir>             Register all CSV/Parquet files in directory\n\
                       --format <table|csv>     Output format (default: table)\n\
                       --engine <vec|row>       Execution engine (vectorized or row)\n\
                       --threads <n>            Worker threads for Morsel parallel scan (default: logical cores)\n\
                       --no-opt                 Disable RBO optimizer\n\
                       --timer / --no-timer     Toggle query elapsed time output\n\
                       -h, --help               Show this help"
                );
                return;
            }
            other => {
                eprintln!("Unknown argument: {other}");
                std::process::exit(1);
            }
        }
        i += 1;
    }

    let stdout = io::stdout();
    let mut handle = stdout.lock();

    if let Some(sql) = query {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        if let Err(e) = execute_and_print(&mut engine, trimmed, &mut handle, &cfg) {
            eprintln!("I/O error: {e}");
            std::process::exit(1);
        }
        return;
    }

    let stdin = io::stdin();
    let interactive = stdin.is_terminal();
    if let Err(e) = run_repl(&mut engine, stdin.lock(), handle, cfg, interactive) {
        eprintln!("REPL I/O error: {e}");
        std::process::exit(1);
    }
}
