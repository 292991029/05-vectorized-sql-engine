use parquet::basic::{Compression, LogicalType as ParquetLogicalType};
use parquet::column::writer::ColumnWriter;
use parquet::data_type::FixedLenByteArray;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use std::fs::File;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tempfile::TempDir;
use vec_sql::cli::format_csv;
use vec_sql::storage::{CsvOptions, CsvTableSource, parse_schema_spec};
use vec_sql::{Engine, EngineError, ExecutionEngine, QueryResult};

fn run_csv(engine: &Engine, sql: &str) -> String {
    match engine.execute_sql_ref(sql).unwrap() {
        QueryResult::Rows { schema, chunks, .. } => format_csv(&schema, &chunks),
        QueryResult::Explain(s) => s,
    }
}

#[test]
fn test_nan_inf_neg_zero_sort_and_topn_total_order() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("floats.csv");
    {
        let mut f = File::create(&path).unwrap();
        writeln!(f, "id,v").unwrap();
        writeln!(f, "1,NaN").unwrap();
        writeln!(f, "2,1.5").unwrap();
        writeln!(f, "3,-inf").unwrap();
        writeln!(f, "4,NaN").unwrap();
        writeln!(f, "5,-0.0").unwrap();
        writeln!(f, "6,inf").unwrap();
        writeln!(f, "7,").unwrap();
        writeln!(f, "8,0.0").unwrap();
        writeln!(f, "9,-2.5").unwrap();
    }
    let schema = parse_schema_spec("id:int64,v:float64").unwrap();
    let mut engine = Engine::new();
    engine
        .catalog_mut()
        .register_csv_with_schema("f", &path, schema)
        .unwrap();

    // Ascending default NULLS LAST: -inf, -2.5, 0, 0, 1.5, inf, NaN, NaN, NULL
    let sql = "SELECT id, v FROM f ORDER BY v ASC, id ASC";
    engine.set_engine(ExecutionEngine::Vectorized);
    let vec_out = run_csv(&engine, sql);
    engine.set_engine(ExecutionEngine::Row);
    let row_out = run_csv(&engine, sql);
    assert_eq!(vec_out, row_out);
    assert_eq!(
        vec_out,
        "id,v\n3,-inf\n9,-2.5\n5,-0\n8,0\n2,1.5\n6,inf\n1,NaN\n4,NaN\n7,\n"
    );

    // TopN DESC default NULLS LAST: NaN (1), NaN (4), +inf (6) — NULL (7) sorts last!
    engine.set_engine(ExecutionEngine::Vectorized);
    let top_out = run_csv(&engine, "SELECT id FROM f ORDER BY v DESC, id ASC LIMIT 3");
    assert_eq!(top_out, "id\n1\n4\n6\n");
}

#[test]
fn test_parallel_csv_with_multiline_quoted_newlines() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("multiline.csv");
    let mut expected_sum = 0_i64;
    let total_rows = 200_000_i64;
    {
        let mut f = std::io::BufWriter::new(File::create(&path).unwrap());
        writeln!(f, "id,grp,note,val").unwrap();
        let groups = ["A", "B", "C", "D"];
        for i in 0..total_rows {
            let g = groups[(i as usize) % groups.len()];
            let v = (i % 50) + 1;
            expected_sum += v;
            if i % 3 == 0 {
                // Embedded newline AND escaped quote inside quoted field!
                writeln!(f, "{i},{g},\"line1\nline\"\"2\"\" row {i}\",{v}").unwrap();
            } else {
                writeln!(f, "{i},{g},simple_{i},{v}").unwrap();
            }
        }
    }
    assert!(std::fs::metadata(&path).unwrap().len() >= 4 * 1024 * 1024);

    let src = CsvTableSource::open_with_schema(
        &path,
        parse_schema_spec("id:int64,grp:varchar,note:varchar,val:int64").unwrap(),
        true,
    )
    .unwrap();
    let ranges = src.plan_safe_byte_ranges(4).unwrap();
    assert_eq!(ranges.len(), 4);

    let mut engine = Engine::new();
    engine
        .catalog_mut()
        .register_csv_with_schema(
            "m",
            &path,
            parse_schema_spec("id:int64,grp:varchar,note:varchar,val:int64").unwrap(),
        )
        .unwrap();

    let sql = "SELECT COUNT(*) AS cnt, SUM(val) AS sv FROM m";
    engine.set_engine(ExecutionEngine::Vectorized);
    engine.set_threads(1);
    let t1 = run_csv(&engine, sql);
    engine.set_threads(4);
    let t4 = run_csv(&engine, sql);
    assert_eq!(t1, format!("cnt,sv\n{total_rows},{expected_sum}\n"));
    assert_eq!(t1, t4);

    let exp = run_csv(&engine, &format!("EXPLAIN ANALYZE {sql}"));
    assert!(exp.contains("CsvMorselParallel"), "expected CsvMorselParallel in:\n{exp}");
}

#[test]
fn test_utf8_bom_tsv_and_headerless_csv() {
    let dir = TempDir::new().unwrap();

    // 1. UTF-8 BOM CSV
    let bom_path = dir.path().join("bom.csv");
    std::fs::write(&bom_path, "\u{FEFF}id,name\n1,alice\n2,bob\n").unwrap();
    let mut engine = Engine::new();
    engine.catalog_mut().register_file("bom", &bom_path).unwrap();
    assert_eq!(
        run_csv(&engine, "SELECT id, name FROM bom WHERE id = 2"),
        "id,name\n2,bob\n"
    );

    // 2. TSV (tab-delimited)
    let tsv_path = dir.path().join("items.tsv");
    std::fs::write(&tsv_path, "id\tlabel\tqty\n10\talpha,beta\t5\n20\tgamma\t7\n").unwrap();
    engine.catalog_mut().register_file("items", &tsv_path).unwrap();
    assert_eq!(
        run_csv(&engine, "SELECT id, qty FROM items ORDER BY id"),
        "id,qty\n10,5\n20,7\n"
    );

    // 3. Headerless CSV with BOM via CsvOptions
    let nh_path = dir.path().join("noheader.csv");
    std::fs::write(&nh_path, "\u{FEFF}100,hi\n200,bye\n").unwrap();
    let nh_src = CsvTableSource::open_with_options(
        &nh_path,
        CsvOptions {
            delimiter: b',',
            has_header: false,
        },
    )
    .unwrap();
    assert_eq!(nh_src.schema.columns[0].name, "col_0");
    assert_eq!(nh_src.schema.columns[1].name, "col_1");
    let mut reader = nh_src.scan(None).unwrap();
    let chunk = reader.next_chunk().unwrap().unwrap();
    assert_eq!(chunk.len(), 2);
}

#[test]
fn test_parquet_decimal128_over_i64_max_and_pruning() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("dec128.parquet");

    let schema_str = "
        message dec128_schema {
            REQUIRED INT64 id;
            OPTIONAL FIXED_LEN_BYTE_ARRAY (16) amt (DECIMAL(30, 4));
        }
    ";
    let schema = Arc::new(parse_message_type(schema_str).unwrap());
    let props = Arc::new(
        WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build(),
    );
    let file = File::create(&path).unwrap();
    let mut writer = SerializedFileWriter::new(file, schema, props).unwrap();

    // Values far beyond i64::MAX (~9.2e18): 123456789012345678901.2345
    let big1: i128 = 1_234_567_890_123_456_789_012_345;
    let big2: i128 = 2_000_000_000_000_000_000_000_000;
    let mut rg = writer.next_row_group().unwrap();
    if let Some(mut col) = rg.next_column().unwrap() {
        if let ColumnWriter::Int64ColumnWriter(w) = col.untyped() {
            w.write_batch(&[1, 2, 3], None, None).unwrap();
        }
        col.close().unwrap();
    }
    if let Some(mut col) = rg.next_column().unwrap() {
        if let ColumnWriter::FixedLenByteArrayColumnWriter(w) = col.untyped() {
            let vals = vec![
                FixedLenByteArray::from(big1.to_be_bytes().to_vec()),
                FixedLenByteArray::from(big2.to_be_bytes().to_vec()),
            ];
            w.write_batch(&vals, Some(&[1, 0, 1]), None).unwrap();
        }
        col.close().unwrap();
    }
    rg.close().unwrap();
    writer.close().unwrap();

    let mut engine = Engine::new();
    engine.catalog_mut().register_file("d128", &path).unwrap();
    let _ = ParquetLogicalType::Decimal(parquet::basic::DecimalType { scale: 4, precision: 30 });
    assert_eq!(
        run_csv(&engine, "SELECT id, amt FROM d128 ORDER BY id"),
        "id,amt\n1,123456789012345678901.2345\n2,\n3,200000000000000000000.0000\n"
    );
    assert_eq!(
        run_csv(&engine, "SELECT SUM(amt) AS total FROM d128"),
        "total\n323456789012345678901.2345\n"
    );
}

#[test]
fn test_external_access_sandbox_and_parser_depth_limit() {
    let dir = TempDir::new().unwrap();
    let allowed = dir.path().join("allowed");
    let outside = dir.path().join("outside");
    std::fs::create_dir_all(&allowed).unwrap();
    std::fs::create_dir_all(&outside).unwrap();
    let ok_file = allowed.join("ok.csv");
    let secret_file = outside.join("secret.csv");
    std::fs::write(&ok_file, "x\n1\n").unwrap();
    std::fs::write(&secret_file, "x\n99\n").unwrap();

    // Disabled external access blocks FROM 'path'
    let mut engine = Engine::new();
    engine.set_external_access(false);
    let err = engine
        .execute_sql_ref(&format!("SELECT * FROM '{}'", ok_file.display()))
        .unwrap_err();
    assert!(matches!(err, EngineError::BindError(_)));

    // Allowed dir allows inside, blocks outside & traversal
    engine.set_external_access(true);
    engine.set_allowed_dir(Some(allowed.clone())).unwrap();
    assert_eq!(
        run_csv(&engine, &format!("SELECT * FROM '{}'", ok_file.display())),
        "x\n1\n"
    );
    let err2 = engine
        .execute_sql_ref(&format!("SELECT * FROM '{}'", secret_file.display()))
        .unwrap_err();
    assert!(matches!(err2, EngineError::BindError(_)));

    // Parser recursion depth limit rejects 200-deep nested parens cleanly (no stack overflow)
    let deep = format!("SELECT {}1{}", "(".repeat(200), ")".repeat(200));
    let err3 = engine.execute_sql_ref(&deep).unwrap_err();
    assert!(matches!(err3, EngineError::ParseError { .. }), "got: {err3:?}");
}

#[test]
fn test_cancel_stream_and_concurrent_arc_engine() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("data.csv");
    {
        let mut f = std::io::BufWriter::new(File::create(&path).unwrap());
        writeln!(f, "id,val").unwrap();
        for i in 0..10_000_i64 {
            writeln!(f, "{i},{}", i % 100).unwrap();
        }
    }
    let mut engine = Engine::new();
    engine
        .catalog_mut()
        .register_csv_with_schema(
            "t",
            &path,
            parse_schema_spec("id:int64,val:int64").unwrap(),
        )
        .unwrap();

    // Streaming lazy iterator returns exact total rows across multiple chunks
    let stream = engine.execute_stream("SELECT id FROM t").unwrap();
    let mut rows = 0usize;
    let mut chunks_seen = 0usize;
    for chunk_res in stream {
        let chunk = chunk_res.unwrap();
        rows += chunk.len();
        chunks_seen += 1;
    }
    assert_eq!(rows, 10_000);
    assert!(chunks_seen >= 4);

    // Concurrent `&self` queries over `Arc<Engine>`
    let shared = Arc::new(engine);
    let handles: Vec<_> = (0..4)
        .map(|k| {
            let e = Arc::clone(&shared);
            std::thread::spawn(move || {
                let sql = format!("SELECT COUNT(*) AS c FROM t WHERE val = {k}");
                run_csv(&e, &sql)
            })
        })
        .collect();
    for h in handles {
        assert_eq!(h.join().unwrap(), "c\n100\n");
    }

    // Cooperative cancel flag stops execution cleanly
    let mut cancel_engine = Engine::new();
    cancel_engine
        .catalog_mut()
        .register_csv_with_schema(
            "t",
            &path,
            parse_schema_spec("id:int64,val:int64").unwrap(),
        )
        .unwrap();
    let flag = Arc::new(AtomicBool::new(true));
    flag.store(true, Ordering::Relaxed);
    cancel_engine.set_cancel_flag(Some(flag));
    let cerr = cancel_engine.execute_sql_ref("SELECT id FROM t").unwrap_err();
    assert!(cerr.to_string().contains("cancelled"), "got: {cerr}");
}

#[test]
fn test_select_without_from_concat_trim_length_replace() {
    let mut engine = Engine::new();
    let sql = "\
        SELECT \
            1 + 2 * 3 AS math, \
            'hi' || ' ' || 42 AS joined, \
            TRIM('  vec-sql  ') AS trimmed, \
            LENGTH('中文AB') AS clen, \
            CHAR_LENGTH('hello') AS clen2, \
            REPLACE('a-b-c', '-', '_') AS repl, \
            'x' || NULL AS null_concat";
    engine.set_engine(ExecutionEngine::Vectorized);
    let vec_out = run_csv(&engine, sql);
    engine.set_engine(ExecutionEngine::Row);
    let row_out = run_csv(&engine, sql);
    assert_eq!(vec_out, row_out);
    assert_eq!(
        vec_out,
        "math,joined,trimmed,clen,clen2,repl,null_concat\n7,hi 42,vec-sql,4,5,a_b_c,\n"
    );
}
