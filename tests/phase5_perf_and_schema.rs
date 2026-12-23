use parquet::basic::Compression;
use parquet::column::writer::ColumnWriter;
use parquet::data_type::{ByteArray, FixedLenByteArray};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use tempfile::TempDir;
use vec_sql::cli::format_csv;
use vec_sql::storage::parse_schema_spec;
use vec_sql::types::parse_date32;
use vec_sql::{Engine, ExecutionEngine, QueryResult};

fn write_q3_parquet(dir: &Path, num_rgs: usize, rows_per_rg: usize) {
    let props = Arc::new(
        WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build(),
    );
    let base_date = parse_date32("1994-01-01").unwrap();
    let segs = ["BUILDING", "AUTOMOBILE", "MACHINERY", "HOUSEHOLD"];

    // customer.parquet (200 rows)
    {
        let schema = Arc::new(
            parse_message_type(
                "message customer { REQUIRED INT64 c_custkey; REQUIRED BYTE_ARRAY c_mktsegment (UTF8); }",
            )
            .unwrap(),
        );
        let mut w = SerializedFileWriter::new(File::create(dir.join("customer.parquet")).unwrap(), schema, Arc::clone(&props)).unwrap();
        let mut rg = w.next_row_group().unwrap();
        let mut c = rg.next_column().unwrap().unwrap();
        if let ColumnWriter::Int64ColumnWriter(cw) = c.untyped() {
            let v: Vec<i64> = (1..=200).collect();
            cw.write_batch(&v, None, None).unwrap();
        }
        c.close().unwrap();
        let mut c = rg.next_column().unwrap().unwrap();
        if let ColumnWriter::ByteArrayColumnWriter(cw) = c.untyped() {
            let v: Vec<ByteArray> = (1..=200).map(|i| ByteArray::from(segs[i % segs.len()])).collect();
            cw.write_batch(&v, None, None).unwrap();
        }
        c.close().unwrap();
        rg.close().unwrap();
        w.close().unwrap();
    }

    // orders.parquet (1000 rows)
    {
        let schema = Arc::new(
            parse_message_type(
                "message orders {
                    REQUIRED INT64 o_orderkey;
                    REQUIRED INT64 o_custkey;
                    REQUIRED INT32 o_orderdate (DATE);
                    REQUIRED INT64 o_shippriority;
                }",
            )
            .unwrap(),
        );
        let mut w = SerializedFileWriter::new(File::create(dir.join("orders.parquet")).unwrap(), schema, Arc::clone(&props)).unwrap();
        let mut rg = w.next_row_group().unwrap();
        let mut c = rg.next_column().unwrap().unwrap();
        if let ColumnWriter::Int64ColumnWriter(cw) = c.untyped() {
            let v: Vec<i64> = (1..=1000).collect();
            cw.write_batch(&v, None, None).unwrap();
        }
        c.close().unwrap();
        let mut c = rg.next_column().unwrap().unwrap();
        if let ColumnWriter::Int64ColumnWriter(cw) = c.untyped() {
            let v: Vec<i64> = (1..=1000).map(|i| ((i * 7) % 200) + 1).collect();
            cw.write_batch(&v, None, None).unwrap();
        }
        c.close().unwrap();
        let mut c = rg.next_column().unwrap().unwrap();
        if let ColumnWriter::Int32ColumnWriter(cw) = c.untyped() {
            let v: Vec<i32> = (1..=1000).map(|i| base_date + ((i * 13) % 900) as i32).collect();
            cw.write_batch(&v, None, None).unwrap();
        }
        c.close().unwrap();
        let mut c = rg.next_column().unwrap().unwrap();
        if let ColumnWriter::Int64ColumnWriter(cw) = c.untyped() {
            let v: Vec<i64> = (1..=1000).map(|i| (i % 3) as i64).collect();
            cw.write_batch(&v, None, None).unwrap();
        }
        c.close().unwrap();
        rg.close().unwrap();
        w.close().unwrap();
    }

    // lineitem.parquet (num_rgs RowGroups)
    {
        let schema = Arc::new(
            parse_message_type(
                "message lineitem {
                    REQUIRED INT64 l_orderkey;
                    REQUIRED FIXED_LEN_BYTE_ARRAY (8) l_extendedprice (DECIMAL(15, 2));
                    REQUIRED FIXED_LEN_BYTE_ARRAY (8) l_discount (DECIMAL(15, 2));
                    REQUIRED INT32 l_shipdate (DATE);
                }",
            )
            .unwrap(),
        );
        let mut w = SerializedFileWriter::new(File::create(dir.join("lineitem.parquet")).unwrap(), schema, props).unwrap();
        for rg_i in 0..num_rgs {
            let mut rg = w.next_row_group().unwrap();
            let start = rg_i * rows_per_rg;
            let mut c = rg.next_column().unwrap().unwrap();
            if let ColumnWriter::Int64ColumnWriter(cw) = c.untyped() {
                let v: Vec<i64> = (start..start + rows_per_rg).map(|k| ((k * 3) % 1000 + 1) as i64).collect();
                cw.write_batch(&v, None, None).unwrap();
            }
            c.close().unwrap();
            let mut c = rg.next_column().unwrap().unwrap();
            if let ColumnWriter::FixedLenByteArrayColumnWriter(cw) = c.untyped() {
                let v: Vec<FixedLenByteArray> = (start..start + rows_per_rg)
                    .map(|k| FixedLenByteArray::from((10000_i64 + ((k * 37) % 50000) as i64).to_be_bytes().to_vec()))
                    .collect();
                cw.write_batch(&v, None, None).unwrap();
            }
            c.close().unwrap();
            let mut c = rg.next_column().unwrap().unwrap();
            if let ColumnWriter::FixedLenByteArrayColumnWriter(cw) = c.untyped() {
                let v: Vec<FixedLenByteArray> = (start..start + rows_per_rg)
                    .map(|k| FixedLenByteArray::from(((k % 11) as i64).to_be_bytes().to_vec()))
                    .collect();
                cw.write_batch(&v, None, None).unwrap();
            }
            c.close().unwrap();
            let mut c = rg.next_column().unwrap().unwrap();
            if let ColumnWriter::Int32ColumnWriter(cw) = c.untyped() {
                let d0 = base_date + (rg_i as i32) * 120;
                let v: Vec<i32> = (0..rows_per_rg).map(|k| d0 + (k % 120) as i32).collect();
                cw.write_batch(&v, None, None).unwrap();
            }
            c.close().unwrap();
            rg.close().unwrap();
        }
        w.close().unwrap();
    }
}

#[test]
fn test_parallel_hash_join_probe_tpch_q3() {
    let dir = TempDir::new().unwrap();
    write_q3_parquet(dir.path(), 8, 2500);

    let mut engine = Engine::new();
    engine.catalog_mut().register_file("customer", &dir.path().join("customer.parquet")).unwrap();
    engine.catalog_mut().register_file("orders", &dir.path().join("orders.parquet")).unwrap();
    engine.catalog_mut().register_file("lineitem", &dir.path().join("lineitem.parquet")).unwrap();

    let q3 = "
        SELECT
            l_orderkey,
            SUM(l_extendedprice * (1 - l_discount)) AS revenue,
            o_orderdate,
            o_shippriority
        FROM customer, orders, lineitem
        WHERE c_mktsegment = 'BUILDING'
          AND c_custkey = o_custkey
          AND l_orderkey = o_orderkey
          AND o_orderdate < DATE '1995-03-15'
          AND l_shipdate > DATE '1995-03-15'
        GROUP BY l_orderkey, o_orderdate, o_shippriority
        ORDER BY revenue DESC, o_orderdate, l_orderkey
        LIMIT 10
    ";

    engine.set_engine(ExecutionEngine::Row);
    let row_out = match engine.execute_sql(q3).unwrap() {
        QueryResult::Rows { schema, chunks, .. } => format_csv(&schema, &chunks),
        _ => panic!("expected rows"),
    };

    engine.set_engine(ExecutionEngine::Vectorized);
    for t in [1, 4, 8] {
        engine.set_threads(t);
        let out = match engine.execute_sql(q3).unwrap() {
            QueryResult::Rows { schema, chunks, .. } => format_csv(&schema, &chunks),
            _ => panic!("expected rows"),
        };
        assert_eq!(out, row_out, "TPC-H Q3 mismatch at threads={t}");
    }

    engine.set_threads(4);
    let exp = match engine.execute_sql(&format!("EXPLAIN ANALYZE {q3}")).unwrap() {
        QueryResult::Explain(s) => s,
        _ => panic!("expected explain"),
    };
    assert!(
        exp.contains("HashJoin [MorselParallel"),
        "expected parallel HashJoin probe in:\n{exp}"
    );
}

#[test]
fn test_explicit_csv_schema_handles_late_decimal_and_cli_flag() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("late_dec.csv");
    {
        let mut f = File::create(&path).unwrap();
        writeln!(f, "id,amount,region").unwrap();
        for i in 0..1050 {
            if i == 1020 {
                writeln!(f, "{i},7.899,ASIA").unwrap();
            } else {
                writeln!(f, "{i},1,EUROPE").unwrap();
            }
        }
    }

    let schema = parse_schema_spec("id:int64,amount:decimal(15,3),region:varchar").unwrap();
    let mut engine = Engine::new();
    engine
        .catalog_mut()
        .register_csv_with_schema("t", &path, schema)
        .unwrap();
    let res = match engine
        .execute_sql("SELECT id, amount, region FROM t WHERE amount = 7.899")
        .unwrap()
    {
        QueryResult::Rows { schema, chunks, .. } => format_csv(&schema, &chunks),
        _ => panic!("expected rows"),
    };
    assert_eq!(res, "id,amount,region\n1020,7.899,ASIA\n");

    // Verify CLI --register-schema flag end-to-end
    let exe = env!("CARGO_BIN_EXE_vec-sql");
    let spec = format!(
        "t={}@id:int64,amount:decimal(15,3),region:varchar",
        path.display()
    );
    let output = Command::new(exe)
        .args([
            "--register-schema",
            &spec,
            "--format",
            "csv",
            "-c",
            "SELECT id, amount FROM t WHERE amount = 7.899",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "id,amount\n1020,7.899\n"
    );
}

#[test]
fn test_parallel_csv_aggregation_matches_single_thread_and_row() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("big.csv");
    {
        let mut f = std::io::BufWriter::new(File::create(&path).unwrap());
        writeln!(f, "id,region,val").unwrap();
        let regions = ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"];
        // ~300k rows -> > 5 MB, triggering CsvMorselParallel
        for i in 0..300_000_i64 {
            writeln!(
                f,
                "{i},{},{}",
                regions[(i as usize) % regions.len()],
                (i % 97) + 1
            )
            .unwrap();
        }
    }
    assert!(std::fs::metadata(&path).unwrap().len() >= 4 * 1024 * 1024);

    let schema = parse_schema_spec("id:int64,region:varchar,val:int64").unwrap();
    let mut engine = Engine::new();
    engine
        .catalog_mut()
        .register_csv_with_schema("big", &path, schema)
        .unwrap();

    let sql = "SELECT region, SUM(val) AS sv, COUNT(*) AS cnt FROM big WHERE id >= 1000 GROUP BY region ORDER BY region";

    engine.set_engine(ExecutionEngine::Vectorized);
    engine.set_threads(1);
    let t1 = match engine.execute_sql(sql).unwrap() {
        QueryResult::Rows { schema, chunks, .. } => format_csv(&schema, &chunks),
        _ => panic!("expected rows"),
    };

    engine.set_threads(4);
    let t4 = match engine.execute_sql(sql).unwrap() {
        QueryResult::Rows { schema, chunks, .. } => format_csv(&schema, &chunks),
        _ => panic!("expected rows"),
    };
    assert_eq!(t1, t4, "parallel CSV agg mismatch");

    let exp = match engine.execute_sql(&format!("EXPLAIN ANALYZE {sql}")).unwrap() {
        QueryResult::Explain(s) => s,
        _ => panic!("expected explain"),
    };
    assert!(
        exp.contains("CsvMorselParallel"),
        "expected CsvMorselParallel in:\n{exp}"
    );
}
