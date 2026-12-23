use parquet::basic::Compression;
use parquet::column::writer::ColumnWriter;
use parquet::data_type::{ByteArray, FixedLenByteArray};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;
use vec_sql::cli::format_csv;
use vec_sql::types::parse_date32;
use vec_sql::{Engine, ExecutionEngine, QueryResult};

fn write_multi_rg_lineitem(path: &Path, num_rgs: usize, rows_per_rg: usize) {
    let schema_str = "
        message lineitem_p4 {
            REQUIRED INT64 l_orderkey;
            REQUIRED FIXED_LEN_BYTE_ARRAY (8) l_quantity (DECIMAL(15, 2));
            REQUIRED FIXED_LEN_BYTE_ARRAY (8) l_extendedprice (DECIMAL(15, 2));
            REQUIRED FIXED_LEN_BYTE_ARRAY (8) l_discount (DECIMAL(15, 2));
            REQUIRED FIXED_LEN_BYTE_ARRAY (8) l_tax (DECIMAL(15, 2));
            REQUIRED BYTE_ARRAY l_returnflag (UTF8);
            REQUIRED BYTE_ARRAY l_linestatus (UTF8);
            REQUIRED INT32 l_shipdate (DATE);
        }
    ";
    let schema = Arc::new(parse_message_type(schema_str).unwrap());
    let props = Arc::new(
        WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build(),
    );
    let mut w = SerializedFileWriter::new(File::create(path).unwrap(), schema, props).unwrap();
    let base_date = parse_date32("1993-01-01").unwrap();
    let flags = [("A", "F"), ("N", "O"), ("R", "F")];

    for rg_i in 0..num_rgs {
        let mut rg = w.next_row_group().unwrap();
        let start = rg_i * rows_per_rg;
        let d0 = base_date + (rg_i as i32) * 200;

        let mut col = rg.next_column().unwrap().unwrap();
        if let ColumnWriter::Int64ColumnWriter(cw) = col.untyped() {
            let v: Vec<i64> = (start..start + rows_per_rg).map(|k| k as i64).collect();
            cw.write_batch(&v, None, None).unwrap();
        }
        col.close().unwrap();

        let dec_specs: [Vec<i64>; 4] = [
            (start..start + rows_per_rg)
                .map(|k| (1 + (k % 50)) as i64 * 100)
                .collect(),
            (start..start + rows_per_rg)
                .map(|k| 10000 + ((k * 37) % 50000) as i64)
                .collect(),
            (start..start + rows_per_rg)
                .map(|k| (k % 11) as i64)
                .collect(),
            (start..start + rows_per_rg)
                .map(|k| (k % 9) as i64)
                .collect(),
        ];
        for arr in dec_specs {
            let mut col = rg.next_column().unwrap().unwrap();
            let ba: Vec<FixedLenByteArray> = arr
                .into_iter()
                .map(|v| FixedLenByteArray::from(v.to_be_bytes().to_vec()))
                .collect();
            if let ColumnWriter::FixedLenByteArrayColumnWriter(cw) = col.untyped() {
                cw.write_batch(&ba, None, None).unwrap();
            }
            col.close().unwrap();
        }

        let mut col = rg.next_column().unwrap().unwrap();
        if let ColumnWriter::ByteArrayColumnWriter(cw) = col.untyped() {
            let ba: Vec<ByteArray> = (start..start + rows_per_rg)
                .map(|k| ByteArray::from(flags[k % flags.len()].0))
                .collect();
            cw.write_batch(&ba, None, None).unwrap();
        }
        col.close().unwrap();

        let mut col = rg.next_column().unwrap().unwrap();
        if let ColumnWriter::ByteArrayColumnWriter(cw) = col.untyped() {
            let ba: Vec<ByteArray> = (start..start + rows_per_rg)
                .map(|k| ByteArray::from(flags[k % flags.len()].1))
                .collect();
            cw.write_batch(&ba, None, None).unwrap();
        }
        col.close().unwrap();

        let mut col = rg.next_column().unwrap().unwrap();
        if let ColumnWriter::Int32ColumnWriter(cw) = col.untyped() {
            let v: Vec<i32> = (0..rows_per_rg).map(|k| d0 + (k % 190) as i32).collect();
            cw.write_batch(&v, None, None).unwrap();
        }
        col.close().unwrap();

        rg.close().unwrap();
    }
    w.close().unwrap();
}

#[test]
fn test_parallel_morsel_matches_single_thread_and_row_on_tpch_q1_q6() {
    let dir = TempDir::new().unwrap();
    let pq = dir.path().join("lineitem.parquet");
    // 8 RowGroups * 3000 rows = 24,000 rows (spans multiple VECTOR_SIZE=2048 batches per RG)
    write_multi_rg_lineitem(&pq, 8, 3000);

    let mut engine = Engine::new();
    engine.catalog_mut().register_file("lineitem", &pq).unwrap();

    let q1 = "
        SELECT
            l_returnflag,
            l_linestatus,
            SUM(l_quantity) AS sum_qty,
            SUM(l_extendedprice) AS sum_base_price,
            SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
            SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
            AVG(l_quantity) AS avg_qty,
            AVG(l_extendedprice) AS avg_price,
            AVG(l_discount) AS avg_disc,
            COUNT(*) AS count_order
        FROM lineitem
        WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '90' DAY
        GROUP BY l_returnflag, l_linestatus
        ORDER BY l_returnflag, l_linestatus
    ";
    let q6 = "
        SELECT SUM(l_extendedprice * l_discount) AS revenue, COUNT(*) AS cnt
        FROM lineitem
        WHERE l_shipdate >= DATE '1994-01-01'
          AND l_shipdate < DATE '1994-01-01' + INTERVAL '1' YEAR
          AND l_discount BETWEEN 0.05 AND 0.07
          AND l_quantity < 24
    ";
    let empty_q = "
        SELECT SUM(l_extendedprice) AS s, COUNT(*) AS c
        FROM lineitem
        WHERE l_shipdate >= DATE '2010-01-01'
    ";

    for (name, sql) in [("Q1", q1), ("Q6", q6), ("EMPTY", empty_q)] {
        engine.set_engine(ExecutionEngine::Row);
        let row_out = match engine.execute_sql(sql).unwrap() {
            QueryResult::Rows { schema, chunks, .. } => format_csv(&schema, &chunks),
            _ => panic!("expected rows"),
        };

        engine.set_engine(ExecutionEngine::Vectorized);
        for threads in [1, 4, 8] {
            engine.set_threads(threads);
            let vec_out = match engine.execute_sql(sql).unwrap() {
                QueryResult::Rows { schema, chunks, .. } => format_csv(&schema, &chunks),
                _ => panic!("expected rows"),
            };
            assert_eq!(vec_out, row_out, "{name} mismatch at threads={threads}");
        }
    }

    // Confirm EXPLAIN ANALYZE reports MorselParallel and SIMD=AVX2 on multi-RG Parquet
    engine.set_threads(4);
    let exp_q1 = match engine.execute_sql(&format!("EXPLAIN ANALYZE {q1}")).unwrap() {
        QueryResult::Explain(s) => s,
        _ => panic!("expected explain"),
    };
    assert!(
        exp_q1.contains("MorselParallel"),
        "expected MorselParallel in:\n{exp_q1}"
    );
    assert!(
        exp_q1.contains("SIMD=AVX2") || exp_q1.contains("SIMD=Scalar"),
        "expected SIMD tag in:\n{exp_q1}"
    );

    let exp_q6 = match engine.execute_sql(&format!("EXPLAIN ANALYZE {q6}")).unwrap() {
        QueryResult::Explain(s) => s,
        _ => panic!("expected explain"),
    };
    assert!(
        exp_q6.contains("MorselParallel") && exp_q6.contains("rg=8/"),
        "expected MorselParallel + RowGroup stats in:\n{exp_q6}"
    );
}

#[test]
fn profile_reports_real_parquet_workers_and_fallback() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("lineitem.parquet");
    write_multi_rg_lineitem(&path, 3, 500);
    let mut engine = Engine::new();
    engine.catalog_mut().register_file("t", &path).unwrap();
    engine.set_threads(8);
    let sql = "SELECT COUNT(*) AS n FROM t WHERE l_quantity > 0";
    let trace = engine.query_json(sql, true).unwrap();
    assert_eq!(trace["execution"], "parallel");
    assert_eq!(trace["workers"], 3);
    assert_eq!(trace["rows"], serde_json::json!([["1500"]]));
    let nodes = trace["nodes"].as_array().unwrap();
    assert_eq!(nodes.last().unwrap()["groups"], 3);
    assert_eq!(nodes.last().unwrap()["output"], 1500);
    assert!(nodes.iter().all(|n| n["elapsed_ns"].is_u64()));
    assert_eq!(nodes[0]["output"], 1);
    let single = engine.query_json(
        "SELECT COUNT(*) AS n FROM t WHERE l_shipdate < DATE '1993-04-01'", true
    ).unwrap();
    assert_eq!(single["execution"], "vectorized");
    assert_eq!(single["workers"], 1);
    assert_eq!(single["nodes"].as_array().unwrap().last().unwrap()["pruned"], 2);
}
