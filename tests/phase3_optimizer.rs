use parquet::basic::Compression;
use parquet::column::writer::ColumnWriter;
use parquet::data_type::{ByteArray, FixedLenByteArray};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;
use vec_sql::cli::format_csv;
use vec_sql::types::parse_date32;
use vec_sql::{Engine, ExecutionEngine, QueryResult};

fn write_wide_20col_parquet(path: &Path, num_rgs: usize, rows_per_rg: usize) {
    let mut fields = String::from("REQUIRED INT64 col_0;\n");
    for i in 1..18 {
        fields.push_str(&format!("REQUIRED INT64 col_{i};\n"));
    }
    fields.push_str("REQUIRED BYTE_ARRAY col_18 (UTF8);\n");
    fields.push_str("REQUIRED INT32 col_19 (DATE);\n");
    let schema_str = format!("message wide {{\n{fields}}}");
    let schema = Arc::new(parse_message_type(&schema_str).unwrap());
    let props = Arc::new(
        WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build(),
    );
    let mut w = SerializedFileWriter::new(File::create(path).unwrap(), schema, props).unwrap();
    let base_date = parse_date32("1994-01-01").unwrap();
    let regions = ["ASIA", "EUROPE", "AMERICA"];

    for rg_idx in 0..num_rgs {
        let mut rg = w.next_row_group().unwrap();
        let start = rg_idx * rows_per_rg;
        for col_i in 0..18 {
            let mut col = rg.next_column().unwrap().unwrap();
            let vals: Vec<i64> = (0..rows_per_rg)
                .map(|r| (start + r) as i64 + (col_i as i64) * 1000)
                .collect();
            if let ColumnWriter::Int64ColumnWriter(cw) = col.untyped() {
                cw.write_batch(&vals, None, None).unwrap();
            }
            col.close().unwrap();
        }
        {
            let mut col = rg.next_column().unwrap().unwrap();
            let vals: Vec<ByteArray> = (0..rows_per_rg)
                .map(|r| ByteArray::from(regions[(start + r) % regions.len()]))
                .collect();
            if let ColumnWriter::ByteArrayColumnWriter(cw) = col.untyped() {
                cw.write_batch(&vals, None, None).unwrap();
            }
            col.close().unwrap();
        }
        {
            let mut col = rg.next_column().unwrap().unwrap();
            let vals: Vec<i32> = (0..rows_per_rg)
                .map(|r| base_date + (rg_idx as i32) * 365 + (r % 100) as i32)
                .collect();
            if let ColumnWriter::Int32ColumnWriter(cw) = col.untyped() {
                cw.write_batch(&vals, None, None).unwrap();
            }
            col.close().unwrap();
        }
        rg.close().unwrap();
    }
    w.close().unwrap();
}

fn write_lineitem_16col_parquet(path: &Path) {
    let schema_str = "
        message lineitem16 {
            REQUIRED INT64 l_orderkey;
            REQUIRED INT64 l_partkey;
            REQUIRED INT64 l_suppkey;
            REQUIRED INT64 l_linenumber;
            REQUIRED FIXED_LEN_BYTE_ARRAY (8) l_quantity (DECIMAL(15, 2));
            REQUIRED FIXED_LEN_BYTE_ARRAY (8) l_extendedprice (DECIMAL(15, 2));
            REQUIRED FIXED_LEN_BYTE_ARRAY (8) l_discount (DECIMAL(15, 2));
            REQUIRED FIXED_LEN_BYTE_ARRAY (8) l_tax (DECIMAL(15, 2));
            REQUIRED BYTE_ARRAY l_returnflag (UTF8);
            REQUIRED BYTE_ARRAY l_linestatus (UTF8);
            REQUIRED INT32 l_shipdate (DATE);
            REQUIRED INT32 l_commitdate (DATE);
            REQUIRED INT32 l_receiptdate (DATE);
            REQUIRED BYTE_ARRAY l_shipinstruct (UTF8);
            REQUIRED BYTE_ARRAY l_shipmode (UTF8);
            REQUIRED BYTE_ARRAY l_comment (UTF8);
        }
    ";
    let schema = Arc::new(parse_message_type(schema_str).unwrap());
    let props = Arc::new(
        WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build(),
    );
    let mut w = SerializedFileWriter::new(File::create(path).unwrap(), schema, props).unwrap();
    let years = ["1993-06-01", "1994-06-01", "1995-06-01"];

    for (rg_i, yr) in years.iter().enumerate() {
        let mut rg = w.next_row_group().unwrap();
        let d = parse_date32(yr).unwrap();
        let n = 4usize;

        for k in 0..4 {
            let mut col = rg.next_column().unwrap().unwrap();
            let vals: Vec<i64> = (0..n).map(|i| (rg_i * 10 + i + k) as i64).collect();
            if let ColumnWriter::Int64ColumnWriter(cw) = col.untyped() {
                cw.write_batch(&vals, None, None).unwrap();
            }
            col.close().unwrap();
        }
        // quantity, extendedprice, discount, tax
        let dec_cols: [[i64; 4]; 4] = [
            [1000, 2000, 2500, 1500], // q: 10, 20, 25, 15
            [100000, 200000, 300000, 400000],
            [5, 6, 6, 7],
            [2, 3, 4, 5],
        ];
        for arr in dec_cols {
            let mut col = rg.next_column().unwrap().unwrap();
            let ba: Vec<FixedLenByteArray> = arr
                .iter()
                .map(|v| FixedLenByteArray::from(v.to_be_bytes().to_vec()))
                .collect();
            if let ColumnWriter::FixedLenByteArrayColumnWriter(cw) = col.untyped() {
                cw.write_batch(&ba, None, None).unwrap();
            }
            col.close().unwrap();
        }
        // returnflag, linestatus
        for s in ["A", "F"] {
            let mut col = rg.next_column().unwrap().unwrap();
            let ba: Vec<ByteArray> = (0..n).map(|_| ByteArray::from(s)).collect();
            if let ColumnWriter::ByteArrayColumnWriter(cw) = col.untyped() {
                cw.write_batch(&ba, None, None).unwrap();
            }
            col.close().unwrap();
        }
        // shipdate, commitdate, receiptdate
        for off in [0, 10, 20] {
            let mut col = rg.next_column().unwrap().unwrap();
            let vals: Vec<i32> = (0..n).map(|_| d + off).collect();
            if let ColumnWriter::Int32ColumnWriter(cw) = col.untyped() {
                cw.write_batch(&vals, None, None).unwrap();
            }
            col.close().unwrap();
        }
        // shipinstruct, shipmode, comment
        for s in ["DELIVER IN PERSON", "TRUCK", "unused comment"] {
            let mut col = rg.next_column().unwrap().unwrap();
            let ba: Vec<ByteArray> = (0..n).map(|_| ByteArray::from(s)).collect();
            if let ColumnWriter::ByteArrayColumnWriter(cw) = col.untyped() {
                cw.write_batch(&ba, None, None).unwrap();
            }
            col.close().unwrap();
        }
        rg.close().unwrap();
    }
    w.close().unwrap();
}

#[test]
fn test_projection_pushdown_wide_20col_and_subquery() {
    let dir = TempDir::new().unwrap();
    let pq = dir.path().join("wide.parquet");
    write_wide_20col_parquet(&pq, 4, 25);

    let mut engine = Engine::new();
    engine.catalog_mut().register_file("wide", &pq).unwrap();

    // Select 2 of 20 columns
    let sql = "SELECT col_1, col_15 FROM wide WHERE col_0 >= 80";
    let exp = match engine.execute_sql(&format!("EXPLAIN ANALYZE {sql}")).unwrap() {
        QueryResult::Explain(s) => s,
        _ => panic!("expected explain"),
    };
    assert!(
        exp.contains("cols=[col_0, col_1, col_15]"),
        "expected only 3 columns scanned, got:\n{exp}"
    );
    assert!(
        exp.contains("pushdown=[col_0 >= 80]") && exp.contains("rg=4/3_pruned"),
        "expected readable pushdown + 3 pruned RGs:\n{exp}"
    );

    // Compare optimized vs --no-opt vs RowVolcano
    let opt_csv = match engine.execute_sql(sql).unwrap() {
        QueryResult::Rows { schema, chunks, .. } => format_csv(&schema, &chunks),
        _ => panic!("expected rows"),
    };
    engine.set_optimize(false);
    let no_opt_csv = match engine.execute_sql(sql).unwrap() {
        QueryResult::Rows { schema, chunks, .. } => format_csv(&schema, &chunks),
        _ => panic!("expected rows"),
    };
    engine.set_engine(ExecutionEngine::Row);
    let row_csv = match engine.execute_sql(sql).unwrap() {
        QueryResult::Rows { schema, chunks, .. } => format_csv(&schema, &chunks),
        _ => panic!("expected rows"),
    };
    assert_eq!(opt_csv, no_opt_csv);
    assert_eq!(opt_csv, row_csv);

    // Nested subquery pushdown + projection pruning
    engine.set_optimize(true);
    engine.set_engine(ExecutionEngine::Vectorized);
    let sub_sql = "
        SELECT col_0, net
        FROM (SELECT col_0, col_1 * 2 AS net, col_18 AS region, col_5, col_9 FROM wide) s
        WHERE col_0 >= 80 AND region = 'ASIA'
    ";
    let sub_exp = match engine
        .execute_sql(&format!("EXPLAIN ANALYZE {sub_sql}"))
        .unwrap()
    {
        QueryResult::Explain(s) => s,
        _ => panic!("expected explain"),
    };
    assert!(
        sub_exp.contains("cols=[col_0, col_1, col_18]"),
        "subquery should prune col_5/col_9:\n{sub_exp}"
    );
    assert!(
        sub_exp.contains("rg=4/3_pruned"),
        "subquery filter should push down to RowGroup pruning:\n{sub_exp}"
    );
    let sub_opt = match engine.execute_sql(sub_sql).unwrap() {
        QueryResult::Rows { schema, chunks, .. } => format_csv(&schema, &chunks),
        _ => panic!("expected rows"),
    };
    engine.set_optimize(false);
    let sub_no_opt = match engine.execute_sql(sub_sql).unwrap() {
        QueryResult::Rows { schema, chunks, .. } => format_csv(&schema, &chunks),
        _ => panic!("expected rows"),
    };
    assert_eq!(sub_opt, sub_no_opt);
}

#[test]
fn test_tpch_q6_16col_reads_only_4_columns_and_prunes_rgs() {
    let dir = TempDir::new().unwrap();
    let pq = dir.path().join("lineitem.parquet");
    write_lineitem_16col_parquet(&pq);

    let mut engine = Engine::new();
    engine.catalog_mut().register_file("lineitem", &pq).unwrap();

    let q6 = "
        SELECT SUM(l_extendedprice * l_discount) AS revenue
        FROM lineitem
        WHERE l_shipdate >= DATE '1994-01-01'
          AND l_shipdate < DATE '1994-01-01' + INTERVAL '1' YEAR
          AND l_discount BETWEEN 0.05 AND 0.07
          AND l_quantity < 24
    ";
    let exp = match engine.execute_sql(&format!("EXPLAIN ANALYZE {q6}")).unwrap() {
        QueryResult::Explain(s) => s,
        _ => panic!("expected explain"),
    };
    assert!(
        exp.contains("cols=[l_quantity, l_extendedprice, l_discount, l_shipdate]"),
        "expected exactly 4 columns scanned in 16-col lineitem:\n{exp}"
    );
    assert!(
        exp.contains("rg=3/2_pruned"),
        "expected 2 of 3 RowGroups pruned:\n{exp}"
    );

    let res = match engine.execute_sql(q6).unwrap() {
        QueryResult::Rows { schema, chunks, .. } => format_csv(&schema, &chunks),
        _ => panic!("expected rows"),
    };
    // 1994 rows with q < 24: (1000.00*0.05) + (2000.00*0.06) + (4000.00*0.07) = 50 + 120 + 280 = 450.0000
    assert_eq!(res, "revenue\n450.0000\n");
}

#[test]
fn test_boolean_simplification_left_join_safety_and_build_reorder() {
    let dir = TempDir::new().unwrap();
    let mut big = File::create(dir.path().join("big.csv")).unwrap();
    writeln!(big, "k,v").unwrap();
    for i in 0..200 {
        writeln!(big, "{i},{}", i * 10).unwrap();
    }
    let mut small = File::create(dir.path().join("small.csv")).unwrap();
    writeln!(small, "k,tag").unwrap();
    writeln!(small, "1,hit").unwrap();
    writeln!(small, "2,hit").unwrap();

    let mut engine = Engine::new();
    engine.catalog_mut().register_file("big", &dir.path().join("big.csv")).unwrap();
    engine.catalog_mut().register_file("small", &dir.path().join("small.csv")).unwrap();

    // WHERE TRUE eliminates Filter operator completely
    let exp_true = match engine
        .execute_sql("EXPLAIN PHYSICAL SELECT k FROM small WHERE TRUE")
        .unwrap()
    {
        QueryResult::Explain(s) => s,
        _ => panic!("expected explain"),
    };
    assert!(
        !exp_true.contains("Filter"),
        "WHERE TRUE should eliminate Filter:\n{exp_true}"
    );

    // WHERE k > 1 AND (1 = 1) simplifies away the tautology
    let exp_simp = match engine
        .execute_sql("EXPLAIN LOGICAL SELECT k FROM small WHERE k > 1 AND (1 = 1)")
        .unwrap()
    {
        QueryResult::Explain(s) => s,
        _ => panic!("expected explain"),
    };
    assert!(
        !exp_simp.contains("AND"),
        "tautology should simplify away:\n{exp_simp}"
    );

    // InnerJoin with smaller right table chooses build=Right
    let join_sql = "SELECT big.k, small.tag FROM big INNER JOIN small ON big.k = small.k";
    let exp_join = match engine
        .execute_sql(&format!("EXPLAIN PHYSICAL {join_sql}"))
        .unwrap()
    {
        QueryResult::Explain(s) => s,
        _ => panic!("expected explain"),
    };
    assert!(
        exp_join.contains("build=Right"),
        "expected smaller right table as build side:\n{exp_join}"
    );

    // LEFT JOIN right-side WHERE predicate stays ABOVE join (filters out unmatched NULL rows)
    let lj_sql = "SELECT small.k, big.v FROM small LEFT JOIN big ON small.k = big.k WHERE big.v IS NULL";
    let lj_out = match engine.execute_sql(lj_sql).unwrap() {
        QueryResult::Rows { schema, chunks, .. } => format_csv(&schema, &chunks),
        _ => panic!("expected rows"),
    };
    assert_eq!(lj_out, "k,v\n");
}
