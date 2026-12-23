use parquet::basic::Compression;
use parquet::column::writer::ColumnWriter;
use parquet::data_type::{ByteArray, FixedLenByteArray};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;
use vec_sql::cli::format_csv;
use vec_sql::types::{format_date32, format_decimal, parse_date32};
use vec_sql::{Engine, ExecutionEngine, QueryResult};

#[derive(Clone)]
struct CustRow {
    custkey: i64,
    mktsegment: &'static str,
}

#[derive(Clone)]
struct OrderRow {
    orderkey: i64,
    custkey: i64,
    orderdate: i32,
    shippriority: i64,
}

#[derive(Clone)]
struct LineRow {
    orderkey: i64,
    quantity: i64,       // scale 2 (e.g., 1700 = 17.00)
    extendedprice: i64,  // scale 2
    discount: i64,       // scale 2
    tax: i64,            // scale 2
    returnflag: &'static str,
    linestatus: &'static str,
    shipdate: i32,
}

fn build_fixture() -> (Vec<CustRow>, Vec<OrderRow>, Vec<LineRow>) {
    let customers = vec![
        CustRow { custkey: 1, mktsegment: "BUILDING" },
        CustRow { custkey: 2, mktsegment: "AUTOMOBILE" },
        CustRow { custkey: 3, mktsegment: "BUILDING" },
        CustRow { custkey: 4, mktsegment: "MACHINERY" },
        CustRow { custkey: 5, mktsegment: "BUILDING" },
    ];

    let d = |s: &str| parse_date32(s).unwrap();
    let orders = vec![
        OrderRow { orderkey: 101, custkey: 1, orderdate: d("1995-03-01"), shippriority: 0 },
        OrderRow { orderkey: 102, custkey: 1, orderdate: d("1995-03-14"), shippriority: 1 },
        OrderRow { orderkey: 103, custkey: 2, orderdate: d("1995-01-10"), shippriority: 0 }, // AUTOMOBILE (excluded)
        OrderRow { orderkey: 104, custkey: 3, orderdate: d("1995-03-15"), shippriority: 0 }, // boundary = excluded (< '1995-03-15')
        OrderRow { orderkey: 105, custkey: 3, orderdate: d("1995-02-20"), shippriority: 2 },
        OrderRow { orderkey: 106, custkey: 5, orderdate: d("1995-02-20"), shippriority: 0 },
    ];

    let lineitems = vec![
        // RowGroup 0: 1994 dates (hits Q6 + Q1 + excluded from Q3)
        LineRow { orderkey: 101, quantity: 1000, extendedprice: 100000, discount: 5, tax: 2, returnflag: "A", linestatus: "F", shipdate: d("1994-01-01") }, // Q6 in (1994-01-01, d=0.05, q=10)
        LineRow { orderkey: 101, quantity: 2300, extendedprice: 250050, discount: 7, tax: 4, returnflag: "A", linestatus: "F", shipdate: d("1994-06-15") }, // Q6 in (d=0.07, q=23)
        LineRow { orderkey: 102, quantity: 2400, extendedprice: 300000, discount: 6, tax: 3, returnflag: "N", linestatus: "O", shipdate: d("1994-08-20") }, // Q6 out (q=24)
        LineRow { orderkey: 103, quantity: 1200, extendedprice: 150000, discount: 4, tax: 8, returnflag: "R", linestatus: "F", shipdate: d("1994-12-31") }, // Q6 out (d=0.04)
        LineRow { orderkey: 104, quantity: 1500, extendedprice: 180000, discount: 6, tax: 1, returnflag: "N", linestatus: "O", shipdate: d("1995-01-01") }, // Q6 out (1995-01-01 boundary)
        // RowGroup 1: 1995-1998 dates (hits Q3 + Q1 boundaries)
        LineRow { orderkey: 101, quantity: 2000, extendedprice: 400000, discount: 10, tax: 5, returnflag: "A", linestatus: "F", shipdate: d("1995-03-16") }, // Q3 in
        LineRow { orderkey: 101, quantity: 1000, extendedprice: 200000, discount: 5, tax: 5, returnflag: "N", linestatus: "O", shipdate: d("1995-03-15") },  // Q3 boundary excluded (> '1995-03-15')
        LineRow { orderkey: 102, quantity: 1800, extendedprice: 550025, discount: 2, tax: 6, returnflag: "N", linestatus: "O", shipdate: d("1995-04-01") },  // Q3 in
        LineRow { orderkey: 105, quantity: 3000, extendedprice: 900000, discount: 8, tax: 7, returnflag: "R", linestatus: "F", shipdate: d("1996-02-29") },  // Q3 in (leap day!)
        LineRow { orderkey: 106, quantity: 3000, extendedprice: 900000, discount: 8, tax: 7, returnflag: "R", linestatus: "F", shipdate: d("1998-09-02") },  // Q1 boundary INCLUDED (1998-12-01 - 90 DAY = 1998-09-02)
        LineRow { orderkey: 106, quantity: 5000, extendedprice: 999900, discount: 1, tax: 1, returnflag: "R", linestatus: "F", shipdate: d("1998-09-03") },  // Q1 boundary EXCLUDED
    ];

    (customers, orders, lineitems)
}

fn write_csv_fixtures(dir: &Path, c: &[CustRow], o: &[OrderRow], l: &[LineRow]) {
    let mut fc = File::create(dir.join("customer.csv")).unwrap();
    writeln!(fc, "c_custkey,c_mktsegment").unwrap();
    for r in c {
        writeln!(fc, "{},{}", r.custkey, r.mktsegment).unwrap();
    }

    let mut fo = File::create(dir.join("orders.csv")).unwrap();
    writeln!(fo, "o_orderkey,o_custkey,o_orderdate,o_shippriority").unwrap();
    for r in o {
        writeln!(
            fo,
            "{},{},{},{}",
            r.orderkey,
            r.custkey,
            format_date32(r.orderdate),
            r.shippriority
        )
        .unwrap();
    }

    let mut fl = File::create(dir.join("lineitem.csv")).unwrap();
    writeln!(
        fl,
        "l_orderkey,l_quantity,l_extendedprice,l_discount,l_tax,l_returnflag,l_linestatus,l_shipdate"
    )
    .unwrap();
    for r in l {
        writeln!(
            fl,
            "{},{},{},{},{},{},{},{}",
            r.orderkey,
            format_decimal(r.quantity, 2),
            format_decimal(r.extendedprice, 2),
            format_decimal(r.discount, 2),
            format_decimal(r.tax, 2),
            r.returnflag,
            r.linestatus,
            format_date32(r.shipdate)
        )
        .unwrap();
    }
}

fn write_parquet_fixtures(dir: &Path, c: &[CustRow], o: &[OrderRow], l: &[LineRow]) {
    let props = Arc::new(
        WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build(),
    );

    // customer.parquet
    {
        let schema = Arc::new(
            parse_message_type(
                "message customer {
                    REQUIRED INT64 c_custkey;
                    REQUIRED BYTE_ARRAY c_mktsegment (UTF8);
                }",
            )
            .unwrap(),
        );
        let mut w = SerializedFileWriter::new(File::create(dir.join("customer.parquet")).unwrap(), schema, Arc::clone(&props)).unwrap();
        let mut rg = w.next_row_group().unwrap();
        let mut col = rg.next_column().unwrap().unwrap();
        if let ColumnWriter::Int64ColumnWriter(cw) = col.untyped() {
            cw.write_batch(&c.iter().map(|r| r.custkey).collect::<Vec<_>>(), None, None).unwrap();
        }
        col.close().unwrap();
        let mut col = rg.next_column().unwrap().unwrap();
        if let ColumnWriter::ByteArrayColumnWriter(cw) = col.untyped() {
            let ba: Vec<ByteArray> = c.iter().map(|r| ByteArray::from(r.mktsegment)).collect();
            cw.write_batch(&ba, None, None).unwrap();
        }
        col.close().unwrap();
        rg.close().unwrap();
        w.close().unwrap();
    }

    // orders.parquet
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
        let mut col = rg.next_column().unwrap().unwrap();
        if let ColumnWriter::Int64ColumnWriter(cw) = col.untyped() {
            cw.write_batch(&o.iter().map(|r| r.orderkey).collect::<Vec<_>>(), None, None).unwrap();
        }
        col.close().unwrap();
        let mut col = rg.next_column().unwrap().unwrap();
        if let ColumnWriter::Int64ColumnWriter(cw) = col.untyped() {
            cw.write_batch(&o.iter().map(|r| r.custkey).collect::<Vec<_>>(), None, None).unwrap();
        }
        col.close().unwrap();
        let mut col = rg.next_column().unwrap().unwrap();
        if let ColumnWriter::Int32ColumnWriter(cw) = col.untyped() {
            cw.write_batch(&o.iter().map(|r| r.orderdate).collect::<Vec<_>>(), None, None).unwrap();
        }
        col.close().unwrap();
        let mut col = rg.next_column().unwrap().unwrap();
        if let ColumnWriter::Int64ColumnWriter(cw) = col.untyped() {
            cw.write_batch(&o.iter().map(|r| r.shippriority).collect::<Vec<_>>(), None, None).unwrap();
        }
        col.close().unwrap();
        rg.close().unwrap();
        w.close().unwrap();
    }

    // lineitem.parquet (split into 2 RowGroups: 1994-early1995 vs later1995-1998 for RowGroup pruning!)
    {
        let schema = Arc::new(
            parse_message_type(
                "message lineitem {
                    REQUIRED INT64 l_orderkey;
                    REQUIRED FIXED_LEN_BYTE_ARRAY (8) l_quantity (DECIMAL(15, 2));
                    REQUIRED FIXED_LEN_BYTE_ARRAY (8) l_extendedprice (DECIMAL(15, 2));
                    REQUIRED FIXED_LEN_BYTE_ARRAY (8) l_discount (DECIMAL(15, 2));
                    REQUIRED FIXED_LEN_BYTE_ARRAY (8) l_tax (DECIMAL(15, 2));
                    REQUIRED BYTE_ARRAY l_returnflag (UTF8);
                    REQUIRED BYTE_ARRAY l_linestatus (UTF8);
                    REQUIRED INT32 l_shipdate (DATE);
                }",
            )
            .unwrap(),
        );
        let mut w = SerializedFileWriter::new(File::create(dir.join("lineitem.parquet")).unwrap(), schema, props).unwrap();
        for slice in [&l[..5], &l[5..]] {
            let mut rg = w.next_row_group().unwrap();
            let mut col = rg.next_column().unwrap().unwrap();
            if let ColumnWriter::Int64ColumnWriter(cw) = col.untyped() {
                cw.write_batch(&slice.iter().map(|r| r.orderkey).collect::<Vec<_>>(), None, None).unwrap();
            }
            col.close().unwrap();
            for mapper in [
                (|r: &LineRow| r.quantity) as fn(&LineRow) -> i64,
                |r: &LineRow| r.extendedprice,
                |r: &LineRow| r.discount,
                |r: &LineRow| r.tax,
            ] {
                let mut col = rg.next_column().unwrap().unwrap();
                let ba: Vec<FixedLenByteArray> = slice
                    .iter()
                    .map(|r| FixedLenByteArray::from(mapper(r).to_be_bytes().to_vec()))
                    .collect();
                if let ColumnWriter::FixedLenByteArrayColumnWriter(cw) = col.untyped() {
                    cw.write_batch(&ba, None, None).unwrap();
                }
                col.close().unwrap();
            }
            let mut col = rg.next_column().unwrap().unwrap();
            if let ColumnWriter::ByteArrayColumnWriter(cw) = col.untyped() {
                let ba: Vec<ByteArray> = slice.iter().map(|r| ByteArray::from(r.returnflag)).collect();
                cw.write_batch(&ba, None, None).unwrap();
            }
            col.close().unwrap();
            let mut col = rg.next_column().unwrap().unwrap();
            if let ColumnWriter::ByteArrayColumnWriter(cw) = col.untyped() {
                let ba: Vec<ByteArray> = slice.iter().map(|r| ByteArray::from(r.linestatus)).collect();
                cw.write_batch(&ba, None, None).unwrap();
            }
            col.close().unwrap();
            let mut col = rg.next_column().unwrap().unwrap();
            if let ColumnWriter::Int32ColumnWriter(cw) = col.untyped() {
                cw.write_batch(&slice.iter().map(|r| r.shipdate).collect::<Vec<_>>(), None, None).unwrap();
            }
            col.close().unwrap();
            rg.close().unwrap();
        }
        w.close().unwrap();
    }
}

fn run_query_csv(engine: &mut Engine, sql: &str) -> String {
    match engine.execute_sql(sql).unwrap() {
        QueryResult::Rows { schema, chunks, .. } => format_csv(&schema, &chunks),
        QueryResult::Explain(s) => panic!("unexpected explain: {s}"),
    }
}

const TPCH_Q1: &str = "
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

const TPCH_Q3: &str = "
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
ORDER BY revenue DESC, o_orderdate
LIMIT 10
";

const TPCH_Q6: &str = "
SELECT
    SUM(l_extendedprice * l_discount) AS revenue
FROM lineitem
WHERE l_shipdate >= DATE '1994-01-01'
  AND l_shipdate < DATE '1994-01-01' + INTERVAL '1' YEAR
  AND l_discount BETWEEN 0.05 AND 0.07
  AND l_quantity < 24
";

#[test]
fn test_tpch_q1_q3_q6_parquet_csv_row_and_oracle_parity() {
    let dir = TempDir::new().unwrap();
    let (c, o, l) = build_fixture();
    write_csv_fixtures(dir.path(), &c, &o, &l);
    write_parquet_fixtures(dir.path(), &c, &o, &l);

    let mut pq_engine = Engine::new();
    pq_engine.catalog_mut().register_file("customer", &dir.path().join("customer.parquet")).unwrap();
    pq_engine.catalog_mut().register_file("orders", &dir.path().join("orders.parquet")).unwrap();
    pq_engine.catalog_mut().register_file("lineitem", &dir.path().join("lineitem.parquet")).unwrap();

    let mut csv_engine = Engine::new();
    csv_engine.catalog_mut().register_file("customer", &dir.path().join("customer.csv")).unwrap();
    csv_engine.catalog_mut().register_file("orders", &dir.path().join("orders.csv")).unwrap();
    csv_engine.catalog_mut().register_file("lineitem", &dir.path().join("lineitem.csv")).unwrap();

    // Independent exact i128 oracle checks
    let q1_cutoff = parse_date32("1998-09-02").unwrap();
    let mut q1_groups: BTreeMap<(&str, &str), (i128, i128, i128, i128, i64)> = BTreeMap::new();
    for r in &l {
        if r.shipdate <= q1_cutoff {
            let e = q1_groups.entry((r.returnflag, r.linestatus)).or_default();
            let disc_price = i128::from(r.extendedprice) * i128::from(100 - r.discount);
            let charge = disc_price * i128::from(100 + r.tax);
            e.0 += i128::from(r.quantity);
            e.1 += i128::from(r.extendedprice);
            e.2 += disc_price;
            e.3 += charge;
            e.4 += 1;
        }
    }
    let expected_q6: i128 = l
        .iter()
        .filter(|r| {
            r.shipdate >= parse_date32("1994-01-01").unwrap()
                && r.shipdate < parse_date32("1995-01-01").unwrap()
                && r.discount >= 5
                && r.discount <= 7
                && r.quantity < 2400
        })
        .map(|r| i128::from(r.extendedprice) * i128::from(r.discount))
        .sum();

    for (name, sql) in [("Q1", TPCH_Q1), ("Q3", TPCH_Q3), ("Q6", TPCH_Q6)] {
        pq_engine.set_engine(ExecutionEngine::Vectorized);
        let pq_vec = run_query_csv(&mut pq_engine, sql);

        csv_engine.set_engine(ExecutionEngine::Vectorized);
        let csv_vec = run_query_csv(&mut csv_engine, sql);

        pq_engine.set_engine(ExecutionEngine::Row);
        let pq_row = run_query_csv(&mut pq_engine, sql);

        assert_eq!(pq_vec, csv_vec, "{name}: Parquet vs CSV mismatch");
        assert_eq!(pq_vec, pq_row, "{name}: Vectorized vs RowVolcano mismatch");
    }

    // Verify exact oracle numbers
    pq_engine.set_engine(ExecutionEngine::Vectorized);
    let q6_out = run_query_csv(&mut pq_engine, TPCH_Q6);
    assert_eq!(
        q6_out.lines().nth(1).unwrap(),
        vec_sql::types::format_decimal128(expected_q6, 4)
    );

    let q1_out = run_query_csv(&mut pq_engine, TPCH_Q1);
    assert_eq!(q1_out.lines().count(), 1 + q1_groups.len());
    for (line, ((rf, ls), (sq, sp, sdp, sc, cnt))) in q1_out.lines().skip(1).zip(q1_groups.iter()) {
        let cols: Vec<&str> = line.split(',').collect();
        assert_eq!(cols[0], *rf);
        assert_eq!(cols[1], *ls);
        assert_eq!(cols[2], vec_sql::types::format_decimal128(*sq, 2));
        assert_eq!(cols[3], vec_sql::types::format_decimal128(*sp, 2));
        assert_eq!(cols[4], vec_sql::types::format_decimal128(*sdp, 4));
        assert_eq!(cols[5], vec_sql::types::format_decimal128(*sc, 6));
        assert_eq!(cols[9], cnt.to_string());
    }

    // Verify EXPLAIN ANALYZE on Q3 proves comma-join fusion + TopN fusion
    let q3_explain = match pq_engine
        .execute_sql(&format!("EXPLAIN ANALYZE {TPCH_Q3}"))
        .unwrap()
    {
        QueryResult::Explain(s) => s,
        _ => panic!("expected explain"),
    };
    assert!(q3_explain.contains("TopN"), "expected TopN in:\n{q3_explain}");
    assert!(q3_explain.contains("HashAggregate"), "expected HashAggregate in:\n{q3_explain}");
    assert_eq!(q3_explain.matches("HashJoin").count(), 2, "expected 2 HashJoins in:\n{q3_explain}");

    // Verify EXPLAIN ANALYZE on Q6 proves GlobalAggregate + RowGroup pruning
    let q6_explain = match pq_engine
        .execute_sql(&format!("EXPLAIN ANALYZE {TPCH_Q6}"))
        .unwrap()
    {
        QueryResult::Explain(s) => s,
        _ => panic!("expected explain"),
    };
    assert!(q6_explain.contains("GlobalAggregate"), "expected GlobalAggregate in:\n{q6_explain}");
    assert!(q6_explain.contains("rg=2/1_pruned"), "expected 1 pruned RowGroup in:\n{q6_explain}");
}

#[test]
fn test_left_join_null_keys_group_nulls_and_empty_global_agg() {
    let dir = TempDir::new().unwrap();
    let mut left = File::create(dir.path().join("l.csv")).unwrap();
    writeln!(left, "k,v").unwrap();
    writeln!(left, "1,10").unwrap();
    writeln!(left, "2,20").unwrap();
    writeln!(left, ",30").unwrap();

    let mut right = File::create(dir.path().join("r.csv")).unwrap();
    writeln!(right, "k,tag").unwrap();
    writeln!(right, "1,one").unwrap();
    writeln!(right, ",null_tag").unwrap();

    let mut engine = Engine::new();
    engine.catalog_mut().register_file("l", &dir.path().join("l.csv")).unwrap();
    engine.catalog_mut().register_file("r", &dir.path().join("r.csv")).unwrap();

    // LEFT JOIN: NULL = NULL must NOT match; unmatched rows keep NULL on right side
    let lj_sql = "SELECT l.k, l.v, r.tag FROM l LEFT JOIN r ON l.k = r.k ORDER BY l.v";
    engine.set_engine(ExecutionEngine::Vectorized);
    let lj_vec = run_query_csv(&mut engine, lj_sql);
    engine.set_engine(ExecutionEngine::Row);
    let lj_row = run_query_csv(&mut engine, lj_sql);
    assert_eq!(lj_vec, lj_row);
    assert_eq!(lj_vec, "k,v,tag\n1,10,one\n2,20,\n,30,\n");

    // GROUP BY with NULLs merges into single group
    let gb_sql = "SELECT k, SUM(v) AS sv, COUNT(*) AS cnt FROM l GROUP BY k ORDER BY k NULLS FIRST";
    engine.set_engine(ExecutionEngine::Vectorized);
    let gb_vec = run_query_csv(&mut engine, gb_sql);
    assert_eq!(gb_vec, "k,sv,cnt\n,30,1\n1,10,1\n2,20,1\n");

    // Empty GlobalAggregate returns 1 row: COUNT(*)=0, SUM=NULL
    let empty_sql = "SELECT COUNT(*) AS c, SUM(v) AS s, AVG(v) AS a, MIN(v) AS mn FROM l WHERE v > 999";
    let empty_vec = run_query_csv(&mut engine, empty_sql);
    assert_eq!(empty_vec, "c,s,a,mn\n0,,,\n");

    // HAVING + SELECT DISTINCT + TopN OFFSET
    let hav_sql = "SELECT DISTINCT k FROM l WHERE k IS NOT NULL ORDER BY k DESC LIMIT 1 OFFSET 1";
    let hav_vec = run_query_csv(&mut engine, hav_sql);
    assert_eq!(hav_vec, "k\n1\n");
}
