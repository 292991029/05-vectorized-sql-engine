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
use tempfile::NamedTempFile;
use vec_sql::cli::{OutputFormat, ReplConfig, format_csv, format_table, run_repl};
use vec_sql::types::{ScalarValue, parse_date32};
use vec_sql::{Engine, QueryResult};

fn write_sample_parquet(path: &Path) {
    let schema_str = "
        message lineitem_sample {
            REQUIRED INT64 l_orderkey;
            OPTIONAL INT32 l_shipdate (DATE);
            OPTIONAL FIXED_LEN_BYTE_ARRAY (8) l_extendedprice (DECIMAL(15, 2));
            OPTIONAL FIXED_LEN_BYTE_ARRAY (8) l_discount (DECIMAL(15, 2));
            OPTIONAL BYTE_ARRAY l_returnflag (UTF8);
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

    // RowGroup 0: 1994 dates
    {
        let mut rg = writer.next_row_group().unwrap();
        let mut c = rg.next_column().unwrap().unwrap();
        if let ColumnWriter::Int64ColumnWriter(w) = c.untyped() {
            w.write_batch(&[1, 2, 3], None, None).unwrap();
        }
        c.close().unwrap();

        let mut c = rg.next_column().unwrap().unwrap();
        if let ColumnWriter::Int32ColumnWriter(w) = c.untyped() {
            w.write_batch(
                &[
                    parse_date32("1994-03-01").unwrap(),
                    parse_date32("1994-08-15").unwrap(),
                ],
                Some(&[1, 0, 1]),
                None,
            )
            .unwrap();
        }
        c.close().unwrap();

        let mut c = rg.next_column().unwrap().unwrap();
        let prices: Vec<FixedLenByteArray> = [10000_i64, 20000, 30000]
            .into_iter()
            .map(|p| FixedLenByteArray::from(p.to_be_bytes().to_vec()))
            .collect();
        if let ColumnWriter::FixedLenByteArrayColumnWriter(w) = c.untyped() {
            w.write_batch(&prices, Some(&[1, 1, 1]), None).unwrap();
        }
        c.close().unwrap();

        let mut c = rg.next_column().unwrap().unwrap();
        let disc: Vec<FixedLenByteArray> = [5_i64, 7, 10]
            .into_iter()
            .map(|p| FixedLenByteArray::from(p.to_be_bytes().to_vec()))
            .collect();
        if let ColumnWriter::FixedLenByteArrayColumnWriter(w) = c.untyped() {
            w.write_batch(&disc, Some(&[1, 1, 1]), None).unwrap();
        }
        c.close().unwrap();

        let mut c = rg.next_column().unwrap().unwrap();
        let flags: Vec<ByteArray> = ["N", "R", "A"].into_iter().map(ByteArray::from).collect();
        if let ColumnWriter::ByteArrayColumnWriter(w) = c.untyped() {
            w.write_batch(&flags, Some(&[1, 1, 1]), None).unwrap();
        }
        c.close().unwrap();
        rg.close().unwrap();
    }

    // RowGroup 1: 1998 dates
    {
        let mut rg = writer.next_row_group().unwrap();
        let mut c = rg.next_column().unwrap().unwrap();
        if let ColumnWriter::Int64ColumnWriter(w) = c.untyped() {
            w.write_batch(&[100, 101], None, None).unwrap();
        }
        c.close().unwrap();

        let mut c = rg.next_column().unwrap().unwrap();
        if let ColumnWriter::Int32ColumnWriter(w) = c.untyped() {
            w.write_batch(
                &[
                    parse_date32("1998-06-01").unwrap(),
                    parse_date32("1998-11-01").unwrap(),
                ],
                Some(&[1, 1]),
                None,
            )
            .unwrap();
        }
        c.close().unwrap();

        let mut c = rg.next_column().unwrap().unwrap();
        let prices: Vec<FixedLenByteArray> = [50050_i64, 75025]
            .into_iter()
            .map(|p| FixedLenByteArray::from(p.to_be_bytes().to_vec()))
            .collect();
        if let ColumnWriter::FixedLenByteArrayColumnWriter(w) = c.untyped() {
            w.write_batch(&prices, Some(&[1, 1]), None).unwrap();
        }
        c.close().unwrap();

        let mut c = rg.next_column().unwrap().unwrap();
        let disc: Vec<FixedLenByteArray> = [6_i64, 4]
            .into_iter()
            .map(|p| FixedLenByteArray::from(p.to_be_bytes().to_vec()))
            .collect();
        if let ColumnWriter::FixedLenByteArrayColumnWriter(w) = c.untyped() {
            w.write_batch(&disc, Some(&[1, 1]), None).unwrap();
        }
        c.close().unwrap();

        let mut c = rg.next_column().unwrap().unwrap();
        let flags: Vec<ByteArray> = ["N", "A"].into_iter().map(ByteArray::from).collect();
        if let ColumnWriter::ByteArrayColumnWriter(w) = c.untyped() {
            w.write_batch(&flags, Some(&[1, 1]), None).unwrap();
        }
        c.close().unwrap();
        rg.close().unwrap();
    }

    writer.close().unwrap();
}

#[test]
fn test_e2e_csv_filter_expr_limit_offset() {
    let mut csv = NamedTempFile::with_suffix(".csv").unwrap();
    writeln!(csv, "id,price,disc,name,shipdate").unwrap();
    writeln!(csv, "1,100.50,0.05,alpha,1994-03-01").unwrap();
    writeln!(csv, "2,200.00,0.06,beta,1994-06-15").unwrap();
    writeln!(csv, "3,300.00,0.08,gamma,1995-01-01").unwrap();
    writeln!(csv, "4,400.00,0.05,delta,1994-12-31").unwrap();
    writeln!(csv, "5,,0.05,epsilon,1994-07-01").unwrap();

    let mut engine = Engine::new();
    engine.catalog_mut().register_file("items", csv.path()).unwrap();

    let res = engine
        .execute_sql(
            "SELECT id, price * disc AS revenue, name \
             FROM items \
             WHERE shipdate >= DATE '1994-01-01' \
               AND shipdate < DATE '1994-01-01' + INTERVAL '1' YEAR \
               AND disc BETWEEN 0.05 AND 0.07 \
               AND price IS NOT NULL \
             LIMIT 2 OFFSET 1",
        )
        .unwrap();

    let QueryResult::Rows { schema, chunks, .. } = res else {
        panic!("expected rows");
    };
    let table = format_table(&schema, &chunks, Some(100));
    assert!(table.contains("beta"));
    assert!(table.contains("delta"));
    assert!(!table.contains("alpha"));
    assert!(!table.contains("gamma"));
    assert!(!table.contains("epsilon"));

    let csv_out = format_csv(&schema, &chunks);
    assert!(csv_out.contains("2,12.0000,beta"));
    assert!(csv_out.contains("4,20.0000,delta"));
}

#[test]
fn test_e2e_parquet_pruning_and_explain_analyze() {
    let pq = NamedTempFile::with_suffix(".parquet").unwrap();
    write_sample_parquet(pq.path());

    let mut engine = Engine::new();
    engine.catalog_mut().register_file("lineitem", pq.path()).unwrap();

    let res = engine
        .execute_sql(
            "EXPLAIN ANALYZE SELECT l_orderkey, l_extendedprice \
             FROM lineitem \
             WHERE l_shipdate >= DATE '1998-01-01' AND l_shipdate < DATE '1998-12-01' - INTERVAL '90' DAY",
        )
        .unwrap();
    let QueryResult::Explain(tree) = res else {
        panic!("expected explain text");
    };
    assert!(tree.contains("ParquetScan"), "tree was:\n{tree}");
    assert!(tree.contains("rg=2/1_pruned"), "expected 1 pruned RowGroup in:\n{tree}");

    // Verify actual filtered row
    let rows = engine
        .execute_sql(
            "SELECT l_orderkey, l_extendedprice \
             FROM lineitem \
             WHERE l_shipdate >= DATE '1998-01-01' AND l_shipdate < DATE '1998-12-01' - INTERVAL '90' DAY",
        )
        .unwrap();
    let QueryResult::Rows { chunks, .. } = rows else {
        panic!("expected rows");
    };
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].len(), 1);
    assert_eq!(chunks[0].value_at(0, 0), ScalarValue::Int64(100));
    assert_eq!(
        chunks[0].value_at(1, 0),
        ScalarValue::Decimal64 {
            value: 50050,
            precision: 15,
            scale: 2
        }
    );
}

#[test]
fn test_repl_meta_commands_piped() {
    let mut csv = NamedTempFile::with_suffix(".csv").unwrap();
    writeln!(csv, "k,v").unwrap();
    writeln!(csv, "a,10").unwrap();
    writeln!(csv, "b,20").unwrap();

    let script = format!(
        ".register t {}\n.tables\n.schema t\nSELECT k, v FROM t WHERE v >= 20;\n.exit\n",
        csv.path().display()
    );
    let mut engine = Engine::new();
    let mut out = Vec::new();
    run_repl(
        &mut engine,
        script.as_bytes(),
        &mut out,
        ReplConfig {
            format: OutputFormat::Csv,
            timer: false,
            max_table_rows: None,
        },
        false,
    )
    .unwrap();
    let text = String::from_utf8(out).unwrap();
    assert!(text.contains("Registered table 't'"));
    assert!(text.contains("v INT64 NULL"));
    assert!(text.contains("b,20"));
    assert!(!text.contains("a,10"));
}
