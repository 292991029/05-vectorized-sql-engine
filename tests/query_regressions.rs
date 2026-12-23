use std::io::Write;
use tempfile::NamedTempFile;
use vec_sql::baseline::eval_row_expr;
use vec_sql::cli::format_csv;
use vec_sql::sql::BoundExpr;
use vec_sql::storage::CsvTableSource;
use vec_sql::types::{LogicalType, ScalarValue};
use vec_sql::{Engine, EngineError, ExecutionEngine, QueryResult};

fn csv(contents: &str) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(".csv").unwrap();
    file.write_all(contents.as_bytes()).unwrap();
    file
}

fn check_modes(file: &NamedTempFile, check: impl Fn(&mut Engine)) {
    let mut engine = Engine::new();
    engine.catalog_mut().register_file("t", file.path()).unwrap();
    for mode in [ExecutionEngine::Vectorized, ExecutionEngine::Row] {
        engine.set_engine(mode);
        for optimize in [true, false] {
            engine.set_optimize(optimize);
            check(&mut engine);
        }
    }
}

fn assert_rows(engine: &mut Engine, sql: &str, expected: &str) {
    let QueryResult::Rows { schema, chunks, .. } = engine.execute_sql(sql).unwrap() else {
        panic!("expected rows for {sql}");
    };
    assert_eq!(format_csv(&schema, &chunks), expected, "{sql}");
}

#[test]
fn csv_decimal_scale_is_independent_of_input_order() {
    let zeros = "0.00\n".repeat(1000);
    for payload in [format!("{zeros}7.899\n"), format!("7.899\n{zeros}")] {
        let file = csv(&format!("amount\n{payload}"));
        check_modes(&file, |engine| {
            assert_rows(
                engine,
                "SELECT SUM(amount) AS total, COUNT(*) AS n FROM t",
                "total,n\n7.899,1001\n",
            );
            assert_rows(
                engine,
                "SELECT COUNT(*) AS n FROM t WHERE amount = 7.899",
                "n\n1\n",
            );
        });
    }
}

#[test]
fn csv_decimal_scale_covers_later_batches_and_direct_file_references() {
    let file = csv(&format!(
        "amount\n{}-7.899\n0.0001\n",
        "1.00\n".repeat(2050)
    ));
    let path = file
        .path()
        .to_string_lossy()
        .replace('\\', "/")
        .replace('\'', "''");
    let sql = format!("SELECT SUM(amount) AS total FROM '{path}'");
    check_modes(&file, |engine| {
        assert_rows(engine, &sql, "total\n2042.1011\n");
    });
}

#[test]
fn csv_decimal_preserves_declared_scale_when_whole_digits_fit() {
    let left = csv(&format!(
        "id,paid,other\n1,1.00,9999999999999999.99\n{}2,7.8990,0.0000000\n",
        "1,0.00,0.00\n".repeat(999)
    ));
    let right = csv(&format!(
        "id,price\n{}2,0.0091\n",
        "0,0.00\n".repeat(1000)
    ));
    check_modes(&left, |engine| {
        engine.catalog_mut().register_file("r", right.path()).unwrap();
        assert_rows(
            engine,
            "SELECT a.paid, a.other, b.price FROM (SELECT * FROM t WHERE id=2) a \
             JOIN (SELECT * FROM r WHERE id=2) b ON a.id=b.id",
            "paid,other,price\n7.8990,0.00,0.0091\n",
        );
    });
}

#[test]
fn csv_fixed_schema_rejects_loss_but_accepts_extra_trailing_zeros() {
    let mut file = csv("amount\n0.00\n");
    let source = CsvTableSource::open(file.path()).unwrap();
    writeln!(file, "7.899").unwrap();
    let mut reader = source.scan(None).unwrap();
    assert!(matches!(
        reader.next_chunk(),
        Err(EngineError::StorageError(message)) if message.contains("lose precision")
    ));

    let mut file = csv("amount\n0.00\n");
    let source = CsvTableSource::open(file.path()).unwrap();
    writeln!(file, "-7.8900").unwrap();
    let mut reader = source.scan(None).unwrap();
    let chunk = reader.next_chunk().unwrap().unwrap();
    assert_eq!(chunk.value_at(0, 1).format_display(), "-7.89");
}

#[test]
fn csv_decimal_overflow_returns_a_clear_error() {
    let file = csv(&format!(
        "amount\n9999999999999999.99\n{}7.899\n",
        "0.00\n".repeat(999)
    ));
    let error = CsvTableSource::open(file.path()).unwrap_err();
    assert!(error.to_string().contains("decimal overflow"), "{error}");
}

#[test]
fn csv_decimal_scale_is_fixed_before_limit_and_first_batch_arithmetic() {
    for tail in ["0.01\n7.899\n", "7.899\n0.01\n"] {
        let file = csv(&format!("amt\n{}{tail}", "0.01\n".repeat(2047)));
        let source = CsvTableSource::open(file.path()).unwrap();
        assert!(matches!(
            source.schema.columns[0].data_type,
            LogicalType::Decimal64 { scale: 3, .. }
        ));
        let path = file
            .path()
            .to_string_lossy()
            .replace('\\', "/")
            .replace('\'', "''");
        let direct = format!("SELECT amt FROM '{path}' WHERE amt/2=0 LIMIT 1");
        check_modes(&file, |engine| {
            assert_rows(engine, "SELECT amt FROM t WHERE amt/2=0", "amt\n");
            assert_rows(engine, "SELECT amt FROM t WHERE amt/2=0 LIMIT 1", "amt\n");
            assert_rows(engine, &direct, "amt\n");
            assert_rows(
                engine,
                "SELECT SUM(1/(amt/2)) AS s FROM t",
                "s\n409600.253\n",
            );
        });
    }
}

#[test]
fn csv_without_decimal_columns_stops_inference_at_the_sample_boundary() {
    // If type inference parses past the sample, this malformed final row fails open.
    let file = csv(&format!("id\n{}\"unterminated\n", "42\n".repeat(1000)));
    let source = CsvTableSource::open(file.path()).unwrap();
    assert_eq!(source.schema.columns[0].data_type, LogicalType::Int64);
    assert!(source.scan(None).unwrap().next_chunk().is_err());
}

#[test]
fn distinct_sort_reuses_projected_keys() {
    let file = csv("id,g\n2,a\n1,b\n2,a\n3,c\n");
    check_modes(&file, |engine| {
        assert_rows(
            engine,
            "SELECT DISTINCT t.id FROM t ORDER BY t.id DESC",
            "id\n3\n2\n1\n",
        );
        assert_rows(
            engine,
            "SELECT DISTINCT id + 1 AS x FROM t ORDER BY t.id + 1 DESC LIMIT 2",
            "x\n4\n3\n",
        );
        assert_rows(
            engine,
            "SELECT DISTINCT MAX(id) AS m FROM t GROUP BY g ORDER BY MAX(id) DESC",
            "m\n3\n2\n1\n",
        );
        assert_rows(engine, "SELECT id FROM t ORDER BY g", "id\n2\n2\n1\n3\n");
    });
}

#[test]
fn distinct_rejects_unprojected_sort_keys_before_execution() {
    let file = csv("id,g\n2,a\n1,b\n2,c\n");
    check_modes(&file, |engine| {
        for sql in [
            "SELECT DISTINCT id FROM t ORDER BY g",
            "SELECT DISTINCT MAX(id) FROM t GROUP BY g ORDER BY g",
        ] {
            assert!(matches!(
                engine.execute_sql(sql),
                Err(EngineError::BindError(message)) if message.contains("ORDER BY")
            ));
        }
    });
    let invalid = BoundExpr::ColumnRef {
        index: 1,
        name: "missing".to_owned(),
        data_type: LogicalType::Int64,
    };
    assert!(matches!(
        eval_row_expr(&invalid, &[ScalarValue::Int64(1)]),
        Err(EngineError::ExecutionError(_))
    ));
}

#[test]
fn case_only_evaluates_the_first_matching_branch() {
    let file = csv("id\n1\n2\n3\n");
    check_modes(&file, |engine| {
        assert_rows(
            engine,
            "SELECT CASE WHEN id=1 THEN 0 ELSE 10/(id-1) END AS safe FROM t",
            "safe\n0\n10\n5\n",
        );
        assert_rows(
            engine,
            "SELECT CASE WHEN id=1 THEN 5 WHEN 10/(id-1)>7 THEN 4/(id-3) END AS x FROM t",
            "x\n5\n-4\n\n",
        );
        assert_rows(
            engine,
            "SELECT CASE WHEN TRUE THEN id ELSE 1/0 END AS x FROM t",
            "x\n1\n2\n3\n",
        );
        let error = engine
            .execute_sql("SELECT CASE WHEN id=1 THEN 1/0 END FROM t")
            .unwrap_err();
        assert!(error.to_string().contains("division by zero"));
    });
}

#[test]
fn nested_case_composes_with_where_and_nulls() {
    let file = csv("id,v\n0,0\n1,\n2,0\n3,5\n4,0\n5,2\n");
    check_modes(&file, |engine| {
        assert_rows(
            engine,
            "SELECT id, CASE WHEN v=0 THEN 99 ELSE CASE WHEN v IS NULL THEN -1 ELSE 10/v END END AS x \
             FROM t WHERE id>0 AND id<>4",
            "id,x\n1,-1\n2,99\n3,2\n5,5\n",
        );
    });
}

#[test]
fn right_join_preserves_sql_column_order_and_qualifiers() {
    let left = csv("id,name,qty\n1,A,8\n2,B,1\n");
    let right = csv("id,minimum\n1,3\n2,2\n3,9\n");
    check_modes(&left, |engine| {
        engine.catalog_mut().register_file("r", right.path()).unwrap();
        assert_rows(
            engine,
            "SELECT * FROM t a RIGHT JOIN r b ON a.id=b.id AND a.qty>b.minimum ORDER BY b.id",
            "id,name,qty,id,minimum\n1,A,8,1,3\n,,,2,2\n,,,3,9\n",
        );
        assert_rows(
            engine,
            "SELECT b.*, a.* FROM t a RIGHT OUTER JOIN r b ON a.id=b.id \
             WHERE b.id>1 ORDER BY b.id",
            "id,minimum,id,name,qty\n2,2,2,B,1\n3,9,,,\n",
        );
        assert_rows(
            engine,
            "SELECT s.name, s.minimum FROM (SELECT * FROM t RIGHT JOIN r ON t.id=r.id) s \
             WHERE s.name IS NULL",
            "name,minimum\n,9\n",
        );
    });
}

#[test]
fn csv_decimal_column_widens_to_utf8_or_float_after_sample_boundary() {
    let zeros = "0.00\n".repeat(1000);

    // Late string value widens Decimal64 -> Utf8 regardless of row order.
    for payload in [format!("{zeros}N/A\n"), format!("N/A\n{zeros}")] {
        let file = csv(&format!("val\n{payload}"));
        let src = CsvTableSource::open(file.path()).unwrap();
        assert_eq!(src.schema.columns[0].data_type, LogicalType::Utf8);
        check_modes(&file, |engine| {
            assert_rows(
                engine,
                "SELECT val, COUNT(*) AS n FROM t WHERE val = 'N/A' GROUP BY val",
                "val,n\nN/A,1\n",
            );
        });
    }

    // Late scientific notation widens Decimal64 -> Float64 regardless of row order.
    for payload in [format!("{zeros}1e-5\n"), format!("1e-5\n{zeros}")] {
        let file = csv(&format!("val\n{payload}"));
        let src = CsvTableSource::open(file.path()).unwrap();
        assert_eq!(src.schema.columns[0].data_type, LogicalType::Float64);
    }

    // Genuine 19+ digit decimal overflow still fails cleanly.
    let overflow = csv(&format!("val\n{zeros}1234567890123456789\n"));
    let err = CsvTableSource::open(overflow.path()).unwrap_err();
    assert!(matches!(err, EngineError::StorageError(_)));
}
