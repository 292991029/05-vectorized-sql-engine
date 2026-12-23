use parquet::basic::Compression;
use parquet::column::writer::ColumnWriter;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use std::cmp::Ordering;
use std::fs::File;
use std::io::Write;
use std::sync::Arc;
use tempfile::NamedTempFile;
use vec_sql::cli::format_csv;
use vec_sql::execution::column_store::ColumnStore;
use vec_sql::execution::expr_eval::eval_binary_scalar;
use vec_sql::execution::hash::{hash_scalar, hash_vector_row};
use vec_sql::execution::operators::hash_agg::AggState;
use vec_sql::execution::pipeline::scheduler::update_global_states;
use vec_sql::sql::ast::BinaryOp;
use vec_sql::sql::binder::{AggCall, AggFunc, BoundExpr};
use vec_sql::sql::lexer::tokenize;
use vec_sql::sql::parser::parse_sql;
use vec_sql::sql::token::TokenKind;
use vec_sql::storage::{
    CsvTableSource, ParquetTableSource, RowGroupPruningDecision, TableFilter, TableFilterOp,
    evaluate_min_max, parse_csv_fields,
};
use vec_sql::types::{
    ColumnVector, DataChunk, FlatData, GermanString, LogicalType, ScalarValue, ValidityMask,
};
use vec_sql::{Engine, EngineError, ExecutionEngine, QueryResult};

fn csv(contents: &str) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(".csv").unwrap();
    file.write_all(contents.as_bytes()).unwrap();
    file
}

fn check_modes(file: &NamedTempFile, check: impl Fn(&mut Engine)) {
    let mut engine = Engine::new();
    engine.catalog_mut().register_file("t", file.path()).unwrap();
    engine.set_threads(1);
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

// ---------- C1: Non-equi / --no-opt LEFT & RIGHT JOIN past 2048 unmatched rows ----------
#[test]
fn c1_non_equi_left_and_right_join_preserve_unmatched_rows_past_vector_size() {
    let mut left_csv = String::from("id,v\n");
    for i in 1..=2100 {
        left_csv.push_str(&format!("{i},{}\n", i % 10));
    }
    let left = csv(&left_csv);
    let right = csv("rid,rv\n1,100\n2,200\n");

    let mut engine = Engine::new();
    engine.catalog_mut().register_file("l", left.path()).unwrap();
    engine.catalog_mut().register_file("r", right.path()).unwrap();
    engine.set_threads(1);

    for mode in [ExecutionEngine::Vectorized, ExecutionEngine::Row] {
        engine.set_engine(mode);
        for opt in [true, false] {
            engine.set_optimize(opt);
            assert_rows(
                &mut engine,
                "SELECT COUNT(*) AS cnt, COUNT(r.rid) AS matched FROM l LEFT JOIN r ON l.v > r.rv",
                "cnt,matched\n2100,0\n",
            );
            assert_rows(
                &mut engine,
                "SELECT COUNT(*) AS cnt, COUNT(r.rid) AS matched FROM r RIGHT JOIN l ON r.rv < l.v",
                "cnt,matched\n2100,0\n",
            );
            // Also verify --no-opt equi-key LEFT JOIN routed through residual path.
            assert_rows(
                &mut engine,
                "SELECT COUNT(*) AS cnt, COUNT(r.rid) AS matched FROM l LEFT JOIN r ON l.id = r.rid AND l.v > r.rv",
                "cnt,matched\n2100,0\n",
            );
        }
    }
}

// ---------- C2: Parallel CSV Morsel scan across blank-line split boundaries ----------
#[test]
fn c2_csv_byte_range_scan_does_not_double_count_blank_line_boundaries() {
    let payload = "id,val\n\n\n1,10\n\n\n2,20\n\n3,30\n\n\n";
    let file = csv(payload);
    let src = CsvTableSource::open(file.path()).unwrap();
    let header_end = payload.find('\n').unwrap() as u64 + 1;
    let total_len = payload.len() as u64;

    // Test every record-aligned split offset (including before/after every blank line)
    // and every `plan_safe_byte_ranges(n)` chunk count.
    let mut split_points = Vec::new();
    for (idx, b) in payload.bytes().enumerate() {
        let pos = idx as u64 + 1;
        if b == b'\n' && pos > header_end && pos < total_len {
            split_points.push(pos);
        }
    }
    for split in split_points {
        let mut ids = Vec::new();
        let mut sum = 0_i64;
        for (start, end) in [(header_end, split), (split, total_len)] {
            let mut r = src.scan_byte_range(start, end, None).unwrap();
            while let Some(chunk) = r.next_chunk().unwrap() {
                for row in 0..chunk.len() {
                    if let ScalarValue::Int64(id) = chunk.value_at(0, row) {
                        ids.push(id);
                    }
                    if let ScalarValue::Int64(v) = chunk.value_at(1, row) {
                        sum += v;
                    }
                }
            }
        }
        assert_eq!(ids, vec![1, 2, 3], "split={split}");
        assert_eq!(sum, 60, "split={split}");
    }
    for nc in 1..=12 {
        let ranges = src.plan_safe_byte_ranges(nc).unwrap();
        let mut ids = Vec::new();
        for (start, end) in ranges {
            let mut r = src.scan_byte_range(start, end, None).unwrap();
            while let Some(chunk) = r.next_chunk().unwrap() {
                for row in 0..chunk.len() {
                    if let ScalarValue::Int64(id) = chunk.value_at(0, row) {
                        ids.push(id);
                    }
                }
            }
        }
        assert_eq!(ids, vec![1, 2, 3], "num_chunks={nc}");
    }
}

// ---------- C3: Predicate pushdown through Projection preserves inner-before-outer order ----------
#[test]
fn c3_predicate_pushdown_preserves_guard_filter_order() {
    let file = csv("x,s\n0,bad\n2,42\n5,10\n0,99\n");
    check_modes(&file, |engine| {
        assert_rows(
            engine,
            "SELECT x, q FROM (SELECT x, 10 / x AS q FROM t WHERE x != 0) sub WHERE q > 1 ORDER BY x",
            "x,q\n2,5\n5,2\n",
        );
        assert_rows(
            engine,
            "SELECT x, n FROM (SELECT x, CAST(s AS INT64) AS n FROM t WHERE s != 'bad') sub WHERE n > 20 ORDER BY x",
            "x,n\n0,99\n2,42\n",
        );
    });
}

// ---------- C4: GROUP BY / DISTINCT on LogicalType::Null ----------
#[test]
fn c4_group_by_and_distinct_on_null_literal() {
    let file = csv("id\n1\n2\n3\n4\n");
    check_modes(&file, |engine| {
        assert_rows(
            engine,
            "SELECT NULL AS k, COUNT(*) AS cnt FROM t GROUP BY NULL",
            "k,cnt\n,4\n",
        );
        assert_rows(
            engine,
            "SELECT DISTINCT NULL AS k FROM t",
            "k\n\n",
        );
    });
}

// ---------- H1: Consistent Float64 NaN & -0.0 semantics ----------
#[test]
fn h1_float64_nan_and_negative_zero_semantics() {
    let nan = ScalarValue::Float64(f64::NAN);
    let neg_nan = ScalarValue::Float64(-f64::NAN);
    let pos_zero = ScalarValue::Float64(0.0);
    let neg_zero = ScalarValue::Float64(-0.0);
    let one = ScalarValue::Float64(1.0);
    let inf = ScalarValue::Float64(f64::INFINITY);

    // IEEE-754 comparison results (never NULL for non-null Float64 operands).
    assert_eq!(
        eval_binary_scalar(&nan, BinaryOp::NotEq, &one, &LogicalType::Boolean).unwrap(),
        ScalarValue::Boolean(true)
    );
    assert_eq!(
        eval_binary_scalar(&nan, BinaryOp::NotEq, &nan, &LogicalType::Boolean).unwrap(),
        ScalarValue::Boolean(true)
    );
    for op in [
        BinaryOp::Eq,
        BinaryOp::Lt,
        BinaryOp::LtEq,
        BinaryOp::Gt,
        BinaryOp::GtEq,
    ] {
        assert_eq!(
            eval_binary_scalar(&nan, op, &one, &LogicalType::Boolean).unwrap(),
            ScalarValue::Boolean(false),
            "op={op:?}"
        );
        assert_eq!(
            eval_binary_scalar(&nan, op, &nan, &LogicalType::Boolean).unwrap(),
            ScalarValue::Boolean(false),
            "op={op:?}"
        );
    }
    // NaN vs NULL must still return NULL.
    assert_eq!(
        eval_binary_scalar(&nan, BinaryOp::NotEq, &ScalarValue::Null, &LogicalType::Boolean)
            .unwrap(),
        ScalarValue::Null
    );

    // Stats pruning must NOT skip Float64 != RowGroup when min == max == val.
    let f = TableFilter::new(0, TableFilterOp::NotEq, one.clone());
    assert_eq!(
        evaluate_min_max(&f, Some(&one), Some(&one), Some(0), 100),
        RowGroupPruningDecision::Partial
    );

    // Canonical PartialEq and hashing for -0.0 / 0.0 and NaN payloads.
    assert_eq!(neg_zero, pos_zero);
    assert_eq!(nan, neg_nan);
    assert_eq!(hash_scalar(&neg_zero), hash_scalar(&pos_zero));
    assert_eq!(hash_scalar(&nan), hash_scalar(&neg_nan));
    let v = ColumnVector::flat(
        LogicalType::Float64,
        FlatData::Float64(vec![f64::NAN, -f64::NAN, 0.0, -0.0]),
        ValidityMask::all_valid(),
    );
    assert_eq!(hash_vector_row(&v, 0), hash_vector_row(&v, 1));
    assert_eq!(hash_vector_row(&v, 2), hash_vector_row(&v, 3));

    // GROUP BY / DISTINCT / MIN / MAX canonicalize Float64 -0.0 -> 0.0 and order NaN > +Inf.
    let file = csv("f\n-0.0\n0.0\n1e0\n");
    check_modes(&file, |engine| {
        assert_rows(
            engine,
            "SELECT f, COUNT(*) AS cnt FROM t GROUP BY f ORDER BY f",
            "f,cnt\n0,2\n1,1\n",
        );
        assert_rows(
            engine,
            "SELECT DISTINCT f FROM t ORDER BY f",
            "f\n0\n1\n",
        );
        assert_rows(
            engine,
            "SELECT MIN(f) AS mn, MAX(f) AS mx FROM t WHERE f <= 0.0",
            "mn,mx\n0,0\n",
        );
    });

    // NaN > +Inf in MIN/MAX Accumulator.
    let call_min = AggCall {
        func: AggFunc::Min,
        arg: None,
        return_type: LogicalType::Float64,
    };
    let call_max = AggCall {
        func: AggFunc::Max,
        arg: None,
        return_type: LogicalType::Float64,
    };
    let mut mn = AggState::init(&call_min);
    let mut mx = AggState::init(&call_max);
    for sv in [&neg_zero, &inf, &nan] {
        mn.update(sv).unwrap();
        mx.update(sv).unwrap();
    }
    let mn_val = mn.finalize(&LogicalType::Float64).unwrap();
    let mx_val = mx.finalize(&LogicalType::Float64).unwrap();
    assert!(matches!(mn_val, ScalarValue::Float64(x) if x == 0.0 && x.is_sign_positive()));
    assert!(matches!(mx_val, ScalarValue::Float64(x) if x.is_nan()));

    // ColumnStore eq_with_vector merges NaN == NaN when null_eq=true, not when null_eq=false.
    let mut cs = ColumnStore::new(LogicalType::Float64);
    cs.push_scalar(&nan).unwrap();
    assert!(cs.eq_with_vector(0, &v, 1, true));
    assert!(!cs.eq_with_vector(0, &v, 1, false));
}

// ---------- H2: Scientific notation literals ----------
#[test]
fn h2_scientific_notation_literals() {
    let toks = tokenize("SELECT 1e5, 1.5E-2, 2e+3, 1event FROM t").unwrap();
    assert_eq!(toks[1].kind, TokenKind::Float("1e5".to_string()));
    assert_eq!(toks[3].kind, TokenKind::Float("1.5E-2".to_string()));
    assert_eq!(toks[5].kind, TokenKind::Float("2e+3".to_string()));
    assert_eq!(toks[7].kind, TokenKind::Integer("1".to_string()));
    assert_eq!(toks[8].kind, TokenKind::Ident("event".to_string()));

    let file = csv("x\n1\n");
    check_modes(&file, |engine| {
        assert_rows(
            engine,
            "SELECT 1e3 AS a, 2.5E-1 AS b, -1e2 AS c FROM t",
            "a,b,c\n1000,0.25,-100\n",
        );
    });
}

// ---------- H3: Checked Decimal arithmetic ----------
#[test]
fn h3_checked_decimal_arithmetic_detects_overflow() {
    let dec_ty = LogicalType::Decimal64 {
        precision: 18,
        scale: 2,
    };
    let col = ColumnVector::flat(
        dec_ty.clone(),
        FlatData::Decimal64(vec![i64::MAX - 1]),
        ValidityMask::all_valid(),
    );
    let chunk = DataChunk::new(vec![col], 1).unwrap();
    let add_expr = BoundExpr::BinaryOp {
        left: Box::new(BoundExpr::ColumnRef {
            index: 0,
            name: "a".to_string(),
            data_type: dec_ty.clone(),
        }),
        op: BinaryOp::Add,
        right: Box::new(BoundExpr::Literal(ScalarValue::Decimal64 {
            value: 100,
            precision: 18,
            scale: 2,
        })),
        data_type: dec_ty.clone(),
    };
    let err = vec_sql::execution::expr_eval::eval_expr(&add_expr, &chunk).unwrap_err();
    assert!(matches!(err, EngineError::ExecutionError(_)), "{err}");

    let d128_ty = LogicalType::Decimal128 {
        precision: 38,
        scale: 2,
    };
    let d128_col = ColumnVector::flat(
        d128_ty.clone(),
        FlatData::Decimal128(vec![i128::MAX - 1, 10]),
        ValidityMask::all_valid(),
    );
    let d128_chunk = DataChunk::new(vec![d128_col], 2).unwrap();
    let agg = AggCall {
        func: AggFunc::Sum,
        arg: Some(BoundExpr::ColumnRef {
            index: 0,
            name: "a".to_string(),
            data_type: d128_ty.clone(),
        }),
        return_type: d128_ty,
    };
    let mut states = vec![AggState::init(&agg)];
    let err = update_global_states(&mut states, &[agg], &d128_chunk).unwrap_err();
    assert!(matches!(err, EngineError::ExecutionError(_)), "{err}");
}

// ---------- H4: Window RANK() / DENSE_RANK() without ORDER BY ----------
#[test]
fn h4_window_rank_and_dense_rank_without_order_by() {
    let file = csv("g,v\na,10\na,20\na,30\nb,5\n");
    check_modes(&file, |engine| {
        assert_rows(
            engine,
            "SELECT g, v, RANK() OVER (PARTITION BY g) AS rk, DENSE_RANK() OVER (PARTITION BY g) AS drk, ROW_NUMBER() OVER (PARTITION BY g) AS rn FROM t ORDER BY g, v",
            "g,v,rk,drk,rn\na,10,1,1,1\na,20,1,1,2\na,30,1,1,3\nb,5,1,1,1\n",
        );
    });
}

// ---------- H5: CSV quoted whitespace & trailing garbage ----------
#[test]
fn h5_csv_quoted_whitespace_and_trailing_garbage() {
    assert!(parse_csv_fields("\"abc\"junk,1", b',').is_err());
    assert!(parse_csv_fields("\"abc\"junk", b',').is_err());
    assert_eq!(parse_csv_fields("\"abc\" ,1", b',').unwrap(), vec!["abc", "1"]);
    assert_eq!(parse_csv_fields("\"   \",1", b',').unwrap(), vec!["   ", "1"]);
    assert_eq!(parse_csv_fields("\"abc\"\t123", b'\t').unwrap(), vec!["abc", "123"]);

    let file = csv("s,n\n\"   \",1\n\" a \",2\n,3\n\"\",4\n");
    check_modes(&file, |engine| {
        assert_rows(
            engine,
            "SELECT n, s IS NULL AS is_n, LENGTH(s) AS len FROM t ORDER BY n",
            "n,is_n,len\n1,false,3\n2,false,3\n3,true,\n4,false,0\n",
        );
    });

    // End-to-end TSV with quoted fields must not swallow the `\t` delimiter.
    let mut tsv_file = NamedTempFile::with_suffix(".tsv").unwrap();
    tsv_file
        .write_all(b"s\tn\n\"abc\"\t123\n\"def\"\t456\n")
        .unwrap();
    check_modes(&tsv_file, |engine| {
        assert_rows(
            engine,
            "SELECT s, n FROM t ORDER BY n",
            "s,n\nabc,123\ndef,456\n",
        );
    });

    // Quoted padded numeric/date values must scan consistently with type inference.
    let padded = csv("a,b\n\" 42 \",1\n10,2\n");
    check_modes(&padded, |engine| {
        assert_rows(
            engine,
            "SELECT a, b FROM t ORDER BY b",
            "a,b\n42,1\n10,2\n",
        );
    });
}

// ---------- H6: CAST(... AS DECIMAL(p,s)) validation & ColumnStore scale checks ----------
#[test]
fn h6_decimal_type_validation_and_column_store_scale_checks() {
    assert!(parse_sql("SELECT CAST(1 AS DECIMAL(0, 0))").is_err());
    assert!(parse_sql("SELECT CAST(1 AS DECIMAL(5, 6))").is_err());
    assert!(parse_sql("SELECT CAST(1 AS DECIMAL(39, 2))").is_err());
    assert!(parse_sql("SELECT CAST(1 AS DECIMAL(20, 2))").is_ok());

    let file = csv("x\n1\n");
    check_modes(&file, |engine| {
        assert_rows(
            engine,
            "SELECT CAST('123.45' AS DECIMAL(20, 2)) AS d1, CAST(12.345 AS DECIMAL(20, 2)) AS d2, CAST(999.0 AS DECIMAL(20, 2)) AS d3 FROM t",
            "d1,d2,d3\n123.45,12.35,999.00\n",
        );
        assert!(matches!(
            engine.execute_sql("SELECT CAST(1e300 AS DECIMAL(38, 2)) FROM t"),
            Err(EngineError::TypeError(_))
        ));
        assert!(matches!(
            engine.execute_sql("SELECT CAST(1e20 AS DECIMAL(20, 2)) FROM t"),
            Err(EngineError::TypeError(_))
        ));
        assert!(matches!(
            engine.execute_sql("SELECT CAST(CAST('NaN' AS FLOAT64) AS DECIMAL(18, 2)) FROM t"),
            Err(EngineError::TypeError(_))
        ));
        assert!(matches!(
            engine.execute_sql("SELECT CAST(CAST('NaN' AS FLOAT64) AS DECIMAL(38, 2)) FROM t"),
            Err(EngineError::TypeError(_))
        ));
    });

    // ColumnStore must rescale Decimal64 when vector scale differs from store scale.
    let mut cs = ColumnStore::new(LogicalType::Decimal64 {
        precision: 18,
        scale: 4,
    });
    let vec_s2 = ColumnVector::flat(
        LogicalType::Decimal64 {
            precision: 10,
            scale: 2,
        },
        FlatData::Decimal64(vec![12345]),
        ValidityMask::all_valid(),
    );
    cs.push_from_vector(&vec_s2, 0).unwrap();
    assert_eq!(
        cs.value_at(0),
        ScalarValue::Decimal64 {
            value: 1_234_500,
            precision: 18,
            scale: 4
        }
    );

    // ColumnStore must propagate errors instead of silently turning values into NULL.
    let mut int_cs = ColumnStore::new(LogicalType::Int64);
    let bad_vec = ColumnVector::constant(ScalarValue::Utf8("not_a_number".to_string()));
    assert!(int_cs.push_from_vector(&bad_vec, 0).is_err());
}

// ---------- H7: ORDER BY <ordinal> ----------
#[test]
fn h7_order_by_ordinal() {
    let file = csv("g,v\nb,2\na,3\na,1\n");
    check_modes(&file, |engine| {
        assert_rows(
            engine,
            "SELECT g, v FROM t ORDER BY 1 ASC, 2 DESC",
            "g,v\na,3\na,1\nb,2\n",
        );
        assert_rows(
            engine,
            "SELECT g, SUM(v) AS s FROM t GROUP BY 1 ORDER BY 2 DESC",
            "g,s\na,4\nb,2\n",
        );
        assert_rows(
            engine,
            "SELECT DISTINCT g FROM t ORDER BY 1 DESC",
            "g\nb\na\n",
        );
        assert!(matches!(
            engine.execute_sql("SELECT g, v FROM t ORDER BY 0"),
            Err(EngineError::BindError(_))
        ));
        assert!(matches!(
            engine.execute_sql("SELECT g, v FROM t ORDER BY 3"),
            Err(EngineError::BindError(_))
        ));
    });
}

// ---------- M1: CASE WHEN bool checks & alias qualification strictness ----------
#[test]
fn m1_case_when_validation_and_strict_table_alias() {
    let file = csv("id,v\n1,10\n2,20\n");
    check_modes(&file, |engine| {
        assert!(matches!(
            engine.execute_sql("SELECT CASE WHEN SUM(v) THEN 1 ELSE 0 END FROM t"),
            Err(EngineError::TypeError(_))
        ));
        assert!(matches!(
            engine.execute_sql("SELECT CASE WHEN id THEN 1 ELSE 0 END, ROW_NUMBER() OVER (ORDER BY id) FROM t"),
            Err(EngineError::TypeError(_))
        ));
        assert!(matches!(
            engine.execute_sql("SELECT t.id FROM t a"),
            Err(EngineError::BindError(_))
        ));
        assert!(matches!(
            engine.execute_sql("SELECT t.* FROM t a"),
            Err(EngineError::BindError(_))
        ));
        assert_rows(engine, "SELECT a.id FROM t a ORDER BY a.id", "id\n1\n2\n");
    });
}

// ---------- M2: BETWEEN/LIKE Pratt precedence & i64::MIN literal ----------
#[test]
fn m2_between_like_precedence_and_i64_min() {
    let file = csv("x,s\n1,abc\n5,xyz\n");
    check_modes(&file, |engine| {
        assert_rows(
            engine,
            "SELECT x, (x BETWEEN 1 AND 2) = true AS b1, x BETWEEN 1 AND 2 = true AS b2 FROM t ORDER BY x",
            "x,b1,b2\n1,true,true\n5,false,false\n",
        );
        assert_rows(
            engine,
            "SELECT x, s LIKE 'a%' = true AS l FROM t ORDER BY x",
            "x,l\n1,true\n5,false\n",
        );
        assert_rows(
            engine,
            "SELECT -9223372036854775808 AS m FROM t LIMIT 1",
            "m\n-9223372036854775808\n",
        );
    });
}

// ---------- M3: NULL IN () and LIKE non-VARCHAR error parity ----------
#[test]
fn m3_null_in_empty_and_like_type_error() {
    let file = csv("x\n1\n");
    check_modes(&file, |engine| {
        assert_rows(
            engine,
            "SELECT NULL IN () AS a, NULL NOT IN () AS b, x IN () AS c, x NOT IN () AS d FROM t",
            "a,b,c,d\nfalse,true,false,true\n",
        );
        assert!(matches!(
            engine.execute_sql("SELECT 123 LIKE '1%' FROM t"),
            Err(EngineError::TypeError(_))
        ));
    });
}

// ---------- M4: GermanString inline NUL-byte comparison ----------
#[test]
fn m4_german_string_inline_nul_cmp() {
    let mut arena = Vec::new();
    let a = GermanString::from_bytes(b"a", &mut arena);
    let a0 = GermanString::from_bytes(b"a\0", &mut arena);
    let a00 = GermanString::from_bytes(b"a\0\0", &mut arena);
    let a000 = GermanString::from_bytes(b"a\0\0\0", &mut arena);
    let a000x = GermanString::from_bytes(b"a\0\0\0x", &mut arena);

    assert_eq!(a.cmp_other(&arena, &a0, &arena), Ordering::Less);
    assert_eq!(a0.cmp_other(&arena, &a00, &arena), Ordering::Less);
    assert_eq!(a00.cmp_other(&arena, &a000, &arena), Ordering::Less);
    assert_eq!(a000.cmp_other(&arena, &a000x, &arena), Ordering::Less);
    assert_eq!(a00.cmp_other(&arena, &a0, &arena), Ordering::Greater);
    assert_eq!(a0.cmp_other(&arena, &a0, &arena), Ordering::Equal);
}

// ---------- M5: Parquet rejects repeated/nested columns ----------
#[test]
fn m5_parquet_rejects_repeated_columns() {
    let tmp = NamedTempFile::with_suffix(".parquet").unwrap();
    let schema_str = "
        message repeated_schema {
            REPEATED INT64 items;
        }
    ";
    let schema = Arc::new(parse_message_type(schema_str).unwrap());
    let props = Arc::new(
        WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build(),
    );
    let file = File::create(tmp.path()).unwrap();
    let mut writer = SerializedFileWriter::new(file, schema, props).unwrap();
    let mut rg = writer.next_row_group().unwrap();
    let mut col = rg.next_column().unwrap().unwrap();
    if let ColumnWriter::Int64ColumnWriter(w) = col.untyped() {
        w.write_batch(&[1, 2], Some(&[1, 1]), Some(&[0, 1])).unwrap();
    }
    col.close().unwrap();
    rg.close().unwrap();
    writer.close().unwrap();

    let err = ParquetTableSource::open(tmp.path()).unwrap_err();
    assert!(
        err.to_string().contains("repeated") || err.to_string().contains("nested"),
        "{err}"
    );
}
