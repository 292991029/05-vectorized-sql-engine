use serde_json::{Value, json};
use std::io::Write;
use std::process::{Command, Stdio};
use tempfile::NamedTempFile;
use vec_sql::planner::optimizer::Passes;
use vec_sql::{Engine, ExecutionEngine};

fn sample() -> (NamedTempFile, Engine) {
    let mut file = NamedTempFile::with_suffix(".csv").unwrap();
    writeln!(file, "id,tag,pad\n1,blue,a\n2,,b\n3,绿,c\n4,red,d").unwrap();
    let mut engine = Engine::new();
    engine.catalog_mut().register_file("t", file.path()).unwrap();
    engine.set_threads(4);
    (file, engine)
}

#[test]
fn passes_control_plan_and_keep_outputs_stable() {
    let (_file, mut engine) = sample();
    let sql = "SELECT id, tag FROM t WHERE id > 1 ORDER BY id DESC LIMIT 3";
    for config in ["none", "projection", "topn", "all", "topn,projection"] {
        let passes = Passes::parse(config).unwrap();
        engine.set_passes(passes);
        let trace = engine.query_json(sql, true).unwrap();
        assert_eq!(trace["execution"], "vectorized"); // CSV never uses the Parquet scheduler
        assert_eq!(trace["workers"], 1);
        assert_eq!(trace["threads_requested"], 4);
        assert_eq!(trace["rows"], json!([["4","red"],["3","绿"],["2",null]]));
        let nodes = trace["nodes"].as_array().unwrap();
        assert_eq!(nodes[0]["output"], 3);
        assert_eq!(nodes.last().unwrap()["output"], 4);
        assert!(nodes.last().unwrap()["input"].is_null());
        assert_eq!(nodes[0]["name"] == "TopN", passes.names().contains(&"topn"));
        let scan = nodes.last().unwrap()["detail"].as_str().unwrap();
        assert_eq!(!scan.contains("pad"), passes.names().contains(&"projection"));
        assert_eq!(engine.query_json(sql, false).unwrap()["rows"], trace["rows"]);
    }
    assert!(Passes::parse("fold,unknown").is_none());
}

#[test]
fn row_join_records_both_inputs_and_no_vectorized_operators() {
    let (_file, mut engine) = sample();
    engine.set_engine(ExecutionEngine::Row);
    let sql = "SELECT a.id FROM t a JOIN t b ON a.id=b.id ORDER BY a.id";
    let trace = engine.query_json(sql, true).unwrap();
    assert_eq!(trace["execution"], "row");
    let nodes = trace["nodes"].as_array().unwrap();
    let join = nodes.iter().find(|n| n["name"] == "RowHashJoin").unwrap();
    assert_eq!(join["input"], 8);
    assert_eq!(join["output"], 4);
    assert_eq!(nodes.iter().filter(|n| n["name"] == "RowScan").count(), 2);
    assert!(nodes.iter().all(|n| n["name"].as_str().unwrap().starts_with("Row")));
    assert!(nodes.iter().all(|n| n["elapsed_ns"].is_u64()));
}

#[test]
fn json_lines_preserve_strings_and_nulls_after_errors() {
    let (file, _) = sample();
    let mut child = Command::new(env!("CARGO_BIN_EXE_vec-sql"))
        .args(["--json", "--passes", "none", "--register"])
        .arg(format!("t={}", file.path().display()))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(child.stdin.take().unwrap(),
        "SELECT missing FROM t\nSELECT tag, 9007199254740993 AS large_id FROM t WHERE id=2"
    ).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(!output.status.success());
    let lines: Vec<Value> = String::from_utf8(output.stdout).unwrap().lines()
        .map(|s| serde_json::from_str(s).unwrap()).collect();
    assert_eq!(lines.len(), 2);
    assert!(lines[0]["error"].is_string());
    assert_eq!(lines[1]["rows"], json!([[null, "9007199254740993"]]));
    assert!(lines[1].get("nodes").is_none());
}
