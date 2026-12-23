//! Machine-readable plans. Instrumentation is disabled for normal CLI timing runs.
use crate::execution::operators::PhysicalOperator;
use crate::{Engine, EngineError, ExecutionEngine, QueryResult, Result};
use serde_json::{Value, json};

#[derive(Default)]
pub(crate) struct Profile {
    pub logical: String,
    pub nodes: Vec<Value>,
    pub workers: usize,
}

impl Profile {
    pub fn collect_vector(&mut self, op: &dyn PhysicalOperator, depth: usize) {
        let m = op.metrics();
        let children = op.children();
        self.nodes.push(json!({
            "depth":depth, "name":op.name(), "detail":op.detail(), "elapsed_ns":m.elapsed_ns,
            "input":(!children.is_empty()).then_some(m.rows_in), "output":m.rows_out,
            "groups":m.row_groups_total, "pruned":m.row_groups_pruned
        }));
        for child in children {
            self.collect_vector(child, depth + 1);
        }
    }
}

impl Engine {
    /// Nulls stay null. Non-null cells are strings to preserve fixed-point scale and i64 digits.
    pub fn query_json(&self, sql: &str, profile: bool) -> Result<Value> {
        let mut trace = profile.then(Profile::default);
        let QueryResult::Rows { schema, chunks, elapsed_ns } =
            self.execute_inner(sql, trace.as_mut())?
        else {
            return Err(EngineError::BindError("JSON output requires SELECT".into()));
        };
        let mut rows = Vec::new();
        for chunk in chunks {
            for row in 0..chunk.len() {
                let cells: Vec<_> = (0..schema.len()).map(|col| {
                    let v = chunk.value_at(col, row);
                    (!v.is_null()).then(|| v.format_display())
                }).collect();
                rows.push(cells);
            }
        }
        let mut out = json!({
            "elapsed_ns":elapsed_ns, "rows":rows,
            "columns":schema.columns.iter().map(|c| &c.name).collect::<Vec<_>>(),
            "types":schema.columns.iter().map(|c| c.data_type.to_string()).collect::<Vec<_>>(),
            "passes":self.passes.names(), "threads_requested":self.threads
        });
        if let Some(trace) = trace {
            out["execution"] = json!(match (self.engine_mode, trace.workers) {
                (ExecutionEngine::Row, _) => "row",
                (_, n) if n > 1 => "parallel",
                _ => "vectorized",
            });
            out["workers"] = json!(trace.workers.max(1));
            out["logical"] = json!(trace.logical);
            out["nodes"] = json!(trace.nodes);
        }
        Ok(out)
    }
}
