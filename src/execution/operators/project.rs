use crate::error::Result;
use crate::execution::expr_eval::eval_expr;
use crate::execution::metrics::OperatorMetrics;
use crate::execution::operators::PhysicalOperator;
use crate::sql::binder::BoundExpr;
use crate::storage::Schema;
use crate::types::DataChunk;
use std::time::Instant;

pub struct VectorizedProject {
    exprs: Vec<BoundExpr>,
    output_schema: Schema,
    child: Box<dyn PhysicalOperator>,
    metrics: OperatorMetrics,
}

impl VectorizedProject {
    pub fn new(exprs: Vec<BoundExpr>, output_schema: Schema, child: Box<dyn PhysicalOperator>) -> Self {
        Self {
            exprs,
            output_schema,
            child,
            metrics: OperatorMetrics::default(),
        }
    }
}

impl PhysicalOperator for VectorizedProject {
    fn name(&self) -> &str {
        "VectorizedProject"
    }

    fn detail(&self) -> String {
        let names: Vec<&str> = self
            .output_schema
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        format!("[{}]", names.join(", "))
    }

    fn schema(&self) -> &Schema {
        &self.output_schema
    }

    fn open(&mut self) -> Result<()> {
        self.metrics = OperatorMetrics::default();
        self.child.open()
    }

    fn next_chunk(&mut self) -> Result<Option<DataChunk>> {
        let Some(chunk) = self.child.next_chunk()? else {
            return Ok(None);
        };
        let t0 = Instant::now();
        let len = chunk.len();
        self.metrics.rows_in += len as u64;

        let mut out_cols = Vec::with_capacity(self.exprs.len());
        for expr in &self.exprs {
            out_cols.push(eval_expr(expr, &chunk)?);
        }
        let out_chunk = DataChunk::new(out_cols, len)?;

        self.metrics.elapsed_ns += t0.elapsed().as_nanos() as u64;
        self.metrics.rows_out += out_chunk.len() as u64;
        self.metrics.batches_out += 1;
        Ok(Some(out_chunk))
    }

    fn metrics(&self) -> OperatorMetrics {
        self.metrics.clone()
    }

    fn children(&self) -> Vec<&dyn PhysicalOperator> {
        vec![self.child.as_ref()]
    }
}
