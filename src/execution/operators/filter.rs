use crate::error::Result;
use crate::execution::expr_eval::eval_expr;
use crate::execution::metrics::OperatorMetrics;
use crate::execution::operators::PhysicalOperator;
use crate::sql::binder::BoundExpr;
use crate::storage::Schema;
use crate::types::{ColumnVector, DataChunk, FlatData, ScalarValue, SelectionVector};
use std::time::Instant;

pub struct VectorizedFilter {
    predicate: BoundExpr,
    child: Box<dyn PhysicalOperator>,
    metrics: OperatorMetrics,
}

impl VectorizedFilter {
    pub fn new(predicate: BoundExpr, child: Box<dyn PhysicalOperator>) -> Self {
        Self {
            predicate,
            child,
            metrics: OperatorMetrics::default(),
        }
    }
}

impl PhysicalOperator for VectorizedFilter {
    fn name(&self) -> &str {
        "VectorizedFilter"
    }

    fn detail(&self) -> String {
        crate::planner::explain::format_bound_expr(&self.predicate)
    }

    fn schema(&self) -> &Schema {
        self.child.schema()
    }

    fn open(&mut self) -> Result<()> {
        self.metrics = OperatorMetrics::default();
        self.child.open()
    }

    fn next_chunk(&mut self) -> Result<Option<DataChunk>> {
        loop {
            let Some(mut chunk) = self.child.next_chunk()? else {
                return Ok(None);
            };
            let t0 = Instant::now();
            let in_rows = chunk.len();
            self.metrics.rows_in += in_rows as u64;

            let pred_vec = eval_expr(&self.predicate, &chunk)?;
            let mut matched_count = 0usize;
            let pass_chunk = match &pred_vec {
                ColumnVector::Constant { value, .. } => {
                    if matches!(value, ScalarValue::Boolean(true)) {
                        matched_count = in_rows;
                        true
                    } else {
                        false
                    }
                }
                ColumnVector::Flat {
                    data: FlatData::Bool(bits),
                    validity,
                    ..
                } if validity.is_all_valid() => {
                    let mut indices = Vec::with_capacity(in_rows);
                    for (i, &b) in bits.iter().take(in_rows).enumerate() {
                        if b != 0 {
                            indices.push(i as u32);
                        }
                    }
                    matched_count = indices.len();
                    if matched_count == 0 {
                        false
                    } else if matched_count == in_rows {
                        true
                    } else {
                        chunk.apply_selection(SelectionVector::new(indices))?;
                        true
                    }
                }
                other => {
                    let mut indices = Vec::with_capacity(in_rows);
                    for i in 0..in_rows {
                        if matches!(other.value_at(i), ScalarValue::Boolean(true)) {
                            indices.push(i as u32);
                        }
                    }
                    matched_count = indices.len();
                    if matched_count == 0 {
                        false
                    } else if matched_count == in_rows {
                        true
                    } else {
                        chunk.apply_selection(SelectionVector::new(indices))?;
                        true
                    }
                }
            };

            self.metrics.elapsed_ns += t0.elapsed().as_nanos() as u64;
            if pass_chunk {
                self.metrics.rows_out += matched_count as u64;
                self.metrics.batches_out += 1;
                return Ok(Some(chunk));
            }
        }
    }

    fn metrics(&self) -> OperatorMetrics {
        self.metrics.clone()
    }

    fn children(&self) -> Vec<&dyn PhysicalOperator> {
        vec![self.child.as_ref()]
    }
}
