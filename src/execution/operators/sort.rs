use crate::error::Result;
use crate::execution::expr_eval::{eval_expr, scalars_to_vector};
use crate::execution::metrics::OperatorMetrics;
use crate::execution::operators::PhysicalOperator;
use crate::sql::binder::SortKey;
use crate::storage::Schema;
use crate::types::{ColumnVector, DataChunk, ScalarValue, VECTOR_SIZE};
use std::cmp::Ordering;
use std::time::Instant;

pub fn compare_sort_keys(
    a: &[ScalarValue],
    b: &[ScalarValue],
    order_by: &[SortKey],
) -> Ordering {
    for (i, key) in order_by.iter().enumerate() {
        let va = &a[i];
        let vb = &b[i];
        let ord = match (va.is_null(), vb.is_null()) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if key.nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, true) => {
                if key.nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, false) => {
                let raw = va
                    .partial_cmp_values(vb)
                    .ok()
                    .flatten()
                    .unwrap_or(Ordering::Equal);
                if key.asc { raw } else { raw.reverse() }
            }
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

pub struct SortOperator {
    order_by: Vec<SortKey>,
    child: Box<dyn PhysicalOperator>,
    results: Vec<DataChunk>,
    emit_idx: usize,
    sorted: bool,
    metrics: OperatorMetrics,
}

impl SortOperator {
    pub fn new(order_by: Vec<SortKey>, child: Box<dyn PhysicalOperator>) -> Self {
        Self {
            order_by,
            child,
            results: Vec::new(),
            emit_idx: 0,
            sorted: false,
            metrics: OperatorMetrics::default(),
        }
    }

    fn run_sort(&mut self) -> Result<()> {
        let num_cols = self.child.schema().len();
        let mut rows: Vec<Vec<ScalarValue>> = Vec::new();
        let mut keys: Vec<Vec<ScalarValue>> = Vec::new();

        while let Some(chunk) = self.child.next_chunk()? {
            let t0 = Instant::now();
            let len = chunk.len();
            self.metrics.rows_in += len as u64;

            let key_vecs: Vec<ColumnVector> = self
                .order_by
                .iter()
                .map(|k| eval_expr(&k.expr, &chunk))
                .collect::<Result<Vec<_>>>()?;

            for r in 0..len {
                let row: Vec<ScalarValue> = (0..num_cols).map(|c| chunk.value_at(c, r)).collect();
                let krow: Vec<ScalarValue> = key_vecs.iter().map(|kv| kv.value_at(r)).collect();
                rows.push(row);
                keys.push(krow);
            }
            self.metrics.elapsed_ns += t0.elapsed().as_nanos() as u64;
        }

        let t0 = Instant::now();
        let mut indices: Vec<usize> = (0..rows.len()).collect();
        let order_by = &self.order_by;
        indices.sort_unstable_by(|&i, &j| compare_sort_keys(&keys[i], &keys[j], order_by));

        let schema = self.child.schema();
        let mut start = 0usize;
        while start < indices.len() {
            let end = (start + VECTOR_SIZE).min(indices.len());
            let mut cols = Vec::with_capacity(num_cols);
            for (ci, col_def) in schema.columns.iter().enumerate() {
                let vals: Vec<ScalarValue> = indices[start..end]
                    .iter()
                    .map(|&ri| rows[ri][ci].clone())
                    .collect();
                cols.push(scalars_to_vector(vals, &col_def.data_type)?);
            }
            let chunk = DataChunk::new(cols, end - start)?;
            self.metrics.rows_out += chunk.len() as u64;
            self.metrics.batches_out += 1;
            self.results.push(chunk);
            start = end;
        }
        self.metrics.elapsed_ns += t0.elapsed().as_nanos() as u64;
        self.sorted = true;
        Ok(())
    }
}

impl PhysicalOperator for SortOperator {
    fn name(&self) -> &str {
        "Sort"
    }

    fn detail(&self) -> String {
        format!("keys={}", self.order_by.len())
    }

    fn schema(&self) -> &Schema {
        self.child.schema()
    }

    fn open(&mut self) -> Result<()> {
        self.results.clear();
        self.emit_idx = 0;
        self.sorted = false;
        self.metrics = OperatorMetrics::default();
        self.child.open()
    }

    fn next_chunk(&mut self) -> Result<Option<DataChunk>> {
        if !self.sorted {
            self.run_sort()?;
        }
        if self.emit_idx >= self.results.len() {
            return Ok(None);
        }
        let c = self.results[self.emit_idx].clone();
        self.emit_idx += 1;
        Ok(Some(c))
    }

    fn metrics(&self) -> OperatorMetrics {
        self.metrics.clone()
    }

    fn children(&self) -> Vec<&dyn PhysicalOperator> {
        vec![self.child.as_ref()]
    }
}
