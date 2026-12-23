use crate::error::Result;
use crate::execution::expr_eval::{eval_expr, scalars_to_vector};
use crate::execution::metrics::OperatorMetrics;
use crate::execution::operators::PhysicalOperator;
use crate::execution::operators::sort::compare_sort_keys;
use crate::sql::binder::SortKey;
use crate::storage::Schema;
use crate::types::{ColumnVector, DataChunk, ScalarValue, VECTOR_SIZE};
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::time::Instant;

struct SafeHeapEntry {
    keys: Vec<ScalarValue>,
    row: Vec<ScalarValue>,
    order_by: std::sync::Arc<Vec<SortKey>>,
}

impl PartialEq for SafeHeapEntry {
    fn eq(&self, other: &Self) -> bool {
        compare_sort_keys(&self.keys, &other.keys, &self.order_by) == Ordering::Equal
    }
}

impl Eq for SafeHeapEntry {}

impl PartialOrd for SafeHeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SafeHeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        // Max-heap puts the WORST item at the top so we can evict it in O(log K).
        compare_sort_keys(&self.keys, &other.keys, &self.order_by)
    }
}

pub struct TopNOperator {
    order_by: std::sync::Arc<Vec<SortKey>>,
    limit: usize,
    offset: usize,
    child: Box<dyn PhysicalOperator>,
    results: Vec<DataChunk>,
    emit_idx: usize,
    computed: bool,
    metrics: OperatorMetrics,
}

impl TopNOperator {
    pub fn new(
        order_by: Vec<SortKey>,
        limit: usize,
        offset: usize,
        child: Box<dyn PhysicalOperator>,
    ) -> Self {
        Self {
            order_by: std::sync::Arc::new(order_by),
            limit,
            offset,
            child,
            results: Vec::new(),
            emit_idx: 0,
            computed: false,
            metrics: OperatorMetrics::default(),
        }
    }

    fn run_topn(&mut self) -> Result<()> {
        let cap = self.limit.saturating_add(self.offset);
        if cap == 0 {
            self.computed = true;
            return Ok(());
        }

        let num_cols = self.child.schema().len();
        let mut heap: BinaryHeap<SafeHeapEntry> = BinaryHeap::with_capacity(cap + 1);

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
                let krow: Vec<ScalarValue> = key_vecs.iter().map(|kv| kv.value_at(r)).collect();
                if heap.len() == cap
                    && let Some(worst) = heap.peek()
                    && compare_sort_keys(&krow, &worst.keys, &self.order_by) != Ordering::Less
                {
                    continue;
                }
                let row: Vec<ScalarValue> = (0..num_cols).map(|c| chunk.value_at(c, r)).collect();
                heap.push(SafeHeapEntry {
                    keys: krow,
                    row,
                    order_by: std::sync::Arc::clone(&self.order_by),
                });
                if heap.len() > cap {
                    heap.pop();
                }
            }
            self.metrics.elapsed_ns += t0.elapsed().as_nanos() as u64;
        }

        let t0 = Instant::now();
        let mut sorted: Vec<SafeHeapEntry> = heap.into_vec();
        let ord = &self.order_by;
        sorted.sort_unstable_by(|a, b| compare_sort_keys(&a.keys, &b.keys, ord));

        let skip = self.offset.min(sorted.len());
        let slice = &sorted[skip..];
        let take_end = self.limit.min(slice.len());
        let final_rows = &slice[..take_end];

        let schema = self.child.schema();
        let mut start = 0usize;
        while start < final_rows.len() {
            let end = (start + VECTOR_SIZE).min(final_rows.len());
            let mut cols = Vec::with_capacity(num_cols);
            for (ci, col_def) in schema.columns.iter().enumerate() {
                let vals: Vec<ScalarValue> = final_rows[start..end]
                    .iter()
                    .map(|e| e.row[ci].clone())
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
        self.computed = true;
        Ok(())
    }
}

impl PhysicalOperator for TopNOperator {
    fn name(&self) -> &str {
        "TopN"
    }

    fn detail(&self) -> String {
        if self.offset > 0 {
            format!(
                "limit={}, offset={}, keys={}",
                self.limit,
                self.offset,
                self.order_by.len()
            )
        } else {
            format!("limit={}, keys={}", self.limit, self.order_by.len())
        }
    }

    fn schema(&self) -> &Schema {
        self.child.schema()
    }

    fn open(&mut self) -> Result<()> {
        self.results.clear();
        self.emit_idx = 0;
        self.computed = false;
        self.metrics = OperatorMetrics::default();
        self.child.open()
    }

    fn next_chunk(&mut self) -> Result<Option<DataChunk>> {
        if !self.computed {
            self.run_topn()?;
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
