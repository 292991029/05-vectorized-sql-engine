use crate::error::Result;
use crate::execution::expr_eval::scalars_to_vector;
use crate::execution::hash::{combine_hash, hash_scalar};
use crate::execution::metrics::OperatorMetrics;
use crate::execution::operators::PhysicalOperator;
use crate::execution::operators::hash_agg::{AggState, keys_equal_for_group};
use crate::execution::operators::sort::compare_sort_keys;
use crate::sql::binder::{AggCall, AggFunc, WindowCall, WindowFunc};
use crate::storage::Schema;
use crate::types::{DataChunk, LogicalType, ScalarValue, VECTOR_SIZE};
use std::cmp::Ordering;
use std::collections::HashMap;
use std::time::Instant;

/// Computes all window function columns over materialized `rows` (shared by vectorized and row executors).
///
/// Semantics:
/// - Partitions treat `NULL == NULL` as equal (`GROUP BY` equality).
/// - Within each partition, `ORDER BY` sorts rows using `SortKey` (`NULLS LAST` by default).
/// - With `ORDER BY`: `SUM`/`COUNT` use standard SQL `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`
///   (peer rows sharing equal `ORDER BY` keys accumulate together and receive the same cumulative result).
/// - Without `ORDER BY`: `SUM`/`COUNT` aggregate the entire partition and assign that value to every row.
pub fn compute_window_columns<F>(
    rows: &[Vec<ScalarValue>],
    calls: &[WindowCall],
    eval_expr: F,
) -> Result<Vec<Vec<ScalarValue>>>
where
    F: Fn(&crate::sql::binder::BoundExpr, &[ScalarValue]) -> Result<ScalarValue>,
{
    let n = rows.len();
    let mut out_cols = Vec::with_capacity(calls.len());

    for call in calls {
        let mut col = vec![ScalarValue::Null; n];
        if n == 0 {
            out_cols.push(col);
            continue;
        }

        // 1. Group row indices into partitions.
        let mut partitions: Vec<Vec<usize>> = Vec::new();
        if call.partition_by.is_empty() {
            partitions.push((0..n).collect());
        } else {
            let mut buckets: HashMap<u64, Vec<(Vec<ScalarValue>, usize)>> = HashMap::new();
            for (ri, row) in rows.iter().enumerate() {
                let mut key = Vec::with_capacity(call.partition_by.len());
                let mut h = 0_u64;
                for (ki, pe) in call.partition_by.iter().enumerate() {
                    let v = eval_expr(pe, row)?;
                    let vh = hash_scalar(&v);
                    h = if ki == 0 { vh } else { combine_hash(h, vh) };
                    key.push(v);
                }
                let list = buckets.entry(h).or_default();
                if let Some((_, pid)) = list.iter().find(|(ek, _)| keys_equal_for_group(ek, &key)) {
                    partitions[*pid].push(ri);
                } else {
                    let pid = partitions.len();
                    partitions.push(vec![ri]);
                    list.push((key, pid));
                }
            }
        }

        // 2. Process each partition.
        for mut part in partitions {
            let mut order_keys: Vec<(usize, Vec<ScalarValue>)> = Vec::with_capacity(part.len());
            if !call.order_by.is_empty() {
                for &ri in &part {
                    let mut ks = Vec::with_capacity(call.order_by.len());
                    for ok in &call.order_by {
                        ks.push(eval_expr(&ok.expr, &rows[ri])?);
                    }
                    order_keys.push((ri, ks));
                }
                let ob = &call.order_by;
                order_keys.sort_by(|a, b| compare_sort_keys(&a.1, &b.1, ob));
                part = order_keys.iter().map(|(ri, _)| *ri).collect();
            }

            // Prepare optional dummy AggState for SUM / COUNT.
            let agg_func = match call.func {
                WindowFunc::Sum => Some(AggFunc::Sum),
                WindowFunc::CountStar => Some(AggFunc::CountStar),
                WindowFunc::Count => Some(AggFunc::Count),
                _ => None,
            };
            let mut agg_state = agg_func.map(|af| {
                AggState::init(&AggCall {
                    func: af,
                    arg: call.arg.clone(),
                    return_type: call.return_type.clone(),
                })
            });

            let mut dense_rank: i64 = 0;
            let mut group_start: usize = 0;
            while group_start < part.len() {
                let mut group_end = group_start + 1;
                if !call.order_by.is_empty() {
                    while group_end < part.len()
                        && compare_sort_keys(
                            &order_keys[group_start].1,
                            &order_keys[group_end].1,
                            &call.order_by,
                        ) == Ordering::Equal
                    {
                        group_end += 1;
                    }
                } else if matches!(
                    call.func,
                    WindowFunc::Sum
                        | WindowFunc::CountStar
                        | WindowFunc::Count
                        | WindowFunc::Rank
                        | WindowFunc::DenseRank
                ) {
                    // Whole partition is one frame / peer group when ORDER BY is omitted.
                    group_end = part.len();
                }

                dense_rank += 1;
                match call.func {
                    WindowFunc::RowNumber => {
                        for (offset, &ri) in part[group_start..group_end].iter().enumerate() {
                            col[ri] = ScalarValue::Int64((group_start + offset + 1) as i64);
                        }
                    }
                    WindowFunc::Rank => {
                        let r = (group_start + 1) as i64;
                        for &ri in &part[group_start..group_end] {
                            col[ri] = ScalarValue::Int64(r);
                        }
                    }
                    WindowFunc::DenseRank => {
                        for &ri in &part[group_start..group_end] {
                            col[ri] = ScalarValue::Int64(dense_rank);
                        }
                    }
                    WindowFunc::Sum | WindowFunc::CountStar | WindowFunc::Count => {
                        if let Some(ref mut st) = agg_state {
                            for &ri in &part[group_start..group_end] {
                                if call.func == WindowFunc::CountStar {
                                    st.update_count_star();
                                } else if let Some(ref arg_expr) = call.arg {
                                    st.update(&eval_expr(arg_expr, &rows[ri])?)?;
                                }
                            }
                            let val = st.finalize(&call.return_type)?;
                            for &ri in &part[group_start..group_end] {
                                col[ri] = val.clone();
                            }
                        }
                    }
                }
                group_start = group_end;
            }
        }

        out_cols.push(col);
    }

    Ok(out_cols)
}

pub struct VectorizedWindow {
    exprs: Vec<WindowCall>,
    output_schema: Schema,
    child: Box<dyn PhysicalOperator>,
    results: Vec<DataChunk>,
    emit_idx: usize,
    materialized: bool,
    metrics: OperatorMetrics,
}

impl VectorizedWindow {
    pub fn new(
        exprs: Vec<WindowCall>,
        output_schema: Schema,
        child: Box<dyn PhysicalOperator>,
    ) -> Self {
        Self {
            exprs,
            output_schema,
            child,
            results: Vec::new(),
            emit_idx: 0,
            materialized: false,
            metrics: OperatorMetrics::default(),
        }
    }

    fn compute_all(&mut self) -> Result<()> {
        let mut rows: Vec<Vec<ScalarValue>> = Vec::new();
        while let Some(chunk) = self.child.next_chunk()? {
            let t0 = Instant::now();
            let len = chunk.len();
            let width = chunk.columns.len();
            self.metrics.rows_in += len as u64;
            for r in 0..len {
                let mut row = Vec::with_capacity(width);
                for c in 0..width {
                    row.push(chunk.value_at(c, r));
                }
                rows.push(row);
            }
            self.metrics.elapsed_ns += t0.elapsed().as_nanos() as u64;
        }

        let t0 = Instant::now();
        let win_cols = compute_window_columns(
            &rows,
            &self.exprs,
            crate::baseline::row_executor::eval_row_expr,
        )?;
        let base_width = self.child.schema().len();
        let total = rows.len();
        let mut start = 0usize;
        while start < total {
            let end = (start + VECTOR_SIZE).min(total);
            let mut cols = Vec::with_capacity(self.output_schema.len());
            for ci in 0..base_width {
                let ty = &self.output_schema.columns[ci].data_type;
                let vals: Vec<ScalarValue> = rows[start..end].iter().map(|r| r[ci].clone()).collect();
                cols.push(scalars_to_vector(vals, ty)?);
            }
            for (wi, wcol) in win_cols.iter().enumerate() {
                let ty = &self.output_schema.columns[base_width + wi].data_type;
                let vals: Vec<ScalarValue> = wcol[start..end].to_vec();
                cols.push(scalars_to_vector(vals, ty)?);
            }
            let chunk = DataChunk::new(cols, end - start)?;
            self.metrics.rows_out += chunk.len() as u64;
            self.metrics.batches_out += 1;
            self.results.push(chunk);
            start = end;
        }
        self.metrics.elapsed_ns += t0.elapsed().as_nanos() as u64;
        Ok(())
    }
}

impl PhysicalOperator for VectorizedWindow {
    fn name(&self) -> &str {
        "Window"
    }

    fn detail(&self) -> String {
        let names: Vec<String> = self.exprs.iter().map(|w| w.display_name()).collect();
        format!("exprs=[{}]", names.join(", "))
    }

    fn schema(&self) -> &Schema {
        &self.output_schema
    }

    fn open(&mut self) -> Result<()> {
        self.results.clear();
        self.emit_idx = 0;
        self.materialized = false;
        self.metrics = OperatorMetrics::default();
        self.child.open()
    }

    fn next_chunk(&mut self) -> Result<Option<DataChunk>> {
        if !self.materialized {
            self.compute_all()?;
            self.materialized = true;
        }
        if self.emit_idx >= self.results.len() {
            return Ok(None);
        }
        let chunk = self.results[self.emit_idx].clone();
        self.emit_idx += 1;
        Ok(Some(chunk))
    }

    fn metrics(&self) -> OperatorMetrics {
        self.metrics.clone()
    }

    fn children(&self) -> Vec<&dyn PhysicalOperator> {
        vec![self.child.as_ref()]
    }
}

// Keep LogicalType imported cleanly if needed in future extensions.
#[allow(dead_code)]
fn _use_logical_type(_: &LogicalType) {}
