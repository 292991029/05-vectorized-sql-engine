use crate::error::{EngineError, Result};
use crate::execution::expr_eval::{eval_expr, scalars_to_vector};
use crate::execution::hash::{OpenHashIndex, hash_key_vectors};
use crate::execution::operators::filter::apply_filter_to_chunk;
use crate::execution::operators::hash_agg::{AggState, keys_equal_for_group};
use crate::execution::operators::PhysicalOperator;
use crate::planner::explain::format_bound_expr;
use crate::planner::logical_plan::LogicalPlan;
use crate::planner::optimizer::split_conjunction;
use crate::profile::Profile;
use crate::sql::binder::{AggCall, AggFunc, BoundExpr, SortKey};
use crate::sql::catalog::TableSource;
use crate::storage::{ParquetTableSource, Schema, TableFilter};
use crate::types::{ColumnVector, DataChunk, FlatData, LogicalType, ScalarValue, VECTOR_SIZE};
use std::fmt::Write;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering as AtomicOrdering};
use std::time::Instant;

/// Lock-free Morsel coordinator distributing Parquet RowGroups across worker threads.
pub struct ParquetMorselCoordinator {
    source: ParquetTableSource,
    projection: Option<Vec<usize>>,
    active_rgs: Vec<usize>,
    next_idx: AtomicUsize,
    pub row_groups_total: u64,
    pub row_groups_pruned: u64,
}

impl ParquetMorselCoordinator {
    pub fn new(
        source: ParquetTableSource,
        projection: Option<Vec<usize>>,
        filters: &[TableFilter],
    ) -> Result<Self> {
        let (active_rgs, total, pruned) = source.plan_row_groups(filters)?;
        Ok(Self {
            source,
            projection,
            active_rgs,
            next_idx: AtomicUsize::new(0),
            row_groups_total: total,
            row_groups_pruned: pruned,
        })
    }

    pub fn active_count(&self) -> usize {
        self.active_rgs.len()
    }

    #[inline]
    pub fn claim_next_row_group(&self) -> Option<usize> {
        let idx = self.next_idx.fetch_add(1, AtomicOrdering::Relaxed);
        self.active_rgs.get(idx).copied()
    }
}

struct ParallelAggSpec<'a> {
    table_name: String,
    pq_source: ParquetTableSource,
    projection: Option<Vec<usize>>,
    scan_filters: Vec<TableFilter>,
    scan_schema: Schema,
    where_pred: Option<BoundExpr>,
    group_by: Vec<BoundExpr>,
    aggs: Vec<AggCall>,
    agg_schema: Schema,
    having: Option<BoundExpr>,
    final_proj: Option<(Vec<(String, BoundExpr)>, Schema)>,
    order_by: Option<Vec<SortKey>>,
    limit: Option<(Option<usize>, usize)>,
    topn: Option<(Vec<SortKey>, usize, usize)>,
    _marker: std::marker::PhantomData<&'a ()>,
}

/// Attempts to execute a Parquet-backed OLAP plan with Morsel-Driven parallelism.
/// Returns `Ok(None)` if the plan does not match a parallelizable pipeline pattern
/// (or `num_threads <= 1` or fewer than 2 active RowGroups), so callers fall back
/// cleanly to the Pull-Based vectorized engine.
pub fn execute_parallel_parquet_pipeline(
    plan: &LogicalPlan,
    num_threads: usize,
) -> Result<Option<(Schema, Vec<DataChunk>, String)>> {
    run_parallel(plan, num_threads, None)
}

pub(crate) fn run_parallel(
    plan: &LogicalPlan,
    num_threads: usize,
    trace: Option<&mut Profile>,
) -> Result<Option<(Schema, Vec<DataChunk>, String)>> {
    if num_threads <= 1 {
        return Ok(None);
    }

    if let Some(spec) = extract_parallel_agg_spec(plan) {
        return execute_parallel_agg(spec, num_threads, trace);
    }

    Ok(None)
}

fn extract_parallel_agg_spec<'a>(plan: &'a LogicalPlan) -> Option<ParallelAggSpec<'a>> {
    let mut cur = plan;
    let mut limit: Option<(Option<usize>, usize)> = None;
    let mut topn: Option<(Vec<SortKey>, usize, usize)> = None;
    let mut order_by: Option<Vec<SortKey>> = None;
    let mut final_proj: Option<(Vec<(String, BoundExpr)>, Schema)> = None;
    let mut having: Option<BoundExpr> = None;

    // Peel optional Limit / TopN / Sort
    match cur {
        LogicalPlan::TopN {
            order_by: ob,
            limit: l,
            offset: off,
            input,
        } => {
            topn = Some((ob.clone(), *l, *off));
            cur = input;
        }
        LogicalPlan::Limit {
            limit: l,
            offset: off,
            input,
        } => {
            limit = Some((*l, *off));
            cur = input;
            if let LogicalPlan::Sort {
                order_by: ob,
                input: s_in,
            } = cur
            {
                order_by = Some(ob.clone());
                cur = s_in;
            }
        }
        LogicalPlan::Sort {
            order_by: ob,
            input,
        } => {
            order_by = Some(ob.clone());
            cur = input;
        }
        _ => {}
    }

    // Peel optional post-aggregate Projection
    if let LogicalPlan::Projection {
        exprs,
        schema,
        input,
    } = cur
    {
        final_proj = Some((exprs.clone(), schema.clone()));
        cur = input;
    }

    // Peel optional HAVING Filter
    if let LogicalPlan::Filter { predicate, input } = cur
        && matches!(input.as_ref(), LogicalPlan::Aggregate { .. })
    {
        having = Some(predicate.clone());
        cur = input;
    }

    // Must hit Aggregate
    let LogicalPlan::Aggregate {
        group_by,
        aggs,
        schema: agg_schema,
        input: agg_input,
    } = cur
    else {
        return None;
    };

    // Optional pre-aggregate WHERE Filter
    let (where_pred, scan_node) = match agg_input.as_ref() {
        LogicalPlan::Filter { predicate, input } => (Some(predicate.clone()), input.as_ref()),
        other => (None, other),
    };

    // Leaf must be ParquetScan
    let LogicalPlan::Scan {
        table_name,
        source: TableSource::Parquet(pq_source),
        projection,
        filters,
        schema: scan_schema,
    } = scan_node
    else {
        return None;
    };

    Some(ParallelAggSpec {
        table_name: table_name.clone(),
        pq_source: pq_source.clone(),
        projection: projection.clone(),
        scan_filters: filters.clone(),
        scan_schema: scan_schema.clone(),
        where_pred,
        group_by: group_by.clone(),
        aggs: aggs.clone(),
        agg_schema: agg_schema.clone(),
        having,
        final_proj,
        order_by,
        limit,
        topn,
        _marker: std::marker::PhantomData,
    })
}

struct WorkerAggOutput {
    // Scan, filter and local aggregation, measured separately per worker.
    times: [u64; 3],
    global_states: Vec<AggState>,
    group_hashes: Vec<u64>,
    group_keys: Vec<Vec<ScalarValue>>,
    group_states: Vec<Vec<AggState>>,
}

fn execute_parallel_agg(
    spec: ParallelAggSpec<'_>,
    num_threads: usize,
    trace: Option<&mut Profile>,
) -> Result<Option<(Schema, Vec<DataChunk>, String)>> {
    let t_start = Instant::now();
    let coord = ParquetMorselCoordinator::new(
        spec.pq_source.clone(),
        spec.projection.clone(),
        &spec.scan_filters,
    )?;

    if coord.active_count() < 2 {
        // Not enough RowGroups to benefit from parallel workers; fall back to single-thread path.
        return Ok(None);
    }

    let workers = num_threads.min(coord.active_count());
    let is_global = spec.group_by.is_empty();
    let mut conjuncts = Vec::new();
    if let Some(ref pred) = spec.where_pred {
        split_conjunction(pred.clone(), &mut conjuncts);
    }

    let total_scanned = AtomicU64::new(0);
    let total_filtered = AtomicU64::new(0);
    let profiling = trace.is_some();
    let clock = || profiling.then(Instant::now);
    let elapsed = |t: Option<Instant>| t.map_or(0, |t| t.elapsed().as_nanos() as u64);

    let worker_results: Vec<Result<WorkerAggOutput>> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(workers);
        for _wid in 0..workers {
            let coord_ref = &coord;
            let conj_ref = &conjuncts;
            let gb_ref = &spec.group_by;
            let aggs_ref = &spec.aggs;
            let scanned_ref = &total_scanned;
            let filtered_ref = &total_filtered;

            handles.push(s.spawn(move || -> Result<WorkerAggOutput> {
                let mut times = [0_u64; 3];
                let mut rows_scanned = 0_u64;
                let mut rows_after_filter = 0_u64;
                let mut global_states: Vec<AggState> = if is_global {
                    aggs_ref.iter().map(AggState::init).collect()
                } else {
                    Vec::new()
                };
                let mut table = OpenHashIndex::with_capacity(128);
                let mut group_hashes = Vec::new();
                let mut group_keys: Vec<Vec<ScalarValue>> = Vec::new();
                let mut group_states: Vec<Vec<AggState>> = Vec::new();
                let mut batch_hashes = Vec::new();

                while let Some(rg_idx) = coord_ref.claim_next_row_group() {
                    let start = clock();
                    let mut reader = coord_ref
                        .source
                        .scan_row_groups(coord_ref.projection.clone(), vec![rg_idx])?;
                    times[0] += elapsed(start);
                    loop {
                        let start = clock();
                        let batch = reader.next_chunk()?;
                        times[0] += elapsed(start);
                        let Some(mut chunk) = batch else { break };
                        let in_len = chunk.len();
                        rows_scanned += in_len as u64;

                        if !conj_ref.is_empty() {
                            let start = clock();
                            let matched = apply_filter_to_chunk(conj_ref, &mut chunk)?;
                            times[1] += elapsed(start);
                            if !matched {
                                continue;
                            }
                        }
                        let len = chunk.len();
                        rows_after_filter += len as u64;

                        let start = clock();
                        if is_global {
                            update_global_states(&mut global_states, aggs_ref, &chunk)?;
                        } else {
                            let key_vecs: Vec<ColumnVector> = gb_ref
                                .iter()
                                .map(|e| eval_expr(e, &chunk))
                                .collect::<Result<Vec<_>>>()?;
                            let arg_vecs: Vec<Option<ColumnVector>> = aggs_ref
                                .iter()
                                .map(|a| a.arg.as_ref().map(|e| eval_expr(e, &chunk)).transpose())
                                .collect::<Result<Vec<_>>>()?;

                            hash_key_vectors(&key_vecs, len, &mut batch_hashes);
                            for (row, &h) in batch_hashes.iter().enumerate().take(len) {
                                let row_keys: Vec<ScalarValue> =
                                    key_vecs.iter().map(|kv| kv.value_at(row)).collect();
                                let next_id = group_keys.len() as u32;
                                let (gid, is_new) = table.find_or_insert(
                                    h,
                                    next_id,
                                    &group_hashes,
                                    |eid| keys_equal_for_group(&group_keys[eid as usize], &row_keys),
                                );
                                if is_new {
                                    group_hashes.push(h);
                                    group_keys.push(row_keys);
                                    group_states.push(aggs_ref.iter().map(AggState::init).collect());
                                }
                                let st_vec = &mut group_states[gid as usize];
                                for ai in 0..aggs_ref.len() {
                                    if aggs_ref[ai].func == AggFunc::CountStar {
                                        st_vec[ai].update_count_star();
                                    } else if let Some(ref vec) = arg_vecs[ai] {
                                        st_vec[ai].update(&vec.value_at(row))?;
                                    }
                                }
                            }
                        }
                        times[2] += elapsed(start);
                    }
                }

                scanned_ref.fetch_add(rows_scanned, AtomicOrdering::Relaxed);
                filtered_ref.fetch_add(rows_after_filter, AtomicOrdering::Relaxed);
                Ok(WorkerAggOutput {
                    times,
                    global_states,
                    group_hashes,
                    group_keys,
                    group_states,
                })
            }));
        }

        let mut results = Vec::with_capacity(handles.len());
        for h in handles {
            match h.join() {
                Ok(r) => results.push(r),
                Err(_) => results.push(Err(EngineError::ExecutionError(
                    "parallel worker thread panicked".to_string(),
                ))),
            }
        }
        results
    });

    // Merge worker local states lock-free on coordinator thread.
    let mut times = [0_u64; 3];
    for worker in worker_results.iter().flatten() {
        for (sum, t) in times.iter_mut().zip(worker.times) {
            *sum += t;
        }
    }
    let merge_start = clock();
    let mut agg_chunks: Vec<DataChunk> = Vec::new();
    let agg_out_rows: u64;

    if is_global {
        let mut merged: Vec<AggState> = spec.aggs.iter().map(AggState::init).collect();
        for wr in worker_results {
            let w = wr?;
            for (dst, src) in merged.iter_mut().zip(w.global_states.iter()) {
                dst.merge(src)?;
            }
        }
        let mut cols = Vec::with_capacity(merged.len());
        for (ai, st) in merged.iter().enumerate() {
            let ty = &spec.agg_schema.columns[ai].data_type;
            cols.push(scalars_to_vector(vec![st.finalize(ty)?], ty)?);
        }
        agg_chunks.push(DataChunk::new(cols, 1)?);
        agg_out_rows = 1;
    } else {
        let mut table = OpenHashIndex::with_capacity(128);
        let mut merged_hashes: Vec<u64> = Vec::new();
        let mut merged_keys: Vec<Vec<ScalarValue>> = Vec::new();
        let mut merged_states: Vec<Vec<AggState>> = Vec::new();

        for wr in worker_results {
            let w = wr?;
            for ((h, keys), states) in w
                .group_hashes
                .into_iter()
                .zip(w.group_keys.into_iter())
                .zip(w.group_states.into_iter())
            {
                let next_id = merged_keys.len() as u32;
                let (gid, is_new) = table.find_or_insert(h, next_id, &merged_hashes, |eid| {
                    keys_equal_for_group(&merged_keys[eid as usize], &keys)
                });
                if is_new {
                    merged_hashes.push(h);
                    merged_keys.push(keys);
                    merged_states.push(states);
                } else {
                    for (dst, src) in merged_states[gid as usize].iter_mut().zip(states.iter()) {
                        dst.merge(src)?;
                    }
                }
            }
        }

        let ng = spec.group_by.len();
        let na = spec.aggs.len();
        let total = merged_keys.len();
        let mut start = 0usize;
        while start < total {
            let end = (start + VECTOR_SIZE).min(total);
            let mut cols = Vec::with_capacity(ng + na);
            for ci in 0..ng {
                let ty = &spec.agg_schema.columns[ci].data_type;
                let vals: Vec<ScalarValue> = (start..end).map(|g| merged_keys[g][ci].clone()).collect();
                cols.push(scalars_to_vector(vals, ty)?);
            }
            for ai in 0..na {
                let ty = &spec.agg_schema.columns[ng + ai].data_type;
                let mut vals = Vec::with_capacity(end - start);
                for st_vec in merged_states.iter().take(end).skip(start) {
                    vals.push(st_vec[ai].finalize(ty)?);
                }
                cols.push(scalars_to_vector(vals, ty)?);
            }
            agg_chunks.push(DataChunk::new(cols, end - start)?);
            start = end;
        }
        agg_out_rows = total as u64;
    }

    // Apply optional HAVING, Projection, Sort/TopN/Limit sequentially on small aggregated output.
    times[2] += elapsed(merge_start);
    let mut final_ops = Vec::new();
    let final_start = clock();
    let mut cur_schema = spec.agg_schema.clone();
    let mut cur_chunks = agg_chunks;

    if let Some(having_pred) = spec.having {
        if profiling { final_ops.push("Having"); }
        let mut h_conj = Vec::new();
        split_conjunction(having_pred, &mut h_conj);
        let mut next = Vec::new();
        for mut c in cur_chunks {
            if apply_filter_to_chunk(&h_conj, &mut c)? {
                next.push(c);
            }
        }
        cur_chunks = next;
    }

    if let Some((exprs, proj_schema)) = spec.final_proj {
        if profiling { final_ops.push("Project"); }
        let mut next = Vec::with_capacity(cur_chunks.len());
        for c in &cur_chunks {
            let mut cols = Vec::with_capacity(exprs.len());
            for (_, e) in &exprs {
                cols.push(eval_expr(e, c)?);
            }
            next.push(DataChunk::new(cols, c.len())?);
        }
        cur_chunks = next;
        cur_schema = proj_schema;
    }

    if let Some((ob, lim, off)) = spec.topn {
        if profiling { final_ops.push("TopN"); }
        let mut sort_op = crate::execution::operators::topn::TopNOperator::new(
            ob,
            lim,
            off,
            Box::new(MemSourceOp::new(cur_schema.clone(), cur_chunks)),
        );
        sort_op.open()?;
        let mut out = Vec::new();
        while let Some(c) = sort_op.next_chunk()? {
            out.push(c);
        }
        cur_chunks = out;
    } else {
        if let Some(ob) = spec.order_by {
            if profiling { final_ops.push("Sort"); }
            let mut sort_op = crate::execution::operators::sort::SortOperator::new(
                ob,
                Box::new(MemSourceOp::new(cur_schema.clone(), cur_chunks)),
            );
            sort_op.open()?;
            let mut out = Vec::new();
            while let Some(c) = sort_op.next_chunk()? {
                out.push(c);
            }
            cur_chunks = out;
        }
        if let Some((lim, off)) = spec.limit {
            if profiling { final_ops.push("Limit"); }
            let mut lim_op = crate::execution::operators::limit::LimitOperator::new(
                lim,
                off,
                Box::new(MemSourceOp::new(cur_schema.clone(), cur_chunks)),
            );
            lim_op.open()?;
            let mut out = Vec::new();
            while let Some(c) = lim_op.next_chunk()? {
                out.push(c);
            }
            cur_chunks = out;
        }
    }

    let final_ns = elapsed(final_start);
    let elapsed_ms = (t_start.elapsed().as_nanos() as f64) / 1_000_000.0;
    let scanned = total_scanned.load(AtomicOrdering::Relaxed);
    let filtered = total_filtered.load(AtomicOrdering::Relaxed);
    let cols_str: Vec<&str> = spec
        .scan_schema
        .columns
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    let agg_names: Vec<String> = spec.aggs.iter().map(|a| a.display_name()).collect();
    let agg_label = if is_global {
        "GlobalAggregate"
    } else {
        "HashAggregate"
    };

    if let Some(trace) = trace {
        trace.workers = workers;
        if !final_ops.is_empty() {
            trace.nodes.push(serde_json::json!({
                "name":"Finalize", "detail":final_ops.join(" → "), "elapsed_ns":final_ns,
                "timing":"wall", "depth":0, "input":agg_out_rows,
                "output":cur_chunks.iter().map(DataChunk::len).sum::<usize>()
            }));
        }
        trace.nodes.push(serde_json::json!({
            "name":agg_label, "depth":trace.nodes.len(), "elapsed_ns":times[2], "timing":"cpu_sum",
            "detail":format!("MorselParallel × {workers}, {} + Merge", agg_names.join(", ")),
            "input":filtered, "output":agg_out_rows
        }));
        if let Some(ref pred) = spec.where_pred {
            trace.nodes.push(serde_json::json!({
                "name":"VectorizedFilter", "detail":format_bound_expr(pred), "depth":trace.nodes.len(),
                "elapsed_ns":times[1], "timing":"cpu_sum", "input":scanned, "output":filtered
            }));
        }
        trace.nodes.push(serde_json::json!({
            "name":"ParquetScan", "depth":trace.nodes.len(), "elapsed_ns":times[0], "timing":"cpu_sum",
            "detail":format!("{}, cols=[{}]", spec.table_name, cols_str.join(", ")),
            "input":null, "output":scanned, "groups":coord.row_groups_total, "pruned":coord.row_groups_pruned
        }));
    }
    let mut explain = String::from("EXPLAIN ANALYZE\n");
    let _ = writeln!(
        explain,
        "{agg_label} [MorselParallel, threads={workers}, group_by={}, aggs=[{}]]   in={filtered}  out={agg_out_rows}",
        spec.group_by.len(),
        agg_names.join(", ")
    );
    if let Some(ref pred) = spec.where_pred {
        let _ = writeln!(
            explain,
            "└── VectorizedFilter [SIMD={}, {}]   in={scanned}  out={filtered}",
            if crate::execution::simd::has_avx2() {
                "AVX2"
            } else {
                "Scalar"
            },
            format_bound_expr(pred)
        );
        let _ = writeln!(
            explain,
            "    └── ParquetScan [{}, cols=[{}]]   out={scanned}  rg={}/{}_pruned",
            spec.table_name,
            cols_str.join(", "),
            coord.row_groups_total,
            coord.row_groups_pruned
        );
    } else {
        let _ = writeln!(
            explain,
            "└── ParquetScan [{}, cols=[{}]]   out={scanned}  rg={}/{}_pruned",
            spec.table_name,
            cols_str.join(", "),
            coord.row_groups_total,
            coord.row_groups_pruned
        );
    }
    let _ = writeln!(explain, "Total Execution Time: {elapsed_ms:.2}ms");

    Ok(Some((cur_schema, cur_chunks, explain)))
}

/// Zero-boxing fast path for updating global aggregate accumulators directly from flat slices.
pub fn update_global_states(
    states: &mut [AggState],
    aggs: &[AggCall],
    chunk: &DataChunk,
) -> Result<()> {
    let len = chunk.len();
    let sel = chunk.selection();

    for (ai, state) in states.iter_mut().enumerate() {
        if aggs[ai].func == AggFunc::CountStar {
            if let AggState::Count(c) = state {
                *c += len as i64;
            }
            continue;
        }
        let Some(ref arg_expr) = aggs[ai].arg else {
            continue;
        };
        let vec = eval_expr(arg_expr, chunk)?;

        // Fast unboxed loops for AllValid flat numeric columns.
        if let ColumnVector::Flat {
            logical_type,
            data,
            validity,
        } = &vec
            && validity.is_all_valid()
            && sel.is_none()
        {
            match (state, data) {
                (
                    AggState::SumDec128 {
                        sum,
                        has_val,
                        scale,
                    },
                    FlatData::Decimal128(vals),
                ) if matches!(logical_type, LogicalType::Decimal128 { scale: s, .. } if s == scale) =>
                {
                    let mut local = 0_i128;
                    for &v in vals.iter().take(len) {
                        local += v;
                    }
                    if len > 0 {
                        *sum += local;
                        *has_val = true;
                    }
                    continue;
                }
                (
                    AggState::SumDec128 {
                        sum,
                        has_val,
                        scale,
                    },
                    FlatData::Decimal64(vals),
                ) if matches!(logical_type, LogicalType::Decimal64 { scale: s, .. } if s == scale) =>
                {
                    let mut local = 0_i128;
                    for &v in vals.iter().take(len) {
                        local += i128::from(v);
                    }
                    if len > 0 {
                        *sum += local;
                        *has_val = true;
                    }
                    continue;
                }
                (AggState::SumI64 { sum, has_val }, FlatData::Int64(vals)) => {
                    let mut local = 0_i128;
                    for &v in vals.iter().take(len) {
                        local += i128::from(v);
                    }
                    if len > 0 {
                        *sum += local;
                        *has_val = true;
                    }
                    continue;
                }
                (AggState::SumF64 { sum, has_val }, FlatData::Float64(vals)) => {
                    let mut local = 0.0_f64;
                    for &v in vals.iter().take(len) {
                        local += v;
                    }
                    if len > 0 {
                        *sum += local;
                        *has_val = true;
                    }
                    continue;
                }
                (s, _) => {
                    for row in 0..len {
                        s.update(&vec.value_at(row))?;
                    }
                    continue;
                }
            }
        }

        for row in 0..len {
            state.update(&vec.value_at(row))?;
        }
    }
    Ok(())
}

struct MemSourceOp {
    schema: Schema,
    chunks: Vec<DataChunk>,
    idx: usize,
}

impl MemSourceOp {
    fn new(schema: Schema, chunks: Vec<DataChunk>) -> Self {
        Self {
            schema,
            chunks,
            idx: 0,
        }
    }
}

impl PhysicalOperator for MemSourceOp {
    fn name(&self) -> &str {
        "MemSource"
    }
    fn detail(&self) -> String {
        String::new()
    }
    fn schema(&self) -> &Schema {
        &self.schema
    }
    fn open(&mut self) -> Result<()> {
        self.idx = 0;
        Ok(())
    }
    fn next_chunk(&mut self) -> Result<Option<DataChunk>> {
        if self.idx >= self.chunks.len() {
            return Ok(None);
        }
        let c = self.chunks[self.idx].clone();
        self.idx += 1;
        Ok(Some(c))
    }
    fn metrics(&self) -> crate::execution::OperatorMetrics {
        crate::execution::OperatorMetrics::default()
    }
    fn children(&self) -> Vec<&dyn PhysicalOperator> {
        Vec::new()
    }
}
