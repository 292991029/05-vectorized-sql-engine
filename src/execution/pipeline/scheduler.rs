use crate::error::{EngineError, Result};
use crate::execution::column_store::ColumnStore;
use crate::execution::expr_eval::{eval_expr, scalars_to_vector};
use crate::execution::hash::{OpenHashIndex, hash_key_vectors};
use crate::execution::operators::PhysicalOperator;
use crate::execution::operators::filter::apply_filter_to_chunk;
use crate::execution::operators::hash_agg::AggState;
use crate::execution::operators::hash_join::BuiltHashTable;
use crate::planner::PhysicalPlanner;
use crate::planner::explain::format_bound_expr;
use crate::planner::logical_plan::{BuildSide, LogicalPlan};
use crate::planner::optimizer::split_conjunction;
use crate::profile::Profile;
use crate::sql::ast::JoinType;
use crate::sql::binder::{AggCall, AggFunc, BoundExpr, SortKey};
use crate::sql::catalog::TableSource;
use crate::storage::{CsvTableSource, ParquetTableSource, Schema, TableFilter};
use crate::types::{ColumnVector, DataChunk, FlatData, LogicalType, VECTOR_SIZE};
use std::fmt::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering as AtomicOrdering};
use std::time::Instant;

const CSV_PARALLEL_MIN_BYTES: u64 = 4 * 1024 * 1024;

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

struct PostPipeline {
    having: Option<BoundExpr>,
    final_proj: Option<(Vec<(String, BoundExpr)>, Schema)>,
    order_by: Option<Vec<SortKey>>,
    limit: Option<(Option<usize>, usize)>,
    topn: Option<(Vec<SortKey>, usize, usize)>,
}

struct ParallelAggSpec {
    table_name: String,
    source: TableSource,
    projection: Option<Vec<usize>>,
    scan_filters: Vec<TableFilter>,
    scan_schema: Schema,
    where_pred: Option<BoundExpr>,
    group_by: Vec<BoundExpr>,
    aggs: Vec<AggCall>,
    agg_schema: Schema,
    post: PostPipeline,
}

struct ParallelJoinSpec {
    join_type: JoinType,
    on: Vec<(BoundExpr, BoundExpr)>,
    residual: Option<BoundExpr>,
    effective_build_side: BuildSide,
    join_schema: Schema,
    build_plan: LogicalPlan,
    probe_table_name: String,
    probe_pq: ParquetTableSource,
    probe_projection: Option<Vec<usize>>,
    probe_filters: Vec<TableFilter>,
    probe_scan_schema: Schema,
    probe_where: Option<BoundExpr>,
    // Optional post-join aggregation
    agg: Option<(Vec<BoundExpr>, Vec<AggCall>, Schema)>,
    post: PostPipeline,
}

/// Attempts to execute a Parquet- or large-CSV-backed OLAP plan with Morsel-Driven parallelism:
/// - Pattern A: `ParquetScan -> [Filter] -> Aggregate -> [Having/Project/Sort/TopN/Limit]`
/// - Pattern B: `Join(Build, ParquetScan -> [Filter]) -> [Aggregate] -> [Having/Project/Sort/TopN/Limit]`
/// - Pattern C: `CsvScan (>= 4MB) -> [Filter] -> Aggregate -> [Having/Project/Sort/TopN/Limit]`
///
/// Returns `Ok(None)` if the plan does not match or lacks sufficient parallelism so callers
/// fall back seamlessly to the Pull-Based vectorized engine.
pub fn execute_parallel_parquet_pipeline(
    plan: &LogicalPlan,
    num_threads: usize,
) -> Result<Option<(Schema, Vec<DataChunk>, String)>> {
    run_parallel(plan, num_threads, None, None)
}

#[inline]
fn check_cancelled(cancel: Option<&AtomicBool>) -> Result<()> {
    if cancel.is_some_and(|f| f.load(AtomicOrdering::Relaxed)) {
        return Err(EngineError::ExecutionError("query cancelled".to_string()));
    }
    Ok(())
}

pub(crate) fn run_parallel(
    plan: &LogicalPlan,
    num_threads: usize,
    trace: Option<&mut Profile>,
    cancel: Option<&AtomicBool>,
) -> Result<Option<(Schema, Vec<DataChunk>, String)>> {
    if num_threads <= 1 {
        return Ok(None);
    }
    check_cancelled(cancel)?;

    if let Some(spec) = extract_parallel_agg_spec(plan) {
        let source = spec.source.clone();
        return match source {
            TableSource::Parquet(pq) => {
                execute_parallel_parquet_agg(spec, pq, num_threads, trace, cancel)
            }
            TableSource::Csv(csv) => execute_parallel_csv_agg(spec, csv, num_threads, trace, cancel),
        };
    }

    if let Some(spec) = extract_parallel_join_spec(plan) {
        return execute_parallel_join_probe(spec, num_threads, trace, cancel);
    }

    Ok(None)
}

fn peel_post_pipeline(mut cur: &LogicalPlan) -> (PostPipeline, &LogicalPlan) {
    let mut limit = None;
    let mut topn = None;
    let mut order_by = None;
    let mut final_proj = None;
    let mut having = None;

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

    if let LogicalPlan::Projection {
        exprs,
        schema,
        input,
    } = cur
    {
        final_proj = Some((exprs.clone(), schema.clone()));
        cur = input;
    }

    if let LogicalPlan::Filter { predicate, input } = cur
        && matches!(input.as_ref(), LogicalPlan::Aggregate { .. })
    {
        having = Some(predicate.clone());
        cur = input;
    }

    (
        PostPipeline {
            having,
            final_proj,
            order_by,
            limit,
            topn,
        },
        cur,
    )
}

fn extract_parallel_agg_spec(plan: &LogicalPlan) -> Option<ParallelAggSpec> {
    let (post, cur) = peel_post_pipeline(plan);
    let LogicalPlan::Aggregate {
        group_by,
        aggs,
        schema: agg_schema,
        input: agg_input,
    } = cur
    else {
        return None;
    };

    let (where_pred, scan_node) = match agg_input.as_ref() {
        LogicalPlan::Filter { predicate, input } => (Some(predicate.clone()), input.as_ref()),
        other => (None, other),
    };

    let LogicalPlan::Scan {
        table_name,
        source,
        projection,
        filters,
        schema: scan_schema,
    } = scan_node
    else {
        return None;
    };

    Some(ParallelAggSpec {
        table_name: table_name.clone(),
        source: source.clone(),
        projection: projection.clone(),
        scan_filters: filters.clone(),
        scan_schema: scan_schema.clone(),
        where_pred,
        group_by: group_by.clone(),
        aggs: aggs.clone(),
        agg_schema: agg_schema.clone(),
        post,
    })
}

fn extract_parallel_join_spec(plan: &LogicalPlan) -> Option<ParallelJoinSpec> {
    let (post, mut cur) = peel_post_pipeline(plan);
    let agg = if let LogicalPlan::Aggregate {
        group_by,
        aggs,
        schema,
        input,
    } = cur
    {
        cur = input;
        Some((group_by.clone(), aggs.clone(), schema.clone()))
    } else {
        None
    };

    let LogicalPlan::Join {
        join_type,
        on,
        residual,
        build_side,
        schema: join_schema,
        left,
        right,
    } = cur
    else {
        return None;
    };

    if on.is_empty() || !matches!(join_type, JoinType::Inner | JoinType::Left) {
        return None;
    }

    let effective_build_side = if *join_type == JoinType::Left {
        BuildSide::Right
    } else {
        *build_side
    };

    let (build_plan, probe_node) = match effective_build_side {
        BuildSide::Left => (left.as_ref(), right.as_ref()),
        BuildSide::Right => (right.as_ref(), left.as_ref()),
    };

    let (probe_where, probe_scan) = match probe_node {
        LogicalPlan::Filter { predicate, input } => (Some(predicate.clone()), input.as_ref()),
        other => (None, other),
    };

    let LogicalPlan::Scan {
        table_name,
        source: TableSource::Parquet(probe_pq),
        projection,
        filters,
        schema: probe_scan_schema,
    } = probe_scan
    else {
        return None;
    };

    Some(ParallelJoinSpec {
        join_type: *join_type,
        on: on.clone(),
        residual: residual.clone(),
        effective_build_side,
        join_schema: join_schema.clone(),
        build_plan: build_plan.clone(),
        probe_table_name: table_name.clone(),
        probe_pq: probe_pq.clone(),
        probe_projection: projection.clone(),
        probe_filters: filters.clone(),
        probe_scan_schema: probe_scan_schema.clone(),
        probe_where,
        agg,
        post,
    })
}

/// Thread-local unboxed aggregation state (shared by Parquet agg, CSV agg, and Join+Agg!).
struct LocalAggOutput {
    times: [u64; 3], // [scan/probe, filter, agg]
    global_states: Vec<AggState>,
    group_hashes: Vec<u64>,
    group_keys: Vec<ColumnStore>,
    group_states: Vec<Vec<AggState>>,
    chunks: Vec<DataChunk>,
}

struct AggAccumulator {
    is_global: bool,
    global_states: Vec<AggState>,
    table: OpenHashIndex,
    group_hashes: Vec<u64>,
    group_keys: Vec<ColumnStore>,
    group_states: Vec<Vec<AggState>>,
    batch_hashes: Vec<u64>,
}

impl AggAccumulator {
    fn new(group_by: &[BoundExpr], aggs: &[AggCall], agg_schema: &Schema) -> Self {
        let is_global = group_by.is_empty();
        let global_states = if is_global {
            aggs.iter().map(AggState::init).collect()
        } else {
            Vec::new()
        };
        let group_keys = (0..group_by.len())
            .map(|ci| ColumnStore::new(agg_schema.columns[ci].data_type.clone()))
            .collect();
        Self {
            is_global,
            global_states,
            table: OpenHashIndex::with_capacity(128),
            group_hashes: Vec::new(),
            group_keys,
            group_states: Vec::new(),
            batch_hashes: Vec::new(),
        }
    }

    fn consume(&mut self, group_by: &[BoundExpr], aggs: &[AggCall], chunk: &DataChunk) -> Result<()> {
        if self.is_global {
            return update_global_states(&mut self.global_states, aggs, chunk);
        }
        let len = chunk.len();
        let key_vecs: Vec<ColumnVector> = group_by
            .iter()
            .map(|e| eval_expr(e, chunk))
            .collect::<Result<Vec<_>>>()?;
        let arg_vecs: Vec<Option<ColumnVector>> = aggs
            .iter()
            .map(|a| a.arg.as_ref().map(|e| eval_expr(e, chunk)).transpose())
            .collect::<Result<Vec<_>>>()?;

        hash_key_vectors(&key_vecs, len, &mut self.batch_hashes);
        for (row, &h) in self.batch_hashes.iter().enumerate().take(len) {
            let next_id = self.group_hashes.len() as u32;
            let (gid, is_new) =
                self.table
                    .find_or_insert(h, next_id, &self.group_hashes, |eid| {
                        let er = eid as usize;
                        self.group_keys
                            .iter()
                            .zip(key_vecs.iter())
                            .all(|(ks, kv)| ks.eq_with_vector(er, kv, row, true))
                    });
            if is_new {
                self.group_hashes.push(h);
                for (ks, kv) in self.group_keys.iter_mut().zip(key_vecs.iter()) {
                    ks.push_from_vector(kv, row)?;
                }
                self.group_states
                    .push(aggs.iter().map(AggState::init).collect());
            }
            let st_vec = &mut self.group_states[gid as usize];
            for ai in 0..aggs.len() {
                if aggs[ai].func == AggFunc::CountStar {
                    st_vec[ai].update_count_star();
                } else if let Some(ref vec) = arg_vecs[ai] {
                    st_vec[ai].update_from_vector(vec, row)?;
                }
            }
        }
        Ok(())
    }
}

fn merge_and_emit_aggs(
    worker_results: Vec<Result<LocalAggOutput>>,
    group_by: &[BoundExpr],
    aggs: &[AggCall],
    agg_schema: &Schema,
) -> Result<(Vec<DataChunk>, u64, [u64; 3])> {
    let mut times = [0_u64; 3];
    let is_global = group_by.is_empty();
    let mut agg_chunks = Vec::new();
    let agg_out_rows: u64;

    if is_global {
        let mut merged: Vec<AggState> = aggs.iter().map(AggState::init).collect();
        for wr in worker_results {
            let w = wr?;
            for (sum, t) in times.iter_mut().zip(w.times) {
                *sum += t;
            }
            for (dst, src) in merged.iter_mut().zip(w.global_states.iter()) {
                dst.merge(src)?;
            }
        }
        let mut cols = Vec::with_capacity(merged.len());
        for (ai, st) in merged.iter().enumerate() {
            let ty = &agg_schema.columns[ai].data_type;
            cols.push(scalars_to_vector(vec![st.finalize(ty)?], ty)?);
        }
        agg_chunks.push(DataChunk::new(cols, 1)?);
        agg_out_rows = 1;
    } else {
        let ng = group_by.len();
        let na = aggs.len();
        let mut table = OpenHashIndex::with_capacity(128);
        let mut merged_hashes: Vec<u64> = Vec::new();
        let mut merged_keys: Vec<ColumnStore> = (0..ng)
            .map(|ci| ColumnStore::new(agg_schema.columns[ci].data_type.clone()))
            .collect();
        let mut merged_states: Vec<Vec<AggState>> = Vec::new();

        for wr in worker_results {
            let w = wr?;
            for (sum, t) in times.iter_mut().zip(w.times) {
                *sum += t;
            }
            for (local_row, (&h, states)) in w
                .group_hashes
                .iter()
                .zip(w.group_states.into_iter())
                .enumerate()
            {
                let next_id = merged_hashes.len() as u32;
                let (gid, is_new) =
                    table.find_or_insert(h, next_id, &merged_hashes, |eid| {
                        let er = eid as usize;
                        merged_keys
                            .iter()
                            .zip(w.group_keys.iter())
                            .all(|(mk, wk)| mk.eq_with_store(er, wk, local_row, true))
                    });
                if is_new {
                    merged_hashes.push(h);
                    for (mk, wk) in merged_keys.iter_mut().zip(w.group_keys.iter()) {
                        mk.push_from_store(wk, local_row)?;
                    }
                    merged_states.push(states);
                } else {
                    for (dst, src) in merged_states[gid as usize].iter_mut().zip(states.iter()) {
                        dst.merge(src)?;
                    }
                }
            }
        }

        let total = merged_hashes.len();
        let mut start = 0usize;
        while start < total {
            let end = (start + VECTOR_SIZE).min(total);
            let mut cols = Vec::with_capacity(ng + na);
            for mk in &merged_keys {
                cols.push(mk.slice_to_vector(start, end));
            }
            for ai in 0..na {
                let ty = &agg_schema.columns[ng + ai].data_type;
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

    Ok((agg_chunks, agg_out_rows, times))
}

fn apply_post_pipeline(
    post: PostPipeline,
    mut cur_schema: Schema,
    mut cur_chunks: Vec<DataChunk>,
) -> Result<(Schema, Vec<DataChunk>, Vec<&'static str>)> {
    let mut final_ops = Vec::new();
    if let Some(having_pred) = post.having {
        final_ops.push("Having");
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

    if let Some((exprs, proj_schema)) = post.final_proj {
        final_ops.push("Project");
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

    if let Some((ob, lim, off)) = post.topn {
        final_ops.push("TopN");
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
        if let Some(ob) = post.order_by {
            final_ops.push("Sort");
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
        if let Some((lim, off)) = post.limit {
            final_ops.push("Limit");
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

    Ok((cur_schema, cur_chunks, final_ops))
}

fn execute_parallel_parquet_agg(
    spec: ParallelAggSpec,
    pq_source: ParquetTableSource,
    num_threads: usize,
    trace: Option<&mut Profile>,
    cancel: Option<&AtomicBool>,
) -> Result<Option<(Schema, Vec<DataChunk>, String)>> {
    let t_start = Instant::now();
    let coord = ParquetMorselCoordinator::new(pq_source, spec.projection.clone(), &spec.scan_filters)?;
    if coord.active_count() < 2 {
        return Ok(None);
    }

    let workers = num_threads.min(coord.active_count());
    let mut conjuncts = Vec::new();
    if let Some(ref pred) = spec.where_pred {
        split_conjunction(pred.clone(), &mut conjuncts);
    }

    let total_scanned = AtomicU64::new(0);
    let total_filtered = AtomicU64::new(0);
    let profiling = trace.is_some();
    let clock = || profiling.then(Instant::now);
    let elapsed = |t: Option<Instant>| t.map_or(0, |t| t.elapsed().as_nanos() as u64);

    let worker_results: Vec<Result<LocalAggOutput>> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(workers);
        for _ in 0..workers {
            let coord_ref = &coord;
            let conj_ref = &conjuncts;
            let gb_ref = &spec.group_by;
            let aggs_ref = &spec.aggs;
            let agg_schema_ref = &spec.agg_schema;
            let scanned_ref = &total_scanned;
            let filtered_ref = &total_filtered;

            handles.push(s.spawn(move || -> Result<LocalAggOutput> {
                let mut times = [0_u64; 3];
                let mut rows_scanned = 0_u64;
                let mut rows_after_filter = 0_u64;
                let mut acc = AggAccumulator::new(gb_ref, aggs_ref, agg_schema_ref);

                while let Some(rg_idx) = coord_ref.claim_next_row_group() {
                    check_cancelled(cancel)?;
                    let start = clock();
                    let mut reader = coord_ref
                        .source
                        .scan_row_groups(coord_ref.projection.clone(), vec![rg_idx])?;
                    times[0] += elapsed(start);
                    loop {
                        check_cancelled(cancel)?;
                        let start = clock();
                        let batch = reader.next_chunk()?;
                        times[0] += elapsed(start);
                        let Some(mut chunk) = batch else { break };
                        rows_scanned += chunk.len() as u64;

                        if !conj_ref.is_empty() {
                            let start = clock();
                            let matched = apply_filter_to_chunk(conj_ref, &mut chunk)?;
                            times[1] += elapsed(start);
                            if !matched {
                                continue;
                            }
                        }
                        rows_after_filter += chunk.len() as u64;

                        let start = clock();
                        acc.consume(gb_ref, aggs_ref, &chunk)?;
                        times[2] += elapsed(start);
                    }
                }

                scanned_ref.fetch_add(rows_scanned, AtomicOrdering::Relaxed);
                filtered_ref.fetch_add(rows_after_filter, AtomicOrdering::Relaxed);
                Ok(LocalAggOutput {
                    times,
                    global_states: acc.global_states,
                    group_hashes: acc.group_hashes,
                    group_keys: acc.group_keys,
                    group_states: acc.group_states,
                    chunks: Vec::new(),
                })
            }));
        }
        join_handles(handles)
    });

    let merge_start = clock();
    let (agg_chunks, agg_out_rows, mut times) =
        merge_and_emit_aggs(worker_results, &spec.group_by, &spec.aggs, &spec.agg_schema)?;
    times[2] += elapsed(merge_start);

    let final_start = clock();
    let (cur_schema, cur_chunks, final_ops) =
        apply_post_pipeline(spec.post, spec.agg_schema.clone(), agg_chunks)?;
    let final_ns = elapsed(final_start);

    let elapsed_ms = (t_start.elapsed().as_nanos() as f64) / 1_000_000.0;
    let scanned = total_scanned.load(AtomicOrdering::Relaxed);
    let filtered = total_filtered.load(AtomicOrdering::Relaxed);
    let cols_str: Vec<&str> = spec.scan_schema.columns.iter().map(|c| c.name.as_str()).collect();
    let agg_names: Vec<String> = spec.aggs.iter().map(|a| a.display_name()).collect();
    let agg_label = if spec.group_by.is_empty() {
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
            if crate::execution::simd::has_avx2() { "AVX2" } else { "Scalar" },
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

fn execute_parallel_csv_agg(
    spec: ParallelAggSpec,
    csv_source: CsvTableSource,
    num_threads: usize,
    trace: Option<&mut Profile>,
    cancel: Option<&AtomicBool>,
) -> Result<Option<(Schema, Vec<DataChunk>, String)>> {
    let file_size = csv_source.file_size()?;
    if file_size < CSV_PARALLEL_MIN_BYTES {
        return Ok(None);
    }
    let t_start = Instant::now();
    let target_workers = num_threads.min((file_size / (2 * 1024 * 1024)).max(2) as usize);
    let ranges = csv_source.plan_safe_byte_ranges(target_workers)?;
    if ranges.len() < 2 {
        return Ok(None);
    }
    let workers = ranges.len();
    let mut conjuncts = Vec::new();
    if let Some(ref pred) = spec.where_pred {
        split_conjunction(pred.clone(), &mut conjuncts);
    }

    let total_scanned = AtomicU64::new(0);
    let total_filtered = AtomicU64::new(0);
    let profiling = trace.is_some();
    let clock = || profiling.then(Instant::now);
    let elapsed = |t: Option<Instant>| t.map_or(0, |t| t.elapsed().as_nanos() as u64);

    let worker_results: Vec<Result<LocalAggOutput>> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(workers);
        for &(start_b, end_b) in &ranges {
            let src_ref = &csv_source;
            let proj_ref = &spec.projection;
            let conj_ref = &conjuncts;
            let gb_ref = &spec.group_by;
            let aggs_ref = &spec.aggs;
            let agg_schema_ref = &spec.agg_schema;
            let scanned_ref = &total_scanned;
            let filtered_ref = &total_filtered;

            handles.push(s.spawn(move || -> Result<LocalAggOutput> {
                let mut times = [0_u64; 3];
                let mut rows_scanned = 0_u64;
                let mut rows_after_filter = 0_u64;
                let mut acc = AggAccumulator::new(gb_ref, aggs_ref, agg_schema_ref);

                let start = clock();
                let mut reader = src_ref.scan_byte_range(start_b, end_b, proj_ref.clone())?;
                times[0] += elapsed(start);
                loop {
                    check_cancelled(cancel)?;
                    let start = clock();
                    let batch = reader.next_chunk()?;
                    times[0] += elapsed(start);
                    let Some(mut chunk) = batch else { break };
                    rows_scanned += chunk.len() as u64;

                    if !conj_ref.is_empty() {
                        let start = clock();
                        let matched = apply_filter_to_chunk(conj_ref, &mut chunk)?;
                        times[1] += elapsed(start);
                        if !matched {
                            continue;
                        }
                    }
                    rows_after_filter += chunk.len() as u64;

                    let start = clock();
                    acc.consume(gb_ref, aggs_ref, &chunk)?;
                    times[2] += elapsed(start);
                }

                scanned_ref.fetch_add(rows_scanned, AtomicOrdering::Relaxed);
                filtered_ref.fetch_add(rows_after_filter, AtomicOrdering::Relaxed);
                Ok(LocalAggOutput {
                    times,
                    global_states: acc.global_states,
                    group_hashes: acc.group_hashes,
                    group_keys: acc.group_keys,
                    group_states: acc.group_states,
                    chunks: Vec::new(),
                })
            }));
        }
        join_handles(handles)
    });

    let merge_start = clock();
    let (agg_chunks, agg_out_rows, mut times) =
        merge_and_emit_aggs(worker_results, &spec.group_by, &spec.aggs, &spec.agg_schema)?;
    times[2] += elapsed(merge_start);

    let final_start = clock();
    let (cur_schema, cur_chunks, final_ops) =
        apply_post_pipeline(spec.post, spec.agg_schema.clone(), agg_chunks)?;
    let final_ns = elapsed(final_start);

    let elapsed_ms = (t_start.elapsed().as_nanos() as f64) / 1_000_000.0;
    let scanned = total_scanned.load(AtomicOrdering::Relaxed);
    let filtered = total_filtered.load(AtomicOrdering::Relaxed);
    let cols_str: Vec<&str> = spec.scan_schema.columns.iter().map(|c| c.name.as_str()).collect();
    let agg_names: Vec<String> = spec.aggs.iter().map(|a| a.display_name()).collect();
    let agg_label = if spec.group_by.is_empty() {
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
            "detail":format!("CsvMorselParallel × {workers}, {} + Merge", agg_names.join(", ")),
            "input":filtered, "output":agg_out_rows
        }));
        if let Some(ref pred) = spec.where_pred {
            trace.nodes.push(serde_json::json!({
                "name":"VectorizedFilter", "detail":format_bound_expr(pred), "depth":trace.nodes.len(),
                "elapsed_ns":times[1], "timing":"cpu_sum", "input":scanned, "output":filtered
            }));
        }
        trace.nodes.push(serde_json::json!({
            "name":"CsvScan", "depth":trace.nodes.len(), "elapsed_ns":times[0], "timing":"cpu_sum",
            "detail":format!("{}, cols=[{}]", spec.table_name, cols_str.join(", ")),
            "input":null, "output":scanned
        }));
    }

    let mut explain = String::from("EXPLAIN ANALYZE\n");
    let _ = writeln!(
        explain,
        "{agg_label} [CsvMorselParallel, threads={workers}, group_by={}, aggs=[{}]]   in={filtered}  out={agg_out_rows}",
        spec.group_by.len(),
        agg_names.join(", ")
    );
    let _ = writeln!(
        explain,
        "└── CsvScan [{}, cols=[{}]]   out={scanned}",
        spec.table_name,
        cols_str.join(", ")
    );
    let _ = writeln!(explain, "Total Execution Time: {elapsed_ms:.2}ms");

    Ok(Some((cur_schema, cur_chunks, explain)))
}

fn execute_parallel_join_probe(
    spec: ParallelJoinSpec,
    num_threads: usize,
    trace: Option<&mut Profile>,
    cancel: Option<&AtomicBool>,
) -> Result<Option<(Schema, Vec<DataChunk>, String)>> {
    let t_start = Instant::now();
    let coord = ParquetMorselCoordinator::new(
        spec.probe_pq.clone(),
        spec.probe_projection.clone(),
        &spec.probe_filters,
    )?;
    if coord.active_count() < 2 {
        return Ok(None);
    }

    let workers = num_threads.min(coord.active_count());
    let profiling = trace.is_some();
    let clock = || profiling.then(Instant::now);
    let elapsed = |t: Option<Instant>| t.map_or(0, |t| t.elapsed().as_nanos() as u64);

    // Phase 1: build side runs once into immutable `Arc<BuiltHashTable>`.
    let build_keys: Vec<BoundExpr> = spec
        .on
        .iter()
        .map(|(l, r)| match spec.effective_build_side {
            BuildSide::Left => l.clone(),
            BuildSide::Right => r.clone(),
        })
        .collect();
    let probe_keys: Vec<BoundExpr> = spec
        .on
        .iter()
        .map(|(l, r)| match spec.effective_build_side {
            BuildSide::Left => r.clone(),
            BuildSide::Right => l.clone(),
        })
        .collect();

    let mut build_op = PhysicalPlanner::plan(&spec.build_plan)?;
    build_op.open()?;
    let (built_table, build_rows_in, build_ns) =
        BuiltHashTable::build_from_operator(build_op.as_mut(), &build_keys)?;
    let built_arc = Arc::new(built_table);

    let mut probe_conjuncts = Vec::new();
    if let Some(ref pred) = spec.probe_where {
        split_conjunction(pred.clone(), &mut probe_conjuncts);
    }

    let total_scanned = AtomicU64::new(0);
    let total_filtered = AtomicU64::new(0);
    let total_joined = AtomicU64::new(0);

    // Phase 2: Morsel-Driven parallel Probe (+ optional thread-local Aggregate!).
    let worker_results: Vec<Result<LocalAggOutput>> = std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(workers);
        for _ in 0..workers {
            let coord_ref = &coord;
            let table_ref = Arc::clone(&built_arc);
            let pkeys_ref = &probe_keys;
            let conj_ref = &probe_conjuncts;
            let res_ref = spec.residual.as_ref();
            let join_schema_ref = &spec.join_schema;
            let agg_ref = spec.agg.as_ref();
            let join_type = spec.join_type;
            let side = spec.effective_build_side;
            let scanned_ref = &total_scanned;
            let filtered_ref = &total_filtered;
            let joined_ref = &total_joined;

            handles.push(s.spawn(move || -> Result<LocalAggOutput> {
                let mut times = [0_u64; 3];
                let mut rows_scanned = 0_u64;
                let mut rows_after_filter = 0_u64;
                let mut rows_joined = 0_u64;
                let mut probe_hashes = Vec::new();
                let mut acc = agg_ref.map(|(gb, aggs, schema)| AggAccumulator::new(gb, aggs, schema));
                let mut collected_chunks = Vec::new();

                while let Some(rg_idx) = coord_ref.claim_next_row_group() {
                    check_cancelled(cancel)?;
                    let start = clock();
                    let mut reader = coord_ref
                        .source
                        .scan_row_groups(coord_ref.projection.clone(), vec![rg_idx])?;
                    times[0] += elapsed(start);
                    loop {
                        check_cancelled(cancel)?;
                        let start = clock();
                        let batch = reader.next_chunk()?;
                        times[0] += elapsed(start);
                        let Some(mut chunk) = batch else { break };
                        rows_scanned += chunk.len() as u64;

                        if !conj_ref.is_empty() {
                            let start = clock();
                            let matched = apply_filter_to_chunk(conj_ref, &mut chunk)?;
                            times[1] += elapsed(start);
                            if !matched {
                                continue;
                            }
                        }
                        rows_after_filter += chunk.len() as u64;

                        let start = clock();
                        let joined = table_ref.probe_chunk(
                            &chunk,
                            pkeys_ref,
                            join_type,
                            side,
                            res_ref,
                            join_schema_ref,
                            &mut probe_hashes,
                        )?;
                        times[2] += elapsed(start);

                        for jchunk in joined {
                            rows_joined += jchunk.len() as u64;
                            if let (Some(a), Some((gb, aggs, _))) = (acc.as_mut(), agg_ref) {
                                a.consume(gb, aggs, &jchunk)?;
                            } else {
                                collected_chunks.push(jchunk);
                            }
                        }
                    }
                }

                scanned_ref.fetch_add(rows_scanned, AtomicOrdering::Relaxed);
                filtered_ref.fetch_add(rows_after_filter, AtomicOrdering::Relaxed);
                joined_ref.fetch_add(rows_joined, AtomicOrdering::Relaxed);

                match acc {
                    Some(a) => Ok(LocalAggOutput {
                        times,
                        global_states: a.global_states,
                        group_hashes: a.group_hashes,
                        group_keys: a.group_keys,
                        group_states: a.group_states,
                        chunks: Vec::new(),
                    }),
                    None => Ok(LocalAggOutput {
                        times,
                        global_states: Vec::new(),
                        group_hashes: Vec::new(),
                        group_keys: Vec::new(),
                        group_states: Vec::new(),
                        chunks: collected_chunks,
                    }),
                }
            }));
        }
        join_handles(handles)
    });

    let (mid_schema, mid_chunks, mid_rows, times) = if let Some((gb, aggs, agg_schema)) = &spec.agg {
        let (chunks, out_rows, t) = merge_and_emit_aggs(worker_results, gb, aggs, agg_schema)?;
        (agg_schema.clone(), chunks, out_rows, t)
    } else {
        let mut t = [0_u64; 3];
        let mut chunks = Vec::new();
        let mut total = 0_u64;
        for wr in worker_results {
            let w = wr?;
            for (s, x) in t.iter_mut().zip(w.times) {
                *s += x;
            }
            for c in w.chunks {
                total += c.len() as u64;
                chunks.push(c);
            }
        }
        (spec.join_schema.clone(), chunks, total, t)
    };

    let final_start = clock();
    let (cur_schema, cur_chunks, final_ops) =
        apply_post_pipeline(spec.post, mid_schema, mid_chunks)?;
    let final_ns = elapsed(final_start);

    let elapsed_ms = (t_start.elapsed().as_nanos() as f64) / 1_000_000.0;
    let scanned = total_scanned.load(AtomicOrdering::Relaxed);
    let filtered = total_filtered.load(AtomicOrdering::Relaxed);
    let joined = total_joined.load(AtomicOrdering::Relaxed);
    let cols_str: Vec<&str> = spec
        .probe_scan_schema
        .columns
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    let conds: Vec<String> = spec
        .on
        .iter()
        .map(|(l, r)| format!("{} = {}", format_bound_expr(l), format_bound_expr(r)))
        .collect();

    if let Some(trace) = trace {
        trace.workers = workers;
        if !final_ops.is_empty() {
            trace.nodes.push(serde_json::json!({
                "name":"Finalize", "detail":final_ops.join(" → "), "elapsed_ns":final_ns,
                "timing":"wall", "depth":0, "input":mid_rows,
                "output":cur_chunks.iter().map(DataChunk::len).sum::<usize>()
            }));
        }
        trace.nodes.push(serde_json::json!({
            "name":"HashJoin", "depth":trace.nodes.len(), "elapsed_ns":times[2] + build_ns, "timing":"cpu_sum",
            "detail":format!("MorselParallel × {workers}, {:?}, on=({})", spec.join_type, conds.join(" AND ")),
            "input":filtered + build_rows_in, "output":joined
        }));
        if let Some(ref pred) = spec.probe_where {
            trace.nodes.push(serde_json::json!({
                "name":"VectorizedFilter", "detail":format_bound_expr(pred), "depth":trace.nodes.len(),
                "elapsed_ns":times[1], "timing":"cpu_sum", "input":scanned, "output":filtered
            }));
        }
        trace.nodes.push(serde_json::json!({
            "name":"ParquetScan", "depth":trace.nodes.len(), "elapsed_ns":times[0], "timing":"cpu_sum",
            "detail":format!("{}, cols=[{}]", spec.probe_table_name, cols_str.join(", ")),
            "input":null, "output":scanned, "groups":coord.row_groups_total, "pruned":coord.row_groups_pruned
        }));
    }

    let mut explain = String::from("EXPLAIN ANALYZE\n");
    if spec.agg.is_some() {
        let _ = writeln!(
            explain,
            "HashAggregate [MorselParallel, threads={workers}]   in={joined}  out={mid_rows}"
        );
    }
    let _ = writeln!(
        explain,
        "HashJoin [MorselParallel, threads={workers}, {:?}, on=({}), build={:?}]   build_in={build_rows_in}  probe_in={filtered}  out={joined}",
        spec.join_type,
        conds.join(" AND "),
        spec.effective_build_side
    );
    if let Some(ref pred) = spec.probe_where {
        let _ = writeln!(
            explain,
            "└── VectorizedFilter [SIMD={}, {}]   in={scanned}  out={filtered}",
            if crate::execution::simd::has_avx2() { "AVX2" } else { "Scalar" },
            format_bound_expr(pred)
        );
        let _ = writeln!(
            explain,
            "    └── ParquetScan [{}, cols=[{}]]   out={scanned}  rg={}/{}_pruned",
            spec.probe_table_name,
            cols_str.join(", "),
            coord.row_groups_total,
            coord.row_groups_pruned
        );
    } else {
        let _ = writeln!(
            explain,
            "└── ParquetScan [{}, cols=[{}]]   out={scanned}  rg={}/{}_pruned",
            spec.probe_table_name,
            cols_str.join(", "),
            coord.row_groups_total,
            coord.row_groups_pruned
        );
    }
    let _ = writeln!(explain, "Total Execution Time: {elapsed_ms:.2}ms");

    Ok(Some((cur_schema, cur_chunks, explain)))
}

fn join_handles<T>(handles: Vec<std::thread::ScopedJoinHandle<'_, Result<T>>>) -> Vec<Result<T>> {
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
                        local = local.checked_add(v).ok_or_else(|| {
                            EngineError::ExecutionError("SUM decimal128 overflow".to_string())
                        })?;
                    }
                    if len > 0 {
                        *sum = sum.checked_add(local).ok_or_else(|| {
                            EngineError::ExecutionError("SUM decimal128 overflow".to_string())
                        })?;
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
                        local = local.checked_add(i128::from(v)).ok_or_else(|| {
                            EngineError::ExecutionError("SUM decimal128 overflow".to_string())
                        })?;
                    }
                    if len > 0 {
                        *sum = sum.checked_add(local).ok_or_else(|| {
                            EngineError::ExecutionError("SUM decimal128 overflow".to_string())
                        })?;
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
                        s.update_from_vector(&vec, row)?;
                    }
                    continue;
                }
            }
        }

        for row in 0..len {
            state.update_from_vector(&vec, row)?;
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
