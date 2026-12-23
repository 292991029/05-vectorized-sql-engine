use crate::error::{EngineError, Result};
use crate::execution::expr_eval::{
    eval_binary_scalar, eval_scalar_func_scalar, eval_unary_scalar, scalars_to_vector,
    sql_like_match,
};
use crate::execution::hash::hash_scalar;
use crate::execution::operators::hash_agg::{AggState, keys_equal_for_group};
use crate::execution::operators::sort::compare_sort_keys;
use crate::execution::operators::window::compute_window_columns;
use crate::planner::logical_plan::LogicalPlan;
use crate::planner::explain::format_bound_expr;
use crate::profile::Profile;
use crate::sql::ast::JoinType;
use crate::sql::binder::{AggCall, AggFunc, BoundExpr, SortKey, WindowCall};
use crate::sql::catalog::TableSource;
use crate::storage::{CsvBatchReader, ParquetBatchReader, Schema};
use crate::types::{DataChunk, ScalarValue, VECTOR_SIZE};
use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::{Arc, atomic::{AtomicU64, Ordering as AtomicOrdering}};
use std::time::Instant;

/// Classic row-at-a-time Volcano iterator baseline (no SIMD, no SelectionVector, no batching).
pub trait RowOperator: Send {
    fn schema(&self) -> &Schema;
    fn open(&mut self) -> Result<()>;
    fn next_row(&mut self) -> Result<Option<Vec<ScalarValue>>>;
}

pub fn execute_row_plan(plan: &LogicalPlan) -> Result<(Schema, Vec<DataChunk>)> {
    run_rows(plan, None)
}

pub(crate) fn run_rows(
    plan: &LogicalPlan,
    profile: Option<&mut Profile>,
) -> Result<(Schema, Vec<DataChunk>)> {
    let mut nodes = Vec::new();
    let mut root = build_node(plan, profile.is_some().then_some(&mut nodes), 0)?;
    let schema = root.schema().clone();
    root.open()?;
    let mut rows = Vec::new();
    while let Some(row) = root.next_row()? {
        rows.push(row);
    }
    if let Some(trace) = profile {
        // Preorder traversal. Direct children account for nested iterator time.
        for (i, node) in nodes.iter().enumerate() {
            let mut own = node.counters.ns.load(AtomicOrdering::Relaxed);
            let mut input = None;
            for child in nodes[i + 1..].iter().take_while(|c| c.depth > node.depth) {
                if child.depth == node.depth + 1 {
                    own = own.saturating_sub(child.counters.ns.load(AtomicOrdering::Relaxed));
                    *input.get_or_insert(0_u64) += child.counters.rows.load(AtomicOrdering::Relaxed);
                }
            }
            trace.nodes.push(serde_json::json!({
                "depth":node.depth, "name":node.name, "detail":node.detail, "elapsed_ns":own,
                "input":input, "output":node.counters.rows.load(AtomicOrdering::Relaxed)
            }));
        }
    }

    let mut chunks = Vec::new();
    let mut start = 0usize;
    while start < rows.len() {
        let end = (start + VECTOR_SIZE).min(rows.len());
        let mut cols = Vec::with_capacity(schema.len());
        for (ci, col_def) in schema.columns.iter().enumerate() {
            let vals: Vec<ScalarValue> = rows[start..end].iter().map(|r| r[ci].clone()).collect();
            cols.push(scalars_to_vector(vals, &col_def.data_type)?);
        }
        chunks.push(DataChunk::new(cols, end - start)?);
        start = end;
    }
    Ok((schema, chunks))
}

pub fn build_row_operator(plan: &LogicalPlan) -> Result<Box<dyn RowOperator>> {
    build_node(plan, None, 0)
}

#[derive(Default)]
struct Counters {
    ns: AtomicU64,
    rows: AtomicU64,
}

struct RowNode {
    depth: usize,
    name: &'static str,
    detail: String,
    counters: Arc<Counters>,
}

struct TimedRow {
    inner: Box<dyn RowOperator>,
    counters: Arc<Counters>,
}

impl RowOperator for TimedRow {
    fn schema(&self) -> &Schema { self.inner.schema() }

    fn open(&mut self) -> Result<()> {
        let start = Instant::now();
        let result = self.inner.open();
        self.counters.ns.fetch_add(start.elapsed().as_nanos() as u64, AtomicOrdering::Relaxed);
        result
    }

    fn next_row(&mut self) -> Result<Option<Vec<ScalarValue>>> {
        let start = Instant::now();
        let result = self.inner.next_row()?;
        self.counters.ns.fetch_add(start.elapsed().as_nanos() as u64, AtomicOrdering::Relaxed);
        if result.is_some() {
            self.counters.rows.fetch_add(1, AtomicOrdering::Relaxed);
        }
        Ok(result)
    }
}

fn build_node(
    plan: &LogicalPlan,
    mut trace: Option<&mut Vec<RowNode>>,
    depth: usize,
) -> Result<Box<dyn RowOperator>> {
    let counters = trace.as_deref_mut().map(|nodes| {
        let (name, detail) = match plan {
            LogicalPlan::EmptyRelation { .. } => ("RowEmptyRelation", "1 row".to_string()),
            LogicalPlan::Scan { table_name, schema, .. } => (
                "RowScan", format!("{table_name}, cols=[{}]",
                    schema.columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>().join(", "))
            ),
            LogicalPlan::Filter { predicate, .. } => ("RowFilter", format_bound_expr(predicate)),
            LogicalPlan::Projection { exprs, .. } => ("RowProject", format!("cols={}", exprs.len())),
            LogicalPlan::Aggregate { group_by, aggs, .. } =>
                ("RowAggregate", format!("group_by={}, aggs={}", group_by.len(), aggs.len())),
            LogicalPlan::Join { join_type, on, .. } =>
                ("RowHashJoin", format!("{join_type:?}, keys={}, build=Right", on.len())),
            LogicalPlan::Sort { order_by, .. } => ("RowSort", format!("keys={}", order_by.len())),
            LogicalPlan::Limit { limit, offset, .. } =>
                ("RowLimit", format!("limit={limit:?}, offset={offset}")),
            LogicalPlan::TopN { limit, offset, .. } =>
                ("RowSort + RowLimit", format!("limit={limit}, offset={offset}")),
            LogicalPlan::Window { exprs, .. } =>
                ("RowWindow", format!("exprs={}", exprs.len())),
        };
        let counters = Arc::new(Counters::default());
        nodes.push(RowNode { depth, name, detail, counters: counters.clone() });
        counters
    });
    let mut child = |p: &LogicalPlan| build_node(p, trace.as_deref_mut(), depth + 1);
    let inner: Box<dyn RowOperator> = match plan {
        LogicalPlan::EmptyRelation { schema } => Box::new(RowEmptyRelation {
            schema: schema.clone(),
            emitted: false,
        }),
        LogicalPlan::Scan {
            source,
            projection,
            schema,
            ..
        } => Box::new(RowScan {
            source: source.clone(),
            projection: projection.clone(),
            schema: schema.clone(),
            reader: None,
            buf: None,
            pos: 0,
        }),
        LogicalPlan::Filter { predicate, input } => Box::new(RowFilter {
            predicate: predicate.clone(),
            child: child(input)?,
        }),
        LogicalPlan::Projection {
            exprs,
            schema,
            input,
        } => Box::new(RowProject {
            exprs: exprs.iter().map(|(_, e)| e.clone()).collect(),
            schema: schema.clone(),
            child: child(input)?,
        }),
        LogicalPlan::Aggregate {
            group_by,
            aggs,
            schema,
            input,
        } => Box::new(RowAggregate {
            group_by: group_by.clone(),
            aggs: aggs.clone(),
            schema: schema.clone(),
            child: child(input)?,
            results: Vec::new(),
            idx: 0,
            done: false,
        }),
        LogicalPlan::Join {
            join_type,
            on,
            residual,
            schema,
            left,
            right,
            ..
        } => Box::new(RowHashJoin {
            join_type: *join_type,
            on: on.clone(),
            residual: residual.clone(),
            schema: schema.clone(),
            left: child(left)?,
            right: child(right)?,
            built: false,
            right_rows: Vec::new(),
            right_index: HashMap::new(),
            cur_left: None,
            pending: Vec::new(),
            pending_idx: 0,
        }),
        LogicalPlan::Sort { order_by, input } => Box::new(RowSort {
            order_by: order_by.clone(),
            child: child(input)?,
            results: Vec::new(),
            idx: 0,
            done: false,
        }),
        LogicalPlan::TopN {
            order_by,
            limit,
            offset,
            input,
        } => Box::new(RowLimit {
            limit: Some(*limit),
            offset: *offset,
            skipped: 0,
            emitted: 0,
            child: Box::new(RowSort {
                order_by: order_by.clone(),
                child: child(input)?,
                results: Vec::new(),
                idx: 0,
                done: false,
            }),
        }),
        LogicalPlan::Limit {
            limit,
            offset,
            input,
        } => Box::new(RowLimit {
            limit: *limit,
            offset: *offset,
            skipped: 0,
            emitted: 0,
            child: child(input)?,
        }),
        LogicalPlan::Window {
            exprs,
            schema,
            input,
        } => Box::new(RowWindow {
            exprs: exprs.clone(),
            schema: schema.clone(),
            child: child(input)?,
            results: Vec::new(),
            idx: 0,
            done: false,
        }),
    };
    match counters {
        Some(counters) => Ok(Box::new(TimedRow { inner, counters })),
        None => Ok(inner),
    }
}

pub fn eval_row_expr(expr: &BoundExpr, row: &[ScalarValue]) -> Result<ScalarValue> {
    match expr {
        BoundExpr::ColumnRef { index, .. } => row.get(*index).cloned().ok_or_else(|| {
            EngineError::ExecutionError(format!(
                "column index {index} out of range (row has {} cols)",
                row.len()
            ))
        }),
        BoundExpr::Literal(v) => Ok(v.clone()),
        BoundExpr::UnaryOp { op, expr, .. } => {
            let v = eval_row_expr(expr, row)?;
            eval_unary_scalar(*op, &v)
        }
        BoundExpr::BinaryOp {
            left,
            op,
            right,
            data_type,
        } => {
            let l = eval_row_expr(left, row)?;
            // Short-circuit 3VL boolean ops so guarded predicates (e.g. `x != 0 AND 10 / x > 1`)
            // match vectorized filter evaluation order safely.
            if *op == crate::sql::ast::BinaryOp::And && matches!(l, ScalarValue::Boolean(false)) {
                return Ok(ScalarValue::Boolean(false));
            }
            if *op == crate::sql::ast::BinaryOp::Or && matches!(l, ScalarValue::Boolean(true)) {
                return Ok(ScalarValue::Boolean(true));
            }
            let r = eval_row_expr(right, row)?;
            eval_binary_scalar(&l, *op, &r, data_type)
        }
        BoundExpr::IsNull { expr, negated } => {
            let is_null = eval_row_expr(expr, row)?.is_null();
            Ok(ScalarValue::Boolean(if *negated { !is_null } else { is_null }))
        }
        BoundExpr::InList {
            expr,
            list,
            negated,
        } => {
            if list.is_empty() {
                return Ok(ScalarValue::Boolean(*negated));
            }
            let lhs = eval_row_expr(expr, row)?;
            if lhs.is_null() {
                return Ok(ScalarValue::Null);
            }
            let mut saw_null = false;
            for item in list {
                let rhs = eval_row_expr(item, row)?;
                if rhs.is_null() {
                    saw_null = true;
                } else if lhs.partial_cmp_values(&rhs)? == Some(Ordering::Equal) {
                    return Ok(ScalarValue::Boolean(!*negated));
                }
            }
            if saw_null {
                Ok(ScalarValue::Null)
            } else {
                Ok(ScalarValue::Boolean(*negated))
            }
        }
        BoundExpr::Like {
            expr,
            pattern,
            negated,
        } => match (eval_row_expr(expr, row)?, eval_row_expr(pattern, row)?) {
            (ScalarValue::Utf8(s), ScalarValue::Utf8(p)) => {
                let m = sql_like_match(&s, &p);
                Ok(ScalarValue::Boolean(if *negated { !m } else { m }))
            }
            (ScalarValue::Null, _) | (_, ScalarValue::Null) => Ok(ScalarValue::Null),
            (a, b) => Err(EngineError::TypeError(format!(
                "LIKE requires VARCHAR operands, got {} and {}",
                a.logical_type(),
                b.logical_type()
            ))),
        },
        BoundExpr::Cast { expr, target_type } => eval_row_expr(expr, row)?.cast_to(target_type),
        BoundExpr::Case {
            when_then,
            else_expr,
            data_type,
        } => {
            for (w, t) in when_then {
                if matches!(eval_row_expr(w, row)?, ScalarValue::Boolean(true)) {
                    return eval_row_expr(t, row)?.cast_to(data_type);
                }
            }
            match else_expr {
                Some(e) => eval_row_expr(e, row)?.cast_to(data_type),
                None => Ok(ScalarValue::Null),
            }
        }
        BoundExpr::ScalarFunc {
            func,
            args,
            data_type,
        } => {
            let mut vals = Vec::with_capacity(args.len());
            for a in args {
                vals.push(eval_row_expr(a, row)?);
            }
            eval_scalar_func_scalar(*func, &vals, data_type)
        }
    }
}

enum RowReader {
    Csv(CsvBatchReader),
    Parquet(ParquetBatchReader),
}

struct RowEmptyRelation {
    schema: Schema,
    emitted: bool,
}

impl RowOperator for RowEmptyRelation {
    fn schema(&self) -> &Schema {
        &self.schema
    }
    fn open(&mut self) -> Result<()> {
        self.emitted = false;
        Ok(())
    }
    fn next_row(&mut self) -> Result<Option<Vec<ScalarValue>>> {
        if self.emitted {
            return Ok(None);
        }
        self.emitted = true;
        Ok(Some(Vec::new()))
    }
}

struct RowScan {
    source: TableSource,
    projection: Option<Vec<usize>>,
    schema: Schema,
    reader: Option<RowReader>,
    buf: Option<DataChunk>,
    pos: usize,
}

impl RowOperator for RowScan {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn open(&mut self) -> Result<()> {
        self.buf = None;
        self.pos = 0;
        self.reader = Some(match &self.source {
            TableSource::Csv(c) => RowReader::Csv(c.scan(self.projection.clone())?),
            TableSource::Parquet(p) => RowReader::Parquet(p.scan(self.projection.clone(), Vec::new())?),
        });
        Ok(())
    }

    fn next_row(&mut self) -> Result<Option<Vec<ScalarValue>>> {
        loop {
            if let Some(ref chunk) = self.buf
                && self.pos < chunk.len()
            {
                let row = (0..self.schema.len())
                    .map(|c| chunk.value_at(c, self.pos))
                    .collect();
                self.pos += 1;
                return Ok(Some(row));
            }
            let Some(ref mut reader) = self.reader else {
                return Ok(None);
            };
            let next = match reader {
                RowReader::Csv(r) => r.next_chunk()?,
                RowReader::Parquet(r) => r.next_chunk()?,
            };
            match next {
                Some(chunk) => {
                    self.buf = Some(chunk);
                    self.pos = 0;
                }
                None => return Ok(None),
            }
        }
    }
}

struct RowFilter {
    predicate: BoundExpr,
    child: Box<dyn RowOperator>,
}

impl RowOperator for RowFilter {
    fn schema(&self) -> &Schema {
        self.child.schema()
    }

    fn open(&mut self) -> Result<()> {
        self.child.open()
    }

    fn next_row(&mut self) -> Result<Option<Vec<ScalarValue>>> {
        while let Some(row) = self.child.next_row()? {
            if matches!(eval_row_expr(&self.predicate, &row)?, ScalarValue::Boolean(true)) {
                return Ok(Some(row));
            }
        }
        Ok(None)
    }
}

struct RowProject {
    exprs: Vec<BoundExpr>,
    schema: Schema,
    child: Box<dyn RowOperator>,
}

impl RowOperator for RowProject {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn open(&mut self) -> Result<()> {
        self.child.open()
    }

    fn next_row(&mut self) -> Result<Option<Vec<ScalarValue>>> {
        let Some(row) = self.child.next_row()? else {
            return Ok(None);
        };
        let mut out = Vec::with_capacity(self.exprs.len());
        for e in &self.exprs {
            out.push(eval_row_expr(e, &row)?);
        }
        Ok(Some(out))
    }
}

struct RowAggregate {
    group_by: Vec<BoundExpr>,
    aggs: Vec<AggCall>,
    schema: Schema,
    child: Box<dyn RowOperator>,
    results: Vec<Vec<ScalarValue>>,
    idx: usize,
    done: bool,
}

impl RowOperator for RowAggregate {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn open(&mut self) -> Result<()> {
        self.results.clear();
        self.idx = 0;
        self.done = false;
        self.child.open()
    }

    fn next_row(&mut self) -> Result<Option<Vec<ScalarValue>>> {
        if !self.done {
            if self.group_by.is_empty() {
                let mut states: Vec<AggState> = self.aggs.iter().map(AggState::init).collect();
                while let Some(row) = self.child.next_row()? {
                    for (ai, st) in states.iter_mut().enumerate() {
                        if self.aggs[ai].func == AggFunc::CountStar {
                            st.update_count_star();
                        } else if let Some(ref e) = self.aggs[ai].arg {
                            st.update(&eval_row_expr(e, &row)?)?;
                        }
                    }
                }
                let mut out = Vec::with_capacity(states.len());
                for (ai, st) in states.iter().enumerate() {
                    out.push(st.finalize(&self.schema.columns[ai].data_type)?);
                }
                self.results.push(out);
            } else {
                let mut buckets: HashMap<u64, Vec<(Vec<ScalarValue>, Vec<AggState>)>> =
                    HashMap::new();
                while let Some(row) = self.child.next_row()? {
                    let mut keys = Vec::with_capacity(self.group_by.len());
                    let mut h = 0_u64;
                    for (i, ge) in self.group_by.iter().enumerate() {
                        let raw = eval_row_expr(ge, &row)?;
                        let v = match raw {
                            ScalarValue::Float64(x) if x == 0.0 => ScalarValue::Float64(0.0),
                            ScalarValue::Float64(x) if x.is_nan() => ScalarValue::Float64(f64::NAN),
                            other => other,
                        };
                        let vh = hash_scalar(&v);
                        h = if i == 0 {
                            vh
                        } else {
                            crate::execution::hash::combine_hash(h, vh)
                        };
                        keys.push(v);
                    }
                    let list = buckets.entry(h).or_default();
                    let pos = if let Some(p) = list
                        .iter()
                        .position(|(k, _)| keys_equal_for_group(k, &keys))
                    {
                        p
                    } else {
                        list.push((keys, self.aggs.iter().map(AggState::init).collect()));
                        list.len() - 1
                    };
                    let states = &mut list[pos].1;
                    for (ai, st) in states.iter_mut().enumerate() {
                        if self.aggs[ai].func == AggFunc::CountStar {
                            st.update_count_star();
                        } else if let Some(ref e) = self.aggs[ai].arg {
                            st.update(&eval_row_expr(e, &row)?)?;
                        }
                    }
                }
                let ng = self.group_by.len();
                for (_h, list) in buckets {
                    for (mut k, states) in list {
                        for (ai, st) in states.iter().enumerate() {
                            k.push(st.finalize(&self.schema.columns[ng + ai].data_type)?);
                        }
                        self.results.push(k);
                    }
                }
            }
            self.done = true;
        }
        if self.idx >= self.results.len() {
            return Ok(None);
        }
        let r = self.results[self.idx].clone();
        self.idx += 1;
        Ok(Some(r))
    }
}

struct RowHashJoin {
    join_type: JoinType,
    on: Vec<(BoundExpr, BoundExpr)>,
    residual: Option<BoundExpr>,
    schema: Schema,
    left: Box<dyn RowOperator>,
    right: Box<dyn RowOperator>,
    built: bool,
    right_rows: Vec<Vec<ScalarValue>>,
    right_index: HashMap<u64, Vec<usize>>,
    cur_left: Option<Vec<ScalarValue>>,
    pending: Vec<Vec<ScalarValue>>,
    pending_idx: usize,
}

impl RowOperator for RowHashJoin {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn open(&mut self) -> Result<()> {
        self.built = false;
        self.right_rows.clear();
        self.right_index.clear();
        self.pending.clear();
        self.pending_idx = 0;
        self.cur_left = None;
        self.left.open()?;
        self.right.open()
    }

    fn next_row(&mut self) -> Result<Option<Vec<ScalarValue>>> {
        if !self.built {
            while let Some(rrow) = self.right.next_row()? {
                let id = self.right_rows.len();
                if !self.on.is_empty() {
                    let mut h = 0_u64;
                    let mut has_null = false;
                    for (i, (_, re)) in self.on.iter().enumerate() {
                        let v = eval_row_expr(re, &rrow)?;
                        if v.is_null() {
                            has_null = true;
                            break;
                        }
                        let vh = hash_scalar(&v);
                        h = if i == 0 {
                            vh
                        } else {
                            crate::execution::hash::combine_hash(h, vh)
                        };
                    }
                    if !has_null {
                        self.right_index.entry(h).or_default().push(id);
                    }
                }
                self.right_rows.push(rrow);
            }
            self.built = true;
        }

        loop {
            if self.pending_idx < self.pending.len() {
                let r = self.pending[self.pending_idx].clone();
                self.pending_idx += 1;
                return Ok(Some(r));
            }
            self.pending.clear();
            self.pending_idx = 0;

            let Some(lrow) = self.left.next_row()? else {
                return Ok(None);
            };
            let right_width = self.right.schema().len();
            let mut matched = false;

            if self.on.is_empty() {
                for rrow in &self.right_rows {
                    let mut combined = lrow.clone();
                    combined.extend(rrow.iter().cloned());
                    let ok = match &self.residual {
                        Some(res) => matches!(eval_row_expr(res, &combined)?, ScalarValue::Boolean(true)),
                        None => true,
                    };
                    if ok {
                        self.pending.push(combined);
                        matched = true;
                    }
                }
            } else {
                let mut lvals = Vec::with_capacity(self.on.len());
                let mut h = 0_u64;
                let mut has_null = false;
                for (i, (le, _)) in self.on.iter().enumerate() {
                    let v = eval_row_expr(le, &lrow)?;
                    if v.is_null() {
                        has_null = true;
                        break;
                    }
                    let vh = hash_scalar(&v);
                    h = if i == 0 {
                        vh
                    } else {
                        crate::execution::hash::combine_hash(h, vh)
                    };
                    lvals.push(v);
                }
                if !has_null
                    && let Some(cands) = self.right_index.get(&h)
                {
                    for &rid in cands {
                        let rrow = &self.right_rows[rid];
                        let mut eq = true;
                        for (i, (_, re)) in self.on.iter().enumerate() {
                            let rv = eval_row_expr(re, rrow)?;
                            if !matches!(lvals[i].partial_cmp_values(&rv), Ok(Some(Ordering::Equal))) {
                                eq = false;
                                break;
                            }
                        }
                        if eq {
                            let mut combined = lrow.clone();
                            combined.extend(rrow.iter().cloned());
                            let ok = match &self.residual {
                                Some(res) => {
                                    matches!(eval_row_expr(res, &combined)?, ScalarValue::Boolean(true))
                                }
                                None => true,
                            };
                            if ok {
                                self.pending.push(combined);
                                matched = true;
                            }
                        }
                    }
                }
            }

            if self.join_type == JoinType::Left && !matched {
                let mut combined = lrow;
                combined.extend(std::iter::repeat_n(ScalarValue::Null, right_width));
                self.pending.push(combined);
            }
        }
    }
}

struct RowSort {
    order_by: Vec<SortKey>,
    child: Box<dyn RowOperator>,
    results: Vec<Vec<ScalarValue>>,
    idx: usize,
    done: bool,
}

impl RowOperator for RowSort {
    fn schema(&self) -> &Schema {
        self.child.schema()
    }

    fn open(&mut self) -> Result<()> {
        self.results.clear();
        self.idx = 0;
        self.done = false;
        self.child.open()
    }

    fn next_row(&mut self) -> Result<Option<Vec<ScalarValue>>> {
        if !self.done {
            let mut items: Vec<(Vec<ScalarValue>, Vec<ScalarValue>)> = Vec::new();
            while let Some(row) = self.child.next_row()? {
                let mut k = Vec::with_capacity(self.order_by.len());
                for sk in &self.order_by {
                    k.push(eval_row_expr(&sk.expr, &row)?);
                }
                items.push((k, row));
            }
            let ob = &self.order_by;
            items.sort_unstable_by(|a, b| compare_sort_keys(&a.0, &b.0, ob));
            self.results = items.into_iter().map(|(_, r)| r).collect();
            self.done = true;
        }
        if self.idx >= self.results.len() {
            return Ok(None);
        }
        let r = self.results[self.idx].clone();
        self.idx += 1;
        Ok(Some(r))
    }
}

struct RowWindow {
    exprs: Vec<WindowCall>,
    schema: Schema,
    child: Box<dyn RowOperator>,
    results: Vec<Vec<ScalarValue>>,
    idx: usize,
    done: bool,
}

impl RowOperator for RowWindow {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn open(&mut self) -> Result<()> {
        self.results.clear();
        self.idx = 0;
        self.done = false;
        self.child.open()
    }

    fn next_row(&mut self) -> Result<Option<Vec<ScalarValue>>> {
        if !self.done {
            let mut rows = Vec::new();
            while let Some(r) = self.child.next_row()? {
                rows.push(r);
            }
            let win_cols = compute_window_columns(&rows, &self.exprs, eval_row_expr)?;
            for (ri, mut row) in rows.into_iter().enumerate() {
                for wcol in &win_cols {
                    row.push(wcol[ri].clone());
                }
                self.results.push(row);
            }
            self.done = true;
        }
        if self.idx >= self.results.len() {
            return Ok(None);
        }
        let r = self.results[self.idx].clone();
        self.idx += 1;
        Ok(Some(r))
    }
}

struct RowLimit {
    limit: Option<usize>,
    offset: usize,
    skipped: usize,
    emitted: usize,
    child: Box<dyn RowOperator>,
}

impl RowOperator for RowLimit {
    fn schema(&self) -> &Schema {
        self.child.schema()
    }

    fn open(&mut self) -> Result<()> {
        self.skipped = 0;
        self.emitted = 0;
        self.child.open()
    }

    fn next_row(&mut self) -> Result<Option<Vec<ScalarValue>>> {
        if let Some(l) = self.limit
            && self.emitted >= l
        {
            return Ok(None);
        }
        while let Some(row) = self.child.next_row()? {
            if self.skipped < self.offset {
                self.skipped += 1;
                continue;
            }
            self.emitted += 1;
            return Ok(Some(row));
        }
        Ok(None)
    }
}
