use crate::planner::logical_plan::LogicalPlan;
use crate::sql::binder::{AggCall, BoundExpr, SortKey, WindowCall};
use crate::storage::Schema;
use std::collections::{BTreeSet, HashMap};

/// Top-down Projection Pushdown (column pruning).
///
/// **Invariant**: `Scan.filters` ALWAYS retains column indices relative to the full physical
/// `source.schema()`, so this pass intentionally leaves `Scan.filters` untouched.
pub fn push_projections(plan: LogicalPlan) -> LogicalPlan {
    let required: BTreeSet<usize> = (0..plan.schema().len()).collect();
    let (pruned, _) = prune(plan, &required);
    pruned
}

fn prune(plan: LogicalPlan, required: &BTreeSet<usize>) -> (LogicalPlan, HashMap<usize, usize>) {
    match plan {
        empty @ LogicalPlan::EmptyRelation { .. } => (empty, HashMap::new()),
        LogicalPlan::Scan {
            table_name,
            source,
            projection,
            filters,
            schema,
        } => {
            let mut kept_out: Vec<usize> = required
                .iter()
                .copied()
                .filter(|&i| i < schema.len())
                .collect();
            if kept_out.is_empty() && !schema.is_empty() {
                kept_out.push(0);
            }

            let phys_indices: Vec<usize> = kept_out
                .iter()
                .map(|&out_i| match &projection {
                    Some(existing) => existing.get(out_i).copied().unwrap_or(out_i),
                    None => out_i,
                })
                .collect();

            let new_schema = source
                .schema()
                .project(&phys_indices)
                .unwrap_or(schema);
            let mut remap = HashMap::with_capacity(kept_out.len());
            for (new_i, old_i) in kept_out.into_iter().enumerate() {
                remap.insert(old_i, new_i);
            }

            (
                LogicalPlan::Scan {
                    table_name,
                    source,
                    projection: Some(phys_indices),
                    filters, // Keep physical schema indices untouched!
                    schema: new_schema,
                },
                remap,
            )
        }
        LogicalPlan::Filter { predicate, input } => {
            let mut child_req = required.clone();
            collect_expr_cols(&predicate, &mut child_req);
            let (new_input, child_map) = prune(*input, &child_req);
            let new_pred = remap_expr(predicate, &child_map);
            (
                LogicalPlan::Filter {
                    predicate: new_pred,
                    input: Box::new(new_input),
                },
                child_map,
            )
        }
        LogicalPlan::Projection {
            exprs,
            schema,
            input,
        } => {
            let mut kept: Vec<usize> = required
                .iter()
                .copied()
                .filter(|&i| i < exprs.len())
                .collect();
            if kept.is_empty() && !exprs.is_empty() {
                kept.push(0);
            }

            let mut child_req = BTreeSet::new();
            for &i in &kept {
                collect_expr_cols(&exprs[i].1, &mut child_req);
            }
            let (new_input, child_map) = prune(*input, &child_req);

            let mut new_exprs = Vec::with_capacity(kept.len());
            let mut new_cols = Vec::with_capacity(kept.len());
            let mut out_map = HashMap::with_capacity(kept.len());
            for (new_i, old_i) in kept.into_iter().enumerate() {
                let (name, expr) = &exprs[old_i];
                new_exprs.push((name.clone(), remap_expr(expr.clone(), &child_map)));
                new_cols.push(schema.columns[old_i].clone());
                out_map.insert(old_i, new_i);
            }

            (
                LogicalPlan::Projection {
                    exprs: new_exprs,
                    schema: Schema::new(new_cols),
                    input: Box::new(new_input),
                },
                out_map,
            )
        }
        LogicalPlan::Aggregate {
            group_by,
            aggs,
            schema,
            input,
        } => {
            let mut child_req = BTreeSet::new();
            for g in &group_by {
                collect_expr_cols(g, &mut child_req);
            }
            for a in &aggs {
                if let Some(arg) = &a.arg {
                    collect_expr_cols(arg, &mut child_req);
                }
            }
            let (new_input, child_map) = prune(*input, &child_req);

            let new_group_by = group_by
                .into_iter()
                .map(|g| remap_expr(g, &child_map))
                .collect();
            let new_aggs = aggs
                .into_iter()
                .map(|a| AggCall {
                    func: a.func,
                    arg: a.arg.map(|e| remap_expr(e, &child_map)),
                    return_type: a.return_type,
                })
                .collect();

            let id_map: HashMap<usize, usize> = (0..schema.len()).map(|i| (i, i)).collect();
            (
                LogicalPlan::Aggregate {
                    group_by: new_group_by,
                    aggs: new_aggs,
                    schema,
                    input: Box::new(new_input),
                },
                id_map,
            )
        }
        LogicalPlan::Join {
            join_type,
            on,
            residual,
            build_side,
            left,
            right,
            ..
        } => {
            let old_left_len = left.schema().len();
            let mut left_req = BTreeSet::new();
            let mut right_req = BTreeSet::new();

            for &idx in required {
                if idx < old_left_len {
                    left_req.insert(idx);
                } else {
                    right_req.insert(idx - old_left_len);
                }
            }
            for (l_expr, r_expr) in &on {
                collect_expr_cols(l_expr, &mut left_req);
                collect_expr_cols(r_expr, &mut right_req);
            }
            if let Some(res) = &residual {
                let mut res_cols = BTreeSet::new();
                collect_expr_cols(res, &mut res_cols);
                for idx in res_cols {
                    if idx < old_left_len {
                        left_req.insert(idx);
                    } else {
                        right_req.insert(idx - old_left_len);
                    }
                }
            }

            let (new_left, l_map) = prune(*left, &left_req);
            let (new_right, r_map) = prune(*right, &right_req);
            let new_left_len = new_left.schema().len();

            let mut out_map = HashMap::with_capacity(l_map.len() + r_map.len());
            for (&old_l, &new_l) in &l_map {
                out_map.insert(old_l, new_l);
            }
            for (&old_r, &new_r) in &r_map {
                out_map.insert(old_left_len + old_r, new_left_len + new_r);
            }

            let new_on = on
                .into_iter()
                .map(|(l, r)| (remap_expr(l, &l_map), remap_expr(r, &r_map)))
                .collect();
            let new_residual = residual.map(|r| remap_expr(r, &out_map));

            let mut cols = new_left.schema().columns.clone();
            cols.extend(new_right.schema().columns.iter().cloned());
            let new_schema = Schema::new(cols);

            (
                LogicalPlan::Join {
                    join_type,
                    on: new_on,
                    residual: new_residual,
                    build_side,
                    schema: new_schema,
                    left: Box::new(new_left),
                    right: Box::new(new_right),
                },
                out_map,
            )
        }
        LogicalPlan::Sort { order_by, input } => {
            let mut child_req = required.clone();
            for k in &order_by {
                collect_expr_cols(&k.expr, &mut child_req);
            }
            let (new_input, child_map) = prune(*input, &child_req);
            let new_order = order_by
                .into_iter()
                .map(|k| SortKey {
                    expr: remap_expr(k.expr, &child_map),
                    asc: k.asc,
                    nulls_first: k.nulls_first,
                })
                .collect();
            (
                LogicalPlan::Sort {
                    order_by: new_order,
                    input: Box::new(new_input),
                },
                child_map,
            )
        }
        LogicalPlan::TopN {
            order_by,
            limit,
            offset,
            input,
        } => {
            let mut child_req = required.clone();
            for k in &order_by {
                collect_expr_cols(&k.expr, &mut child_req);
            }
            let (new_input, child_map) = prune(*input, &child_req);
            let new_order = order_by
                .into_iter()
                .map(|k| SortKey {
                    expr: remap_expr(k.expr, &child_map),
                    asc: k.asc,
                    nulls_first: k.nulls_first,
                })
                .collect();
            (
                LogicalPlan::TopN {
                    order_by: new_order,
                    limit,
                    offset,
                    input: Box::new(new_input),
                },
                child_map,
            )
        }
        LogicalPlan::Limit {
            limit,
            offset,
            input,
        } => {
            let (new_input, child_map) = prune(*input, required);
            (
                LogicalPlan::Limit {
                    limit,
                    offset,
                    input: Box::new(new_input),
                },
                child_map,
            )
        }
        LogicalPlan::Window {
            exprs,
            schema,
            input,
        } => {
            let old_input_len = input.schema().len();
            let mut child_req = BTreeSet::new();
            for &idx in required {
                if idx < old_input_len {
                    child_req.insert(idx);
                }
            }
            for w in &exprs {
                if let Some(arg) = &w.arg {
                    collect_expr_cols(arg, &mut child_req);
                }
                for p in &w.partition_by {
                    collect_expr_cols(p, &mut child_req);
                }
                for k in &w.order_by {
                    collect_expr_cols(&k.expr, &mut child_req);
                }
            }
            let (new_input, child_map) = prune(*input, &child_req);
            let new_input_len = new_input.schema().len();
            let new_exprs: Vec<WindowCall> = exprs
                .into_iter()
                .map(|w| WindowCall {
                    func: w.func,
                    arg: w.arg.map(|e| remap_expr(e, &child_map)),
                    partition_by: w
                        .partition_by
                        .into_iter()
                        .map(|e| remap_expr(e, &child_map))
                        .collect(),
                    order_by: w
                        .order_by
                        .into_iter()
                        .map(|k| SortKey {
                            expr: remap_expr(k.expr, &child_map),
                            asc: k.asc,
                            nulls_first: k.nulls_first,
                        })
                        .collect(),
                    return_type: w.return_type,
                })
                .collect();
            let mut cols = new_input.schema().columns.clone();
            cols.extend(schema.columns[old_input_len..].iter().cloned());
            let mut out_map = child_map;
            for wi in 0..new_exprs.len() {
                out_map.insert(old_input_len + wi, new_input_len + wi);
            }
            (
                LogicalPlan::Window {
                    exprs: new_exprs,
                    schema: Schema::new(cols),
                    input: Box::new(new_input),
                },
                out_map,
            )
        }
    }
}

pub fn collect_expr_cols(expr: &BoundExpr, out: &mut BTreeSet<usize>) {
    match expr {
        BoundExpr::ColumnRef { index, .. } => {
            out.insert(*index);
        }
        BoundExpr::Literal(_) => {}
        BoundExpr::UnaryOp { expr, .. }
        | BoundExpr::IsNull { expr, .. }
        | BoundExpr::Cast { expr, .. } => collect_expr_cols(expr, out),
        BoundExpr::BinaryOp { left, right, .. } => {
            collect_expr_cols(left, out);
            collect_expr_cols(right, out);
        }
        BoundExpr::InList { expr, list, .. } => {
            collect_expr_cols(expr, out);
            for item in list {
                collect_expr_cols(item, out);
            }
        }
        BoundExpr::Like { expr, pattern, .. } => {
            collect_expr_cols(expr, out);
            collect_expr_cols(pattern, out);
        }
        BoundExpr::Case {
            when_then,
            else_expr,
            ..
        } => {
            for (w, t) in when_then {
                collect_expr_cols(w, out);
                collect_expr_cols(t, out);
            }
            if let Some(e) = else_expr {
                collect_expr_cols(e, out);
            }
        }
        BoundExpr::ScalarFunc { args, .. } => {
            for a in args {
                collect_expr_cols(a, out);
            }
        }
    }
}

pub fn remap_expr(expr: BoundExpr, map: &HashMap<usize, usize>) -> BoundExpr {
    match expr {
        BoundExpr::ColumnRef {
            index,
            name,
            data_type,
        } => BoundExpr::ColumnRef {
            index: map.get(&index).copied().unwrap_or(index),
            name,
            data_type,
        },
        BoundExpr::Literal(v) => BoundExpr::Literal(v),
        BoundExpr::UnaryOp {
            op,
            expr,
            data_type,
        } => BoundExpr::UnaryOp {
            op,
            expr: Box::new(remap_expr(*expr, map)),
            data_type,
        },
        BoundExpr::BinaryOp {
            left,
            op,
            right,
            data_type,
        } => BoundExpr::BinaryOp {
            left: Box::new(remap_expr(*left, map)),
            op,
            right: Box::new(remap_expr(*right, map)),
            data_type,
        },
        BoundExpr::IsNull { expr, negated } => BoundExpr::IsNull {
            expr: Box::new(remap_expr(*expr, map)),
            negated,
        },
        BoundExpr::InList {
            expr,
            list,
            negated,
        } => BoundExpr::InList {
            expr: Box::new(remap_expr(*expr, map)),
            list: list.into_iter().map(|e| remap_expr(e, map)).collect(),
            negated,
        },
        BoundExpr::Like {
            expr,
            pattern,
            negated,
        } => BoundExpr::Like {
            expr: Box::new(remap_expr(*expr, map)),
            pattern: Box::new(remap_expr(*pattern, map)),
            negated,
        },
        BoundExpr::Cast { expr, target_type } => BoundExpr::Cast {
            expr: Box::new(remap_expr(*expr, map)),
            target_type,
        },
        BoundExpr::Case {
            when_then,
            else_expr,
            data_type,
        } => BoundExpr::Case {
            when_then: when_then
                .into_iter()
                .map(|(w, t)| (remap_expr(w, map), remap_expr(t, map)))
                .collect(),
            else_expr: else_expr.map(|e| Box::new(remap_expr(*e, map))),
            data_type,
        },
        BoundExpr::ScalarFunc {
            func,
            args,
            data_type,
        } => BoundExpr::ScalarFunc {
            func,
            args: args.into_iter().map(|a| remap_expr(a, map)).collect(),
            data_type,
        },
    }
}
