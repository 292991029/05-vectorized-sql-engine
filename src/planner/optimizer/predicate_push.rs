use crate::planner::logical_plan::{BuildSide, LogicalPlan};
use crate::sql::ast::{BinaryOp, JoinType};
use crate::sql::binder::BoundExpr;
use crate::storage::{TableFilter, TableFilterOp};
use crate::types::ScalarValue;

/// Pushes CNF filter predicates down through `Join` (fusing `CrossJoin + equi-filter` into
/// `InnerJoin` and never pushing predicates into the right side of a `LeftJoin`), extracts
/// `TableFilter`s for `ParquetScan` RowGroup Min/Max pruning, and selects smaller build side
/// for `InnerJoin`.
pub fn push_predicates(plan: LogicalPlan) -> LogicalPlan {
    push_with_preds(plan, Vec::new())
}

fn push_with_preds(plan: LogicalPlan, incoming: Vec<BoundExpr>) -> LogicalPlan {
    match plan {
        LogicalPlan::Filter { predicate, input } => {
            // Preserve original evaluation order: inner filter conjuncts run before outer ones
            // (e.g. `WHERE x != 0` inside a subquery guards `10 / x > 1` in the outer query).
            let mut combined = Vec::new();
            split_conjunction(predicate, &mut combined);
            combined.extend(incoming);
            push_with_preds(*input, combined)
        }
        empty @ LogicalPlan::EmptyRelation { .. } => wrap_filter(empty, incoming),
        LogicalPlan::Scan {
            table_name,
            source,
            projection,
            mut filters,
            schema,
        } => {
            for pred in &incoming {
                extract_table_filters(pred, &mut filters);
            }
            let scan = LogicalPlan::Scan {
                table_name,
                source,
                projection,
                filters,
                schema,
            };
            wrap_filter(scan, incoming)
        }
        LogicalPlan::Join {
            mut join_type,
            mut on,
            residual,
            build_side: orig_build,
            schema,
            left,
            right,
        } => {
            let left_cols = left.schema().len();
            let mut left_preds = Vec::new();
            let mut right_preds = Vec::new();
            let mut stay_above = Vec::new();
            let mut residual_preds = Vec::new();

            if let Some(res) = residual {
                let mut res_conj = Vec::new();
                split_conjunction(res, &mut res_conj);
                for pred in res_conj {
                    if let Some((l_expr, r_expr)) = extract_equi_pair(&pred, left_cols) {
                        on.push((l_expr, r_expr));
                        if join_type == JoinType::Cross {
                            join_type = JoinType::Inner;
                        }
                    } else if join_type == JoinType::Inner || join_type == JoinType::Cross {
                        let (uses_l, uses_r) = expr_side_usage(&pred, left_cols);
                        if uses_l && !uses_r {
                            left_preds.push(pred);
                        } else if uses_r && !uses_l {
                            right_preds.push(pred.shift_columns(-(left_cols as isize)));
                        } else {
                            residual_preds.push(pred);
                        }
                    } else {
                        residual_preds.push(pred);
                    }
                }
            }

            // Route incoming WHERE predicates above the join.
            for pred in incoming {
                let (uses_l, uses_r) = expr_side_usage(&pred, left_cols);
                if matches!(join_type, JoinType::Inner | JoinType::Cross) {
                    if let Some((l_expr, r_expr)) = extract_equi_pair(&pred, left_cols) {
                        on.push((l_expr, r_expr));
                        join_type = JoinType::Inner;
                    } else if uses_l && !uses_r {
                        left_preds.push(pred);
                    } else if uses_r && !uses_l {
                        right_preds.push(pred.shift_columns(-(left_cols as isize)));
                    } else if !uses_l && !uses_r {
                        left_preds.push(pred);
                    } else {
                        residual_preds.push(pred);
                    }
                } else {
                    // LEFT JOIN: only left-only predicates may be pushed down safely.
                    if uses_l && !uses_r {
                        left_preds.push(pred);
                    } else {
                        stay_above.push(pred);
                    }
                }
            }

            let new_left = push_with_preds(*left, left_preds);
            let new_right = push_with_preds(*right, right_preds);

            let build_side = if join_type == JoinType::Inner {
                match (new_left.estimated_rows(), new_right.estimated_rows()) {
                    (Some(l), Some(r)) if r < l => BuildSide::Right,
                    _ => BuildSide::Left,
                }
            } else {
                orig_build
            };

            let new_residual = combine_conjunction(residual_preds);
            let join = LogicalPlan::Join {
                join_type,
                on,
                residual: new_residual,
                build_side,
                schema,
                left: Box::new(new_left),
                right: Box::new(new_right),
            };
            wrap_filter(join, stay_above)
        }
        LogicalPlan::Projection {
            exprs,
            schema,
            input,
        } => {
            // Substitute column references through pure scalar projections so subquery filters
            // push all the way down to Scan / Parquet RowGroup pruning!
            let pushed: Vec<BoundExpr> = incoming
                .iter()
                .map(|p| substitute_columns(p, &exprs))
                .collect();
            let new_input = push_with_preds(*input, pushed);
            LogicalPlan::Projection {
                exprs,
                schema,
                input: Box::new(new_input),
            }
        }
        LogicalPlan::Aggregate {
            group_by,
            aggs,
            schema,
            input,
        } => {
            let new_input = push_with_preds(*input, Vec::new());
            let agg = LogicalPlan::Aggregate {
                group_by,
                aggs,
                schema,
                input: Box::new(new_input),
            };
            wrap_filter(agg, incoming)
        }
        LogicalPlan::Sort { order_by, input } => {
            let new_input = push_with_preds(*input, incoming);
            LogicalPlan::Sort {
                order_by,
                input: Box::new(new_input),
            }
        }
        LogicalPlan::Limit {
            limit,
            offset,
            input,
        } => {
            let new_input = push_with_preds(*input, Vec::new());
            let lim = LogicalPlan::Limit {
                limit,
                offset,
                input: Box::new(new_input),
            };
            wrap_filter(lim, incoming)
        }
        LogicalPlan::TopN {
            order_by,
            limit,
            offset,
            input,
        } => {
            let new_input = push_with_preds(*input, Vec::new());
            let topn = LogicalPlan::TopN {
                order_by,
                limit,
                offset,
                input: Box::new(new_input),
            };
            wrap_filter(topn, incoming)
        }
        LogicalPlan::Window {
            exprs,
            schema,
            input,
        } => {
            let new_input = push_with_preds(*input, Vec::new());
            let win = LogicalPlan::Window {
                exprs,
                schema,
                input: Box::new(new_input),
            };
            wrap_filter(win, incoming)
        }
    }
}

pub fn substitute_columns(expr: &BoundExpr, mapping: &[(String, BoundExpr)]) -> BoundExpr {
    match expr {
        BoundExpr::ColumnRef { index, .. } => mapping
            .get(*index)
            .map(|(_, e)| e.clone())
            .unwrap_or_else(|| expr.clone()),
        BoundExpr::Literal(v) => BoundExpr::Literal(v.clone()),
        BoundExpr::UnaryOp {
            op,
            expr: inner,
            data_type,
        } => BoundExpr::UnaryOp {
            op: *op,
            expr: Box::new(substitute_columns(inner, mapping)),
            data_type: data_type.clone(),
        },
        BoundExpr::BinaryOp {
            left,
            op,
            right,
            data_type,
        } => BoundExpr::BinaryOp {
            left: Box::new(substitute_columns(left, mapping)),
            op: *op,
            right: Box::new(substitute_columns(right, mapping)),
            data_type: data_type.clone(),
        },
        BoundExpr::IsNull {
            expr: inner,
            negated,
        } => BoundExpr::IsNull {
            expr: Box::new(substitute_columns(inner, mapping)),
            negated: *negated,
        },
        BoundExpr::InList {
            expr: inner,
            list,
            negated,
        } => BoundExpr::InList {
            expr: Box::new(substitute_columns(inner, mapping)),
            list: list
                .iter()
                .map(|e| substitute_columns(e, mapping))
                .collect(),
            negated: *negated,
        },
        BoundExpr::Like {
            expr: inner,
            pattern,
            negated,
        } => BoundExpr::Like {
            expr: Box::new(substitute_columns(inner, mapping)),
            pattern: Box::new(substitute_columns(pattern, mapping)),
            negated: *negated,
        },
        BoundExpr::Cast {
            expr: inner,
            target_type,
        } => BoundExpr::Cast {
            expr: Box::new(substitute_columns(inner, mapping)),
            target_type: target_type.clone(),
        },
        BoundExpr::Case {
            when_then,
            else_expr,
            data_type,
        } => BoundExpr::Case {
            when_then: when_then
                .iter()
                .map(|(w, t)| {
                    (
                        substitute_columns(w, mapping),
                        substitute_columns(t, mapping),
                    )
                })
                .collect(),
            else_expr: else_expr
                .as_ref()
                .map(|e| Box::new(substitute_columns(e, mapping))),
            data_type: data_type.clone(),
        },
        BoundExpr::ScalarFunc {
            func,
            args,
            data_type,
        } => BoundExpr::ScalarFunc {
            func: *func,
            args: args.iter().map(|a| substitute_columns(a, mapping)).collect(),
            data_type: data_type.clone(),
        },
    }
}

pub fn split_conjunction(expr: BoundExpr, out: &mut Vec<BoundExpr>) {
    if let BoundExpr::BinaryOp {
        left,
        op: BinaryOp::And,
        right,
        ..
    } = expr
    {
        split_conjunction(*left, out);
        split_conjunction(*right, out);
    } else {
        out.push(expr);
    }
}

pub fn combine_conjunction(exprs: Vec<BoundExpr>) -> Option<BoundExpr> {
    let mut iter = exprs.into_iter();
    let mut acc = iter.next()?;
    for e in iter {
        acc = BoundExpr::BinaryOp {
            left: Box::new(acc),
            op: BinaryOp::And,
            right: Box::new(e),
            data_type: crate::types::LogicalType::Boolean,
        };
    }
    Some(acc)
}

fn wrap_filter(plan: LogicalPlan, preds: Vec<BoundExpr>) -> LogicalPlan {
    match combine_conjunction(preds) {
        Some(predicate) => LogicalPlan::Filter {
            predicate,
            input: Box::new(plan),
        },
        None => plan,
    }
}

fn expr_side_usage(expr: &BoundExpr, left_cols: usize) -> (bool, bool) {
    match expr {
        BoundExpr::ColumnRef { index, .. } => {
            if *index < left_cols {
                (true, false)
            } else {
                (false, true)
            }
        }
        BoundExpr::Literal(_) => (false, false),
        BoundExpr::UnaryOp { expr, .. }
        | BoundExpr::IsNull { expr, .. }
        | BoundExpr::Cast { expr, .. } => expr_side_usage(expr, left_cols),
        BoundExpr::BinaryOp { left, right, .. } => {
            let (l1, r1) = expr_side_usage(left, left_cols);
            let (l2, r2) = expr_side_usage(right, left_cols);
            (l1 || l2, r1 || r2)
        }
        BoundExpr::InList { expr, list, .. } => {
            let (mut l, mut r) = expr_side_usage(expr, left_cols);
            for item in list {
                let (li, ri) = expr_side_usage(item, left_cols);
                l |= li;
                r |= ri;
            }
            (l, r)
        }
        BoundExpr::Like { expr, pattern, .. } => {
            let (l1, r1) = expr_side_usage(expr, left_cols);
            let (l2, r2) = expr_side_usage(pattern, left_cols);
            (l1 || l2, r1 || r2)
        }
        BoundExpr::Case {
            when_then,
            else_expr,
            ..
        } => {
            let (mut l, mut r) = (false, false);
            for (w, t) in when_then {
                let (wl, wr) = expr_side_usage(w, left_cols);
                let (tl, tr) = expr_side_usage(t, left_cols);
                l |= wl || tl;
                r |= wr || tr;
            }
            if let Some(e) = else_expr {
                let (el, er) = expr_side_usage(e, left_cols);
                l |= el;
                r |= er;
            }
            (l, r)
        }
        BoundExpr::ScalarFunc { args, .. } => {
            let (mut l, mut r) = (false, false);
            for a in args {
                let (al, ar) = expr_side_usage(a, left_cols);
                l |= al;
                r |= ar;
            }
            (l, r)
        }
    }
}

fn extract_equi_pair(expr: &BoundExpr, left_cols: usize) -> Option<(BoundExpr, BoundExpr)> {
    let BoundExpr::BinaryOp {
        left,
        op: BinaryOp::Eq,
        right,
        ..
    } = expr
    else {
        return None;
    };
    let (l_uses_l, l_uses_r) = expr_side_usage(left, left_cols);
    let (r_uses_l, r_uses_r) = expr_side_usage(right, left_cols);

    if l_uses_l && !l_uses_r && !r_uses_l && r_uses_r {
        Some((*left.clone(), right.shift_columns(-(left_cols as isize))))
    } else if !l_uses_l && l_uses_r && r_uses_l && !r_uses_r {
        Some((*right.clone(), left.shift_columns(-(left_cols as isize))))
    } else {
        None
    }
}

/// Extracts simple single-column constant predicates for Parquet RowGroup Min/Max pruning.
pub fn extract_table_filters(expr: &BoundExpr, out: &mut Vec<TableFilter>) {
    match expr {
        BoundExpr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => {
            extract_table_filters(left, out);
            extract_table_filters(right, out);
        }
        BoundExpr::BinaryOp {
            left, op, right, ..
        } => {
            let Some(filter_op) = binary_to_table_filter_op(*op) else {
                return;
            };
            match (left.as_ref(), right.as_ref()) {
                (BoundExpr::ColumnRef { index, .. }, BoundExpr::Literal(val)) => {
                    out.push(TableFilter::new(*index, filter_op, val.clone()));
                }
                (BoundExpr::Literal(val), BoundExpr::ColumnRef { index, .. }) => {
                    out.push(TableFilter::new(*index, flip_filter_op(filter_op), val.clone()));
                }
                _ => {}
            }
        }
        BoundExpr::IsNull {
            expr: inner,
            negated,
        } => {
            if let BoundExpr::ColumnRef { index, .. } = inner.as_ref() {
                let op = if *negated {
                    TableFilterOp::IsNotNull
                } else {
                    TableFilterOp::IsNull
                };
                out.push(TableFilter::new(*index, op, ScalarValue::Null));
            }
        }
        _ => {}
    }
}

fn binary_to_table_filter_op(op: BinaryOp) -> Option<TableFilterOp> {
    match op {
        BinaryOp::Eq => Some(TableFilterOp::Eq),
        BinaryOp::NotEq => Some(TableFilterOp::NotEq),
        BinaryOp::Lt => Some(TableFilterOp::Lt),
        BinaryOp::LtEq => Some(TableFilterOp::LtEq),
        BinaryOp::Gt => Some(TableFilterOp::Gt),
        BinaryOp::GtEq => Some(TableFilterOp::GtEq),
        _ => None,
    }
}

fn flip_filter_op(op: TableFilterOp) -> TableFilterOp {
    match op {
        TableFilterOp::Lt => TableFilterOp::Gt,
        TableFilterOp::LtEq => TableFilterOp::GtEq,
        TableFilterOp::Gt => TableFilterOp::Lt,
        TableFilterOp::GtEq => TableFilterOp::LtEq,
        other => other,
    }
}
