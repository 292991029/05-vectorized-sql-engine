use crate::execution::eval_constant_scalar;
use crate::planner::logical_plan::LogicalPlan;
use crate::sql::ast::{BinaryOp, UnaryOp};
use crate::sql::binder::{AggCall, BoundExpr, SortKey, WindowCall};
use crate::types::ScalarValue;

/// Recursively folds pure literal subtrees and applies boolean simplification identities.
pub fn fold_constants(expr: BoundExpr) -> BoundExpr {
    let folded = match expr {
        BoundExpr::UnaryOp {
            op,
            expr: inner,
            data_type,
        } => {
            let inner = fold_constants(*inner);
            if op == UnaryOp::Not
                && let BoundExpr::UnaryOp {
                    op: UnaryOp::Not,
                    expr: double_inner,
                    ..
                } = inner
            {
                return *double_inner;
            }
            BoundExpr::UnaryOp {
                op,
                expr: Box::new(inner),
                data_type,
            }
        }
        BoundExpr::BinaryOp {
            left,
            op,
            right,
            data_type,
        } => {
            let left = fold_constants(*left);
            let right = fold_constants(*right);
            // Boolean algebraic identities
            match (op, &left, &right) {
                (BinaryOp::And, BoundExpr::Literal(ScalarValue::Boolean(true)), _) => return right,
                (BinaryOp::And, _, BoundExpr::Literal(ScalarValue::Boolean(true))) => return left,
                (BinaryOp::And, BoundExpr::Literal(ScalarValue::Boolean(false)), _)
                | (BinaryOp::And, _, BoundExpr::Literal(ScalarValue::Boolean(false))) => {
                    return BoundExpr::Literal(ScalarValue::Boolean(false));
                }
                (BinaryOp::Or, BoundExpr::Literal(ScalarValue::Boolean(false)), _) => return right,
                (BinaryOp::Or, _, BoundExpr::Literal(ScalarValue::Boolean(false))) => return left,
                (BinaryOp::Or, BoundExpr::Literal(ScalarValue::Boolean(true)), _)
                | (BinaryOp::Or, _, BoundExpr::Literal(ScalarValue::Boolean(true))) => {
                    return BoundExpr::Literal(ScalarValue::Boolean(true));
                }
                _ => {}
            }
            BoundExpr::BinaryOp {
                left: Box::new(left),
                op,
                right: Box::new(right),
                data_type,
            }
        }
        BoundExpr::IsNull { expr, negated } => BoundExpr::IsNull {
            expr: Box::new(fold_constants(*expr)),
            negated,
        },
        BoundExpr::InList {
            expr,
            list,
            negated,
        } => BoundExpr::InList {
            expr: Box::new(fold_constants(*expr)),
            list: list.into_iter().map(fold_constants).collect(),
            negated,
        },
        BoundExpr::Like {
            expr,
            pattern,
            negated,
        } => BoundExpr::Like {
            expr: Box::new(fold_constants(*expr)),
            pattern: Box::new(fold_constants(*pattern)),
            negated,
        },
        BoundExpr::Cast {
            expr: inner,
            target_type,
        } => BoundExpr::Cast {
            expr: Box::new(fold_constants(*inner)),
            target_type,
        },
        BoundExpr::Case {
            when_then,
            else_expr,
            data_type,
        } => BoundExpr::Case {
            when_then: when_then
                .into_iter()
                .map(|(w, t)| (fold_constants(w), fold_constants(t)))
                .collect(),
            else_expr: else_expr.map(|e| Box::new(fold_constants(*e))),
            data_type,
        },
        BoundExpr::ScalarFunc {
            func,
            args,
            data_type,
        } => BoundExpr::ScalarFunc {
            func,
            args: args.into_iter().map(fold_constants).collect(),
            data_type,
        },
        other => other,
    };

    if !matches!(folded, BoundExpr::Literal(_))
        && let Ok(Some(val)) = eval_constant_scalar(&folded)
    {
        return BoundExpr::Literal(val);
    }
    folded
}

pub fn fold_plan_constants(plan: LogicalPlan) -> LogicalPlan {
    match plan {
        LogicalPlan::EmptyRelation { .. } | LogicalPlan::Scan { .. } => plan,
        LogicalPlan::Filter { predicate, input } => {
            let pred = fold_constants(predicate);
            let child = fold_plan_constants(*input);
            if matches!(pred, BoundExpr::Literal(ScalarValue::Boolean(true))) {
                child
            } else {
                LogicalPlan::Filter {
                    predicate: pred,
                    input: Box::new(child),
                }
            }
        }
        LogicalPlan::Projection {
            exprs,
            schema,
            input,
        } => LogicalPlan::Projection {
            exprs: exprs
                .into_iter()
                .map(|(n, e)| (n, fold_constants(e)))
                .collect(),
            schema,
            input: Box::new(fold_plan_constants(*input)),
        },
        LogicalPlan::Aggregate {
            group_by,
            aggs,
            schema,
            input,
        } => LogicalPlan::Aggregate {
            group_by: group_by.into_iter().map(fold_constants).collect(),
            aggs: aggs
                .into_iter()
                .map(|a| AggCall {
                    func: a.func,
                    arg: a.arg.map(fold_constants),
                    return_type: a.return_type,
                })
                .collect(),
            schema,
            input: Box::new(fold_plan_constants(*input)),
        },
        LogicalPlan::Join {
            join_type,
            on,
            residual,
            build_side,
            schema,
            left,
            right,
        } => {
            let new_res = residual.map(fold_constants).and_then(|r| {
                if matches!(r, BoundExpr::Literal(ScalarValue::Boolean(true))) {
                    None
                } else {
                    Some(r)
                }
            });
            LogicalPlan::Join {
                join_type,
                on: on
                    .into_iter()
                    .map(|(l, r)| (fold_constants(l), fold_constants(r)))
                    .collect(),
                residual: new_res,
                build_side,
                schema,
                left: Box::new(fold_plan_constants(*left)),
                right: Box::new(fold_plan_constants(*right)),
            }
        }
        LogicalPlan::Sort { order_by, input } => LogicalPlan::Sort {
            order_by: order_by
                .into_iter()
                .map(|k| SortKey {
                    expr: fold_constants(k.expr),
                    asc: k.asc,
                    nulls_first: k.nulls_first,
                })
                .collect(),
            input: Box::new(fold_plan_constants(*input)),
        },
        LogicalPlan::Limit {
            limit,
            offset,
            input,
        } => LogicalPlan::Limit {
            limit,
            offset,
            input: Box::new(fold_plan_constants(*input)),
        },
        LogicalPlan::TopN {
            order_by,
            limit,
            offset,
            input,
        } => LogicalPlan::TopN {
            order_by: order_by
                .into_iter()
                .map(|k| SortKey {
                    expr: fold_constants(k.expr),
                    asc: k.asc,
                    nulls_first: k.nulls_first,
                })
                .collect(),
            limit,
            offset,
            input: Box::new(fold_plan_constants(*input)),
        },
        LogicalPlan::Window {
            exprs,
            schema,
            input,
        } => LogicalPlan::Window {
            exprs: exprs
                .into_iter()
                .map(|w| WindowCall {
                    func: w.func,
                    arg: w.arg.map(fold_constants),
                    partition_by: w.partition_by.into_iter().map(fold_constants).collect(),
                    order_by: w
                        .order_by
                        .into_iter()
                        .map(|k| SortKey {
                            expr: fold_constants(k.expr),
                            asc: k.asc,
                            nulls_first: k.nulls_first,
                        })
                        .collect(),
                    return_type: w.return_type,
                })
                .collect(),
            schema,
            input: Box::new(fold_plan_constants(*input)),
        },
    }
}
