use crate::planner::logical_plan::{BuildSide, LogicalPlan};
use crate::sql::ast::{BinaryOp, JoinType};
use crate::sql::binder::BoundExpr;

/// Heuristic CBO-lite pass: chooses the smaller estimated input side as `BuildSide` for `InnerJoin`.
pub fn reorder_joins(plan: LogicalPlan) -> LogicalPlan {
    match plan {
        LogicalPlan::Join {
            join_type,
            on,
            residual,
            build_side,
            schema,
            left,
            right,
        } => {
            let new_left = reorder_joins(*left);
            let new_right = reorder_joins(*right);
            let next_build = if join_type == JoinType::Inner {
                let l_est = estimate_cardinality(&new_left);
                let r_est = estimate_cardinality(&new_right);
                match (l_est, r_est) {
                    (Some(l), Some(r)) if r < l => BuildSide::Right,
                    _ => BuildSide::Left,
                }
            } else {
                build_side
            };
            LogicalPlan::Join {
                join_type,
                on,
                residual,
                build_side: next_build,
                schema,
                left: Box::new(new_left),
                right: Box::new(new_right),
            }
        }
        LogicalPlan::Filter { predicate, input } => LogicalPlan::Filter {
            predicate,
            input: Box::new(reorder_joins(*input)),
        },
        LogicalPlan::Projection {
            exprs,
            schema,
            input,
        } => LogicalPlan::Projection {
            exprs,
            schema,
            input: Box::new(reorder_joins(*input)),
        },
        LogicalPlan::Aggregate {
            group_by,
            aggs,
            schema,
            input,
        } => LogicalPlan::Aggregate {
            group_by,
            aggs,
            schema,
            input: Box::new(reorder_joins(*input)),
        },
        LogicalPlan::Sort { order_by, input } => LogicalPlan::Sort {
            order_by,
            input: Box::new(reorder_joins(*input)),
        },
        LogicalPlan::TopN {
            order_by,
            limit,
            offset,
            input,
        } => LogicalPlan::TopN {
            order_by,
            limit,
            offset,
            input: Box::new(reorder_joins(*input)),
        },
        LogicalPlan::Limit {
            limit,
            offset,
            input,
        } => LogicalPlan::Limit {
            limit,
            offset,
            input: Box::new(reorder_joins(*input)),
        },
        LogicalPlan::Window {
            exprs,
            schema,
            input,
        } => LogicalPlan::Window {
            exprs,
            schema,
            input: Box::new(reorder_joins(*input)),
        },
        node @ (LogicalPlan::EmptyRelation { .. } | LogicalPlan::Scan { .. }) => node,
    }
}

pub fn estimate_cardinality(plan: &LogicalPlan) -> Option<f64> {
    match plan {
        LogicalPlan::EmptyRelation { .. } => Some(1.0),
        LogicalPlan::Scan { source, .. } => source.estimated_rows().map(|r| r as f64),
        LogicalPlan::Filter { predicate, input } => {
            let base = estimate_cardinality(input)?;
            Some((base * estimate_selectivity(predicate)).max(1.0))
        }
        LogicalPlan::Projection { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Window { input, .. } => {
            estimate_cardinality(input)
        }
        LogicalPlan::Aggregate { group_by, input, .. } => {
            if group_by.is_empty() {
                Some(1.0)
            } else {
                estimate_cardinality(input).map(|b| (b * 0.5).max(1.0))
            }
        }
        LogicalPlan::Join { left, right, .. } => {
            match (estimate_cardinality(left), estimate_cardinality(right)) {
                (Some(l), Some(r)) => Some(l.max(r)),
                (Some(l), None) => Some(l),
                (None, Some(r)) => Some(r),
                (None, None) => None,
            }
        }
        LogicalPlan::Limit { limit, input, .. } => match (limit, estimate_cardinality(input)) {
            (Some(k), Some(b)) => Some((*k as f64).min(b)),
            (Some(k), None) => Some(*k as f64),
            (None, b) => b,
        },
        LogicalPlan::TopN { limit, .. } => Some(*limit as f64),
    }
}

fn estimate_selectivity(expr: &BoundExpr) -> f64 {
    match expr {
        BoundExpr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => estimate_selectivity(left) * estimate_selectivity(right),
        BoundExpr::BinaryOp {
            op: BinaryOp::Eq, ..
        } => 0.2,
        BoundExpr::BinaryOp {
            op: BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq,
            ..
        } => 0.5,
        BoundExpr::BinaryOp {
            op: BinaryOp::NotEq,
            ..
        } => 0.8,
        BoundExpr::BinaryOp {
            left,
            op: BinaryOp::Or,
            right,
            ..
        } => (estimate_selectivity(left) + estimate_selectivity(right)).min(0.95),
        BoundExpr::IsNull { negated: true, .. } => 0.9,
        BoundExpr::IsNull { negated: false, .. } => 0.1,
        _ => 0.5,
    }
}
