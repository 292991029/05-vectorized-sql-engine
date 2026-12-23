use crate::planner::logical_plan::LogicalPlan;

const TOPN_MAX_LIMIT: usize = 10_000;

/// Fuses `Limit { limit: Some(k), offset } -> Sort { order_by }` into `TopN`.
pub fn fuse_topn(plan: LogicalPlan) -> LogicalPlan {
    match plan {
        LogicalPlan::Limit {
            limit: Some(k),
            offset,
            input,
        } if k.saturating_add(offset) <= TOPN_MAX_LIMIT => {
            let input = fuse_topn(*input);
            match input {
                LogicalPlan::Sort {
                    order_by,
                    input: sort_child,
                } => LogicalPlan::TopN {
                    order_by,
                    limit: k,
                    offset,
                    input: sort_child,
                },
                other => LogicalPlan::Limit {
                    limit: Some(k),
                    offset,
                    input: Box::new(other),
                },
            }
        }
        LogicalPlan::Filter { predicate, input } => LogicalPlan::Filter {
            predicate,
            input: Box::new(fuse_topn(*input)),
        },
        LogicalPlan::Projection {
            exprs,
            schema,
            input,
        } => LogicalPlan::Projection {
            exprs,
            schema,
            input: Box::new(fuse_topn(*input)),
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
            input: Box::new(fuse_topn(*input)),
        },
        LogicalPlan::Join {
            join_type,
            on,
            residual,
            build_side,
            schema,
            left,
            right,
        } => LogicalPlan::Join {
            join_type,
            on,
            residual,
            build_side,
            schema,
            left: Box::new(fuse_topn(*left)),
            right: Box::new(fuse_topn(*right)),
        },
        LogicalPlan::Sort { order_by, input } => LogicalPlan::Sort {
            order_by,
            input: Box::new(fuse_topn(*input)),
        },
        LogicalPlan::Limit {
            limit,
            offset,
            input,
        } => LogicalPlan::Limit {
            limit,
            offset,
            input: Box::new(fuse_topn(*input)),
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
            input: Box::new(fuse_topn(*input)),
        },
        LogicalPlan::Window {
            exprs,
            schema,
            input,
        } => LogicalPlan::Window {
            exprs,
            schema,
            input: Box::new(fuse_topn(*input)),
        },
        node @ (LogicalPlan::EmptyRelation { .. } | LogicalPlan::Scan { .. }) => node,
    }
}
