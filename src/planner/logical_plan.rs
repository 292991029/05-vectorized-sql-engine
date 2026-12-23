use crate::sql::ast::JoinType;
use crate::sql::binder::{AggCall, BoundExpr, SortKey, WindowCall};
use crate::sql::catalog::TableSource;
use crate::storage::{Schema, TableFilter};

/// Which side of a `HashJoin` builds the hash table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BuildSide {
    Left,
    Right,
}

#[derive(Debug, Clone)]
pub enum LogicalPlan {
    EmptyRelation {
        schema: Schema,
    },
    Scan {
        table_name: String,
        source: TableSource,
        projection: Option<Vec<usize>>,
        filters: Vec<TableFilter>,
        schema: Schema,
    },
    Filter {
        predicate: BoundExpr,
        input: Box<LogicalPlan>,
    },
    Projection {
        exprs: Vec<(String, BoundExpr)>,
        schema: Schema,
        input: Box<LogicalPlan>,
    },
    Aggregate {
        group_by: Vec<BoundExpr>,
        aggs: Vec<AggCall>,
        schema: Schema,
        input: Box<LogicalPlan>,
    },
    Join {
        join_type: JoinType,
        on: Vec<(BoundExpr, BoundExpr)>,
        residual: Option<BoundExpr>,
        build_side: BuildSide,
        schema: Schema,
        left: Box<LogicalPlan>,
        right: Box<LogicalPlan>,
    },
    Sort {
        order_by: Vec<SortKey>,
        input: Box<LogicalPlan>,
    },
    Limit {
        limit: Option<usize>,
        offset: usize,
        input: Box<LogicalPlan>,
    },
    TopN {
        order_by: Vec<SortKey>,
        limit: usize,
        offset: usize,
        input: Box<LogicalPlan>,
    },
    Window {
        exprs: Vec<WindowCall>,
        schema: Schema,
        input: Box<LogicalPlan>,
    },
}

impl LogicalPlan {
    pub fn schema(&self) -> &Schema {
        match self {
            LogicalPlan::EmptyRelation { schema }
            | LogicalPlan::Scan { schema, .. }
            | LogicalPlan::Projection { schema, .. }
            | LogicalPlan::Aggregate { schema, .. }
            | LogicalPlan::Join { schema, .. }
            | LogicalPlan::Window { schema, .. } => schema,
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::TopN { input, .. } => input.schema(),
        }
    }

    pub fn estimated_rows(&self) -> Option<u64> {
        match self {
            LogicalPlan::EmptyRelation { .. } => Some(1),
            LogicalPlan::Scan { source, .. } => source.estimated_rows(),
            LogicalPlan::Filter { input, .. } => {
                input.estimated_rows().map(|r| (r / 2).max(1))
            }
            LogicalPlan::Projection { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Window { input, .. } => {
                input.estimated_rows()
            }
            LogicalPlan::Aggregate { input, group_by, .. } => {
                if group_by.is_empty() {
                    Some(1)
                } else {
                    input.estimated_rows()
                }
            }
            LogicalPlan::Join { left, right, .. } => match (left.estimated_rows(), right.estimated_rows()) {
                (Some(l), Some(r)) => Some(l.max(r)),
                (Some(l), None) => Some(l),
                (None, Some(r)) => Some(r),
                (None, None) => None,
            },
            LogicalPlan::Limit { limit, input, .. } => match (limit, input.estimated_rows()) {
                (Some(k), Some(r)) => Some((*k as u64).min(r)),
                (Some(k), None) => Some(*k as u64),
                (None, r) => r,
            },
            LogicalPlan::TopN { limit, .. } => Some(*limit as u64),
        }
    }
}
