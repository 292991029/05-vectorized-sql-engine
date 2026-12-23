use crate::execution::eval_constant_scalar;
use crate::sql::ast::BinaryOp;
use crate::sql::binder::{BoundExpr, BoundSelect};
use crate::sql::catalog::TableSource;
use crate::storage::{Schema, TableFilter, TableFilterOp};
use crate::types::ScalarValue;

#[derive(Debug, Clone)]
pub enum LogicalPlan {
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
    Limit {
        limit: Option<usize>,
        offset: usize,
        input: Box<LogicalPlan>,
    },
}

impl LogicalPlan {
    pub fn schema(&self) -> &Schema {
        match self {
            LogicalPlan::Scan { schema, .. } | LogicalPlan::Projection { schema, .. } => schema,
            LogicalPlan::Filter { input, .. } | LogicalPlan::Limit { input, .. } => input.schema(),
        }
    }

    pub fn from_bound_select(bound: BoundSelect) -> Self {
        let mut plan = LogicalPlan::Scan {
            table_name: bound.table_name,
            source: bound.source,
            projection: None,
            filters: Vec::new(),
            schema: bound.scan_schema,
        };

        if let Some(pred) = bound.where_clause {
            let folded = fold_constants(pred);
            let mut extracted = Vec::new();
            extract_table_filters(&folded, &mut extracted);
            if let LogicalPlan::Scan { filters, .. } = &mut plan {
                *filters = extracted;
            }
            plan = LogicalPlan::Filter {
                predicate: folded,
                input: Box::new(plan),
            };
        }

        let proj_exprs: Vec<(String, BoundExpr)> = bound
            .projections
            .into_iter()
            .map(|(n, e)| (n, fold_constants(e)))
            .collect();
        plan = LogicalPlan::Projection {
            exprs: proj_exprs,
            schema: bound.output_schema,
            input: Box::new(plan),
        };

        if bound.limit.is_some() || bound.offset > 0 {
            plan = LogicalPlan::Limit {
                limit: bound.limit,
                offset: bound.offset,
                input: Box::new(plan),
            };
        }

        plan
    }
}

/// Phase 1 constant folder: evaluates pure literal subtrees (including `DATE ± INTERVAL`).
pub fn fold_constants(expr: BoundExpr) -> BoundExpr {
    let folded = match expr {
        BoundExpr::UnaryOp {
            op,
            expr: inner,
            data_type,
        } => {
            let inner = fold_constants(*inner);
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
            BoundExpr::BinaryOp {
                left: Box::new(left),
                op,
                right: Box::new(right),
                data_type,
            }
        }
        BoundExpr::Cast {
            expr: inner,
            target_type,
        } => {
            let inner = fold_constants(*inner);
            BoundExpr::Cast {
                expr: Box::new(inner),
                target_type,
            }
        }
        other => other,
    };

    if !matches!(folded, BoundExpr::Literal(_))
        && let Ok(Some(val)) = eval_constant_scalar(&folded)
    {
        return BoundExpr::Literal(val);
    }
    folded
}

/// Extracts simple single-column constant predicates from a CNF conjunction
/// for Parquet RowGroup Min/Max pruning.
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
                    let flipped = flip_filter_op(filter_op);
                    out.push(TableFilter::new(*index, flipped, val.clone()));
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
