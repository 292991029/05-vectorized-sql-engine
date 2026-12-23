use crate::error::{EngineError, Result};
use crate::sql::ast::{BinaryOp, Expr, IntervalUnit, SelectItem, SelectStmt, TableFactor, UnaryOp};
use crate::sql::catalog::{Catalog, TableSource};
use crate::storage::{ColumnDef, Schema};
use crate::types::{IntervalValue, LogicalType, ScalarValue, parse_date32, parse_decimal_str};

/// Bound typed expression referencing input columns by positional index.
#[derive(Debug, Clone, PartialEq)]
pub enum BoundExpr {
    ColumnRef {
        index: usize,
        name: String,
        data_type: LogicalType,
    },
    Literal(ScalarValue),
    UnaryOp {
        op: UnaryOp,
        expr: Box<BoundExpr>,
        data_type: LogicalType,
    },
    BinaryOp {
        left: Box<BoundExpr>,
        op: BinaryOp,
        right: Box<BoundExpr>,
        data_type: LogicalType,
    },
    IsNull {
        expr: Box<BoundExpr>,
        negated: bool,
    },
    InList {
        expr: Box<BoundExpr>,
        list: Vec<BoundExpr>,
        negated: bool,
    },
    Like {
        expr: Box<BoundExpr>,
        pattern: Box<BoundExpr>,
        negated: bool,
    },
    Cast {
        expr: Box<BoundExpr>,
        target_type: LogicalType,
    },
    Case {
        when_then: Vec<(BoundExpr, BoundExpr)>,
        else_expr: Option<Box<BoundExpr>>,
        data_type: LogicalType,
    },
}

impl BoundExpr {
    pub fn data_type(&self) -> LogicalType {
        match self {
            BoundExpr::ColumnRef { data_type, .. }
            | BoundExpr::UnaryOp { data_type, .. }
            | BoundExpr::BinaryOp { data_type, .. }
            | BoundExpr::Case { data_type, .. } => data_type.clone(),
            BoundExpr::Literal(v) => v.logical_type(),
            BoundExpr::IsNull { .. } | BoundExpr::InList { .. } | BoundExpr::Like { .. } => {
                LogicalType::Boolean
            }
            BoundExpr::Cast { target_type, .. } => target_type.clone(),
        }
    }
}

/// Phase 1 bound single-table SELECT query.
#[derive(Debug, Clone)]
pub struct BoundSelect {
    pub table_name: String,
    pub source: TableSource,
    pub scan_schema: Schema,
    pub where_clause: Option<BoundExpr>,
    pub projections: Vec<(String, BoundExpr)>,
    pub output_schema: Schema,
    pub limit: Option<usize>,
    pub offset: usize,
}

pub fn bind_select(stmt: &SelectStmt, catalog: &Catalog) -> Result<BoundSelect> {
    if stmt.distinct {
        return Err(EngineError::BindError(
            "SELECT DISTINCT is scheduled for Phase 2".to_string(),
        ));
    }
    if !stmt.group_by.is_empty() {
        return Err(EngineError::BindError(
            "GROUP BY is scheduled for Phase 2".to_string(),
        ));
    }
    if stmt.having.is_some() {
        return Err(EngineError::BindError(
            "HAVING is scheduled for Phase 2".to_string(),
        ));
    }
    if !stmt.order_by.is_empty() {
        return Err(EngineError::BindError(
            "ORDER BY is scheduled for Phase 2".to_string(),
        ));
    }
    if stmt.from.len() != 1 {
        return Err(EngineError::BindError(
            "Phase 1 supports single-table FROM; multi-table JOIN is scheduled for Phase 2"
                .to_string(),
        ));
    }

    let (table_name, table_alias, source) = match &stmt.from[0] {
        TableFactor::Table {
            name,
            alias,
            is_file_path,
        } => {
            let src = catalog.resolve_table_or_file(name, *is_file_path)?;
            (name.clone(), alias.clone(), src)
        }
        TableFactor::Join { .. } => {
            return Err(EngineError::BindError(
                "JOIN is scheduled for Phase 2".to_string(),
            ));
        }
        TableFactor::Subquery { .. } => {
            return Err(EngineError::BindError(
                "subqueries in FROM are scheduled for Phase 2".to_string(),
            ));
        }
    };

    let scan_schema = source.schema().clone();
    let qualifier = table_alias.as_deref().unwrap_or(&table_name);

    let where_clause = if let Some(expr) = &stmt.where_clause {
        let bound = bind_expr(expr, &scan_schema, qualifier)?;
        let wt = bound.data_type();
        if !matches!(wt, LogicalType::Boolean | LogicalType::Null) {
            return Err(EngineError::TypeError(format!(
                "WHERE predicate must evaluate to BOOLEAN, got {wt}"
            )));
        }
        Some(bound)
    } else {
        None
    };

    let mut projections = Vec::new();
    let mut out_cols = Vec::new();
    for item in &stmt.projection {
        match item {
            SelectItem::Wildcard => {
                for (i, c) in scan_schema.columns.iter().enumerate() {
                    projections.push((
                        c.name.clone(),
                        BoundExpr::ColumnRef {
                            index: i,
                            name: c.name.clone(),
                            data_type: c.data_type.clone(),
                        },
                    ));
                    out_cols.push(c.clone());
                }
            }
            SelectItem::QualifiedWildcard(q) => {
                if !q.eq_ignore_ascii_case(qualifier) && !q.eq_ignore_ascii_case(&table_name) {
                    return Err(EngineError::BindError(format!("unknown table qualifier '{q}'")));
                }
                for (i, c) in scan_schema.columns.iter().enumerate() {
                    projections.push((
                        c.name.clone(),
                        BoundExpr::ColumnRef {
                            index: i,
                            name: c.name.clone(),
                            data_type: c.data_type.clone(),
                        },
                    ));
                    out_cols.push(c.clone());
                }
            }
            SelectItem::Expr { expr, alias } => {
                let bound = bind_expr(expr, &scan_schema, qualifier)?;
                let name = alias
                    .clone()
                    .unwrap_or_else(|| default_expr_name(expr, projections.len()));
                let ty = bound.data_type();
                projections.push((name.clone(), bound));
                out_cols.push(ColumnDef::new(name, ty, true));
            }
        }
    }

    Ok(BoundSelect {
        table_name,
        source,
        scan_schema,
        where_clause,
        projections,
        output_schema: Schema::new(out_cols),
        limit: stmt.limit,
        offset: stmt.offset.unwrap_or(0),
    })
}

fn default_expr_name(expr: &Expr, idx: usize) -> String {
    match expr {
        Expr::Ident(n) => n.clone(),
        Expr::QualifiedIdent { column, .. } => column.clone(),
        _ => format!("col_{idx}"),
    }
}

fn bind_expr(expr: &Expr, schema: &Schema, qualifier: &str) -> Result<BoundExpr> {
    match expr {
        Expr::Ident(name) => {
            let idx = schema
                .index_of(name)
                .ok_or_else(|| EngineError::BindError(format!("unknown column '{name}'")))?;
            let col = &schema.columns[idx];
            Ok(BoundExpr::ColumnRef {
                index: idx,
                name: col.name.clone(),
                data_type: col.data_type.clone(),
            })
        }
        Expr::QualifiedIdent { table, column } => {
            if !table.eq_ignore_ascii_case(qualifier) {
                return Err(EngineError::BindError(format!(
                    "unknown table qualifier '{table}'"
                )));
            }
            let idx = schema
                .index_of(column)
                .ok_or_else(|| EngineError::BindError(format!("unknown column '{table}.{column}'")))?;
            let col = &schema.columns[idx];
            Ok(BoundExpr::ColumnRef {
                index: idx,
                name: col.name.clone(),
                data_type: col.data_type.clone(),
            })
        }
        Expr::IntegerLit(s) => {
            let v = s
                .parse::<i64>()
                .map_err(|_| EngineError::TypeError(format!("integer literal overflow: '{s}'")))?;
            Ok(BoundExpr::Literal(ScalarValue::Int64(v)))
        }
        Expr::DecimalLit(s) => {
            let (value, precision, scale) = parse_decimal_str(s)?;
            Ok(BoundExpr::Literal(ScalarValue::Decimal64 {
                value,
                precision,
                scale,
            }))
        }
        Expr::StringLit(s) => Ok(BoundExpr::Literal(ScalarValue::Utf8(s.clone()))),
        Expr::BoolLit(b) => Ok(BoundExpr::Literal(ScalarValue::Boolean(*b))),
        Expr::NullLit => Ok(BoundExpr::Literal(ScalarValue::Null)),
        Expr::DateLit(s) => Ok(BoundExpr::Literal(ScalarValue::Date32(parse_date32(s)?))),
        Expr::IntervalLit { value, unit } => {
            let n = value
                .trim()
                .parse::<i32>()
                .map_err(|_| EngineError::TypeError(format!("invalid interval value '{value}'")))?;
            let iv = match unit {
                IntervalUnit::Day => IntervalValue::from_days(n),
                IntervalUnit::Month => IntervalValue::from_months(n),
                IntervalUnit::Year => IntervalValue::from_years(n)?,
            };
            Ok(BoundExpr::Literal(ScalarValue::Interval(iv)))
        }
        Expr::UnaryOp { op, expr } => {
            let inner = bind_expr(expr, schema, qualifier)?;
            let inner_ty = inner.data_type();
            let data_type = match op {
                UnaryOp::Not => {
                    if !matches!(inner_ty, LogicalType::Boolean | LogicalType::Null) {
                        return Err(EngineError::TypeError(format!(
                            "NOT requires BOOLEAN, got {inner_ty}"
                        )));
                    }
                    LogicalType::Boolean
                }
                UnaryOp::Neg | UnaryOp::Pos => {
                    if !inner_ty.is_numeric() && !matches!(inner_ty, LogicalType::Null | LogicalType::Interval) {
                        return Err(EngineError::TypeError(format!(
                            "unary arithmetic requires numeric type, got {inner_ty}"
                        )));
                    }
                    inner_ty
                }
            };
            Ok(BoundExpr::UnaryOp {
                op: *op,
                expr: Box::new(inner),
                data_type,
            })
        }
        Expr::BinaryOp { left, op, right } => {
            let l = bind_expr(left, schema, qualifier)?;
            let r = bind_expr(right, schema, qualifier)?;
            bind_binary_op(l, *op, r)
        }
        Expr::IsNull { expr, negated } => {
            let inner = bind_expr(expr, schema, qualifier)?;
            Ok(BoundExpr::IsNull {
                expr: Box::new(inner),
                negated: *negated,
            })
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            // Desugar `x BETWEEN low AND high` -> `x >= low AND x <= high`
            // (or `NOT (x >= low AND x <= high)` when negated)
            let x = bind_expr(expr, schema, qualifier)?;
            let lo = bind_expr(low, schema, qualifier)?;
            let hi = bind_expr(high, schema, qualifier)?;
            let ge = bind_binary_op(x.clone(), BinaryOp::GtEq, lo)?;
            let le = bind_binary_op(x, BinaryOp::LtEq, hi)?;
            let conj = bind_binary_op(ge, BinaryOp::And, le)?;
            if *negated {
                Ok(BoundExpr::UnaryOp {
                    op: UnaryOp::Not,
                    expr: Box::new(conj),
                    data_type: LogicalType::Boolean,
                })
            } else {
                Ok(conj)
            }
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let x = bind_expr(expr, schema, qualifier)?;
            let mut items = Vec::with_capacity(list.len());
            for item in list {
                items.push(bind_expr(item, schema, qualifier)?);
            }
            Ok(BoundExpr::InList {
                expr: Box::new(x),
                list: items,
                negated: *negated,
            })
        }
        Expr::Like {
            expr,
            pattern,
            negated,
        } => {
            let x = bind_expr(expr, schema, qualifier)?;
            let p = bind_expr(pattern, schema, qualifier)?;
            Ok(BoundExpr::Like {
                expr: Box::new(x),
                pattern: Box::new(p),
                negated: *negated,
            })
        }
        Expr::Cast { expr, target_type } => {
            let inner = bind_expr(expr, schema, qualifier)?;
            Ok(BoundExpr::Cast {
                expr: Box::new(inner),
                target_type: target_type.clone(),
            })
        }
        Expr::Case {
            when_then,
            else_expr,
        } => {
            let mut bound_branches = Vec::with_capacity(when_then.len());
            let mut result_type = LogicalType::Null;
            for (w, t) in when_then {
                let bw = bind_expr(w, schema, qualifier)?;
                if !matches!(bw.data_type(), LogicalType::Boolean | LogicalType::Null) {
                    return Err(EngineError::TypeError(format!(
                        "CASE WHEN condition must be BOOLEAN, got {}",
                        bw.data_type()
                    )));
                }
                let bt = bind_expr(t, schema, qualifier)?;
                result_type = result_type.common_supertype(&bt.data_type())?;
                bound_branches.push((bw, bt));
            }
            let bound_else = match else_expr {
                Some(e) => {
                    let be = bind_expr(e, schema, qualifier)?;
                    result_type = result_type.common_supertype(&be.data_type())?;
                    Some(Box::new(be))
                }
                None => None,
            };
            Ok(BoundExpr::Case {
                when_then: bound_branches,
                else_expr: bound_else,
                data_type: result_type,
            })
        }
        Expr::FunctionCall { name, .. } => Err(EngineError::BindError(format!(
            "function / aggregate '{name}(...)' is scheduled for Phase 2"
        ))),
    }
}

fn bind_binary_op(left: BoundExpr, op: BinaryOp, right: BoundExpr) -> Result<BoundExpr> {
    let lt = left.data_type();
    let rt = right.data_type();

    match op {
        BinaryOp::And | BinaryOp::Or => {
            if !matches!(lt, LogicalType::Boolean | LogicalType::Null)
                || !matches!(rt, LogicalType::Boolean | LogicalType::Null)
            {
                return Err(EngineError::TypeError(format!(
                    "{op:?} requires BOOLEAN operands, got {lt} and {rt}"
                )));
            }
            Ok(BoundExpr::BinaryOp {
                left: Box::new(left),
                op,
                right: Box::new(right),
                data_type: LogicalType::Boolean,
            })
        }
        BinaryOp::Eq
        | BinaryOp::NotEq
        | BinaryOp::Lt
        | BinaryOp::LtEq
        | BinaryOp::Gt
        | BinaryOp::GtEq => {
            let common = lt.common_supertype(&rt)?;
            let l = maybe_cast(left, &common);
            let r = maybe_cast(right, &common);
            Ok(BoundExpr::BinaryOp {
                left: Box::new(l),
                op,
                right: Box::new(r),
                data_type: LogicalType::Boolean,
            })
        }
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
            // Calendar-aware DATE ± INTERVAL
            if matches!(op, BinaryOp::Add | BinaryOp::Sub)
                && matches!(lt, LogicalType::Date32)
                && matches!(rt, LogicalType::Interval)
            {
                return Ok(BoundExpr::BinaryOp {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                    data_type: LogicalType::Date32,
                });
            }
            // Decimal multiplication adds scales: s = s1 + s2
            if matches!(op, BinaryOp::Mul)
                && let (
                    LogicalType::Decimal64 {
                        precision: p1,
                        scale: s1,
                    },
                    LogicalType::Decimal64 {
                        precision: p2,
                        scale: s2,
                    },
                ) = (&lt, &rt)
            {
                let scale = s1.saturating_add(*s2).min(18);
                let precision = p1.saturating_add(*p2).max(scale).min(18);
                return Ok(BoundExpr::BinaryOp {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                    data_type: LogicalType::Decimal64 { precision, scale },
                });
            }
            // Decimal * Int keeps Decimal scale
            if matches!(op, BinaryOp::Mul) {
                match (&lt, &rt) {
                    (LogicalType::Decimal64 { precision, scale }, LogicalType::Int32 | LogicalType::Int64) => {
                        return Ok(BoundExpr::BinaryOp {
                            left: Box::new(left),
                            op,
                            right: Box::new(right),
                            data_type: LogicalType::Decimal64 {
                                precision: (*precision).max(18).min(18),
                                scale: *scale,
                            },
                        });
                    }
                    (LogicalType::Int32 | LogicalType::Int64, LogicalType::Decimal64 { precision, scale }) => {
                        return Ok(BoundExpr::BinaryOp {
                            left: Box::new(left),
                            op,
                            right: Box::new(right),
                            data_type: LogicalType::Decimal64 {
                                precision: (*precision).max(18).min(18),
                                scale: *scale,
                            },
                        });
                    }
                    _ => {}
                }
            }

            let common = lt.common_supertype(&rt)?;
            if !common.is_numeric() && !matches!(common, LogicalType::Null) {
                return Err(EngineError::TypeError(format!(
                    "arithmetic operator {op:?} unsupported for {lt} and {rt}"
                )));
            }
            let l = maybe_cast(left, &common);
            let r = maybe_cast(right, &common);
            Ok(BoundExpr::BinaryOp {
                left: Box::new(l),
                op,
                right: Box::new(r),
                data_type: common,
            })
        }
    }
}

fn maybe_cast(expr: BoundExpr, target: &LogicalType) -> BoundExpr {
    if &expr.data_type() == target || matches!(target, LogicalType::Null) {
        expr
    } else if let BoundExpr::Literal(v) = &expr
        && let Ok(casted) = v.cast_to(target)
    {
        BoundExpr::Literal(casted)
    } else {
        BoundExpr::Cast {
            expr: Box::new(expr),
            target_type: target.clone(),
        }
    }
}
