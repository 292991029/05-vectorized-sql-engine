use crate::error::{EngineError, Result};
use crate::planner::logical_plan::{BuildSide, LogicalPlan};
use crate::sql::ast::{
    BinaryOp, Expr, IntervalUnit, JoinType, SelectItem, SelectStmt, TableFactor, UnaryOp,
};
use crate::sql::catalog::Catalog;
use crate::storage::{ColumnDef, Schema};
use crate::types::{IntervalValue, LogicalType, ScalarValue, parse_date32, parse_decimal_str};

/// Supported SQL aggregate functions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AggFunc {
    CountStar,
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

impl AggFunc {
    pub fn from_name(name: &str) -> Option<Self> {
        match name.to_ascii_uppercase().as_str() {
            "COUNT" => Some(Self::Count),
            "SUM" => Some(Self::Sum),
            "AVG" => Some(Self::Avg),
            "MIN" => Some(Self::Min),
            "MAX" => Some(Self::Max),
            _ => None,
        }
    }

    pub fn display_name(self) -> &'static str {
        match self {
            Self::CountStar => "COUNT(*)",
            Self::Count => "COUNT",
            Self::Sum => "SUM",
            Self::Avg => "AVG",
            Self::Min => "MIN",
            Self::Max => "MAX",
        }
    }
}

/// Bound aggregate call placed in `LogicalPlan::Aggregate`.
#[derive(Debug, Clone, PartialEq)]
pub struct AggCall {
    pub func: AggFunc,
    pub arg: Option<BoundExpr>,
    pub return_type: LogicalType,
}

impl AggCall {
    pub fn display_name(&self) -> String {
        match self.func {
            AggFunc::CountStar => "COUNT(*)".to_string(),
            _ => format!("{}(...)", self.func.display_name()),
        }
    }
}

/// Bound sort specification. Default `nulls_first` is `false` (`NULLS LAST`).
#[derive(Debug, Clone, PartialEq)]
pub struct SortKey {
    pub expr: BoundExpr,
    pub asc: bool,
    pub nulls_first: bool,
}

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

    /// Shifts every `ColumnRef.index` by `offset` (used when merging right-side scopes).
    pub fn shift_columns(&self, offset: isize) -> BoundExpr {
        match self {
            BoundExpr::ColumnRef {
                index,
                name,
                data_type,
            } => {
                let next = (*index as isize + offset).max(0) as usize;
                BoundExpr::ColumnRef {
                    index: next,
                    name: name.clone(),
                    data_type: data_type.clone(),
                }
            }
            BoundExpr::Literal(v) => BoundExpr::Literal(v.clone()),
            BoundExpr::UnaryOp {
                op,
                expr,
                data_type,
            } => BoundExpr::UnaryOp {
                op: *op,
                expr: Box::new(expr.shift_columns(offset)),
                data_type: data_type.clone(),
            },
            BoundExpr::BinaryOp {
                left,
                op,
                right,
                data_type,
            } => BoundExpr::BinaryOp {
                left: Box::new(left.shift_columns(offset)),
                op: *op,
                right: Box::new(right.shift_columns(offset)),
                data_type: data_type.clone(),
            },
            BoundExpr::IsNull { expr, negated } => BoundExpr::IsNull {
                expr: Box::new(expr.shift_columns(offset)),
                negated: *negated,
            },
            BoundExpr::InList {
                expr,
                list,
                negated,
            } => BoundExpr::InList {
                expr: Box::new(expr.shift_columns(offset)),
                list: list.iter().map(|e| e.shift_columns(offset)).collect(),
                negated: *negated,
            },
            BoundExpr::Like {
                expr,
                pattern,
                negated,
            } => BoundExpr::Like {
                expr: Box::new(expr.shift_columns(offset)),
                pattern: Box::new(pattern.shift_columns(offset)),
                negated: *negated,
            },
            BoundExpr::Cast { expr, target_type } => BoundExpr::Cast {
                expr: Box::new(expr.shift_columns(offset)),
                target_type: target_type.clone(),
            },
            BoundExpr::Case {
                when_then,
                else_expr,
                data_type,
            } => BoundExpr::Case {
                when_then: when_then
                    .iter()
                    .map(|(w, t)| (w.shift_columns(offset), t.shift_columns(offset)))
                    .collect(),
                else_expr: else_expr
                    .as_ref()
                    .map(|e| Box::new(e.shift_columns(offset))),
                data_type: data_type.clone(),
            },
        }
    }
}

#[derive(Debug, Clone)]
struct ScopeColumn {
    table_qualifier: String,
    table_raw_name: String,
    col_name: String,
    index: usize,
    data_type: LogicalType,
    nullable: bool,
}

#[derive(Debug, Clone)]
struct Scope {
    columns: Vec<ScopeColumn>,
}

impl Scope {
    fn from_schema(table_raw_name: &str, qualifier: &str, schema: &Schema) -> Self {
        let columns = schema
            .columns
            .iter()
            .enumerate()
            .map(|(i, c)| ScopeColumn {
                table_qualifier: qualifier.to_string(),
                table_raw_name: table_raw_name.to_string(),
                col_name: c.name.clone(),
                index: i,
                data_type: c.data_type.clone(),
                nullable: c.nullable,
            })
            .collect();
        Self { columns }
    }

    fn merge(&self, right: &Scope) -> Self {
        let offset = self.columns.len();
        let mut columns = self.columns.clone();
        for c in &right.columns {
            columns.push(ScopeColumn {
                table_qualifier: c.table_qualifier.clone(),
                table_raw_name: c.table_raw_name.clone(),
                col_name: c.col_name.clone(),
                index: c.index + offset,
                data_type: c.data_type.clone(),
                nullable: c.nullable,
            });
        }
        Self { columns }
    }

    fn to_schema(&self) -> Schema {
        Schema::new(
            self.columns
                .iter()
                .map(|c| ColumnDef::new(c.col_name.clone(), c.data_type.clone(), c.nullable))
                .collect(),
        )
    }

    fn resolve_unqualified(&self, name: &str) -> Result<BoundExpr> {
        let matches: Vec<&ScopeColumn> = self
            .columns
            .iter()
            .filter(|c| c.col_name.eq_ignore_ascii_case(name))
            .collect();
        match matches.as_slice() {
            [col] => Ok(BoundExpr::ColumnRef {
                index: col.index,
                name: col.col_name.clone(),
                data_type: col.data_type.clone(),
            }),
            [] => Err(EngineError::BindError(format!("unknown column '{name}'"))),
            _ => Err(EngineError::BindError(format!(
                "ambiguous column reference '{name}'"
            ))),
        }
    }

    fn resolve_qualified(&self, table: &str, column: &str) -> Result<BoundExpr> {
        let matches: Vec<&ScopeColumn> = self
            .columns
            .iter()
            .filter(|c| {
                (c.table_qualifier.eq_ignore_ascii_case(table)
                    || c.table_raw_name.eq_ignore_ascii_case(table))
                    && c.col_name.eq_ignore_ascii_case(column)
            })
            .collect();
        match matches.as_slice() {
            [col] => Ok(BoundExpr::ColumnRef {
                index: col.index,
                name: col.col_name.clone(),
                data_type: col.data_type.clone(),
            }),
            [] => Err(EngineError::BindError(format!(
                "unknown column '{table}.{column}'"
            ))),
            _ => Err(EngineError::BindError(format!(
                "ambiguous column reference '{table}.{column}'"
            ))),
        }
    }
}

/// Binds a `SelectStmt` into an unoptimized `LogicalPlan`.
pub fn bind_select(stmt: &SelectStmt, catalog: &Catalog) -> Result<LogicalPlan> {
    if stmt.from.is_empty() {
        return Err(EngineError::BindError(
            "SELECT without FROM clause is not supported".to_string(),
        ));
    }

    // 1. Bind FROM clause (supports comma joins as left-deep CrossJoin).
    let (mut plan, scope) = bind_table_factor(&stmt.from[0], catalog)?;
    let mut current_scope = scope;
    for factor in &stmt.from[1..] {
        let (r_plan, r_scope) = bind_table_factor(factor, catalog)?;
        let merged_scope = current_scope.merge(&r_scope);
        let merged_schema = merged_scope.to_schema();
        plan = LogicalPlan::Join {
            join_type: JoinType::Cross,
            on: Vec::new(),
            residual: None,
            build_side: BuildSide::Left,
            schema: merged_schema,
            left: Box::new(plan),
            right: Box::new(r_plan),
        };
        current_scope = merged_scope;
    }

    // 2. Bind WHERE clause.
    if let Some(where_expr) = &stmt.where_clause {
        let pred = bind_expr_simple(where_expr, &current_scope)?;
        let wt = pred.data_type();
        if !matches!(wt, LogicalType::Boolean | LogicalType::Null) {
            return Err(EngineError::TypeError(format!(
                "WHERE predicate must evaluate to BOOLEAN, got {wt}"
            )));
        }
        plan = LogicalPlan::Filter {
            predicate: pred,
            input: Box::new(plan),
        };
    }

    // 3. Detect whether query is an aggregation query.
    let has_agg = !stmt.group_by.is_empty()
        || stmt.having.is_some()
        || stmt.projection.iter().any(|item| match item {
            SelectItem::Expr { expr, .. } => expr_contains_agg(expr),
            _ => false,
        })
        || stmt.order_by.iter().any(|o| expr_contains_agg(&o.expr));

    let final_plan = if has_agg {
        bind_aggregate_pipeline(stmt, plan, &current_scope)?
    } else {
        bind_plain_pipeline(stmt, plan, &current_scope)?
    };

    // 4. LIMIT / OFFSET
    let limit = stmt.limit;
    let offset = stmt.offset.unwrap_or(0);
    if limit.is_some() || offset > 0 {
        Ok(LogicalPlan::Limit {
            limit,
            offset,
            input: Box::new(final_plan),
        })
    } else {
        Ok(final_plan)
    }
}

fn bind_table_factor(factor: &TableFactor, catalog: &Catalog) -> Result<(LogicalPlan, Scope)> {
    match factor {
        TableFactor::Table {
            name,
            alias,
            is_file_path,
        } => {
            let source = catalog.resolve_table_or_file(name, *is_file_path)?;
            let schema = source.schema().clone();
            let qualifier = alias.as_deref().unwrap_or(name);
            let scope = Scope::from_schema(name, qualifier, &schema);
            let plan = LogicalPlan::Scan {
                table_name: name.clone(),
                source,
                projection: None,
                filters: Vec::new(),
                schema,
            };
            Ok((plan, scope))
        }
        TableFactor::Subquery { query, alias } => {
            let sub_plan = bind_select(query, catalog)?;
            let schema = sub_plan.schema().clone();
            let scope = Scope::from_schema(alias, alias, &schema);
            Ok((sub_plan, scope))
        }
        TableFactor::Join {
            left,
            join_type,
            right,
            on,
        } => {
            let (l_plan, l_scope) = bind_table_factor(left, catalog)?;
            let (r_plan, r_scope) = bind_table_factor(right, catalog)?;

            if *join_type == JoinType::Right {
                // Normalize `A RIGHT JOIN B ON cond` -> `B LEFT JOIN A ON cond`.
                // Logical output columns become `B ++ A`, and we preserve original table qualifiers.
                let swapped_scope = r_scope.merge(&l_scope);
                let residual = match on {
                    Some(expr) => {
                        let bound = bind_expr_simple(expr, &swapped_scope)?;
                        let t = bound.data_type();
                        if !matches!(t, LogicalType::Boolean | LogicalType::Null) {
                            return Err(EngineError::TypeError(format!(
                                "JOIN ON condition must evaluate to BOOLEAN, got {t}"
                            )));
                        }
                        Some(bound)
                    }
                    None => None,
                };
                let schema = swapped_scope.to_schema();
                let plan = LogicalPlan::Join {
                    join_type: JoinType::Left,
                    on: Vec::new(),
                    residual,
                    build_side: BuildSide::Right,
                    schema,
                    left: Box::new(r_plan),
                    right: Box::new(l_plan),
                };
                Ok((plan, swapped_scope))
            } else {
                let merged_scope = l_scope.merge(&r_scope);
                let residual = match on {
                    Some(expr) => {
                        let bound = bind_expr_simple(expr, &merged_scope)?;
                        let t = bound.data_type();
                        if !matches!(t, LogicalType::Boolean | LogicalType::Null) {
                            return Err(EngineError::TypeError(format!(
                                "JOIN ON condition must evaluate to BOOLEAN, got {t}"
                            )));
                        }
                        Some(bound)
                    }
                    None => None,
                };
                let schema = merged_scope.to_schema();
                let plan = LogicalPlan::Join {
                    join_type: *join_type,
                    on: Vec::new(),
                    residual,
                    build_side: BuildSide::Left,
                    schema,
                    left: Box::new(l_plan),
                    right: Box::new(r_plan),
                };
                Ok((plan, merged_scope))
            }
        }
    }
}

fn bind_plain_pipeline(
    stmt: &SelectStmt,
    input: LogicalPlan,
    scope: &Scope,
) -> Result<LogicalPlan> {
    let mut projections: Vec<(String, BoundExpr)> = Vec::new();
    let mut out_cols: Vec<ColumnDef> = Vec::new();
    let mut alias_map: Vec<(String, usize, LogicalType)> = Vec::new();

    for item in &stmt.projection {
        match item {
            SelectItem::Wildcard => {
                for c in &scope.columns {
                    let idx = projections.len();
                    projections.push((
                        c.col_name.clone(),
                        BoundExpr::ColumnRef {
                            index: c.index,
                            name: c.col_name.clone(),
                            data_type: c.data_type.clone(),
                        },
                    ));
                    out_cols.push(ColumnDef::new(
                        c.col_name.clone(),
                        c.data_type.clone(),
                        c.nullable,
                    ));
                    alias_map.push((c.col_name.clone(), idx, c.data_type.clone()));
                }
            }
            SelectItem::QualifiedWildcard(q) => {
                let matched: Vec<&ScopeColumn> = scope
                    .columns
                    .iter()
                    .filter(|c| {
                        c.table_qualifier.eq_ignore_ascii_case(q)
                            || c.table_raw_name.eq_ignore_ascii_case(q)
                    })
                    .collect();
                if matched.is_empty() {
                    return Err(EngineError::BindError(format!(
                        "unknown table qualifier '{q}'"
                    )));
                }
                for c in matched {
                    let idx = projections.len();
                    projections.push((
                        c.col_name.clone(),
                        BoundExpr::ColumnRef {
                            index: c.index,
                            name: c.col_name.clone(),
                            data_type: c.data_type.clone(),
                        },
                    ));
                    out_cols.push(ColumnDef::new(
                        c.col_name.clone(),
                        c.data_type.clone(),
                        c.nullable,
                    ));
                    alias_map.push((c.col_name.clone(), idx, c.data_type.clone()));
                }
            }
            SelectItem::Expr { expr, alias } => {
                let bound = bind_expr_simple(expr, scope)?;
                let name = alias
                    .clone()
                    .unwrap_or_else(|| default_expr_name(expr, projections.len()));
                let ty = bound.data_type();
                let idx = projections.len();
                projections.push((name.clone(), bound));
                out_cols.push(ColumnDef::new(name.clone(), ty.clone(), true));
                alias_map.push((name, idx, ty));
            }
        }
    }

    let visible_len = projections.len();
    let visible_schema = Schema::new(out_cols.clone());

    // Resolve ORDER BY: prefer SELECT aliases/output columns; allow hidden base columns if needed.
    let mut order_keys = Vec::with_capacity(stmt.order_by.len());
    let mut extended_cols = out_cols;
    for ob in &stmt.order_by {
        let bound_expr = if let Expr::Ident(name) = &ob.expr {
            if let Some((_, idx, ty)) = alias_map
                .iter()
                .find(|(n, _, _)| n.eq_ignore_ascii_case(name))
            {
                BoundExpr::ColumnRef {
                    index: *idx,
                    name: name.clone(),
                    data_type: ty.clone(),
                }
            } else {
                // Hidden column from input scope
                let base = bind_expr_simple(&ob.expr, scope)?;
                let hidden_idx = projections.len();
                let hidden_name = format!("__ord_{hidden_idx}");
                let ty = base.data_type();
                projections.push((hidden_name.clone(), base));
                extended_cols.push(ColumnDef::new(hidden_name.clone(), ty.clone(), true));
                BoundExpr::ColumnRef {
                    index: hidden_idx,
                    name: hidden_name,
                    data_type: ty,
                }
            }
        } else if let Ok(base) = bind_expr_simple(&ob.expr, scope) {
            let hidden_idx = projections.len();
            let hidden_name = format!("__ord_{hidden_idx}");
            let ty = base.data_type();
            projections.push((hidden_name.clone(), base));
            extended_cols.push(ColumnDef::new(hidden_name.clone(), ty.clone(), true));
            BoundExpr::ColumnRef {
                index: hidden_idx,
                name: hidden_name,
                data_type: ty,
            }
        } else {
            return Err(EngineError::BindError(
                "cannot resolve ORDER BY expression".to_string(),
            ));
        };

        order_keys.push(SortKey {
            expr: bound_expr,
            asc: ob.asc,
            nulls_first: ob.nulls_first.unwrap_or(false),
        });
    }

    let proj_schema = Schema::new(extended_cols);
    let mut plan = LogicalPlan::Projection {
        exprs: projections,
        schema: proj_schema.clone(),
        input: Box::new(input),
    };

    if stmt.distinct {
        let group_by: Vec<BoundExpr> = visible_schema
            .columns
            .iter()
            .enumerate()
            .map(|(i, c)| BoundExpr::ColumnRef {
                index: i,
                name: c.name.clone(),
                data_type: c.data_type.clone(),
            })
            .collect();
        plan = LogicalPlan::Aggregate {
            group_by,
            aggs: Vec::new(),
            schema: visible_schema.clone(),
            input: Box::new(plan),
        };
    }

    if !order_keys.is_empty() {
        plan = LogicalPlan::Sort {
            order_by: order_keys,
            input: Box::new(plan),
        };
        if !stmt.distinct && proj_schema.len() > visible_len {
            let strip_exprs: Vec<(String, BoundExpr)> = visible_schema
                .columns
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    (
                        c.name.clone(),
                        BoundExpr::ColumnRef {
                            index: i,
                            name: c.name.clone(),
                            data_type: c.data_type.clone(),
                        },
                    )
                })
                .collect();
            plan = LogicalPlan::Projection {
                exprs: strip_exprs,
                schema: visible_schema,
                input: Box::new(plan),
            };
        }
    }

    Ok(plan)
}

struct AggRewriteCtx<'a> {
    scope: &'a Scope,
    group_by: Vec<BoundExpr>,
    group_names: Vec<String>,
    aggs: Vec<AggCall>,
    agg_names: Vec<String>,
}

impl<'a> AggRewriteCtx<'a> {
    fn new(scope: &'a Scope) -> Self {
        Self {
            scope,
            group_by: Vec::new(),
            group_names: Vec::new(),
            aggs: Vec::new(),
            agg_names: Vec::new(),
        }
    }

    fn find_group_index(&self, bound: &BoundExpr) -> Option<usize> {
        self.group_by.iter().position(|g| g == bound)
    }

    fn get_or_add_agg(&mut self, call: AggCall, display: String) -> usize {
        if let Some(pos) = self.aggs.iter().position(|a| a == &call) {
            return pos;
        }
        let pos = self.aggs.len();
        self.aggs.push(call);
        self.agg_names.push(display);
        pos
    }

    /// Rewrites an expression referencing input columns/aggregates into an expression
    /// over the post-aggregate schema `[group_by_0..G, agg_0..A]`.
    fn rewrite_post_agg(&mut self, expr: &Expr, num_groups_fixed: usize) -> Result<BoundExpr> {
        // First check if the entire expression matches a GROUP BY expression.
        if let Ok(candidate) = bind_expr_simple(expr, self.scope)
            && let Some(g_idx) = self.find_group_index(&candidate)
        {
            return Ok(BoundExpr::ColumnRef {
                index: g_idx,
                name: self.group_names[g_idx].clone(),
                data_type: self.group_by[g_idx].data_type(),
            });
        }

        match expr {
            Expr::FunctionCall {
                name,
                args,
                wildcard,
                distinct,
            } => {
                if *distinct {
                    return Err(EngineError::BindError(
                        "DISTINCT inside aggregate functions is not supported yet".to_string(),
                    ));
                }
                let Some(mut func) = AggFunc::from_name(name) else {
                    return Err(EngineError::BindError(format!(
                        "unsupported function '{name}(...)'"
                    )));
                };
                if func == AggFunc::Count && *wildcard {
                    func = AggFunc::CountStar;
                }
                let (bound_arg, return_type) = match func {
                    AggFunc::CountStar => (None, LogicalType::Int64),
                    _ => {
                        if args.len() != 1 {
                            return Err(EngineError::BindError(format!(
                                "aggregate {name} expects exactly 1 argument, got {}",
                                args.len()
                            )));
                        }
                        if expr_contains_agg(&args[0]) {
                            return Err(EngineError::BindError(
                                "nested aggregate functions are not allowed".to_string(),
                            ));
                        }
                        let a = bind_expr_simple(&args[0], self.scope)?;
                        let at = a.data_type();
                        let ret = match func {
                            AggFunc::Count => LogicalType::Int64,
                            AggFunc::Sum => match at {
                                LogicalType::Decimal64 { scale, .. }
                                | LogicalType::Decimal128 { scale, .. } => {
                                    LogicalType::Decimal128 {
                                        precision: 38,
                                        scale,
                                    }
                                }
                                LogicalType::Int32 | LogicalType::Int64 => LogicalType::Int64,
                                LogicalType::Float64 => LogicalType::Float64,
                                LogicalType::Null => LogicalType::Null,
                                other => {
                                    return Err(EngineError::TypeError(format!(
                                        "SUM unsupported for type {other}"
                                    )));
                                }
                            },
                            AggFunc::Avg => {
                                if !at.is_numeric() && !matches!(at, LogicalType::Null) {
                                    return Err(EngineError::TypeError(format!(
                                        "AVG unsupported for type {at}"
                                    )));
                                }
                                LogicalType::Float64
                            }
                            AggFunc::Min | AggFunc::Max => at,
                            AggFunc::CountStar => unreachable!(),
                        };
                        (Some(a), ret)
                    }
                };

                let call = AggCall {
                    func,
                    arg: bound_arg,
                    return_type: return_type.clone(),
                };
                let display = call.display_name();
                let agg_idx = self.get_or_add_agg(call, display.clone());
                Ok(BoundExpr::ColumnRef {
                    index: num_groups_fixed + agg_idx,
                    name: display,
                    data_type: return_type,
                })
            }
            Expr::Ident(n) => Err(EngineError::BindError(format!(
                "column '{n}' must appear in GROUP BY clause or be used in an aggregate function"
            ))),
            Expr::QualifiedIdent { table, column } => Err(EngineError::BindError(format!(
                "column '{table}.{column}' must appear in GROUP BY clause or be used in an aggregate function"
            ))),
            Expr::IntegerLit(_)
            | Expr::DecimalLit(_)
            | Expr::StringLit(_)
            | Expr::BoolLit(_)
            | Expr::NullLit
            | Expr::DateLit(_)
            | Expr::IntervalLit { .. } => bind_expr_simple(expr, self.scope),
            Expr::UnaryOp { op, expr: inner } => {
                let b = self.rewrite_post_agg(inner, num_groups_fixed)?;
                bind_unary_op(*op, b)
            }
            Expr::BinaryOp { left, op, right } => {
                let l = self.rewrite_post_agg(left, num_groups_fixed)?;
                let r = self.rewrite_post_agg(right, num_groups_fixed)?;
                bind_binary_op(l, *op, r)
            }
            Expr::IsNull {
                expr: inner,
                negated,
            } => {
                let b = self.rewrite_post_agg(inner, num_groups_fixed)?;
                Ok(BoundExpr::IsNull {
                    expr: Box::new(b),
                    negated: *negated,
                })
            }
            Expr::Between {
                expr: x,
                low,
                high,
                negated,
            } => {
                let bx = self.rewrite_post_agg(x, num_groups_fixed)?;
                let blo = self.rewrite_post_agg(low, num_groups_fixed)?;
                let bhi = self.rewrite_post_agg(high, num_groups_fixed)?;
                let ge = bind_binary_op(bx.clone(), BinaryOp::GtEq, blo)?;
                let le = bind_binary_op(bx, BinaryOp::LtEq, bhi)?;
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
                expr: x,
                list,
                negated,
            } => {
                let bx = self.rewrite_post_agg(x, num_groups_fixed)?;
                let mut items = Vec::with_capacity(list.len());
                for item in list {
                    items.push(self.rewrite_post_agg(item, num_groups_fixed)?);
                }
                Ok(BoundExpr::InList {
                    expr: Box::new(bx),
                    list: items,
                    negated: *negated,
                })
            }
            Expr::Like {
                expr: x,
                pattern,
                negated,
            } => {
                let bx = self.rewrite_post_agg(x, num_groups_fixed)?;
                let bp = self.rewrite_post_agg(pattern, num_groups_fixed)?;
                Ok(BoundExpr::Like {
                    expr: Box::new(bx),
                    pattern: Box::new(bp),
                    negated: *negated,
                })
            }
            Expr::Cast {
                expr: inner,
                target_type,
            } => {
                let b = self.rewrite_post_agg(inner, num_groups_fixed)?;
                Ok(BoundExpr::Cast {
                    expr: Box::new(b),
                    target_type: target_type.clone(),
                })
            }
            Expr::Case {
                when_then,
                else_expr,
            } => {
                let mut branches = Vec::with_capacity(when_then.len());
                let mut result_type = LogicalType::Null;
                for (w, t) in when_then {
                    let bw = self.rewrite_post_agg(w, num_groups_fixed)?;
                    let bt = self.rewrite_post_agg(t, num_groups_fixed)?;
                    result_type = result_type.common_supertype(&bt.data_type())?;
                    branches.push((bw, bt));
                }
                let belse = match else_expr {
                    Some(e) => {
                        let be = self.rewrite_post_agg(e, num_groups_fixed)?;
                        result_type = result_type.common_supertype(&be.data_type())?;
                        Some(Box::new(be))
                    }
                    None => None,
                };
                Ok(BoundExpr::Case {
                    when_then: branches,
                    else_expr: belse,
                    data_type: result_type,
                })
            }
        }
    }
}

fn bind_aggregate_pipeline(
    stmt: &SelectStmt,
    input: LogicalPlan,
    scope: &Scope,
) -> Result<LogicalPlan> {
    let mut ctx = AggRewriteCtx::new(scope);

    // 1. Bind GROUP BY expressions (supports 1-based positional ordinal referencing SELECT list).
    for (gi, gexpr) in stmt.group_by.iter().enumerate() {
        let resolved_ast = match gexpr {
            Expr::IntegerLit(s) => {
                let pos = s.parse::<usize>().map_err(|_| {
                    EngineError::BindError(format!("invalid GROUP BY ordinal '{s}'"))
                })?;
                if pos == 0 || pos > stmt.projection.len() {
                    return Err(EngineError::BindError(format!(
                        "GROUP BY position {pos} out of range 1..={}",
                        stmt.projection.len()
                    )));
                }
                match &stmt.projection[pos - 1] {
                    SelectItem::Expr { expr, .. } => expr,
                    _ => {
                        return Err(EngineError::BindError(
                            "GROUP BY ordinal cannot reference wildcard".to_string(),
                        ));
                    }
                }
            }
            other => other,
        };
        let bound_g = bind_expr_simple(resolved_ast, scope)?;
        let name = default_expr_name(resolved_ast, gi);
        if ctx.find_group_index(&bound_g).is_none() {
            ctx.group_by.push(bound_g);
            ctx.group_names.push(name);
        }
    }
    let num_groups = ctx.group_by.len();

    // 2. Rewrite SELECT list over post-aggregate schema.
    let mut projections: Vec<(String, BoundExpr)> = Vec::new();
    let mut out_cols: Vec<ColumnDef> = Vec::new();
    let mut alias_map: Vec<(String, BoundExpr)> = Vec::new();

    for item in &stmt.projection {
        match item {
            SelectItem::Expr { expr, alias } => {
                let bound = ctx.rewrite_post_agg(expr, num_groups)?;
                let name = alias
                    .clone()
                    .unwrap_or_else(|| default_expr_name(expr, projections.len()));
                let ty = bound.data_type();
                alias_map.push((name.clone(), bound.clone()));
                projections.push((name.clone(), bound));
                out_cols.push(ColumnDef::new(name, ty, true));
            }
            _ => {
                return Err(EngineError::BindError(
                    "wildcard SELECT * with GROUP BY/aggregates is not supported".to_string(),
                ));
            }
        }
    }

    // 3. Rewrite HAVING clause.
    let having_bound = match &stmt.having {
        Some(h) => {
            let b = ctx.rewrite_post_agg(h, num_groups)?;
            if !matches!(b.data_type(), LogicalType::Boolean | LogicalType::Null) {
                return Err(EngineError::TypeError(format!(
                    "HAVING predicate must evaluate to BOOLEAN, got {}",
                    b.data_type()
                )));
            }
            Some(b)
        }
        None => None,
    };

    // 4. Rewrite ORDER BY over SELECT aliases first, then post-aggregate schema.
    let mut order_keys = Vec::with_capacity(stmt.order_by.len());
    for ob in &stmt.order_by {
        let proj_expr = if let Expr::Ident(name) = &ob.expr
            && let Some((pos, _)) = projections
                .iter()
                .enumerate()
                .find(|(_, (n, _))| n.eq_ignore_ascii_case(name))
        {
            BoundExpr::ColumnRef {
                index: pos,
                name: name.clone(),
                data_type: out_cols[pos].data_type.clone(),
            }
        } else {
            // Rewrite against post-agg schema, then append as a hidden projection column if needed.
            let post = ctx.rewrite_post_agg(&ob.expr, num_groups)?;
            if let Some((pos, _)) = projections.iter().enumerate().find(|(_, (_, e))| e == &post) {
                BoundExpr::ColumnRef {
                    index: pos,
                    name: out_cols[pos].name.clone(),
                    data_type: out_cols[pos].data_type.clone(),
                }
            } else {
                let hidden_idx = projections.len();
                let hidden_name = format!("__ord_{hidden_idx}");
                let ty = post.data_type();
                projections.push((hidden_name.clone(), post));
                out_cols.push(ColumnDef::new(hidden_name.clone(), ty.clone(), true));
                BoundExpr::ColumnRef {
                    index: hidden_idx,
                    name: hidden_name,
                    data_type: ty,
                }
            }
        };
        order_keys.push(SortKey {
            expr: proj_expr,
            asc: ob.asc,
            nulls_first: ob.nulls_first.unwrap_or(false),
        });
    }

    // Build post-aggregate schema: [group_by_0..G, agg_0..A]
    let mut agg_cols = Vec::with_capacity(num_groups + ctx.aggs.len());
    for (g, name) in ctx.group_by.iter().zip(ctx.group_names.iter()) {
        agg_cols.push(ColumnDef::new(name.clone(), g.data_type(), true));
    }
    for (a, name) in ctx.aggs.iter().zip(ctx.agg_names.iter()) {
        agg_cols.push(ColumnDef::new(name.clone(), a.return_type.clone(), true));
    }
    let agg_schema = Schema::new(agg_cols);

    let mut plan = LogicalPlan::Aggregate {
        group_by: ctx.group_by,
        aggs: ctx.aggs,
        schema: agg_schema,
        input: Box::new(input),
    };

    if let Some(having) = having_bound {
        plan = LogicalPlan::Filter {
            predicate: having,
            input: Box::new(plan),
        };
    }

    let visible_len = stmt.projection.len();
    let proj_schema = Schema::new(out_cols.clone());
    plan = LogicalPlan::Projection {
        exprs: projections,
        schema: proj_schema.clone(),
        input: Box::new(plan),
    };

    if stmt.distinct {
        let distinct_cols: Vec<BoundExpr> = (0..visible_len)
            .map(|i| BoundExpr::ColumnRef {
                index: i,
                name: out_cols[i].name.clone(),
                data_type: out_cols[i].data_type.clone(),
            })
            .collect();
        let vis_schema = Schema::new(out_cols[..visible_len].to_vec());
        plan = LogicalPlan::Aggregate {
            group_by: distinct_cols,
            aggs: Vec::new(),
            schema: vis_schema,
            input: Box::new(plan),
        };
    }

    if !order_keys.is_empty() {
        plan = LogicalPlan::Sort {
            order_by: order_keys,
            input: Box::new(plan),
        };
        if !stmt.distinct && proj_schema.len() > visible_len {
            let vis_schema = Schema::new(out_cols[..visible_len].to_vec());
            let strip: Vec<(String, BoundExpr)> = (0..visible_len)
                .map(|i| {
                    (
                        out_cols[i].name.clone(),
                        BoundExpr::ColumnRef {
                            index: i,
                            name: out_cols[i].name.clone(),
                            data_type: out_cols[i].data_type.clone(),
                        },
                    )
                })
                .collect();
            plan = LogicalPlan::Projection {
                exprs: strip,
                schema: vis_schema,
                input: Box::new(plan),
            };
        }
    }

    Ok(plan)
}

fn expr_contains_agg(expr: &Expr) -> bool {
    match expr {
        Expr::FunctionCall { name, args, .. } => {
            AggFunc::from_name(name).is_some() || args.iter().any(expr_contains_agg)
        }
        Expr::UnaryOp { expr, .. }
        | Expr::IsNull { expr, .. }
        | Expr::Cast { expr, .. } => expr_contains_agg(expr),
        Expr::BinaryOp { left, right, .. } => expr_contains_agg(left) || expr_contains_agg(right),
        Expr::Between {
            expr, low, high, ..
        } => expr_contains_agg(expr) || expr_contains_agg(low) || expr_contains_agg(high),
        Expr::InList { expr, list, .. } => {
            expr_contains_agg(expr) || list.iter().any(expr_contains_agg)
        }
        Expr::Like { expr, pattern, .. } => expr_contains_agg(expr) || expr_contains_agg(pattern),
        Expr::Case {
            when_then,
            else_expr,
        } => {
            when_then
                .iter()
                .any(|(w, t)| expr_contains_agg(w) || expr_contains_agg(t))
                || else_expr.as_deref().is_some_and(expr_contains_agg)
        }
        _ => false,
    }
}

fn default_expr_name(expr: &Expr, idx: usize) -> String {
    match expr {
        Expr::Ident(n) => n.clone(),
        Expr::QualifiedIdent { column, .. } => column.clone(),
        Expr::FunctionCall { name, wildcard, .. } => {
            if *wildcard {
                format!("{name}(*)")
            } else {
                format!("{name}_{idx}")
            }
        }
        _ => format!("col_{idx}"),
    }
}

fn bind_expr_simple(expr: &Expr, scope: &Scope) -> Result<BoundExpr> {
    match expr {
        Expr::Ident(name) => scope.resolve_unqualified(name),
        Expr::QualifiedIdent { table, column } => scope.resolve_qualified(table, column),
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
            let inner = bind_expr_simple(expr, scope)?;
            bind_unary_op(*op, inner)
        }
        Expr::BinaryOp { left, op, right } => {
            let l = bind_expr_simple(left, scope)?;
            let r = bind_expr_simple(right, scope)?;
            bind_binary_op(l, *op, r)
        }
        Expr::IsNull { expr, negated } => {
            let inner = bind_expr_simple(expr, scope)?;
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
            let x = bind_expr_simple(expr, scope)?;
            let lo = bind_expr_simple(low, scope)?;
            let hi = bind_expr_simple(high, scope)?;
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
            let x = bind_expr_simple(expr, scope)?;
            let mut items = Vec::with_capacity(list.len());
            for item in list {
                items.push(bind_expr_simple(item, scope)?);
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
            let x = bind_expr_simple(expr, scope)?;
            let p = bind_expr_simple(pattern, scope)?;
            Ok(BoundExpr::Like {
                expr: Box::new(x),
                pattern: Box::new(p),
                negated: *negated,
            })
        }
        Expr::Cast { expr, target_type } => {
            let inner = bind_expr_simple(expr, scope)?;
            Ok(BoundExpr::Cast {
                expr: Box::new(inner),
                target_type: target_type.clone(),
            })
        }
        Expr::Case {
            when_then,
            else_expr,
        } => {
            let mut branches = Vec::with_capacity(when_then.len());
            let mut result_type = LogicalType::Null;
            for (w, t) in when_then {
                let bw = bind_expr_simple(w, scope)?;
                if !matches!(bw.data_type(), LogicalType::Boolean | LogicalType::Null) {
                    return Err(EngineError::TypeError(format!(
                        "CASE WHEN condition must be BOOLEAN, got {}",
                        bw.data_type()
                    )));
                }
                let bt = bind_expr_simple(t, scope)?;
                result_type = result_type.common_supertype(&bt.data_type())?;
                branches.push((bw, bt));
            }
            let belse = match else_expr {
                Some(e) => {
                    let be = bind_expr_simple(e, scope)?;
                    result_type = result_type.common_supertype(&be.data_type())?;
                    Some(Box::new(be))
                }
                None => None,
            };
            Ok(BoundExpr::Case {
                when_then: branches,
                else_expr: belse,
                data_type: result_type,
            })
        }
        Expr::FunctionCall { name, .. } => Err(EngineError::BindError(format!(
            "aggregate/function '{name}(...)' is not allowed in this clause"
        ))),
    }
}

fn bind_unary_op(op: UnaryOp, inner: BoundExpr) -> Result<BoundExpr> {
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
            if !inner_ty.is_numeric()
                && !matches!(inner_ty, LogicalType::Null | LogicalType::Interval)
            {
                return Err(EngineError::TypeError(format!(
                    "unary arithmetic requires numeric type, got {inner_ty}"
                )));
            }
            inner_ty
        }
    };
    Ok(BoundExpr::UnaryOp {
        op,
        expr: Box::new(inner),
        data_type,
    })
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
            if matches!(op, BinaryOp::Mul) {
                match (&lt, &rt) {
                    (
                        LogicalType::Decimal64 {
                            precision: p1,
                            scale: s1,
                        },
                        LogicalType::Decimal64 {
                            precision: p2,
                            scale: s2,
                        },
                    ) => {
                        let scale = s1.saturating_add(*s2).min(18);
                        let raw_p = p1.saturating_add(*p2);
                        let data_type = if raw_p > 18 {
                            LogicalType::Decimal128 {
                                precision: raw_p.max(scale).min(38),
                                scale,
                            }
                        } else {
                            LogicalType::Decimal64 {
                                precision: raw_p.max(scale).min(18),
                                scale,
                            }
                        };
                        return Ok(BoundExpr::BinaryOp {
                            left: Box::new(left),
                            op,
                            right: Box::new(right),
                            data_type,
                        });
                    }
                    (
                        LogicalType::Decimal128 {
                            precision: p1,
                            scale: s1,
                        },
                        LogicalType::Decimal64 {
                            precision: p2,
                            scale: s2,
                        },
                    )
                    | (
                        LogicalType::Decimal64 {
                            precision: p2,
                            scale: s2,
                        },
                        LogicalType::Decimal128 {
                            precision: p1,
                            scale: s1,
                        },
                    ) => {
                        let scale = s1.saturating_add(*s2).min(18);
                        let precision = p1.saturating_add(*p2).max(scale).min(38);
                        return Ok(BoundExpr::BinaryOp {
                            left: Box::new(left),
                            op,
                            right: Box::new(right),
                            data_type: LogicalType::Decimal128 { precision, scale },
                        });
                    }
                    (
                        LogicalType::Decimal64 { precision, scale },
                        LogicalType::Int32 | LogicalType::Int64,
                    )
                    | (
                        LogicalType::Int32 | LogicalType::Int64,
                        LogicalType::Decimal64 { precision, scale },
                    ) => {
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
                    (
                        LogicalType::Decimal128 { precision, scale },
                        LogicalType::Int32 | LogicalType::Int64,
                    )
                    | (
                        LogicalType::Int32 | LogicalType::Int64,
                        LogicalType::Decimal128 { precision, scale },
                    ) => {
                        return Ok(BoundExpr::BinaryOp {
                            left: Box::new(left),
                            op,
                            right: Box::new(right),
                            data_type: LogicalType::Decimal128 {
                                precision: (*precision).max(38).min(38),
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
