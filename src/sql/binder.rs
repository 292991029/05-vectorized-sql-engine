use crate::error::{EngineError, Result};
use crate::planner::logical_plan::{BuildSide, LogicalPlan};
use crate::sql::ast::{
    BinaryOp, Expr, IntervalUnit, JoinType, SelectItem, SelectStmt, TableFactor, UnaryOp,
    WindowSpec,
};
use crate::sql::catalog::Catalog;
use crate::storage::{ColumnDef, Schema};
use crate::types::{IntervalValue, LogicalType, ScalarValue, parse_date32, parse_decimal_str};
use std::collections::HashMap;

/// Supported SQL aggregate functions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AggFunc {
    CountStar,
    Count,
    CountDistinct,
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
            Self::CountDistinct => "COUNT DISTINCT",
            Self::Sum => "SUM",
            Self::Avg => "AVG",
            Self::Min => "MIN",
            Self::Max => "MAX",
        }
    }
}

/// Supported SQL scalar functions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScalarFunc {
    Coalesce,
    Round,
    Substring,
    Lower,
    Upper,
    ExtractYear,
    ExtractMonth,
    ExtractDay,
    Trim,
    Length,
    Replace,
}

impl ScalarFunc {
    pub fn from_name(name: &str) -> Option<Self> {
        match name.to_ascii_uppercase().as_str() {
            "COALESCE" => Some(Self::Coalesce),
            "ROUND" => Some(Self::Round),
            "SUBSTRING" | "SUBSTR" => Some(Self::Substring),
            "LOWER" => Some(Self::Lower),
            "UPPER" => Some(Self::Upper),
            "EXTRACT_YEAR" => Some(Self::ExtractYear),
            "EXTRACT_MONTH" => Some(Self::ExtractMonth),
            "EXTRACT_DAY" => Some(Self::ExtractDay),
            "TRIM" => Some(Self::Trim),
            "LENGTH" | "CHAR_LENGTH" => Some(Self::Length),
            "REPLACE" => Some(Self::Replace),
            _ => None,
        }
    }

    pub fn display_name(self) -> &'static str {
        match self {
            Self::Coalesce => "COALESCE",
            Self::Round => "ROUND",
            Self::Substring => "SUBSTRING",
            Self::Lower => "LOWER",
            Self::Upper => "UPPER",
            Self::ExtractYear => "EXTRACT_YEAR",
            Self::ExtractMonth => "EXTRACT_MONTH",
            Self::ExtractDay => "EXTRACT_DAY",
            Self::Trim => "TRIM",
            Self::Length => "LENGTH",
            Self::Replace => "REPLACE",
        }
    }
}

/// Supported SQL window functions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WindowFunc {
    RowNumber,
    Rank,
    DenseRank,
    Sum,
    CountStar,
    Count,
}

impl WindowFunc {
    pub fn from_name(name: &str) -> Option<Self> {
        match name.to_ascii_uppercase().as_str() {
            "ROW_NUMBER" => Some(Self::RowNumber),
            "RANK" => Some(Self::Rank),
            "DENSE_RANK" => Some(Self::DenseRank),
            "SUM" => Some(Self::Sum),
            "COUNT" => Some(Self::Count),
            _ => None,
        }
    }

    pub fn display_name(self) -> &'static str {
        match self {
            Self::RowNumber => "ROW_NUMBER",
            Self::Rank => "RANK",
            Self::DenseRank => "DENSE_RANK",
            Self::Sum => "SUM",
            Self::CountStar => "COUNT(*)",
            Self::Count => "COUNT",
        }
    }
}

/// Bound window function call placed in `LogicalPlan::Window`.
#[derive(Debug, Clone, PartialEq)]
pub struct WindowCall {
    pub func: WindowFunc,
    pub arg: Option<BoundExpr>,
    pub partition_by: Vec<BoundExpr>,
    pub order_by: Vec<SortKey>,
    pub return_type: LogicalType,
}

impl WindowCall {
    pub fn display_name(&self) -> String {
        format!("{}() OVER", self.func.display_name())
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
    ScalarFunc {
        func: ScalarFunc,
        args: Vec<BoundExpr>,
        data_type: LogicalType,
    },
}

impl BoundExpr {
    pub fn data_type(&self) -> LogicalType {
        match self {
            BoundExpr::ColumnRef { data_type, .. }
            | BoundExpr::UnaryOp { data_type, .. }
            | BoundExpr::BinaryOp { data_type, .. }
            | BoundExpr::Case { data_type, .. }
            | BoundExpr::ScalarFunc { data_type, .. } => data_type.clone(),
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
            BoundExpr::ScalarFunc {
                func,
                args,
                data_type,
            } => BoundExpr::ScalarFunc {
                func: *func,
                args: args.iter().map(|a| a.shift_columns(offset)).collect(),
                data_type: data_type.clone(),
            },
        }
    }
}

#[derive(Debug, Clone)]
struct ScopeColumn {
    table_qualifier: String,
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
    fn from_schema(_table_raw_name: &str, qualifier: &str, schema: &Schema) -> Self {
        let columns = schema
            .columns
            .iter()
            .enumerate()
            .map(|(i, c)| ScopeColumn {
                table_qualifier: qualifier.to_string(),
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
                c.table_qualifier.eq_ignore_ascii_case(table)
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
    bind_select_with_ctes(stmt, catalog, &HashMap::new())
}

fn bind_select_with_ctes(
    stmt: &SelectStmt,
    catalog: &Catalog,
    parent_ctes: &HashMap<String, LogicalPlan>,
) -> Result<LogicalPlan> {
    let mut ctes = parent_ctes.clone();
    for cte in &stmt.ctes {
        let cte_plan = bind_select_with_ctes(&cte.query, catalog, &ctes)?;
        ctes.insert(cte.name.to_ascii_lowercase(), cte_plan);
    }

    // 1. Bind FROM clause (or single-row EmptyRelation when FROM is omitted).
    let (mut plan, current_scope) = if stmt.from.is_empty() {
        (
            LogicalPlan::EmptyRelation {
                schema: Schema::new(Vec::new()),
            },
            Scope {
                columns: Vec::new(),
            },
        )
    } else {
        let (p0, s0) = bind_table_factor(&stmt.from[0], catalog, &ctes)?;
        let mut p = p0;
        let mut sc = s0;
        for factor in &stmt.from[1..] {
            let (r_plan, r_scope) = bind_table_factor(factor, catalog, &ctes)?;
            let merged_scope = sc.merge(&r_scope);
            let merged_schema = merged_scope.to_schema();
            p = LogicalPlan::Join {
                join_type: JoinType::Cross,
                on: Vec::new(),
                residual: None,
                build_side: BuildSide::Left,
                schema: merged_schema,
                left: Box::new(p),
                right: Box::new(r_plan),
            };
            sc = merged_scope;
        }
        (p, sc)
    };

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

fn bind_table_factor(
    factor: &TableFactor,
    catalog: &Catalog,
    ctes: &HashMap<String, LogicalPlan>,
) -> Result<(LogicalPlan, Scope)> {
    match factor {
        TableFactor::Table {
            name,
            alias,
            is_file_path,
        } => {
            if !*is_file_path
                && let Some(cte_plan) = ctes.get(&name.to_ascii_lowercase())
            {
                let qualifier = alias.as_deref().unwrap_or(name);
                let scope = Scope::from_schema(name, qualifier, cte_plan.schema());
                return Ok((cte_plan.clone(), scope));
            }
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
            let sub_plan = bind_select_with_ctes(query, catalog, ctes)?;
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
            let (l_plan, l_scope) = bind_table_factor(left, catalog, ctes)?;
            let (r_plan, r_scope) = bind_table_factor(right, catalog, ctes)?;

            if *join_type == JoinType::Right {
                // Normalize `A RIGHT JOIN B ON cond` -> `B LEFT JOIN A ON cond`.
                // Bind ON in the executor's B ++ A order. The left table is
                // null-extended when a row from the right table has no match.
                let mut l_scope = l_scope;
                for col in &mut l_scope.columns {
                    col.nullable = true;
                }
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
                // Restore the SQL-visible A ++ B order, including for subqueries
                // and later joins. Use positional references even for duplicate names.
                let (b, a) = swapped_scope.columns.split_at(r_scope.columns.len());
                let exprs = a
                    .iter()
                    .chain(b)
                    .map(|col| {
                        (
                            col.col_name.clone(),
                            BoundExpr::ColumnRef {
                                index: col.index,
                                name: col.col_name.clone(),
                                data_type: col.data_type.clone(),
                            },
                        )
                    })
                    .collect();
                let output = l_scope.merge(&r_scope);
                let projected = LogicalPlan::Projection {
                    exprs,
                    schema: output.to_schema(),
                    input: Box::new(plan),
                };
                Ok((projected, output))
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

/// Resolve aliases and projected expressions before adding a hidden sort column.
/// DISTINCT retains only the visible projection, so a hidden key cannot survive it.
fn bind_order_keys(
    stmt: &SelectStmt,
    projections: &mut Vec<(String, BoundExpr)>,
    columns: &mut Vec<ColumnDef>,
    mut bind: impl FnMut(&Expr) -> Result<BoundExpr>,
) -> Result<Vec<SortKey>> {
    let visible_len = columns.len();
    let mut keys = Vec::with_capacity(stmt.order_by.len());
    for order in &stmt.order_by {
        let ordinal = match &order.expr {
            Expr::IntegerLit(s) => {
                let pos = s.parse::<usize>().map_err(|_| {
                    EngineError::BindError(format!("invalid ORDER BY ordinal '{s}'"))
                })?;
                if pos == 0 || pos > visible_len {
                    return Err(EngineError::BindError(format!(
                        "ORDER BY position {pos} out of range 1..={visible_len}"
                    )));
                }
                Some(pos - 1)
            }
            _ => None,
        };
        let alias = if ordinal.is_none() {
            match &order.expr {
                Expr::Ident(name) => columns[..visible_len]
                    .iter()
                    .position(|col| col.name.eq_ignore_ascii_case(name)),
                _ => None,
            }
        } else {
            None
        };
        let index = if let Some(index) = ordinal.or(alias) {
            index
        } else {
            let bound = bind(&order.expr)?;
            if let Some(index) = projections.iter().position(|(_, expr)| *expr == bound) {
                index
            } else if stmt.distinct {
                return Err(EngineError::BindError(
                    "SELECT DISTINCT requires ORDER BY expressions to appear in the select list"
                        .to_string(),
                ));
            } else {
                let index = projections.len();
                let name = format!("__ord_{index}");
                columns.push(ColumnDef::new(name.clone(), bound.data_type(), true));
                projections.push((name, bound));
                index
            }
        };
        keys.push(SortKey {
            expr: BoundExpr::ColumnRef {
                index,
                name: columns[index].name.clone(),
                data_type: columns[index].data_type.clone(),
            },
            asc: order.asc,
            nulls_first: order.nulls_first.unwrap_or(false),
        });
    }
    Ok(keys)
}

fn bind_plain_pipeline(
    stmt: &SelectStmt,
    input: LogicalPlan,
    scope: &Scope,
) -> Result<LogicalPlan> {
    let mut projections: Vec<(String, BoundExpr)> = Vec::new();
    let mut out_cols: Vec<ColumnDef> = Vec::new();
    let mut windows: Vec<WindowCall> = Vec::new();

    for item in &stmt.projection {
        match item {
            SelectItem::Wildcard => {
                for c in &scope.columns {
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
                }
            }
            SelectItem::QualifiedWildcard(q) => {
                let matched: Vec<&ScopeColumn> = scope
                    .columns
                    .iter()
                    .filter(|c| c.table_qualifier.eq_ignore_ascii_case(q))
                    .collect();
                if matched.is_empty() {
                    return Err(EngineError::BindError(format!(
                        "unknown table qualifier '{q}'"
                    )));
                }
                for c in matched {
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
                }
            }
            SelectItem::Expr { expr, alias } => {
                let bound = bind_expr_with_windows(expr, &mut windows, scope.columns.len(), |e| {
                    bind_expr_simple(e, scope)
                })?;
                let name = alias
                    .clone()
                    .unwrap_or_else(|| default_expr_name(expr, projections.len()));
                let ty = bound.data_type();
                projections.push((name.clone(), bound));
                out_cols.push(ColumnDef::new(name, ty, true));
            }
        }
    }

    let visible_len = projections.len();
    let visible_schema = Schema::new(out_cols.clone());

    let order_keys = bind_order_keys(stmt, &mut projections, &mut out_cols, |expr| {
        bind_expr_with_windows(expr, &mut windows, scope.columns.len(), |e| {
            bind_expr_simple(e, scope)
        })
    })?;
    let mut plan = if !windows.is_empty() {
        let mut win_cols = input.schema().columns.clone();
        for (i, w) in windows.iter().enumerate() {
            win_cols.push(ColumnDef::new(
                format!("__win_{i}"),
                w.return_type.clone(),
                true,
            ));
        }
        LogicalPlan::Window {
            exprs: windows,
            schema: Schema::new(win_cols),
            input: Box::new(input),
        }
    } else {
        input
    };
    let proj_schema = Schema::new(out_cols);
    plan = LogicalPlan::Projection {
        exprs: projections,
        schema: proj_schema.clone(),
        input: Box::new(plan),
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
                if let Some(sfunc) = ScalarFunc::from_name(name) {
                    if *wildcard || *distinct {
                        return Err(EngineError::BindError(format!(
                            "scalar function '{name}' does not support * or DISTINCT"
                        )));
                    }
                    let mut bound_args = Vec::with_capacity(args.len());
                    for a in args {
                        bound_args.push(self.rewrite_post_agg(a, num_groups_fixed)?);
                    }
                    return bind_scalar_func(sfunc, bound_args);
                }
                let Some(mut func) = AggFunc::from_name(name) else {
                    return Err(EngineError::BindError(format!(
                        "unsupported function '{name}(...)'"
                    )));
                };
                if *distinct {
                    if func != AggFunc::Count || *wildcard || args.len() != 1 {
                        return Err(EngineError::BindError(format!(
                            "DISTINCT is only supported for COUNT(DISTINCT expr), got '{name}'"
                        )));
                    }
                    func = AggFunc::CountDistinct;
                } else if func == AggFunc::Count && *wildcard {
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
                            AggFunc::Count | AggFunc::CountDistinct => LogicalType::Int64,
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
            Expr::WindowCall { name, .. } => Err(EngineError::BindError(format!(
                "window function '{name}(...) OVER' is not allowed in this clause"
            ))),
            Expr::Ident(n) => Err(EngineError::BindError(format!(
                "column '{n}' must appear in GROUP BY clause or be used in an aggregate function"
            ))),
            Expr::QualifiedIdent { table, column } => Err(EngineError::BindError(format!(
                "column '{table}.{column}' must appear in GROUP BY clause or be used in an aggregate function"
            ))),
            Expr::IntegerLit(_)
            | Expr::DecimalLit(_)
            | Expr::FloatLit(_)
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
                    if !matches!(bw.data_type(), LogicalType::Boolean | LogicalType::Null) {
                        return Err(EngineError::TypeError(format!(
                            "CASE WHEN condition must be BOOLEAN, got {}",
                            bw.data_type()
                        )));
                    }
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

    // 2. Rewrite SELECT list over post-aggregate schema (extracting any Window calls).
    let mut projections: Vec<(String, BoundExpr)> = Vec::new();
    let mut out_cols: Vec<ColumnDef> = Vec::new();
    let mut windows: Vec<WindowCall> = Vec::new();

    for item in &stmt.projection {
        match item {
            SelectItem::Expr { expr, alias } => {
                let bound = bind_post_agg_expr_or_window(
                    expr,
                    &mut ctx,
                    num_groups,
                    &mut windows,
                )?;
                let name = alias
                    .clone()
                    .unwrap_or_else(|| default_expr_name(expr, projections.len()));
                let ty = bound.data_type();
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
    let mut order_keys = bind_order_keys(stmt, &mut projections, &mut out_cols, |expr| {
        bind_post_agg_expr_or_window(expr, &mut ctx, num_groups, &mut windows)
    })?;

    // Remap window placeholders now that final `ctx.aggs.len()` is known.
    let num_agg_out = num_groups + ctx.aggs.len();
    for (_, pe) in &mut projections {
        remap_window_placeholders(pe, num_agg_out);
    }
    for ok in &mut order_keys {
        remap_window_placeholders(&mut ok.expr, num_agg_out);
    }
    for (oc, (_, pe)) in out_cols.iter_mut().zip(projections.iter()) {
        oc.data_type = pe.data_type();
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
        schema: agg_schema.clone(),
        input: Box::new(input),
    };

    if let Some(having) = having_bound {
        plan = LogicalPlan::Filter {
            predicate: having,
            input: Box::new(plan),
        };
    }

    if !windows.is_empty() {
        let mut win_cols = agg_schema.columns;
        for (i, w) in windows.iter().enumerate() {
            win_cols.push(ColumnDef::new(
                format!("__win_{i}"),
                w.return_type.clone(),
                true,
            ));
        }
        plan = LogicalPlan::Window {
            exprs: windows,
            schema: Schema::new(win_cols),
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
        Expr::WindowCall { args, over, .. } => {
            args.iter().any(expr_contains_agg)
                || over.partition_by.iter().any(expr_contains_agg)
                || over.order_by.iter().any(|o| expr_contains_agg(&o.expr))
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
        Expr::WindowCall { name, .. } => format!("{name}_{idx}"),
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
        Expr::FloatLit(s) => {
            let v = s
                .parse::<f64>()
                .map_err(|_| EngineError::TypeError(format!("invalid float literal '{s}'")))?;
            Ok(BoundExpr::Literal(ScalarValue::Float64(v)))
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
        Expr::FunctionCall {
            name,
            args,
            wildcard,
            distinct,
        } => {
            if let Some(sfunc) = ScalarFunc::from_name(name) {
                if *wildcard || *distinct {
                    return Err(EngineError::BindError(format!(
                        "scalar function '{name}' does not support * or DISTINCT"
                    )));
                }
                let mut bound_args = Vec::with_capacity(args.len());
                for a in args {
                    bound_args.push(bind_expr_simple(a, scope)?);
                }
                bind_scalar_func(sfunc, bound_args)
            } else {
                Err(EngineError::BindError(format!(
                    "aggregate/function '{name}(...)' is not allowed in this clause"
                )))
            }
        }
        Expr::WindowCall { name, .. } => Err(EngineError::BindError(format!(
            "window function '{name}(...) OVER' is not allowed in this clause"
        ))),
    }
}

fn bind_scalar_func(func: ScalarFunc, mut args: Vec<BoundExpr>) -> Result<BoundExpr> {
    let data_type = match func {
        ScalarFunc::Coalesce => {
            if args.is_empty() {
                return Err(EngineError::BindError(
                    "COALESCE expects at least 1 argument".to_string(),
                ));
            }
            let mut ty = LogicalType::Null;
            for a in &args {
                ty = ty.common_supertype(&a.data_type())?;
            }
            args = args.into_iter().map(|a| maybe_cast(a, &ty)).collect();
            ty
        }
        ScalarFunc::Round => {
            if args.is_empty() || args.len() > 2 {
                return Err(EngineError::BindError(format!(
                    "ROUND expects 1 or 2 arguments, got {}",
                    args.len()
                )));
            }
            if args.len() == 2
                && !matches!(
                    args[1].data_type(),
                    LogicalType::Int32 | LogicalType::Int64 | LogicalType::Null
                )
            {
                return Err(EngineError::TypeError(format!(
                    "ROUND precision must be an integer, got {}",
                    args[1].data_type()
                )));
            }
            match args[0].data_type() {
                LogicalType::Decimal64 { precision, scale } => {
                    LogicalType::Decimal64 { precision, scale }
                }
                LogicalType::Decimal128 { precision, scale } => {
                    LogicalType::Decimal128 { precision, scale }
                }
                LogicalType::Float64 | LogicalType::Int32 | LogicalType::Int64 => {
                    LogicalType::Float64
                }
                LogicalType::Null => LogicalType::Null,
                other => {
                    return Err(EngineError::TypeError(format!(
                        "ROUND unsupported for type {other}"
                    )));
                }
            }
        }
        ScalarFunc::Substring => {
            if args.len() != 2 && args.len() != 3 {
                return Err(EngineError::BindError(format!(
                    "SUBSTRING expects 2 or 3 arguments, got {}",
                    args.len()
                )));
            }
            if !matches!(args[0].data_type(), LogicalType::Utf8 | LogicalType::Null) {
                return Err(EngineError::TypeError(format!(
                    "SUBSTRING expects VARCHAR, got {}",
                    args[0].data_type()
                )));
            }
            LogicalType::Utf8
        }
        ScalarFunc::Lower | ScalarFunc::Upper => {
            if args.len() != 1 {
                return Err(EngineError::BindError(format!(
                    "{} expects exactly 1 argument, got {}",
                    func.display_name(),
                    args.len()
                )));
            }
            if !matches!(args[0].data_type(), LogicalType::Utf8 | LogicalType::Null) {
                return Err(EngineError::TypeError(format!(
                    "{} expects VARCHAR, got {}",
                    func.display_name(),
                    args[0].data_type()
                )));
            }
            LogicalType::Utf8
        }
        ScalarFunc::ExtractYear | ScalarFunc::ExtractMonth | ScalarFunc::ExtractDay => {
            if args.len() != 1 {
                return Err(EngineError::BindError(format!(
                    "{} expects exactly 1 argument, got {}",
                    func.display_name(),
                    args.len()
                )));
            }
            if !matches!(args[0].data_type(), LogicalType::Date32 | LogicalType::Null) {
                return Err(EngineError::TypeError(format!(
                    "EXTRACT expects DATE, got {}",
                    args[0].data_type()
                )));
            }
            LogicalType::Int64
        }
        ScalarFunc::Trim => {
            if args.len() != 1 {
                return Err(EngineError::BindError(format!(
                    "TRIM expects exactly 1 argument, got {}",
                    args.len()
                )));
            }
            if !matches!(args[0].data_type(), LogicalType::Utf8 | LogicalType::Null) {
                return Err(EngineError::TypeError(format!(
                    "TRIM expects VARCHAR, got {}",
                    args[0].data_type()
                )));
            }
            LogicalType::Utf8
        }
        ScalarFunc::Length => {
            if args.len() != 1 {
                return Err(EngineError::BindError(format!(
                    "LENGTH expects exactly 1 argument, got {}",
                    args.len()
                )));
            }
            if !matches!(args[0].data_type(), LogicalType::Utf8 | LogicalType::Null) {
                return Err(EngineError::TypeError(format!(
                    "LENGTH expects VARCHAR, got {}",
                    args[0].data_type()
                )));
            }
            LogicalType::Int64
        }
        ScalarFunc::Replace => {
            if args.len() != 3 {
                return Err(EngineError::BindError(format!(
                    "REPLACE expects exactly 3 arguments, got {}",
                    args.len()
                )));
            }
            for a in &args {
                if !matches!(a.data_type(), LogicalType::Utf8 | LogicalType::Null) {
                    return Err(EngineError::TypeError(format!(
                        "REPLACE expects VARCHAR arguments, got {}",
                        a.data_type()
                    )));
                }
            }
            LogicalType::Utf8
        }
    };
    Ok(BoundExpr::ScalarFunc {
        func,
        args,
        data_type,
    })
}

fn bind_window_call(
    name: &str,
    args: &[Expr],
    wildcard: bool,
    over: &WindowSpec,
    mut bind_sub: impl FnMut(&Expr) -> Result<BoundExpr>,
) -> Result<WindowCall> {
    let Some(mut func) = WindowFunc::from_name(name) else {
        return Err(EngineError::BindError(format!(
            "unsupported window function '{name}(...)'"
        )));
    };
    if func == WindowFunc::Count && wildcard {
        func = WindowFunc::CountStar;
    }
    let (arg, return_type) = match func {
        WindowFunc::RowNumber | WindowFunc::Rank | WindowFunc::DenseRank => {
            if !args.is_empty() || wildcard {
                return Err(EngineError::BindError(format!(
                    "{name}() takes no arguments"
                )));
            }
            (None, LogicalType::Int64)
        }
        WindowFunc::CountStar => (None, LogicalType::Int64),
        WindowFunc::Count => {
            if args.len() != 1 {
                return Err(EngineError::BindError(format!(
                    "COUNT window function expects 1 argument, got {}",
                    args.len()
                )));
            }
            (Some(bind_sub(&args[0])?), LogicalType::Int64)
        }
        WindowFunc::Sum => {
            if args.len() != 1 {
                return Err(EngineError::BindError(format!(
                    "SUM window function expects 1 argument, got {}",
                    args.len()
                )));
            }
            let a = bind_sub(&args[0])?;
            let ret = match a.data_type() {
                LogicalType::Decimal64 { scale, .. } | LogicalType::Decimal128 { scale, .. } => {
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
                        "SUM window unsupported for type {other}"
                    )));
                }
            };
            (Some(a), ret)
        }
    };

    let mut partition_by = Vec::with_capacity(over.partition_by.len());
    for p in &over.partition_by {
        partition_by.push(bind_sub(p)?);
    }
    let mut order_by = Vec::with_capacity(over.order_by.len());
    for o in &over.order_by {
        order_by.push(SortKey {
            expr: bind_sub(&o.expr)?,
            asc: o.asc,
            nulls_first: o.nulls_first.unwrap_or(false),
        });
    }
    Ok(WindowCall {
        func,
        arg,
        partition_by,
        order_by,
        return_type,
    })
}

fn bind_expr_with_windows(
    expr: &Expr,
    windows: &mut Vec<WindowCall>,
    base_cols: usize,
    mut bind_sub: impl FnMut(&Expr) -> Result<BoundExpr>,
) -> Result<BoundExpr> {
    fn inner(
        expr: &Expr,
        windows: &mut Vec<WindowCall>,
        base_cols: usize,
        bind_sub: &mut impl FnMut(&Expr) -> Result<BoundExpr>,
    ) -> Result<BoundExpr> {
        match expr {
            Expr::WindowCall {
                name,
                args,
                wildcard,
                over,
            } => {
                let wc = bind_window_call(name, args, *wildcard, over, &mut *bind_sub)?;
                let idx = base_cols + windows.len();
                let ty = wc.return_type.clone();
                let col_name = format!("__win_{}", windows.len());
                windows.push(wc);
                Ok(BoundExpr::ColumnRef {
                    index: idx,
                    name: col_name,
                    data_type: ty,
                })
            }
            Expr::UnaryOp { op, expr: sub } => {
                let b = inner(sub, windows, base_cols, bind_sub)?;
                bind_unary_op(*op, b)
            }
            Expr::BinaryOp { left, op, right } => {
                let l = inner(left, windows, base_cols, bind_sub)?;
                let r = inner(right, windows, base_cols, bind_sub)?;
                bind_binary_op(l, *op, r)
            }
            Expr::Cast {
                expr: sub,
                target_type,
            } => {
                let b = inner(sub, windows, base_cols, bind_sub)?;
                Ok(BoundExpr::Cast {
                    expr: Box::new(b),
                    target_type: target_type.clone(),
                })
            }
            Expr::IsNull {
                expr: sub,
                negated,
            } => {
                let b = inner(sub, windows, base_cols, bind_sub)?;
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
                let bx = inner(x, windows, base_cols, bind_sub)?;
                let blo = inner(low, windows, base_cols, bind_sub)?;
                let bhi = inner(high, windows, base_cols, bind_sub)?;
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
                let bx = inner(x, windows, base_cols, bind_sub)?;
                let mut items = Vec::with_capacity(list.len());
                for item in list {
                    items.push(inner(item, windows, base_cols, bind_sub)?);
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
                let bx = inner(x, windows, base_cols, bind_sub)?;
                let bp = inner(pattern, windows, base_cols, bind_sub)?;
                Ok(BoundExpr::Like {
                    expr: Box::new(bx),
                    pattern: Box::new(bp),
                    negated: *negated,
                })
            }
            Expr::Case {
                when_then,
                else_expr,
            } => {
                let mut branches = Vec::with_capacity(when_then.len());
                let mut result_type = LogicalType::Null;
                for (w, t) in when_then {
                    let bw = inner(w, windows, base_cols, bind_sub)?;
                    if !matches!(bw.data_type(), LogicalType::Boolean | LogicalType::Null) {
                        return Err(EngineError::TypeError(format!(
                            "CASE WHEN condition must be BOOLEAN, got {}",
                            bw.data_type()
                        )));
                    }
                    let bt = inner(t, windows, base_cols, bind_sub)?;
                    result_type = result_type.common_supertype(&bt.data_type())?;
                    branches.push((bw, bt));
                }
                let belse = match else_expr {
                    Some(e) => {
                        let be = inner(e, windows, base_cols, bind_sub)?;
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
            Expr::FunctionCall {
                name,
                args,
                wildcard,
                distinct,
            } => {
                if let Some(sfunc) = ScalarFunc::from_name(name)
                    && !*wildcard
                    && !*distinct
                {
                    let mut bargs = Vec::with_capacity(args.len());
                    for a in args {
                        bargs.push(inner(a, windows, base_cols, bind_sub)?);
                    }
                    bind_scalar_func(sfunc, bargs)
                } else {
                    bind_sub(expr)
                }
            }
            _ => bind_sub(expr),
        }
    }
    inner(expr, windows, base_cols, &mut bind_sub)
}

const WIN_PLACEHOLDER_BASE: usize = 1_000_000;

fn bind_post_agg_expr_or_window(
    expr: &Expr,
    ctx: &mut AggRewriteCtx<'_>,
    num_groups: usize,
    windows: &mut Vec<WindowCall>,
) -> Result<BoundExpr> {
    if let Ok(candidate) = bind_expr_simple(expr, ctx.scope)
        && let Some(g_idx) = ctx.find_group_index(&candidate)
    {
        return Ok(BoundExpr::ColumnRef {
            index: g_idx,
            name: ctx.group_names[g_idx].clone(),
            data_type: ctx.group_by[g_idx].data_type(),
        });
    }
    match expr {
        Expr::WindowCall {
            name,
            args,
            wildcard,
            over,
        } => {
            let wc = bind_window_call(name, args, *wildcard, over, |e| {
                ctx.rewrite_post_agg(e, num_groups)
            })?;
            let wi = windows.len();
            let ty = wc.return_type.clone();
            windows.push(wc);
            Ok(BoundExpr::ColumnRef {
                index: WIN_PLACEHOLDER_BASE + wi,
                name: format!("__win_{wi}"),
                data_type: ty,
            })
        }
        Expr::BinaryOp { left, op, right } => {
            let l = bind_post_agg_expr_or_window(left, ctx, num_groups, windows)?;
            let r = bind_post_agg_expr_or_window(right, ctx, num_groups, windows)?;
            bind_binary_op(l, *op, r)
        }
        Expr::UnaryOp { op, expr: sub } => {
            let b = bind_post_agg_expr_or_window(sub, ctx, num_groups, windows)?;
            bind_unary_op(*op, b)
        }
        Expr::Cast {
            expr: sub,
            target_type,
        } => {
            let b = bind_post_agg_expr_or_window(sub, ctx, num_groups, windows)?;
            Ok(BoundExpr::Cast {
                expr: Box::new(b),
                target_type: target_type.clone(),
            })
        }
        Expr::IsNull {
            expr: sub,
            negated,
        } => {
            let b = bind_post_agg_expr_or_window(sub, ctx, num_groups, windows)?;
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
            let bx = bind_post_agg_expr_or_window(x, ctx, num_groups, windows)?;
            let blo = bind_post_agg_expr_or_window(low, ctx, num_groups, windows)?;
            let bhi = bind_post_agg_expr_or_window(high, ctx, num_groups, windows)?;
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
            let bx = bind_post_agg_expr_or_window(x, ctx, num_groups, windows)?;
            let mut items = Vec::with_capacity(list.len());
            for item in list {
                items.push(bind_post_agg_expr_or_window(item, ctx, num_groups, windows)?);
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
            let bx = bind_post_agg_expr_or_window(x, ctx, num_groups, windows)?;
            let bp = bind_post_agg_expr_or_window(pattern, ctx, num_groups, windows)?;
            Ok(BoundExpr::Like {
                expr: Box::new(bx),
                pattern: Box::new(bp),
                negated: *negated,
            })
        }
        Expr::Case {
            when_then,
            else_expr,
        } => {
            let mut branches = Vec::with_capacity(when_then.len());
            let mut result_type = LogicalType::Null;
            for (w, t) in when_then {
                let bw = bind_post_agg_expr_or_window(w, ctx, num_groups, windows)?;
                if !matches!(bw.data_type(), LogicalType::Boolean | LogicalType::Null) {
                    return Err(EngineError::TypeError(format!(
                        "CASE WHEN condition must be BOOLEAN, got {}",
                        bw.data_type()
                    )));
                }
                let bt = bind_post_agg_expr_or_window(t, ctx, num_groups, windows)?;
                result_type = result_type.common_supertype(&bt.data_type())?;
                branches.push((bw, bt));
            }
            let belse = match else_expr {
                Some(e) => {
                    let be = bind_post_agg_expr_or_window(e, ctx, num_groups, windows)?;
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
        Expr::FunctionCall {
            name,
            args,
            wildcard,
            distinct,
        } => {
            if let Some(sfunc) = ScalarFunc::from_name(name)
                && !*wildcard
                && !*distinct
            {
                let mut bargs = Vec::with_capacity(args.len());
                for a in args {
                    bargs.push(bind_post_agg_expr_or_window(a, ctx, num_groups, windows)?);
                }
                bind_scalar_func(sfunc, bargs)
            } else {
                ctx.rewrite_post_agg(expr, num_groups)
            }
        }
        _ => ctx.rewrite_post_agg(expr, num_groups),
    }
}

fn remap_window_placeholders(expr: &mut BoundExpr, base_col_idx: usize) {
    match expr {
        BoundExpr::ColumnRef { index, .. } => {
            if *index >= WIN_PLACEHOLDER_BASE {
                *index = base_col_idx + (*index - WIN_PLACEHOLDER_BASE);
            }
        }
        BoundExpr::UnaryOp { expr: e, .. }
        | BoundExpr::IsNull { expr: e, .. }
        | BoundExpr::Cast { expr: e, .. } => remap_window_placeholders(e, base_col_idx),
        BoundExpr::BinaryOp { left, right, .. } => {
            remap_window_placeholders(left, base_col_idx);
            remap_window_placeholders(right, base_col_idx);
        }
        BoundExpr::InList { expr: e, list, .. } => {
            remap_window_placeholders(e, base_col_idx);
            for item in list {
                remap_window_placeholders(item, base_col_idx);
            }
        }
        BoundExpr::Like {
            expr: e, pattern, ..
        } => {
            remap_window_placeholders(e, base_col_idx);
            remap_window_placeholders(pattern, base_col_idx);
        }
        BoundExpr::Case {
            when_then,
            else_expr,
            ..
        } => {
            for (w, t) in when_then {
                remap_window_placeholders(w, base_col_idx);
                remap_window_placeholders(t, base_col_idx);
            }
            if let Some(e) = else_expr {
                remap_window_placeholders(e, base_col_idx);
            }
        }
        BoundExpr::ScalarFunc { args, .. } => {
            for a in args {
                remap_window_placeholders(a, base_col_idx);
            }
        }
        BoundExpr::Literal(_) => {}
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
        BinaryOp::Concat => {
            let l = maybe_cast(left, &LogicalType::Utf8);
            let r = maybe_cast(right, &LogicalType::Utf8);
            Ok(BoundExpr::BinaryOp {
                left: Box::new(l),
                op,
                right: Box::new(r),
                data_type: LogicalType::Utf8,
            })
        }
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
