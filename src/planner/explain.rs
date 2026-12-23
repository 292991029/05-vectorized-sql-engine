use crate::execution::operators::PhysicalOperator;
use crate::planner::logical_plan::LogicalPlan;
use crate::sql::ast::{BinaryOp, UnaryOp};
use crate::sql::binder::BoundExpr;
use crate::types::ScalarValue;
use std::fmt::Write;

/// Formats a `BoundExpr` as concise, human-readable SQL for `EXPLAIN` / `EXPLAIN ANALYZE`.
pub fn format_bound_expr(expr: &BoundExpr) -> String {
    match expr {
        BoundExpr::ColumnRef { name, .. } => name.clone(),
        BoundExpr::Literal(ScalarValue::Utf8(s)) => format!("'{s}'"),
        BoundExpr::Literal(ScalarValue::Date32(d)) => {
            format!("DATE '{}'", crate::types::format_date32(*d))
        }
        BoundExpr::Literal(v) => v.format_display(),
        BoundExpr::UnaryOp { op, expr, .. } => {
            let sym = match op {
                UnaryOp::Not => "NOT ",
                UnaryOp::Neg => "-",
                UnaryOp::Pos => "+",
            };
            format!("{sym}{}", format_bound_expr(expr))
        }
        BoundExpr::BinaryOp {
            left, op, right, ..
        } => {
            let sym = match op {
                BinaryOp::Or => "OR",
                BinaryOp::And => "AND",
                BinaryOp::Eq => "=",
                BinaryOp::NotEq => "!=",
                BinaryOp::Lt => "<",
                BinaryOp::LtEq => "<=",
                BinaryOp::Gt => ">",
                BinaryOp::GtEq => ">=",
                BinaryOp::Add => "+",
                BinaryOp::Sub => "-",
                BinaryOp::Mul => "*",
                BinaryOp::Div => "/",
                BinaryOp::Mod => "%",
                BinaryOp::Concat => "||",
            };
            format!("{} {sym} {}", format_bound_expr(left), format_bound_expr(right))
        }
        BoundExpr::IsNull { expr, negated } => {
            if *negated {
                format!("{} IS NOT NULL", format_bound_expr(expr))
            } else {
                format!("{} IS NULL", format_bound_expr(expr))
            }
        }
        BoundExpr::InList {
            expr,
            list,
            negated,
        } => {
            let items: Vec<String> = list.iter().map(format_bound_expr).collect();
            let kw = if *negated { "NOT IN" } else { "IN" };
            format!("{} {kw} ({})", format_bound_expr(expr), items.join(", "))
        }
        BoundExpr::Like {
            expr,
            pattern,
            negated,
        } => {
            let kw = if *negated { "NOT LIKE" } else { "LIKE" };
            format!(
                "{} {kw} {}",
                format_bound_expr(expr),
                format_bound_expr(pattern)
            )
        }
        BoundExpr::Cast { expr, target_type } => {
            format!("CAST({} AS {target_type})", format_bound_expr(expr))
        }
        BoundExpr::Case {
            when_then,
            else_expr,
            ..
        } => {
            let mut s = String::from("CASE");
            for (w, t) in when_then {
                let _ = write!(s, " WHEN {} THEN {}", format_bound_expr(w), format_bound_expr(t));
            }
            if let Some(e) = else_expr {
                let _ = write!(s, " ELSE {}", format_bound_expr(e));
            }
            s.push_str(" END");
            s
        }
        BoundExpr::ScalarFunc { func, args, .. } => {
            let items: Vec<String> = args.iter().map(format_bound_expr).collect();
            format!("{}({})", func.display_name(), items.join(", "))
        }
    }
}

pub fn format_logical_plan(plan: &LogicalPlan) -> String {
    let mut out = String::from("EXPLAIN LOGICAL\n");
    write_logical_node(plan, &mut out, "", true, true);
    out
}

fn write_logical_node(
    plan: &LogicalPlan,
    out: &mut String,
    prefix: &str,
    is_root: bool,
    is_last: bool,
) {
    let (branch, next_prefix) = if is_root {
        ("", prefix.to_string())
    } else if is_last {
        ("└── ", format!("{prefix}    "))
    } else {
        ("├── ", format!("{prefix}│   "))
    };

    match plan {
        LogicalPlan::EmptyRelation { .. } => {
            let _ = writeln!(out, "{prefix}{branch}EmptyRelation [1 row]");
        }
        LogicalPlan::Scan {
            table_name,
            source,
            filters,
            schema,
            ..
        } => {
            let cols: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
            let _ = write!(
                out,
                "{prefix}{branch}Scan [{} ({}), cols=[{}]",
                table_name,
                source.format_name(),
                cols.join(", ")
            );
            if !filters.is_empty() {
                let fs: Vec<String> = filters
                    .iter()
                    .map(|f| {
                        let col_name = source
                            .schema()
                            .columns
                            .get(f.col_idx)
                            .map(|c| c.name.as_str())
                            .unwrap_or("?");
                        format!("{col_name} {} {}", f.op.symbol(), f.value.format_display())
                    })
                    .collect();
                let _ = write!(out, ", pushdown=[{}]", fs.join(", "));
            }
            let _ = writeln!(out, "]");
        }
        LogicalPlan::Filter { predicate, input } => {
            let _ = writeln!(out, "{prefix}{branch}Filter [{}]", format_bound_expr(predicate));
            write_logical_node(input, out, &next_prefix, false, true);
        }
        LogicalPlan::Projection { exprs, input, .. } => {
            let names: Vec<&str> = exprs.iter().map(|(n, _)| n.as_str()).collect();
            let _ = writeln!(out, "{prefix}{branch}Projection [{}]", names.join(", "));
            write_logical_node(input, out, &next_prefix, false, true);
        }
        LogicalPlan::Aggregate {
            group_by,
            aggs,
            input,
            ..
        } => {
            let agg_names: Vec<String> = aggs.iter().map(|a| a.display_name()).collect();
            let _ = writeln!(
                out,
                "{prefix}{branch}Aggregate [group_by={}, aggs=[{}]]",
                group_by.len(),
                agg_names.join(", ")
            );
            write_logical_node(input, out, &next_prefix, false, true);
        }
        LogicalPlan::Join {
            join_type,
            on,
            build_side,
            left,
            right,
            ..
        } => {
            let conds: Vec<String> = on
                .iter()
                .map(|(l, r)| format!("{} = {}", format_bound_expr(l), format_bound_expr(r)))
                .collect();
            let _ = writeln!(
                out,
                "{prefix}{branch}Join [{join_type:?}, on=({}), build={build_side:?}]",
                conds.join(" AND ")
            );
            write_logical_node(left, out, &next_prefix, false, false);
            write_logical_node(right, out, &next_prefix, false, true);
        }
        LogicalPlan::Sort { order_by, input } => {
            let _ = writeln!(out, "{prefix}{branch}Sort [keys={}]", order_by.len());
            write_logical_node(input, out, &next_prefix, false, true);
        }
        LogicalPlan::Limit {
            limit,
            offset,
            input,
        } => {
            let _ = writeln!(out, "{prefix}{branch}Limit [limit={limit:?}, offset={offset}]");
            write_logical_node(input, out, &next_prefix, false, true);
        }
        LogicalPlan::TopN {
            order_by,
            limit,
            offset,
            input,
        } => {
            let _ = writeln!(
                out,
                "{prefix}{branch}TopN [limit={limit}, offset={offset}, keys={}]",
                order_by.len()
            );
            write_logical_node(input, out, &next_prefix, false, true);
        }
        LogicalPlan::Window { exprs, input, .. } => {
            let names: Vec<String> = exprs.iter().map(|w| w.display_name()).collect();
            let _ = writeln!(out, "{prefix}{branch}Window [{}]", names.join(", "));
            write_logical_node(input, out, &next_prefix, false, true);
        }
    }
}

pub fn format_physical_plan(op: &dyn PhysicalOperator) -> String {
    let mut out = String::from("EXPLAIN PHYSICAL\n");
    write_physical_node(op, &mut out, "", true, true, false);
    out
}

pub fn format_physical_explain_analyze(op: &dyn PhysicalOperator, total_ns: u64) -> String {
    let mut out = String::from("EXPLAIN ANALYZE\n");
    write_physical_node(op, &mut out, "", true, true, true);
    let _ = writeln!(
        out,
        "Total Execution Time: {:.2}ms",
        (total_ns as f64) / 1_000_000.0
    );
    out
}

fn write_physical_node(
    op: &dyn PhysicalOperator,
    out: &mut String,
    prefix: &str,
    is_root: bool,
    is_last: bool,
    with_metrics: bool,
) {
    let (branch, next_prefix) = if is_root {
        ("", prefix.to_string())
    } else if is_last {
        ("└── ", format!("{prefix}    "))
    } else {
        ("├── ", format!("{prefix}│   "))
    };

    if with_metrics {
        let m = op.metrics();
        let ms = (m.elapsed_ns as f64) / 1_000_000.0;
        let _ = write!(
            out,
            "{prefix}{branch}{} [{}]   time={ms:.2}ms  in={}  out={}",
            op.name(),
            op.detail(),
            m.rows_in,
            m.rows_out
        );
        if m.row_groups_total > 0 {
            let _ = write!(
                out,
                "  rg={}/{}_pruned",
                m.row_groups_total, m.row_groups_pruned
            );
        }
        let _ = writeln!(out);
    } else {
        let _ = writeln!(out, "{prefix}{branch}{} [{}]", op.name(), op.detail());
    }

    let children = op.children();
    for (idx, child) in children.iter().enumerate() {
        let child_is_last = idx + 1 == children.len();
        write_physical_node(*child, out, &next_prefix, false, child_is_last, with_metrics);
    }
}
