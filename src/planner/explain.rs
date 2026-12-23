use crate::execution::operators::PhysicalOperator;
use crate::planner::logical_plan::LogicalPlan;
use std::fmt::Write;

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
                    .map(|f| format!("c{} {} {}", f.col_idx, f.op.symbol(), f.value.format_display()))
                    .collect();
                let _ = write!(out, ", pushdown=[{}]", fs.join(", "));
            }
            let _ = writeln!(out, "]");
        }
        LogicalPlan::Filter { predicate, input } => {
            let _ = writeln!(out, "{prefix}{branch}Filter [{predicate:?}]");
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
            let _ = writeln!(
                out,
                "{prefix}{branch}Join [{join_type:?}, equi_keys={}, build={build_side:?}]",
                on.len()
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
