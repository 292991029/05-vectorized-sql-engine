use crate::execution::operators::PhysicalOperator;
use crate::planner::logical_plan::LogicalPlan;
use std::fmt::Write;

pub fn format_logical_plan(plan: &LogicalPlan) -> String {
    let mut out = String::from("EXPLAIN LOGICAL\n");
    write_logical_node(plan, &mut out, "", true);
    out
}

fn write_logical_node(plan: &LogicalPlan, out: &mut String, prefix: &str, is_root: bool) {
    let branch = if is_root { "" } else { "└── " };
    let next_prefix = if is_root {
        prefix.to_string()
    } else {
        format!("{prefix}    ")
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
            write_logical_node(input, out, &next_prefix, false);
        }
        LogicalPlan::Projection { exprs, input, .. } => {
            let names: Vec<&str> = exprs.iter().map(|(n, _)| n.as_str()).collect();
            let _ = writeln!(out, "{prefix}{branch}Projection [{}]", names.join(", "));
            write_logical_node(input, out, &next_prefix, false);
        }
        LogicalPlan::Limit {
            limit,
            offset,
            input,
        } => {
            let _ = writeln!(out, "{prefix}{branch}Limit [limit={limit:?}, offset={offset}]");
            write_logical_node(input, out, &next_prefix, false);
        }
    }
}

pub fn format_physical_plan(op: &dyn PhysicalOperator) -> String {
    let mut out = String::from("EXPLAIN PHYSICAL\n");
    write_physical_node(op, &mut out, "", true, false);
    out
}

pub fn format_physical_explain_analyze(op: &dyn PhysicalOperator, total_ns: u64) -> String {
    let mut out = String::from("EXPLAIN ANALYZE\n");
    write_physical_node(op, &mut out, "", true, true);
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
    with_metrics: bool,
) {
    let branch = if is_root { "" } else { "└── " };
    let next_prefix = if is_root {
        prefix.to_string()
    } else {
        format!("{prefix}    ")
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

    for child in op.children() {
        write_physical_node(child, out, &next_prefix, false, with_metrics);
    }
}
