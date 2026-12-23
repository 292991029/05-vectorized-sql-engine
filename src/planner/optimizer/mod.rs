pub mod const_fold;
pub mod join_reorder;
pub mod predicate_push;
pub mod projection_push;
pub mod topn_fusion;

use crate::planner::logical_plan::LogicalPlan;
pub use const_fold::{fold_constants, fold_plan_constants};
pub use join_reorder::{estimate_cardinality, reorder_joins};
pub use predicate_push::{
    combine_conjunction, extract_table_filters, push_predicates, split_conjunction,
    substitute_columns,
};
pub use projection_push::{collect_expr_cols, push_projections, remap_expr};
pub use topn_fusion::fuse_topn;

/// Runs all 5 ordered RBO passes:
/// 1. Constant folding & boolean simplification
/// 2. Predicate pushdown (incl. through Projection & CrossJoin->InnerJoin fusion)
/// 3. Projection pushdown (top-down column pruning)
/// 4. Limit + Sort -> TopN fusion
/// 5. Join build/probe side selection (CBO-lite)
pub fn optimize(plan: LogicalPlan) -> LogicalPlan {
    let p = fold_plan_constants(plan);
    let p = push_predicates(p);
    let p = push_projections(p);
    let p = fuse_topn(p);
    reorder_joins(p)
}
