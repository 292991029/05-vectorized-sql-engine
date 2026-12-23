pub mod const_fold;
pub mod predicate_push;
pub mod topn_fusion;

use crate::planner::logical_plan::LogicalPlan;
pub use const_fold::{fold_constants, fold_plan_constants};
pub use predicate_push::{combine_conjunction, extract_table_filters, push_predicates, split_conjunction};
pub use topn_fusion::fuse_topn;

/// Runs the ordered Phase 2 RBO passes.
pub fn optimize(plan: LogicalPlan) -> LogicalPlan {
    let p = fold_plan_constants(plan);
    let p = push_predicates(p);
    fuse_topn(p)
}
