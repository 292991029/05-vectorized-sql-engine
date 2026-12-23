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
    Passes::ALL.apply(plan)
}

/// Enabled passes always run in the same order as the default optimizer.
#[derive(Clone, Copy, Debug)]
pub struct Passes(u8);

impl Passes {
    pub const ALL: Self = Self(31);
    pub const NONE: Self = Self(0);
    const NAMES: [&'static str; 5] = ["fold", "predicate", "projection", "topn", "join"];

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "all" => Some(Self::ALL),
            "none" => Some(Self::NONE),
            _ => {
                let mut bits = 0;
                for name in value.split(',') {
                    bits |= 1 << Self::NAMES.iter().position(|&n| n == name)?;
                }
                Some(Self(bits))
            }
        }
    }

    pub fn names(self) -> Vec<&'static str> {
        Self::NAMES.into_iter().enumerate()
            .filter_map(|(i, name)| (self.0 & (1 << i) != 0).then_some(name))
            .collect()
    }

    pub fn apply(self, mut plan: LogicalPlan) -> LogicalPlan {
        let passes: [fn(LogicalPlan) -> LogicalPlan; 5] = [
            fold_plan_constants, push_predicates, push_projections, fuse_topn, reorder_joins,
        ];
        for (i, pass) in passes.into_iter().enumerate() {
            if self.0 & (1 << i) != 0 {
                plan = pass(plan);
            }
        }
        plan
    }
}
