use crate::error::Result;
use crate::execution::operators::PhysicalOperator;
use crate::execution::operators::filter::VectorizedFilter;
use crate::execution::operators::limit::LimitOperator;
use crate::execution::operators::project::VectorizedProject;
use crate::execution::operators::scan::ScanOperator;
use crate::planner::logical_plan::LogicalPlan;

pub struct PhysicalPlanner;

impl PhysicalPlanner {
    pub fn plan(logical: &LogicalPlan) -> Result<Box<dyn PhysicalOperator>> {
        match logical {
            LogicalPlan::Scan {
                table_name,
                source,
                projection,
                filters,
                ..
            } => Ok(Box::new(ScanOperator::new(
                table_name.clone(),
                source.clone(),
                projection.clone(),
                filters.clone(),
            )?)),
            LogicalPlan::Filter { predicate, input } => {
                let child = Self::plan(input)?;
                Ok(Box::new(VectorizedFilter::new(predicate.clone(), child)))
            }
            LogicalPlan::Projection {
                exprs,
                schema,
                input,
            } => {
                let child = Self::plan(input)?;
                let bound_exprs = exprs.iter().map(|(_, e)| e.clone()).collect();
                Ok(Box::new(VectorizedProject::new(
                    bound_exprs,
                    schema.clone(),
                    child,
                )))
            }
            LogicalPlan::Limit {
                limit,
                offset,
                input,
            } => {
                let child = Self::plan(input)?;
                Ok(Box::new(LimitOperator::new(*limit, *offset, child)))
            }
        }
    }
}
