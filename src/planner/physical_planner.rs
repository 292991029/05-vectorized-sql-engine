use crate::error::Result;
use crate::execution::operators::PhysicalOperator;
use crate::execution::operators::filter::VectorizedFilter;
use crate::execution::operators::hash_agg::VectorizedHashAggregate;
use crate::execution::operators::hash_join::VectorizedHashJoin;
use crate::execution::operators::limit::LimitOperator;
use crate::execution::operators::project::VectorizedProject;
use crate::execution::operators::scan::ScanOperator;
use crate::execution::operators::sort::SortOperator;
use crate::execution::operators::topn::TopNOperator;
use crate::execution::operators::window::VectorizedWindow;
use crate::planner::logical_plan::LogicalPlan;

pub struct PhysicalPlanner;

impl PhysicalPlanner {
    pub fn plan(logical: &LogicalPlan) -> Result<Box<dyn PhysicalOperator>> {
        match logical {
            LogicalPlan::EmptyRelation { schema } => {
                Ok(Box::new(EmptyRelationOperator::new(schema.clone())))
            }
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
            LogicalPlan::Aggregate {
                group_by,
                aggs,
                schema,
                input,
            } => {
                let child = Self::plan(input)?;
                Ok(Box::new(VectorizedHashAggregate::new(
                    group_by.clone(),
                    aggs.clone(),
                    schema.clone(),
                    child,
                )))
            }
            LogicalPlan::Join {
                join_type,
                on,
                residual,
                build_side,
                schema,
                left,
                right,
            } => {
                let left_op = Self::plan(left)?;
                let right_op = Self::plan(right)?;
                Ok(Box::new(VectorizedHashJoin::new(
                    *join_type,
                    on.clone(),
                    residual.clone(),
                    *build_side,
                    schema.clone(),
                    left_op,
                    right_op,
                )))
            }
            LogicalPlan::Sort { order_by, input } => {
                let child = Self::plan(input)?;
                Ok(Box::new(SortOperator::new(order_by.clone(), child)))
            }
            LogicalPlan::Limit {
                limit,
                offset,
                input,
            } => {
                let child = Self::plan(input)?;
                Ok(Box::new(LimitOperator::new(*limit, *offset, child)))
            }
            LogicalPlan::TopN {
                order_by,
                limit,
                offset,
                input,
            } => {
                let child = Self::plan(input)?;
                Ok(Box::new(TopNOperator::new(
                    order_by.clone(),
                    *limit,
                    *offset,
                    child,
                )))
            }
            LogicalPlan::Window {
                exprs,
                schema,
                input,
            } => {
                let child = Self::plan(input)?;
                Ok(Box::new(VectorizedWindow::new(
                    exprs.clone(),
                    schema.clone(),
                    child,
                )))
            }
        }
    }
}

struct EmptyRelationOperator {
    schema: crate::storage::Schema,
    emitted: bool,
    metrics: crate::execution::metrics::OperatorMetrics,
}

impl EmptyRelationOperator {
    fn new(schema: crate::storage::Schema) -> Self {
        Self {
            schema,
            emitted: false,
            metrics: crate::execution::metrics::OperatorMetrics::default(),
        }
    }
}

impl PhysicalOperator for EmptyRelationOperator {
    fn name(&self) -> &str {
        "EmptyRelation"
    }
    fn detail(&self) -> String {
        "1 row".to_string()
    }
    fn schema(&self) -> &crate::storage::Schema {
        &self.schema
    }
    fn open(&mut self) -> Result<()> {
        self.emitted = false;
        self.metrics = crate::execution::metrics::OperatorMetrics::default();
        Ok(())
    }
    fn next_chunk(&mut self) -> Result<Option<crate::types::DataChunk>> {
        if self.emitted {
            return Ok(None);
        }
        self.emitted = true;
        self.metrics.rows_out = 1;
        self.metrics.batches_out = 1;
        Ok(Some(crate::types::DataChunk::new(Vec::new(), 1)?))
    }
    fn metrics(&self) -> crate::execution::metrics::OperatorMetrics {
        self.metrics.clone()
    }
    fn children(&self) -> Vec<&dyn PhysicalOperator> {
        Vec::new()
    }
}
