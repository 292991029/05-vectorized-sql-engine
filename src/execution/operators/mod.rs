pub mod filter;
pub mod limit;
pub mod project;
pub mod scan;

use crate::error::Result;
use crate::execution::metrics::OperatorMetrics;
use crate::storage::Schema;
use crate::types::DataChunk;

/// Phase 1-3 Pull-Based vectorized physical operator interface.
pub trait PhysicalOperator: Send {
    fn name(&self) -> &str;
    fn detail(&self) -> String;
    fn schema(&self) -> &Schema;
    fn open(&mut self) -> Result<()>;
    fn next_chunk(&mut self) -> Result<Option<DataChunk>>;
    fn metrics(&self) -> OperatorMetrics;
    fn children(&self) -> Vec<&dyn PhysicalOperator>;
}
