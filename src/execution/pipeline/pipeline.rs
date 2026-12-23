use crate::error::Result;
use crate::types::DataChunk;

/// Status returned by a Push-Based `PipelineOperator`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperatorStatus {
    NeedMoreInput,
    HaveMoreOutput,
    Finished,
}

/// Push-Based Pipeline source producing morsel-backed chunks for worker `worker_id`.
pub trait PipelineSource: Send + Sync {
    fn next_morsel_chunk(&self, worker_id: usize, out: &mut DataChunk) -> Result<bool>;
}

/// Push-Based stateless/streaming operator transforming chunks inside a pipeline.
pub trait PipelineOperator: Send + Sync {
    fn execute(&self, input: &DataChunk, output: &mut DataChunk) -> Result<OperatorStatus>;
}

/// Push-Based terminal pipeline breaker (e.g., `HashAggregate`, `Sort`, `HashBuild`).
pub trait PipelineSink: Send + Sync {
    type LocalState: Send;
    fn new_local_state(&self) -> Self::LocalState;
    fn consume(&self, local: &mut Self::LocalState, input: &DataChunk) -> Result<()>;
    fn combine(&self, local: Self::LocalState) -> Result<()>;
    fn finalize(&mut self) -> Result<()>;
}
