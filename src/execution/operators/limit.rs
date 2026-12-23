use crate::error::Result;
use crate::execution::metrics::OperatorMetrics;
use crate::execution::operators::PhysicalOperator;
use crate::storage::Schema;
use crate::types::DataChunk;
use std::time::Instant;

pub struct LimitOperator {
    limit: Option<usize>,
    offset: usize,
    skipped: usize,
    emitted: usize,
    child: Box<dyn PhysicalOperator>,
    metrics: OperatorMetrics,
}

impl LimitOperator {
    pub fn new(limit: Option<usize>, offset: usize, child: Box<dyn PhysicalOperator>) -> Self {
        Self {
            limit,
            offset,
            skipped: 0,
            emitted: 0,
            child,
            metrics: OperatorMetrics::default(),
        }
    }
}

impl PhysicalOperator for LimitOperator {
    fn name(&self) -> &str {
        "Limit"
    }

    fn detail(&self) -> String {
        match self.limit {
            Some(l) if self.offset > 0 => format!("limit={l}, offset={}", self.offset),
            Some(l) => format!("limit={l}"),
            None => format!("offset={}", self.offset),
        }
    }

    fn schema(&self) -> &Schema {
        self.child.schema()
    }

    fn open(&mut self) -> Result<()> {
        self.skipped = 0;
        self.emitted = 0;
        self.metrics = OperatorMetrics::default();
        self.child.open()
    }

    fn next_chunk(&mut self) -> Result<Option<DataChunk>> {
        if let Some(limit) = self.limit
            && self.emitted >= limit
        {
            return Ok(None);
        }

        loop {
            let Some(mut chunk) = self.child.next_chunk()? else {
                return Ok(None);
            };
            let t0 = Instant::now();
            self.metrics.rows_in += chunk.len() as u64;

            if self.skipped < self.offset {
                let need_skip = self.offset - self.skipped;
                if chunk.len() <= need_skip {
                    self.skipped += chunk.len();
                    self.metrics.elapsed_ns += t0.elapsed().as_nanos() as u64;
                    continue;
                }
                chunk.skip_rows(need_skip);
                self.skipped += need_skip;
            }

            if let Some(limit) = self.limit {
                let remaining = limit - self.emitted;
                if remaining == 0 {
                    self.metrics.elapsed_ns += t0.elapsed().as_nanos() as u64;
                    return Ok(None);
                }
                if chunk.len() > remaining {
                    chunk.truncate(remaining);
                }
            }

            self.emitted += chunk.len();
            self.metrics.elapsed_ns += t0.elapsed().as_nanos() as u64;
            self.metrics.rows_out += chunk.len() as u64;
            self.metrics.batches_out += 1;
            return Ok(Some(chunk));
        }
    }

    fn metrics(&self) -> OperatorMetrics {
        self.metrics.clone()
    }

    fn children(&self) -> Vec<&dyn PhysicalOperator> {
        vec![self.child.as_ref()]
    }
}
