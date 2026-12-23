pub mod baseline;
pub mod cli;
pub mod error;
pub mod execution;
pub mod planner;
pub mod sql;
pub mod storage;
pub mod types;

use baseline::execute_row_plan;
pub use error::{EngineError, Result, Span, format_error_with_sql};
use planner::{
    PhysicalPlanner, format_logical_plan, format_physical_explain_analyze, format_physical_plan,
    optimize,
};
use sql::{Catalog, ExplainMode, Statement, bind_select, parse_sql};
use std::time::Instant;
use storage::Schema;
use types::DataChunk;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ExecutionEngine {
    #[default]
    Vectorized,
    Row,
}

#[derive(Debug)]
pub enum QueryResult {
    Rows {
        schema: Schema,
        chunks: Vec<DataChunk>,
        elapsed_ns: u64,
    },
    Explain(String),
}

/// Top-level embedded SQL engine facade.
#[derive(Debug)]
pub struct Engine {
    catalog: Catalog,
    engine_mode: ExecutionEngine,
    disable_optimizer: bool,
    threads: usize,
}

impl Default for Engine {
    fn default() -> Self {
        let default_threads = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1);
        Self {
            catalog: Catalog::new(),
            engine_mode: ExecutionEngine::Vectorized,
            disable_optimizer: false,
            threads: default_threads,
        }
    }
}

impl Engine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub fn catalog_mut(&mut self) -> &mut Catalog {
        &mut self.catalog
    }

    pub fn engine_mode(&self) -> ExecutionEngine {
        self.engine_mode
    }

    pub fn set_engine(&mut self, mode: ExecutionEngine) {
        self.engine_mode = mode;
    }

    pub fn set_optimize(&mut self, enabled: bool) {
        self.disable_optimizer = !enabled;
    }

    pub fn threads(&self) -> usize {
        self.threads
    }

    pub fn set_threads(&mut self, threads: usize) {
        self.threads = threads.max(1);
    }

    pub fn execute_sql(&mut self, sql_text: &str) -> Result<QueryResult> {
        let t0 = Instant::now();
        let stmt = parse_sql(sql_text)?;

        match stmt {
            Statement::Select(select) => {
                let mut logical = bind_select(&select, &self.catalog)?;
                if !self.disable_optimizer {
                    logical = optimize(logical);
                }
                match self.engine_mode {
                    ExecutionEngine::Vectorized => {
                        if self.threads > 1
                            && let Some((schema, chunks, _explain)) =
                                execution::pipeline::execute_parallel_parquet_pipeline(
                                    &logical,
                                    self.threads,
                                )?
                        {
                            return Ok(QueryResult::Rows {
                                schema,
                                chunks,
                                elapsed_ns: t0.elapsed().as_nanos() as u64,
                            });
                        }
                        let mut root = PhysicalPlanner::plan(&logical)?;
                        let schema = root.schema().clone();
                        root.open()?;
                        let mut chunks = Vec::new();
                        while let Some(chunk) = root.next_chunk()? {
                            chunks.push(chunk);
                        }
                        Ok(QueryResult::Rows {
                            schema,
                            chunks,
                            elapsed_ns: t0.elapsed().as_nanos() as u64,
                        })
                    }
                    ExecutionEngine::Row => {
                        let (schema, chunks) = execute_row_plan(&logical)?;
                        Ok(QueryResult::Rows {
                            schema,
                            chunks,
                            elapsed_ns: t0.elapsed().as_nanos() as u64,
                        })
                    }
                }
            }
            Statement::Explain { mode, stmt } => {
                let mut logical = bind_select(&stmt, &self.catalog)?;
                if !self.disable_optimizer {
                    logical = optimize(logical);
                }
                match mode {
                    ExplainMode::Logical => Ok(QueryResult::Explain(format_logical_plan(&logical))),
                    ExplainMode::Physical => {
                        let root = PhysicalPlanner::plan(&logical)?;
                        Ok(QueryResult::Explain(format_physical_plan(root.as_ref())))
                    }
                    ExplainMode::Analyze => {
                        if self.engine_mode == ExecutionEngine::Vectorized
                            && self.threads > 1
                            && let Some((_schema, _chunks, explain)) =
                                execution::pipeline::execute_parallel_parquet_pipeline(
                                    &logical,
                                    self.threads,
                                )?
                        {
                            return Ok(QueryResult::Explain(explain));
                        }
                        let mut root = PhysicalPlanner::plan(&logical)?;
                        root.open()?;
                        while root.next_chunk()?.is_some() {}
                        let total_ns = t0.elapsed().as_nanos() as u64;
                        Ok(QueryResult::Explain(format_physical_explain_analyze(
                            root.as_ref(),
                            total_ns,
                        )))
                    }
                }
            }
        }
    }
}
