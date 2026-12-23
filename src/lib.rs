pub mod baseline;
pub mod cli;
pub mod error;
pub mod execution;
pub mod planner;
mod profile;
pub mod sql;
pub mod storage;
pub mod types;

use baseline::row_executor::run_rows;
use planner::optimizer::Passes;
use profile::Profile;
pub use error::{EngineError, Result, Span, format_error_with_sql};
use planner::{
    PhysicalPlanner, format_logical_plan, format_physical_explain_analyze, format_physical_plan,
};
use sql::{Catalog, ExplainMode, Statement, bind_select, parse_sql};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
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

enum StreamSource {
    Pull(Box<dyn execution::operators::PhysicalOperator>),
    Materialized(std::vec::IntoIter<DataChunk>),
}

/// Lazy chunk iterator returned by `Engine::execute_stream` for bounded-memory streaming export.
pub struct QueryStream {
    schema: Schema,
    inner: StreamSource,
    cancel: Option<Arc<AtomicBool>>,
}

impl QueryStream {
    pub fn schema(&self) -> &Schema {
        &self.schema
    }
}

impl Iterator for QueryStream {
    type Item = Result<DataChunk>;

    fn next(&mut self) -> Option<Self::Item> {
        if self
            .cancel
            .as_ref()
            .is_some_and(|f| f.load(Ordering::Relaxed))
        {
            return Some(Err(EngineError::ExecutionError(
                "query cancelled".to_string(),
            )));
        }
        match &mut self.inner {
            StreamSource::Pull(op) => match op.next_chunk() {
                Ok(Some(c)) => Some(Ok(c)),
                Ok(None) => None,
                Err(e) => Some(Err(e)),
            },
            StreamSource::Materialized(iter) => iter.next().map(Ok),
        }
    }
}

/// Top-level embedded SQL engine facade.
#[derive(Debug)]
pub struct Engine {
    catalog: Catalog,
    engine_mode: ExecutionEngine,
    passes: Passes,
    threads: usize,
    cancel_flag: Option<Arc<AtomicBool>>,
}

impl Default for Engine {
    fn default() -> Self {
        let default_threads = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1);
        Self {
            catalog: Catalog::new(),
            engine_mode: ExecutionEngine::Vectorized,
            passes: Passes::ALL,
            threads: default_threads,
            cancel_flag: None,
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

    pub fn set_external_access(&mut self, enabled: bool) {
        self.catalog.set_external_access(enabled);
    }

    pub fn set_allowed_dir(&mut self, dir: Option<PathBuf>) -> Result<()> {
        self.catalog.set_allowed_dir(dir)
    }

    pub fn set_cancel_flag(&mut self, flag: Option<Arc<AtomicBool>>) {
        self.cancel_flag = flag;
    }

    pub fn engine_mode(&self) -> ExecutionEngine {
        self.engine_mode
    }

    pub fn set_engine(&mut self, mode: ExecutionEngine) {
        self.engine_mode = mode;
    }

    pub fn set_optimize(&mut self, enabled: bool) {
        self.passes = if enabled { Passes::ALL } else { Passes::NONE };
    }

    pub fn set_passes(&mut self, passes: Passes) {
        self.passes = passes;
    }

    pub fn threads(&self) -> usize {
        self.threads
    }

    pub fn set_threads(&mut self, threads: usize) {
        self.threads = threads.max(1);
    }

    pub fn execute_sql(&mut self, sql_text: &str) -> Result<QueryResult> {
        self.execute_sql_ref(sql_text)
    }

    /// Thread-safe `&self` execution API allowing concurrent queries over `Arc<Engine>`.
    pub fn execute_sql_ref(&self, sql_text: &str) -> Result<QueryResult> {
        self.execute_inner(sql_text, None)
    }

    /// Executes a `SELECT` query lazily as a chunk iterator without buffering all output rows in memory.
    pub fn execute_stream(&self, sql_text: &str) -> Result<QueryStream> {
        let stmt = parse_sql(sql_text)?;
        let Statement::Select(select) = stmt else {
            return Err(EngineError::BindError(
                "execute_stream only supports SELECT statements".to_string(),
            ));
        };
        let logical = self.passes.apply(bind_select(&select, &self.catalog)?);
        let cancel_ref = self.cancel_flag.as_deref();
        if self.engine_mode == ExecutionEngine::Vectorized {
            if self.threads > 1
                && let Some((schema, chunks, _)) = execution::pipeline::scheduler::run_parallel(
                    &logical,
                    self.threads,
                    None,
                    cancel_ref,
                )?
            {
                return Ok(QueryStream {
                    schema,
                    inner: StreamSource::Materialized(chunks.into_iter()),
                    cancel: self.cancel_flag.clone(),
                });
            }
            let mut root = PhysicalPlanner::plan(&logical)?;
            let schema = root.schema().clone();
            root.open()?;
            Ok(QueryStream {
                schema,
                inner: StreamSource::Pull(root),
                cancel: self.cancel_flag.clone(),
            })
        } else {
            let (schema, chunks) = run_rows(&logical, None)?;
            Ok(QueryStream {
                schema,
                inner: StreamSource::Materialized(chunks.into_iter()),
                cancel: self.cancel_flag.clone(),
            })
        }
    }

    fn execute_inner(&self, sql_text: &str, mut profile: Option<&mut Profile>) -> Result<QueryResult> {
        let t0 = Instant::now();
        let stmt = parse_sql(sql_text)?;
        let cancel_ref = self.cancel_flag.as_deref();

        match stmt {
            Statement::Select(select) => {
                let logical = self.passes.apply(bind_select(&select, &self.catalog)?);
                if let Some(trace) = profile.as_deref_mut() {
                    trace.logical = format_logical_plan(&logical);
                }
                match self.engine_mode {
                    ExecutionEngine::Vectorized => {
                        if self.threads > 1
                            && let Some((schema, chunks, _explain)) =
                                execution::pipeline::scheduler::run_parallel(
                                    &logical,
                                    self.threads,
                                    profile.as_deref_mut(),
                                    cancel_ref,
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
                            if cancel_ref.is_some_and(|f| f.load(Ordering::Relaxed)) {
                                return Err(EngineError::ExecutionError(
                                    "query cancelled".to_string(),
                                ));
                            }
                            chunks.push(chunk);
                        }
                        if let Some(trace) = profile {
                            trace.collect_vector(root.as_ref(), 0);
                        }
                        Ok(QueryResult::Rows {
                            schema,
                            chunks,
                            elapsed_ns: t0.elapsed().as_nanos() as u64,
                        })
                    }
                    ExecutionEngine::Row => {
                        let (schema, chunks) = run_rows(&logical, profile)?;
                        Ok(QueryResult::Rows {
                            schema,
                            chunks,
                            elapsed_ns: t0.elapsed().as_nanos() as u64,
                        })
                    }
                }
            }
            Statement::Explain { mode, stmt } => {
                if profile.is_some() {
                    return Err(EngineError::BindError("profiling requires SELECT".into()));
                }
                let logical = self.passes.apply(bind_select(&stmt, &self.catalog)?);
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
