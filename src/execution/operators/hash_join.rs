use crate::error::Result;
use crate::execution::column_store::ColumnStore;
use crate::execution::expr_eval::eval_expr;
use crate::execution::hash::{JoinHashIndex, hash_key_vectors, is_vector_row_null};
use crate::execution::metrics::OperatorMetrics;
use crate::execution::operators::PhysicalOperator;
use crate::planner::logical_plan::BuildSide;
use crate::sql::ast::JoinType;
use crate::sql::binder::BoundExpr;
use crate::storage::Schema;
use crate::types::{ColumnVector, DataChunk, ScalarValue, SelectionVector, VECTOR_SIZE};
use std::collections::VecDeque;
use std::time::Instant;

/// Immutable unboxed hash table built from a join's build side.
/// Safe to share across Morsel worker threads via `Arc<BuiltHashTable>` for parallel Probe!
pub struct BuiltHashTable {
    pub cols: Vec<ColumnStore>,
    pub key_cols: Vec<ColumnStore>,
    pub num_rows: usize,
    pub hash_index: JoinHashIndex,
    pub schema: Schema,
}

impl BuiltHashTable {
    /// Consumes `build_op` into an unboxed `BuiltHashTable`. Returns `(table, rows_in, elapsed_ns)`.
    pub fn build_from_operator(
        build_op: &mut dyn PhysicalOperator,
        key_exprs: &[BoundExpr],
    ) -> Result<(Self, u64, u64)> {
        let schema = build_op.schema().clone();
        let mut cols: Vec<ColumnStore> = schema
            .columns
            .iter()
            .map(|c| ColumnStore::new(c.data_type.clone()))
            .collect();
        let mut key_cols: Vec<ColumnStore> = key_exprs
            .iter()
            .map(|e| ColumnStore::new(e.data_type()))
            .collect();
        let mut hash_index = JoinHashIndex::new(128);
        let mut num_rows = 0usize;
        let mut rows_in = 0_u64;
        let mut elapsed_ns = 0_u64;
        let mut batch_hashes = Vec::new();

        while let Some(chunk) = build_op.next_chunk()? {
            let t0 = Instant::now();
            let len = chunk.len();
            rows_in += len as u64;
            let sel = chunk.selection().map(SelectionVector::as_slice);

            for (cs, col_vec) in cols.iter_mut().zip(chunk.columns.iter()) {
                cs.push_chunk_column(col_vec, len, sel)?;
            }

            if !key_exprs.is_empty() {
                let key_vecs: Vec<ColumnVector> = key_exprs
                    .iter()
                    .map(|e| eval_expr(e, &chunk))
                    .collect::<Result<Vec<_>>>()?;

                for (ks, kv) in key_cols.iter_mut().zip(key_vecs.iter()) {
                    ks.push_chunk_column(kv, len, None)?;
                }

                hash_key_vectors(&key_vecs, len, &mut batch_hashes);
                for (row, &h) in batch_hashes.iter().enumerate().take(len) {
                    let has_null = key_vecs.iter().any(|kv| is_vector_row_null(kv, row));
                    if !has_null {
                        hash_index.insert((num_rows + row) as u32, h);
                    }
                }
            }

            num_rows += len;
            elapsed_ns += t0.elapsed().as_nanos() as u64;
        }

        Ok((
            Self {
                cols,
                key_cols,
                num_rows,
                hash_index,
                schema,
            },
            rows_in,
            elapsed_ns,
        ))
    }

    /// Probes `probe_chunk` lock-free against `self`, emitting materialized `DataChunk`s of up to `VECTOR_SIZE`.
    #[allow(clippy::too_many_arguments)]
    pub fn probe_chunk(
        &self,
        probe_chunk: &DataChunk,
        probe_key_exprs: &[BoundExpr],
        join_type: JoinType,
        build_side: BuildSide,
        residual: Option<&BoundExpr>,
        output_schema: &Schema,
        probe_hashes: &mut Vec<u64>,
    ) -> Result<Vec<DataChunk>> {
        let len = probe_chunk.len();
        if len == 0 {
            return Ok(Vec::new());
        }
        let mut out_chunks = Vec::new();
        let mut build_idx_buf: Vec<Option<usize>> = Vec::with_capacity(VECTOR_SIZE);
        let mut probe_idx_buf: Vec<u32> = Vec::with_capacity(VECTOR_SIZE);

        let flush_pairs = |b_idx: &mut Vec<Option<usize>>,
                           p_idx: &mut Vec<u32>,
                           chunks: &mut Vec<DataChunk>|
         -> Result<()> {
            if p_idx.is_empty() {
                return Ok(());
            }
            let mut chunk = materialize_join_batch(
                self,
                probe_chunk,
                build_side,
                b_idx,
                p_idx,
                output_schema,
            )?;
            b_idx.clear();
            p_idx.clear();
            if let Some(res_expr) = residual {
                let mut res_conj = Vec::new();
                crate::planner::optimizer::split_conjunction(res_expr.clone(), &mut res_conj);
                if crate::execution::operators::filter::apply_filter_to_chunk(&res_conj, &mut chunk)? {
                    chunks.push(chunk);
                }
            } else {
                chunks.push(chunk);
            }
            Ok(())
        };

        if probe_key_exprs.is_empty() {
            // Cross join / non-equi join (for LeftJoin with no equi keys, track per-row match cleanly).
            if join_type == JoinType::Left
                && let Some(res_expr) = residual
            {
                for probe_row in 0..len {
                    let mut matched = false;
                    for br in 0..self.num_rows {
                        let single = materialize_join_batch(
                            self,
                            probe_chunk,
                            build_side,
                            &[Some(br)],
                            &[probe_row as u32],
                            output_schema,
                        )?;
                        let res_vec = eval_expr(res_expr, &single)?;
                        if matches!(res_vec.value_at(0), ScalarValue::Boolean(true)) {
                            matched = true;
                            build_idx_buf.push(Some(br));
                            probe_idx_buf.push(probe_row as u32);
                            if probe_idx_buf.len() >= VECTOR_SIZE {
                                out_chunks.push(materialize_join_batch(
                                    self,
                                    probe_chunk,
                                    build_side,
                                    &build_idx_buf,
                                    &probe_idx_buf,
                                    output_schema,
                                )?);
                                build_idx_buf.clear();
                                probe_idx_buf.clear();
                            }
                        }
                    }
                    if !matched {
                        build_idx_buf.push(None);
                        probe_idx_buf.push(probe_row as u32);
                        if probe_idx_buf.len() >= VECTOR_SIZE {
                            out_chunks.push(materialize_join_batch(
                                self,
                                probe_chunk,
                                build_side,
                                &build_idx_buf,
                                &probe_idx_buf,
                                output_schema,
                            )?);
                            build_idx_buf.clear();
                            probe_idx_buf.clear();
                        }
                    }
                }
                // Residual already checked per row above
                if !probe_idx_buf.is_empty() {
                    out_chunks.push(materialize_join_batch(
                        self,
                        probe_chunk,
                        build_side,
                        &build_idx_buf,
                        &probe_idx_buf,
                        output_schema,
                    )?);
                }
                return Ok(out_chunks);
            }

            for probe_row in 0..len {
                if self.num_rows == 0 && join_type == JoinType::Left {
                    build_idx_buf.push(None);
                    probe_idx_buf.push(probe_row as u32);
                } else {
                    for br in 0..self.num_rows {
                        build_idx_buf.push(Some(br));
                        probe_idx_buf.push(probe_row as u32);
                        if probe_idx_buf.len() >= VECTOR_SIZE {
                            flush_pairs(&mut build_idx_buf, &mut probe_idx_buf, &mut out_chunks)?;
                        }
                    }
                }
            }
            flush_pairs(&mut build_idx_buf, &mut probe_idx_buf, &mut out_chunks)?;
            return Ok(out_chunks);
        }

        let probe_keys: Vec<ColumnVector> = probe_key_exprs
            .iter()
            .map(|e| eval_expr(e, probe_chunk))
            .collect::<Result<Vec<_>>>()?;

        hash_key_vectors(&probe_keys, len, probe_hashes);

        // When LEFT JOIN also carries a residual predicate, filter per candidate so unmatched
        // probe rows still emit a NULL-extended row cleanly.
        let per_row_residual = join_type == JoinType::Left && residual.is_some();

        for (probe_row, &h) in probe_hashes.iter().enumerate().take(len) {
            let has_null = probe_keys
                .iter()
                .any(|pk| is_vector_row_null(pk, probe_row));
            let mut matched = false;

            if !has_null {
                let mut cursor = self.hash_index.lookup_head(h);
                while let Some(build_id) = cursor {
                    let br = build_id as usize;
                    let eq = self
                        .key_cols
                        .iter()
                        .zip(probe_keys.iter())
                        .all(|(bk, pk)| bk.eq_with_vector(br, pk, probe_row, false));
                    if eq {
                        if per_row_residual && let Some(res_expr) = residual {
                            let single = materialize_join_batch(
                                self,
                                probe_chunk,
                                build_side,
                                &[Some(br)],
                                &[probe_row as u32],
                                output_schema,
                            )?;
                            let rv = eval_expr(res_expr, &single)?;
                            if matches!(rv.value_at(0), ScalarValue::Boolean(true)) {
                                matched = true;
                                build_idx_buf.push(Some(br));
                                probe_idx_buf.push(probe_row as u32);
                            }
                        } else {
                            matched = true;
                            build_idx_buf.push(Some(br));
                            probe_idx_buf.push(probe_row as u32);
                        }
                        if probe_idx_buf.len() >= VECTOR_SIZE {
                            if per_row_residual {
                                out_chunks.push(materialize_join_batch(
                                    self,
                                    probe_chunk,
                                    build_side,
                                    &build_idx_buf,
                                    &probe_idx_buf,
                                    output_schema,
                                )?);
                                build_idx_buf.clear();
                                probe_idx_buf.clear();
                            } else {
                                flush_pairs(
                                    &mut build_idx_buf,
                                    &mut probe_idx_buf,
                                    &mut out_chunks,
                                )?;
                            }
                        }
                    }
                    cursor = self.hash_index.next(build_id);
                }
            }

            if join_type == JoinType::Left && !matched {
                build_idx_buf.push(None);
                probe_idx_buf.push(probe_row as u32);
                if probe_idx_buf.len() >= VECTOR_SIZE {
                    if per_row_residual {
                        out_chunks.push(materialize_join_batch(
                            self,
                            probe_chunk,
                            build_side,
                            &build_idx_buf,
                            &probe_idx_buf,
                            output_schema,
                        )?);
                        build_idx_buf.clear();
                        probe_idx_buf.clear();
                    } else {
                        flush_pairs(&mut build_idx_buf, &mut probe_idx_buf, &mut out_chunks)?;
                    }
                }
            }
        }

        if per_row_residual {
            if !probe_idx_buf.is_empty() {
                out_chunks.push(materialize_join_batch(
                    self,
                    probe_chunk,
                    build_side,
                    &build_idx_buf,
                    &probe_idx_buf,
                    output_schema,
                )?);
            }
        } else {
            flush_pairs(&mut build_idx_buf, &mut probe_idx_buf, &mut out_chunks)?;
        }

        Ok(out_chunks)
    }
}

fn materialize_join_batch(
    build: &BuiltHashTable,
    probe_chunk: &DataChunk,
    build_side: BuildSide,
    build_indices: &[Option<usize>],
    probe_logical_indices: &[u32],
    _output_schema: &Schema,
) -> Result<DataChunk> {
    let batch_len = probe_logical_indices.len();
    let probe_phys_sel = match probe_chunk.selection() {
        Some(outer) => outer.compose(&SelectionVector::new(probe_logical_indices.to_vec())),
        None => SelectionVector::new(probe_logical_indices.to_vec()),
    };

    let mut cols = Vec::with_capacity(build.cols.len() + probe_chunk.num_columns());
    match build_side {
        BuildSide::Left => {
            for bcol in &build.cols {
                cols.push(bcol.gather_to_vector(build_indices));
            }
            for pcol in &probe_chunk.columns {
                cols.push(pcol.slice_with_selection(&probe_phys_sel));
            }
        }
        BuildSide::Right => {
            for pcol in &probe_chunk.columns {
                cols.push(pcol.slice_with_selection(&probe_phys_sel));
            }
            for bcol in &build.cols {
                cols.push(bcol.gather_to_vector(build_indices));
            }
        }
    }
    DataChunk::new(cols, batch_len)
}

pub struct VectorizedHashJoin {
    join_type: JoinType,
    on: Vec<(BoundExpr, BoundExpr)>,
    residual: Option<BoundExpr>,
    build_side: BuildSide,
    output_schema: Schema,
    left: Box<dyn PhysicalOperator>,
    right: Box<dyn PhysicalOperator>,
    built: Option<BuiltHashTable>,
    pending_chunks: VecDeque<DataChunk>,
    probe_done: bool,
    probe_hashes: Vec<u64>,
    metrics: OperatorMetrics,
}

impl VectorizedHashJoin {
    pub fn new(
        join_type: JoinType,
        on: Vec<(BoundExpr, BoundExpr)>,
        residual: Option<BoundExpr>,
        build_side: BuildSide,
        output_schema: Schema,
        left: Box<dyn PhysicalOperator>,
        right: Box<dyn PhysicalOperator>,
    ) -> Self {
        Self {
            join_type,
            on,
            residual,
            build_side,
            output_schema,
            left,
            right,
            built: None,
            pending_chunks: VecDeque::new(),
            probe_done: false,
            probe_hashes: Vec::new(),
            metrics: OperatorMetrics::default(),
        }
    }

    fn effective_build_side(&self) -> BuildSide {
        if self.join_type == JoinType::Left {
            BuildSide::Right
        } else {
            self.build_side
        }
    }
}

impl PhysicalOperator for VectorizedHashJoin {
    fn name(&self) -> &str {
        "HashJoin"
    }

    fn detail(&self) -> String {
        let conds: Vec<String> = self
            .on
            .iter()
            .map(|(l, r)| {
                format!(
                    "{} = {}",
                    crate::planner::explain::format_bound_expr(l),
                    crate::planner::explain::format_bound_expr(r)
                )
            })
            .collect();
        format!(
            "{:?}, on=({}), build={:?}",
            self.join_type,
            conds.join(" AND "),
            self.effective_build_side()
        )
    }

    fn schema(&self) -> &Schema {
        &self.output_schema
    }

    fn open(&mut self) -> Result<()> {
        self.built = None;
        self.pending_chunks.clear();
        self.probe_done = false;
        self.metrics = OperatorMetrics::default();
        self.left.open()?;
        self.right.open()
    }

    fn next_chunk(&mut self) -> Result<Option<DataChunk>> {
        let side = self.effective_build_side();
        if self.built.is_none() {
            let build_keys: Vec<BoundExpr> = self
                .on
                .iter()
                .map(|(l, r)| match side {
                    BuildSide::Left => l.clone(),
                    BuildSide::Right => r.clone(),
                })
                .collect();
            let build_op: &mut dyn PhysicalOperator = match side {
                BuildSide::Left => self.left.as_mut(),
                BuildSide::Right => self.right.as_mut(),
            };
            let (table, rows_in, ns) = BuiltHashTable::build_from_operator(build_op, &build_keys)?;
            self.metrics.rows_in += rows_in;
            self.metrics.elapsed_ns += ns;
            self.built = Some(table);
        }

        if let Some(c) = self.pending_chunks.pop_front() {
            return Ok(Some(c));
        }

        let probe_keys: Vec<BoundExpr> = self
            .on
            .iter()
            .map(|(l, r)| match side {
                BuildSide::Left => r.clone(),
                BuildSide::Right => l.clone(),
            })
            .collect();

        while !self.probe_done {
            let probe_chunk = match side {
                BuildSide::Left => self.right.next_chunk()?,
                BuildSide::Right => self.left.next_chunk()?,
            };
            let Some(chunk) = probe_chunk else {
                self.probe_done = true;
                break;
            };
            let t0 = Instant::now();
            self.metrics.rows_in += chunk.len() as u64;
            let Some(table) = self.built.as_ref() else {
                return Ok(None);
            };
            let produced = table.probe_chunk(
                &chunk,
                &probe_keys,
                self.join_type,
                side,
                self.residual.as_ref(),
                &self.output_schema,
                &mut self.probe_hashes,
            )?;
            self.metrics.elapsed_ns += t0.elapsed().as_nanos() as u64;
            for c in produced {
                self.metrics.rows_out += c.len() as u64;
                self.metrics.batches_out += 1;
                self.pending_chunks.push_back(c);
            }
            if let Some(c) = self.pending_chunks.pop_front() {
                return Ok(Some(c));
            }
        }

        Ok(None)
    }

    fn metrics(&self) -> OperatorMetrics {
        self.metrics.clone()
    }

    fn children(&self) -> Vec<&dyn PhysicalOperator> {
        vec![self.left.as_ref(), self.right.as_ref()]
    }
}
