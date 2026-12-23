use crate::error::Result;
use crate::execution::expr_eval::{eval_expr, scalars_to_vector};
use crate::execution::hash::{JoinHashIndex, hash_key_vectors};
use crate::execution::metrics::OperatorMetrics;
use crate::execution::operators::PhysicalOperator;
use crate::planner::logical_plan::BuildSide;
use crate::sql::ast::JoinType;
use crate::sql::binder::BoundExpr;
use crate::storage::Schema;
use crate::types::{ColumnVector, DataChunk, ScalarValue, VECTOR_SIZE};
use std::cmp::Ordering;
use std::time::Instant;

pub struct VectorizedHashJoin {
    join_type: JoinType,
    on: Vec<(BoundExpr, BoundExpr)>,
    residual: Option<BoundExpr>,
    build_side: BuildSide,
    output_schema: Schema,
    left: Box<dyn PhysicalOperator>,
    right: Box<dyn PhysicalOperator>,
    built: bool,
    // Materialized build table (row-indexed column stores)
    build_cols: Vec<Vec<ScalarValue>>,
    build_key_cols: Vec<Vec<ScalarValue>>,
    build_rows: usize,
    hash_index: JoinHashIndex,
    // Buffered output chunks
    output_buf: Vec<Vec<ScalarValue>>,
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
            built: false,
            build_cols: Vec::new(),
            build_key_cols: Vec::new(),
            build_rows: 0,
            hash_index: JoinHashIndex::new(64),
            output_buf: Vec::new(),
            probe_done: false,
            probe_hashes: Vec::new(),
            metrics: OperatorMetrics::default(),
        }
    }

    fn effective_build_side(&self) -> BuildSide {
        // LEFT JOIN always builds the RIGHT side so we can stream LEFT rows and emit unmatched LEFT rows immediately!
        if self.join_type == JoinType::Left {
            BuildSide::Right
        } else {
            self.build_side
        }
    }

    fn build_hash_table(&mut self) -> Result<()> {
        let side = self.effective_build_side();
        let build_op = match side {
            BuildSide::Left => &mut self.left,
            BuildSide::Right => &mut self.right,
        };
        let num_build_cols = build_op.schema().len();
        self.build_cols = vec![Vec::new(); num_build_cols];
        self.build_key_cols = vec![Vec::new(); self.on.len()];
        self.build_rows = 0;
        self.hash_index = JoinHashIndex::new(128);
        let mut batch_hashes = Vec::new();

        while let Some(chunk) = build_op.next_chunk()? {
            let t0 = Instant::now();
            let len = chunk.len();
            self.metrics.rows_in += len as u64;

            for (ci, col_store) in self.build_cols.iter_mut().enumerate() {
                for row in 0..len {
                    col_store.push(chunk.value_at(ci, row));
                }
            }

            if !self.on.is_empty() {
                let key_vecs: Vec<ColumnVector> = self
                    .on
                    .iter()
                    .map(|(l_expr, r_expr)| match side {
                        BuildSide::Left => eval_expr(l_expr, &chunk),
                        BuildSide::Right => eval_expr(r_expr, &chunk),
                    })
                    .collect::<Result<Vec<_>>>()?;

                hash_key_vectors(&key_vecs, len, &mut batch_hashes);
                for (ki, kv) in key_vecs.iter().enumerate() {
                    for row in 0..len {
                        self.build_key_cols[ki].push(kv.value_at(row));
                    }
                }
                for (row, &h) in batch_hashes.iter().enumerate().take(len) {
                    // SQL JOIN: NULL = NULL never matches; skip build rows with any NULL key.
                    let has_null = self.build_key_cols.iter().any(|kc| {
                        let global_row = self.build_rows + row;
                        kc[global_row].is_null()
                    });
                    if !has_null {
                        self.hash_index.insert((self.build_rows + row) as u32, h);
                    }
                }
            }

            self.build_rows += len;
            self.metrics.elapsed_ns += t0.elapsed().as_nanos() as u64;
        }

        self.output_buf = vec![Vec::with_capacity(VECTOR_SIZE); self.output_schema.len()];
        self.built = true;
        Ok(())
    }

    fn flush_output_chunk(&mut self, force: bool) -> Result<Option<DataChunk>> {
        let cur_len = self.output_buf.first().map_or(0, Vec::len);
        if cur_len == 0 || (!force && cur_len < VECTOR_SIZE) {
            return Ok(None);
        }
        let take = cur_len.min(VECTOR_SIZE);
        let mut cols = Vec::with_capacity(self.output_schema.len());
        for (ci, col_def) in self.output_schema.columns.iter().enumerate() {
            let drained: Vec<ScalarValue> = self.output_buf[ci].drain(..take).collect();
            cols.push(scalars_to_vector(drained, &col_def.data_type)?);
        }
        let chunk = DataChunk::new(cols, take)?;
        self.metrics.rows_out += chunk.len() as u64;
        self.metrics.batches_out += 1;
        Ok(Some(chunk))
    }

    fn push_combined_row(
        &mut self,
        side: BuildSide,
        build_row: Option<usize>,
        probe_chunk: &DataChunk,
        probe_row: usize,
        left_col_count: usize,
        right_col_count: usize,
    ) {
        match side {
            BuildSide::Left => {
                // Build is left, probe is right
                for ci in 0..left_col_count {
                    let v = match build_row {
                        Some(br) => self.build_cols[ci][br].clone(),
                        None => ScalarValue::Null,
                    };
                    self.output_buf[ci].push(v);
                }
                for ci in 0..right_col_count {
                    self.output_buf[left_col_count + ci].push(probe_chunk.value_at(ci, probe_row));
                }
            }
            BuildSide::Right => {
                // Probe is left, build is right
                for ci in 0..left_col_count {
                    self.output_buf[ci].push(probe_chunk.value_at(ci, probe_row));
                }
                for ci in 0..right_col_count {
                    let v = match build_row {
                        Some(br) => self.build_cols[ci][br].clone(),
                        None => ScalarValue::Null,
                    };
                    self.output_buf[left_col_count + ci].push(v);
                }
            }
        }
    }

    fn residual_passes_last_row(&self) -> Result<bool> {
        let Some(ref res_expr) = self.residual else {
            return Ok(true);
        };
        let last_idx = self.output_buf[0].len() - 1;
        let mut cols = Vec::with_capacity(self.output_schema.len());
        for (ci, col_def) in self.output_schema.columns.iter().enumerate() {
            cols.push(scalars_to_vector(
                vec![self.output_buf[ci][last_idx].clone()],
                &col_def.data_type,
            )?);
        }
        let single_chunk = DataChunk::new(cols, 1)?;
        let res_vec = eval_expr(res_expr, &single_chunk)?;
        Ok(matches!(res_vec.value_at(0), ScalarValue::Boolean(true)))
    }

    fn pop_last_row(&mut self) {
        for col in &mut self.output_buf {
            col.pop();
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
        self.built = false;
        self.probe_done = false;
        self.build_cols.clear();
        self.build_key_cols.clear();
        self.build_rows = 0;
        self.output_buf.clear();
        self.metrics = OperatorMetrics::default();
        self.left.open()?;
        self.right.open()
    }

    fn next_chunk(&mut self) -> Result<Option<DataChunk>> {
        if !self.built {
            self.build_hash_table()?;
        }

        if let Some(chunk) = self.flush_output_chunk(false)? {
            return Ok(Some(chunk));
        }

        let side = self.effective_build_side();
        let left_col_count = self.left.schema().len();
        let right_col_count = self.right.schema().len();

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
            let len = chunk.len();
            self.metrics.rows_in += len as u64;

            if self.on.is_empty() {
                // Cross join / non-equi join
                for probe_row in 0..len {
                    let mut matched = false;
                    for br in 0..self.build_rows {
                        self.push_combined_row(
                            side,
                            Some(br),
                            &chunk,
                            probe_row,
                            left_col_count,
                            right_col_count,
                        );
                        if self.residual_passes_last_row()? {
                            matched = true;
                        } else {
                            self.pop_last_row();
                        }
                    }
                    if self.join_type == JoinType::Left && !matched {
                        self.push_combined_row(
                            side,
                            None,
                            &chunk,
                            probe_row,
                            left_col_count,
                            right_col_count,
                        );
                    }
                }
            } else {
                let probe_keys: Vec<ColumnVector> = self
                    .on
                    .iter()
                    .map(|(l_expr, r_expr)| match side {
                        BuildSide::Left => eval_expr(r_expr, &chunk),
                        BuildSide::Right => eval_expr(l_expr, &chunk),
                    })
                    .collect::<Result<Vec<_>>>()?;

                hash_key_vectors(&probe_keys, len, &mut self.probe_hashes);

                for probe_row in 0..len {
                    let pvals: Vec<ScalarValue> =
                        probe_keys.iter().map(|pk| pk.value_at(probe_row)).collect();
                    let has_null = pvals.iter().any(ScalarValue::is_null);
                    let mut matched = false;

                    if !has_null {
                        let h = self.probe_hashes[probe_row];
                        let mut cursor = self.hash_index.lookup_head(h);
                        while let Some(build_id) = cursor {
                            let br = build_id as usize;
                            let eq = pvals.iter().enumerate().all(|(ki, pv)| {
                                let bv = &self.build_key_cols[ki][br];
                                matches!(pv.partial_cmp_values(bv), Ok(Some(Ordering::Equal)))
                            });
                            if eq {
                                self.push_combined_row(
                                    side,
                                    Some(br),
                                    &chunk,
                                    probe_row,
                                    left_col_count,
                                    right_col_count,
                                );
                                if self.residual_passes_last_row()? {
                                    matched = true;
                                } else {
                                    self.pop_last_row();
                                }
                            }
                            cursor = self.hash_index.next(build_id);
                        }
                    }

                    if self.join_type == JoinType::Left && !matched {
                        self.push_combined_row(
                            side,
                            None,
                            &chunk,
                            probe_row,
                            left_col_count,
                            right_col_count,
                        );
                    }
                }
            }

            self.metrics.elapsed_ns += t0.elapsed().as_nanos() as u64;
            if let Some(out) = self.flush_output_chunk(false)? {
                return Ok(Some(out));
            }
        }

        self.flush_output_chunk(true)
    }

    fn metrics(&self) -> OperatorMetrics {
        self.metrics.clone()
    }

    fn children(&self) -> Vec<&dyn PhysicalOperator> {
        vec![self.left.as_ref(), self.right.as_ref()]
    }
}
