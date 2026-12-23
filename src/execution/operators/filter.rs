use crate::error::Result;
use crate::execution::expr_eval::eval_expr;
use crate::execution::metrics::OperatorMetrics;
use crate::execution::operators::PhysicalOperator;
use crate::execution::simd::{
    SimdCmpOp, filter_f64, filter_f64_with_sel, filter_i32, filter_i32_with_sel, filter_i64,
    filter_i64_with_sel, filter_utf8_eq_with_sel,
};
use crate::planner::optimizer::split_conjunction;
use crate::sql::ast::BinaryOp;
use crate::sql::binder::BoundExpr;
use crate::storage::Schema;
use crate::types::{
    ColumnVector, DataChunk, FlatData, LogicalType, ScalarValue, SelectionVector, rescale_decimal,
};
use std::time::Instant;

pub struct VectorizedFilter {
    predicate: BoundExpr,
    conjuncts: Vec<BoundExpr>,
    child: Box<dyn PhysicalOperator>,
    metrics: OperatorMetrics,
}

impl VectorizedFilter {
    pub fn new(predicate: BoundExpr, child: Box<dyn PhysicalOperator>) -> Self {
        let mut conjuncts = Vec::new();
        split_conjunction(predicate.clone(), &mut conjuncts);
        Self {
            predicate,
            conjuncts,
            child,
            metrics: OperatorMetrics::default(),
        }
    }
}

/// Applies CNF filter conjuncts to `chunk` using AVX2 SIMD kernels on `AllValid` flat columns
/// and zero-copy `SelectionVector` composition. Returns `true` if `chunk.len() > 0`.
pub fn apply_filter_to_chunk(conjuncts: &[BoundExpr], chunk: &mut DataChunk) -> Result<bool> {
    let mut hits = Vec::with_capacity(chunk.len());
    for conj in conjuncts {
        if chunk.is_empty() {
            return Ok(false);
        }
        if let Some(matched) = try_simd_conjunct(conj, chunk, &mut hits)? {
            if !matched {
                return Ok(false);
            }
            continue;
        }

        // General fallback (3VL, nullable columns, complex expressions)
        let in_rows = chunk.len();
        let pred_vec = eval_expr(conj, chunk)?;
        match &pred_vec {
            ColumnVector::Constant { value, .. } => {
                if !matches!(value, ScalarValue::Boolean(true)) {
                    return Ok(false);
                }
            }
            ColumnVector::Flat {
                data: FlatData::Bool(bits),
                validity,
                ..
            } if validity.is_all_valid() => {
                hits.clear();
                for (i, &b) in bits.iter().take(in_rows).enumerate() {
                    if b != 0 {
                        hits.push(i as u32);
                    }
                }
                if hits.is_empty() {
                    return Ok(false);
                }
                if hits.len() < in_rows {
                    chunk.apply_selection(SelectionVector::new(hits.clone()))?;
                }
            }
            other => {
                hits.clear();
                for i in 0..in_rows {
                    if matches!(other.value_at(i), ScalarValue::Boolean(true)) {
                        hits.push(i as u32);
                    }
                }
                if hits.is_empty() {
                    return Ok(false);
                }
                if hits.len() < in_rows {
                    chunk.apply_selection(SelectionVector::new(hits.clone()))?;
                }
            }
        }
    }
    Ok(!chunk.is_empty())
}

fn try_simd_conjunct(
    conj: &BoundExpr,
    chunk: &mut DataChunk,
    hits: &mut Vec<u32>,
) -> Result<Option<bool>> {
    let BoundExpr::BinaryOp {
        left, op, right, ..
    } = conj
    else {
        return Ok(None);
    };
    let Some(base_op) = SimdCmpOp::from_binary_op(*op) else {
        return Ok(None);
    };

    let (col_idx, cmp_op, lit) = match (left.as_ref(), right.as_ref()) {
        (BoundExpr::ColumnRef { index, .. }, BoundExpr::Literal(v)) => (*index, base_op, v),
        (BoundExpr::Literal(v), BoundExpr::ColumnRef { index, .. }) => (*index, base_op.flip(), v),
        _ => return Ok(None),
    };
    if lit.is_null() {
        return Ok(Some(false));
    }

    let Some(col) = chunk.columns.get(col_idx) else {
        return Ok(None);
    };
    let ColumnVector::Flat {
        logical_type,
        data,
        validity,
    } = col
    else {
        return Ok(None);
    };
    if !validity.is_all_valid() {
        return Ok(None);
    }

    let in_rows = chunk.len();
    let sel_slice = chunk.selection().map(SelectionVector::as_slice);

    let handled = match (data, lit) {
        (FlatData::Int32(vals), ScalarValue::Int32(rhs)) => {
            match sel_slice {
                Some(sel) => filter_i32_with_sel(vals, sel, *rhs, cmp_op, hits),
                None => filter_i32(&vals[..in_rows], *rhs, cmp_op, hits),
            }
            true
        }
        (FlatData::Date32(vals), ScalarValue::Date32(rhs)) => {
            match sel_slice {
                Some(sel) => filter_i32_with_sel(vals, sel, *rhs, cmp_op, hits),
                None => filter_i32(&vals[..in_rows], *rhs, cmp_op, hits),
            }
            true
        }
        (FlatData::Int64(vals), ScalarValue::Int64(rhs)) => {
            match sel_slice {
                Some(sel) => filter_i64_with_sel(vals, sel, *rhs, cmp_op, hits),
                None => filter_i64(&vals[..in_rows], *rhs, cmp_op, hits),
            }
            true
        }
        (
            FlatData::Decimal64(vals),
            ScalarValue::Decimal64 {
                value: rv,
                scale: rs,
                ..
            },
        ) => {
            if let LogicalType::Decimal64 { scale: cs, .. } = logical_type {
                let Ok(rhs_scaled) = rescale_decimal(*rv, *rs, *cs) else {
                    return Ok(None);
                };
                match sel_slice {
                    Some(sel) => filter_i64_with_sel(vals, sel, rhs_scaled, cmp_op, hits),
                    None => filter_i64(&vals[..in_rows], rhs_scaled, cmp_op, hits),
                }
                true
            } else {
                false
            }
        }
        (FlatData::Float64(vals), ScalarValue::Float64(rhs)) => {
            match sel_slice {
                Some(sel) => filter_f64_with_sel(vals, sel, *rhs, cmp_op, hits),
                None => filter_f64(&vals[..in_rows], *rhs, cmp_op, hits),
            }
            true
        }
        (FlatData::Utf8(buf), ScalarValue::Utf8(rhs))
            if matches!(cmp_op, SimdCmpOp::Eq | SimdCmpOp::NotEq) =>
        {
            filter_utf8_eq_with_sel(
                buf,
                sel_slice,
                in_rows,
                rhs.as_bytes(),
                cmp_op == SimdCmpOp::NotEq,
                hits,
            );
            true
        }
        _ => false,
    };

    if !handled {
        return Ok(None);
    }
    if hits.is_empty() {
        return Ok(Some(false));
    }
    if hits.len() < in_rows {
        chunk.apply_selection(SelectionVector::new(hits.clone()))?;
    }
    Ok(Some(true))
}

impl PhysicalOperator for VectorizedFilter {
    fn name(&self) -> &str {
        "VectorizedFilter"
    }

    fn detail(&self) -> String {
        crate::planner::explain::format_bound_expr(&self.predicate)
    }

    fn schema(&self) -> &Schema {
        self.child.schema()
    }

    fn open(&mut self) -> Result<()> {
        self.metrics = OperatorMetrics::default();
        self.child.open()
    }

    fn next_chunk(&mut self) -> Result<Option<DataChunk>> {
        loop {
            let Some(mut chunk) = self.child.next_chunk()? else {
                return Ok(None);
            };
            let t0 = Instant::now();
            let in_rows = chunk.len();
            self.metrics.rows_in += in_rows as u64;

            let matched = apply_filter_to_chunk(&self.conjuncts, &mut chunk)?;

            self.metrics.elapsed_ns += t0.elapsed().as_nanos() as u64;
            if matched {
                self.metrics.rows_out += chunk.len() as u64;
                self.metrics.batches_out += 1;
                return Ok(Some(chunk));
            }
        }
    }

    fn metrics(&self) -> OperatorMetrics {
        self.metrics.clone()
    }

    fn children(&self) -> Vec<&dyn PhysicalOperator> {
        vec![self.child.as_ref()]
    }
}

/// Suppress unused import warning on non-x86_64 targets.
#[allow(dead_code)]
fn _check_binop(_: BinaryOp) {}
