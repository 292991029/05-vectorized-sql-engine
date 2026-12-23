use crate::error::{EngineError, Result};
use crate::execution::column_store::{ColumnStore, resolve_vector_row};
use crate::execution::expr_eval::{eval_expr, scalars_to_vector};
use crate::execution::hash::{OpenHashIndex, hash_key_vectors};
use crate::execution::metrics::OperatorMetrics;
use crate::execution::operators::PhysicalOperator;
use crate::sql::binder::{AggCall, AggFunc, BoundExpr};
use crate::storage::Schema;
use crate::types::{
    ColumnVector, DataChunk, FlatData, IntervalValue, LogicalType, ScalarValue, VECTOR_SIZE,
    pow10_i128, rescale_decimal128,
};
use std::cmp::Ordering;
use std::collections::HashSet;
use std::time::Instant;

fn canon_float_scalar(val: &ScalarValue) -> ScalarValue {
    match val {
        ScalarValue::Float64(v) if *v == 0.0 => ScalarValue::Float64(0.0),
        ScalarValue::Float64(v) if v.is_nan() => ScalarValue::Float64(f64::NAN),
        other => other.clone(),
    }
}

/// Canonical SQL equality/hashing key for `COUNT(DISTINCT expr)` (non-NULL values only).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DistinctKey {
    Bool(bool),
    Int(i128),
    Float(u64),
    Decimal { value: i128, scale: u8 },
    Date32(i32),
    Interval(IntervalValue),
    Utf8(String),
}

impl DistinctKey {
    pub fn from_scalar(val: &ScalarValue) -> Option<Self> {
        match val {
            ScalarValue::Null => None,
            ScalarValue::Boolean(b) => Some(Self::Bool(*b)),
            ScalarValue::Int32(v) => Some(Self::Int(i128::from(*v))),
            ScalarValue::Int64(v) => Some(Self::Int(i128::from(*v))),
            ScalarValue::Float64(v) => {
                let canon = if *v == 0.0 {
                    0.0_f64.to_bits()
                } else if v.is_nan() {
                    f64::NAN.to_bits()
                } else {
                    v.to_bits()
                };
                Some(Self::Float(canon))
            }
            ScalarValue::Decimal64 { value, scale, .. } => {
                Some(Self::canonical_decimal(i128::from(*value), *scale))
            }
            ScalarValue::Decimal128 { value, scale, .. } => {
                Some(Self::canonical_decimal(*value, *scale))
            }
            ScalarValue::Date32(d) => Some(Self::Date32(*d)),
            ScalarValue::Interval(iv) => Some(Self::Interval(*iv)),
            ScalarValue::Utf8(s) => Some(Self::Utf8(s.clone())),
        }
    }

    fn canonical_decimal(mut value: i128, mut scale: u8) -> Self {
        if value == 0 {
            return Self::Decimal { value: 0, scale: 0 };
        }
        while scale > 0 && value % 10 == 0 {
            value /= 10;
            scale -= 1;
        }
        Self::Decimal { value, scale }
    }
}

#[derive(Debug, Clone)]
pub enum AggState {
    Count(i64),
    CountDistinct(HashSet<DistinctKey>),
    SumI64 { sum: i128, has_val: bool },
    SumF64 { sum: f64, has_val: bool },
    SumDec128 { sum: i128, has_val: bool, scale: u8 },
    AvgI128 { sum: i128, count: u64, scale: u8 },
    AvgF64 { sum: f64, count: u64 },
    Min(Option<ScalarValue>),
    Max(Option<ScalarValue>),
}

impl AggState {
    pub fn init(call: &AggCall) -> Self {
        let arg_ty = call
            .arg
            .as_ref()
            .map(BoundExpr::data_type)
            .unwrap_or(LogicalType::Null);
        match call.func {
            AggFunc::CountStar | AggFunc::Count => AggState::Count(0),
            AggFunc::CountDistinct => AggState::CountDistinct(HashSet::new()),
            AggFunc::Sum => match arg_ty {
                LogicalType::Decimal64 { scale, .. } | LogicalType::Decimal128 { scale, .. } => {
                    AggState::SumDec128 {
                        sum: 0,
                        has_val: false,
                        scale,
                    }
                }
                LogicalType::Float64 => AggState::SumF64 {
                    sum: 0.0,
                    has_val: false,
                },
                _ => AggState::SumI64 {
                    sum: 0,
                    has_val: false,
                },
            },
            AggFunc::Avg => match arg_ty {
                LogicalType::Decimal64 { scale, .. } | LogicalType::Decimal128 { scale, .. } => {
                    AggState::AvgI128 {
                        sum: 0,
                        count: 0,
                        scale,
                    }
                }
                _ => AggState::AvgF64 { sum: 0.0, count: 0 },
            },
            AggFunc::Min => AggState::Min(None),
            AggFunc::Max => AggState::Max(None),
        }
    }

    pub fn update(&mut self, val: &ScalarValue) -> Result<()> {
        match self {
            AggState::Count(c) => {
                if !val.is_null() {
                    *c += 1;
                }
            }
            AggState::CountDistinct(set) => {
                if let Some(key) = DistinctKey::from_scalar(val) {
                    set.insert(key);
                }
            }
            AggState::SumI64 { sum, has_val } => match val {
                ScalarValue::Null => {}
                ScalarValue::Int32(v) => {
                    *sum += i128::from(*v);
                    *has_val = true;
                }
                ScalarValue::Int64(v) => {
                    *sum += i128::from(*v);
                    *has_val = true;
                }
                other => {
                    return Err(EngineError::TypeError(format!(
                        "SUM expected integer, got {}",
                        other.logical_type()
                    )));
                }
            },
            AggState::SumF64 { sum, has_val } => match val {
                ScalarValue::Null => {}
                ScalarValue::Float64(v) => {
                    *sum += *v;
                    *has_val = true;
                }
                ScalarValue::Int32(v) => {
                    *sum += f64::from(*v);
                    *has_val = true;
                }
                ScalarValue::Int64(v) => {
                    *sum += *v as f64;
                    *has_val = true;
                }
                other => {
                    return Err(EngineError::TypeError(format!(
                        "SUM expected float, got {}",
                        other.logical_type()
                    )));
                }
            },
            AggState::SumDec128 {
                sum,
                has_val,
                scale,
            } => match val {
                ScalarValue::Null => {}
                ScalarValue::Decimal64 {
                    value, scale: s, ..
                } => {
                    let v = rescale_decimal128(i128::from(*value), *s, *scale)?;
                    *sum = sum
                        .checked_add(v)
                        .ok_or_else(|| EngineError::ExecutionError("SUM decimal128 overflow".to_string()))?;
                    *has_val = true;
                }
                ScalarValue::Decimal128 {
                    value, scale: s, ..
                } => {
                    let v = rescale_decimal128(*value, *s, *scale)?;
                    *sum = sum
                        .checked_add(v)
                        .ok_or_else(|| EngineError::ExecutionError("SUM decimal128 overflow".to_string()))?;
                    *has_val = true;
                }
                other => {
                    return Err(EngineError::TypeError(format!(
                        "SUM expected decimal, got {}",
                        other.logical_type()
                    )));
                }
            },
            AggState::AvgI128 { sum, count, scale } => match val {
                ScalarValue::Null => {}
                ScalarValue::Decimal64 {
                    value, scale: s, ..
                } => {
                    let v = rescale_decimal128(i128::from(*value), *s, *scale)?;
                    *sum = sum
                        .checked_add(v)
                        .ok_or_else(|| EngineError::ExecutionError("AVG decimal128 overflow".to_string()))?;
                    *count += 1;
                }
                ScalarValue::Decimal128 {
                    value, scale: s, ..
                } => {
                    let v = rescale_decimal128(*value, *s, *scale)?;
                    *sum = sum
                        .checked_add(v)
                        .ok_or_else(|| EngineError::ExecutionError("AVG decimal128 overflow".to_string()))?;
                    *count += 1;
                }
                other => {
                    return Err(EngineError::TypeError(format!(
                        "AVG expected decimal, got {}",
                        other.logical_type()
                    )));
                }
            },
            AggState::AvgF64 { sum, count } => match val {
                ScalarValue::Null => {}
                ScalarValue::Int32(v) => {
                    *sum += f64::from(*v);
                    *count += 1;
                }
                ScalarValue::Int64(v) => {
                    *sum += *v as f64;
                    *count += 1;
                }
                ScalarValue::Float64(v) => {
                    *sum += *v;
                    *count += 1;
                }
                other => {
                    return Err(EngineError::TypeError(format!(
                        "AVG expected numeric, got {}",
                        other.logical_type()
                    )));
                }
            },
            AggState::Min(cur) => {
                if !val.is_null() {
                    let cv = canon_float_scalar(val);
                    match cur {
                        None => *cur = Some(cv),
                        Some(existing) => {
                            if cv.total_cmp_values(existing)? == Ordering::Less {
                                *cur = Some(cv);
                            }
                        }
                    }
                }
            }
            AggState::Max(cur) => {
                if !val.is_null() {
                    let cv = canon_float_scalar(val);
                    match cur {
                        None => *cur = Some(cv),
                        Some(existing) => {
                            if cv.total_cmp_values(existing)? == Ordering::Greater {
                                *cur = Some(cv);
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[inline]
    pub fn update_count_star(&mut self) {
        if let AggState::Count(c) = self {
            *c += 1;
        }
    }

    /// Unboxed accumulator update directly from a `ColumnVector` slot (eliminates per-row `ScalarValue` boxing).
    #[inline]
    pub fn update_from_vector(&mut self, vec: &ColumnVector, row: usize) -> Result<()> {
        let (base, phys) = resolve_vector_row(vec, row);
        if let ColumnVector::Flat {
            logical_type,
            data,
            validity,
        } = base
        {
            if !validity.is_valid(phys) {
                return Ok(());
            }
            match (self, data) {
                (AggState::Count(c), _) => {
                    if !matches!(data, FlatData::Null(_)) {
                        *c += 1;
                    }
                    return Ok(());
                }
                (AggState::CountDistinct(set), FlatData::Int64(v)) => {
                    set.insert(DistinctKey::Int(i128::from(v[phys])));
                    return Ok(());
                }
                (AggState::CountDistinct(set), FlatData::Int32(v)) => {
                    set.insert(DistinctKey::Int(i128::from(v[phys])));
                    return Ok(());
                }
                (AggState::CountDistinct(set), FlatData::Date32(v)) => {
                    set.insert(DistinctKey::Date32(v[phys]));
                    return Ok(());
                }
                (AggState::CountDistinct(set), FlatData::Utf8(buf)) => {
                    set.insert(DistinctKey::Utf8(buf.get_string(phys)));
                    return Ok(());
                }
                (AggState::SumI64 { sum, has_val }, FlatData::Int64(v)) => {
                    *sum += i128::from(v[phys]);
                    *has_val = true;
                    return Ok(());
                }
                (AggState::SumI64 { sum, has_val }, FlatData::Int32(v)) => {
                    *sum += i128::from(v[phys]);
                    *has_val = true;
                    return Ok(());
                }
                (AggState::SumF64 { sum, has_val }, FlatData::Float64(v)) => {
                    *sum += v[phys];
                    *has_val = true;
                    return Ok(());
                }
                (
                    AggState::SumDec128 {
                        sum,
                        has_val,
                        scale,
                    },
                    FlatData::Decimal64(v),
                ) if matches!(logical_type, LogicalType::Decimal64 { scale: s, .. } if s == scale) =>
                {
                    *sum = sum
                        .checked_add(i128::from(v[phys]))
                        .ok_or_else(|| EngineError::ExecutionError("SUM decimal128 overflow".to_string()))?;
                    *has_val = true;
                    return Ok(());
                }
                (
                    AggState::SumDec128 {
                        sum,
                        has_val,
                        scale,
                    },
                    FlatData::Decimal128(v),
                ) if matches!(logical_type, LogicalType::Decimal128 { scale: s, .. } if s == scale) =>
                {
                    *sum = sum
                        .checked_add(v[phys])
                        .ok_or_else(|| EngineError::ExecutionError("SUM decimal128 overflow".to_string()))?;
                    *has_val = true;
                    return Ok(());
                }
                (AggState::AvgI128 { sum, count, scale }, FlatData::Decimal64(v))
                    if matches!(logical_type, LogicalType::Decimal64 { scale: s, .. } if s == scale) =>
                {
                    *sum = sum
                        .checked_add(i128::from(v[phys]))
                        .ok_or_else(|| EngineError::ExecutionError("AVG decimal128 overflow".to_string()))?;
                    *count += 1;
                    return Ok(());
                }
                (AggState::AvgI128 { sum, count, scale }, FlatData::Decimal128(v))
                    if matches!(logical_type, LogicalType::Decimal128 { scale: s, .. } if s == scale) =>
                {
                    *sum = sum
                        .checked_add(v[phys])
                        .ok_or_else(|| EngineError::ExecutionError("AVG decimal128 overflow".to_string()))?;
                    *count += 1;
                    return Ok(());
                }
                (AggState::AvgF64 { sum, count }, FlatData::Float64(v)) => {
                    *sum += v[phys];
                    *count += 1;
                    return Ok(());
                }
                (AggState::AvgF64 { sum, count }, FlatData::Int64(v)) => {
                    *sum += v[phys] as f64;
                    *count += 1;
                    return Ok(());
                }
                (state, _) => {
                    return state.update(&base.value_at(phys));
                }
            }
        }
        self.update(&vec.value_at(row))
    }

    pub fn merge(&mut self, other: &AggState) -> Result<()> {
        match (self, other) {
            (AggState::Count(a), AggState::Count(b)) => *a += *b,
            (AggState::CountDistinct(a), AggState::CountDistinct(b)) => {
                for k in b {
                    a.insert(k.clone());
                }
            }
            (
                AggState::SumI64 {
                    sum: sa,
                    has_val: ha,
                },
                AggState::SumI64 {
                    sum: sb,
                    has_val: hb,
                },
            ) => {
                if *hb {
                    *sa += *sb;
                    *ha = true;
                }
            }
            (
                AggState::SumF64 {
                    sum: sa,
                    has_val: ha,
                },
                AggState::SumF64 {
                    sum: sb,
                    has_val: hb,
                },
            ) => {
                if *hb {
                    *sa += *sb;
                    *ha = true;
                }
            }
            (
                AggState::SumDec128 {
                    sum: sa,
                    has_val: ha,
                    scale: sca,
                },
                AggState::SumDec128 {
                    sum: sb,
                    has_val: hb,
                    scale: scb,
                },
            ) => {
                if *hb {
                    let b = rescale_decimal128(*sb, *scb, *sca)?;
                    *sa = sa.checked_add(b).ok_or_else(|| {
                        EngineError::ExecutionError("SUM decimal128 merge overflow".to_string())
                    })?;
                    *ha = true;
                }
            }
            (
                AggState::AvgI128 {
                    sum: sa,
                    count: ca,
                    scale: sca,
                },
                AggState::AvgI128 {
                    sum: sb,
                    count: cb,
                    scale: scb,
                },
            ) => {
                if *cb > 0 {
                    let b = rescale_decimal128(*sb, *scb, *sca)?;
                    *sa = sa.checked_add(b).ok_or_else(|| {
                        EngineError::ExecutionError("AVG decimal128 merge overflow".to_string())
                    })?;
                    *ca += *cb;
                }
            }
            (
                AggState::AvgF64 {
                    sum: sa,
                    count: ca,
                },
                AggState::AvgF64 {
                    sum: sb,
                    count: cb,
                },
            ) => {
                *sa += *sb;
                *ca += *cb;
            }
            (AggState::Min(a), AggState::Min(Some(bv))) => {
                let cv = canon_float_scalar(bv);
                match a {
                    None => *a = Some(cv),
                    Some(av) => {
                        if cv.total_cmp_values(av)? == Ordering::Less {
                            *a = Some(cv);
                        }
                    }
                }
            }
            (AggState::Min(_), AggState::Min(None)) => {}
            (AggState::Max(a), AggState::Max(Some(bv))) => {
                let cv = canon_float_scalar(bv);
                match a {
                    None => *a = Some(cv),
                    Some(av) => {
                        if cv.total_cmp_values(av)? == Ordering::Greater {
                            *a = Some(cv);
                        }
                    }
                }
            }
            (AggState::Max(_), AggState::Max(None)) => {}
            _ => {
                return Err(EngineError::ExecutionError(
                    "incompatible aggregate states in merge".to_string(),
                ));
            }
        }
        Ok(())
    }

    pub fn finalize(&self, return_type: &LogicalType) -> Result<ScalarValue> {
        match self {
            AggState::Count(c) => Ok(ScalarValue::Int64(*c)),
            AggState::CountDistinct(set) => Ok(ScalarValue::Int64(set.len() as i64)),
            AggState::SumI64 { sum, has_val } => {
                if !*has_val {
                    Ok(ScalarValue::Null)
                } else {
                    let v = i64::try_from(*sum).map_err(|_| {
                        EngineError::ExecutionError("SUM INT64 overflow".to_string())
                    })?;
                    Ok(ScalarValue::Int64(v))
                }
            }
            AggState::SumF64 { sum, has_val } => {
                if !*has_val {
                    Ok(ScalarValue::Null)
                } else {
                    Ok(ScalarValue::Float64(*sum))
                }
            }
            AggState::SumDec128 {
                sum,
                has_val,
                scale,
            } => {
                if !*has_val {
                    Ok(ScalarValue::Null)
                } else {
                    let (p, s) = match return_type {
                        LogicalType::Decimal128 { precision, scale } => (*precision, *scale),
                        _ => (38, *scale),
                    };
                    let val = rescale_decimal128(*sum, *scale, s)?;
                    Ok(ScalarValue::Decimal128 {
                        value: val,
                        precision: p,
                        scale: s,
                    })
                }
            }
            AggState::AvgI128 { sum, count, scale } => {
                if *count == 0 {
                    Ok(ScalarValue::Null)
                } else {
                    let div = (pow10_i128(*scale)? as f64) * (*count as f64);
                    Ok(ScalarValue::Float64((*sum as f64) / div))
                }
            }
            AggState::AvgF64 { sum, count } => {
                if *count == 0 {
                    Ok(ScalarValue::Null)
                } else {
                    Ok(ScalarValue::Float64(*sum / (*count as f64)))
                }
            }
            AggState::Min(v) | AggState::Max(v) => Ok(v.clone().unwrap_or(ScalarValue::Null)),
        }
    }
}

pub struct VectorizedHashAggregate {
    group_by: Vec<BoundExpr>,
    aggs: Vec<AggCall>,
    output_schema: Schema,
    child: Box<dyn PhysicalOperator>,
    results: Vec<DataChunk>,
    emit_idx: usize,
    materialized: bool,
    metrics: OperatorMetrics,
}

impl VectorizedHashAggregate {
    pub fn new(
        group_by: Vec<BoundExpr>,
        aggs: Vec<AggCall>,
        output_schema: Schema,
        child: Box<dyn PhysicalOperator>,
    ) -> Self {
        Self {
            group_by,
            aggs,
            output_schema,
            child,
            results: Vec::new(),
            emit_idx: 0,
            materialized: false,
            metrics: OperatorMetrics::default(),
        }
    }

    fn compute_all(&mut self) -> Result<()> {
        if self.group_by.is_empty() {
            // Fast path: GlobalAggregate (no hash table + unboxed flat loops!)
            let mut states: Vec<AggState> = self.aggs.iter().map(AggState::init).collect();
            while let Some(chunk) = self.child.next_chunk()? {
                let t0 = Instant::now();
                let len = chunk.len();
                self.metrics.rows_in += len as u64;
                crate::execution::pipeline::update_global_states(&mut states, &self.aggs, &chunk)?;
                self.metrics.elapsed_ns += t0.elapsed().as_nanos() as u64;
            }

            let t0 = Instant::now();
            let mut cols = Vec::with_capacity(self.aggs.len());
            for (ai, state) in states.iter().enumerate() {
                let ret_ty = &self.output_schema.columns[ai].data_type;
                let val = state.finalize(ret_ty)?;
                cols.push(scalars_to_vector(vec![val], ret_ty)?);
            }
            let chunk = DataChunk::new(cols, 1)?;
            self.metrics.elapsed_ns += t0.elapsed().as_nanos() as u64;
            self.metrics.rows_out = 1;
            self.metrics.batches_out = 1;
            self.results = vec![chunk];
            return Ok(());
        }

        // Grouped path using open-addressing hash table + unboxed `ColumnStore` keys (zero Vec<ScalarValue>!).
        let num_groups_cols = self.group_by.len();
        let num_aggs = self.aggs.len();
        let mut table = OpenHashIndex::with_capacity(128);
        let mut group_hashes: Vec<u64> = Vec::new();
        let mut group_keys: Vec<ColumnStore> = (0..num_groups_cols)
            .map(|ci| ColumnStore::new(self.output_schema.columns[ci].data_type.clone()))
            .collect();
        let mut group_states: Vec<Vec<AggState>> = Vec::new();
        let mut batch_hashes: Vec<u64> = Vec::new();

        while let Some(chunk) = self.child.next_chunk()? {
            let t0 = Instant::now();
            let len = chunk.len();
            self.metrics.rows_in += len as u64;

            let key_vecs: Vec<ColumnVector> = self
                .group_by
                .iter()
                .map(|e| eval_expr(e, &chunk))
                .collect::<Result<Vec<_>>>()?;
            let arg_vecs: Vec<Option<ColumnVector>> = self
                .aggs
                .iter()
                .map(|a| a.arg.as_ref().map(|e| eval_expr(e, &chunk)).transpose())
                .collect::<Result<Vec<_>>>()?;

            hash_key_vectors(&key_vecs, len, &mut batch_hashes);

            for (row, &h) in batch_hashes.iter().enumerate().take(len) {
                let next_id = group_hashes.len() as u32;
                let (gid, is_new) = table.find_or_insert(h, next_id, &group_hashes, |entry_id| {
                    let er = entry_id as usize;
                    group_keys
                        .iter()
                        .zip(key_vecs.iter())
                        .all(|(ks, kv)| ks.eq_with_vector(er, kv, row, true))
                });
                if is_new {
                    group_hashes.push(h);
                    for (ks, kv) in group_keys.iter_mut().zip(key_vecs.iter()) {
                        ks.push_from_vector(kv, row)?;
                    }
                    group_states.push(self.aggs.iter().map(AggState::init).collect());
                }

                let states = &mut group_states[gid as usize];
                for ai in 0..num_aggs {
                    if self.aggs[ai].func == AggFunc::CountStar {
                        states[ai].update_count_star();
                    } else if let Some(ref vec) = arg_vecs[ai] {
                        states[ai].update_from_vector(vec, row)?;
                    }
                }
            }
            self.metrics.elapsed_ns += t0.elapsed().as_nanos() as u64;
        }

        // Pack groups directly from unboxed ColumnStore into DataChunks of VECTOR_SIZE.
        let t0 = Instant::now();
        let total_groups = group_hashes.len();
        let mut start = 0usize;
        while start < total_groups {
            let end = (start + VECTOR_SIZE).min(total_groups);
            let batch_len = end - start;
            let mut cols = Vec::with_capacity(num_groups_cols + num_aggs);

            for ks in &group_keys {
                cols.push(ks.slice_to_vector(start, end));
            }
            for ai in 0..num_aggs {
                let ty = &self.output_schema.columns[num_groups_cols + ai].data_type;
                let mut vals = Vec::with_capacity(batch_len);
                for states in group_states.iter().take(end).skip(start) {
                    vals.push(states[ai].finalize(ty)?);
                }
                cols.push(scalars_to_vector(vals, ty)?);
            }

            let chunk = DataChunk::new(cols, batch_len)?;
            self.metrics.rows_out += chunk.len() as u64;
            self.metrics.batches_out += 1;
            self.results.push(chunk);
            start = end;
        }
        self.metrics.elapsed_ns += t0.elapsed().as_nanos() as u64;
        Ok(())
    }
}

/// SQL `GROUP BY` equality treats `NULL == NULL` as equal.
pub fn keys_equal_for_group(a: &[ScalarValue], b: &[ScalarValue]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    for (x, y) in a.iter().zip(b.iter()) {
        if x.is_null() && y.is_null() {
            continue;
        }
        if x.is_null() || y.is_null() {
            return false;
        }
        if !matches!(x.total_cmp_values(y), Ok(Ordering::Equal)) {
            return false;
        }
    }
    true
}

impl PhysicalOperator for VectorizedHashAggregate {
    fn name(&self) -> &str {
        if self.group_by.is_empty() {
            "GlobalAggregate"
        } else {
            "HashAggregate"
        }
    }

    fn detail(&self) -> String {
        let agg_names: Vec<String> = self.aggs.iter().map(|a| a.display_name()).collect();
        format!(
            "group_by={}, aggs=[{}]",
            self.group_by.len(),
            agg_names.join(", ")
        )
    }

    fn schema(&self) -> &Schema {
        &self.output_schema
    }

    fn open(&mut self) -> Result<()> {
        self.results.clear();
        self.emit_idx = 0;
        self.materialized = false;
        self.metrics = OperatorMetrics::default();
        self.child.open()
    }

    fn next_chunk(&mut self) -> Result<Option<DataChunk>> {
        if !self.materialized {
            self.compute_all()?;
            self.materialized = true;
        }
        if self.emit_idx >= self.results.len() {
            return Ok(None);
        }
        let chunk = self.results[self.emit_idx].clone();
        self.emit_idx += 1;
        Ok(Some(chunk))
    }

    fn metrics(&self) -> OperatorMetrics {
        self.metrics.clone()
    }

    fn children(&self) -> Vec<&dyn PhysicalOperator> {
        vec![self.child.as_ref()]
    }
}
