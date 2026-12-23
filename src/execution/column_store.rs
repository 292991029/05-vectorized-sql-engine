use crate::error::{EngineError, Result};
use crate::types::scalar::cmp_f64_sql;
use crate::types::{
    ColumnVector, FlatData, IntervalValue, LogicalType, ScalarValue, StringBuffer, ValidityMask,
    rescale_decimal, rescale_decimal128,
};
use std::cmp::Ordering;

#[inline]
fn canon_f64(x: f64) -> f64 {
    if x == 0.0 {
        0.0
    } else if x.is_nan() {
        f64::NAN
    } else {
        x
    }
}

#[inline]
fn decimal_scales_match(a: &LogicalType, b: &LogicalType) -> bool {
    match (a, b) {
        (LogicalType::Decimal64 { scale: s1, .. }, LogicalType::Decimal64 { scale: s2, .. }) => {
            s1 == s2
        }
        (LogicalType::Decimal128 { scale: s1, .. }, LogicalType::Decimal128 { scale: s2, .. }) => {
            s1 == s2
        }
        _ => true,
    }
}

/// Unboxed growable columnar storage used by grouped `HashAggregate` key tables
/// and `HashJoin` build tables to eliminate per-row `Vec<ScalarValue>` allocations.
#[derive(Debug, Clone)]
pub struct ColumnStore {
    logical_type: LogicalType,
    data: StoreData,
    /// `None` means all rows are valid (fast path); otherwise `1` = valid, `0` = null.
    validity: Option<Vec<u8>>,
}

#[derive(Debug, Clone)]
enum StoreData {
    Bool(Vec<u8>),
    Int32(Vec<i32>),
    Int64(Vec<i64>),
    Float64(Vec<f64>),
    Decimal64(Vec<i64>),
    Decimal128(Vec<i128>),
    Date32(Vec<i32>),
    Interval(Vec<IntervalValue>),
    Utf8(StringBuffer),
    Null(usize),
}

impl StoreData {
    fn new(ty: &LogicalType) -> Self {
        match ty {
            LogicalType::Boolean => Self::Bool(Vec::new()),
            LogicalType::Int32 => Self::Int32(Vec::new()),
            LogicalType::Int64 => Self::Int64(Vec::new()),
            LogicalType::Float64 => Self::Float64(Vec::new()),
            LogicalType::Decimal64 { .. } => Self::Decimal64(Vec::new()),
            LogicalType::Decimal128 { .. } => Self::Decimal128(Vec::new()),
            LogicalType::Date32 => Self::Date32(Vec::new()),
            LogicalType::Interval => Self::Interval(Vec::new()),
            LogicalType::Utf8 => Self::Utf8(StringBuffer::new()),
            LogicalType::Null => Self::Null(0),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Bool(v) => v.len(),
            Self::Int32(v) => v.len(),
            Self::Int64(v) => v.len(),
            Self::Float64(v) => v.len(),
            Self::Decimal64(v) => v.len(),
            Self::Decimal128(v) => v.len(),
            Self::Date32(v) => v.len(),
            Self::Interval(v) => v.len(),
            Self::Utf8(b) => b.len(),
            Self::Null(n) => *n,
        }
    }

    fn push_default(&mut self) {
        match self {
            Self::Bool(v) => v.push(0),
            Self::Int32(v) => v.push(0),
            Self::Int64(v) => v.push(0),
            Self::Float64(v) => v.push(0.0),
            Self::Decimal64(v) => v.push(0),
            Self::Decimal128(v) => v.push(0),
            Self::Date32(v) => v.push(0),
            Self::Interval(v) => v.push(IntervalValue::from_days(0)),
            Self::Utf8(b) => b.push_empty(),
            Self::Null(n) => *n += 1,
        }
    }
}

impl ColumnStore {
    pub fn new(logical_type: LogicalType) -> Self {
        let data = StoreData::new(&logical_type);
        Self {
            logical_type,
            data,
            validity: None,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.data.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn logical_type(&self) -> &LogicalType {
        &self.logical_type
    }

    #[inline]
    pub fn is_valid(&self, row: usize) -> bool {
        if matches!(self.data, StoreData::Null(_)) {
            return false;
        }
        match &self.validity {
            None => true,
            Some(v) => v.get(row).copied().unwrap_or(0) != 0,
        }
    }

    #[inline]
    fn mark_valid(&mut self) {
        if let Some(v) = &mut self.validity {
            v.push(1);
        }
    }

    #[inline]
    fn mark_null(&mut self, cur_len: usize) {
        let v = self.validity.get_or_insert_with(|| vec![1_u8; cur_len]);
        v.push(0);
    }

    pub fn push_null(&mut self) {
        let cur = self.len();
        self.data.push_default();
        if !matches!(self.data, StoreData::Null(_)) {
            self.mark_null(cur);
        }
    }

    pub fn push_scalar(&mut self, val: &ScalarValue) -> Result<()> {
        if val.is_null() {
            self.push_null();
            return Ok(());
        }
        match (&mut self.data, val) {
            (StoreData::Bool(v), ScalarValue::Boolean(b)) => v.push(u8::from(*b)),
            (StoreData::Int32(v), ScalarValue::Int32(x)) => v.push(*x),
            (StoreData::Int64(v), ScalarValue::Int64(x)) => v.push(*x),
            (StoreData::Float64(v), ScalarValue::Float64(x)) => v.push(canon_f64(*x)),
            (
                StoreData::Decimal64(v),
                ScalarValue::Decimal64 {
                    value, scale: fs, ..
                },
            ) => {
                let ts = match self.logical_type {
                    LogicalType::Decimal64 { scale, .. } => scale,
                    _ => *fs,
                };
                v.push(rescale_decimal(*value, *fs, ts)?);
            }
            (
                StoreData::Decimal128(v),
                ScalarValue::Decimal128 {
                    value, scale: fs, ..
                },
            ) => {
                let ts = match self.logical_type {
                    LogicalType::Decimal128 { scale, .. } => scale,
                    _ => *fs,
                };
                v.push(rescale_decimal128(*value, *fs, ts)?);
            }
            (
                StoreData::Decimal128(v),
                ScalarValue::Decimal64 {
                    value, scale: fs, ..
                },
            ) => {
                let ts = match self.logical_type {
                    LogicalType::Decimal128 { scale, .. } => scale,
                    _ => *fs,
                };
                v.push(rescale_decimal128(i128::from(*value), *fs, ts)?);
            }
            (StoreData::Date32(v), ScalarValue::Date32(x)) => v.push(*x),
            (StoreData::Interval(v), ScalarValue::Interval(x)) => v.push(*x),
            (StoreData::Utf8(b), ScalarValue::Utf8(s)) => b.push(s),
            (StoreData::Null(n), _) => {
                *n += 1;
                return Ok(());
            }
            _ => {
                let casted = val.cast_to(&self.logical_type)?;
                return self.push_scalar(&casted);
            }
        }
        self.mark_valid();
        Ok(())
    }

    /// Appends row `row` from `vec` without boxing into `ScalarValue` on common typed paths.
    #[inline]
    pub fn push_from_vector(&mut self, vec: &ColumnVector, row: usize) -> Result<()> {
        let (base, phys) = resolve_vector_row(vec, row);
        match base {
            ColumnVector::Constant { value, .. } => {
                self.push_scalar(value)?;
            }
            ColumnVector::Flat {
                logical_type,
                data,
                validity,
            } => {
                if matches!(data, FlatData::Null(_)) || !validity.is_valid(phys) {
                    self.push_null();
                    return Ok(());
                }
                let scales_ok = decimal_scales_match(&self.logical_type, logical_type);
                let matched = match (&mut self.data, data) {
                    (StoreData::Bool(dst), FlatData::Bool(src)) => {
                        dst.push(src[phys]);
                        true
                    }
                    (StoreData::Int32(dst), FlatData::Int32(src)) => {
                        dst.push(src[phys]);
                        true
                    }
                    (StoreData::Int64(dst), FlatData::Int64(src)) => {
                        dst.push(src[phys]);
                        true
                    }
                    (StoreData::Float64(dst), FlatData::Float64(src)) => {
                        dst.push(canon_f64(src[phys]));
                        true
                    }
                    (StoreData::Decimal64(dst), FlatData::Decimal64(src)) if scales_ok => {
                        dst.push(src[phys]);
                        true
                    }
                    (StoreData::Decimal128(dst), FlatData::Decimal128(src)) if scales_ok => {
                        dst.push(src[phys]);
                        true
                    }
                    (StoreData::Date32(dst), FlatData::Date32(src)) => {
                        dst.push(src[phys]);
                        true
                    }
                    (StoreData::Interval(dst), FlatData::Interval(src)) => {
                        dst.push(src[phys]);
                        true
                    }
                    (StoreData::Utf8(dst), FlatData::Utf8(src)) => {
                        dst.push_view(src.views[phys], &src.arena);
                        true
                    }
                    (StoreData::Null(n), _) => {
                        *n += 1;
                        return Ok(());
                    }
                    _ => false,
                };
                if matched {
                    self.mark_valid();
                } else {
                    let sv = base.value_at(phys);
                    self.push_scalar(&sv)?;
                }
            }
            ColumnVector::Dictionary { .. } => {
                let sv = vec.value_at(row);
                self.push_scalar(&sv)?;
            }
        }
        Ok(())
    }

    /// Appends row `row` directly from another `ColumnStore` (used during parallel group merge).
    #[inline]
    pub fn push_from_store(&mut self, other: &ColumnStore, row: usize) -> Result<()> {
        if !other.is_valid(row) {
            self.push_null();
            return Ok(());
        }
        let scales_ok = decimal_scales_match(&self.logical_type, &other.logical_type);
        let matched = match (&mut self.data, &other.data) {
            (StoreData::Bool(d), StoreData::Bool(s)) => {
                d.push(s[row]);
                true
            }
            (StoreData::Int32(d), StoreData::Int32(s)) => {
                d.push(s[row]);
                true
            }
            (StoreData::Int64(d), StoreData::Int64(s)) => {
                d.push(s[row]);
                true
            }
            (StoreData::Float64(d), StoreData::Float64(s)) => {
                d.push(canon_f64(s[row]));
                true
            }
            (StoreData::Decimal64(d), StoreData::Decimal64(s)) if scales_ok => {
                d.push(s[row]);
                true
            }
            (StoreData::Decimal128(d), StoreData::Decimal128(s)) if scales_ok => {
                d.push(s[row]);
                true
            }
            (StoreData::Date32(d), StoreData::Date32(s)) => {
                d.push(s[row]);
                true
            }
            (StoreData::Interval(d), StoreData::Interval(s)) => {
                d.push(s[row]);
                true
            }
            (StoreData::Utf8(d), StoreData::Utf8(s)) => {
                d.push_view(s.views[row], &s.arena);
                true
            }
            (StoreData::Null(n), _) => {
                *n += 1;
                return Ok(());
            }
            _ => false,
        };
        if matched {
            self.mark_valid();
        } else {
            let sv = other.value_at(row);
            self.push_scalar(&sv)?;
        }
        Ok(())
    }

    /// Bulk appends all logical rows from a `DataChunk` column vector into this store.
    pub fn push_chunk_column(
        &mut self,
        vec: &ColumnVector,
        len: usize,
        sel: Option<&[u32]>,
    ) -> Result<()> {
        if let Some(indices) = sel {
            for &phys in indices.iter().take(len) {
                self.push_from_vector(vec, phys as usize)?;
            }
            return Ok(());
        }
        // Fast path: flat all-valid matching column copy.
        if let ColumnVector::Flat {
            logical_type,
            data,
            validity,
        } = vec
            && validity.is_all_valid()
            && self.validity.is_none()
        {
            let scales_ok = decimal_scales_match(&self.logical_type, logical_type);
            match (&mut self.data, data) {
                (StoreData::Bool(d), FlatData::Bool(s)) => {
                    d.extend_from_slice(&s[..len]);
                    return Ok(());
                }
                (StoreData::Int32(d), FlatData::Int32(s)) => {
                    d.extend_from_slice(&s[..len]);
                    return Ok(());
                }
                (StoreData::Int64(d), FlatData::Int64(s)) => {
                    d.extend_from_slice(&s[..len]);
                    return Ok(());
                }
                (StoreData::Float64(d), FlatData::Float64(s)) => {
                    d.extend(s[..len].iter().copied().map(canon_f64));
                    return Ok(());
                }
                (StoreData::Decimal64(d), FlatData::Decimal64(s)) if scales_ok => {
                    d.extend_from_slice(&s[..len]);
                    return Ok(());
                }
                (StoreData::Decimal128(d), FlatData::Decimal128(s)) if scales_ok => {
                    d.extend_from_slice(&s[..len]);
                    return Ok(());
                }
                (StoreData::Date32(d), FlatData::Date32(s)) => {
                    d.extend_from_slice(&s[..len]);
                    return Ok(());
                }
                (StoreData::Interval(d), FlatData::Interval(s)) => {
                    d.extend_from_slice(&s[..len]);
                    return Ok(());
                }
                (StoreData::Utf8(d), FlatData::Utf8(s)) => {
                    for &view in s.views.iter().take(len) {
                        d.push_view(view, &s.arena);
                    }
                    return Ok(());
                }
                _ => {}
            }
        }
        for row in 0..len {
            self.push_from_vector(vec, row)?;
        }
        Ok(())
    }

    pub fn value_at(&self, row: usize) -> ScalarValue {
        if !self.is_valid(row) {
            return ScalarValue::Null;
        }
        match &self.data {
            StoreData::Bool(v) => ScalarValue::Boolean(v[row] != 0),
            StoreData::Int32(v) => ScalarValue::Int32(v[row]),
            StoreData::Int64(v) => ScalarValue::Int64(v[row]),
            StoreData::Float64(v) => ScalarValue::Float64(v[row]),
            StoreData::Decimal64(v) => {
                let (precision, scale) = match self.logical_type {
                    LogicalType::Decimal64 { precision, scale } => (precision, scale),
                    _ => (18, 0),
                };
                ScalarValue::Decimal64 {
                    value: v[row],
                    precision,
                    scale,
                }
            }
            StoreData::Decimal128(v) => {
                let (precision, scale) = match self.logical_type {
                    LogicalType::Decimal128 { precision, scale } => (precision, scale),
                    _ => (38, 0),
                };
                ScalarValue::Decimal128 {
                    value: v[row],
                    precision,
                    scale,
                }
            }
            StoreData::Date32(v) => ScalarValue::Date32(v[row]),
            StoreData::Interval(v) => ScalarValue::Interval(v[row]),
            StoreData::Utf8(b) => ScalarValue::Utf8(b.get_string(row)),
            StoreData::Null(_) => ScalarValue::Null,
        }
    }

    /// Unboxed equality between `self[store_row]` and `vec[vec_row]`.
    /// Set `null_eq = true` for `GROUP BY` / `DISTINCT`, `false` for `JOIN ON`.
    #[inline]
    pub fn eq_with_vector(
        &self,
        store_row: usize,
        vec: &ColumnVector,
        vec_row: usize,
        null_eq: bool,
    ) -> bool {
        let s_valid = self.is_valid(store_row);
        let (base, phys) = resolve_vector_row(vec, vec_row);
        match base {
            ColumnVector::Constant { value, .. } => {
                let v_valid = !value.is_null();
                if !s_valid && !v_valid {
                    return null_eq;
                }
                if !s_valid || !v_valid {
                    return false;
                }
                let sv = self.value_at(store_row);
                if null_eq {
                    matches!(sv.total_cmp_values(value), Ok(Ordering::Equal))
                } else {
                    matches!(sv.partial_cmp_values(value), Ok(Some(Ordering::Equal)))
                }
            }
            ColumnVector::Flat {
                logical_type,
                data,
                validity,
            } => {
                let v_valid = !matches!(data, FlatData::Null(_)) && validity.is_valid(phys);
                if !s_valid && !v_valid {
                    return null_eq;
                }
                if !s_valid || !v_valid {
                    return false;
                }
                let scales_ok = decimal_scales_match(&self.logical_type, logical_type);
                match (&self.data, data) {
                    (StoreData::Bool(a), FlatData::Bool(b)) => a[store_row] == b[phys],
                    (StoreData::Int32(a), FlatData::Int32(b)) => a[store_row] == b[phys],
                    (StoreData::Int64(a), FlatData::Int64(b)) => a[store_row] == b[phys],
                    (StoreData::Float64(a), FlatData::Float64(b)) => {
                        if null_eq {
                            cmp_f64_sql(a[store_row], b[phys]) == Ordering::Equal
                        } else {
                            a[store_row] == b[phys]
                        }
                    }
                    (StoreData::Decimal64(a), FlatData::Decimal64(b)) if scales_ok => {
                        a[store_row] == b[phys]
                    }
                    (StoreData::Decimal128(a), FlatData::Decimal128(b)) if scales_ok => {
                        a[store_row] == b[phys]
                    }
                    (StoreData::Date32(a), FlatData::Date32(b)) => a[store_row] == b[phys],
                    (StoreData::Interval(a), FlatData::Interval(b)) => a[store_row] == b[phys],
                    (StoreData::Utf8(a), FlatData::Utf8(b)) => a.eq_at(store_row, b, phys),
                    _ => {
                        let sv = self.value_at(store_row);
                        let vv = base.value_at(phys);
                        if null_eq {
                            matches!(sv.total_cmp_values(&vv), Ok(Ordering::Equal))
                        } else {
                            matches!(sv.partial_cmp_values(&vv), Ok(Some(Ordering::Equal)))
                        }
                    }
                }
            }
            ColumnVector::Dictionary { .. } => {
                let vv = vec.value_at(vec_row);
                let v_valid = !vv.is_null();
                if !s_valid && !v_valid {
                    return null_eq;
                }
                if !s_valid || !v_valid {
                    return false;
                }
                let sv = self.value_at(store_row);
                if null_eq {
                    matches!(sv.total_cmp_values(&vv), Ok(Ordering::Equal))
                } else {
                    matches!(sv.partial_cmp_values(&vv), Ok(Some(Ordering::Equal)))
                }
            }
        }
    }

    /// Unboxed equality between `self[row_a]` and `other[row_b]`.
    #[inline]
    pub fn eq_with_store(
        &self,
        row_a: usize,
        other: &ColumnStore,
        row_b: usize,
        null_eq: bool,
    ) -> bool {
        let va = self.is_valid(row_a);
        let vb = other.is_valid(row_b);
        if !va && !vb {
            return null_eq;
        }
        if !va || !vb {
            return false;
        }
        let scales_ok = decimal_scales_match(&self.logical_type, &other.logical_type);
        match (&self.data, &other.data) {
            (StoreData::Bool(a), StoreData::Bool(b)) => a[row_a] == b[row_b],
            (StoreData::Int32(a), StoreData::Int32(b)) => a[row_a] == b[row_b],
            (StoreData::Int64(a), StoreData::Int64(b)) => a[row_a] == b[row_b],
            (StoreData::Float64(a), StoreData::Float64(b)) => {
                if null_eq {
                    cmp_f64_sql(a[row_a], b[row_b]) == Ordering::Equal
                } else {
                    a[row_a] == b[row_b]
                }
            }
            (StoreData::Decimal64(a), StoreData::Decimal64(b)) if scales_ok => {
                a[row_a] == b[row_b]
            }
            (StoreData::Decimal128(a), StoreData::Decimal128(b)) if scales_ok => {
                a[row_a] == b[row_b]
            }
            (StoreData::Date32(a), StoreData::Date32(b)) => a[row_a] == b[row_b],
            (StoreData::Interval(a), StoreData::Interval(b)) => a[row_a] == b[row_b],
            (StoreData::Utf8(a), StoreData::Utf8(b)) => a.eq_at(row_a, b, row_b),
            _ => {
                let va = self.value_at(row_a);
                let vb = other.value_at(row_b);
                if null_eq {
                    matches!(va.total_cmp_values(&vb), Ok(Ordering::Equal))
                } else {
                    matches!(va.partial_cmp_values(&vb), Ok(Some(Ordering::Equal)))
                }
            }
        }
    }

    /// Slices rows `start..end` directly into a `ColumnVector::Flat`.
    pub fn slice_to_vector(&self, start: usize, end: usize) -> ColumnVector {
        let len = end - start;
        let mut mask = ValidityMask::all_valid();
        if let Some(v) = &self.validity {
            for (i, &flag) in v[start..end].iter().enumerate() {
                if flag == 0 {
                    mask.set_null(i);
                }
            }
            mask.compact(len);
        }
        let flat = match &self.data {
            StoreData::Bool(v) => FlatData::Bool(v[start..end].to_vec()),
            StoreData::Int32(v) => FlatData::Int32(v[start..end].to_vec()),
            StoreData::Int64(v) => FlatData::Int64(v[start..end].to_vec()),
            StoreData::Float64(v) => FlatData::Float64(v[start..end].to_vec()),
            StoreData::Decimal64(v) => FlatData::Decimal64(v[start..end].to_vec()),
            StoreData::Decimal128(v) => FlatData::Decimal128(v[start..end].to_vec()),
            StoreData::Date32(v) => FlatData::Date32(v[start..end].to_vec()),
            StoreData::Interval(v) => FlatData::Interval(v[start..end].to_vec()),
            StoreData::Utf8(b) => {
                let mut out = StringBuffer::with_capacity(len, len * 8);
                for &view in &b.views[start..end] {
                    out.push_view(view, &b.arena);
                }
                FlatData::Utf8(out)
            }
            StoreData::Null(_) => FlatData::Null(len),
        };
        ColumnVector::flat(self.logical_type.clone(), flat, mask)
    }

    /// Gathers rows indexed by `indices` (`None` emits `NULL`) into a `ColumnVector::Flat`.
    pub fn gather_to_vector(&self, indices: &[Option<usize>]) -> ColumnVector {
        let len = indices.len();
        let mut mask = ValidityMask::all_valid();
        let flat = match &self.data {
            StoreData::Bool(v) => {
                let mut out = Vec::with_capacity(len);
                for (i, &opt) in indices.iter().enumerate() {
                    match opt {
                        Some(r) if self.is_valid(r) => out.push(v[r]),
                        _ => {
                            out.push(0);
                            mask.set_null(i);
                        }
                    }
                }
                FlatData::Bool(out)
            }
            StoreData::Int32(v) => gather_copy(v, indices, 0_i32, self, &mut mask, FlatData::Int32),
            StoreData::Int64(v) => gather_copy(v, indices, 0_i64, self, &mut mask, FlatData::Int64),
            StoreData::Float64(v) => {
                gather_copy(v, indices, 0.0_f64, self, &mut mask, FlatData::Float64)
            }
            StoreData::Decimal64(v) => {
                gather_copy(v, indices, 0_i64, self, &mut mask, FlatData::Decimal64)
            }
            StoreData::Decimal128(v) => {
                gather_copy(v, indices, 0_i128, self, &mut mask, FlatData::Decimal128)
            }
            StoreData::Date32(v) => {
                gather_copy(v, indices, 0_i32, self, &mut mask, FlatData::Date32)
            }
            StoreData::Interval(v) => gather_copy(
                v,
                indices,
                IntervalValue::from_days(0),
                self,
                &mut mask,
                FlatData::Interval,
            ),
            StoreData::Utf8(b) => {
                let mut out = StringBuffer::with_capacity(len, len * 8);
                for (i, &opt) in indices.iter().enumerate() {
                    match opt {
                        Some(r) if self.is_valid(r) => out.push_view(b.views[r], &b.arena),
                        _ => {
                            out.push_empty();
                            mask.set_null(i);
                        }
                    }
                }
                FlatData::Utf8(out)
            }
            StoreData::Null(_) => FlatData::Null(len),
        };
        mask.compact(len);
        ColumnVector::flat(self.logical_type.clone(), flat, mask)
    }

    /// Ensures `EngineError` stays referenced if future fallible operations are added.
    #[allow(dead_code)]
    fn _err_marker(_: &EngineError) {}
}

fn gather_copy<T: Copy>(
    src: &[T],
    indices: &[Option<usize>],
    default: T,
    store: &ColumnStore,
    mask: &mut ValidityMask,
    wrap: fn(Vec<T>) -> FlatData,
) -> FlatData {
    let mut out = Vec::with_capacity(indices.len());
    match &store.validity {
        None => {
            for (i, &opt) in indices.iter().enumerate() {
                match opt {
                    Some(r) => out.push(src[r]),
                    None => {
                        out.push(default);
                        mask.set_null(i);
                    }
                }
            }
        }
        Some(v) => {
            for (i, &opt) in indices.iter().enumerate() {
                match opt {
                    Some(r) if v[r] != 0 => out.push(src[r]),
                    _ => {
                        out.push(default);
                        mask.set_null(i);
                    }
                }
            }
        }
    }
    wrap(out)
}

#[inline]
pub fn resolve_vector_row(vec: &ColumnVector, row: usize) -> (&ColumnVector, usize) {
    match vec {
        ColumnVector::Dictionary {
            child, selection, ..
        } => {
            let mapped = selection.get(row).unwrap_or(0) as usize;
            (child.as_ref(), mapped)
        }
        other => (other, row),
    }
}
