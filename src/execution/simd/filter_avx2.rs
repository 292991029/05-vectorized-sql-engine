#[cfg(target_arch = "x86_64")]
use crate::execution::simd::filter_scalar::{
    SimdCmpOp, filter_f64_scalar, filter_i32_scalar, filter_i64_scalar,
};
#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::{
    _CMP_EQ_OQ, _CMP_GE_OQ, _CMP_GT_OQ, _CMP_LE_OQ, _CMP_LT_OQ, _CMP_NEQ_UQ, __m256i,
    _mm256_castsi256_pd, _mm256_castsi256_ps, _mm256_cmp_pd, _mm256_cmpeq_epi32,
    _mm256_cmpeq_epi64, _mm256_cmpgt_epi32, _mm256_cmpgt_epi64, _mm256_loadu_pd,
    _mm256_loadu_si256, _mm256_movemask_pd, _mm256_movemask_ps, _mm256_or_si256,
    _mm256_set1_epi32, _mm256_set1_epi64x, _mm256_set1_pd, _mm256_xor_si256,
};

#[cfg(target_arch = "x86_64")]
#[inline]
fn extract_mask_indices(mut mask: u32, base: usize, out: &mut Vec<u32>) {
    while mask != 0 {
        let lane = mask.trailing_zeros() as usize;
        out.push((base + lane) as u32);
        mask &= mask - 1;
    }
}

/// AVX2 8-lane vectorized filter for `i32` / `Date32`.
///
/// # Safety
/// Caller MUST ensure the CPU supports the `avx2` target feature.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
pub unsafe fn filter_i32_avx2(data: &[i32], rhs: i32, op: SimdCmpOp, out: &mut Vec<u32>) {
    out.clear();
    let len = data.len();
    let chunks = len / 8;
    let rhs_v = _mm256_set1_epi32(rhs);
    let ones = _mm256_set1_epi32(-1);
    let ptr = data.as_ptr();

    for c in 0..chunks {
        let base = c * 8;
        // SAFETY: `base + 8 <= len` is guaranteed by `chunks = len / 8`, and `_mm256_loadu_si256`
        // supports arbitrary byte alignment.
        let v = unsafe { _mm256_loadu_si256(ptr.add(base).cast::<__m256i>()) };
        let cmp = match op {
            SimdCmpOp::Eq => _mm256_cmpeq_epi32(v, rhs_v),
            SimdCmpOp::NotEq => _mm256_xor_si256(_mm256_cmpeq_epi32(v, rhs_v), ones),
            SimdCmpOp::Gt => _mm256_cmpgt_epi32(v, rhs_v),
            SimdCmpOp::GtEq => _mm256_or_si256(_mm256_cmpgt_epi32(v, rhs_v), _mm256_cmpeq_epi32(v, rhs_v)),
            SimdCmpOp::Lt => _mm256_cmpgt_epi32(rhs_v, v),
            SimdCmpOp::LtEq => _mm256_or_si256(_mm256_cmpgt_epi32(rhs_v, v), _mm256_cmpeq_epi32(v, rhs_v)),
        };
        let mask = _mm256_movemask_ps(_mm256_castsi256_ps(cmp)) as u32;
        extract_mask_indices(mask, base, out);
    }

    let tail_start = chunks * 8;
    if tail_start < len {
        let mut tail_idx = Vec::with_capacity(len - tail_start);
        filter_i32_scalar(&data[tail_start..], rhs, op, &mut tail_idx);
        for t in tail_idx {
            out.push(tail_start as u32 + t);
        }
    }
}

/// AVX2 4-lane vectorized filter for `i64` / `Decimal64`.
///
/// # Safety
/// Caller MUST ensure the CPU supports the `avx2` target feature.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
pub unsafe fn filter_i64_avx2(data: &[i64], rhs: i64, op: SimdCmpOp, out: &mut Vec<u32>) {
    out.clear();
    let len = data.len();
    let chunks = len / 4;
    let rhs_v = _mm256_set1_epi64x(rhs);
    let ones = _mm256_set1_epi64x(-1);
    let ptr = data.as_ptr();

    for c in 0..chunks {
        let base = c * 4;
        // SAFETY: `base + 4 <= len` is guaranteed by `chunks = len / 4`, and `_mm256_loadu_si256`
        // supports arbitrary byte alignment.
        let v = unsafe { _mm256_loadu_si256(ptr.add(base).cast::<__m256i>()) };
        let cmp = match op {
            SimdCmpOp::Eq => _mm256_cmpeq_epi64(v, rhs_v),
            SimdCmpOp::NotEq => _mm256_xor_si256(_mm256_cmpeq_epi64(v, rhs_v), ones),
            SimdCmpOp::Gt => _mm256_cmpgt_epi64(v, rhs_v),
            SimdCmpOp::GtEq => _mm256_or_si256(_mm256_cmpgt_epi64(v, rhs_v), _mm256_cmpeq_epi64(v, rhs_v)),
            SimdCmpOp::Lt => _mm256_cmpgt_epi64(rhs_v, v),
            SimdCmpOp::LtEq => _mm256_or_si256(_mm256_cmpgt_epi64(rhs_v, v), _mm256_cmpeq_epi64(v, rhs_v)),
        };
        let mask = _mm256_movemask_pd(_mm256_castsi256_pd(cmp)) as u32;
        extract_mask_indices(mask, base, out);
    }

    let tail_start = chunks * 4;
    if tail_start < len {
        let mut tail_idx = Vec::with_capacity(len - tail_start);
        filter_i64_scalar(&data[tail_start..], rhs, op, &mut tail_idx);
        for t in tail_idx {
            out.push(tail_start as u32 + t);
        }
    }
}

/// AVX2 4-lane vectorized filter for `f64`.
///
/// # Safety
/// Caller MUST ensure the CPU supports the `avx2` target feature.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
pub unsafe fn filter_f64_avx2(data: &[f64], rhs: f64, op: SimdCmpOp, out: &mut Vec<u32>) {
    out.clear();
    let len = data.len();
    let chunks = len / 4;
    let rhs_v = _mm256_set1_pd(rhs);
    let ptr = data.as_ptr();

    for c in 0..chunks {
        let base = c * 4;
        // SAFETY: `base + 4 <= len` is guaranteed by `chunks = len / 4`, and `_mm256_loadu_pd`
        // supports arbitrary byte alignment.
        let v = unsafe { _mm256_loadu_pd(ptr.add(base)) };
        let cmp = match op {
            SimdCmpOp::Eq => _mm256_cmp_pd::<_CMP_EQ_OQ>(v, rhs_v),
            SimdCmpOp::NotEq => _mm256_cmp_pd::<_CMP_NEQ_UQ>(v, rhs_v),
            SimdCmpOp::Lt => _mm256_cmp_pd::<_CMP_LT_OQ>(v, rhs_v),
            SimdCmpOp::LtEq => _mm256_cmp_pd::<_CMP_LE_OQ>(v, rhs_v),
            SimdCmpOp::Gt => _mm256_cmp_pd::<_CMP_GT_OQ>(v, rhs_v),
            SimdCmpOp::GtEq => _mm256_cmp_pd::<_CMP_GE_OQ>(v, rhs_v),
        };
        let mask = _mm256_movemask_pd(cmp) as u32;
        extract_mask_indices(mask, base, out);
    }

    let tail_start = chunks * 4;
    if tail_start < len {
        let mut tail_idx = Vec::with_capacity(len - tail_start);
        filter_f64_scalar(&data[tail_start..], rhs, op, &mut tail_idx);
        for t in tail_idx {
            out.push(tail_start as u32 + t);
        }
    }
}
