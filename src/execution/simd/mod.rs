pub mod filter_avx2;
pub mod filter_scalar;

pub use filter_scalar::{
    SimdCmpOp, filter_f64_scalar, filter_f64_with_sel, filter_i32_scalar, filter_i32_with_sel,
    filter_i64_scalar, filter_i64_with_sel, filter_utf8_eq_with_sel,
};
use std::sync::OnceLock;

/// Cached runtime CPU capability check for AVX2 support.
#[inline]
pub fn has_avx2() -> bool {
    static AVX2: OnceLock<bool> = OnceLock::new();
    *AVX2.get_or_init(|| {
        #[cfg(target_arch = "x86_64")]
        {
            std::arch::is_x86_feature_detected!("avx2")
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            false
        }
    })
}

#[inline]
pub fn filter_i32(data: &[i32], rhs: i32, op: SimdCmpOp, out: &mut Vec<u32>) {
    #[cfg(target_arch = "x86_64")]
    if has_avx2() {
        // SAFETY: guarded by cached runtime `is_x86_feature_detected!("avx2")`.
        unsafe {
            filter_avx2::filter_i32_avx2(data, rhs, op, out);
        }
        return;
    }
    filter_i32_scalar(data, rhs, op, out);
}

#[inline]
pub fn filter_i64(data: &[i64], rhs: i64, op: SimdCmpOp, out: &mut Vec<u32>) {
    #[cfg(target_arch = "x86_64")]
    if has_avx2() {
        // SAFETY: guarded by cached runtime `is_x86_feature_detected!("avx2")`.
        unsafe {
            filter_avx2::filter_i64_avx2(data, rhs, op, out);
        }
        return;
    }
    filter_i64_scalar(data, rhs, op, out);
}

#[inline]
pub fn filter_f64(data: &[f64], rhs: f64, op: SimdCmpOp, out: &mut Vec<u32>) {
    #[cfg(target_arch = "x86_64")]
    if has_avx2() {
        // SAFETY: guarded by cached runtime `is_x86_feature_detected!("avx2")`.
        unsafe {
            filter_avx2::filter_f64_avx2(data, rhs, op, out);
        }
        return;
    }
    filter_f64_scalar(data, rhs, op, out);
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL_OPS: [SimdCmpOp; 6] = [
        SimdCmpOp::Eq,
        SimdCmpOp::NotEq,
        SimdCmpOp::Lt,
        SimdCmpOp::LtEq,
        SimdCmpOp::Gt,
        SimdCmpOp::GtEq,
    ];
    const LENGTHS: [usize; 16] = [0, 1, 2, 3, 4, 7, 8, 9, 15, 16, 17, 31, 32, 33, 2047, 2048];

    #[test]
    fn test_avx2_matches_scalar_i32() {
        let mut s_out = Vec::new();
        let mut v_out = Vec::new();
        let specials = [i32::MIN, -1, 0, 1, 42, i32::MAX];
        for &len in &LENGTHS {
            let data: Vec<i32> = (0..len)
                .map(|i| match i % 11 {
                    0 => i32::MIN,
                    1 => i32::MAX,
                    2 => 0,
                    _ => ((i as i32) * 37) - 500,
                })
                .collect();
            for &rhs in &specials {
                for &op in &ALL_OPS {
                    filter_i32_scalar(&data, rhs, op, &mut s_out);
                    filter_i32(&data, rhs, op, &mut v_out);
                    assert_eq!(s_out, v_out, "i32 mismatch len={len} rhs={rhs} op={op:?}");
                }
            }
        }
    }

    #[test]
    fn test_avx2_matches_scalar_i64() {
        let mut s_out = Vec::new();
        let mut v_out = Vec::new();
        let specials = [i64::MIN, -100, 0, 50, i64::MAX];
        for &len in &LENGTHS {
            let data: Vec<i64> = (0..len)
                .map(|i| match i % 13 {
                    0 => i64::MIN,
                    1 => i64::MAX,
                    2 => 0,
                    _ => ((i as i64) * 1_000_003) - 10_000_000,
                })
                .collect();
            for &rhs in &specials {
                for &op in &ALL_OPS {
                    filter_i64_scalar(&data, rhs, op, &mut s_out);
                    filter_i64(&data, rhs, op, &mut v_out);
                    assert_eq!(s_out, v_out, "i64 mismatch len={len} rhs={rhs} op={op:?}");
                }
            }
        }
    }

    #[test]
    fn test_avx2_matches_scalar_f64() {
        let mut s_out = Vec::new();
        let mut v_out = Vec::new();
        let specials = [f64::NEG_INFINITY, -0.0, 0.0, 1.5, f64::INFINITY, f64::NAN];
        for &len in &LENGTHS {
            let data: Vec<f64> = (0..len)
                .map(|i| match i % 9 {
                    0 => f64::NAN,
                    1 => -0.0,
                    2 => 0.0,
                    3 => f64::INFINITY,
                    4 => f64::NEG_INFINITY,
                    _ => (i as f64) * 0.25 - 10.0,
                })
                .collect();
            for &rhs in &specials {
                for &op in &ALL_OPS {
                    filter_f64_scalar(&data, rhs, op, &mut s_out);
                    filter_f64(&data, rhs, op, &mut v_out);
                    assert_eq!(s_out, v_out, "f64 mismatch len={len} rhs={rhs} op={op:?}");
                }
            }
        }
    }
}
