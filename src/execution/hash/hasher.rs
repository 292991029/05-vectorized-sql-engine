use crate::types::{ColumnVector, ScalarValue};

const NULL_HASH: u64 = 0x9E37_79B9_7F4A_7C15;

/// Fast non-cryptographic 64-bit integer mixer (SplitMix64 finalizer).
#[inline]
pub fn mix64(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

#[inline]
pub fn combine_hash(h1: u64, h2: u64) -> u64 {
    mix64(h1 ^ h2.wrapping_add(0x9E37_79B9_7F4A_7C15).wrapping_add(h1 << 6).wrapping_add(h1 >> 2))
}

#[inline]
pub fn hash_bytes(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xCBF2_9CE4_8422_2325;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01B3);
    }
    mix64(h)
}

pub fn hash_scalar(v: &ScalarValue) -> u64 {
    match v {
        ScalarValue::Null => NULL_HASH,
        ScalarValue::Boolean(b) => mix64(u64::from(*b) + 17),
        ScalarValue::Int32(x) => mix64(*x as i64 as u64),
        ScalarValue::Int64(x) => mix64(*x as u64),
        ScalarValue::Float64(x) => {
            // Normalize -0.0 and +0.0
            let bits = if *x == 0.0 { 0.0_f64.to_bits() } else { x.to_bits() };
            mix64(bits)
        }
        ScalarValue::Decimal64 { value, scale, .. } => {
            combine_hash(mix64(*value as u64), mix64(u64::from(*scale)))
        }
        ScalarValue::Decimal128 { value, scale, .. } => {
            let lo = *value as u64;
            let hi = (*value >> 64) as u64;
            combine_hash(combine_hash(mix64(lo), mix64(hi)), mix64(u64::from(*scale)))
        }
        ScalarValue::Date32(d) => mix64(*d as i64 as u64),
        ScalarValue::Interval(iv) => {
            combine_hash(mix64(iv.months as i64 as u64), mix64(iv.days as i64 as u64))
        }
        ScalarValue::Utf8(s) => hash_bytes(s.as_bytes()),
    }
}

/// Computes composite hashes for all `row_count` rows across `keys`.
pub fn hash_key_vectors(keys: &[ColumnVector], row_count: usize, out: &mut Vec<u64>) {
    out.clear();
    out.resize(row_count, 0);
    for (col_idx, vec) in keys.iter().enumerate() {
        for (row, h) in out.iter_mut().enumerate().take(row_count) {
            let kh = hash_scalar(&vec.value_at(row));
            *h = if col_idx == 0 {
                kh
            } else {
                combine_hash(*h, kh)
            };
        }
    }
}
