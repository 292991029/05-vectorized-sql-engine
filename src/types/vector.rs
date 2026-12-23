use crate::types::logical_type::LogicalType;
use crate::types::scalar::ScalarValue;
use crate::types::selection::SelectionVector;
use crate::types::temporal::IntervalValue;
use crate::types::validity::ValidityMask;
use std::cmp::Ordering;
use std::sync::Arc;

/// 16-byte DuckDB/Umbra-style fixed-size string view (100% safe Rust).
/// - Strings with `len <= 12` are stored inline (`prefix[0..4]` + `payload[0..8]`), zero arena access.
/// - Strings with `len > 12` store the first 4 bytes in `prefix` and an arena offset (`u64`) in `payload`.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GermanString {
    len: u32,
    prefix: [u8; 4],
    payload: [u8; 8],
}

const _: () = assert!(std::mem::size_of::<GermanString>() == 16);

impl GermanString {
    #[inline]
    pub const fn empty() -> Self {
        Self {
            len: 0,
            prefix: [0; 4],
            payload: [0; 8],
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len as usize
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn is_inline(&self) -> bool {
        self.len <= 12
    }

    #[inline]
    pub fn prefix_bytes(&self) -> [u8; 4] {
        self.prefix
    }

    #[inline]
    pub fn from_bytes(bytes: &[u8], arena: &mut Vec<u8>) -> Self {
        let len = bytes.len();
        let mut prefix = [0_u8; 4];
        let mut payload = [0_u8; 8];
        let p_len = len.min(4);
        prefix[..p_len].copy_from_slice(&bytes[..p_len]);
        if len <= 12 {
            if len > 4 {
                payload[..len - 4].copy_from_slice(&bytes[4..len]);
            }
        } else {
            let off = arena.len() as u64;
            arena.extend_from_slice(bytes);
            payload = off.to_le_bytes();
        }
        Self {
            len: len as u32,
            prefix,
            payload,
        }
    }

    #[inline]
    fn arena_offset(&self) -> usize {
        u64::from_le_bytes(self.payload) as usize
    }

    #[inline]
    pub fn copy_into(&self, src_arena: &[u8], dst_arena: &mut Vec<u8>) -> Self {
        if self.is_inline() {
            *self
        } else {
            let off = self.arena_offset();
            let len = self.len as usize;
            let dst_off = dst_arena.len() as u64;
            dst_arena.extend_from_slice(&src_arena[off..off + len]);
            Self {
                len: self.len,
                prefix: self.prefix,
                payload: dst_off.to_le_bytes(),
            }
        }
    }

    #[inline]
    pub fn eq_bytes(&self, arena: &[u8], rhs: &[u8]) -> bool {
        let len = self.len as usize;
        if len != rhs.len() {
            return false;
        }
        if len <= 4 {
            return &self.prefix[..len] == rhs;
        }
        if self.prefix != rhs[..4] {
            return false;
        }
        if len <= 12 {
            &self.payload[..len - 4] == &rhs[4..]
        } else {
            let off = self.arena_offset();
            &arena[off..off + len] == rhs
        }
    }

    #[inline]
    pub fn eq_other(&self, a1: &[u8], other: &Self, a2: &[u8]) -> bool {
        if self.len != other.len || self.prefix != other.prefix {
            return false;
        }
        if self.is_inline() {
            self.payload == other.payload
        } else {
            let len = self.len as usize;
            let o1 = self.arena_offset();
            let o2 = other.arena_offset();
            a1[o1..o1 + len] == a2[o2..o2 + len]
        }
    }

    #[inline]
    pub fn cmp_other(&self, a1: &[u8], other: &Self, a2: &[u8]) -> Ordering {
        let p_ord = self.prefix.cmp(&other.prefix);
        if p_ord != Ordering::Equal {
            return p_ord;
        }
        let l1 = self.len as usize;
        let l2 = other.len as usize;
        if self.is_inline() && other.is_inline() {
            if l1 <= 4 && l2 <= 4 {
                return l1.cmp(&l2);
            }
            return self.payload[..l1.saturating_sub(4)]
                .cmp(&other.payload[..l2.saturating_sub(4)]);
        }
        let s1 = if self.is_inline() {
            let mut tmp = [0_u8; 12];
            tmp[..l1.min(4)].copy_from_slice(&self.prefix[..l1.min(4)]);
            if l1 > 4 {
                tmp[4..l1].copy_from_slice(&self.payload[..l1 - 4]);
            }
            if other.is_inline() {
                return Ordering::Equal;
            }
            let o2 = other.arena_offset();
            return tmp[..l1].cmp(&a2[o2..o2 + l2]);
        } else {
            let o1 = self.arena_offset();
            &a1[o1..o1 + l1]
        };
        if other.is_inline() {
            let mut tmp = [0_u8; 12];
            tmp[..l2.min(4)].copy_from_slice(&other.prefix[..l2.min(4)]);
            if l2 > 4 {
                tmp[4..l2].copy_from_slice(&other.payload[..l2 - 4]);
            }
            s1.cmp(&tmp[..l2])
        } else {
            let o2 = other.arena_offset();
            s1.cmp(&a2[o2..o2 + l2])
        }
    }

    #[inline]
    pub fn hash_value(&self, arena: &[u8]) -> u64 {
        let len = self.len as usize;
        let mut h: u64 = 0xCBF2_9CE4_8422_2325;
        if len <= 12 {
            let p_len = len.min(4);
            for &b in &self.prefix[..p_len] {
                h ^= u64::from(b);
                h = h.wrapping_mul(0x0100_0000_01B3);
            }
            if len > 4 {
                for &b in &self.payload[..len - 4] {
                    h ^= u64::from(b);
                    h = h.wrapping_mul(0x0100_0000_01B3);
                }
            }
        } else {
            let off = self.arena_offset();
            for &b in &arena[off..off + len] {
                h ^= u64::from(b);
                h = h.wrapping_mul(0x0100_0000_01B3);
            }
        }
        // SplitMix64 finalizer (matches execution::hash::hash_bytes)
        h = (h ^ (h >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        h = (h ^ (h >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        h ^ (h >> 31)
    }

    #[inline]
    pub fn to_string_val(&self, arena: &[u8]) -> String {
        let len = self.len as usize;
        if len <= 12 {
            let mut buf = [0_u8; 12];
            let p_len = len.min(4);
            buf[..p_len].copy_from_slice(&self.prefix[..p_len]);
            if len > 4 {
                buf[4..len].copy_from_slice(&self.payload[..len - 4]);
            }
            std::str::from_utf8(&buf[..len]).unwrap_or("").to_string()
        } else {
            let off = self.arena_offset();
            std::str::from_utf8(&arena[off..off + len])
                .unwrap_or("")
                .to_string()
        }
    }
}

/// Contiguous UTF-8 column buffer backed by 16-byte `GermanString` views + byte arena.
/// Strings <= 12 bytes are completely inline inside `views` with zero arena allocation.
#[derive(Debug, Clone)]
pub struct StringBuffer {
    pub views: Vec<GermanString>,
    pub arena: Vec<u8>,
}

impl Default for StringBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl StringBuffer {
    pub fn new() -> Self {
        Self {
            views: Vec::new(),
            arena: Vec::new(),
        }
    }

    pub fn with_capacity(rows: usize, bytes: usize) -> Self {
        Self {
            views: Vec::with_capacity(rows),
            arena: Vec::with_capacity(bytes / 2),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.views.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.views.is_empty()
    }

    #[inline]
    pub fn push(&mut self, s: &str) {
        let gs = GermanString::from_bytes(s.as_bytes(), &mut self.arena);
        self.views.push(gs);
    }

    #[inline]
    pub fn push_empty(&mut self) {
        self.views.push(GermanString::empty());
    }

    #[inline]
    pub fn push_view(&mut self, view: GermanString, src_arena: &[u8]) {
        let copied = view.copy_into(src_arena, &mut self.arena);
        self.views.push(copied);
    }

    #[inline]
    pub fn get_string(&self, idx: usize) -> String {
        self.views
            .get(idx)
            .map(|v| v.to_string_val(&self.arena))
            .unwrap_or_default()
    }

    #[inline]
    pub fn eq_bytes_at(&self, idx: usize, rhs: &[u8]) -> bool {
        self.views
            .get(idx)
            .is_some_and(|v| v.eq_bytes(&self.arena, rhs))
    }

    #[inline]
    pub fn eq_at(&self, idx: usize, other: &StringBuffer, other_idx: usize) -> bool {
        match (self.views.get(idx), other.views.get(other_idx)) {
            (Some(a), Some(b)) => a.eq_other(&self.arena, b, &other.arena),
            _ => false,
        }
    }

    #[inline]
    pub fn hash_at(&self, idx: usize) -> u64 {
        self.views
            .get(idx)
            .map(|v| v.hash_value(&self.arena))
            .unwrap_or(0)
    }
}

/// Typed contiguous storage for `ColumnVector::Flat`.
#[derive(Debug, Clone)]
pub enum FlatData {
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

impl FlatData {
    pub fn len(&self) -> usize {
        match self {
            FlatData::Bool(v) => v.len(),
            FlatData::Int32(v) => v.len(),
            FlatData::Int64(v) => v.len(),
            FlatData::Float64(v) => v.len(),
            FlatData::Decimal64(v) => v.len(),
            FlatData::Decimal128(v) => v.len(),
            FlatData::Date32(v) => v.len(),
            FlatData::Interval(v) => v.len(),
            FlatData::Utf8(b) => b.len(),
            FlatData::Null(n) => *n,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Three-state DuckDB-style column vector (`Flat`, `Constant`, `Dictionary`).
#[derive(Debug, Clone)]
pub enum ColumnVector {
    Flat {
        logical_type: LogicalType,
        data: FlatData,
        validity: ValidityMask,
    },
    Constant {
        logical_type: LogicalType,
        value: ScalarValue,
    },
    Dictionary {
        logical_type: LogicalType,
        child: Arc<ColumnVector>,
        selection: SelectionVector,
    },
}

impl ColumnVector {
    pub fn flat(logical_type: LogicalType, data: FlatData, validity: ValidityMask) -> Self {
        ColumnVector::Flat {
            logical_type,
            data,
            validity,
        }
    }

    pub fn constant(value: ScalarValue) -> Self {
        let logical_type = value.logical_type();
        ColumnVector::Constant {
            logical_type,
            value,
        }
    }

    pub fn logical_type(&self) -> &LogicalType {
        match self {
            ColumnVector::Flat { logical_type, .. }
            | ColumnVector::Constant { logical_type, .. }
            | ColumnVector::Dictionary { logical_type, .. } => logical_type,
        }
    }

    /// Physical length of the vector (ignoring any outer `DataChunk` selection vector).
    pub fn physical_len(&self) -> Option<usize> {
        match self {
            ColumnVector::Flat { data, .. } => Some(data.len()),
            ColumnVector::Constant { .. } => None,
            ColumnVector::Dictionary { selection, .. } => Some(selection.len()),
        }
    }

    /// Reads the value at `row` as a `ScalarValue`.
    pub fn value_at(&self, row: usize) -> ScalarValue {
        match self {
            ColumnVector::Constant { value, .. } => value.clone(),
            ColumnVector::Dictionary {
                child, selection, ..
            } => {
                let Some(mapped) = selection.get(row) else {
                    return ScalarValue::Null;
                };
                child.value_at(mapped as usize)
            }
            ColumnVector::Flat {
                logical_type,
                data,
                validity,
            } => {
                if !validity.is_valid(row) {
                    return ScalarValue::Null;
                }
                match data {
                    FlatData::Bool(v) => v
                        .get(row)
                        .map(|&b| ScalarValue::Boolean(b != 0))
                        .unwrap_or(ScalarValue::Null),
                    FlatData::Int32(v) => v
                        .get(row)
                        .map(|&x| ScalarValue::Int32(x))
                        .unwrap_or(ScalarValue::Null),
                    FlatData::Int64(v) => v
                        .get(row)
                        .map(|&x| ScalarValue::Int64(x))
                        .unwrap_or(ScalarValue::Null),
                    FlatData::Float64(v) => v
                        .get(row)
                        .map(|&x| ScalarValue::Float64(x))
                        .unwrap_or(ScalarValue::Null),
                    FlatData::Decimal64(v) => {
                        let (precision, scale) = match logical_type {
                            LogicalType::Decimal64 { precision, scale } => (*precision, *scale),
                            _ => (18, 0),
                        };
                        v.get(row)
                            .map(|&x| ScalarValue::Decimal64 {
                                value: x,
                                precision,
                                scale,
                            })
                            .unwrap_or(ScalarValue::Null)
                    }
                    FlatData::Decimal128(v) => {
                        let (precision, scale) = match logical_type {
                            LogicalType::Decimal128 { precision, scale } => (*precision, *scale),
                            _ => (38, 0),
                        };
                        v.get(row)
                            .map(|&x| ScalarValue::Decimal128 {
                                value: x,
                                precision,
                                scale,
                            })
                            .unwrap_or(ScalarValue::Null)
                    }
                    FlatData::Date32(v) => v
                        .get(row)
                        .map(|&x| ScalarValue::Date32(x))
                        .unwrap_or(ScalarValue::Null),
                    FlatData::Interval(v) => v
                        .get(row)
                        .map(|&x| ScalarValue::Interval(x))
                        .unwrap_or(ScalarValue::Null),
                    FlatData::Utf8(buf) => {
                        if row < buf.len() {
                            ScalarValue::Utf8(buf.get_string(row))
                        } else {
                            ScalarValue::Null
                        }
                    }
                    FlatData::Null(_) => ScalarValue::Null,
                }
            }
        }
    }

    /// Slices this vector zero-copy using `sel`.
    /// Never nests `Dictionary` vectors: composes selection vectors instead,
    /// and preserves `Constant` vectors untouched.
    pub fn slice_with_selection(&self, sel: &SelectionVector) -> ColumnVector {
        match self {
            ColumnVector::Constant {
                logical_type,
                value,
            } => ColumnVector::Constant {
                logical_type: logical_type.clone(),
                value: value.clone(),
            },
            ColumnVector::Dictionary {
                logical_type,
                child,
                selection,
            } => ColumnVector::Dictionary {
                logical_type: logical_type.clone(),
                child: Arc::clone(child),
                selection: selection.compose(sel),
            },
            ColumnVector::Flat { logical_type, .. } => ColumnVector::Dictionary {
                logical_type: logical_type.clone(),
                child: Arc::new(self.clone()),
                selection: sel.clone(),
            },
        }
    }

    /// Returns a human-readable tag identifying the physical vector representation.
    pub fn kind_name(&self) -> &'static str {
        match self {
            ColumnVector::Flat { .. } => "Flat",
            ColumnVector::Constant { .. } => "Constant",
            ColumnVector::Dictionary { .. } => "Dictionary",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_german_string_inline_and_arena() {
        assert_eq!(std::mem::size_of::<GermanString>(), 16);
        let mut buf = StringBuffer::new();
        buf.push("");
        buf.push("ASIA");
        buf.push("BUILDING");
        buf.push("123456789012"); // exactly 12 bytes -> still inline!
        assert_eq!(buf.arena.len(), 0);
        buf.push("DELIVER IN PERSON"); // 17 bytes -> stored in arena
        assert_eq!(buf.arena.len(), 17);
        buf.push("你好世界"); // 12 UTF-8 bytes -> inline!
        assert_eq!(buf.arena.len(), 17);
        buf.push("中文长字符串测试溢出"); // > 12 UTF-8 bytes -> arena

        assert_eq!(buf.get_string(0), "");
        assert_eq!(buf.get_string(1), "ASIA");
        assert_eq!(buf.get_string(2), "BUILDING");
        assert_eq!(buf.get_string(3), "123456789012");
        assert_eq!(buf.get_string(4), "DELIVER IN PERSON");
        assert_eq!(buf.get_string(5), "你好世界");
        assert_eq!(buf.get_string(6), "中文长字符串测试溢出");

        assert!(buf.eq_bytes_at(1, b"ASIA"));
        assert!(!buf.eq_bytes_at(1, b"EUROPE"));
        assert!(buf.eq_bytes_at(4, b"DELIVER IN PERSON"));
        assert!(buf.eq_bytes_at(5, "你好世界".as_bytes()));

        let mut other = StringBuffer::new();
        other.push("BUILDING");
        other.push("DELIVER IN PERSON");
        assert!(buf.eq_at(2, &other, 0));
        assert!(buf.eq_at(4, &other, 1));
        assert_eq!(buf.hash_at(2), other.hash_at(0));
        assert_eq!(buf.hash_at(4), other.hash_at(1));
        assert_eq!(
            buf.views[1].cmp_other(&buf.arena, &buf.views[2], &buf.arena),
            Ordering::Less
        );
    }
}
