use crate::types::logical_type::LogicalType;
use crate::types::scalar::ScalarValue;
use crate::types::selection::SelectionVector;
use crate::types::temporal::IntervalValue;
use crate::types::validity::ValidityMask;
use std::sync::Arc;

/// Contiguous flat UTF-8 buffer avoiding per-row `String` heap allocations.
/// For N strings, `offsets.len() == N + 1` with `offsets[0] == 0`.
#[derive(Debug, Clone)]
pub struct StringBuffer {
    pub data: Vec<u8>,
    pub offsets: Vec<u32>,
}

impl Default for StringBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl StringBuffer {
    pub fn new() -> Self {
        Self {
            data: Vec::new(),
            offsets: vec![0],
        }
    }

    pub fn with_capacity(rows: usize, bytes: usize) -> Self {
        let mut offsets = Vec::with_capacity(rows + 1);
        offsets.push(0);
        Self {
            data: Vec::with_capacity(bytes),
            offsets,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn push(&mut self, s: &str) {
        self.data.extend_from_slice(s.as_bytes());
        self.offsets.push(self.data.len() as u32);
    }

    #[inline]
    pub fn push_empty(&mut self) {
        self.offsets.push(self.data.len() as u32);
    }

    #[inline]
    pub fn get(&self, idx: usize) -> &str {
        let start = self.offsets.get(idx).copied().unwrap_or(0) as usize;
        let end = self.offsets.get(idx + 1).copied().unwrap_or(start as u32) as usize;
        std::str::from_utf8(&self.data[start..end]).unwrap_or("")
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
                            ScalarValue::Utf8(buf.get(row).to_string())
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
