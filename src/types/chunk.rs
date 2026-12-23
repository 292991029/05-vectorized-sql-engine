use crate::error::{EngineError, Result};
use crate::types::logical_type::{LogicalType, VECTOR_SIZE};
use crate::types::scalar::ScalarValue;
use crate::types::selection::SelectionVector;
use crate::types::vector::ColumnVector;

/// Columnar batch of up to `VECTOR_SIZE` (2048) logical rows.
/// Supports zero-copy batch-level `SelectionVector` filtering.
#[derive(Debug, Clone)]
pub struct DataChunk {
    pub columns: Vec<ColumnVector>,
    len: usize,
    selection: Option<SelectionVector>,
}

impl DataChunk {
    pub fn new(columns: Vec<ColumnVector>, len: usize) -> Result<Self> {
        if len > VECTOR_SIZE {
            return Err(EngineError::ExecutionError(format!(
                "DataChunk len {len} exceeds VECTOR_SIZE {VECTOR_SIZE}"
            )));
        }
        let chunk = Self {
            columns,
            len,
            selection: None,
        };
        chunk.debug_assert_invariants();
        Ok(chunk)
    }

    pub fn empty(types: &[LogicalType]) -> Self {
        let columns = types
            .iter()
            .map(|t| match t {
                LogicalType::Boolean => ColumnVector::flat(
                    t.clone(),
                    crate::types::vector::FlatData::Bool(Vec::new()),
                    crate::types::validity::ValidityMask::all_valid(),
                ),
                LogicalType::Int32 => ColumnVector::flat(
                    t.clone(),
                    crate::types::vector::FlatData::Int32(Vec::new()),
                    crate::types::validity::ValidityMask::all_valid(),
                ),
                LogicalType::Int64 => ColumnVector::flat(
                    t.clone(),
                    crate::types::vector::FlatData::Int64(Vec::new()),
                    crate::types::validity::ValidityMask::all_valid(),
                ),
                LogicalType::Float64 => ColumnVector::flat(
                    t.clone(),
                    crate::types::vector::FlatData::Float64(Vec::new()),
                    crate::types::validity::ValidityMask::all_valid(),
                ),
                LogicalType::Decimal64 { .. } => ColumnVector::flat(
                    t.clone(),
                    crate::types::vector::FlatData::Decimal64(Vec::new()),
                    crate::types::validity::ValidityMask::all_valid(),
                ),
                LogicalType::Decimal128 { .. } => ColumnVector::flat(
                    t.clone(),
                    crate::types::vector::FlatData::Decimal128(Vec::new()),
                    crate::types::validity::ValidityMask::all_valid(),
                ),
                LogicalType::Date32 => ColumnVector::flat(
                    t.clone(),
                    crate::types::vector::FlatData::Date32(Vec::new()),
                    crate::types::validity::ValidityMask::all_valid(),
                ),
                LogicalType::Interval => ColumnVector::flat(
                    t.clone(),
                    crate::types::vector::FlatData::Interval(Vec::new()),
                    crate::types::validity::ValidityMask::all_valid(),
                ),
                LogicalType::Utf8 => ColumnVector::flat(
                    t.clone(),
                    crate::types::vector::FlatData::Utf8(crate::types::vector::StringBuffer::new()),
                    crate::types::validity::ValidityMask::all_valid(),
                ),
                LogicalType::Null => ColumnVector::flat(
                    t.clone(),
                    crate::types::vector::FlatData::Null(0),
                    crate::types::validity::ValidityMask::all_valid(),
                ),
            })
            .collect();
        Self {
            columns,
            len: 0,
            selection: None,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn num_columns(&self) -> usize {
        self.columns.len()
    }

    #[inline]
    pub fn selection(&self) -> Option<&SelectionVector> {
        self.selection.as_ref()
    }

    /// Applies a selection vector referencing logical row indices `0..self.len` zero-copy.
    /// Composes with any existing selection vector so dictionaries never nest.
    pub fn apply_selection(&mut self, sel: SelectionVector) -> Result<()> {
        if sel.len() > VECTOR_SIZE {
            return Err(EngineError::ExecutionError(format!(
                "SelectionVector len {} exceeds VECTOR_SIZE {VECTOR_SIZE}",
                sel.len()
            )));
        }
        let next_sel = match &self.selection {
            Some(existing) => existing.compose(&sel),
            None => sel,
        };
        self.len = next_sel.len();
        self.selection = Some(next_sel);
        self.debug_assert_invariants();
        Ok(())
    }

    /// Reads the physical row index corresponding to `logical_row`.
    #[inline]
    pub fn physical_row(&self, logical_row: usize) -> usize {
        match &self.selection {
            Some(sel) => sel.get(logical_row).unwrap_or(0) as usize,
            None => logical_row,
        }
    }

    /// Reads the value at `(col_idx, logical_row)` accounting for `selection`.
    #[inline]
    pub fn value_at(&self, col_idx: usize, logical_row: usize) -> ScalarValue {
        let phys = self.physical_row(logical_row);
        self.columns[col_idx].value_at(phys)
    }

    /// Truncates the logical length to `new_len` (used by `LIMIT`).
    pub fn truncate(&mut self, new_len: usize) {
        if new_len >= self.len {
            return;
        }
        if let Some(sel) = &self.selection {
            let truncated = sel.as_slice()[..new_len].to_vec();
            self.selection = Some(SelectionVector::new(truncated));
        }
        self.len = new_len;
        self.debug_assert_invariants();
    }

    /// Drops the first `skip` logical rows (used by `OFFSET`).
    pub fn skip_rows(&mut self, skip: usize) {
        if skip == 0 {
            return;
        }
        if skip >= self.len {
            self.len = 0;
            self.selection = Some(SelectionVector::new(Vec::new()));
            return;
        }
        let new_sel = match &self.selection {
            Some(sel) => sel.as_slice()[skip..].to_vec(),
            None => (skip as u32..self.len as u32).collect(),
        };
        self.len = new_sel.len();
        self.selection = Some(SelectionVector::new(new_sel));
        self.debug_assert_invariants();
    }

    pub fn debug_assert_invariants(&self) {
        debug_assert!(self.len <= VECTOR_SIZE, "len {} > VECTOR_SIZE", self.len);
        if let Some(sel) = &self.selection {
            debug_assert_eq!(
                sel.len(),
                self.len,
                "selection len {} != chunk len {}",
                sel.len(),
                self.len
            );
            if let Some(&max_idx) = sel.as_slice().iter().max() {
                for col in &self.columns {
                    if let Some(plen) = col.physical_len() {
                        debug_assert!(
                            (max_idx as usize) < plen,
                            "selection max_idx {max_idx} >= col physical len {plen}"
                        );
                    }
                }
            }
        } else {
            for col in &self.columns {
                if let Some(plen) = col.physical_len() {
                    debug_assert!(
                        plen >= self.len,
                        "col physical len {plen} < chunk len {}",
                        self.len
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::validity::ValidityMask;
    use crate::types::vector::FlatData;

    #[test]
    fn test_chunk_zero_copy_double_selection() {
        let col_a = ColumnVector::flat(
            LogicalType::Int64,
            FlatData::Int64(vec![10, 20, 30, 40, 50, 60]),
            ValidityMask::all_valid(),
        );
        let col_b = ColumnVector::flat(
            LogicalType::Int64,
            FlatData::Int64(vec![100, 200, 300, 400, 500, 600]),
            ValidityMask::all_valid(),
        );
        let ptr_before = match &col_b {
            ColumnVector::Flat {
                data: FlatData::Int64(v),
                ..
            } => v.as_ptr(),
            _ => unreachable!(),
        };

        let mut chunk = DataChunk::new(vec![col_a, col_b], 6).unwrap();
        chunk.apply_selection(SelectionVector::new(vec![1, 2, 4, 5])).unwrap();
        assert_eq!(chunk.len(), 4);
        assert_eq!(chunk.value_at(0, 0), ScalarValue::Int64(20));

        // Second filter composes indices cleanly.
        chunk.apply_selection(SelectionVector::new(vec![1, 3])).unwrap();
        assert_eq!(chunk.len(), 2);
        assert_eq!(chunk.value_at(0, 0), ScalarValue::Int64(30));
        assert_eq!(chunk.value_at(0, 1), ScalarValue::Int64(60));
        assert_eq!(chunk.value_at(1, 0), ScalarValue::Int64(300));
        assert_eq!(chunk.value_at(1, 1), ScalarValue::Int64(600));

        // Backing buffer pointer for unreferenced column must NOT move or copy.
        let ptr_after = match &chunk.columns[1] {
            ColumnVector::Flat {
                data: FlatData::Int64(v),
                ..
            } => v.as_ptr(),
            _ => unreachable!(),
        };
        assert_eq!(ptr_before, ptr_after);
    }

    #[test]
    fn test_slice_does_not_nest_dictionary() {
        let base = ColumnVector::flat(
            LogicalType::Int32,
            FlatData::Int32(vec![1, 2, 3, 4, 5]),
            ValidityMask::all_valid(),
        );
        let d1 = base.slice_with_selection(&SelectionVector::new(vec![1, 3, 4]));
        let d2 = d1.slice_with_selection(&SelectionVector::new(vec![0, 2]));
        match d2 {
            ColumnVector::Dictionary {
                child, selection, ..
            } => {
                assert!(matches!(child.as_ref(), ColumnVector::Flat { .. }));
                assert_eq!(selection.as_slice(), &[1, 4]);
            }
            _ => panic!("expected flattened Dictionary"),
        }
    }
}
