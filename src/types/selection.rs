use std::sync::Arc;

/// Zero-copy row selection index vector shared across columns of a filtered `DataChunk`.
/// For filter outputs, indices are strictly ascending and `< underlying_capacity`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectionVector {
    indices: Arc<Vec<u32>>,
}

impl SelectionVector {
    pub fn new(indices: Vec<u32>) -> Self {
        Self {
            indices: Arc::new(indices),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.indices.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.indices.is_empty()
    }

    #[inline]
    pub fn as_slice(&self) -> &[u32] {
        &self.indices
    }

    #[inline]
    pub fn get(&self, logical_idx: usize) -> Option<u32> {
        self.indices.get(logical_idx).copied()
    }

    /// Composes `self` (outer) with `inner` indices referencing positions inside `self`.
    /// Produces a single flattened `SelectionVector` instead of nesting dictionaries.
    pub fn compose(&self, inner: &SelectionVector) -> SelectionVector {
        let mut out = Vec::with_capacity(inner.len());
        for &pos in inner.as_slice() {
            if let Some(&mapped) = self.indices.get(pos as usize) {
                out.push(mapped);
            }
        }
        SelectionVector::new(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_selection_compose() {
        let outer = SelectionVector::new(vec![1, 3, 5, 7, 9]);
        let inner = SelectionVector::new(vec![0, 2, 4]);
        let composed = outer.compose(&inner);
        assert_eq!(composed.as_slice(), &[1, 5, 9]);
    }
}
