/// Compact 2048-bit validity bitmap (1 = VALID, 0 = NULL).
/// Fast path: `AllValid` performs zero heap allocation and no bitmap reads.
#[derive(Debug, Clone)]
pub enum ValidityMask {
    AllValid,
    /// 32 * 64 = 2048 bits = 256 bytes (4 cache lines).
    Bitmap(Box<[u64; 32]>),
}

impl ValidityMask {
    #[inline]
    pub fn all_valid() -> Self {
        ValidityMask::AllValid
    }

    pub fn all_null() -> Self {
        ValidityMask::Bitmap(Box::new([0_u64; 32]))
    }

    #[inline]
    pub fn is_all_valid(&self) -> bool {
        matches!(self, ValidityMask::AllValid)
    }

    #[inline]
    pub fn is_valid(&self, idx: usize) -> bool {
        match self {
            ValidityMask::AllValid => true,
            ValidityMask::Bitmap(words) => {
                let word = idx >> 6;
                let bit = idx & 63;
                if word >= words.len() {
                    return false;
                }
                (words[word] & (1_u64 << bit)) != 0
            }
        }
    }

    #[inline]
    pub fn set_valid(&mut self, idx: usize) {
        if let ValidityMask::Bitmap(words) = self {
            let word = idx >> 6;
            let bit = idx & 63;
            if word < words.len() {
                words[word] |= 1_u64 << bit;
            }
        }
    }

    #[inline]
    pub fn set_null(&mut self, idx: usize) {
        if matches!(self, ValidityMask::AllValid) {
            *self = ValidityMask::Bitmap(Box::new([u64::MAX; 32]));
        }
        if let ValidityMask::Bitmap(words) = self {
            let word = idx >> 6;
            let bit = idx & 63;
            if word < words.len() {
                words[word] &= !(1_u64 << bit);
            }
        }
    }

    /// Collapses back to `AllValid` if every bit in `0..len` is 1.
    pub fn compact(&mut self, len: usize) {
        let is_full = match self {
            ValidityMask::AllValid => return,
            ValidityMask::Bitmap(words) => {
                let full_words = len >> 6;
                let rem = len & 63;
                let mut ok = true;
                for word in words.iter().take(full_words) {
                    if *word != u64::MAX {
                        ok = false;
                        break;
                    }
                }
                if ok && rem > 0 && full_words < words.len() {
                    let mask = (1_u64 << rem) - 1;
                    ok = (words[full_words] & mask) == mask;
                }
                ok
            }
        };
        if is_full {
            *self = ValidityMask::AllValid;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validity_boundaries() {
        let mut mask = ValidityMask::all_valid();
        assert!(mask.is_all_valid());
        for &idx in &[0, 63, 64, 2047] {
            mask.set_null(idx);
        }
        assert!(!mask.is_all_valid());
        assert!(!mask.is_valid(0));
        assert!(mask.is_valid(1));
        assert!(!mask.is_valid(63));
        assert!(!mask.is_valid(64));
        assert!(mask.is_valid(65));
        assert!(!mask.is_valid(2047));
        assert!(mask.is_valid(2046));

        for &idx in &[0, 63, 64, 2047] {
            mask.set_valid(idx);
        }
        mask.compact(2048);
        assert!(mask.is_all_valid());
    }
}
