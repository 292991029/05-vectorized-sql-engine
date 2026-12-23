const EMPTY_SALT: u16 = 0;
pub const SENTINEL_NONE: u32 = u32::MAX;

#[derive(Debug, Clone, Copy)]
struct Slot {
    salt: u16,
    entry: u32,
}

impl Slot {
    #[inline]
    fn empty() -> Self {
        Self {
            salt: EMPTY_SALT,
            entry: 0,
        }
    }
}

#[inline]
fn hash_salt(hash: u64) -> u16 {
    ((hash >> 48) as u16) | 1
}

/// Open-addressing linear-probing hash table with 16-bit salt filtering and <= 50% load factor.
/// Used by `VectorizedHashAggregate`.
#[derive(Debug, Clone)]
pub struct OpenHashIndex {
    slots: Vec<Slot>,
    len: usize,
}

impl Default for OpenHashIndex {
    fn default() -> Self {
        Self::with_capacity(64)
    }
}

impl OpenHashIndex {
    pub fn with_capacity(min_cap: usize) -> Self {
        let cap = min_cap.max(16).next_power_of_two();
        Self {
            slots: vec![Slot::empty(); cap],
            len: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn grow(&mut self, hashes: &[u64]) {
        let new_cap = self.slots.len() * 2;
        let mask = new_cap - 1;
        let mut new_slots = vec![Slot::empty(); new_cap];
        for slot in &self.slots {
            if slot.salt == EMPTY_SALT {
                continue;
            }
            let h = hashes[slot.entry as usize];
            let mut pos = (h as usize) & mask;
            while new_slots[pos].salt != EMPTY_SALT {
                pos = (pos + 1) & mask;
            }
            new_slots[pos] = *slot;
        }
        self.slots = new_slots;
    }

    /// Looks up an existing entry matching `hash` and `eq(entry_id)`, or inserts `next_entry_id`.
    /// Returns `(entry_id, inserted_new)`.
    pub fn find_or_insert<F>(
        &mut self,
        hash: u64,
        next_entry_id: u32,
        entry_hashes: &[u64],
        eq: F,
    ) -> (u32, bool)
    where
        F: Fn(u32) -> bool,
    {
        if (self.len + 1) * 2 > self.slots.len() {
            self.grow(entry_hashes);
        }
        let mask = self.slots.len() - 1;
        let salt = hash_salt(hash);
        let mut pos = (hash as usize) & mask;

        loop {
            let slot = self.slots[pos];
            if slot.salt == EMPTY_SALT {
                self.slots[pos] = Slot {
                    salt,
                    entry: next_entry_id,
                };
                self.len += 1;
                return (next_entry_id, true);
            }
            if slot.salt == salt && eq(slot.entry) {
                return (slot.entry, false);
            }
            pos = (pos + 1) & mask;
        }
    }
}

/// Open-addressing hash index for `HashJoin` supporting duplicate keys via a flat intrusive
/// `next_row: Vec<u32>` chain (zero per-key `Vec` allocations).
#[derive(Debug, Clone)]
pub struct JoinHashIndex {
    slots: Vec<Slot>,
    next_row: Vec<u32>,
    row_hashes: Vec<u64>,
}

impl JoinHashIndex {
    pub fn new(estimated_rows: usize) -> Self {
        let cap = (estimated_rows.saturating_mul(2)).max(64).next_power_of_two();
        Self {
            slots: vec![Slot::empty(); cap],
            next_row: Vec::with_capacity(estimated_rows),
            row_hashes: Vec::with_capacity(estimated_rows),
        }
    }

    fn ensure_capacity(&mut self, rows_inserted: usize) {
        if (rows_inserted + 1) * 2 > self.slots.len() {
            let new_cap = self.slots.len() * 2;
            let mask = new_cap - 1;
            let mut new_slots = vec![Slot::empty(); new_cap];
            for slot in &self.slots {
                if slot.salt == EMPTY_SALT {
                    continue;
                }
                let h = self.row_hashes[slot.entry as usize];
                let mut pos = (h as usize) & mask;
                while new_slots[pos].salt != EMPTY_SALT {
                    pos = (pos + 1) & mask;
                }
                new_slots[pos] = *slot;
            }
            self.slots = new_slots;
        }
    }

    /// Inserts build row `row_id` with hash `hash`. Returns nothing; keeps intrusive chain linked.
    pub fn insert(&mut self, row_id: u32, hash: u64) {
        let idx = row_id as usize;
        if self.next_row.len() <= idx {
            self.next_row.resize(idx + 1, SENTINEL_NONE);
            self.row_hashes.resize(idx + 1, 0);
        }
        self.row_hashes[idx] = hash;
        self.ensure_capacity(idx + 1);

        let mask = self.slots.len() - 1;
        let salt = hash_salt(hash);
        let mut pos = (hash as usize) & mask;
        // Find existing bucket for exact hash, or an empty slot.
        // We group duplicates sharing the same hash onto one slot chain for compact lookup.
        loop {
            let slot = self.slots[pos];
            if slot.salt == EMPTY_SALT {
                self.slots[pos] = Slot {
                    salt,
                    entry: row_id,
                };
                self.next_row[idx] = SENTINEL_NONE;
                return;
            }
            if slot.salt == salt && self.row_hashes[slot.entry as usize] == hash {
                self.next_row[idx] = slot.entry;
                self.slots[pos].entry = row_id;
                return;
            }
            pos = (pos + 1) & mask;
        }
    }

    /// Returns the head `row_id` matching `hash`, or `None` if no slot shares that hash.
    /// Caller follows `self.next(row_id)` and checks full key equality.
    #[inline]
    pub fn lookup_head(&self, hash: u64) -> Option<u32> {
        let mask = self.slots.len() - 1;
        let salt = hash_salt(hash);
        let mut pos = (hash as usize) & mask;
        loop {
            let slot = self.slots[pos];
            if slot.salt == EMPTY_SALT {
                return None;
            }
            if slot.salt == salt && self.row_hashes[slot.entry as usize] == hash {
                return Some(slot.entry);
            }
            pos = (pos + 1) & mask;
        }
    }

    #[inline]
    pub fn next(&self, row_id: u32) -> Option<u32> {
        let n = self.next_row.get(row_id as usize).copied().unwrap_or(SENTINEL_NONE);
        if n == SENTINEL_NONE { None } else { Some(n) }
    }
}
