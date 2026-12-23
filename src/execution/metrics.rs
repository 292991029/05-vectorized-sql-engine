#[derive(Debug, Default, Clone)]
pub struct OperatorMetrics {
    pub elapsed_ns: u64,
    pub rows_in: u64,
    pub rows_out: u64,
    pub batches_out: u64,
    pub row_groups_total: u64,
    pub row_groups_pruned: u64,
}
