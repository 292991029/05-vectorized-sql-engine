use crate::types::ScalarValue;
use std::cmp::Ordering;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableFilterOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    IsNull,
    IsNotNull,
}

impl TableFilterOp {
    pub fn symbol(self) -> &'static str {
        match self {
            TableFilterOp::Eq => "=",
            TableFilterOp::NotEq => "!=",
            TableFilterOp::Lt => "<",
            TableFilterOp::LtEq => "<=",
            TableFilterOp::Gt => ">",
            TableFilterOp::GtEq => ">=",
            TableFilterOp::IsNull => "IS NULL",
            TableFilterOp::IsNotNull => "IS NOT NULL",
        }
    }
}

/// Simple single-column predicate pushed down to `ParquetScan` for RowGroup Min/Max pruning.
#[derive(Debug, Clone, PartialEq)]
pub struct TableFilter {
    pub col_idx: usize,
    pub op: TableFilterOp,
    pub value: ScalarValue,
}

impl TableFilter {
    pub fn new(col_idx: usize, op: TableFilterOp, value: ScalarValue) -> Self {
        Self { col_idx, op, value }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowGroupPruningDecision {
    /// Entire RowGroup provably violates the filter and can be skipped.
    AllSkip,
    /// Entire RowGroup provably satisfies the filter.
    AllPass,
    /// RowGroup may contain matching rows and must be scanned.
    Partial,
}

/// Evaluates a `TableFilter` against RowGroup statistics (`min`, `max`, `null_count`, `num_rows`).
/// Returns `AllSkip` only when it is mathematically certain no row can match.
pub fn evaluate_min_max(
    filter: &TableFilter,
    min: Option<&ScalarValue>,
    max: Option<&ScalarValue>,
    null_count: Option<u64>,
    num_rows: u64,
) -> RowGroupPruningDecision {
    let all_null = matches!(null_count, Some(nc) if nc == num_rows && num_rows > 0);
    let no_null = matches!(null_count, Some(0));

    match filter.op {
        TableFilterOp::IsNull => {
            if no_null {
                RowGroupPruningDecision::AllSkip
            } else if all_null {
                RowGroupPruningDecision::AllPass
            } else {
                RowGroupPruningDecision::Partial
            }
        }
        TableFilterOp::IsNotNull => {
            if all_null {
                RowGroupPruningDecision::AllSkip
            } else if no_null {
                RowGroupPruningDecision::AllPass
            } else {
                RowGroupPruningDecision::Partial
            }
        }
        _ => {
            if all_null || filter.value.is_null() {
                return RowGroupPruningDecision::AllSkip;
            }
            let (Some(min_v), Some(max_v)) = (min, max) else {
                return RowGroupPruningDecision::Partial;
            };
            let (Ok(Some(min_cmp)), Ok(Some(max_cmp))) = (
                min_v.partial_cmp_values(&filter.value),
                max_v.partial_cmp_values(&filter.value),
            ) else {
                return RowGroupPruningDecision::Partial;
            };

            use Ordering::*;
            match filter.op {
                TableFilterOp::Eq => {
                    if min_cmp == Greater || max_cmp == Less {
                        RowGroupPruningDecision::AllSkip
                    } else if min_cmp == Equal && max_cmp == Equal && no_null {
                        RowGroupPruningDecision::AllPass
                    } else {
                        RowGroupPruningDecision::Partial
                    }
                }
                TableFilterOp::NotEq => {
                    // Parquet Float/Double statistics exclude NaN, so `min == max == val`
                    // cannot prove no row satisfies `col != val` (`NaN != val` is true).
                    let is_float = matches!(filter.value, ScalarValue::Float64(_))
                        || matches!(min_v, ScalarValue::Float64(_))
                        || matches!(max_v, ScalarValue::Float64(_));
                    if !is_float && min_cmp == Equal && max_cmp == Equal && no_null {
                        RowGroupPruningDecision::AllSkip
                    } else if (min_cmp == Greater || max_cmp == Less) && no_null {
                        RowGroupPruningDecision::AllPass
                    } else {
                        RowGroupPruningDecision::Partial
                    }
                }
                TableFilterOp::Lt => {
                    if min_cmp == Greater || min_cmp == Equal {
                        RowGroupPruningDecision::AllSkip
                    } else if max_cmp == Less && no_null {
                        RowGroupPruningDecision::AllPass
                    } else {
                        RowGroupPruningDecision::Partial
                    }
                }
                TableFilterOp::LtEq => {
                    if min_cmp == Greater {
                        RowGroupPruningDecision::AllSkip
                    } else if (max_cmp == Less || max_cmp == Equal) && no_null {
                        RowGroupPruningDecision::AllPass
                    } else {
                        RowGroupPruningDecision::Partial
                    }
                }
                TableFilterOp::Gt => {
                    if max_cmp == Less || max_cmp == Equal {
                        RowGroupPruningDecision::AllSkip
                    } else if min_cmp == Greater && no_null {
                        RowGroupPruningDecision::AllPass
                    } else {
                        RowGroupPruningDecision::Partial
                    }
                }
                TableFilterOp::GtEq => {
                    if max_cmp == Less {
                        RowGroupPruningDecision::AllSkip
                    } else if (min_cmp == Greater || min_cmp == Equal) && no_null {
                        RowGroupPruningDecision::AllPass
                    } else {
                        RowGroupPruningDecision::Partial
                    }
                }
                TableFilterOp::IsNull | TableFilterOp::IsNotNull => unreachable!(),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_evaluate_min_max_decisions() {
        let min = ScalarValue::Int64(10);
        let max = ScalarValue::Int64(20);

        assert_eq!(
            evaluate_min_max(&TableFilter::new(0, TableFilterOp::Gt, ScalarValue::Int64(20)), Some(&min), Some(&max), Some(0), 100),
            RowGroupPruningDecision::AllSkip
        );
        assert_eq!(
            evaluate_min_max(&TableFilter::new(0, TableFilterOp::Gt, ScalarValue::Int64(5)), Some(&min), Some(&max), Some(0), 100),
            RowGroupPruningDecision::AllPass
        );
        assert_eq!(
            evaluate_min_max(&TableFilter::new(0, TableFilterOp::Gt, ScalarValue::Int64(15)), Some(&min), Some(&max), Some(0), 100),
            RowGroupPruningDecision::Partial
        );
        assert_eq!(
            evaluate_min_max(&TableFilter::new(0, TableFilterOp::Lt, ScalarValue::Int64(10)), Some(&min), Some(&max), Some(0), 100),
            RowGroupPruningDecision::AllSkip
        );
        assert_eq!(
            evaluate_min_max(&TableFilter::new(0, TableFilterOp::Eq, ScalarValue::Int64(10)), Some(&min), Some(&min), Some(0), 100),
            RowGroupPruningDecision::AllPass
        );
        // All-null RowGroup skips any value comparison
        assert_eq!(
            evaluate_min_max(&TableFilter::new(0, TableFilterOp::Eq, ScalarValue::Int64(10)), None, None, Some(100), 100),
            RowGroupPruningDecision::AllSkip
        );
        assert_eq!(
            evaluate_min_max(&TableFilter::new(0, TableFilterOp::IsNull, ScalarValue::Null), None, None, Some(100), 100),
            RowGroupPruningDecision::AllPass
        );
        assert_eq!(
            evaluate_min_max(&TableFilter::new(0, TableFilterOp::IsNull, ScalarValue::Null), None, None, Some(0), 100),
            RowGroupPruningDecision::AllSkip
        );
    }
}
