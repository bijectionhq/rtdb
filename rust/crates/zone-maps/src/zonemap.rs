//! Summarize a block once at write time and prune from its in-memory metadata.

use std::collections::BTreeMap;
use std::ops::Bound::{self, Excluded, Included, Unbounded};

use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};

/// A nullable column in the same row order as the block's label masks.
#[derive(Clone, Copy, Debug)]
pub enum Column<'a> {
    Int64(&'a [Option<i64>]),
    Bytes(&'a [Option<&'a [u8]>]),
    Bool(&'a [Option<bool>]),
}

/// Extrema exclude nulls. Ignore both endpoints when every row is null.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ColStats {
    Int64 {
        min: i64,
        max: i64,
        null_count: u32,
        row_count: u32,
    },
    Bytes {
        min: Vec<u8>,
        max: Vec<u8>,
        null_count: u32,
        row_count: u32,
    },
    Bool {
        has_false: bool,
        has_true: bool,
        null_count: u32,
        row_count: u32,
    },
}

/// One entry per immutable block. All masks must use the caller's label vocabulary.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct BlockZoneMap {
    pub block_id: u64,
    pub columns: BTreeMap<String, ColStats>,
    /// Requirements present on every row (bitwise AND).
    pub required_common_labels: [u64; 4],
    /// Requirements present on any row (bitwise OR).
    pub union_labels: [u64; 4],
}

impl BlockZoneMap {
    /// Build a summary from a nonempty block, including labels of all-null rows.
    /// Columns without statistics can be omitted.
    pub fn from_columns<'a>(
        block_id: u64,
        labels: &[[u64; 4]],
        columns: impl IntoIterator<Item = (&'a str, Column<'a>)>,
    ) -> Result<Self> {
        ensure!(!labels.is_empty(), "a block must have at least one row");
        let row_count = u32::try_from(labels.len()).context("block row count exceeds u32")?;
        let mut stats = BTreeMap::new();
        for (name, column) in columns {
            let summary = column
                .summarize(row_count)
                .with_context(|| format!("column {name}"))?;
            ensure!(
                stats.insert(name.to_owned(), summary).is_none(),
                "duplicate column {name}"
            );
        }

        let mut required_common_labels = [u64::MAX; 4];
        let mut union_labels = [0; 4];
        for row in labels {
            for ((common, union), &word) in required_common_labels
                .iter_mut()
                .zip(&mut union_labels)
                .zip(row)
            {
                *common &= word;
                *union |= word;
            }
        }
        Ok(Self {
            block_id,
            columns: stats,
            required_common_labels,
            union_labels,
        })
    }
}

impl Column<'_> {
    fn summarize(self, row_count: u32) -> Result<ColStats> {
        // Keep byte strings borrowed during the pass. Copy only the final extrema.
        fn extrema<T: Copy + Ord + Default>(
            values: &[Option<T>],
            row_count: u32,
        ) -> Result<(T, T, u32)> {
            ensure!(
                values.len() == row_count as usize,
                "expected {row_count} rows"
            );
            let mut present = values.iter().flatten().copied();
            let Some(first) = present.next() else {
                return Ok((T::default(), T::default(), row_count));
            };
            let (mut min, mut max) = (first, first);
            let mut null_count = row_count - 1;
            for value in present {
                min = min.min(value);
                max = max.max(value);
                null_count -= 1;
            }
            Ok((min, max, null_count))
        }

        Ok(match self {
            Self::Int64(values) => {
                let (min, max, null_count) = extrema(values, row_count)?;
                ColStats::Int64 {
                    min,
                    max,
                    null_count,
                    row_count,
                }
            },
            Self::Bytes(values) => {
                let (min, max, null_count) = extrema(values, row_count)?;
                ColStats::Bytes {
                    min: min.to_vec(),
                    max: max.to_vec(),
                    null_count,
                    row_count,
                }
            },
            Self::Bool(values) => {
                let (min, max, null_count) = extrema(values, row_count)?;
                ColStats::Bool {
                    has_false: null_count < row_count && !min,
                    has_true: max,
                    null_count,
                    row_count,
                }
            },
        })
    }
}

/// Bytes compare lexicographically as unsigned octets. False precedes true.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ZoneValue {
    Int64(i64),
    Bytes(Vec<u8>),
    Bool(bool),
}

/// Only non-null values match a leaf. Both endpoints of `Between` are inclusive.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ZonePredicate {
    Eq(String, ZoneValue),
    Gt(String, ZoneValue),
    Gte(String, ZoneValue),
    Lt(String, ZoneValue),
    Lte(String, ZoneValue),
    Between(String, ZoneValue, ZoneValue),
    IsNotNull(String),
    And(Vec<Self>),
    Or(Vec<Self>),
}

impl ZonePredicate {
    fn may_match(&self, block: &BlockZoneMap) -> bool {
        let (name, lower, upper) = match self {
            Self::Eq(name, value) => (name, Included(value), Included(value)),
            Self::Gt(name, value) => (name, Excluded(value), Unbounded),
            Self::Gte(name, value) => (name, Included(value), Unbounded),
            Self::Lt(name, value) => (name, Unbounded, Excluded(value)),
            Self::Lte(name, value) => (name, Unbounded, Included(value)),
            Self::Between(name, low, high) => (name, Included(low), Included(high)),
            Self::IsNotNull(name) => (name, Unbounded, Unbounded),
            Self::And(terms) => return terms.iter().all(|term| term.may_match(block)),
            Self::Or(terms) => return terms.iter().any(|term| term.may_match(block)),
        };
        let Some(stats) = block.columns.get(name) else {
            return true;
        };

        match stats {
            ColStats::Int64 {
                min,
                max,
                null_count,
                row_count,
            } => {
                null_count != row_count
                    && overlaps(*min, *max, lower, upper, |value| match value {
                        ZoneValue::Int64(n) => Some(*n),
                        ZoneValue::Bytes(_) | ZoneValue::Bool(_) => None,
                    })
            },
            ColStats::Bytes {
                min,
                max,
                null_count,
                row_count,
            } => {
                null_count != row_count
                    && overlaps(min, max, lower, upper, |value| match value {
                        ZoneValue::Bytes(bytes) => Some(bytes),
                        ZoneValue::Int64(_) | ZoneValue::Bool(_) => None,
                    })
            },
            ColStats::Bool {
                has_false,
                has_true,
                null_count,
                row_count,
            } => {
                null_count != row_count
                    && overlaps(!*has_false, *has_true, lower, upper, |value| match value {
                        ZoneValue::Bool(flag) => Some(*flag),
                        ZoneValue::Int64(_) | ZoneValue::Bytes(_) => None,
                    })
            },
        }
    }
}

// A query can exclude a block only if its interval is disjoint from [min, max].
// Project literals to the column type without allocating or ordering unlike types.
fn overlaps<'a, T: Ord>(
    min: T,
    max: T,
    lower: Bound<&'a ZoneValue>,
    upper: Bound<&'a ZoneValue>,
    project: impl Fn(&'a ZoneValue) -> Option<T>,
) -> bool {
    let intersects = match (lower.map(&project), upper.map(project)) {
        (Included(Some(low)), Included(Some(high))) => low <= high && low <= max && high >= min,
        (Included(Some(low)), Unbounded) => low <= max,
        (Excluded(Some(low)), Unbounded) => low < max,
        (Unbounded, Included(Some(high))) => high >= min,
        (Unbounded, Excluded(Some(high))) => high > min,
        // IsNotNull, a type mismatch or an unsupported interval cannot exclude a value.
        _ => true,
    };
    // Never use inverted metadata to rule out a block. IsNotNull needs no byte comparisons.
    intersects || min > max
}

/// IDs follow catalog order. Each skipped block contributes to exactly one count.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PrunePlan {
    /// Blocks that may contain at least one cleared match.
    pub scan_blocks: Vec<u64>,
    /// Subset of `scan_blocks` for which every row is cleared.
    pub fast_cleared_blocks: Vec<u64>,
    pub skipped_by_clearance: usize,
    pub skipped_by_range: usize,
}

#[inline]
fn cleared([a, b, c, d]: [u64; 4], [w, x, y, z]: [u64; 4]) -> bool {
    ((a & !w) | (b & !x) | (c & !y) | (d & !z)) == 0
}

/// Plan reads from trusted summaries with unique block IDs. Always apply the row
/// predicate, and check row labels unless the block is in `fast_cleared_blocks`.
#[must_use]
pub fn prune_blocks(
    catalog: &[BlockZoneMap],
    pred: &ZonePredicate,
    caller_clearance: [u64; 4],
) -> PrunePlan {
    let mut plan = PrunePlan::default();
    for block in catalog {
        if !cleared(block.required_common_labels, caller_clearance) {
            plan.skipped_by_clearance += 1;
        } else if !pred.may_match(block) {
            plan.skipped_by_range += 1;
        } else {
            plan.scan_blocks.push(block.block_id);
            if cleared(block.union_labels, caller_clearance) {
                plan.fast_cleared_blocks.push(block.block_id);
            }
        }
    }
    plan
}
