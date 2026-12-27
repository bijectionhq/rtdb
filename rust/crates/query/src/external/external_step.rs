//! What a statement offers to an external source, and what it takes back from one.
//!
//! `verification/verus/w39_c05_steps` mounts this file and `rust/crates/query` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a filter compares its column with its value.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ExternalComparison { Equal, Less, LessOrEqual, Greater, GreaterOrEqual }

/// What follows one answer of a partition.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Pull {
    /// The batch has rows, so the scan hands it on.
    Give,
    /// The batch is empty, and the partition may hold more.
    Again,
    /// The partition is at its end.
    NextPartition,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn holds(comparison: ExternalComparison, left: int, right: int) -> bool {
    match comparison {
        ExternalComparison::Equal => left == right,
        ExternalComparison::Less => left < right,
        ExternalComparison::LessOrEqual => left <= right,
        ExternalComparison::Greater => left > right,
        ExternalComparison::GreaterOrEqual => left >= right,
    }
}

}

/// The comparison that says the same with its sides exchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|left: int, right: int| #[trigger] holds(out, left, right) == holds(comparison, right, left),
))]
pub(super) fn mirrored(comparison: ExternalComparison) -> ExternalComparison {
    match comparison {
        ExternalComparison::Equal => ExternalComparison::Equal,
        ExternalComparison::Less => ExternalComparison::Greater,
        ExternalComparison::LessOrEqual => ExternalComparison::GreaterOrEqual,
        ExternalComparison::Greater => ExternalComparison::Less,
        ExternalComparison::GreaterOrEqual => ExternalComparison::LessOrEqual,
    }
}

/// The comparison with the column on the left, where `constant_first` says that the statement wrote the constant there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|column: int, constant: int| #[trigger] holds(out, column, constant)
        == if constant_first { holds(comparison, constant, column) } else { holds(comparison, column, constant) },
))]
pub(super) fn oriented(comparison: ExternalComparison, constant_first: bool) -> ExternalComparison {
    if constant_first { mirrored(comparison) } else { comparison }
}

/// Whether a source may see the value of a filter. No row meets a comparison with a missing value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(null || undefined)))]
pub(super) fn is_offered(null: bool, undefined: bool) -> bool {
    !null && !undefined
}

/// `rows` is the size of the batch that the partition gave, or None at its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is NextPartition <==> rows is None,
    out is Again <==> rows == Some(0usize),
    out is Give <==> (rows matches Some(count) && count > 0),
))]
pub(super) fn after_batch(rows: Option<usize>) -> Pull {
    match rows {
        None => Pull::NextPartition,
        Some(count) => if count == 0 { Pull::Again } else { Pull::Give },
    }
}

/// Whether a column of a batch is the one that its source declared. Only a nullable column may hold nulls.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_name && same_type && same_metadata && (nulls > 0 ==> nullable)),
))]
pub(super) fn is_declared(same_name: bool, same_type: bool, same_metadata: bool, nullable: bool, nulls: usize) -> bool {
    same_name && same_type && same_metadata && (nullable || nulls == 0)
}
