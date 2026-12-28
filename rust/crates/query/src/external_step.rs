//! What a statement offers to an external source, what it takes back from one, and what the registry of the sources admits.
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
pub(crate) enum Pull {
    /// The batch has rows, so the scan hands it on.
    Give,
    /// The batch is empty, and the partition may hold more.
    Again,
    /// The partition is at its end.
    NextPartition,
}

/// What a registry says of one more entry: a table at its name, or a column of a table.
pub(crate) enum Admission<T, E> {
    /// The name belongs to something else, whatever the entry holds.
    Reserved,
    /// The entry itself cannot be read.
    Unreadable(E),
    /// Another entry has the name.
    Taken,
    Admitted(T),
}

/// What the removal of one table takes out of the registry.
pub(crate) enum Removal { Nothing, Table, Catalog }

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
pub(crate) fn mirrored(comparison: ExternalComparison) -> ExternalComparison {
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
pub(crate) fn oriented(comparison: ExternalComparison, constant_first: bool) -> ExternalComparison {
    if constant_first { mirrored(comparison) } else { comparison }
}

/// Whether a source may see the value of a filter. No row meets a comparison with a missing value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(null || undefined)))]
pub(crate) fn is_offered(null: bool, undefined: bool) -> bool {
    !null && !undefined
}

/// `rows` is the size of the batch that the partition gave, or None at its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is NextPartition <==> rows is None,
    out is Again <==> rows == Some(0usize),
    out is Give <==> (rows matches Some(count) && count > 0),
))]
pub(crate) fn after_batch(rows: Option<usize>) -> Pull {
    match rows {
        None => Pull::NextPartition,
        Some(count) => if count == 0 { Pull::Again } else { Pull::Give },
    }
}

/// Whether a column of a batch is the one that its source declared. Only a nullable column may hold nulls.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_name && same_type && same_metadata && (nulls > 0 ==> nullable)),
))]
pub(crate) fn is_declared(same_name: bool, same_type: bool, same_metadata: bool, nullable: bool, nulls: usize) -> bool {
    same_name && same_type && same_metadata && (nullable || nulls == 0)
}

/// Whether an entry joins its registry. `read` is what the entry holds, or why it cannot be read, and `taken` says that
/// the registry has its name already. The first fault in the order of [`Admission`] is the one that is named.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Admitted <==> !reserved && read is Ok && !taken,
    out == if reserved { Admission::<T, E>::Reserved } else {
        match read {
            Err(error) => Admission::Unreadable(error),
            Ok(entry) => if taken { Admission::Taken } else { Admission::Admitted(entry) },
        }
    },
))]
pub(crate) fn admitted<T, E>(reserved: bool, read: Result<T, E>, taken: bool) -> Admission<T, E> {
    if reserved { return Admission::Reserved; }
    match read {
        Err(error) => Admission::Unreadable(error),
        Ok(entry) => if taken { Admission::Taken } else { Admission::Admitted(entry) },
    }
}

/// `held` counts the tables of the catalog before the removal, and `found` says that the table is one of them. A catalog
/// leaves with its last table, so no statement sees a catalog without one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Nothing <==> !found,
    out is Table <==> found && held > 1,
    out is Catalog <==> found && held <= 1,
))]
pub(crate) fn removal(held: usize, found: bool) -> Removal {
    if !found { return Removal::Nothing; }
    if held <= 1 { Removal::Catalog } else { Removal::Table }
}
