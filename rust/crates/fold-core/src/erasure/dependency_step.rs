//! What an entry of a receipt's attachment stands for, which receipts an erase closes, and when an attachment widens.
//!
//! Verus area `receipt_dependency`.
#![allow(unexpected_cfgs)]

use super::attachment_step::{Marker, identify};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an entry names.
#[derive(Clone, Copy)]
pub(super) enum Dependency {
    /// The answer of a decision whose own erase covers it.
    Withheld,
    /// Some fold that an inherited erase may have changed, as long as this member has not resolved it.
    Unresolved,
    /// Any row of the lineage.
    Any,
    /// One unit, one row or the aggregate of one table.
    Named,
}

/// Read the reserved entries in priority order, even if two reserved names have the same digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Withheld) == (*digest == *withheld),
    (out is Unresolved) == (*digest != *withheld && *digest == *unresolved),
    (out is Any) == (*digest != *withheld && *digest != *unresolved && *digest == *any),
    (out is Named) == (*digest != *withheld && *digest != *unresolved && *digest != *any),
))]
pub(super) fn classify(digest: &[u8; 32], withheld: &[u8; 32], unresolved: &[u8; 32], any: &[u8; 32]) -> Dependency {
    match identify(digest, withheld, unresolved, any) {
        Some(Marker::Withheld) => Dependency::Withheld,
        Some(Marker::Unresolved) => Dependency::Unresolved,
        Some(Marker::Lineage) => Dependency::Any,
        None => Dependency::Named,
    }
}

/// Whether a receipt recorded at `version` is closed by one of its entries. `held`: the masks hold the digest as a closed unit.
/// `below`: receipts under this version are older than the last erase that reaches the entry. `owes`: an inherited erase still
/// waits for this member's resolution.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (held || match entry {
        Dependency::Withheld => true,
        Dependency::Unresolved => owes,
        Dependency::Any => owes || (below is Some && version < below->0),
        Dependency::Named => below is Some && version < below->0,
    }),
))]
pub(super) fn closes(entry: Dependency, held: bool, version: u64, below: Option<u64>, owes: bool) -> bool {
    let older = match below {
        Some(below) => version < below,
        None => false,
    };
    held || match entry {
        Dependency::Withheld => true,
        Dependency::Unresolved => owes,
        Dependency::Any => owes || older,
        Dependency::Named => older,
    }
}

/// Whether an attachment lists its rows one by one. Otherwise it names their tables.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (rows <= bound)))]
pub(super) fn lists_rows(rows: usize, bound: usize) -> bool { rows <= bound }

/// Whether an attachment lists its tables one by one. Otherwise it names the lineage.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!any && tables <= bound)))]
pub(super) fn lists_tables(any: bool, tables: usize, bound: usize) -> bool { !any && tables <= bound }

/// What to write beside units and individual rows.
pub(super) enum Coverage {
    RowsOnly,
    TablesAndUnresolved,
    Lineage,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is RowsOnly) == (!any && tables == 0),
    (out is TablesAndUnresolved) == (!any && 0 < tables <= bound),
    (out is Lineage) == (any || tables > bound),
))]
pub(super) fn coverage(any: bool, tables: usize, bound: usize) -> Coverage {
    if !lists_tables(any, tables, bound) { Coverage::Lineage }
    else if tables == 0 { Coverage::RowsOnly }
    else { Coverage::TablesAndUnresolved }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (listed && empty && !any),
))]
pub(crate) fn rows_complete(listed: bool, empty: bool, any: bool) -> bool {
    listed && empty && !any
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if held { Dependency::Withheld } else { entry }),
))]
pub(super) fn lookup_dependency(entry: Dependency, held: bool) -> Dependency {
    if held { Dependency::Withheld } else { entry }
}
