//! Which versions a rebuild from a history counts, what it is charged for them, and how it goes on with less memory.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the read of one group of rows gave.
#[derive(Clone, Copy)]
pub(super) enum GroupRead {
    Rows { empty: bool },
    /// The memory of the group did not hold its rows.
    Exhausted,
    Failed,
}

/// What a stream of groups does with it.
#[derive(Clone, Copy)]
pub(super) enum GroupNext {
    /// The group has no row, so the next one is read.
    Skip,
    /// The answer of the read goes to the caller, an error too.
    Give,
    /// Both halves of the group are read instead.
    Split,
    /// The group is one row, which no smaller group can hold.
    Refuse,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn capped(bytes: int) -> int {
    if bytes > usize::MAX { usize::MAX as int } else { bytes }
}

/// How many ids the span holds.
pub open spec fn width(lower: u128, upper: u128) -> int {
    if lower <= upper { upper - lower + 1 } else { 0 }
}

}

/// Whether a census counts the rows of a table. `dropped` is `None` for a table without a definition at the cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> included && dropped != Some(true),
))]
pub(super) fn counts_table(included: bool, dropped: Option<bool>) -> bool {
    match dropped {
        Some(gone) => included && !gone,
        None => included,
    }
}

/// Whether a left-out erase is one of the parent's above the cut of the fork.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> parents && position > cut,
))]
pub(super) fn erased_above(parents: bool, position: u64, cut: u64) -> bool {
    parents && cut < position
}

/// The charge once `bytes` more are held.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(held + bytes), out >= held,
))]
pub(super) fn grown(held: usize, bytes: usize) -> usize {
    if bytes <= usize::MAX - held { held + bytes } else { usize::MAX }
}

/// Charge every live version slot before allocating the membership set.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(held + rows * stride), out >= held,
))]
pub(super) fn live_charge(held: usize, rows: usize, stride: usize) -> usize {
    held.saturating_add(rows.saturating_mul(stride))
}

/// The charge once a version of `added` bytes takes the place of one of `freed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        freed <= held ==> out == capped(held - freed + added),
        freed > held ==> out == added,
))]
pub(super) fn replaced(held: usize, freed: usize, added: usize) -> usize {
    let left = if freed <= held { held - freed } else { 0 };
    grown(left, added)
}

/// Whether a span whose rows did not fit is read again in two halves. A span of one id has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> exhausted && width(lower, upper) > 1,
))]
pub(super) fn splits_span(exhausted: bool, lower: u128, upper: u128) -> bool {
    exhausted && lower < upper
}

/// Where a list of rows that did not fit is cut in two parts, neither of them empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> exhausted && rows > 1,
        out matches Some(at) ==> 0 < at < rows,
))]
pub(super) fn splits_rows(exhausted: bool, rows: usize) -> Option<usize> {
    if exhausted && rows > 1 { Some(rows / 2) } else { None }
}

/// What becomes of the group between `lower` and `upper`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Skip <==> read == (GroupRead::Rows { empty: true }),
        out is Split <==> read is Exhausted && width(lower, upper) > 1,
        out is Refuse <==> read is Exhausted && width(lower, upper) <= 1,
))]
pub(super) fn group_next(read: GroupRead, lower: u128, upper: u128) -> GroupNext {
    match read {
        GroupRead::Rows { empty } => if empty { GroupNext::Skip } else { GroupNext::Give },
        GroupRead::Exhausted => if splits_span(true, lower, upper) { GroupNext::Split } else { GroupNext::Refuse },
        GroupRead::Failed => GroupNext::Give,
    }
}

/// Whether the fold of the deadlines passes over a version. An erase counts at every cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> erase || !above,
))]
pub(super) fn passes_over(above: bool, erase: bool) -> bool {
    above && !erase
}

/// Whether a version of a file also stands in the live index: its row does, or its batch does where rows are batch times.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        row ==> out,
        !row ==> (out <==> batch_times && batch),
))]
pub(super) fn still_live(row: bool, batch_times: bool, batch: bool) -> bool {
    row || (batch_times && batch)
}

/// Whether a filtered fork keeps a label of a batch. The unknown label names no row, so every fork takes it over.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !unknown && !of_row && !of_sample,
))]
pub(super) fn keeps_label(unknown: bool, of_row: bool, of_sample: bool) -> bool {
    unknown || of_row || of_sample
}

/// Whether a version of a row adds nothing to a selection that has the row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> selected && !weighs_versions,
))]
pub(super) fn already_selected(selected: bool, weighs_versions: bool) -> bool {
    selected && !weighs_versions
}

/// A delete loses its image only when the full lineage marks it as a tombstone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !erase && !redacted && !tombstoned_delete,
))]
pub(super) fn image_emptied(erase: bool, redacted: bool, tombstoned_delete: bool) -> bool {
    erase || redacted || tombstoned_delete
}
