//! Order, grouping and change rules for the rows of a census fold.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn behind(at: i64, held: i64) -> bool {
    at < held
}

pub open spec fn latest(at: i64, held: i64) -> i64 {
    if at < held { held } else { at }
}

pub open spec fn ascending(slots: Seq<u8>) -> bool {
    forall|i: int, j: int| 0 <= i < j < slots.len() ==> #[trigger] slots[i] < #[trigger] slots[j]
}

pub open spec fn grouped(bucket: usize, slots: Seq<u8>, other: usize, others: Seq<u8>) -> bool {
    bucket == other && slots == others
}
}

/// Whether a fold that stands at `held` was asked to go back to `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> behind(at, held),
))]
pub(super) fn regresses(at: i64, held: i64) -> bool {
    at < held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == latest(at, held), out >= at, out >= held,
))]
pub(super) fn later(at: i64, held: i64) -> i64 {
    if at < held { held } else { at }
}

/// Whether the next change of a row falls at `at` or before it. A row without one never changes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (change matches Some(time) && time <= at),
))]
pub(super) fn change_due(change: Option<i64>, at: i64) -> bool {
    match change { Some(time) => time <= at, None => false }
}

/// Whether the counter slots of a row stand in order, none twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ascending(slots@),
))]
pub(super) fn slots_ascend(slots: &[u8]) -> bool {
    let mut next = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= next,
            next <= slots@.len() || slots@.len() == 0,
            forall|i: int, j: int| 0 <= i < j < next && j < slots@.len() ==> #[trigger] slots@[i] < #[trigger] slots@[j],
        decreases slots@.len() - next,
    ))]
    while next < slots.len() {
        if slots[next - 1] >= slots[next] {
            return false;
        }
        next += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left@ == right@),
))]
pub(super) fn same_slots(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= left@.len(),
            left@.len() == right@.len(),
            forall|i: int| 0 <= i < next ==> #[trigger] left@[i] == right@[i],
        decreases left@.len() - next,
    ))]
    while next < left.len() {
        if left[next] != right[next] {
            return false;
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ =~= right@); }
    true
}

/// Whether two rows are counted in one group and by the same counters.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> grouped(bucket, slots@, other, others@),
))]
pub(super) fn same_group(bucket: usize, slots: &[u8], other: usize, others: &[u8]) -> bool {
    bucket == other && same_slots(slots, others)
}

/// Whether a put may write a row: a new one, or one that is held in the same group.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (held_group != Some(false)),
))]
pub(super) fn admits_put(held_group: Option<bool>) -> bool {
    match held_group { Some(same) => same, None => true }
}

/// Whether a counted version is of an earlier table of its name. Version zero names no transaction, so it does not tell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (version != 0 && predates),
))]
pub(super) fn earlier_table(version: u64, predates: bool) -> bool {
    version > 0 && predates
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!counted && rows == 0),
))]
pub(super) fn counts_any(counted: bool, rows: usize) -> bool {
    counted || rows > 0
}

/// Whether two folds stand at one cut and one moment, with as many rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cut.0 == cut.1 && moment.0 == moment.1 && rows.0 == rows.1),
))]
pub(super) fn same_heads(cut: (i64, i64), moment: (i64, i64), rows: (usize, usize)) -> bool {
    cut.0 == cut.1 && moment.0 == moment.1 && rows.0 == rows.1
}
