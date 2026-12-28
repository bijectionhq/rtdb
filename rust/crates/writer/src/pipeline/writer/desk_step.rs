//! What the writer decides from facts that it holds: whom it wakes, what its head witnesses, and which orders are plain.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A retirement hides a model from an erase only where it came after the erase.
pub open spec fn after(retired_at: u64, erased_at: u64) -> bool {
    (retired_at as int) > (erased_at as int)
}

}

/// Whether residency hears of a change of the seat. A seat that needed a reseal before already woke it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    moved ==> out,
    !moved ==> (out <==> needs_reseal && !needed_reseal),
))]
pub(super) fn wakes_residency(needs_reseal: bool, needed_reseal: bool, moved: bool) -> bool {
    moved || (needs_reseal && !needed_reseal)
}

/// The most records that one append takes under the limits of the log and of a seal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= log && out <= seal,
    out == log || out == seal,
))]
pub(super) fn append_records(log: usize, seal: usize) -> usize {
    if log < seal { log } else { seal }
}

/// Whether every model that an erase names has a lifecycle row. `found` counts models that it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> found == named,
))]
pub(super) fn models_found(found: usize, named: usize) -> bool {
    found == named
}

/// Whether what an adapter submission applied touched no deadline and erased nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> edited == 0 && cancelled == 0 && erased == 0,
))]
pub(super) fn applied_plainly(edited: usize, cancelled: usize, erased: usize) -> bool {
    edited == 0 && cancelled == 0 && erased == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == after(retired_at, erased_at),
))]
pub(super) fn retirement_stands(retired_at: u64, erased_at: u64) -> bool {
    retired_at > erased_at
}

/// Whether readers of a live head at `held` see what was decided at `position`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> live,
    live ==> (out <==> (position as int) <= (held as int)),
))]
pub(super) fn decision_visible(live: bool, held: u64, position: u64) -> bool {
    live && held >= position
}

/// Whether an append holds the version that its grant gave it. `placed` is absent where the stream has no version there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> placed == Some(granted),
))]
pub(super) fn version_placed(placed: Option<u64>, granted: u64) -> bool {
    match placed {
        Some(version) => version == granted,
        None => false,
    }
}

/// Whether a section anchors itself. The edit of a staging root beside a batch is anchored with the batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> staging_root && beside_batch,
))]
pub(super) fn anchors_alone(staging_root: bool, beside_batch: bool) -> bool {
    !staging_root || !beside_batch
}

/// Whether an order comes from SQL and edits no catalog, whichever branch it takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !from_adapter && !then_edits && !otherwise_edits,
))]
pub(super) fn edits_only_rows(from_adapter: bool, then_edits: bool, otherwise_edits: bool) -> bool {
    !from_adapter && !then_edits && !otherwise_edits
}

/// Keep the earliest deadline seen, ignoring records that arm no deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> held is None && next is None,
    out matches Some(at) ==> (held == Some(at) || next == Some(at)) &&
        (held matches Some(before) ==> at <= before) && (next matches Some(added) ==> at <= added),
))]
pub(super) fn earliest_step(held: Option<i64>, next: Option<i64>) -> Option<i64> {
    match (held, next) {
        (Some(before), Some(added)) => Some(if added < before { added } else { before }),
        (Some(before), None) => Some(before),
        (None, added) => added,
    }
}
