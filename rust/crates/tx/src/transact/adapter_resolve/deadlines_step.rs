//! Read selection and cancellation of folded row deadlines.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum HistoryRead { Skip, ConsultLedger, Read }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn gone(erased: usize, survives: bool) -> bool {
    erased > 0 && !survives
}

pub open spec fn cancelled(removed: bool, elapsed: bool) -> bool {
    elapsed || removed
}

pub open spec fn inspect(typed: bool, removed: bool) -> bool {
    !removed && typed
}

pub(crate) open spec fn plan(typed: bool, removed: bool, explicit: usize) -> HistoryRead {
    if removed || !typed { HistoryRead::Skip }
    else if explicit > 0 { HistoryRead::Read }
    else { HistoryRead::ConsultLedger }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (catalog || snapshot),
))]
pub(super) fn table_present(catalog: bool, snapshot: bool) -> bool {
    catalog || snapshot
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0),
))]
pub(super) fn has_versions(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == gone(erased, survives),
))]
pub(super) fn row_gone(erased: usize, survives: bool) -> bool {
    erased != 0 && !survives
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == cancelled(removed, elapsed),
))]
pub(super) fn ends_slot(removed: bool, elapsed: bool) -> bool {
    removed || elapsed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !table_removed,
))]
pub(super) fn read_separately(table_removed: bool) -> bool {
    !table_removed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == inspect(typed, removed),
))]
pub(super) fn inspect_write(typed: bool, removed: bool) -> bool {
    typed && !removed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (explicit == 0),
))]
pub(super) fn needs_ledger(explicit: usize) -> bool {
    explicit == 0
}

/// An explicit erase names the affected versions even before the ledger records them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == plan(typed, removed, explicit),
))]
pub(super) fn history_read(typed: bool, removed: bool, explicit: usize) -> HistoryRead {
    if !inspect_write(typed, removed) { HistoryRead::Skip }
    else if needs_ledger(explicit) { HistoryRead::ConsultLedger }
    else { HistoryRead::Read }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (evidence == Some(true)),
))]
pub(super) fn clock_ended(evidence: Option<bool>) -> bool {
    match evidence {
        Some(ended) => ended,
        None => false,
    }
}
