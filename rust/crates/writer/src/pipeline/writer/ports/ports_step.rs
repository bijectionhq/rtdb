//! Pure Verus-verified local-head admission, mask-refresh, and control-port
//! decisions for `writer/src/pipeline/writer/ports.rs`.
//!
//! `verification/verus/w10_wte_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `AfterCutControl::ForkImage` produces a filtered or shared child birth image.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ForkBirthKind {
    Filtered,
    Shared,
}

/// Whether `WriterHandle::local_committed_head` passes its channel and writer-status gate.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!input_closed && is_writer && !has_failure),
))]
pub fn local_head_status_ok(input_closed: bool, is_writer: bool, has_failure: bool) -> bool {
    !input_closed && is_writer && !has_failure
}

/// Whether `WriterHandle::local_committed_head` passes its committed-snapshot and clean-stand gate.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (has_committed && !closed && !unsettled),
))]
pub fn local_head_stand_ok(has_committed: bool, closed: bool, unsettled: bool) -> bool {
    has_committed && !closed && !unsettled
}

/// Whether the mirror head position covers both the local restorable floor and acknowledged cut.
#[cfg_attr(verus_keep_ghost, verus_spec(covers =>
    ensures
        covers == (position >= restorable_floor && position >= ack_position),
))]
pub fn local_head_covers_floors(position: u64, restorable_floor: u64, ack_position: u64) -> bool {
    position >= restorable_floor && position >= ack_position
}

/// Computes the exposed unbacked version lag `ack_version.saturating_sub(covered)`.
#[cfg_attr(verus_keep_ghost, verus_spec(lag =>
    ensures
        (ack_version >= covered) ==> (lag == ack_version - covered),
        (ack_version < covered) ==> (lag == 0),
))]
pub fn region_exposure_versions(ack_version: u64, covered: u64) -> u64 {
    if ack_version >= covered { ack_version - covered } else { 0 }
}

/// Return the snapshot for a local mask refresh, or queue the read on the writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if input_closed || !is_live { None } else { snapshot },
))]
pub fn mask_snapshot<T>(input_closed: bool, snapshot: Option<T>, is_live: bool) -> Option<T> {
    if !input_closed && is_live { snapshot } else { None }
}

#[cfg(test)]
#[test]
fn local_mask_refresh_requires_an_open_writer_and_a_live_snapshot() {
    assert_eq!(mask_snapshot(false, Some(7), true), Some(7));
    assert_eq!(mask_snapshot(false, None::<u64>, true), None);
    assert_eq!(mask_snapshot(false, Some(7), false), None);
    assert_eq!(mask_snapshot(true, Some(7), true), None);
}

/// Selects filtered vs shared child birth for `AfterCutControl::ForkImage`.
#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    ensures
        has_selection ==> (kind is Filtered),
        !has_selection ==> (kind is Shared),
))]
pub fn fork_birth_kind(has_selection: bool) -> ForkBirthKind {
    if has_selection { ForkBirthKind::Filtered } else { ForkBirthKind::Shared }
}

/// Whether `DueReport` skips reading erases, reads cleanly, or logs a warning before reporting.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AcceptJobDisposition {
    Decided,
    Overtaken,
    Err,
}

/// Classifies `accept_job`'s maintenance publication result (`LedgerOvertaken` maps to `Overtaken`).
#[cfg_attr(verus_keep_ghost, verus_spec(disp =>
    ensures
        is_ok ==> (disp is Decided),
        (!is_ok && is_ledger_overtaken) ==> (disp is Overtaken),
        (!is_ok && !is_ledger_overtaken) ==> (disp is Err),
))]
pub fn accept_job_disposition(is_ok: bool, is_ledger_overtaken: bool) -> AcceptJobDisposition {
    if is_ok {
        AcceptJobDisposition::Decided
    } else if is_ledger_overtaken {
        AcceptJobDisposition::Overtaken
    } else {
        AcceptJobDisposition::Err
    }
}
