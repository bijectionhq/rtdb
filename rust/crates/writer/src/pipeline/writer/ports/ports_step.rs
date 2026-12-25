//! Pure Verus-verified local-head admission, exposure accounting, mask-refresh, and control-port
//! decisions for `writer/src/pipeline/writer/ports.rs`.
//!
//! `verification/verus/w10_wte_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How `WriterHandle::take_equivocation` resolves its settled actor reply alongside any captured report.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EquivocationDisposition {
    ReturnReport,
    ReturnNone,
    ReturnErr,
}

/// Whether `AfterCutControl::ForkImage` produces a filtered or shared child birth image.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ForkBirthKind {
    Filtered,
    Shared,
}

/// Whether `WriterControl::ReadCutOpening` reads from a parked log or the live writer view.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CutOpeningSource {
    Parked,
    Live,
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
        ok == (has_committed && !fence_seen && !unknown_seen),
))]
pub fn local_head_stand_ok(has_committed: bool, fence_seen: bool, unknown_seen: bool) -> bool {
    has_committed && !fence_seen && !unknown_seen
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

/// Whether `WriterHandle::committed_masks` can refresh directly off the live snapshot without queueing.
#[cfg_attr(verus_keep_ghost, verus_spec(live =>
    ensures
        live == (!input_closed && has_snapshot && is_live),
))]
pub fn masks_use_live_snapshot(input_closed: bool, has_snapshot: bool, is_live: bool) -> bool {
    !input_closed && has_snapshot && is_live
}

/// Resolves `take_equivocation`: a captured report wins over any actor error; otherwise reflect `settled_ok`.
#[cfg_attr(verus_keep_ghost, verus_spec(disp =>
    ensures
        has_report ==> (disp is ReturnReport),
        (!has_report && settled_ok) ==> (disp is ReturnNone),
        (!has_report && !settled_ok) ==> (disp is ReturnErr),
))]
pub fn equivocation_disposition(has_report: bool, settled_ok: bool) -> EquivocationDisposition {
    if has_report {
        EquivocationDisposition::ReturnReport
    } else if settled_ok {
        EquivocationDisposition::ReturnNone
    } else {
        EquivocationDisposition::ReturnErr
    }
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

/// Selects parked vs live cut-opening read path for `WriterControl::ReadCutOpening`.
#[cfg_attr(verus_keep_ghost, verus_spec(src =>
    ensures
        has_parked_log ==> (src is Parked),
        !has_parked_log ==> (src is Live),
))]
pub fn cut_opening_source(has_parked_log: bool) -> CutOpeningSource {
    if has_parked_log { CutOpeningSource::Parked } else { CutOpeningSource::Live }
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
