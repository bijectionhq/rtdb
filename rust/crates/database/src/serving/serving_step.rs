//! Pure decision rules carved out of [`super`] (`serving.rs`) for Verus
//! verification: strict-scan admission, cut-opening judgment, speculative
//! read gating, witness activity/cause
//! routing, and floor-raise wakeup.
//!
//! `verification/verus/w7_db_cell_sql_steps` mounts this file and `rust/crates/database` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CutOpeningAction {
    AttachExact,
    RefusePlacedStream,
    AttachBirth,
    RefuseInherited,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SpeculativeReadGate {
    Admit,
    RefuseUnboundDatabase,
    RefuseUntestedSpeculative,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WitnessActivityAction {
    RequireJudgment,
    Empty,
    ScanApplied,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WitnessTimeSource {
    GenesisMin,
    ObservedHead,
    BatchStorage,
}

/// A strict scan must be the sole query of its Read.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!strict_scan || query_count == 1),
))]
pub fn strict_scan_shape_admitted(strict_scan: bool, query_count: usize) -> bool {
    !strict_scan || query_count == 1
}

/// A strict scan cannot execute at genesis position 0 and requires exactly one query.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (position > 0 && query_count == 1),
))]
pub fn strict_scan_cut_valid(position: u64, query_count: usize) -> bool {
    position > 0 && query_count == 1
}

/// Whether a typed read needs to fetch its cut-opening record from storage.
#[cfg_attr(verus_keep_ghost, verus_spec(needs =>
    ensures
        needs == (strict_scan || (has_evidence && position > 0)),
))]
pub fn needs_cut_opening(position: u64, strict_scan: bool, has_evidence: bool) -> bool {
    strict_scan || (has_evidence && position > 0)
}

/// Judges how a fetched cut opening applies to a read at `position`.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        (is_exact && strict_scan && is_placed_stream) ==> (action is RefusePlacedStream),
        (is_exact && !(strict_scan && is_placed_stream)) ==> (action is AttachExact),
        (!is_exact && is_birth && !strict_scan) ==> (action is AttachBirth),
        (!is_exact && !(is_birth && !strict_scan)) ==> (action is RefuseInherited),
))]
pub fn judge_cut_opening(
    is_exact: bool,
    is_placed_stream: bool,
    is_birth: bool,
    strict_scan: bool,
) -> CutOpeningAction {
    if is_exact {
        if strict_scan && is_placed_stream {
            CutOpeningAction::RefusePlacedStream
        } else {
            CutOpeningAction::AttachExact
        }
    } else if is_birth && !strict_scan {
        CutOpeningAction::AttachBirth
    } else {
        CutOpeningAction::RefuseInherited
    }
}

/// Admits a speculative read only when no database identity is pinned and speculative reads are allowed.
#[cfg_attr(verus_keep_ghost, verus_spec(gate =>
    ensures
        has_named_database ==> (gate is RefuseUnboundDatabase),
        (!has_named_database && !allow_speculative) ==> (gate is RefuseUntestedSpeculative),
        (!has_named_database && allow_speculative) ==> (gate is Admit),
))]
pub fn speculative_read_admitted(has_named_database: bool, allow_speculative: bool) -> SpeculativeReadGate {
    if has_named_database {
        SpeculativeReadGate::RefuseUnboundDatabase
    } else if !allow_speculative {
        SpeculativeReadGate::RefuseUntestedSpeculative
    } else {
        SpeculativeReadGate::Admit
    }
}

/// Whether a failed typed read should probe the current family mask before returning the error.
#[cfg_attr(verus_keep_ghost, verus_spec(recheck =>
    ensures
        recheck == (read_failed && report_enabled),
))]
pub fn should_recheck_family_on_read_err(read_failed: bool, report_enabled: bool) -> bool {
    read_failed && report_enabled
}

/// Decides whether `adapter_witness_activity` must force judgment, return empty, or scan applied history.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        is_placed ==> (action is RequireJudgment),
        (!is_placed && through <= after) ==> (action is Empty),
        (!is_placed && through > after) ==> (action is ScanApplied),
))]
pub fn witness_activity_gate(is_placed: bool, through: u64, after: u64) -> WitnessActivityAction {
    if is_placed {
        WitnessActivityAction::RequireJudgment
    } else if through <= after {
        WitnessActivityAction::Empty
    } else {
        WitnessActivityAction::ScanApplied
    }
}

/// Whether `applied_router_touches` must scan changed router places in `(after, through]`.
#[cfg_attr(verus_keep_ghost, verus_spec(scan =>
    ensures
        scan == (through > after && watches_router && router_rows_changed),
))]
pub fn applied_router_scan_needed(
    through: u64,
    after: u64,
    watches_router: bool,
    router_rows_changed: bool,
) -> bool {
    through > after && watches_router && router_rows_changed
}

/// Whether a watched restorable floor `raised` satisfies a waiter observing `observed`.
#[cfg_attr(verus_keep_ghost, verus_spec(wakes =>
    ensures
        wakes == (raised > observed),
))]
pub fn floor_raise_wakes(raised: u64, observed: u64) -> bool {
    raised > observed
}

/// Selects the timestamp source for `adapter_witness_cause` at version `at` relative to `observed_version`.
#[cfg_attr(verus_keep_ghost, verus_spec(src =>
    ensures
        (at == 0) ==> (src is GenesisMin),
        (at != 0 && at == observed_version) ==> (src is ObservedHead),
        (at != 0 && at != observed_version) ==> (src is BatchStorage),
))]
pub fn witness_cause_time_source(at: u64, observed_version: u64) -> WitnessTimeSource {
    if at == 0 {
        WitnessTimeSource::GenesisMin
    } else if at == observed_version {
        WitnessTimeSource::ObservedHead
    } else {
        WitnessTimeSource::BatchStorage
    }
}

/// The first permitted change cursor meets both the live floor and the head's named erase floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= live,
    match named {
        Some(at) => out >= at && (out == live || out == at),
        None => out == live,
    },
))]
pub(crate) fn change_floor(live: u64, named: Option<u64>) -> u64 {
    match named {
        Some(at) if at > live => at,
        Some(_) | None => live,
    }
}

/// Forks and successors of a lost database can inherit erases their own log never records.
/// Only a history that began here can serve a feed page without checking family masks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> ancestors@.len() > 0 || succeeds_loss is Some,
))]
pub(crate) fn own_log_tells_every_erase<T>(ancestors: &[T], succeeds_loss: Option<[u8; 16]>) -> bool {
    ancestors.is_empty() && succeeds_loss.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> strict_scan || !request_query_witnesses,
))]
pub(crate) fn needs_answer_witness(request_query_witnesses: bool, strict_scan: bool) -> bool {
    request_query_witnesses && !strict_scan
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> judged >= due,
))]
pub(crate) fn premise_reached(due: i64, judged: i64) -> bool {
    due <= judged
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn change_floor_respects_both_bounds() {
    assert_eq!(change_floor(9, None), 9);
    assert_eq!(change_floor(9, Some(8)), 9);
    assert_eq!(change_floor(9, Some(9)), 9);
    assert_eq!(change_floor(9, Some(u64::MAX)), u64::MAX);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn placement_requires_judgment_even_on_an_empty_window() {
    assert_eq!(witness_activity_gate(true, 9, 9), WitnessActivityAction::RequireJudgment);
    assert_eq!(witness_activity_gate(false, 9, 9), WitnessActivityAction::Empty);
    assert_eq!(witness_activity_gate(false, 10, 9), WitnessActivityAction::ScanApplied);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_a_database_without_inherited_history_can_skip_the_family_mask() {
    let root: &[u8] = &[];
    let loss = Some([0; 16]);
    assert!(own_log_tells_every_erase(root, None));
    assert!(!own_log_tells_every_erase(root, loss));
    assert!(!own_log_tells_every_erase(&[1], None));
    assert!(!own_log_tells_every_erase(&[1], loss));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn physical_scans_skip_answer_witnesses_and_premises_wake_at_equality() {
    assert!(!needs_answer_witness(true, true));
    assert!(!needs_answer_witness(false, false));
    assert!(needs_answer_witness(true, false));
    assert!(!premise_reached(5, 4));
    assert!(premise_reached(5, 5));
}
