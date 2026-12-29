//! Pure residency, tenure, pressure-eviction, and maintenance decisions for
//! `cell/src/agent/residency.rs`.
//!
//! `verification/verus/w7_db_cell_sql_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DepartedMoveVerdict {
    Moved,
    InFlight,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WakeActivation {
    Failover,
    Wake,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ActivateStageOutcome {
    Retire,
    RetrySoon,
    Refused,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ExpireRetireAction {
    NotHeld,
    RetrySoon,
    Done,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum UnservedSeatAction {
    Nothing,
    Release,
    Serve,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ServeWokenAction {
    Serve,
    Park,
}

/// Whether this node is eligible to hold serving seats: not draining and standing allows holding.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!is_draining && standing_may_hold),
))]
pub fn node_may_hold(is_draining: bool, standing_may_hold: bool) -> bool {
    !is_draining && standing_may_hold
}

/// Whether the scope and head observation of an active writer check match this node's held seat.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (db_matches && pool_matches && cell_matches && may_hold && serving_active),
))]
pub fn active_writer_scope_matches(
    db_matches: bool,
    pool_matches: bool,
    cell_matches: bool,
    may_hold: bool,
    serving_active: bool,
) -> bool {
    db_matches && pool_matches && cell_matches && may_hold && serving_active
}

/// Whether the local holding entry confirms an active non-erase-only serving writer.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (same_seat && epoch_matches && !is_erase_only && serving_count > 0),
))]
pub fn active_writer_holding_matches(
    same_seat: bool,
    epoch_matches: bool,
    is_erase_only: bool,
    serving_count: usize,
) -> bool {
    same_seat && epoch_matches && !is_erase_only && serving_count > 0
}

/// Whether a held seat still serves the observed head at its seated epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (seats_serves && occupancy_holds && same_seat && epoch_matches),
))]
pub fn held_seat_serves(
    seats_serves: bool,
    occupancy_holds: bool,
    same_seat: bool,
    epoch_matches: bool,
) -> bool {
    seats_serves && occupancy_holds && same_seat && epoch_matches
}

/// Whether a departed database's move route agrees with its published directory binding.
#[cfg_attr(verus_keep_ghost, verus_spec(verdict =>
    ensures
        (verdict is Moved) <==> (pool_matches && generation_matches),
))]
pub fn departed_move_verdict(pool_matches: bool, generation_matches: bool) -> DepartedMoveVerdict {
    if pool_matches && generation_matches {
        DepartedMoveVerdict::Moved
    } else {
        DepartedMoveVerdict::InFlight
    }
}

/// Whether an admitted wake enters failover admission (settled remote absence) or ordinary wake.
#[cfg_attr(verus_keep_ghost, verus_spec(activation =>
    ensures
        (activation is Failover) <==> has_settled_absence,
))]
pub fn wake_activation_kind(has_settled_absence: bool) -> WakeActivation {
    if has_settled_absence {
        WakeActivation::Failover
    } else {
        WakeActivation::Wake
    }
}

/// Whether this node may answer a `probe_keys` request for the named successor.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (may_hold && successor_is_me),
))]
pub fn prove_keys_admitted(may_hold: bool, successor_is_me: bool) -> bool {
    may_hold && successor_is_me
}

/// Whether pressure eviction may stop before inspecting the next idle victim.
#[cfg_attr(verus_keep_ghost, verus_spec(stop =>
    ensures
        stop == (evicted > 0 && !is_pressured && !force_early),
))]
pub fn pressure_evict_should_stop(evicted: usize, is_pressured: bool, force_early: bool) -> bool {
    evicted > 0 && !is_pressured && !force_early
}

/// Whether an idle victim requires maintenance job publication before pressure eviction parks it.
#[cfg_attr(verus_keep_ghost, verus_spec(needs =>
    ensures
        needs == !transient_erase,
))]
pub fn pressure_evict_needs_plan(transient_erase: bool) -> bool {
    !transient_erase
}

/// Whether attaching a new serving region must tighten existing idle deadlines.
#[cfg_attr(verus_keep_ghost, verus_spec(tighten =>
    ensures
        tighten == (attached && effective_nanos < base_nanos),
))]
pub fn should_tighten_idle_deadlines(attached: bool, effective_nanos: u128, base_nanos: u128) -> bool {
    attached && effective_nanos < base_nanos
}

/// Whether starting a serving region spawns an immediate flush to cover fenced rolled segments.
#[cfg_attr(verus_keep_ghost, verus_spec(spawn =>
    ensures
        spawn == (rolled && !transient_erase),
))]
pub fn should_spawn_cover_rolled(rolled: bool, transient_erase: bool) -> bool {
    rolled && !transient_erase
}

/// Outcome of submitting an index-stage expiry receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(outcome =>
    ensures
        applied_or_validated ==> (outcome is Retire),
        (!applied_or_validated && early_window) ==> (outcome is RetrySoon),
        (!applied_or_validated && !early_window) ==> (outcome is Refused),
))]
pub fn activate_stage_outcome(applied_or_validated: bool, early_window: bool) -> ActivateStageOutcome {
    if applied_or_validated {
        ActivateStageOutcome::Retire
    } else if early_window {
        ActivateStageOutcome::RetrySoon
    } else {
        ActivateStageOutcome::Refused
    }
}

/// Next step after running index-stage retirement under a maintenance cancellation token.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        cancelled ==> (action is NotHeld),
        (!cancelled && still_owed) ==> (action is RetrySoon),
        (!cancelled && !still_owed) ==> (action is Done),
))]
pub fn expire_retire_action(cancelled: bool, still_owed: bool) -> ExpireRetireAction {
    if cancelled {
        ExpireRetireAction::NotHeld
    } else if still_owed {
        ExpireRetireAction::RetrySoon
    } else {
        ExpireRetireAction::Done
    }
}

/// Reconciliation action for a writer left seated without a serving region.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        !has_unserved ==> (action is Nothing),
        (has_unserved && !may_hold) ==> (action is Release),
        (has_unserved && may_hold) ==> (action is Serve),
))]
pub fn unserved_seat_action(has_unserved: bool, may_hold: bool) -> UnservedSeatAction {
    if !has_unserved {
        UnservedSeatAction::Nothing
    } else if !may_hold {
        UnservedSeatAction::Release
    } else {
        UnservedSeatAction::Serve
    }
}

/// Whether a due-woken writer should start serving or park immediately.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        (action is Serve) <==> may_hold,
))]
pub fn serve_woken_action(may_hold: bool) -> ServeWokenAction {
    if may_hold {
        ServeWokenAction::Serve
    } else {
        ServeWokenAction::Park
    }
}

/// Whether a seat visit should publish maintenance demand and arm row expiry before parking.
#[cfg_attr(verus_keep_ghost, verus_spec(run =>
    ensures
        run == (!transient_erase && !is_parking),
))]
pub fn visit_runs_maintenance(transient_erase: bool, is_parking: bool) -> bool {
    !transient_erase && !is_parking
}

/// A backlog warrants reading the job root even before the first local append.
#[cfg_attr(verus_keep_ghost, verus_spec(progress =>
    ensures !progress <==> !appended && !backlogged,
))]
pub fn job_root_progress(appended: bool, backlogged: bool) -> bool {
    appended || backlogged
}

/// Both the turn acquisition and the report write must still refer to the sampled seat.
#[cfg_attr(verus_keep_ghost, verus_spec(current =>
    ensures !current <==> !same_seat || !epoch_matches,
))]
pub fn job_seat_matches(same_seat: bool, epoch_matches: bool) -> bool {
    same_seat && epoch_matches
}

/// Only a nonurgent report with unchanged inputs can be suppressed.
#[cfg_attr(verus_keep_ghost, verus_spec(report =>
    ensures !report <==> !immediate && already_reported,
))]
pub fn job_report_needed(immediate: bool, already_reported: bool) -> bool {
    immediate || !already_reported
}

/// Backlog bypasses the configured delay, including delays beyond the clock range.
#[cfg_attr(verus_keep_ghost, verus_spec(delay =>
    ensures
        delay >= 0,
        immediate ==> delay == 0,
        !immediate && millis <= i64::MAX as u128 ==> delay as u128 == millis,
        !immediate && millis > i64::MAX as u128 ==> delay == i64::MAX,
))]
pub fn job_delay_millis(immediate: bool, millis: u128) -> i64 {
    if immediate { 0 } else { clamp_nonnegative_i64(millis) }
}

/// Whether a held seat is eligible to publish maintenance job demand.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (expected_matches && !is_erase_only && wants_root),
))]
pub fn plan_jobs_candidate_eligible(
    expected_matches: bool,
    is_erase_only: bool,
    wants_root: bool,
) -> bool {
    expected_matches && !is_erase_only && wants_root
}

/// Whether the seated writer still owns the exact epoch that job planning sampled.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (same_seat && seated_epoch == current_epoch && (writer_epoch matches Some(e) && e == seated_epoch)),
))]
pub fn plan_jobs_epoch_still_active(
    same_seat: bool,
    seated_epoch: u64,
    current_epoch: u64,
    writer_epoch: Option<u64>,
) -> bool {
    match writer_epoch {
        Some(epoch) => same_seat && seated_epoch == current_epoch && epoch == seated_epoch,
        None => false,
    }
}

/// Clamps an unsigned duration count into non-negative `i64` range (`[0, i64::MAX]`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 0,
        value <= i64::MAX as u128 ==> out as u128 == value,
        value > i64::MAX as u128 ==> out == i64::MAX,
))]
pub fn clamp_nonnegative_i64(value: u128) -> i64 {
    if value <= i64::MAX as u128 {
        value as i64
    } else {
        i64::MAX
    }
}

/// A parked or busy seat has no deadline. Zero is already due.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (remaining is Some && remaining->Some_0 <= 0),
))]
pub fn parking_due(remaining: Option<i64>) -> bool {
    match remaining {
        Some(nanos) => nanos <= 0,
        None => false,
    }
}
