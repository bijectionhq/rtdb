//! Pure due dispatch, head-state classification, suspension window, archive follow-up,
//! import-window, pin-expiry, and row-expiry state machines carved from `cell::maintenance::executor`.
//!
//! `verification/verus/w9_cilq_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Exact advertisement read for the writer bound to the open head.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum WriterRead<A> {
    Live,
    Absent(A),
    Unknown,
}

/// Only a settled absence supplies evidence for a wake.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AwakeStanding<A> {
    Ask,
    Wake(A),
    ProveFence,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Ask) <==> (read is Live),
        (out is ProveFence) <==> (read is Unknown),
        (read is Absent) ==> out == AwakeStanding::Wake(read->Absent_0),
))]
pub(super) fn awake_dispatch<A>(read: WriterRead<A>) -> AwakeStanding<A> {
    match read {
        WriterRead::Live => AwakeStanding::Ask,
        WriterRead::Absent(absence) => AwakeStanding::Wake(absence),
        WriterRead::Unknown => AwakeStanding::ProveFence,
    }
}

/// Tag of a `Standing` variant for `NodeDueExecutor::classify_head`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum StandingKind {
    EndedDropped,
    EndedOther,
    Suspended,
    ServingOrResuming,
}

/// Tag of a head `Place` for `NodeDueExecutor::classify_head`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PlaceKind {
    Hot,
    Parked,
    Other,
}

/// Classified head state returned by `classify_standing_head`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HeadStateDecision {
    Hot,
    Cold,
    Suspended,
    EndDropped,
    EndMoved,
    OtherEnd,
}

/// Maintenance dispatch action for `NodeDueExecutor::maintain`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum MaintenanceAction {
    RunWork,
    SuspendedPass,
    SuspendedFinishErase,
    Deferred,
    Rerouted,
    Superseded,
}

/// Pin-expiry due dispatch action for `DuePurpose::PinExpiry`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PinExpiryAction {
    Superseded,
    CollectDone,
    NotYet,
}

/// Row-expiry due dispatch action for `DuePurpose::RowExpiry`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RowExpiryAction {
    WakeCold,
    MaintainHot,
    DeferSuspended,
    Superseded,
}

/// Outcome decision after a late erase surface review in `NodePoolDueWork::destroy_frames`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DestroyLateAction {
    Done,
    RemindTomorrow,
    Failed,
}

/// Whether a suspension's elapsed duration `elapsed` exceeds a finite history window `window_millis`.
#[cfg_attr(verus_keep_ghost, verus_spec(exceeds =>
    ensures
        exceeds == (window_millis_fits && elapsed > window_millis),
))]
pub fn suspension_elapsed_outlasts(
    elapsed: i64,
    window_millis_fits: bool,
    window_millis: i64,
) -> bool {
    window_millis_fits && elapsed > window_millis
}

/// Whether a failing restore due has waited at least `threshold` milliseconds and should emit an incident.
#[cfg_attr(verus_keep_ghost, verus_spec(emit =>
    ensures
        emit == (waited >= threshold),
))]
pub fn restore_incident_due(waited: i64, threshold: i64) -> bool {
    waited >= threshold
}

/// Effective wait time for `look_at_unended`: zero when `since == 0`, otherwise `elapsed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        since == 0 ==> out == 0i64,
        since != 0 ==> out == elapsed,
))]
pub fn dispose_waited_since(since: i64, elapsed: i64) -> i64 {
    if since == 0 { 0 } else { elapsed }
}

/// Classifies a database's `Standing` and head `Place` into a `HeadStateDecision`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (standing is EndedDropped) ==> (out is EndDropped),
        (standing is EndedOther) ==> (out is OtherEnd),
        (standing is Suspended) ==> (out is Suspended),
        (standing is ServingOrResuming && place is Hot) ==> (out is Hot),
        (standing is ServingOrResuming && place is Parked) ==> (out is Cold),
        (standing is ServingOrResuming && place is Other) ==> (out is OtherEnd),
))]
pub fn classify_standing_head(standing: StandingKind, place: PlaceKind) -> HeadStateDecision {
    match standing {
        StandingKind::EndedDropped => HeadStateDecision::EndDropped,
        StandingKind::EndedOther => HeadStateDecision::OtherEnd,
        StandingKind::Suspended => HeadStateDecision::Suspended,
        StandingKind::ServingOrResuming => match place {
            PlaceKind::Hot => HeadStateDecision::Hot,
            PlaceKind::Parked => HeadStateDecision::Cold,
            PlaceKind::Other => HeadStateDecision::OtherEnd,
        },
    }
}

/// Selects the maintenance action for `NodeDueExecutor::maintain`.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        (head is Hot || head is Cold) ==> (action is RunWork),
        (head is Suspended && is_pass) ==> (action is SuspendedPass),
        (head is Suspended && !is_pass && is_finish_erase) ==> (action is SuspendedFinishErase),
        (head is Suspended && !is_pass && !is_finish_erase) ==> (action is Deferred),
        (head is EndMoved) ==> (action is Rerouted),
        (head is EndDropped || head is OtherEnd) ==> (action is Superseded),
))]
pub fn maintenance_dispatch(
    head: HeadStateDecision,
    is_pass: bool,
    is_finish_erase: bool,
) -> MaintenanceAction {
    match head {
        HeadStateDecision::Hot | HeadStateDecision::Cold => MaintenanceAction::RunWork,
        HeadStateDecision::Suspended => {
            if is_pass {
                MaintenanceAction::SuspendedPass
            } else if is_finish_erase {
                MaintenanceAction::SuspendedFinishErase
            } else {
                MaintenanceAction::Deferred
            }
        }
        HeadStateDecision::EndMoved => MaintenanceAction::Rerouted,
        HeadStateDecision::EndDropped | HeadStateDecision::OtherEnd => MaintenanceAction::Superseded,
    }
}

/// Whether `NodePoolDueWork::resume_archive` must arm an erase collection pass.
#[cfg_attr(verus_keep_ghost, verus_spec(owes =>
    ensures
        owes == (is_pending || (is_reviewed && (has_windows || settled_below_position))),
))]
pub fn archive_owes_collection(
    is_pending: bool,
    is_reviewed: bool,
    has_windows: bool,
    settled_below_position: bool,
) -> bool {
    is_pending || (is_reviewed && (has_windows || settled_below_position))
}

/// Whether a follow-up due's 128-bit target UUID matches its addressed issuer UUID.
#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    ensures
        matches == (target_hi == due_hi && target_lo == due_lo),
))]
pub fn follow_up_uuid_matches(target_hi: u64, target_lo: u64, due_hi: u64, due_lo: u64) -> bool {
    target_hi == due_hi && target_lo == due_lo
}

/// Whether a database is eligible for an `import_window` lookup (not admitted to disposal,
/// has a distinct family founder, and has no recorded parent).
#[cfg_attr(verus_keep_ghost, verus_spec(eligible =>
    ensures
        eligible == (!disposal_admitted && has_distinct_founder && !has_parent),
))]
pub fn import_window_eligible(
    disposal_admitted: bool,
    has_distinct_founder: bool,
    has_parent: bool,
) -> bool {
    !disposal_admitted && has_distinct_founder && !has_parent
}

/// Whether `DuePurpose::LateBirth` must check `end_unborn_import` before withdrawing late birth records.
#[cfg_attr(verus_keep_ghost, verus_spec(check =>
    ensures
        check == (has_import_window || is_import_due),
))]
pub fn late_birth_checks_import(has_import_window: bool, is_import_due: bool) -> bool {
    has_import_window || is_import_due
}

/// Selects the action for `DuePurpose::PinExpiry` from head finality and witnessed lower time.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        head_ended ==> (action is Superseded),
        (!head_ended && lo_micros > at_micros) ==> (action is CollectDone),
        (!head_ended && lo_micros <= at_micros) ==> (action is NotYet),
))]
pub fn pin_expiry_action(head_ended: bool, lo_micros: i64, at_micros: i64) -> PinExpiryAction {
    if head_ended {
        PinExpiryAction::Superseded
    } else if lo_micros > at_micros {
        PinExpiryAction::CollectDone
    } else {
        PinExpiryAction::NotYet
    }
}

/// Selects the action for `DuePurpose::RowExpiry` from classified head state.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        (head is Cold) ==> (action is WakeCold),
        (head is Hot) ==> (action is MaintainHot),
        (head is Suspended) ==> (action is DeferSuspended),
        (head is EndDropped || head is EndMoved || head is OtherEnd) ==> (action is Superseded),
))]
pub fn row_expiry_dispatch(head: HeadStateDecision) -> RowExpiryAction {
    match head {
        HeadStateDecision::Cold => RowExpiryAction::WakeCold,
        HeadStateDecision::Hot => RowExpiryAction::MaintainHot,
        HeadStateDecision::Suspended => RowExpiryAction::DeferSuspended,
        HeadStateDecision::EndDropped | HeadStateDecision::EndMoved | HeadStateDecision::OtherEnd => {
            RowExpiryAction::Superseded
        }
    }
}

/// Use the earliest review time, even when another surface raises the incident.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <= left.0 && out.0 <= right.0,
    out.0 == left.0 || out.0 == right.0,
    out.1 <==> (left.1 || right.1),
))]
pub(super) fn erase_review_step(left: (i64, bool), right: (i64, bool)) -> (i64, bool) {
    let at = if left.0 < right.0 { left.0 } else { right.0 };
    (at, left.1 || right.1)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_later_review_can_already_be_late() {
    assert_eq!(erase_review_step((3, false), (9, true)), (3, true));
    assert_eq!(erase_review_step((9, true), (3, false)), (3, true));
    assert_eq!(erase_review_step((3, false), (3, false)), (3, false));
}

/// Selects the final fire outcome after a late erase surface review in `NodePoolDueWork::destroy_frames`.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        (held_late_empty && !elsewhere) ==> (action is Done),
        (held_late_empty && elsewhere) ==> (action is RemindTomorrow),
        !held_late_empty ==> (action is Failed),
))]
pub fn destroy_late_result_action(held_late_empty: bool, elsewhere: bool) -> DestroyLateAction {
    if !held_late_empty {
        DestroyLateAction::Failed
    } else if elsewhere {
        DestroyLateAction::RemindTomorrow
    } else {
        DestroyLateAction::Done
    }
}

/// Only an outstanding demand without another owner may arm a local collection.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!due || elsewhere),
))]
pub(super) fn restore_collection(due: bool, elsewhere: bool) -> bool {
    due && !elsewhere
}

