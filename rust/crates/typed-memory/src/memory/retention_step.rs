//! Pure verified decision steps for `memory/retention.rs` and `memory/ended_rows.rs`.
//!
//! Covers retained-floor collection monotonicity, sealed change-page bounds and
//! partial-commit truncation, cursor-pin enrollment/advancement/stand transitions,
//! feed-pin release tombstones, snapshot pin bounds, ended-row floor telling, and
//! place-census start/scope admission.
//!
//! `verification/verus/w7_typed_mem_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Only a logical fixture uses ordered time to authorize expiry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match lower { Some(bound) => Some(bound), None => ordered }),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.clockWitness
pub fn clock_witness(lower: Option<i64>, ordered: Option<i64>) -> Option<i64> {
    match lower { None => ordered, Some(bound) => Some(bound) }
}

/// Widen before arithmetic. Saturating a cutoff to i64::MIN would
/// prematurely collect a cut at the first representable instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (recorded as int + micros as int <= lower as int),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.windowElapsed
pub fn window_elapsed(recorded: i64, lower: i64, micros: u64) -> bool {
    (recorded as i128) + (micros as i128) <= (lower as i128)
}

/// A first witness can predate the epoch. An older witness never lowers the floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match prior { None => offered, Some(at) => if at < offered { offered } else { at } }),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.laterTime
pub fn later_time(prior: Option<i64>, offered: i64) -> i64 {
    match prior {
        Some(at) if at > offered => at,
        Some(_) | None => offered,
    }
}

/// An unassigned member contributes no bound, even before the epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match offered {
        None => current,
        Some(stamp) => match current {
            None => Some(stamp),
            Some(held) => if stamp > held { Some(stamp) } else { Some(held) },
        },
    }),
))]
pub(super) fn extend_family_order(current: Option<i64>, offered: Option<i64>) -> Option<i64> {
    match offered {
        None => current,
        Some(stamp) => Some(later_time(current, stamp)),
    }
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.childStamp
pub(super) open spec fn child_stamp_spec(inherited: Option<i64>, parent: Option<i64>, stamp: i64) -> bool {
    (match parent { None => true, Some(latest) => latest <= stamp })
    && (match inherited {
        None => 0 <= stamp && (stamp == 0 || parent == Some(stamp)),
        Some(held) => held < stamp && ((stamp as int) == (held as int) + 1 || parent == Some(stamp)),
    })
}
}

/// A birth must advance the inherited cut, but may share the parent's later order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is None) == (inherited == Some(i64::MAX)),
    out matches Some(stamp) ==> child_stamp_spec(inherited, parent, stamp),
))]
pub(super) fn child_stamp(inherited: Option<i64>, parent: Option<i64>) -> Option<i64> {
    match next_time(None, inherited) {
        Some(next) => Some(later_time(parent, next)),
        None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn birth_advances_the_inherited_cut_but_the_family_maximum_can_be_stationary() {
    assert_eq!(child_stamp(None, Some(-5)), Some(0));
    assert_eq!(child_stamp(Some(-5), None), Some(-4));
    assert_eq!(child_stamp(Some(-5), Some(7)), Some(7));
    assert_eq!(child_stamp(Some(7), Some(7)), Some(8));
    assert_eq!(child_stamp(Some(i64::MAX - 1), Some(i64::MAX)), Some(i64::MAX));
    assert_eq!(child_stamp(Some(i64::MAX), None), None);
    assert_eq!(extend_family_order(None, None), None);
    assert_eq!(extend_family_order(Some(-7), None), Some(-7));
    assert_eq!(extend_family_order(None, Some(i64::MIN)), Some(i64::MIN));
    assert_eq!(extend_family_order(Some(6), Some(4)), Some(6));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match ordered {
        Some(at) => match lower { Some(bound) => if at < bound { bound } else { at }, None => at },
        None => match lower { Some(bound) => bound, None => 0 },
    }),
))]
pub fn observed_time(lower: Option<i64>, ordered: Option<i64>) -> i64 {
    match ordered {
        Some(at) => later_time(lower, at),
        None => match lower { Some(bound) => bound, None => 0 },
    }
}

/// The assigned stamp is the least representable time above the local order and at least the lower bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is None) == (ordered == Some(i64::MAX)),
    out matches Some(stamp) ==> match ordered {
        Some(at) => match lower {
            Some(bound) => stamp == (if at < bound { bound as int } else { at as int + 1 }),
            None => stamp == at as int + 1,
        },
        None => match lower { Some(bound) => stamp == bound, None => stamp == 0 },
    },
))]
pub fn next_time(lower: Option<i64>, ordered: Option<i64>) -> Option<i64> {
    match ordered {
        Some(at) if at == i64::MAX => None,
        Some(at) => Some(later_time(lower, at + 1)),
        None => Some(observed_time(lower, None)),
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ExpiryPlan { Idle, Exhausted, Commit(i64, i64) }

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.expiryStamp
pub(crate) open spec fn expiry_plan_spec(witness: i64, ordered: Option<i64>, stamp: i64) -> bool {
    match ordered {
        None => stamp == witness,
        Some(last) => last < i64::MAX && witness <= stamp && last < stamp
            && (stamp == witness || (stamp as int) == (last as int) + 1),
    }
}
}

/// Empty work takes no position, including at the end of the order clock.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Idle) == (entries == 0),
    (out is Exhausted) == (entries > 0 && ordered == Some(i64::MAX)),
    (out is Commit) == (entries > 0 && ordered != Some(i64::MAX)),
    out matches ExpiryPlan::Commit(witness, stamp) ==> (
        witness == (match prior { None => through, Some(held) => if held > through { held } else { through } })
        && expiry_plan_spec(witness, ordered, stamp)
    ),
))]
pub(crate) fn expiry_plan(entries: usize, through: i64, prior: Option<i64>, ordered: Option<i64>) -> ExpiryPlan {
    if entries == 0 { return ExpiryPlan::Idle; }
    let witness = later_time(prior, through);
    match next_time(Some(witness), ordered) {
        Some(stamp) => ExpiryPlan::Commit(witness, stamp),
        None => ExpiryPlan::Exhausted,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn expiry_distinguishes_empty_work_from_exhaustion_and_preserves_a_later_witness() {
    assert!(matches!(expiry_plan(0, 0, None, Some(i64::MAX)), ExpiryPlan::Idle));
    assert!(matches!(expiry_plan(1, 0, None, Some(i64::MAX)), ExpiryPlan::Exhausted));
    assert!(matches!(expiry_plan(1, i64::MIN, None, None), ExpiryPlan::Commit(i64::MIN, i64::MIN)));
    assert!(matches!(expiry_plan(1, 4, Some(6), Some(5)), ExpiryPlan::Commit(6, 6)));
    assert!(matches!(expiry_plan(1, 4, Some(6), Some(6)), ExpiryPlan::Commit(6, 7)));
    assert!(matches!(expiry_plan(1, 8, Some(6), Some(11)), ExpiryPlan::Commit(8, 12)));
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum StampRefusal {
    ClockExhausted,
    WindowPending,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match opens { None => true, Some(start) => start <= stamp }),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.windowAdmits
pub fn window_admits(stamp: i64, opens: Option<i64>) -> bool {
    match opens { Some(start) => stamp >= start, None => true }
}

/// A physical clock may use the family order, but cannot jump to the requested opening.
/// A logical clock may choose that opening and ignores sibling time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Err(StampRefusal::ClockExhausted) <==> ordered == Some(i64::MAX),
    out == Err(StampRefusal::WindowPending) <==> match (lower, opens) {
        (Some(bound), Some(start)) => bound < start
            && (ordered matches Some(head) ==> head as int + 1 < start)
            && (family matches Some(sibling) ==> sibling < start),
        _ => false,
    },
    out matches Ok(stamp) ==> (
        (ordered matches Some(head) ==> head < stamp)
        && (opens matches Some(start) ==> start <= stamp)
        && match lower {
            Some(bound) => bound <= stamp && (family matches Some(sibling) ==> sibling <= stamp)
                && (stamp == bound || family == Some(stamp)
                    || (ordered matches Some(head) && stamp as int == head as int + 1)),
            None => opens == Some(stamp)
                || (ordered matches Some(head) && stamp as int == head as int + 1)
                || (ordered is None && opens is None && stamp == 0),
        }
    ),
))]
pub fn fresh_time(
    lower: Option<i64>, ordered: Option<i64>, family: Option<i64>, opens: Option<i64>,
) -> Result<i64, StampRefusal> {
    let next = match next_time(lower, ordered) {
        Some(at) => at,
        None => return Err(StampRefusal::ClockExhausted),
    };
    match lower {
        Some(_) => {
            let stamp = later_time(family, next);
            if window_admits(stamp, opens) { Ok(stamp) } else { Err(StampRefusal::WindowPending) }
        }
        None => match ordered {
            Some(_) => Ok(later_time(opens, next)),
            None => Ok(observed_time(opens, None)),
        },
    }
}

/// State transition for the `Retention::done` set when recording a cursor stand.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum StandTransition {
    NoOp,
    MarkDone,
    ClearDone,
}

/// Action taken by `MemoryDatabase::release_feed_pin`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReleasePinAction {
    NoOp,
    RemoveLive,
    CloseTombstone,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.collectionFloor
pub(super) open spec fn retained_floor_spec(old: u64, requested: u64, blocker: u64) -> u64 {
    let limit = if requested <= blocker { requested } else { blocker };
    if old < limit { limit } else { old }
}

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.forkClamps
pub(super) open spec fn fork_clamps(floor: u64, requested: u64, hold: u64, fork: u64) -> bool {
    floor < requested && fork < hold
}
}

/// Computes the next retained floor from `old`, `requested` and the minimum active
/// hold/fork blocker `min_blocker`.
/// Never lowers `old` and never exceeds `requested` or `min_blocker`
/// whenever those lie at or above `old`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= old,
        out == retained_floor_spec(old, requested, min_blocker),
        (requested >= old && min_blocker >= old) ==> (out <= requested && out <= min_blocker),
        out == old || out == requested || out == min_blocker,
))]
pub(super) fn retained_floor_step(old: u64, requested: u64, min_blocker: u64) -> u64 {
    let clamped = if requested <= min_blocker { requested } else { min_blocker };
    if old >= clamped { old } else { clamped }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Blocker { Hold, ForkBirth }

/// The floor and its explanation come from the same observation.
/// A hold wins a tie with a fork, and reaching the request never reports a blocker.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == retained_floor_spec(old, requested, if hold <= fork { hold } else { fork }),
    (out.1 is None) <==> requested <= out.0,
    (out.1 == Some(Blocker::ForkBirth)) <==> fork_clamps(out.0, requested, hold, fork),
    (out.1 == Some(Blocker::Hold)) <==> (out.0 < requested && hold <= fork),
))]
pub(super) fn collection_step(old: u64, requested: u64, hold: u64, fork: u64) -> (u64, Option<Blocker>) {
    let floor = retained_floor_step(old, requested, if fork < hold { fork } else { hold });
    let blocker = if floor >= requested { None }
        else if fork < hold { Some(Blocker::ForkBirth) }
        else { Some(Blocker::Hold) };
    (floor, blocker)
}

/// A released hold extends this request's fence only for a live placement of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if live && places {
        match prior {
            None => Some(expiry),
            Some(held) => if held < expiry { Some(expiry) } else { Some(held) },
        }
    } else { prior }),
))]
// lean-link: pin_charge = RTDB.Core.PinSettlement.freedFence
pub(super) fn freed_fence(prior: Option<i64>, live: bool, places: bool, expiry: i64) -> Option<i64> {
    if live && places { Some(later_time(prior, expiry)) } else { prior }
}

/// A sibling can already have acknowledged a later commit.
/// Only a changed cursor at the standing commit needs its ordinal checked again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (changed && held == Some(requested))))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.refreshOrdinal
pub(super) fn refresh_ordinal(held: Option<u64>, requested: u64, changed: bool) -> bool {
    match held {
        Some(position) => position == requested && changed,
        None => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_live_placements_extend_the_refusal_fence() {
    assert_eq!(freed_fence(None, false, true, 9), None);
    assert_eq!(freed_fence(None, true, false, 9), None);
    let first = freed_fence(None, true, true, -4);
    assert_eq!(first, Some(-4));
    assert_eq!(freed_fence(first, true, true, -7), first);
    assert_eq!(freed_fence(first, true, true, 3), Some(3));
    assert_eq!(freed_fence(first, false, true, 5), first);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn covered_cursor_progress_only_refreshes_a_changed_ordinal_at_the_same_commit() {
    assert!(refresh_ordinal(Some(5), 5, true));
    assert!(!refresh_ordinal(Some(5), 5, false));
    assert!(!refresh_ordinal(Some(6), 5, true));
    assert!(!refresh_ordinal(None, 0, true));
}

/// Only a cursor standing at the floor can still need part of that commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (started && after == Some(floor))))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.cursorAtFloor
pub(super) fn cursor_at_floor(started: bool, after: Option<u64>, floor: u64) -> bool {
    match after {
        Some(at) => started && at == floor,
        None => false,
    }
}

/// Checks whether a sealed change-page request `(after, through]` lies within `[0, head]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (after <= through && through <= head),
))]
pub fn sealed_bounds_valid(after: u64, through: u64, head: u64) -> bool {
    after <= through && through <= head
}

/// Returns the last complete commit version before a partial commit at `partial`,
/// or `None` if backing up would not advance strictly past `after`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (partial > 0u64 && partial - 1u64 > after) ==> out == Some((partial - 1u64) as u64),
        !(partial > 0u64 && partial - 1u64 > after) ==> out is None,
))]
pub fn sealed_complete_cut(partial: u64, after: u64) -> Option<u64> {
    if partial > 0 && partial - 1 > after {
        Some(partial - 1)
    } else {
        None
    }
}

/// Decides how `Retention::stand` updates the `done` marker for a cursor pin.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NoOp <==> (cursor_is_whole == already_done),
        out is MarkDone <==> (cursor_is_whole && !already_done),
        out is ClearDone <==> (!cursor_is_whole && already_done),
))]
pub fn cursor_stand_transition(cursor_is_whole: bool, already_done: bool) -> StandTransition {
    if cursor_is_whole == already_done {
        StandTransition::NoOp
    } else if cursor_is_whole {
        StandTransition::MarkDone
    } else {
        StandTransition::ClearDone
    }
}

/// Checks whether a cursor pin's optional event ordinal lies within `feed_len`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> match ordinal {
            Some(ord) => ord <= feed_len as u64,
            None => true,
        },
))]
pub fn cursor_pin_ordinal_valid(ordinal: Option<u64>, feed_len: usize) -> bool {
    match ordinal {
        Some(ord) => ord <= feed_len as u64,
        None => true,
    }
}

/// Decides whether a feed-pin release is a no-op, removes a live pin, or records a closed tombstone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NoOp <==> (!was_live && is_closed),
        out is RemoveLive <==> was_live,
        out is CloseTombstone <==> (!was_live && !is_closed),
))]
pub fn release_pin_action(was_live: bool, is_closed: bool) -> ReleasePinAction {
    if was_live {
        ReleasePinAction::RemoveLive
    } else if is_closed {
        ReleasePinAction::NoOp
    } else {
        ReleasePinAction::CloseTombstone
    }
}

/// A changed hold, completion or refusal root requires a clock register image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (holds && done && refused),
))]
pub(super) fn shared_pin_maps(holds: bool, done: bool, refused: bool) -> bool {
    refused && done && holds
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RefusedPins { Unchanged, Invalid, Capture }

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.refusedPinImage
pub(super) open spec fn refused_pin_image(
    armed: bool, remains: bool, same_database: bool, head: u64, proposed: u64, same_parent: bool,
) -> bool {
    armed && !remains && same_database && head == proposed && same_parent
}
}

/// Only a removal from the original stationary proposal can settle this request.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Unchanged) == (!armed || remains),
    (out is Invalid) == (armed && !remains && (!same_database || head != proposed || !same_parent)),
    (out is Capture) == refused_pin_image(armed, remains, same_database, head, proposed, same_parent),
))]
pub(super) fn refused_pin_record(
    armed: bool, remains: bool, same_database: bool, head: u64, proposed: u64, same_parent: bool,
) -> RefusedPins {
    if !armed || remains { RefusedPins::Unchanged }
    else if !same_database || head != proposed || !same_parent { RefusedPins::Invalid }
    else { RefusedPins::Capture }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_pin_refusal_captures_only_the_original_stationary_register() {
    use RefusedPins::*;
    assert!(matches!(refused_pin_record(false, false, false, 1, 2, false), Unchanged));
    assert!(matches!(refused_pin_record(true, true, true, 1, 1, true), Unchanged));
    assert!(matches!(refused_pin_record(true, false, false, 1, 1, true), Invalid));
    assert!(matches!(refused_pin_record(true, false, true, 1, 2, true), Invalid));
    assert!(matches!(refused_pin_record(true, false, true, 1, 1, false), Invalid));
    assert!(matches!(refused_pin_record(true, false, true, u64::MAX, u64::MAX, true), Capture));
    assert!(shared_pin_maps(true, true, true));
    assert!(!shared_pin_maps(true, true, false));
    assert!(!shared_pin_maps(true, false, true));
    assert!(!shared_pin_maps(false, true, true));
}

/// Checks whether a requested reclaim floor lies at or below `head`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> requested <= head,
))]
pub fn reclaim_requested_valid(requested: u64, head: u64) -> bool {
    requested <= head
}

/// Checks whether a decoded snapshot pin's `after` and `at` positions lie within `[floor, head]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            match after {
                Some(a) => floor <= a && a <= head,
                None => true,
            }
            && match at {
                Some(p) => p <= head,
                None => true,
            }
        ),
))]
pub fn snapshot_pin_in_bounds(
    after: Option<u64>,
    at: Option<u64>,
    floor: u64,
    head: u64,
) -> bool {
    let after_ok = match after {
        Some(a) => floor <= a && a <= head,
        None => true,
    };
    let at_ok = match at {
        Some(p) => p <= head,
        None => true,
    };
    after_ok && at_ok
}

/// Computes the first commit version whose changes are still told (`ended_rows::first_told`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (feed_empty && erased_empty) ==> (
            (floor < u64::MAX ==> out == floor + 1u64)
            && (floor == u64::MAX ==> out == u64::MAX)
        ),
        !(feed_empty && erased_empty) ==> out == floor,
))]
pub fn first_told_version(floor: u64, feed_empty: bool, erased_empty: bool) -> u64 {
    if feed_empty && erased_empty {
        if floor < u64::MAX { floor + 1 } else { u64::MAX }
    } else {
        floor
    }
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.rowEndStep
pub(super) open spec fn row_end_step_spec(terminal: bool, at: u64, told: u64, units: Option<usize>) -> Option<bool> {
    match units {
        None => None,
        Some(count) => if at < told {
            if count == 0 { Some(true) } else { Some(terminal) }
        } else { None },
    }
}
}

/// A put has an image and no deletion count.
/// An erase has zero remaining units, as does a delete with no dependencies.
/// Stop on any image or still-told event, even after seeing a terminal event.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == row_end_step_spec(terminal, at, told, units),
    (out is None) <==> (at >= told || units is None),
    (out == Some(true)) <==> (at < told && units is Some && (terminal || units == Some(0usize))),
))]
pub(super) fn row_end_step(terminal: bool, at: u64, told: u64, units: Option<usize>) -> Option<bool> {
    if at >= told { return None; }
    match units {
        None => None,
        Some(count) => Some(terminal || count == 0),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_terminal_event_never_overrides_an_image_or_a_still_told_change() {
    let ended = |events: &[(u64, Option<usize>)]| {
        events.iter().try_fold(false, |seen, &(at, units)| row_end_step(seen, at, 4, units)) == Some(true)
    };
    assert!(!ended(&[]));
    assert!(!ended(&[(3, Some(1))]));
    assert!(ended(&[(2, Some(0)), (3, Some(1))]));
    assert!(ended(&[(2, Some(1)), (3, Some(0))]));
    assert!(!ended(&[(2, Some(0)), (3, None)]));
    assert!(!ended(&[(2, None), (3, Some(0))]));
    assert!(!ended(&[(2, Some(0)), (4, Some(0))]));
}

/// Checks whether the floor commit itself should stop being told before dropping erased keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (names_keys_at_floor && tells_no_more),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.endFloorCommit
pub fn should_end_floor_commit(names_keys_at_floor: bool, tells_no_more: bool) -> bool {
    names_keys_at_floor && tells_no_more
}

/// Checks whether a reader has full-table authority required for a complete place census.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> has_all_row_access,
))]
pub fn census_scope_admitted(has_all_row_access: bool) -> bool {
    has_all_row_access
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PinExpiry {
    Remove,
    Keep,
    Refuse([u8; 32]),
}

/// Only a live arming can settle a request when its fence lapses.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Remove <==> !live,
    live ==> out == (match arming {
        Some((request, true)) => PinExpiry::Refuse(request),
        Some((_, false)) | None => PinExpiry::Keep,
    }),
))]
pub(super) fn pin_expiry(live: bool, arming: Option<([u8; 32], bool)>) -> PinExpiry {
    if !live { return PinExpiry::Remove; }
    match arming {
        Some((request, true)) => PinExpiry::Refuse(request),
        Some((_, false)) | None => PinExpiry::Keep,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expired_arming_cannot_refuse_a_request() {
        let request = [7; 32];
        assert_eq!(pin_expiry(false, Some((request, true))), PinExpiry::Remove);
        assert_eq!(pin_expiry(true, Some((request, true))), PinExpiry::Refuse(request));
        assert_eq!(pin_expiry(true, Some((request, false))), PinExpiry::Keep);
        assert_eq!(pin_expiry(true, None), PinExpiry::Keep);
    }
}
