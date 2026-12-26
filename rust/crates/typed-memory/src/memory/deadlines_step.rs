//! Pure verified decision steps and state machines for `typed-memory::memory::deadlines`.
//!
//! Covers deadline map replacement actions, enrollment admission checks,
//! 1-based feed ordinal conversions, lane cursor matching, idle lane advancement,
//! retention check planning, unnamed erase/birth-loss bounds, due-slot firing,
//! frontier generation matching, restore scan start, and deadline-row end windows.
//!
//! `verification/verus/w12_qtqtls_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a map entry after slot mutation should be removed or inserted.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SlotMapAction {
    Remove,
    Insert,
}

/// Which retention bounds `require_retained_lanes` must verify for a lane edit.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum LaneRetentionPlan {
    CheckAfterAndThrough,
    CheckThroughOnly,
}

/// Decides whether an updated deadline or debt-count map entry is removed or stored.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        is_empty ==> (action is Remove),
        !is_empty ==> (action is Insert),
))]
pub(crate) fn slot_map_action(is_empty: bool) -> SlotMapAction {
    if is_empty {
        SlotMapAction::Remove
    } else {
        SlotMapAction::Insert
    }
}

/// Whether a keyed reaction enrollment matches the requested table and place membership.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        admitted <==> (table_matches && members_admit),
))]
pub(crate) fn open_lane_table_and_members_admitted(
    table_matches: bool,
    members_admit: bool,
) -> bool {
    table_matches && members_admit
}

/// Converts a 1-based writer ordinal into a 0-based feed index, or `None` if zero or out of range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(idx) ==> (ordinal >= 1 && idx as int == ordinal as int - 1),
        out is None ==> (ordinal == 0 || ordinal as int - 1 > usize::MAX as int),
))]
pub(crate) fn ordinal_to_feed_index(ordinal: u64) -> Option<usize> {
    if ordinal == 0 {
        return None;
    }
    let zero_based = ordinal - 1;
    if zero_based > usize::MAX as u64 {
        return None;
    }
    Some(zero_based as usize)
}

/// Converts a 0-based feed index into a 1-based non-zero writer ordinal, or `None` on overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(ord) ==> (ord >= 1 && ord as int == index as int + 1),
        out is None ==> (index as int + 1 > u64::MAX as int),
))]
pub(crate) fn feed_index_to_ordinal(index: usize) -> Option<u64> {
    let idx_u64 = index as u64;
    idx_u64.checked_add(1)
}

/// Whether a feed event satisfies a lane cursor's table, place, and range-coordinate requirement.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok <==> (table_matches && place_matches && coord_in_range),
))]
pub(crate) fn lane_event_matches(
    table_matches: bool,
    place_matches: bool,
    coord_in_range: bool,
) -> bool {
    table_matches && place_matches && coord_in_range
}

/// Computes the version an idle lane may advance to before commit `at`, bounded by `head`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(through) ==> (
            at >= 1
            && through == (if at - 1 <= head { (at - 1) as u64 } else { head })
            && through > after
            && !restored
            && !defined_after
        ),
        out is None ==> (
            at == 0
            || (if at - 1 <= head { (at - 1) as u64 } else { head }) <= after
            || restored
            || defined_after
        ),
))]
pub(crate) fn idle_lane_advance_target(
    after: u64,
    at: u64,
    head: u64,
    restored: bool,
    defined_after: bool,
) -> Option<u64> {
    if at == 0 {
        return None;
    }
    let prev = at - 1;
    let through = if prev <= head { prev } else { head };
    if through > after && !restored && !defined_after {
        Some(through)
    } else {
        None
    }
}

/// Decides whether `require_retained_lanes` must check the lane's `retained_after` in addition to `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(plan =>
    ensures
        !has_lost ==> (plan is CheckAfterAndThrough),
        has_lost ==> (plan is CheckThroughOnly),
))]
pub(crate) fn lane_retention_plan(has_lost: bool) -> LaneRetentionPlan {
    if !has_lost {
        LaneRetentionPlan::CheckAfterAndThrough
    } else {
        LaneRetentionPlan::CheckThroughOnly
    }
}

/// Whether a staged unnamed erase at commit `at` lies strictly after the lane's `after` version.
#[cfg_attr(verus_keep_ghost, verus_spec(wakes =>
    ensures
        wakes <==> (has_staged_erase && after < at),
))]
pub(crate) fn staged_erase_wakes_lane(has_staged_erase: bool, after: u64, at: u64) -> bool {
    has_staged_erase && after < at
}

/// Clamps an observed version to `head` when scanning unnamed erases.
#[cfg_attr(verus_keep_ghost, verus_spec(bound =>
    ensures
        bound <= observed,
        bound <= head,
        bound == if observed <= head { observed } else { head },
))]
pub(crate) fn unnamed_erase_through_bound(observed: u64, head: u64) -> u64 {
    if observed <= head { observed } else { head }
}

/// Computes the birth-cutoff loss version if `min(observed, birth)` exceeds `after`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(lost) ==> (
            lost == (if observed <= birth { observed } else { birth })
            && lost > after
        ),
        out is None ==> ((if observed <= birth { observed } else { birth }) <= after),
))]
pub(crate) fn birth_loss_version(observed: u64, birth: u64, after: u64) -> Option<u64> {
    let lost = if observed <= birth { observed } else { birth };
    if lost > after {
        Some(lost)
    } else {
        None
    }
}

/// Whether an armed deadline scheduled at `at_micros` is due at witnessed time `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(due =>
    ensures
        due <==> (at_micros <= now),
))]
pub(crate) fn armed_slot_is_due(at_micros: i64, now: i64) -> bool {
    at_micros <= now
}

/// First post-cap history version scanned for unnamed series erases on restore (`cap.saturating_add(1)`).
#[cfg_attr(verus_keep_ghost, verus_spec(start =>
    ensures
        start >= cap,
        (cap < u64::MAX) ==> (start as int == cap as int + 1),
        (cap == u64::MAX) ==> (start == u64::MAX),
))]
pub(crate) fn restore_unnamed_scan_start(cap: u64) -> u64 {
    if cap < u64::MAX { cap + 1 } else { u64::MAX }
}

/// Effective starting version for advancing an idle lane (`max(retained_after, enrolled_at)`).
#[cfg_attr(verus_keep_ghost, verus_spec(eff =>
    ensures
        eff >= retained_after,
        eff >= enrolled_at,
        eff == if retained_after >= enrolled_at { retained_after } else { enrolled_at },
))]
pub(crate) fn idle_lane_effective_after(retained_after: u64, enrolled_at: u64) -> u64 {
    if retained_after >= enrolled_at { retained_after } else { enrolled_at }
}

/// Clamps `(since, now)` to an ordered window `(since, max(now, since))` for `has_ended`.
#[cfg_attr(verus_keep_ghost, verus_spec(window =>
    ensures
        window.0 == since,
        window.1 >= since,
        window.1 >= now,
        window.1 == if now >= since { now } else { since },
))]
pub(crate) fn deadline_row_check_window(since: i64, now: i64) -> (i64, i64) {
    let end = if now >= since { now } else { since };
    (since, end)
}

/// Whether a stored change event matches a keyed reaction's table, place, and non-schema action.
#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    ensures
        matches <==> (table_matches && place_matches && !is_schema),
))]
pub(crate) fn matches_keyed_event_location(
    table_matches: bool,
    place_matches: bool,
    is_schema: bool,
) -> bool {
    table_matches && place_matches && !is_schema
}
