//! Pure verified decision steps and state machines for `rtdb-cell::residency`.
//!
//! Covers residency capacity clamping, slot occupancy and counter transitions,
//! tenancy drop reclamation, idle victim and deadline tightening eligibility,
//! standing-read scheduling, unserved seat detection, key-doubt filtering,
//! unread-seat staleness, and request-count extraction.
//!
//! `verification/verus/w11_cchb_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Clamps a residency capacity limit to at least 1 so zero never disables all slots.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1usize,
        limit >= 1usize ==> out == limit,
        limit == 0usize ==> out == 1usize,
))]
pub fn clamp_capacity_limit(limit: usize) -> usize {
    if limit >= 1 {
        limit
    } else {
        1
    }
}

/// Whether an entry currently occupies a residency slot (has in-flight wakes or non-released state).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (wakes != 0usize || !is_released),
))]
pub fn entry_occupies_slot(wakes: usize, is_released: bool) -> bool {
    wakes != 0 || !is_released
}

/// Whether dropping a `Tenancy` handle can reclaim its `Holdings` map entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_released && !has_incident && turn_refs == 1usize),
))]
pub fn tenancy_drop_reclaims_entry(is_released: bool, has_incident: bool, turn_refs: usize) -> bool {
    is_released && !has_incident && turn_refs == 1
}

/// Updates the `occupied` slot counter across a tenancy state swap without underflow or overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        was_occupied ==> current_occupied >= 1usize,
        (!was_occupied && now_occupied) ==> current_occupied < usize::MAX,
    ensures
        (was_occupied == now_occupied) ==> out == current_occupied,
        (!was_occupied && now_occupied) ==> out == current_occupied + 1usize,
        (was_occupied && !now_occupied) ==> out == current_occupied - 1usize,
))]
pub fn occupied_after_swap(was_occupied: bool, now_occupied: bool, current_occupied: usize) -> usize {
    if !was_occupied && now_occupied {
        current_occupied + 1
    } else if was_occupied && !now_occupied {
        current_occupied - 1
    } else {
        current_occupied
    }
}

/// Updates the `occupied` slot counter when admitting a wake permit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !was_occupied ==> current_occupied < usize::MAX,
    ensures
        was_occupied ==> out == current_occupied,
        !was_occupied ==> out == current_occupied + 1usize,
))]
pub fn occupied_after_wake_admit(was_occupied: bool, current_occupied: usize) -> usize {
    if was_occupied {
        current_occupied
    } else {
        current_occupied + 1
    }
}

/// Updates the `occupied` slot counter when dropping a wake permit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !still_occupied ==> current_occupied >= 1usize,
    ensures
        still_occupied ==> out == current_occupied,
        !still_occupied ==> out == current_occupied - 1usize,
))]
pub fn occupied_after_wake_drop(still_occupied: bool, current_occupied: usize) -> usize {
    if still_occupied {
        current_occupied
    } else {
        current_occupied - 1
    }
}

/// Whether a held serving entry is eligible as an LRU idle eviction victim.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (is_held && has_attachment && is_serving_zero && !needs_reseal && !handed_off),
))]
pub fn idle_victim_eligible(
    is_held: bool,
    has_attachment: bool,
    is_serving_zero: bool,
    needs_reseal: bool,
    handed_off: bool,
) -> bool {
    is_held && has_attachment && is_serving_zero && !needs_reseal && !handed_off
}

/// Whether a held serving entry is eligible for adaptive idle-park deadline tightening.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (is_held && has_attachment && is_serving_zero && !is_erase_only),
))]
pub fn idle_deadline_eligible(
    is_held: bool,
    has_attachment: bool,
    is_serving_zero: bool,
    is_erase_only: bool,
) -> bool {
    is_held && has_attachment && is_serving_zero && !is_erase_only
}

/// Whether a tightened idle deadline pulls forward an entry's currently scheduled deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_due || target_lt_due),
))]
pub fn deadline_pulls_forward(has_due: bool, target_lt_due: bool) -> bool {
    !has_due || target_lt_due
}

/// Whether a visit of `seat` must read its head standing now.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (same_seat && (due_reached || (!is_parking && occupancy_releases))),
))]
pub fn reads_standing_now(
    same_seat: bool,
    due_reached: bool,
    is_parking: bool,
    occupancy_releases: bool,
) -> bool {
    same_seat && (due_reached || (!is_parking && occupancy_releases))
}

/// Whether a database entry holds a seated writer with no attached serving region.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_held && !has_attachment),
))]
pub fn entry_is_unserved_seat(is_held: bool, has_attachment: bool) -> bool {
    is_held && !has_attachment
}

/// Whether an entry is eligible for key-doubt inspection (held, attached, and not erase-only).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_held && has_attachment && !is_erase_only),
))]
pub fn key_doubt_eligible(is_held: bool, has_attachment: bool, is_erase_only: bool) -> bool {
    is_held && has_attachment && !is_erase_only
}

/// Whether a held, attached seat's head standing read is stale relative to `before`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_held && has_attachment && standing_read_le_before),
))]
pub fn unread_standing_stale(
    is_held: bool,
    has_attachment: bool,
    standing_read_le_before: bool,
) -> bool {
    is_held && has_attachment && standing_read_le_before
}

/// Active request count contributed by a `Usage` state (`Serving(n)` -> `n`, `Parking` -> `0`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_serving ==> out == requests,
        !is_serving ==> out == 0usize,
))]
pub fn usage_request_count(is_serving: bool, requests: usize) -> usize {
    if is_serving {
        requests
    } else {
        0
    }
}
