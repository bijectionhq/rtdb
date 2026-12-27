//! Pure verified decision steps and state machines for `typed-memory::memory::deadlines`.
//!
//! Covers the actions on the map of deadline slots, the firing of due slots and the windows in which a row ends its deadlines.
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

/// Decides whether an updated map entry is removed or stored.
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

/// Whether an armed deadline scheduled at `at_micros` is due at witnessed time `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(due =>
    ensures
        due <==> (at_micros <= now),
))]
pub(crate) fn armed_slot_is_due(at_micros: i64, now: i64) -> bool {
    at_micros <= now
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
