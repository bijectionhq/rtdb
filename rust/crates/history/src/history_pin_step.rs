//! Pure Verus-verified pin class naming, window bounds, closed-pin eviction comparison, and
//! cursor/account refusal helpers for `history/src/history_pin.rs`.
//!
//! `verification/verus/w11_awmhc_steps` mounts this file and `rust/crates/history` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn sat_add_i64(a: i64, b: i64) -> i64 {
    if (a as int + b as int) > (i64::MAX as int) {
        i64::MAX
    } else if (a as int + b as int) < (i64::MIN as int) {
        i64::MIN
    } else {
        (a as int + b as int) as i64
    }
}

// lean-link: pin_register = RTDB.Core.PinRegister.classIndex
pub closed spec fn class_index(read: bool, durable: bool) -> u8 {
    if read { 0 } else if durable { 1 } else { 2 }
}

// lean-link: pin_register = RTDB.Core.PinRegister.mustEvict
pub open spec fn needs_victim(room: bool) -> bool {
    !room
}

// lean-link: pin_register = RTDB.Core.PinRegister.before
pub closed spec fn evict_before(
    left_open: bool, left_time: i64, right_open: bool, right_time: i64, smaller_key: bool,
) -> bool {
    (!left_open && right_open) || (left_open == right_open &&
        (left_time < right_time || (left_time == right_time && smaller_key)))
}

// lean-link: pin_register = RTDB.Core.PinRegister.hasMembers
pub open spec fn has_members(size: usize) -> bool {
    size != 0
}

} // verus!

/// Maps a `PinClass` discriminator pair to its stable name ordinal (`0=read`, `1=durable`, `2=system`).
#[cfg_attr(verus_keep_ghost, verus_spec(ord =>
    ensures
        ord == class_index(is_read, is_durable),
        ord == 0u8 <==> is_read,
        ord == 1u8 <==> (!is_read && is_durable),
        ord == 2u8 <==> (!is_read && !is_durable),
        ord <= 2u8,
))]
pub const fn pin_class_name_ordinal(is_read: bool, is_durable: bool) -> u8 {
    if is_read {
        0
    } else if is_durable {
        1
    } else {
        2
    }
}

/// Whether a decoded pin-class number resolved to a known register class.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == has_class,
))]
pub const fn pin_class_from_number_valid(has_class: bool) -> bool {
    has_class
}

/// Whether a decoded settlement-receipt number resolved to `Refusal` or `Commit`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == has_on,
))]
pub const fn settles_on_from_number_valid(has_on: bool) -> bool {
    has_on
}

/// Latest expiry timestamp reported by `check_window` for a cut at `time` and window bound `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == sat_add_i64(time, most),
        most >= 0i64 ==> out >= time,
))]
pub const fn window_latest_until(time: i64, most: i64) -> i64 {
    if most >= 0 {
        if time <= i64::MAX - most {
            time + most
        } else {
            i64::MAX
        }
    } else if time >= i64::MIN - most {
        time + most
    } else {
        i64::MIN
    }
}

/// Whether an out-of-window refusal attaches a `PinEndTooEarly` remedy.
#[cfg_attr(verus_keep_ghost, verus_spec(add =>
    ensures
        add == early,
))]
pub const fn window_refusal_adds_remedy(early: bool) -> bool {
    early
}

/// Whether a capacity refusal anomaly corresponds to `LimitKind::PinCount`.
#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    ensures
        matches == is_pin_account,
))]
pub const fn refused_account_matches_limit(is_pin_account: bool) -> bool {
    is_pin_account
}

/// Whether `ClosedPins::rejects` records expiry evidence for an already-held tombstone.
#[cfg_attr(verus_keep_ghost, verus_spec(reject =>
    ensures
        reject == holds,
))]
pub const fn closed_pin_rejects_held(holds: bool) -> bool {
    holds
}

/// Whether inserting a new closed-pin tombstone requires evicting an existing victim.
#[cfg_attr(verus_keep_ghost, verus_spec(evict =>
    ensures
        evict == needs_victim(admits_one),
        evict == !admits_one,
))]
pub const fn closed_victim_needed(admits_one: bool) -> bool {
    !admits_one
}

/// Strict total-order comparator for `closed_eviction_victim`: prefers bounded expiry (`!none`) over
/// unbounded, then smaller expiry timestamp, then lexicographically smaller key.
#[cfg_attr(verus_keep_ghost, verus_spec(first =>
    ensures
        first == evict_before(a_none, a_until, b_none, b_until, a_key_lt_b),
        (!a_none && b_none) ==> first,
        (a_none && !b_none) ==> !first,
        (a_none == b_none && a_until < b_until) ==> first,
        (a_none == b_none && a_until > b_until) ==> !first,
        (a_none == b_none && a_until == b_until) ==> (first == a_key_lt_b),
))]
pub const fn closed_eviction_prefers_first(
    a_none: bool,
    a_until: i64,
    b_none: bool,
    b_until: i64,
    a_key_lt_b: bool,
) -> bool {
    if !a_none && b_none {
        true
    } else if a_none && !b_none {
        false
    } else if a_until < b_until {
        true
    } else if a_until > b_until {
        false
    } else {
        a_key_lt_b
    }
}

/// Whether `HoldingPins::of` received at least one holding pin.
#[cfg_attr(verus_keep_ghost, verus_spec(nonempty =>
    ensures
        nonempty == has_members(count),
        nonempty == (count > 0usize),
))]
pub const fn holding_pins_has_entries(count: usize) -> bool {
    count > 0
}

/// Converts a notice duration in whole seconds to microseconds without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() <==> (notice_secs as int * 1_000_000int > u64::MAX as int),
        out matches Some(us) ==> us as int == notice_secs as int * 1_000_000int,
))]
pub const fn cursor_window_notice_micros(notice_secs: u64) -> Option<u64> {
    notice_secs.checked_mul(1_000_000)
}

/// Whether `ClosedPins::prune` has a keeper-witnessed lower bound to prune against.
#[cfg_attr(verus_keep_ghost, verus_spec(prune =>
    ensures
        prune == has_lo,
))]
pub const fn closed_pins_prune_needed(has_lo: bool) -> bool {
    has_lo
}
