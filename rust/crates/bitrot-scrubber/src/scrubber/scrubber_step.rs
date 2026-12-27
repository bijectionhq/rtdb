//! What a paced scrub admits, how it counts, and when its coverage can be certified.
//!
//! `verification/verus/w30_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a tick does with the next segment of its schedule.
pub(super) enum Admission {
    /// Its read and a full repair fit what is left of the budget.
    Admitted,
    /// No budget of this size ever holds it, so the tick goes on to the next segment.
    Oversized,
    /// It fits a whole budget, but not what is left. It comes first in the next tick.
    Deferred,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes of one read, one replacement, one write and one read-back.
pub open spec fn full_repair(byte_len: u64) -> int { byte_len as int * 4 }

/// A sum that stays at the greatest number once it gets there.
pub open spec fn capped(count: int) -> int {
    if count > u64::MAX { u64::MAX as int } else { count }
}

/// Every segment was read, and none of them is lost.
pub open spec fn covered(unchecked: u64, lost: u64) -> bool { unchecked == 0 && lost == 0 }

/// What a certificate must say of itself before its signature is worth checking.
pub open spec fn sound(same_inventory: bool, segments: u64, bytes: u64, lost: u64, oldest: u64, issued: u64) -> bool {
    same_inventory && 0 < segments && segments <= bytes && lost == 0 && oldest <= issued
}

}

/// Whether a segment can be registered: it has bytes, and its full repair has a budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> 0 < byte_len && full_repair(byte_len) <= u64::MAX,
))]
pub(super) fn length_is_valid(byte_len: u64) -> bool {
    byte_len != 0 && byte_len <= u64::MAX / 4
}

/// The budget of a segment's read and its full repair.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == capped(full_repair(byte_len))))]
pub(super) fn required_budget(byte_len: u64) -> u64 {
    if byte_len <= u64::MAX / 4 { byte_len * 4 } else { u64::MAX }
}

/// What a tick does with a segment that needs `required` bytes, after it charged `charged` of its `budget`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Admitted <==> required + charged <= budget,
    out is Oversized <==> required > budget,
    out is Deferred <==> required <= budget && required + charged > budget,
))]
pub(super) fn admission(required: u64, budget: u64, charged: u64) -> Admission {
    if required > budget {
        Admission::Oversized
    } else if charged > budget - required {
        Admission::Deferred
    } else {
        Admission::Admitted
    }
}

/// The bytes of an inventory with one more segment. `None` where they leave the range of the count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> total + byte_len <= u64::MAX,
    out matches Some(sum) ==> sum == total + byte_len,
))]
pub(super) fn inventory_bytes(total: u64, byte_len: u64) -> Option<u64> {
    if byte_len <= u64::MAX - total { Some(total + byte_len) } else { None }
}

/// Whether a caller's time lies before the last tick.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> now_us < last_tick_at_us))]
pub(super) fn clock_regressed(now_us: u64, last_tick_at_us: u64) -> bool {
    now_us < last_tick_at_us
}

/// The logical tick after the latest one in the schedule. Zero stays the mark of a segment that was never read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    latest is None ==> out == 1,
    latest matches Some(tick) ==> out == capped(tick + 1),
    out > 0,
))]
pub(super) fn next_tick(latest: Option<u64>) -> u64 {
    match latest {
        Some(tick) => if tick < u64::MAX { tick + 1 } else { u64::MAX },
        None => 1,
    }
}

/// The repairs over the lifetime of a scrubber.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(held + more)))]
pub(super) fn lifetime_repairs(held: u64, more: u64) -> u64 {
    if more <= u64::MAX - held { held + more } else { u64::MAX }
}

/// The time of the oldest successful read so far.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= held, out <= at_us, out == held || out == at_us,
))]
pub(super) fn oldest_read(held: u64, at_us: u64) -> u64 {
    if at_us < held { at_us } else { held }
}

/// Whether the reads cover the inventory, so that it can be certified.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covered(unchecked, lost)))]
pub(super) fn is_covered(unchecked: u64, lost: u64) -> bool {
    unchecked == 0 && lost == 0
}

/// Whether what a certificate says can be true of the expected inventory.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> sound(same_inventory, segments, bytes, lost, oldest, issued),
))]
pub(super) fn is_sound(same_inventory: bool, segments: u64, bytes: u64, lost: u64, oldest: u64, issued: u64) -> bool {
    same_inventory && segments != 0 && bytes >= segments && lost == 0 && oldest <= issued
}
