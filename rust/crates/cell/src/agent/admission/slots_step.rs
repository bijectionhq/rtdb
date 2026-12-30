//! How many databases and activations a node has room for, and how much of each budget is in use.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// How many footprints lie in the memory, and one at least. A footprint of nothing counts as one byte.
pub(super) open spec fn slots(memory: u64, footprint: u64) -> int {
    let held = memory as int / (if footprint == 0 { 1int } else { footprint as int });
    if held < 1 { 1 } else { held }
}

pub(super) open spec fn within_usize(count: int) -> int {
    if count > usize::MAX { usize::MAX as int } else { count }
}

/// One activation is always possible, so a limit of zero counts as one.
pub(super) open spec fn possible(most: usize) -> int {
    if most == 0 { 1 } else { most as int }
}

/// The part `of.0` of the whole `of.1`, which is never more than the whole and never divides by zero.
pub(super) open spec fn is_part(of: (int, int)) -> bool {
    0 <= of.0 <= of.1 && of.1 > 0
}

}

/// How many times `footprint` lies in `memory`, and once at least.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == within_usize(slots(memory, footprint)),
        footprint == 524_288 && out > 1 ==> out * 524_288 <= memory,
        footprint == 524_288 && out < usize::MAX ==> memory < (out + 1) * 524_288,
        footprint == 16_777_216 && out > 1 ==> out * 16_777_216 <= memory,
        footprint == 16_777_216 && out < usize::MAX ==> memory < (out + 1) * 16_777_216,
))]
pub(super) fn slots_of(memory: u64, footprint: u64) -> usize {
    let each = if footprint == 0 { 1 } else { footprint };
    let held = memory / each;
    if held == 0 {
        1
    } else if held > usize::MAX as u64 {
        usize::MAX
    } else {
        held as usize
    }
}

/// How many databases a node opens that has room for `slots`: the `fewest` on any node, or more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= slots && out >= fewest,
        out == slots || out == fewest,
))]
pub(super) fn open_limit(slots: usize, fewest: usize) -> usize {
    if slots < fewest { fewest } else { slots }
}

/// How many requests may wait where `activations` begin each second, each for up to `seconds`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == within_usize(activations * seconds),
))]
pub(super) fn queue_limit(activations: usize, seconds: usize) -> usize {
    match activations.checked_mul(seconds) {
        Some(all) => all,
        None => usize::MAX,
    }
}

/// The slots that failovers and wakes share. None where the only one is for both.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if most > 1 { Some(most) } else { None::<usize> },
))]
pub(super) fn shared_slots(most: usize) -> Option<usize> {
    if most > 1 { Some(most) } else { None }
}

/// The slots that a wake may use beside those `reserved` for failovers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        reserved <= possible(most) ==> out + reserved == possible(most),
        reserved > possible(most) ==> out == 0,
))]
pub(super) fn wake_slots(most: usize, reserved: usize) -> usize {
    let all = if most == 0 { 1 } else { most };
    if reserved < all { all - reserved } else { 0 }
}

/// How many wait beside a request, which may be one of the `waiting` itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        queued && waiting > 0 ==> out + 1 == waiting,
        !queued || waiting == 0 ==> out == waiting,
))]
pub(super) fn queued_beside(waiting: usize, queued: bool) -> usize {
    if queued && waiting > 0 { waiting - 1 } else { waiting }
}

/// Whether a request passes its turn on: it waits, and a pace that only time refills holds it back.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (waits && paced),
))]
pub(super) fn passes_turn(waits: bool, paced: bool) -> bool {
    waits && paced
}

/// The part of a budget that is in use, and the whole of it. A budget of nothing is all in use.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_part((out.0 as int, out.1 as int)),
        out.0 == out.1 <==> used >= limit,
        limit > 0 && used <= limit ==> out == (used, limit),
))]
pub(super) fn part_used(used: usize, limit: usize) -> (usize, usize) {
    if limit == 0 {
        (1, 1)
    } else if used < limit {
        (used, limit)
    } else {
        (limit, limit)
    }
}

/// The part of a node's memory that is free, and the whole of it. None where one more database has no room.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> available <= footprint,
        out matches Some(part) ==> is_part((part.0 as int, part.1 as int)),
        out matches Some(part) ==> (0 < limit && available <= limit ==> part == (available, limit)),
        out matches Some(part) ==> (available > limit ==> part.0 == limit),
))]
pub(super) fn memory_left(available: u64, footprint: u64, limit: u64) -> Option<(u64, u64)> {
    if available <= footprint {
        return None;
    }
    let whole = if limit == 0 { 1 } else { limit };
    Some((if available < limit { available } else { limit }, whole))
}
