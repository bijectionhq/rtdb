//! Write admission, reservation growth and staged byte accounting.
//! Mounted by `verification/verus/w13_c03_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn capped_sum(a: u64, b: u64) -> int {
    if a as int + b as int > u64::MAX as int { u64::MAX as int } else { a as int + b as int }
}

pub open spec fn over_limit(used: u64, extra: u64, limit: u64) -> bool {
    used as int + extra as int > limit as int
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (staged <= free),
))]
pub(crate) fn staging_fits(staged: u64, free: u64) -> bool {
    staged <= free
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == capped_sum(live, reserved),
))]
pub(crate) fn total_bytes(live: u64, reserved: u64) -> u64 {
    live.saturating_add(reserved)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == over_limit(used, extra, limit),
))]
pub(crate) fn bytes_exceed(used: u64, extra: u64, limit: u64) -> bool {
    match used.checked_add(extra) { Some(total) => total > limit, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (files >= limit),
))]
pub(crate) fn backlogged(files: u32, limit: u32) -> bool {
    files >= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == if target > held { target as int - held as int } else { 0 },
))]
pub(crate) fn additional_bytes(target: u64, held: u64) -> u64 {
    target.saturating_sub(held)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (if charged as int + bytes as int <= u64::MAX as int {
            Some((charged as int + bytes as int) as u64)
        } else { None }),
))]
pub(crate) fn charge_target(charged: u64, bytes: u64) -> Option<u64> {
    charged.checked_add(bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (match ceiling { Some(limit) => charged > limit, None => false }),
))]
pub(crate) fn above_ceiling(charged: u64, ceiling: Option<u64>) -> bool {
    match ceiling { Some(limit) => charged > limit, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (if reserved as int + more as int <= usize::MAX as int {
            Some((reserved as int + more as int) as usize)
        } else { None }),
))]
pub(crate) fn prefetch_target(reserved: usize, more: usize) -> Option<usize> {
    reserved.checked_add(more)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == capped_sum(if held > charged { (held - charged) as u64 } else { 0u64 }, free),
))]
pub(crate) fn available_room(held: u64, charged: u64, free: u64) -> u64 {
    held.saturating_sub(charged).saturating_add(free)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= batch, out >= staged, out == batch || out == staged,
))]
pub(crate) fn retained_batch(batch: u64, staged: u64) -> u64 {
    if batch > staged { batch } else { staged }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == if charged > released { charged as int - released as int } else { 0 },
))]
pub(crate) fn after_release(charged: u64, released: u64) -> u64 {
    charged.saturating_sub(released)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == if charged >= ceiling { 0 }
            else if room as int + charged as int <= ceiling { room as int }
            else { ceiling as int - charged as int },
))]
pub(crate) fn headroom(room: u64, ceiling: u64, charged: u64) -> u64 {
    let left = ceiling.saturating_sub(charged);
    if left < room { left } else { room }
}
