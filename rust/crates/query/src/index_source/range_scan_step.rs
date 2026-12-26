//! Range batching, contiguous read-ahead and memory pressure.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn grouped(pages: usize) -> bool { pages >= 2 }

pub open spec fn spare(limit: usize, used: usize) -> int {
    if used >= limit { 0 } else { limit - used }
}

pub open spec fn budget(free: int, cap: u64) -> int {
    if free / 8 < cap { free / 8 } else { cap as int }
}

pub open spec fn fits(start: u64, end: u64, limit: u64) -> bool {
    start <= end && end <= start + limit
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == grouped(pages),
))]
pub(super) fn can_group(pages: usize) -> bool {
    pages >= 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == spare(limit, used),
))]
pub(super) fn free_bytes(limit: usize, used: usize) -> usize {
    if used < limit { limit - used } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == budget(free as int, cap), out <= cap, out * 8 <= free,
))]
pub(super) fn ahead_budget(free: usize, cap: u64) -> u64 {
    let share = (free / 8) as u64;
    if share < cap { share } else { cap }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if pages > 0 { pages - 1 } else { 0 },
))]
pub(super) fn after_first(pages: usize) -> usize {
    if pages == 0 { 0 } else { pages - 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(start, end, limit),
))]
pub(super) fn span_fits(start: u64, end: u64, limit: u64) -> bool {
    start <= end && end - start <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> (used <= cap && fits(start, end, (cap - used) as u64)),
        out matches Some(total) ==> total == used + (end - start) && total <= cap,
))]
pub(super) fn extend_group(used: u64, start: u64, end: u64, cap: u64) -> Option<u64> {
    if used <= cap && span_fits(start, end, cap - used) {
        Some(used + (end - start))
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start == previous_end && fits(first, end, limit)),
))]
pub(super) fn extends_run(first: u64, previous_end: u64, start: u64, end: u64, limit: u64) -> bool {
    start == previous_end && span_fits(first, end, limit)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Ok) == exhausted, !exhausted ==> out == Err::<(), E>(error),
))]
pub(super) fn scan_failure<E>(error: E, exhausted: bool) -> Result<(), E> {
    if exhausted { Ok(()) } else { Err(error) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_last_byte_fits_but_a_gap_ends_the_run() {
    assert_eq!(extend_group(3, 10, 15, 8), Some(8));
    assert_eq!(extend_group(3, 10, 16, 8), None);
    assert!(!extends_run(10, 14, 15, 18, 8));
    assert_eq!(ahead_budget(free_bytes(7, 8), 100), 0);
}
