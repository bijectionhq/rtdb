//! Morsel worker limits, slice charges and concurrent failure precedence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn limited(limit: usize, total: usize) -> usize {
    if limit < total { limit } else { total }
}

pub open spec fn worker_count(limit: usize, total: usize) -> usize {
    if limited(limit, total) == 0 { 1 } else { limited(limit, total) }
}

// lean-link: morsel_failure = RTDB.Query.Morsels.primary
pub open spec fn primary(aborted: bool, cancelled: bool) -> bool {
    !(aborted && cancelled)
}

// lean-link: morsel_failure = RTDB.Query.Morsels.winner
pub open spec fn winner_spec<E>(
    aborted: bool, cancelled: bool, index: Option<usize>, error: E, previous: Option<(usize, E)>,
) -> Option<(usize, E)> {
    let rank = match index { None => 0usize, Some(i) => i };
    match previous {
        Some(best) => if primary(aborted, cancelled) && rank < best.0 {
            Some((rank, error))
        } else { previous },
        None => match index {
            Some(i) => Some((i, error)),
            None => if primary(aborted, cancelled) { Some((0usize, error)) } else { None },
        },
    }
}

// lean-link: morsel_failure = RTDB.Query.Morsels.useFallback
pub open spec fn use_fallback_spec<E>(failure: Option<(usize, E)>, requested: bool) -> Result<bool, E> {
    match failure {
        Some(best) => Err(best.1),
        None => Ok(requested),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == limited(limit, available),
))]
pub(crate) fn thread_limit(available: usize, limit: usize) -> usize {
    if available < limit { available } else { limit }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == worker_count(limit, total),
))]
pub(crate) fn workers(limit: usize, total: usize) -> usize {
    let count = thread_limit(total, limit);
    if count == 0 { 1 } else { count }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires workers > 0,
    ensures out + 1 == workers,
))]
pub(crate) fn spawn_count(workers: usize) -> usize {
    workers - 1
}

/// Empty input needs no slots.
/// Otherwise the caller occupies one slot in the worker group.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> total == 0,
        out matches Some((slots, additional)) ==> (
            slots == worker_count(limit, total) && 1 <= slots <= total && additional + 1 == slots
        ),
))]
pub(crate) fn worker_plan(limit: usize, total: usize) -> Option<(usize, usize)> {
    if total == 0 { return None; }
    let slots = workers(limit, total);
    Some((slots, spawn_count(slots)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if width * descriptor + 256 > usize::MAX {
        usize::MAX as int
    } else { width * descriptor + 256 },
))]
pub(crate) fn metadata(width: usize, descriptor: usize) -> usize {
    match width.checked_mul(descriptor) {
        Some(bytes) => charge(bytes, 256),
        None => usize::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if held + visible > usize::MAX { usize::MAX as int } else { held + visible },
))]
pub(crate) fn charge(held: usize, visible: usize) -> usize {
    if visible > usize::MAX - held { usize::MAX } else { held + visible }
}

/// A missing Arrow measurement leaves metadata and earlier slices charged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= held,
        match measured {
            Ok(bytes) => out as int == if held + bytes > usize::MAX { usize::MAX as int } else { held + bytes },
            Err(_) => out == held,
        },
))]
pub(crate) fn slice_charge<E>(held: usize, measured: Result<usize, E>) -> usize {
    match measured {
        Ok(bytes) => charge(held, bytes),
        Err(_) => held,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_caller_occupies_one_slot_only_for_nonempty_work() {
    assert_eq!(worker_plan(8, 0), None);
    assert_eq!(worker_plan(0, 3), Some((1, 0)));
    assert_eq!(worker_plan(8, 3), Some((3, 2)));
    assert_eq!(worker_plan(3, 8), Some((3, 2)));
    assert_eq!(worker_plan(usize::MAX, usize::MAX), Some((usize::MAX, usize::MAX - 1)));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_missing_slice_measurement_preserves_the_charge_and_overflow_saturates() {
    let held = slice_charge(256, Ok::<_, ()>(8));
    assert_eq!(held, 264);
    assert_eq!(slice_charge(held, Err(())), held);
    assert_eq!(slice_charge(held, Ok::<_, ()>(usize::MAX - held)), usize::MAX);
    assert_eq!(slice_charge(held, Ok::<_, ()>(usize::MAX)), usize::MAX);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (previous is None || (previous matches Some(old_index) && index < old_index)),
))]
pub(crate) fn earlier(index: usize, previous: Option<usize>) -> bool {
    match previous { Some(prior) => index < prior, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == primary(aborted, cancelled),
))]
pub(crate) fn report_error(aborted: bool, cancelled: bool) -> bool {
    !aborted || !cancelled
}

/// Initialization errors rank at zero. After a fallback an indexed cancellation
/// can fill an empty slot, but no secondary cancellation can displace a cause.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == winner_spec(aborted, cancelled, index, error, previous),
))]
pub(crate) fn winner<E>(
    aborted: bool, cancelled: bool, index: Option<usize>, error: E, previous: Option<(usize, E)>,
) -> Option<(usize, E)> {
    if report_error(aborted, cancelled) {
        let rank = match index { Some(i) => i, None => 0 };
        let recorded = match &previous { Some((i, _)) => Some(*i), None => None };
        if earlier(rank, recorded) { Some((rank, error)) } else { previous }
    } else {
        match (previous, index) {
            (None, Some(i)) => Some((i, error)),
            (held, _) => held,
        }
    }
}

/// After all workers join, a soft fallback cannot mask the error selected by the group.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == use_fallback_spec(failure, requested),
))]
pub(crate) fn use_fallback<E>(failure: Option<(usize, E)>, requested: bool) -> Result<bool, E> {
    match failure {
        Some((_, error)) => Err(error),
        None => Ok(requested),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (touched && !aborted),
))]
pub(crate) fn keep_state(aborted: bool, touched: bool) -> bool {
    !aborted && touched
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if serial { 1 } else { configured },
))]
pub(crate) fn ordered_threads(serial: bool, configured: usize) -> usize {
    if serial { 1 } else { configured }
}
