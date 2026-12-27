//! Candidate storage charges and closed interval lookup in big-endian IID order.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn before(held: u128, bound: u128) -> bool { held < bound }

pub open spec fn inside(held: Option<u128>, upper: u128) -> bool {
    match held { Some(id) => !before(upper, id), None => false }
}

pub open spec fn located(row: usize, held: Option<u128>, target: u128) -> Option<usize> {
    if held == Some(target) { Some(row) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if capacity * 16 <= usize::MAX { (capacity * 16) as usize } else { usize::MAX },
))]
pub(crate) fn payload_bytes(capacity: usize) -> usize {
    match capacity.checked_mul(16) {
        Some(bytes) => bytes,
        None => usize::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures capacity * 16 + 256 <= usize::MAX ==> out == capacity * 16 + 256,
        capacity * 16 + 256 > usize::MAX ==> out == usize::MAX,
))]
pub(crate) fn reservation_bytes(capacity: usize) -> usize {
    let bytes = payload_bytes(capacity);
    if bytes <= usize::MAX - 256 { bytes + 256 } else { usize::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count == 0),
))]
pub(crate) fn empty(count: usize) -> bool {
    count == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> before(held, lower),
))]
pub(crate) fn precedes(held: u128, lower: u128) -> bool {
    held < lower
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if row < count { Some(row) } else { None },
))]
pub(crate) fn row_at(row: usize, count: usize) -> Option<usize> {
    if row < count { Some(row) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> inside(held, upper),
))]
pub(crate) fn within_upper(held: Option<u128>, upper: u128) -> bool {
    match held { Some(id) => id <= upper, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == located(row, held, target),
))]
pub(crate) fn position_of(row: usize, held: Option<u128>, target: u128) -> Option<usize> {
    match held {
        Some(id) => if id == target { Some(row) } else { None },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> before(upper, lower),
))]
pub(crate) fn reversed(lower: u128, upper: u128) -> bool {
    lower > upper
}

/// Reversed bounds cannot exclude a scan and are invalid for a BTreeSet range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires lower <= upper ==> call_requires(probe, ()),
    ensures
        upper < lower ==> out,
        lower <= upper ==> call_ensures(probe, (), out),
))]
pub(super) fn scope_intersects<F: FnOnce() -> bool>(lower: u128, upper: u128, probe: F) -> bool {
    if reversed(lower, upper) { true } else { probe() }
}

/// Keep the funded storage exactly when all nominations survived the filter.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !all_kept ==> call_requires(rebuild, (original,)),
    ensures
        all_kept ==> out == Ok::<T, E>(original),
        !all_kept ==> call_ensures(rebuild, (original,), out),
))]
pub(super) fn retain_step<T, E, F: FnOnce(T) -> Result<T, E>>(
    original: T, all_kept: bool, rebuild: F,
) -> Result<T, E> {
    if all_kept { Ok(original) } else { rebuild(original) }
}
