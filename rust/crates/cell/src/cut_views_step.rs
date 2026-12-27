//! The shared permit bound, analytical cache and evidence kept by live cut views.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn clamped(request: usize, maximum: usize) -> usize {
    if request < 1 { 1 } else if request > maximum { maximum } else { request }
}

pub open spec fn cache_size(request: usize) -> usize {
    if request < 1048576 { 1048576 } else { request }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 1048576,
))]
pub(crate) fn cache_minimum() -> usize {
    1_048_576
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == cache_size(request),
))]
pub(crate) fn cache_bytes(request: usize) -> usize {
    let minimum = cache_minimum();
    if request < minimum { minimum } else { request }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if request == 0 { 1usize } else { request },
))]
pub(crate) fn nonzero_views(request: usize) -> usize {
    if request == 0 { 1 } else { request }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires maximum > 0,
    ensures out == clamped(request, maximum), 1 <= out <= maximum,
))]
pub(crate) fn view_count(request: usize, maximum: usize) -> usize {
    let count = nonzero_views(request);
    if count > maximum { maximum } else { count }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires maximum > 0,
    ensures out == (cache_size(bytes), clamped(views, maximum)),
))]
pub(crate) fn limits(bytes: usize, views: usize, maximum: usize) -> (usize, usize) {
    (cache_bytes(bytes), view_count(views, maximum))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match attempt { Ok(permit) => Some(permit), Err(_) => None },
))]
pub(crate) fn acquired<P, E>(attempt: Result<P, E>) -> Option<P> {
    match attempt { Ok(permit) => Some(permit), Err(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(head),
))]
pub(crate) fn observed<H>(head: H) -> Option<H> {
    Some(head)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (seat, Some(scope)),
))]
pub(crate) fn live_seat<W, S>(seat: W, scope: S) -> (W, Option<S>) {
    (seat, Some(scope))
}

/// A recorded timestamp takes precedence even when it predates the masked head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        recorded matches Some(at) ==> out == at,
        recorded is None ==> out == head,
))]
pub(crate) fn basis_time<T>(recorded: Option<T>, head: T) -> T {
    match recorded {
        Some(at) => at,
        None => head,
    }
}
