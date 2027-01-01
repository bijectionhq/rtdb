//! Register read failures, cumulative chunk sizes and final length agreement.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum ReadFailure {
    Denied,
    Absent,
    Unavailable,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Denied <==> denied,
        out is Absent <==> !denied && status == Some(404) && no_such_key,
        out is Unavailable <==> !denied && (status != Some(404) || !no_such_key),
))]
pub(super) fn read_failure(status: Option<u16>, denied: bool, no_such_key: bool) -> ReadFailure {
    if denied {
        ReadFailure::Denied
    } else if matches!(status, Some(404)) && no_such_key {
        ReadFailure::Absent
    } else {
        ReadFailure::Unavailable
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (declared matches Some(size) && size as int == received as int),
))]
pub(super) fn complete_length(declared: Option<i64>, received: usize) -> bool {
    match declared {
        Some(size) => size as i128 == received as i128,
        None => false,
    }
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn reported_size(held: usize, chunk: usize) -> Option<i64> {
    if held + chunk <= usize::MAX && held + chunk <= i64::MAX {
        Some((held + chunk) as i64)
    } else {
        None
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires chunk > 0,
    ensures
        out == reported_size(held, chunk),
        out matches Some(size) ==> size > held,
))]
pub(super) fn extended_size(held: usize, chunk: usize) -> Option<i64> {
    if chunk > usize::MAX - held {
        return None;
    }
    let total = held + chunk;
    if total as u128 > i64::MAX as u128 {
        return None;
    }
    Some(total as i64)
}

/// Preserve body errors and distinguish a timeout from a completed read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        timed matches Some(Ok(value)) ==> out == Ok(value),
        timed matches Some(Err(error)) ==> out == Err(Some(error)),
        out == Err(None) <==> timed is None,
))]
pub(super) fn body_result<T, E>(timed: Option<Result<T, E>>) -> Result<T, Option<E>> {
    match timed {
        Some(Ok(value)) => Ok(value),
        Some(Err(error)) => Err(Some(error)),
        None => Err(None),
    }
}
