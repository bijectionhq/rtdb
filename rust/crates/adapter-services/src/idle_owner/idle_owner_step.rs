//! How one owner-time session of a peer ended.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match ended { Ok(_) => None::<E>, Err(error) => Some(error) }),
))]
pub(crate) fn session_failure<T, E>(ended: Result<T, E>) -> Option<E> {
    match ended {
        Ok(_) => None,
        Err(error) => Some(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match error { Some(fault) => Err(fault), None => Ok((version, time)) },
))]
pub(super) fn mark_result<E>(version: u64, time: Option<i64>, error: Option<E>) -> Result<(u64, Option<i64>), E> {
    match error {
        Some(fault) => Err(fault),
        None => Ok((version, time)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match mark {
        Some((version, time)) => (version, Some(time)),
        None => (0u64, None::<i64>),
    },
))]
pub(super) fn mark_fields(mark: Option<(u64, i64)>) -> (u64, Option<i64>) {
    match mark {
        Some((version, time)) => (version, Some(time)),
        None => (0, None),
    }
}

/// Only a successful seat read can put a time on the wire.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match result {
        Ok(Some((version, time))) => (version, Some(time), None::<E>),
        Ok(None) => (0u64, None::<i64>, None::<E>),
        Err(error) => (0u64, None::<i64>, Some(error)),
    },
))]
pub(super) fn mark_reply<E>(result: Result<Option<(u64, i64)>, E>) -> (u64, Option<i64>, Option<E>) {
    match result {
        Ok(mark) => {
            let (version, time) = mark_fields(mark);
            (version, time, None)
        }
        Err(error) => (0, None, Some(error)),
    }
}
