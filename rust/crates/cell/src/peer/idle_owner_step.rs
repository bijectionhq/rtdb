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
