//! Reading a retry key from its ledger bytes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match answer { Ok(key) => Some(key), Err(_) => None },
))]
pub(crate) fn decoded<T, E>(answer: Result<T, E>) -> Option<T> {
    match answer { Ok(key) => Some(key), Err(_) => None }
}
