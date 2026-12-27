//! A simulated outage refuses a write before storage. Only a confirmed write can consume a lost reply.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match watched {
        Some((false, counters)) => out == Some(counters),
        _ => out == None,
    },
))]
pub(super) fn blocked<T>(watched: Option<(bool, T)>) -> Option<T> {
    match watched {
        Some((available, counters)) if !available => Some(counters),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match lose {
        Some(signal) => out == Err::<T, S>(signal),
        None => out == Ok::<T, S>(tag),
    },
))]
pub(super) fn reply<T, S>(tag: T, lose: Option<S>) -> Result<T, S> {
    match lose {
        Some(signal) => Err(signal),
        None => Ok(tag),
    }
}
