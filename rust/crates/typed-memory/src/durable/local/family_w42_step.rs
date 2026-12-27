//! The roster opening a reader may use and the evidence retained on failed delivery.
//!
//! Mounted by `verification/verus/w42_a11_steps` and verified in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn selected<T>(member: T, alive: Option<bool>) -> Option<T> {
    if alive == Some(true) { Some(member) } else { None }
}

pub(super) open spec fn record<T>(current: u64, held: Option<(u64, T)>) -> (u64, Option<T>) {
    match held {
        Some(pair) => (pair.0, Some(pair.1)),
        None => (current, None),
    }
}

}

/// A foreign opening has no liveness observation.
/// A matching opening must still have a live lease.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == selected(member, alive)))]
pub(super) fn member_at<T>(member: T, alive: Option<bool>) -> Option<T> {
    match alive {
        Some(true) => Some(member),
        Some(false) | None => None,
    }
}

/// A held append carries its own sequence even if the directory has since moved.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == record(current, held)))]
pub(super) fn delivery_record<T>(current: u64, held: Option<(u64, T)>) -> (u64, Option<T>) {
    match held {
        Some((sequence, append)) => (sequence, Some(append)),
        None => (current, None),
    }
}
