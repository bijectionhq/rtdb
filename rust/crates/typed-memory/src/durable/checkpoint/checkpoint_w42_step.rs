//! Keeper object capacity, publication read-back and answer epochs.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn available(limit: usize, envelope: usize, host: usize) -> int {
    limit as int - envelope as int - host as int
}

pub(crate) open spec fn fits(bytes: int, limit: int) -> bool {
    bytes <= limit
}

pub(crate) open spec fn published(observed: Option<u64>, end: u64) -> bool {
    observed == Some(end)
}

pub(crate) open spec fn answerable(stopped: bool, same_epoch: bool) -> bool {
    !stopped && same_epoch
}
}

/// Absence means that the envelope and host alone exceed the keeper limit.
/// Exactly filling it leaves space for a zero-byte image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (available(limit, envelope, host) >= 0),
    out matches Some(room) ==> room as int == available(limit, envelope, host),
))]
pub(super) fn image_room(limit: usize, envelope: usize, host: usize) -> Option<usize> {
    if envelope > limit {
        return None;
    }
    let left = limit - envelope;
    if host > left { None } else { Some(left - host) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == fits(bytes as int, limit as int),
))]
pub(super) fn fits_object(bytes: usize, limit: usize) -> bool {
    bytes <= limit
}

/// A missing end means that the root itself did not match.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == published(observed, end),
))]
pub(super) fn publication_matches(observed: Option<u64>, end: u64) -> bool {
    match observed {
        Some(actual) => actual == end,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == answerable(stopped, same_epoch),
))]
pub(super) fn accepts_epoch(stopped: bool, same_epoch: bool) -> bool {
    !stopped && same_epoch
}
