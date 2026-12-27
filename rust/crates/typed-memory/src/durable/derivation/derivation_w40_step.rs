//! Which journals and sources a registry of derivations takes, and what its inventory counts.
//!
//! `verification/verus/w40_c04_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A journal holds one whole image where no record follows the image.
pub(super) open spec fn whole(records: u64) -> bool { records == 0 }

/// `held` says whether the inventory that is held names the source. A registry without an inventory belongs to none yet.
pub(super) open spec fn of_source(held: Option<bool>) -> bool { held != Some(false) }

/// The count and the first obstacle of an inventory. A registry without one owes nothing.
pub(super) open spec fn owed<T>(held: Option<(usize, Option<T>)>) -> (usize, Option<T>) {
    match held {
        Some(status) => status,
        None => (0usize, None),
    }
}

}

/// Whether the image of a journal with `records` after it is all that the journal says.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> whole(records)))]
pub(super) fn holds_image(records: u64) -> bool {
    records == 0
}

/// Whether a checkpoint of `bytes` holds an image at all. A tracked destination is never published empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bytes > 0))]
pub(super) fn is_image(bytes: usize) -> bool {
    bytes != 0
}

/// Whether the registry may serve the source that asks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> of_source(held)))]
pub(super) fn serves_source(held: Option<bool>) -> bool {
    !matches!(held, Some(false))
}

/// Whether a sweep has visits to keep. One that visited nothing writes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> visited > 0))]
pub(super) fn keeps_visits(visited: usize) -> bool {
    visited != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == owed(held)))]
pub(super) fn counted<T>(held: Option<(usize, Option<T>)>) -> (usize, Option<T>) {
    match held {
        Some(status) => status,
        None => (0, None),
    }
}
