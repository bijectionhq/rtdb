//! From where the image of a family takes the cuts of one member, and how long its checkpoint is.
//!
//! `verification/verus/w35_c02_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The cuts of a member that a new image puts again.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Source<T> {
    /// Those in which the member differs from the entries that it was copied with.
    Detached(T),
    /// Those that the member changed since the image before.
    Edited,
    /// All that it retains.
    Retained,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn sourced<T>(detached: Option<T>, known: bool) -> Source<T> {
    match detached {
        Some(entries) => Source::Detached(entries),
        None => if known { Source::Edited } else { Source::Retained },
    }
}

pub open spec fn charged(extent: Option<usize>) -> usize {
    match extent { Some(bytes) => bytes, None => 0 }
}

}

/// `known` says that the image before holds the member. Only such a member has a baseline for its edits. A first installation
/// that failed can leave a candidate with tracked positions, and no image holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sourced(detached, known)))]
pub(super) fn source_of<T>(detached: Option<T>, known: bool) -> Source<T> {
    match detached {
        Some(entries) => Source::Detached(entries),
        None if known => Source::Edited,
        None => Source::Retained,
    }
}

/// The length of a checkpoint. An image without a root has no record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == charged(extent)))]
pub(super) fn image_bytes(extent: Option<usize>) -> usize {
    match extent {
        Some(bytes) => bytes,
        None => 0,
    }
}
