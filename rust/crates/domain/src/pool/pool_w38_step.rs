//! What a holder of one pool's envelope does with an offered one, and how far the pool may still grow.
//!
//! `verification/verus/w38_c07_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What becomes of the held envelope when another is offered.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Retention {
    /// The offer is of another pool, so it answers nothing.
    Refuse,
    Replace,
    Keep,
}

/// The nodes that a pool may add to its free share.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Room {
    /// The summary is old, so no figure of it counts.
    Stale,
    Bounded(u32),
    Unbounded,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn retained(prior: Option<(bool, bool)>) -> Retention {
    match prior {
        None => Retention::Replace,
        Some((same_pool, newer)) => if !same_pool {
            Retention::Refuse
        } else if newer {
            Retention::Replace
        } else {
            Retention::Keep
        },
    }
}

pub(super) open spec fn roomy(fresh: bool, growth: Option<u32>) -> Room {
    if !fresh {
        Room::Stale
    } else {
        match growth {
            Some(nodes) => Room::Bounded(nodes),
            None => Room::Unbounded,
        }
    }
}

}

/// `prior` says of the held envelope whether it is of the offered pool, and whether the offer is newer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == retained(prior)))]
pub(super) fn retention(prior: Option<(bool, bool)>) -> Retention {
    match prior {
        None | Some((true, true)) => Retention::Replace,
        Some((true, false)) => Retention::Keep,
        Some((false, _)) => Retention::Refuse,
    }
}

/// `growth` is `None` where nothing bounds the pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == roomy(fresh, growth)))]
pub(super) fn room(fresh: bool, growth: Option<u32>) -> Room {
    if !fresh {
        return Room::Stale;
    }
    match growth {
        Some(nodes) => Room::Bounded(nodes),
        None => Room::Unbounded,
    }
}
