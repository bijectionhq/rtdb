//! Which checkpoint the origin of a root names, and the cut that it gives.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The origin of a root with the checkpoint `T` that it names.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Origin<T> { Empty, Own(T), Fork(T), Lost(Option<T>) }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn own_of<T>(origin: Origin<T>) -> Option<T> {
    match origin {
        Origin::Own(at) => Some(at),
        Origin::Lost(at) => at,
        Origin::Empty => None,
        Origin::Fork(_) => None,
    }
}

pub open spec fn parent_of<T>(origin: Origin<T>) -> Option<T> {
    if let Origin::Fork(at) = origin { Some(at) } else { None }
}

pub open spec fn cut_of<C>(own: Option<(u64, C)>, empty: C) -> (u64, C) {
    if let Some(at) = own { at } else { (0u64, empty) }
}
}

/// The checkpoint of the database's own log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == own_of(origin)))]
pub(crate) fn own<T>(origin: Origin<T>) -> Option<T> {
    match origin {
        Origin::Own(checkpoint) => Some(checkpoint),
        Origin::Lost(durable) => durable,
        Origin::Empty | Origin::Fork(_) => None,
    }
}

/// The checkpoint of the parent's log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == parent_of(origin)))]
pub(crate) fn parent<T>(origin: Origin<T>) -> Option<T> {
    match origin {
        Origin::Fork(checkpoint) => Some(checkpoint),
        Origin::Empty | Origin::Own(_) | Origin::Lost(_) => None,
    }
}

/// A root without a checkpoint of its own stands at position zero, on the empty chain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == cut_of(own, empty)))]
pub(crate) fn cut<C>(own: Option<(u64, C)>, empty: C) -> (u64, C) {
    match own {
        Some(at) => at,
        None => (0, empty),
    }
}
