//! When the retained history of a database may shrink. A floor only rises, and a copy is collected only after a later clean
//! pass covers it and the leases that were issued before the first pass have ended.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Raise { MissingFrame, Reached, Ended, Uncovered, Open }

/// Even a repeated raise must name a committed frame.
/// A parked image has to reach that frame before the floor advances.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match frame {
        None => out is MissingFrame,
        Some(at) => match out {
            Raise::MissingFrame => false,
            Raise::Reached => target <= stored,
            Raise::Ended => stored < target && ended,
            Raise::Uncovered => stored < target && !ended && image_through is Some && image_through->Some_0 < at,
            Raise::Open => stored < target && !ended && match image_through { Some(through) => at <= through, None => true },
        },
    },
))]
pub(super) fn raise(stored: u64, target: u64, ended: bool, image_through: Option<u64>, frame: Option<u64>) -> Raise {
    let at = match frame { Some(at) => at, None => return Raise::MissingFrame };
    if stored >= target { return Raise::Reached; }
    if ended { return Raise::Ended; }
    match image_through {
        Some(through) if through < at => Raise::Uncovered,
        _ => Raise::Open,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Release {
    /// The candidate lies above the floor, where history may still be read.
    AboveFloor,
    Unchanged,
    /// Everything below `collected` is settled, and `candidate` waits for its leases where one is left.
    Advanced { collected: u64, candidate: Option<u64> },
}

/// What a clean pass below `candidate` releases. What is settled never shrinks, whatever a record says is pending. `pending` is the bound of an earlier pass, and whether its leases have ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Release::AboveFloor => candidate > floor,
        Release::Unchanged => candidate <= floor && (candidate <= collected
            || (pending is Some && (pending->Some_0.0 > candidate || !pending->Some_0.1))),
        Release::Advanced { collected: next, candidate: left } => collected < candidate <= floor && match pending {
            Some((at, ended)) => ended && at <= candidate && next == if at < collected { collected } else { at },
            None => next == collected,
        } && left == if next == candidate { None } else { Some(candidate) },
    },
))]
pub(super) fn release(floor: u64, collected: u64, pending: Option<(u64, bool)>, candidate: u64) -> Release {
    if candidate > floor { return Release::AboveFloor; }
    if candidate <= collected { return Release::Unchanged; }
    let settled = match pending {
        Some((at, ended)) => {
            if at > candidate || !ended { return Release::Unchanged; }
            if at < collected { collected } else { at }
        }
        None => collected,
    };
    Release::Advanced { collected: settled, candidate: if settled == candidate { None } else { Some(candidate) } }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Stamp { Stands, Full, Insert }

/// A retry consumes no space, even after the last slot was taken.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Stands <==> known,
        out is Full <==> !known && count >= limit,
        out is Insert <==> !known && count < limit,
))]
pub(super) fn stamp(known: bool, count: usize, limit: usize) -> Stamp {
    if known { return Stamp::Stands; }
    if count < limit { Stamp::Insert } else { Stamp::Full }
}
