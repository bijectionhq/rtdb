//! What becomes of a seat, by the numbers and answers that `rule.rs` reads from Logkeeper.
//!
//! `verification/verus/w37_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the append after this one goes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Room {
    Next(u64),
    TooMany,
    /// No position is left.
    Exhausted,
}

/// How the append ended.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Ended {
    Acknowledged,
    /// The writer took the batch, and the answer proves nothing.
    Unproved,
    /// The segment had to roll before anything was claimed.
    Expired,
    Failed,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Seat {
    /// Goes on after the batch.
    Advance,
    /// The same writer opens its next segment at the same position.
    Reseal,
    /// Only a new opening, with its replay, gives one again.
    Gone,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn placed(next: u64, records: u64, most: u64) -> Room {
    if records > most { Room::TooMany }
    else if next + records > u64::MAX { Room::Exhausted }
    else { Room::Next((next + records) as u64) }
}

pub(crate) open spec fn left_by(ended: Ended) -> Seat {
    match ended {
        Ended::Acknowledged => Seat::Advance,
        Ended::Expired => Seat::Reseal,
        Ended::Unproved | Ended::Failed => Seat::Gone,
    }
}

}

/// Whether a writer is the log's own: for its database in its pool, installed by the head that names its segment, and with an
/// identity that fits its genesis.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (consistent && database && pool && head)))]
pub(crate) fn owns(consistent: bool, database: bool, pool: bool, head: bool) -> bool {
    consistent && database && pool && head
}

/// Whether the log takes its own writer: the head that it names is the one that the seal reported.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (own && reported)))]
pub(crate) fn takes(own: bool, reported: bool) -> bool {
    own && reported
}

/// Whether an append has nothing to append. Then there is nothing that a
/// quorum could lack, and the seat is not touched.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (records == 0)))]
pub(crate) fn asks_nothing(records: usize) -> bool {
    records == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == placed(next, records, most)))]
pub(crate) fn room(next: u64, records: u64, most: u64) -> Room {
    if records > most {
        Room::TooMany
    } else if records > u64::MAX - next {
        Room::Exhausted
    } else {
        Room::Next(next + records)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == left_by(ended)))]
pub(crate) fn seat_after(ended: Ended) -> Seat {
    match ended {
        Ended::Acknowledged => Seat::Advance,
        Ended::Expired => Seat::Reseal,
        Ended::Unproved | Ended::Failed => Seat::Gone,
    }
}

/// Whether the new segment takes the seat over: it is this log's own, and it
/// begins where the next append goes, so nothing was claimed in between.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (own && base == next)))]
pub(crate) fn takes_seat(own: bool, base: u64, next: u64) -> bool {
    own && base == next
}
