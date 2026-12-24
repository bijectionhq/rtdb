//! What `SegmentLog::send_shared_until` does with a batch whose groups the seat takes one by one.
//!
//! A call may say that it claimed nothing only while the seat took no group. From the first taken group on, the batch is
//! in flight, and only its replies say how it ends ([`super::landing`]).
//!
//! `verification/verus/batch_send` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why the seat did not take a group.
#[derive(Clone, Copy)]
pub(super) enum Untaken {
    /// It rolls or is full.
    Busy,
    /// Its segment is past its end. A group can go through the seat's roll.
    Expired,
    Other,
}

/// What an untaken group does to a batch whose earlier groups were sent.
pub(super) enum Opening {
    /// Nothing was claimed. The caller sends the batch again.
    Unclaimed,
    /// This group and the later ones wait behind what is in flight.
    Defer,
    /// The batch is refused, and nothing of it was sent.
    Refused,
    /// The batch is refused with a part of it in flight.
    Partly,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unclaimed <==> why is Busy && !in_flight,
        out is Defer <==> why is Expired || (why is Busy && in_flight),
        out is Refused <==> why is Other && !in_flight,
        out is Partly <==> why is Other && in_flight,
))]
pub(super) fn opening(why: Untaken, in_flight: bool) -> Opening {
    match why {
        Untaken::Busy => if in_flight { Opening::Defer } else { Opening::Unclaimed },
        Untaken::Expired => Opening::Defer,
        Untaken::Other => if in_flight { Opening::Partly } else { Opening::Refused },
    }
}

/// Whether the seat may still take a deferred group.
pub(super) enum Seat {
    Sends,
    /// It is withdrawn or fenced, so it sends nothing more.
    Gone,
    /// An append of unknown outcome holds the next positions until the seat reseals.
    InDoubt,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Sends <==> !withdrawn && !fenced && !unknown,
        out is Gone <==> withdrawn || fenced,
))]
pub(super) fn seat(withdrawn: bool, fenced: bool, unknown: bool) -> Seat {
    if withdrawn || fenced {
        Seat::Gone
    } else if unknown {
        Seat::InDoubt
    } else {
        Seat::Sends
    }
}

/// What a deferred group does that the seat did not take. It is bound to its segment, so it can't go through a roll.
pub(super) enum Refill {
    /// The oldest group in flight is settled first. That frees its place.
    Settle,
    /// Nothing of the batch is in flight. The group waits until the seat has room.
    Wait,
    /// The batch ends here.
    Stop,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Settle <==> why is Busy && in_flight,
        out is Wait <==> why is Busy && !in_flight,
))]
pub(super) fn refill(why: Untaken, in_flight: bool) -> Refill {
    match why {
        Untaken::Busy => if in_flight { Refill::Settle } else { Refill::Wait },
        Untaken::Expired | Untaken::Other => Refill::Stop,
    }
}

/// How a send or its reply failed.
#[derive(Clone, Copy)]
pub(super) enum Failed {
    /// Every member that answered refused it, and none holds it.
    Refused,
    /// A member holds another batch at the same positions.
    Equivocated,
    /// No quorum said what it holds.
    Unconfirmed,
}

/// Whether no member holds the group, so that its positions may be claimed again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (failed is Refused)))]
pub(super) fn held_by_none(failed: Failed) -> bool {
    matches!(failed, Failed::Refused)
}
