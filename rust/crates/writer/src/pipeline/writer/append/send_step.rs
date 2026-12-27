//! Whether a prepared group may still be sent, and what a keeper that is ahead of its bound says of it.
//!
//! `verification/verus/append_send` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the newest witnessed time says of a group that is about to be sent.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Timely {
    Goes,
    /// A record of the group has to be on the log before a time that has passed.
    Late,
    /// A decision of the group would follow a witness that settled its key.
    Settled,
}

/// `lower` is at or above every witness that the group carries, and those of every earlier frame. `admit_before` is the first
/// time at which a record of the group may not stand on the log any more, and `settles_before` the first time at which a key
/// that the group decides is settled. A replay folds the witnesses of a frame before its record, so it would refuse such a
/// decision, or take the row for another one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Goes ==> (admit_before matches Some(end) ==> lower < end) && (settles_before matches Some(end) ==> lower < end),
    out is Late <==> (admit_before matches Some(end) && end <= lower),
    out is Settled ==> (settles_before matches Some(end) && end <= lower),
))]
pub(super) fn timely(lower: i64, admit_before: Option<i64>, settles_before: Option<i64>) -> Timely {
    if let Some(end) = admit_before {
        if lower >= end { return Timely::Late; }
    }
    if let Some(end) = settles_before {
        if lower >= end { return Timely::Settled; }
    }
    Timely::Goes
}

/// Whether a keeper whose clock reads `wall` ends the claim on the objects that the group names. Another decision does not help
/// then: a collector can take the objects.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (claim matches Some(end) && end < wall)))]
pub(super) fn ends_claim(wall: i64, claim: Option<i64>) -> bool {
    match claim {
        Some(end) => wall > end,
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_group_goes_only_before_both_ends() {
        assert_eq!(timely(4, Some(5), Some(5)), Timely::Goes);
        assert_eq!(timely(4, None, None), Timely::Goes);
        assert_eq!(timely(5, Some(5), Some(5)), Timely::Late);
        assert_eq!(timely(5, Some(6), Some(5)), Timely::Settled);
        assert_eq!(timely(5, None, Some(5)), Timely::Settled);
    }

    #[test]
    fn a_claim_holds_at_its_last_moment() {
        assert!(!ends_claim(5, Some(5)) && ends_claim(6, Some(5)) && !ends_claim(6, None));
    }
}

pub(super) enum SendTiming {
    Ready,
    ExpiredReservation,
    MissedDeadline,
    Withdrawn,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ready <==> sends is Goes,
    out is ExpiredReservation <==> sends is Late && ending,
    out is MissedDeadline <==> sends is Late && !ending,
    out is Withdrawn <==> sends is Settled,
))]
pub(super) fn send_timing(sends: Timely, ending: bool) -> SendTiming {
    match sends {
        Timely::Goes => SendTiming::Ready,
        Timely::Late if ending => SendTiming::ExpiredReservation,
        Timely::Late => SendTiming::MissedDeadline,
        Timely::Settled => SendTiming::Withdrawn,
    }
}

pub(super) enum ClaimReply<P, E> {
    Sent(P),
    Busy,
    WallAhead(E),
    Definite(E),
    Unknown(E),
}

pub(super) enum Unsent<E> {
    Busy,
    Ordered(E),
    Refused(E),
}

pub(super) enum TicketAction<P, E> {
    Observe(P),
    Unknown(E),
    Release(Unsent<E>),
}

/// A possibly held claim counts against the gate. A clock refusal waits for the earlier claims.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match reply {
        ClaimReply::Sent(pending) => TicketAction::Observe(pending),
        ClaimReply::Unknown(error) => TicketAction::Unknown(error),
        ClaimReply::Busy => TicketAction::Release(Unsent::Busy),
        ClaimReply::WallAhead(error) => TicketAction::Release(Unsent::Ordered(error)),
        ClaimReply::Definite(error) => TicketAction::Release(Unsent::Refused(error)),
    },
))]
pub(super) fn ticket_action<P, E>(reply: ClaimReply<P, E>) -> TicketAction<P, E> {
    use TicketAction::{Observe, Release, Unknown};
    match reply {
        ClaimReply::Sent(pending) => Observe(pending),
        ClaimReply::Busy => Release(Unsent::Busy),
        ClaimReply::WallAhead(error) => Release(Unsent::Ordered(error)),
        ClaimReply::Definite(error) => Release(Unsent::Refused(error)),
        ClaimReply::Unknown(error) => Unknown(error),
    }
}
