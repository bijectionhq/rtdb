//! Whether a prepared group may still be sent, and whether the claims on the objects that it names outlast its append.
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

/// Whether the claim that ends at `end` still holds `passed` after a round said that it is `upper` at the latest. From `end` on,
/// a collector can take the objects that the group names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (upper + passed < end)))]
pub(super) fn claim_holds(upper: i64, passed: u64, end: i64) -> bool {
    (upper as i128) + (passed as i128) < end as i128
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
    fn a_claim_holds_only_while_no_time_that_it_can_be_is_its_end() {
        assert!(claim_holds(4, 0, 5) && !claim_holds(5, 0, 5));
        assert!(claim_holds(2, 2, 5) && !claim_holds(2, 3, 5));
        assert!(!claim_holds(i64::MAX, 1, i64::MAX) && !claim_holds(-1, u64::MAX, i64::MAX));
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
    Definite(E),
    Unknown(E),
}

pub(super) enum Unsent<E> {
    Busy,
    Refused(E),
}

pub(super) enum TicketAction<P, E> {
    Observe(P),
    Unknown(E),
    Release(Unsent<E>),
}

/// A possibly held claim counts against the gate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match reply {
        ClaimReply::Sent(pending) => TicketAction::Observe(pending),
        ClaimReply::Unknown(error) => TicketAction::Unknown(error),
        ClaimReply::Busy => TicketAction::Release(Unsent::Busy),
        ClaimReply::Definite(error) => TicketAction::Release(Unsent::Refused(error)),
    },
))]
pub(super) fn ticket_action<P, E>(reply: ClaimReply<P, E>) -> TicketAction<P, E> {
    use TicketAction::{Observe, Release, Unknown};
    match reply {
        ClaimReply::Sent(pending) => Observe(pending),
        ClaimReply::Busy => Release(Unsent::Busy),
        ClaimReply::Definite(error) => Release(Unsent::Refused(error)),
        ClaimReply::Unknown(error) => Unknown(error),
    }
}
