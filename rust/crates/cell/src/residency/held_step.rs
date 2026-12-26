//! What a node does about a request for a database whose writer it holds.
//!
//! The request enters the held seat, and then the database's head is read. Only a head that still names the tenure of that
//! seat accepts the request. A seat the head left is released first, and the request looks again. A request that finds the
//! seat parking waits for the park, and one that finds the writer withdrawn is sent to where the head went.
//!
//! The Verus area `held_seat` proves the step.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Asking {
    /// Looks at what this node holds, and enters it if it serves.
    Entering,
    /// The seat was entered. Reads whether the head names its tenure.
    Checking,
    /// The head left the seat.
    Releasing,
    AwaitingPark,
    /// The writer is withdrawn. Reads where the head went.
    Following,
    /// The entered seat answers the request.
    Accepted,
    /// Something else than the held seat answers the request.
    Elsewhere,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum AskingNews {
    Entered,
    Parking,
    Withdrawn,
    /// The head names the tenure of the entered seat.
    Serves,
    Stale,
    /// What this node holds may be another seat now.
    LookAgain,
    /// The request has its answer, or goes on without a held seat.
    Settled,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum AskingAct {
    Enter,
    Check,
    Release,
    AwaitPark,
    Follow,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AskingNews {
    /// A park must finish before the request can follow a withdrawal.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == if parking { Some(Self::Parking) }
            else if withdrawn { Some(Self::Withdrawn) } else { None },
    ))]
    pub(crate) fn unentered(parking: bool, withdrawn: bool) -> Option<Self> {
        match (parking, withdrawn) {
            (true, _) => Some(Self::Parking),
            (false, true) => Some(Self::Withdrawn),
            (false, false) => None,
        }
    }

    /// A successful read with no head is stale. An error settles the request in the driver.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == if serves == Some(true) { Self::Serves } else { Self::Stale },
    ))]
    pub(crate) fn checked_head(serves: Option<bool>) -> Self {
        match serves {
            Some(true) => Self::Serves,
            Some(false) | None => Self::Stale,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Asking {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            // Only a head that names the tenure of the entered seat accepts.
            out is Accepted ==> self is Accepted || self is Checking && news is Serves,
            self is Checking && news is Serves ==> out is Accepted,
            // A seat is released only once the head was seen to have left it.
            out is Releasing ==> self is Releasing || self is Checking && news is Stale,
            self is Checking && news is Stale ==> out is Releasing,
            // Each look at the head follows an entry of its own.
            out is Checking ==> self is Checking || self is Entering && news is Entered,
            self is Entering && news is Entered ==> out is Checking,
            self is Entering && news is Parking ==> out is AwaitingPark,
            self is Entering && news is Withdrawn ==> out is Following,
            self is Releasing && news is LookAgain ==> out is Entering,
            self is AwaitingPark && news is LookAgain ==> out is Entering,
            self is Accepted ==> out is Accepted,
            self is Elsewhere ==> out is Elsewhere,
            !(self is Accepted) && news is Settled ==> out is Elsewhere,
    ))]
    pub(crate) fn turn(self, news: AskingNews) -> Self {
        match (self, news) {
            (Self::Accepted, _) => Self::Accepted,
            (_, AskingNews::Settled) => Self::Elsewhere,
            (Self::Entering, AskingNews::Entered) => Self::Checking,
            (Self::Entering, AskingNews::Parking) => Self::AwaitingPark,
            (Self::Entering, AskingNews::Withdrawn) => Self::Following,
            (Self::Checking, AskingNews::Serves) => Self::Accepted,
            (Self::Checking, AskingNews::Stale) => Self::Releasing,
            (Self::Releasing, AskingNews::LookAgain) => Self::Entering,
            (Self::AwaitingPark, AskingNews::LookAgain) => Self::Entering,
            (state, _) => state,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == Some(AskingAct::Enter) <==> self is Entering,
            out == Some(AskingAct::Check) <==> self is Checking,
            out == Some(AskingAct::Release) <==> self is Releasing,
            out == Some(AskingAct::AwaitPark) <==> self is AwaitingPark,
            out == Some(AskingAct::Follow) <==> self is Following,
            out is None <==> self is Accepted || self is Elsewhere,
    ))]
    pub(crate) fn next_act(self) -> Option<AskingAct> {
        match self {
            Self::Entering => Some(AskingAct::Enter),
            Self::Checking => Some(AskingAct::Check),
            Self::Releasing => Some(AskingAct::Release),
            Self::AwaitingPark => Some(AskingAct::AwaitPark),
            Self::Following => Some(AskingAct::Follow),
            Self::Accepted | Self::Elsewhere => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn after(news: &[AskingNews]) -> Asking { news.iter().fold(Asking::Entering, |state, news| state.turn(*news)) }

    #[test]
    fn a_park_precedes_following_a_withdrawn_writer() {
        assert_eq!(AskingNews::unentered(true, true), Some(AskingNews::Parking));
        assert_eq!(AskingNews::unentered(false, true), Some(AskingNews::Withdrawn));
        assert_eq!(AskingNews::unentered(false, false), None);
        assert_eq!(after(&[AskingNews::Parking]).next_act(), Some(AskingAct::AwaitPark));
        assert_eq!(after(&[AskingNews::Withdrawn]).next_act(), Some(AskingAct::Follow));
    }

    #[test]
    fn a_missing_or_stale_head_requires_release_before_reentry() {
        let entered = Asking::Entering.turn(AskingNews::Entered);
        assert_eq!(entered.next_act(), Some(AskingAct::Check));
        for observed in [None, Some(false)] {
            let stale = entered.turn(AskingNews::checked_head(observed));
            assert_eq!(stale.next_act(), Some(AskingAct::Release));
            assert_eq!(stale.turn(AskingNews::LookAgain).next_act(), Some(AskingAct::Enter));
        }
        let accepted = entered.turn(AskingNews::checked_head(Some(true)));
        assert_eq!(accepted, Asking::Accepted);
        assert_eq!(accepted.next_act(), None);
    }

    #[test]
    fn a_stale_seat_is_released_and_the_request_looks_again() {
        let stale = [AskingNews::Entered, AskingNews::Stale];
        assert_eq!(after(&stale), Asking::Releasing);
        assert_eq!(after(&[AskingNews::Entered, AskingNews::Stale, AskingNews::LookAgain]), Asking::Entering);
        assert_eq!(after(&[AskingNews::Entered, AskingNews::Stale, AskingNews::Settled]), Asking::Elsewhere);
    }

    #[test]
    fn only_a_checked_seat_accepts() {
        assert_eq!(after(&[AskingNews::Entered, AskingNews::Serves]), Asking::Accepted);
        assert_eq!(after(&[AskingNews::Serves]), Asking::Entering);
        assert_eq!(after(&[AskingNews::Parking, AskingNews::Serves]), Asking::AwaitingPark);
        assert_eq!(after(&[AskingNews::Withdrawn, AskingNews::Settled]), Asking::Elsewhere);
    }
}
