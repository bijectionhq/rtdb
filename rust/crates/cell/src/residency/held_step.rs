//! What a node does about a request for a database whose writer it holds.
//!
//! The request enters the held seat, and then the database's head is read. Only a head that still names the tenure of that
//! seat accepts the request. A seat the head left is released first, and the request looks again. A request that finds the
//! seat parking waits for the park, and one that finds the writer withdrawn is sent to where the head went.
//!
//! The Verus area `held_seat` proves the step.

#![allow(unexpected_cfgs)]

use rtdb_effects::actor::exclusive::{ExclusiveCore, Posture};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_effects::actor::exclusive::ExclusiveLaw;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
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
pub(crate) enum AskingAct {
    Enter,
    Check,
    Release,
    AwaitPark,
    Follow,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    impl ExclusiveLaw for Asking {
        /// Every state is one that a request can be in.
        open spec fn holds(&self) -> bool { true }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Asking {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            // Only a head that names the tenure of the entered seat accepts.
            out is Accepted ==> self is Accepted || self is Checking && news is Serves,
            self is Checking && news is Serves ==> out is Accepted,
            // A seat is released only once the head was seen to have left it.
            out is Releasing ==> self is Releasing || self is Checking && news is Stale,
            self is Checking && news is Stale ==> out is Releasing,
            // Each look at the head follows an entry of its own.
            out is Checking ==> self is Checking || self is Entering && news is Entered,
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
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl ExclusiveCore for Asking {
    /// The request hears nothing but its own acts.
    type Source = ();
    type Message = AskingNews;
    type Act = AskingAct;

    fn step(self, message: AskingNews) -> Self {
        self.turn(message)
    }

    fn posture(&self) -> Posture<AskingAct> {
        match self {
            Self::Entering => Posture::Acting(AskingAct::Enter),
            Self::Checking => Posture::Acting(AskingAct::Check),
            Self::Releasing => Posture::Acting(AskingAct::Release),
            Self::AwaitingPark => Posture::Acting(AskingAct::AwaitPark),
            Self::Following => Posture::Acting(AskingAct::Follow),
            Self::Accepted | Self::Elsewhere => Posture::Ended,
        }
    }

    fn rank(&self, _: ()) -> Option<u8> { None }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn after(news: &[AskingNews]) -> Asking { news.iter().fold(Asking::Entering, |state, news| state.turn(*news)) }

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
