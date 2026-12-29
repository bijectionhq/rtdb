//! What a feed subscription does next.
//!
//! It reads a page, delivers it where it tells the subscriber something, and waits for a commit once it has caught up. A
//! refusal is tried again after a growing pause, and only so often in a row. A cancellation ends every act but a delivery,
//! which a subscriber sees through to its end.
//!
//! `verification/verus/feed_following` proves the step, and `verification/tla/Following` checks its liveness.

#![allow(unexpected_cfgs)]

use rtdb_effects::actor::exclusive::{ExclusiveCore, ExclusiveLaw, Posture};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum End {
    /// The subscriber or its owner wants no more pages.
    Cancelled,
    /// Too many refusals in a row.
    Unavailable,
    /// An answer that no second attempt changes.
    Broken,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Phase {
    Reading,
    /// `caught_up`: the page left nothing to read at once.
    Delivering { caught_up: bool },
    Waiting,
    Pausing,
    Ended(End),
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Following {
    phase: Phase,
    /// The refusals since the last page that was read, delivered and waited on.
    refusals: u32,
    /// The refusals in a row that end the subscription.
    most: u32,
}

/// The owner's cancellation, the only source.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Cancellation;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum FeedNews {
    Cancelled,
    /// `tells`: the subscriber has to see the page.
    Page { tells: bool, caught_up: bool },
    /// `more`: the subscriber wants more pages.
    Delivered { more: bool },
    /// There is a page to read, or the wait reached its bound.
    Waited,
    Paused,
    /// A refusal that another attempt can change.
    Refused,
    Broken,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum FeedAct {
    Read,
    Deliver,
    /// Wait until a keeper names a commit.
    Wait,
    /// Pause after this many refusals in a row.
    Pause { refusals: u32 },
}

#[cfg(verus_keep_ghost)]
verus! {
    impl ExclusiveLaw for Following {
        closed spec fn holds(&self) -> bool {
            &&& self.refusals == 0 || self.refusals < self.most
            &&& self.phase is Pausing ==> self.refusals > 0
        }
    }

    impl Following {
        pub closed spec fn has_ended(&self) -> bool { self.phase is Ended }
        pub closed spec fn ended_by(&self) -> Option<End> {
            match self.phase { Phase::Ended(end) => Some(end), _ => None }
        }
        pub closed spec fn delivers(&self) -> bool { self.phase is Delivering }
        pub closed spec fn reads(&self) -> bool { self.phase is Reading }
        pub closed spec fn pauses(&self) -> bool { self.phase is Pausing }
        pub closed spec fn refused(&self) -> nat { self.refusals as nat }
        pub closed spec fn limit(&self) -> nat { self.most as nat }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Following {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.holds(), out.reads(), out.limit() == most))]
    pub(crate) fn new(most: u32) -> Self {
        Self { phase: Phase::Reading, refusals: 0, most }
    }

    /// How the subscription ended.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.ended_by(), (out is Some) == self.has_ended()))]
    pub(crate) fn end(&self) -> Option<End> {
        match self.phase {
            Phase::Ended(end) => Some(end),
            _ => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            self.holds() ==> out.holds(),
            out.limit() == self.limit(),
            self.has_ended() ==> out == self,
            // A cancellation waits for a delivery and for nothing else.
            news is Cancelled && !self.delivers() ==> out.has_ended(),
            news is Cancelled && self.delivers() ==> out == self,
            // A page that tells something is delivered before anything else happens.
            self.reads() && news == (FeedNews::Page { tells: true, caught_up: true }) ==> out.delivers(),
            self.reads() && news == (FeedNews::Page { tells: true, caught_up: false }) ==> out.delivers(),
            // Refusals in a row are counted, and end the subscription at the limit.
            self.holds() && self.reads() && news is Refused ==> {
                ||| out.pauses() && out.refused() == self.refused() + 1 && out.refused() < self.limit()
                ||| out.has_ended() && self.refused() + 1 >= self.limit()
            },
    ))]
    fn turn(self, news: FeedNews) -> Self {
        match (self.phase, news) {
            (Phase::Reading | Phase::Waiting | Phase::Pausing, FeedNews::Cancelled) => self.ending(End::Cancelled),
            (Phase::Reading, FeedNews::Page { tells: true, caught_up }) => {
                Self { phase: Phase::Delivering { caught_up }, ..self }
            }
            (Phase::Reading, FeedNews::Page { tells: false, caught_up }) => self.settling(caught_up),
            (Phase::Delivering { caught_up }, FeedNews::Delivered { more: true }) => self.settling(caught_up),
            (Phase::Delivering { caught_up: _ }, FeedNews::Delivered { more: false }) => self.ending(End::Cancelled),
            (Phase::Waiting, FeedNews::Waited) => Self { phase: Phase::Reading, refusals: 0, ..self },
            (Phase::Pausing, FeedNews::Paused) => Self { phase: Phase::Reading, ..self },
            (Phase::Reading | Phase::Waiting, FeedNews::Refused) => {
                if self.refusals >= self.most || self.most - self.refusals == 1 {
                    self.ending(End::Unavailable)
                } else {
                    Self { phase: Phase::Pausing, refusals: self.refusals + 1, ..self }
                }
            }
            (Phase::Reading | Phase::Waiting, FeedNews::Broken) => self.ending(End::Broken),
            (_, _) => self,
        }
    }

    /// The page is taken in. Its refusals are forgotten once nothing more is asked of the keeper for it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            self.holds() ==> out.holds(), out.limit() == self.limit(), !out.has_ended(),
            out == (if caught_up { Following { phase: Phase::Waiting, ..self } }
                    else { Following { phase: Phase::Reading, refusals: 0, ..self } }),
    ))]
    fn settling(self, caught_up: bool) -> Self {
        if caught_up {
            Self { phase: Phase::Waiting, ..self }
        } else {
            Self { phase: Phase::Reading, refusals: 0, ..self }
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            self.holds() ==> out.holds(), out.limit() == self.limit(), out.ended_by() == Some(end),
            out.refused() == self.refused(),
    ))]
    fn ending(self, end: End) -> Self {
        Self { phase: Phase::Ended(end), ..self }
    }
}

#[cfg(not(verus_keep_ghost))]
impl ExclusiveLaw for Following {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ExclusiveCore for Following {
    type Source = Cancellation;
    type Message = FeedNews;
    type Act = FeedAct;

    fn step(self, message: FeedNews) -> Self {
        self.turn(message)
    }

    fn posture(&self) -> Posture<FeedAct> {
        match self.phase {
            Phase::Reading => Posture::Acting(FeedAct::Read),
            Phase::Delivering { caught_up: _ } => Posture::Acting(FeedAct::Deliver),
            Phase::Waiting => Posture::Acting(FeedAct::Wait),
            Phase::Pausing => Posture::Acting(FeedAct::Pause { refusals: self.refusals }),
            Phase::Ended(_) => Posture::Ended,
        }
    }

    fn rank(&self, _: Cancellation) -> Option<u8> {
        match self.phase {
            Phase::Reading | Phase::Waiting | Phase::Pausing => Some(0),
            Phase::Delivering { caught_up: _ } | Phase::Ended(_) => None,
        }
    }
}

#[cfg(test)]
mod tests;
