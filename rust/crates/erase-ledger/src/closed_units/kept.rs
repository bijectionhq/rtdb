//! What a decision learns of a unit that only a page of the runs knows, without a read in its turn.
//!
//! The first question starts one fetch beside the turn and gets no answer. The caller refuses and asks again, and by then the
//! answer is kept. An answer never goes wrong: the runs that it was asked of never change, and other runs have answers of their
//! own. It leaves only when the place is full and nobody asked for it for a while. Where nothing may leave, a new unit is told
//! to wait, and nobody guesses.
//!
//! Verus area `closed_units`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many units one ledger's runs keep an answer or a fetch for, at about 60 bytes each.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MOST_KEPT: usize = 16_384;

/// For how long after the last question an answer is kept at least, in milliseconds. Whoever repeats its request within this time finds
/// the answer. A fetch that takes longer is given up, and the next question starts another.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const KEPT_MILLIS: u64 = 30_000;

/// What is kept for a unit. The times are those of a clock that never goes back.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum Slot {
    Fetching { since: u64 },
    Known { closed: bool, asked: u64 },
}

/// What a question does.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum Step {
    /// The page was read.
    Say(bool),
    /// Start the one fetch of the unit, and give no answer.
    Fetch,
    /// A fetch runs, or there is no room for another one. Give no answer.
    Wait,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Slot {
    pub(crate) open spec fn at(self) -> u64 {
        match self { Slot::Fetching { since } => since, Slot::Known { asked, .. } => asked }
    }
}

}

/// Whether `slot` may go: nobody asked for its answer since [`KEPT_MILLIS`], or its fetch takes longer than that.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (now > slot.at() && now - slot.at() > KEPT_MILLIS)))]
pub(crate) fn may_leave(slot: Slot, now: u64) -> bool {
    let at = match slot { Slot::Fetching { since } => since, Slot::Known { asked, .. } => asked };
    now > at && now - at > KEPT_MILLIS
}

/// The step of a question at `now` that finds `slot`, or finds none where there is `room` for one or not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Step::Say(closed) ==> (slot matches Some(Slot::Known { closed: known, .. }) && known == closed),
        slot matches Some(Slot::Known { .. }) ==> out is Say,
        slot is None ==> (out is Fetch <==> room),
        slot matches Some(Slot::Fetching { since }) ==> (out is Fetch <==> (now > since && now - since > KEPT_MILLIS)),
))]
pub(crate) fn step(slot: Option<Slot>, room: bool, now: u64) -> Step {
    match slot {
        Some(Slot::Known { closed, .. }) => Step::Say(closed),
        Some(Slot::Fetching { since }) => if may_leave(Slot::Fetching { since }, now) { Step::Fetch } else { Step::Wait },
        None => if room { Step::Fetch } else { Step::Wait },
    }
}
