//! When an erase counts as settled, and how far a ledger is settled.
//!
//! An erase is settled once nothing that its family keeps still holds what it erased. Five readings show that, and each one is
//! only worth something after the one before it: a fork that was born on an old root is found by the readings of the images or
//! by the later one of the family, and by neither if the two change places.
//! A ledger is settled through a position only if every entry up to it is, so an entry that waits stops all later ones.
//!
//! The readings themselves, and that a caller asks nothing else than what the step names, stay with the callers.
//!
//! Verus area `settled_erases`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::retirement::window::following;

/// One reading of the review, in the order in which they are made.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Step {
    /// The receipt is archived, covers the entry, and its whole review still passes.
    Receipt,
    /// Each job and member is as the receipt counted it, and each database that joined since ended or was born clean.
    Sources,
    /// No database that the review knew has a deadline of a row that the entry names, or one without a head could have it and the
    /// entry stays ([`super::deadline_passes`]). It says nothing of a later fork: one from
    /// a cut before the erase can hold such a deadline. So whoever leaves the rows of a settled erase out reads them from the
    /// ledger before it takes a deadline as ended.
    Deadlines,
    /// Each root that a member keeps reflects the erase, and no upload is open.
    Images,
    /// The family, read again, has no fork whose first root is unproven.
    Family,
}

/// How far a ledger is settled: the position of the last settled entry, and its number, which counts the entries through it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Settled {
    pub through: u64,
    pub entries: u64,
}

/// The review of one entry. Only [`Review::of`] begins one, and only [`Review::passed`] moves it on.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct Review {
    position: u64,
    number: u64,
    steps: u8,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn turn_of(step: Step) -> int {
    match step { Step::Receipt => 0, Step::Sources => 1, Step::Deadlines => 2, Step::Images => 3, Step::Family => 4 }
}

impl Review {
    pub closed spec fn at(self) -> u64 { self.position }

    pub closed spec fn entry(self) -> u64 { self.number }

    /// How many readings passed, each in its turn.
    pub closed spec fn done(self) -> int { self.steps as int }
}

/// `entry` at `position` is the next one behind what is settled.
pub open spec fn is_next(settled: Option<Settled>, position: u64, number: u64) -> bool {
    position < u64::MAX && match settled {
        Some(last) => last.through < position && number == last.entries + 1,
        None => number == 1,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Review {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.at() == position, out.entry() == number, out.done() == 0,
    ))]
    pub fn of(position: u64, number: u64) -> Self { Self { position, number, steps: 0 } }

    /// The review after the reading `step`, or none where the reading does not pass or it was not its turn.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some <==> passes && turn_of(step) == self.done(),
            out matches Some(next) ==> next.at() == self.at() && next.entry() == self.entry() && next.done() == self.done() + 1,
    ))]
    pub fn passed(self, step: Step, passes: bool) -> Option<Self> {
        let turn = match step { Step::Receipt => 0, Step::Sources => 1, Step::Deadlines => 2, Step::Images => 3, Step::Family => 4 };
        if !passes || self.steps != turn { return None; }
        Some(Self { steps: turn + 1, ..self })
    }
}

/// How far the ledger is settled once `review` is through, or none where a reading is missing or an entry lies between.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> review.done() == 5 && is_next(settled, review.at(), review.entry()),
        out matches Some(next) ==> next.through == review.at() && next.entries == review.entry(),
))]
pub fn raised(settled: Option<Settled>, review: Review) -> Option<Settled> {
    if review.steps != 5 { return None; }
    let last = match settled { Some(last) => Some((last.through, last.entries)), None => None };
    match following(last, review.position, review.number) {
        Some((_, entries)) => Some(Settled { through: review.position, entries }),
        None => None,
    }
}
