//! What a replay of a fork hears of its child, without the I/O of the reads.
//!
//! The child's signed birth is read before its end, and its end before anything that speaks of the id. So a child that was
//! born and ended meanwhile is told as ended and never as spent, and "spent" is told only where no birth was read. A caller
//! that names the parent hears of an end or a spent id only if the child is of that parent. It hears "nothing tells of such a
//! fork" only after every place that can tell of one was read. `verification/verus/replay_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

pub enum Act {
    ReadBirth,
    ReadEnd,
    /// Refuse a child that is of another origin than the parent that the caller named.
    JudgeOrigin,
    ReadSpent,
    /// Verify the caller's cut of the parent's log.
    JudgeCut,
    /// Read whether a birth record, a disposition or a lineage register names the fork.
    ReadTraces,
}

/// What came of an act. `B` is a signed birth, `D` an end, and `F` says why an act failed.
pub enum Told<B, D, F> {
    Birth(Option<B>),
    /// The birth could not be read. That says nothing of whether there is one.
    Unread(F),
    End(Option<D>),
    OfParent,
    Spent(bool),
    CutHeld,
    Traces(bool),
    /// The act does not fit what the caller asked.
    Odd,
    Failed(F),
}

/// What was read of the child's birth.
pub enum Seen<B, F> {
    Birth(B),
    Nothing,
    Unread(F),
}

pub enum Heard<B, D> {
    Ended { end: D, birth: Option<B>, unread: bool },
    Spent,
    Born(B),
    /// Something tells of the fork, and no birth of it was read.
    Unsettled,
    /// Nothing tells of a birth.
    Unborn,
}

pub enum Unheard<F> {
    Failed(F),
    /// The answer belongs to another act.
    Odd,
}

pub enum Stage<B, D, F> {
    Birth,
    End(Seen<B, F>),
    /// The child ended, and no birth of it was read.
    OriginOfEnd(D),
    Spent(Seen<B, F>),
    OriginOfSpent,
    Cut(B),
    Traces,
}

/// A replay that waits for the answer to one act. `names_parent`: the caller named the parent and a cut of its log.
pub struct ReplayRun<B, D, F> {
    pub names_parent: bool,
    pub stage: Stage<B, D, F>,
}

pub type End<B, D, F> = Result<Heard<B, D>, Unheard<F>>;
pub type Turn<B, D, F> = Next<Act, ReplayRun<B, D, F>, End<B, D, F>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the child at hand. They have no definition, so whatever is proved holds for every history.

/// This is the child's signed birth.
pub uninterp spec fn born<B>(birth: B) -> bool;
/// The child had no birth here when that was read.
pub uninterp spec fn unborn() -> bool;
/// The child ended so.
pub uninterp spec fn ended<D>(end: D) -> bool;
/// The child had no end when that was read, after its birth.
pub uninterp spec fn unended() -> bool;
/// No record of the child names another origin than the caller's parent.
pub uninterp spec fn of_parent() -> bool;
/// The id is spent.
pub uninterp spec fn spent() -> bool;
/// The id was not spent when that was read.
pub uninterp spec fn unspent() -> bool;
/// The parent's log holds the caller's cut.
pub uninterp spec fn cut_held() -> bool;
/// A record of the parent or of the cell names the fork.
pub uninterp spec fn traced() -> bool;
/// None did when they were read.
pub uninterp spec fn untraced() -> bool;

pub open spec fn answered<B, D, F>(act: Act, told: Told<B, D, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (_, Told::Odd) => true,
        (Act::ReadBirth, Told::Birth(Some(birth))) => born(birth),
        (Act::ReadBirth, Told::Birth(None)) => unborn(),
        (Act::ReadBirth, Told::Unread(_)) => true,
        (Act::ReadEnd, Told::End(Some(end))) => ended(end),
        (Act::ReadEnd, Told::End(None)) => unended(),
        (Act::JudgeOrigin, Told::OfParent) => of_parent(),
        (Act::ReadSpent, Told::Spent(is)) => if is { spent() } else { unspent() },
        (Act::JudgeCut, Told::CutHeld) => cut_held(),
        (Act::ReadTraces, Told::Traces(is)) => if is { traced() } else { untraced() },
        _ => false,
    }
}

pub open spec fn ask<B, D, F>(act: Act, names_parent: bool, stage: Stage<B, D, F>) -> Turn<B, D, F> {
    Next::Ask(act, ReplayRun { names_parent, stage })
}

pub open spec fn ends<B, D, F>(end: End<B, D, F>) -> Turn<B, D, F> { Next::Done(end) }

impl<B, F> Seen<B, F> {
    /// What was read of the birth is so.
    pub open spec fn holds(self) -> bool {
        match self {
            Seen::Birth(birth) => born(birth),
            Seen::Nothing => unborn(),
            Seen::Unread(_) => true,
        }
    }
}

impl<B, D, F> ReplayRun<B, D, F> {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks(self, act: Act) -> bool {
        match (self.stage, act) {
            (Stage::Birth, Act::ReadBirth) => true,
            (Stage::End(seen), Act::ReadEnd) => seen.holds(),
            (Stage::OriginOfEnd(end), Act::JudgeOrigin) => ended(end) && unborn() && self.names_parent,
            (Stage::Spent(seen), Act::ReadSpent) => seen.holds() && unended() && !(seen is Birth),
            (Stage::OriginOfSpent, Act::JudgeOrigin) => spent() && unended() && self.names_parent,
            (Stage::Cut(birth), Act::JudgeCut) => born(birth) && unended() && self.names_parent,
            (Stage::Traces, Act::ReadTraces) => unborn() && unended() && unspent() && self.names_parent,
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Birth => 4,
            Stage::End(_) => 3,
            Stage::Spent(_) => 2,
            Stage::OriginOfEnd(_) | Stage::OriginOfSpent | Stage::Cut(_) | Stage::Traces => 1,
        })
    }
}

impl<B, D, F> Law<Act, Told<B, D, F>, End<B, D, F>> for ReplayRun<B, D, F> {
    type Goal = bool;

    open spec fn goal(&self) -> bool { self.names_parent }

    open spec fn awaits(&self, request: Act) -> bool { self.asks(request) }

    open spec fn answers(request: Act, answer: Told<B, D, F>) -> bool { answered(request, answer) }

    /// `names_parent` is the goal: what a caller hears depends on whether it named the parent.
    open spec fn meets(names_parent: bool, end: End<B, D, F>) -> bool {
        match end {
            Ok(Heard::Ended { end, birth, unread }) => ended(end) && match birth {
                Some(birth) => born(birth) && !unread,
                None => unread || (unborn() && (names_parent ==> of_parent())),
            },
            Ok(Heard::Spent) => spent() && unended() && (names_parent ==> of_parent()),
            Ok(Heard::Born(birth)) => born(birth) && unended() && (names_parent ==> cut_held()),
            Ok(Heard::Unsettled) => names_parent && unborn() && unended() && traced(),
            Ok(Heard::Unborn) => unborn() && unended() && unspent() && (names_parent ==> untraced()),
            Err(_) => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act, Told<B, D, F>, End<B, D, F>, ReplayRun<B, D, F>>(out, names_parent),
        out == ask::<B, D, F>(Act::ReadBirth, names_parent, Stage::Birth),
))]
pub fn begin<B, D, F>(names_parent: bool) -> Turn<B, D, F> {
    Next::Ask(Act::ReadBirth, ReplayRun { names_parent, stage: Stage::Birth })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<B, D, F> ReplayRun<B, D, F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act, Told<B, D, F>, End<B, D, F>, ReplayRun<B, D, F>>(out, self.names_parent),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::Birth, Told::Birth(Some(birth))) =>
                    out == ask::<B, D, F>(Act::ReadEnd, self.names_parent, Stage::End(Seen::Birth(birth))),
                (Stage::Birth, Told::Birth(None)) =>
                    out == ask::<B, D, F>(Act::ReadEnd, self.names_parent, Stage::End(Seen::Nothing)),
                (Stage::Birth, Told::Unread(why)) =>
                    out == ask::<B, D, F>(Act::ReadEnd, self.names_parent, Stage::End(Seen::Unread(why))),
                (Stage::End(Seen::Birth(birth)), Told::End(Some(end))) =>
                    out == ends::<B, D, F>(Ok(Heard::Ended { end, birth: Some(birth), unread: false })),
                (Stage::End(Seen::Unread(_)), Told::End(Some(end))) =>
                    out == ends::<B, D, F>(Ok(Heard::Ended { end, birth: None, unread: true })),
                (Stage::End(Seen::Nothing), Told::End(Some(end))) => if self.names_parent {
                    out == ask::<B, D, F>(Act::JudgeOrigin, true, Stage::OriginOfEnd(end))
                } else {
                    out == ends::<B, D, F>(Ok(Heard::Ended { end, birth: None, unread: false }))
                },
                (Stage::End(Seen::Birth(birth)), Told::End(None)) => if self.names_parent {
                    out == ask::<B, D, F>(Act::JudgeCut, true, Stage::Cut(birth))
                } else {
                    out == ends::<B, D, F>(Ok(Heard::Born(birth)))
                },
                (Stage::End(seen), Told::End(None)) =>
                    out == ask::<B, D, F>(Act::ReadSpent, self.names_parent, Stage::Spent(seen)),
                (Stage::OriginOfEnd(end), Told::OfParent) =>
                    out == ends::<B, D, F>(Ok(Heard::Ended { end, birth: None, unread: false })),
                (Stage::Spent(_), Told::Spent(true)) => if self.names_parent {
                    out == ask::<B, D, F>(Act::JudgeOrigin, true, Stage::OriginOfSpent)
                } else {
                    out == ends::<B, D, F>(Ok(Heard::Spent))
                },
                (Stage::Spent(Seen::Unread(why)), Told::Spent(false)) => out == ends::<B, D, F>(Err(Unheard::Failed(why))),
                (Stage::Spent(Seen::Nothing), Told::Spent(false)) => if self.names_parent {
                    out == ask::<B, D, F>(Act::ReadTraces, true, Stage::Traces)
                } else {
                    out == ends::<B, D, F>(Ok(Heard::Unborn))
                },
                (Stage::OriginOfSpent, Told::OfParent) => out == ends::<B, D, F>(Ok(Heard::Spent)),
                (Stage::Cut(birth), Told::CutHeld) => out == ends::<B, D, F>(Ok(Heard::Born(birth))),
                (Stage::Traces, Told::Traces(true)) => out == ends::<B, D, F>(Ok(Heard::Unsettled)),
                (Stage::Traces, Told::Traces(false)) => out == ends::<B, D, F>(Ok(Heard::Unborn)),
                (_, Told::Failed(why)) => out == ends::<B, D, F>(Err(Unheard::Failed(why))),
                _ => out == ends::<B, D, F>(Err(Unheard::Odd)),
            },
    ))]
    pub fn on(self, told: Told<B, D, F>) -> Turn<B, D, F> {
        let names_parent = self.names_parent;
        match (self.stage, told) {
            (Stage::Birth, Told::Birth(birth)) => {
                let seen = match birth {
                    Some(birth) => Seen::Birth(birth),
                    None => Seen::Nothing,
                };
                Next::Ask(Act::ReadEnd, ReplayRun { names_parent, stage: Stage::End(seen) })
            }
            (Stage::Birth, Told::Unread(why)) =>
                Next::Ask(Act::ReadEnd, ReplayRun { names_parent, stage: Stage::End(Seen::Unread(why)) }),
            (Stage::End(seen), Told::End(Some(end))) => match seen {
                Seen::Birth(birth) => Next::Done(Ok(Heard::Ended { end, birth: Some(birth), unread: false })),
                Seen::Unread(_) => Next::Done(Ok(Heard::Ended { end, birth: None, unread: true })),
                Seen::Nothing => {
                    if names_parent {
                        Next::Ask(Act::JudgeOrigin, ReplayRun { names_parent, stage: Stage::OriginOfEnd(end) })
                    } else {
                        Next::Done(Ok(Heard::Ended { end, birth: None, unread: false }))
                    }
                }
            },
            (Stage::End(seen), Told::End(None)) => match seen {
                Seen::Birth(birth) => {
                    if names_parent {
                        Next::Ask(Act::JudgeCut, ReplayRun { names_parent, stage: Stage::Cut(birth) })
                    } else {
                        Next::Done(Ok(Heard::Born(birth)))
                    }
                }
                seen => Next::Ask(Act::ReadSpent, ReplayRun { names_parent, stage: Stage::Spent(seen) }),
            },
            (Stage::OriginOfEnd(end), Told::OfParent) => Next::Done(Ok(Heard::Ended { end, birth: None, unread: false })),
            (Stage::Spent(_), Told::Spent(true)) => {
                if names_parent {
                    Next::Ask(Act::JudgeOrigin, ReplayRun { names_parent, stage: Stage::OriginOfSpent })
                } else {
                    Next::Done(Ok(Heard::Spent))
                }
            }
            (Stage::Spent(Seen::Unread(why)), Told::Spent(false)) => Next::Done(Err(Unheard::Failed(why))),
            (Stage::Spent(Seen::Nothing), Told::Spent(false)) => {
                if names_parent {
                    Next::Ask(Act::ReadTraces, ReplayRun { names_parent, stage: Stage::Traces })
                } else {
                    Next::Done(Ok(Heard::Unborn))
                }
            }
            (Stage::OriginOfSpent, Told::OfParent) => Next::Done(Ok(Heard::Spent)),
            (Stage::Cut(birth), Told::CutHeld) => Next::Done(Ok(Heard::Born(birth))),
            (Stage::Traces, Told::Traces(true)) => Next::Done(Ok(Heard::Unsettled)),
            (Stage::Traces, Told::Traces(false)) => Next::Done(Ok(Heard::Unborn)),
            (_, Told::Failed(why)) => Next::Done(Err(Unheard::Failed(why))),
            (_, _) => Next::Done(Err(Unheard::Odd)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<B, D, F> Plan<Act, Told<B, D, F>, End<B, D, F>> for ReplayRun<B, D, F> {
    fn step(self, answer: Told<B, D, F>) -> Turn<B, D, F> {
        self.on(answer)
    }
}
