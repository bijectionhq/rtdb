//! What a replay of a fork hears of its child, without the I/O of the reads.
//!
//! The child's signed birth is read before its end, and its end before anything that speaks of the id. So a child that was
//! born and ended meanwhile is told as ended and never as spent, and "spent" is told only where no birth was read. `verification/verus/replay_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(all(verus_keep_ghost, cell_model))]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

pub enum Act {
    ReadBirth,
    ReadEnd,
    ReadSpent,
}

/// What came of an act. `B` is a signed birth, `D` an end, and `F` says why an act failed.
pub enum Told<B, D, F> {
    Birth(Option<B>),
    /// The birth could not be read. That says nothing of whether there is one.
    Unread(F),
    End(Option<D>),
    Spent(bool),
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
    /// Nothing tells of a birth.
    Unborn,
}

pub enum Unheard<F> {
    Failed(F),
    /// The answer belongs to another act.
    Odd,
}

pub enum Stage<B, F> {
    Birth,
    End(Seen<B, F>),
    Spent(Seen<B, F>),
}

/// A replay that waits for the answer to one act.
pub struct ReplayRun<B, F> {
    pub stage: Stage<B, F>,
}

pub type End<B, D, F> = Result<Heard<B, D>, Unheard<F>>;
pub type Turn<B, D, F> = Next<Act, ReplayRun<B, F>, End<B, D, F>>;

#[cfg(all(verus_keep_ghost, cell_model))]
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
/// The id is spent.
pub uninterp spec fn spent() -> bool;
/// The id was not spent when that was read.
pub uninterp spec fn unspent() -> bool;
pub open spec fn answered<B, D, F>(act: Act, told: Told<B, D, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::ReadBirth, Told::Birth(Some(birth))) => born(birth),
        (Act::ReadBirth, Told::Birth(None)) => unborn(),
        (Act::ReadBirth, Told::Unread(_)) => true,
        (Act::ReadEnd, Told::End(Some(end))) => ended(end),
        (Act::ReadEnd, Told::End(None)) => unended(),
        (Act::ReadSpent, Told::Spent(is)) => if is { spent() } else { unspent() },
        _ => false,
    }
}

pub open spec fn ask<B, D, F>(act: Act, stage: Stage<B, F>) -> Turn<B, D, F> {
    Next::Ask(act, ReplayRun { stage })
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

impl<B, F> ReplayRun<B, F> {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks(self, act: Act) -> bool {
        match (self.stage, act) {
            (Stage::Birth, Act::ReadBirth) => true,
            (Stage::End(seen), Act::ReadEnd) => seen.holds(),
            (Stage::Spent(seen), Act::ReadSpent) => seen.holds() && unended() && !(seen is Birth),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Birth => 3,
            Stage::End(_) => 2,
            Stage::Spent(_) => 1,
        })
    }
}

impl<B, D, F> Law<Act, Told<B, D, F>, End<B, D, F>> for ReplayRun<B, F> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act) -> bool { self.asks(request) }

    open spec fn answers(request: Act, answer: Told<B, D, F>) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: End<B, D, F>) -> bool {
        match end {
            Ok(Heard::Ended { end, birth, unread }) => ended(end) && match birth {
                Some(birth) => born(birth) && !unread,
                None => unread || (unborn()),
            },
            Ok(Heard::Spent) => spent() && unended(),
            Ok(Heard::Born(birth)) => born(birth) && unended(),
            Ok(Heard::Unborn) => unborn() && unended() && unspent(),
            Err(_) => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
    ensures
        leads::<Act, Told<B, D, F>, End<B, D, F>, ReplayRun<B, F>>(out, ()),
        out == ask::<B, D, F>(Act::ReadBirth, Stage::Birth),
))]
pub fn begin<B, D, F>() -> Turn<B, D, F> {
    Next::Ask(Act::ReadBirth, ReplayRun { stage: Stage::Birth })
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<B, F> ReplayRun<B, F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, cell_model), verus_spec(out =>
        ensures
            forall|act: Act| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act, Told<B, D, F>, End<B, D, F>, ReplayRun<B, F>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (Stage::Birth, Told::Birth(Some(birth))) =>
                    out == ask::<B, D, F>(Act::ReadEnd, Stage::End(Seen::Birth(birth))),
                (Stage::Birth, Told::Birth(None)) =>
                    out == ask::<B, D, F>(Act::ReadEnd, Stage::End(Seen::Nothing)),
                (Stage::Birth, Told::Unread(why)) =>
                    out == ask::<B, D, F>(Act::ReadEnd, Stage::End(Seen::Unread(why))),
                (Stage::End(Seen::Birth(birth)), Told::End(Some(end))) =>
                    out == ends::<B, D, F>(Ok(Heard::Ended { end, birth: Some(birth), unread: false })),
                (Stage::End(Seen::Unread(_)), Told::End(Some(end))) =>
                    out == ends::<B, D, F>(Ok(Heard::Ended { end, birth: None, unread: true })),
                (Stage::End(Seen::Nothing), Told::End(Some(end))) => out == ends::<B, D, F>(Ok(Heard::Ended { end, birth: None, unread: false })),
                (Stage::End(Seen::Birth(birth)), Told::End(None)) => out == ends::<B, D, F>(Ok(Heard::Born(birth))),
                (Stage::End(seen), Told::End(None)) =>
                    out == ask::<B, D, F>(Act::ReadSpent, Stage::Spent(seen)),
                (Stage::Spent(_), Told::Spent(true)) => out == ends::<B, D, F>(Ok(Heard::Spent)),
                (Stage::Spent(Seen::Unread(why)), Told::Spent(false)) => out == ends::<B, D, F>(Err(Unheard::Failed(why))),
                (Stage::Spent(Seen::Nothing), Told::Spent(false)) => out == ends::<B, D, F>(Ok(Heard::Unborn)),
                (_, Told::Failed(why)) => out == ends::<B, D, F>(Err(Unheard::Failed(why))),
                _ => out == ends::<B, D, F>(Err(Unheard::Odd)),
            },
    ))]
    pub fn on<D>(self, told: Told<B, D, F>) -> Turn<B, D, F> {
        match (self.stage, told) {
            (Stage::Birth, Told::Birth(birth)) => {
                let seen = match birth {
                    Some(birth) => Seen::Birth(birth),
                    None => Seen::Nothing,
                };
                Next::Ask(Act::ReadEnd, ReplayRun { stage: Stage::End(seen) })
            }
            (Stage::Birth, Told::Unread(why)) =>
                Next::Ask(Act::ReadEnd, ReplayRun { stage: Stage::End(Seen::Unread(why)) }),
            (Stage::End(seen), Told::End(Some(end))) => match seen {
                Seen::Birth(birth) => Next::Done(Ok(Heard::Ended { end, birth: Some(birth), unread: false })),
                Seen::Unread(_) => Next::Done(Ok(Heard::Ended { end, birth: None, unread: true })),
                Seen::Nothing => {
                    Next::Done(Ok(Heard::Ended { end, birth: None, unread: false }))
                }
            },
            (Stage::End(seen), Told::End(None)) => match seen {
                Seen::Birth(birth) => {
                    Next::Done(Ok(Heard::Born(birth)))
                }
                seen => Next::Ask(Act::ReadSpent, ReplayRun { stage: Stage::Spent(seen) }),
            },
            (Stage::Spent(_), Told::Spent(true)) => {
                Next::Done(Ok(Heard::Spent))
            }
            (Stage::Spent(Seen::Unread(why)), Told::Spent(false)) => Next::Done(Err(Unheard::Failed(why))),
            (Stage::Spent(Seen::Nothing), Told::Spent(false)) => {
                Next::Done(Ok(Heard::Unborn))
            }
            (_, Told::Failed(why)) => Next::Done(Err(Unheard::Failed(why))),
            (_, _) => Next::Done(Err(Unheard::Odd)),
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl<B, D, F> Law<Act, Told<B, D, F>, End<B, D, F>> for ReplayRun<B, F> {}

#[cfg(all(verus_keep_ghost, not(cell_model)))]
#[verifier::external]
mod external_law {
    use super::{Act, End, Law, ReplayRun, Told};
    use vstd::prelude::*;
    verus! {
        #[verifier::external]
        impl<B, D, F> Law<Act, Told<B, D, F>, End<B, D, F>> for ReplayRun<B, F> {
            type Goal = ();
            open spec fn goal(&self) -> () { () }
            open spec fn awaits(&self, _request: Act) -> bool { false }
            open spec fn answers(_request: Act, _answer: Told<B, D, F>) -> bool { false }
            open spec fn meets(_goal: (), _end: End<B, D, F>) -> bool { false }
            open spec fn left(&self) -> (nat, nat) { (0, 0) }
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, cell_model), verus_verify)]
impl<B, D, F> Plan<Act, Told<B, D, F>, End<B, D, F>> for ReplayRun<B, F> {
    fn step(self, answer: Told<B, D, F>) -> Turn<B, D, F> {
        self.on(answer)
    }
}
