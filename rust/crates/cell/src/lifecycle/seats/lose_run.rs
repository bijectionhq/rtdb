//! The seal that ends a lost head, without its I/O.
//!
//! The case for the End is judged once: the evidence, the point that survived, and the successor that was born from exactly
//! that point. The segments are held before the End gives up the pool's route to them. If records of the segment before the
//! lost one go too, every one of its members is asked last, right before the seal. After an answered End the seat is given
//! back, the certificate of the End is checked, and the collection of the lost database is armed. That collection puts the
//! retention pins that ended with the lost database on record before it frees them, so nobody is told of the loss before it is armed. A
//! repeat finds the End and arms it. `verification/verus/lose_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act of the seal of a loss. `C` is the case for the End, `L` the End that stands, and `O` what the caller is told of it.
pub enum Act<C, L> {
    /// Judge the evidence over the head of version `over`, the point that survives there and the birth of the successor.
    Judge { over: u64 },
    /// Hold the segments of the lost database in this pool, so the pool can't retire before they are collected.
    Hold,
    /// Ask every member of the segment before the lost one again, and add to the case what is given up of it.
    Account { over: u64, case: C },
    /// Seal the End over the version `over`.
    Seal { over: u64, case: C },
    /// Give back the seat of the database.
    Release,
    /// Check the certificate that the End carries.
    Certify(L),
    /// Arm the collection of the lost database.
    Arm,
}

/// What came of an act. `F` says why one failed.
pub enum Told<C, L, O, F> {
    /// `gives_up`: the point that survives ends below the segment before the lost one.
    Judged { case: C, gives_up: bool },
    Held,
    Accounted(C),
    Landed(L),
    /// The End was answered with a refusal, so this call ended nothing.
    Refused(F),
    Released,
    Certified(O),
    Armed,
    /// The act failed, and nothing says that it did not land.
    Failed(F),
}

pub enum Unfinished<F> {
    /// The answer belongs to another act.
    Unsettled,
    Failed(F),
}

pub enum Stage<C, L, O, F> {
    Judging,
    Holding { case: C, gives_up: bool },
    Accounting,
    Sealing,
    Landed(L),
    Refused(F),
    Certifying,
    Arming { outcome: O },
}

/// The seal of a loss over the head of version `over`, that waits for the answer to one act.
pub struct LoseRun<C, L, O, F> {
    pub over: u64,
    pub stage: Stage<C, L, O, F>,
}

pub type Turn<C, L, O, F> = Next<Act<C, L>, LoseRun<C, L, O, F>, Result<O, Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the lost database. They have no definition, so whatever is proved holds for every history.

/// The evidence covers the hot segment of the head at `over`, and the successor was born from the point that `case` names.
pub uninterp spec fn fits<C>(over: u64, case: C) -> bool;
/// `case` gives up nothing of the segment before the lost one, or its members were asked again and none of them holds it.
pub uninterp spec fn accounted<C>(case: C) -> bool;
/// The segments of the lost database are held in this pool.
pub uninterp spec fn held() -> bool;
/// `ended` is the End that this call's order selects.
pub uninterp spec fn landed<L>(ended: L) -> bool;
/// This node holds no seat of the database.
pub uninterp spec fn let_go() -> bool;
/// The End that `outcome` tells carries a certificate of the segment, the version and the names that were judged.
pub uninterp spec fn certified<O>(outcome: O) -> bool;
/// The collection of the lost database is due, and it is what puts the legal holds on record before it frees them.
pub uninterp spec fn armed() -> bool;

pub open spec fn answered<C, L, O, F>(act: Act<C, L>, told: Told<C, L, O, F>) -> bool {
    match (act, told) {
        (Act::Judge { over }, Told::Judged { case, gives_up }) => fits(over, case) && (!gives_up ==> accounted(case)),
        (Act::Hold, Told::Held) => held(),
        (Act::Account { over, .. }, Told::Accounted(case)) => fits(over, case) && accounted(case),
        (Act::Seal { .. }, Told::Landed(ended)) => landed(ended),
        (Act::Seal { .. }, Told::Refused(_)) => true,
        (Act::Release, Told::Released) => let_go(),
        (Act::Certify(_), Told::Certified(outcome)) => certified(outcome),
        (Act::Arm, Told::Armed) => armed(),
        (_, Told::Failed(_)) => true,
        _ => false,
    }
}

pub open spec fn next<C, L, O, F>(act: Act<C, L>, over: u64, stage: Stage<C, L, O, F>) -> Turn<C, L, O, F> {
    Next::Ask(act, LoseRun { over, stage })
}

pub open spec fn fails<C, L, O, F>(why: Unfinished<F>) -> Turn<C, L, O, F> { Next::Done(Err(why)) }

impl<C, L, O, F> LoseRun<C, L, O, F> {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks(self, act: Act<C, L>) -> bool {
        match (self.stage, act) {
            (Stage::Judging, Act::Judge { over }) => over == self.over,
            (Stage::Holding { case, gives_up }, Act::Hold) => fits(self.over, case) && (!gives_up ==> accounted(case)),
            (Stage::Accounting, Act::Account { over, case }) => over == self.over && fits(over, case) && held(),
            (Stage::Sealing, Act::Seal { over, case }) => over == self.over && fits(over, case) && held() && accounted(case),
            (Stage::Landed(ended), Act::Release) => landed(ended),
            (Stage::Refused(_), Act::Release) => true,
            (Stage::Certifying, Act::Certify(ended)) => landed(ended) && let_go(),
            (Stage::Arming { outcome }, Act::Arm) => certified(outcome) && let_go(),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Judging => 6,
            Stage::Holding { .. } => 5,
            Stage::Accounting => 4,
            Stage::Sealing => 3,
            Stage::Landed(_) | Stage::Refused(_) => 2,
            Stage::Certifying => 1,
            Stage::Arming { .. } => 0,
        })
    }
}

impl<C, L, O, F> Law<Act<C, L>, Told<C, L, O, F>, Result<O, Unfinished<F>>> for LoseRun<C, L, O, F> {
    type Goal = u64;

    open spec fn goal(&self) -> u64 { self.over }

    open spec fn awaits(&self, request: Act<C, L>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<C, L>, answer: Told<C, L, O, F>) -> bool { answered(request, answer) }

    /// The caller is told a loss only once its End is certified, its seat is given back and its collection is armed.
    open spec fn meets(goal: u64, end: Result<O, Unfinished<F>>) -> bool {
        match end {
            Ok(outcome) => certified(outcome) && let_go() && armed(),
            Err(_) => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Seals the loss over the head of version `over`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act<C, L>, Told<C, L, O, F>, Result<O, Unfinished<F>>, LoseRun<C, L, O, F>>(out, over),
        out == next::<C, L, O, F>(Act::Judge { over }, over, Stage::Judging),
))]
pub fn begin<C, L, O, F>(over: u64) -> Turn<C, L, O, F> {
    Next::Ask(Act::Judge { over }, LoseRun { over, stage: Stage::Judging })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<C, L, O, F> LoseRun<C, L, O, F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<C, L>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<C, L>, Told<C, L, O, F>, Result<O, Unfinished<F>>, LoseRun<C, L, O, F>>(out, self.over),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                // Nobody knows whether the End landed, so the seat stays and nothing is armed. The caller reads the head.
                (_, Told::Failed(why)) => out == fails::<C, L, O, F>(Unfinished::Failed(why)),
                (Stage::Judging, Told::Judged { case, gives_up }) =>
                    out == next::<C, L, O, F>(Act::Hold, self.over, Stage::Holding { case, gives_up }),
                (Stage::Holding { case, gives_up }, Told::Held) => out == if gives_up {
                    next::<C, L, O, F>(Act::Account { over: self.over, case }, self.over, Stage::Accounting)
                } else {
                    next::<C, L, O, F>(Act::Seal { over: self.over, case }, self.over, Stage::Sealing)
                },
                (Stage::Accounting, Told::Accounted(case)) =>
                    out == next::<C, L, O, F>(Act::Seal { over: self.over, case }, self.over, Stage::Sealing),
                (Stage::Sealing, Told::Landed(ended)) =>
                    out == next::<C, L, O, F>(Act::Release, self.over, Stage::Landed(ended)),
                (Stage::Sealing, Told::Refused(why)) => out == next::<C, L, O, F>(Act::Release, self.over, Stage::Refused(why)),
                (Stage::Landed(ended), Told::Released) =>
                    out == next::<C, L, O, F>(Act::Certify(ended), self.over, Stage::Certifying),
                (Stage::Refused(why), Told::Released) => out == fails::<C, L, O, F>(Unfinished::Failed(why)),
                (Stage::Certifying, Told::Certified(outcome)) =>
                    out == next::<C, L, O, F>(Act::Arm, self.over, Stage::Arming { outcome }),
                (Stage::Arming { outcome }, Told::Armed) =>
                    out == Next::<Act<C, L>, LoseRun<C, L, O, F>, Result<O, Unfinished<F>>>::Done(Ok(outcome)),
                _ => out == fails::<C, L, O, F>(Unfinished::Unsettled),
            },
    ))]
    pub fn on(self, told: Told<C, L, O, F>) -> Turn<C, L, O, F> {
        let LoseRun { over, stage } = self;
        match (stage, told) {
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Judging, Told::Judged { case, gives_up }) =>
                Next::Ask(Act::Hold, LoseRun { over, stage: Stage::Holding { case, gives_up } }),
            (Stage::Holding { case, gives_up }, Told::Held) => if gives_up {
                Next::Ask(Act::Account { over, case }, LoseRun { over, stage: Stage::Accounting })
            } else {
                Next::Ask(Act::Seal { over, case }, LoseRun { over, stage: Stage::Sealing })
            },
            (Stage::Accounting, Told::Accounted(case)) =>
                Next::Ask(Act::Seal { over, case }, LoseRun { over, stage: Stage::Sealing }),
            (Stage::Sealing, Told::Landed(ended)) => Next::Ask(Act::Release, LoseRun { over, stage: Stage::Landed(ended) }),
            (Stage::Sealing, Told::Refused(why)) => Next::Ask(Act::Release, LoseRun { over, stage: Stage::Refused(why) }),
            (Stage::Landed(ended), Told::Released) =>
                Next::Ask(Act::Certify(ended), LoseRun { over, stage: Stage::Certifying }),
            (Stage::Refused(why), Told::Released) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Certifying, Told::Certified(outcome)) =>
                Next::Ask(Act::Arm, LoseRun { over, stage: Stage::Arming { outcome } }),
            (Stage::Arming { outcome }, Told::Armed) => Next::Done(Ok(outcome)),
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<C, L, O, F> Plan<Act<C, L>, Told<C, L, O, F>, Result<O, Unfinished<F>>> for LoseRun<C, L, O, F> {
    fn step(self, answer: Told<C, L, O, F>) -> Turn<C, L, O, F> {
        self.on(answer)
    }
}
