//! The acts of a wake, without their I/O.
//!
//! A wake keeps the writer that this node holds, or seats one over the head that it read. It reads the head and then its
//! standing before each seal, and it reads both again after another seal moved the head. A writer that it seated serves only
//! once the seat is reported. One whose report failed is released before the wake answers.
//! `verification/verus/wake_run` mounts this file. `wake_step` and `tenure` decide what a head and a refusal allow.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act of a wake. `H` is a head as it was read, `S` its standing, `T` a seat that landed, `R` the report of a writer that
/// equivocated and `W` a wait.
pub enum Act<H, S, T, R, W> {
    /// Release a writer whose tenure the head left, and say whether this node still holds one.
    Keep,
    /// Finish the Resume that the head has pending.
    Resume,
    /// End the restore that another caller left on the head.
    Restore,
    /// Read the head, and whether this wake may seal over it.
    Look,
    /// Read the standing.
    Admit,
    /// Seat this node's writer over `head`, whose standing is `standing`. The wake can still wait `waits` times.
    Seat { head: H, standing: S, waits: usize },
    Wait(W),
    Quarantine(R),
    /// Report the seat.
    Report(T),
    /// Release the writer that was seated.
    Release,
    /// Finish what earlier tenures of this node left.
    Tidy,
}

pub enum Looked<H, O> {
    /// The head allows no seat here, and `O` says where the request goes.
    Answer(O),
    Missing { under_way: bool },
    Open(H),
}

/// What came of an act. `F` says why one failed.
pub enum Told<H, S, T, R, W, O, F> {
    Kept { resuming: bool },
    Vacant,
    /// The Resume is complete. `kept`: this node holds a writer now.
    Resumed { kept: bool },
    Restored,
    Head(Looked<H, O>),
    Standing { standing: S, resuming: bool },
    Seated(T),
    Equivocated(R),
    /// Another seal moved the head.
    Moved(F),
    /// The seal was refused, and the head may allow another one.
    Again,
    /// The keepers still hear an earlier writer of this node.
    Wait(W, F),
    /// The seal was refused because another node's writer lives.
    Answer(O),
    Waited,
    Quarantined,
    Reported,
    Released,
    Tidied,
    /// The act failed, and nothing says that it did not land.
    Failed(F),
}

pub enum End<O> {
    /// This node holds the writer.
    Writing,
    Gone,
    Answer(O),
}

pub enum Unfinished<F> {
    /// The head is missing, and its birth is under way.
    UnderWay,
    /// The head moved under each attempt.
    Contended,
    Quarantined,
    /// The seat could not be reported, and its writer is released.
    Unreported(F),
    /// The answer belongs to another act.
    Unsettled,
    Failed(F),
}

pub enum Stage<F> {
    Keeping,
    /// Finishes a Resume with the writer that this node holds.
    Finishing,
    Restoring,
    Looking,
    Admitting,
    /// Finishes a Resume that stands on the head.
    Resuming,
    Seating,
    Waiting,
    Quarantining,
    Reporting,
    Releasing(F),
    Tidying,
}

pub struct WakeRun<H, F> {
    /// The seat goes over the head that its last writer handed off, and over no other.
    pub handed: bool,
    /// How often the wake may still read the head, this time included.
    pub left: usize,
    /// How often it may still wait for an earlier writer of this node.
    pub waits: usize,
    /// The head that was read, until the seat takes it.
    pub head: Option<H>,
    pub stage: Stage<F>,
}

pub type Turn<H, S, T, R, W, O, F> = Next<Act<H, S, T, R, W>, WakeRun<H, F>, Result<End<O>, Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the database at hand. They have no definition, so whatever is proved holds for every history.

/// This node holds a writer whose seat is reported.
pub uninterp spec fn here() -> bool;
/// The head was read as `head`, and the basis of this wake allows a seat over it.
pub uninterp spec fn reached<H>(head: H) -> bool;
/// The head had `standing`, and no Resume was pending in it.
pub uninterp spec fn admitted<S>(standing: S) -> bool;
/// The seal of `seat` landed.
pub uninterp spec fn seated<T>(seat: T) -> bool;
/// The writer that this wake seated is released.
pub uninterp spec fn released() -> bool;
/// The incident that `report` tells is on record.
pub uninterp spec fn marked<R>(report: R) -> bool;
/// The database has no head, and none is under way.
pub uninterp spec fn gone() -> bool;

pub open spec fn answered<H, S, T, R, W, O, F>(act: Act<H, S, T, R, W>, told: Told<H, S, T, R, W, O, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Keep, Told::Kept { .. }) => here(),
        (Act::Keep, Told::Vacant) => true,
        (Act::Resume, Told::Resumed { kept }) => kept ==> here(),
        (Act::Resume, Told::Moved(_)) => true,
        (Act::Restore, Told::Restored) => true,
        (Act::Look, Told::Head(looked)) => match looked {
            Looked::Open(head) => reached(head),
            Looked::Missing { under_way } => !under_way ==> gone(),
            Looked::Answer(_) => true,
        },
        (Act::Admit, Told::Standing { standing, resuming }) => !resuming ==> admitted(standing),
        (Act::Seat { .. }, Told::Seated(seat)) => seated(seat),
        (Act::Seat { .. }, Told::Equivocated(_) | Told::Moved(_) | Told::Again | Told::Wait(..) | Told::Answer(_)) => true,
        (Act::Wait(_), Told::Waited) => true,
        (Act::Quarantine(report), Told::Quarantined) => marked(report),
        (Act::Report(_), Told::Reported) => here(),
        (Act::Release, Told::Released) => released(),
        (Act::Tidy, Told::Tidied) => true,
        _ => false,
    }
}

pub open spec fn ends<H, S, T, R, W, O, F>(end: Result<End<O>, Unfinished<F>>) -> Turn<H, S, T, R, W, O, F> { Next::Done(end) }

/// Where a wake goes that reads the head once more.
pub open spec fn reads<H, S, T, R, W, O, F>(handed: bool, left: usize, waits: usize) -> Turn<H, S, T, R, W, O, F> {
    if left == 0 {
        ends(Err(Unfinished::Contended))
    } else {
        Next::Ask(Act::Look, WakeRun { handed, left, waits, head: None, stage: Stage::Looking })
    }
}

impl<H, F> WakeRun<H, F> {
    pub open spec fn goes<S, T, R, W, O>(self, act: Act<H, S, T, R, W>, stage: Stage<F>) -> Turn<H, S, T, R, W, O, F> {
        Next::Ask(act, WakeRun { handed: self.handed, left: self.left, waits: self.waits, head: None, stage })
    }

    /// Where a wake goes whose head moved.
    pub open spec fn retries<S, T, R, W, O>(self) -> Turn<H, S, T, R, W, O, F> {
        reads(self.handed, if self.left == 0 { 0 } else { (self.left - 1) as usize }, self.waits)
    }

    pub open spec fn follows<S, T, R, W, O>(self, told: Told<H, S, T, R, W, O, F>) -> Turn<H, S, T, R, W, O, F> {
        match (self.stage, told) {
            (Stage::Reporting, Told::Failed(why)) => self.goes(Act::Release, Stage::Releasing(why)),
            (_, Told::Failed(why)) => ends(Err(Unfinished::Failed(why))),
            (Stage::Keeping, Told::Kept { resuming }) =>
                if resuming { self.goes(Act::Resume, Stage::Finishing) } else { ends(Ok(End::Writing)) },
            (Stage::Keeping, Told::Vacant) => if self.handed {
                reads(self.handed, self.left, self.waits)
            } else {
                self.goes(Act::Restore, Stage::Restoring)
            },
            (Stage::Finishing, Told::Resumed { .. }) => ends(Ok(End::Writing)),
            (Stage::Finishing, Told::Moved(why)) => ends(Err(Unfinished::Failed(why))),
            (Stage::Restoring, Told::Restored) => reads(self.handed, self.left, self.waits),
            (Stage::Looking, Told::Head(looked)) => match looked {
                Looked::Answer(answer) => ends(Ok(End::Answer(answer))),
                Looked::Missing { under_way } => ends(if under_way { Err(Unfinished::UnderWay) } else { Ok(End::Gone) }),
                Looked::Open(head) => Next::Ask(Act::Admit, WakeRun {
                    handed: self.handed, left: self.left, waits: self.waits, head: Some(head), stage: Stage::Admitting,
                }),
            },
            (Stage::Admitting, Told::Standing { standing, resuming }) => match self.head {
                Some(head) => if resuming {
                    self.goes(Act::Resume, Stage::Resuming)
                } else {
                    self.goes(Act::Seat { head, standing, waits: self.waits }, Stage::Seating)
                },
                None => ends(Err(Unfinished::Unsettled)),
            },
            (Stage::Resuming, Told::Resumed { kept }) => if kept { ends(Ok(End::Writing)) } else { self.retries() },
            (Stage::Resuming, Told::Moved(_)) => self.retries(),
            (Stage::Seating, Told::Seated(seat)) => self.goes(Act::Report(seat), Stage::Reporting),
            (Stage::Seating, Told::Equivocated(report)) => self.goes(Act::Quarantine(report), Stage::Quarantining),
            (Stage::Seating, Told::Moved(why)) =>
                if self.handed { ends(Err(Unfinished::Failed(why))) } else { self.retries() },
            (Stage::Seating, Told::Again) => self.retries(),
            (Stage::Seating, Told::Wait(wait, why)) => if self.waits == 0 {
                ends(Err(Unfinished::Failed(why)))
            } else {
                Next::Ask(Act::Wait(wait), WakeRun {
                    handed: self.handed, left: self.left, waits: (self.waits - 1) as usize, head: None, stage: Stage::Waiting,
                })
            },
            (Stage::Seating, Told::Answer(answer)) => ends(Ok(End::Answer(answer))),
            (Stage::Waiting, Told::Waited) => reads(self.handed, self.left, self.waits),
            (Stage::Quarantining, Told::Quarantined) => ends(Err(Unfinished::Quarantined)),
            (Stage::Reporting, Told::Reported) => self.goes(Act::Tidy, Stage::Tidying),
            (Stage::Releasing(why), Told::Released) => ends(Err(Unfinished::Unreported(why))),
            (Stage::Tidying, Told::Tidied) => ends(Ok(End::Writing)),
            _ => ends(Err(Unfinished::Unsettled)),
        }
    }

    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<S, T, R, W>(self, act: Act<H, S, T, R, W>) -> bool {
        match (self.stage, act) {
            (Stage::Keeping, Act::Keep) => true,
            (Stage::Finishing, Act::Resume) => here(),
            (Stage::Restoring, Act::Restore) => true,
            (Stage::Looking, Act::Look) => true,
            (Stage::Admitting, Act::Admit) => self.head matches Some(head) && reached(head),
            (Stage::Resuming, Act::Resume) => true,
            (Stage::Seating, Act::Seat { head, standing, .. }) => reached(head) && admitted(standing),
            (Stage::Waiting, Act::Wait(_)) => true,
            (Stage::Quarantining, Act::Quarantine(_)) => true,
            (Stage::Reporting, Act::Report(seat)) => seated(seat),
            (Stage::Releasing(_), Act::Release) => true,
            (Stage::Tidying, Act::Tidy) => here(),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (self.left as nat + self.waits as nat, match self.stage {
            Stage::Keeping => 8,
            Stage::Restoring => 7,
            Stage::Waiting => 6,
            Stage::Looking => 5,
            Stage::Admitting => 4,
            Stage::Seating => 3,
            Stage::Reporting => 2,
            Stage::Releasing(_) | Stage::Tidying => 1,
            _ => 0,
        })
    }
}

impl<H, S, T, R, W, O, F> Law<Act<H, S, T, R, W>, Told<H, S, T, R, W, O, F>, Result<End<O>, Unfinished<F>>> for WakeRun<H, F> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<H, S, T, R, W>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<H, S, T, R, W>, answer: Told<H, S, T, R, W, O, F>) -> bool { answered(request, answer) }

    /// A caller hears that this node writes only over a writer whose seat is reported.
    open spec fn meets(goal: (), end: Result<End<O>, Unfinished<F>>) -> bool {
        match end {
            Ok(End::Writing) => here(),
            Ok(End::Gone) => gone(),
            Ok(End::Answer(_)) => true,
            Err(Unfinished::Quarantined) => exists|report: R| #[trigger] marked(report),
            Err(Unfinished::Unreported(_)) => released(),
            Err(_) => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Begins a wake that reads the head at most `left` times and waits at most `waits` times for an earlier writer of this node.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act<H, S, T, R, W>, Told<H, S, T, R, W, O, F>, Result<End<O>, Unfinished<F>>, WakeRun<H, F>>(out, ()),
        out == Next::<Act<H, S, T, R, W>, WakeRun<H, F>, Result<End<O>, Unfinished<F>>>::Ask(
            Act::Keep, WakeRun { handed, left, waits, head: None, stage: Stage::Keeping }),
))]
pub fn begin<H, S, T, R, W, O, F>(handed: bool, left: usize, waits: usize) -> Turn<H, S, T, R, W, O, F> {
    Next::Ask(Act::Keep, WakeRun { handed, left, waits, head: None, stage: Stage::Keeping })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == reads::<H, S, T, R, W, O, F>(handed, left, waits)))]
fn read<H, S, T, R, W, O, F>(handed: bool, left: usize, waits: usize) -> Turn<H, S, T, R, W, O, F> {
    if left == 0 { return Next::Done(Err(Unfinished::Contended)); }
    Next::Ask(Act::Look, WakeRun { handed, left, waits, head: None, stage: Stage::Looking })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => 
    ensures out == Next::<Act<H, S, T, R, W>, WakeRun<H, F>, Result<End<O>, Unfinished<F>>>::Ask(
        act, WakeRun { handed, left, waits, head: None, stage }),
))]
fn go<H, S, T, R, W, O, F>(
    handed: bool, left: usize, waits: usize, act: Act<H, S, T, R, W>, stage: Stage<F>,
) -> Turn<H, S, T, R, W, O, F> {
    Next::Ask(act, WakeRun { handed, left, waits, head: None, stage })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<H, F> WakeRun<H, F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<H, S, T, R, W>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<H, S, T, R, W>, Told<H, S, T, R, W, O, F>, Result<End<O>, Unfinished<F>>, WakeRun<H, F>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            out == self.follows(told),
    ))]
    pub fn on<S, T, R, W, O>(self, told: Told<H, S, T, R, W, O, F>) -> Turn<H, S, T, R, W, O, F> {
        let WakeRun { handed, left, waits, head, stage } = self;
        let after = if left == 0 { 0 } else { left - 1 };
        match (stage, told) {
            // No writer serves before its report.
            (Stage::Reporting, Told::Failed(why)) => go(handed, left, waits, Act::Release, Stage::Releasing(why)),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Keeping, Told::Kept { resuming }) => if resuming {
                go(handed, left, waits, Act::Resume, Stage::Finishing)
            } else {
                Next::Done(Ok(End::Writing))
            },
            // A handoff pins an Open head, which carries no restore.
            (Stage::Keeping, Told::Vacant) => if handed {
                read(handed, left, waits)
            } else {
                go(handed, left, waits, Act::Restore, Stage::Restoring)
            },
            (Stage::Finishing, Told::Resumed { .. }) => Next::Done(Ok(End::Writing)),
            (Stage::Finishing, Told::Moved(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Restoring, Told::Restored) => read(handed, left, waits),
            (Stage::Looking, Told::Head(looked)) => match looked {
                Looked::Answer(answer) => Next::Done(Ok(End::Answer(answer))),
                Looked::Missing { under_way } => Next::Done(if under_way { Err(Unfinished::UnderWay) } else { Ok(End::Gone) }),
                Looked::Open(head) =>
                    Next::Ask(Act::Admit, WakeRun { handed, left, waits, head: Some(head), stage: Stage::Admitting }),
            },
            (Stage::Admitting, Told::Standing { standing, resuming }) => match head {
                Some(head) => if resuming {
                    go(handed, left, waits, Act::Resume, Stage::Resuming)
                } else {
                    go(handed, left, waits, Act::Seat { head, standing, waits }, Stage::Seating)
                },
                None => Next::Done(Err(Unfinished::Unsettled)),
            },
            (Stage::Resuming, Told::Resumed { kept }) =>
                if kept { Next::Done(Ok(End::Writing)) } else { read(handed, after, waits) },
            // Another node finished it first.
            (Stage::Resuming, Told::Moved(_)) => read(handed, after, waits),
            (Stage::Seating, Told::Seated(seat)) => go(handed, left, waits, Act::Report(seat), Stage::Reporting),
            (Stage::Seating, Told::Equivocated(report)) =>
                go(handed, left, waits, Act::Quarantine(report), Stage::Quarantining),
            (Stage::Seating, Told::Moved(why)) => if handed {
                Next::Done(Err(Unfinished::Failed(why)))
            } else {
                read(handed, after, waits)
            },
            (Stage::Seating, Told::Again) => read(handed, after, waits),
            // This node's own segment, which no writer here holds, was heard a moment ago. A wait is not an attempt.
            (Stage::Seating, Told::Wait(wait, why)) => {
                if waits == 0 { return Next::Done(Err(Unfinished::Failed(why))); }
                go(handed, left, waits - 1, Act::Wait(wait), Stage::Waiting)
            }
            (Stage::Seating, Told::Answer(answer)) => Next::Done(Ok(End::Answer(answer))),
            (Stage::Waiting, Told::Waited) => read(handed, left, waits),
            (Stage::Quarantining, Told::Quarantined) => Next::Done(Err(Unfinished::Quarantined)),
            (Stage::Reporting, Told::Reported) => go(handed, left, waits, Act::Tidy, Stage::Tidying),
            (Stage::Releasing(why), Told::Released) => Next::Done(Err(Unfinished::Unreported(why))),
            (Stage::Tidying, Told::Tidied) => Next::Done(Ok(End::Writing)),
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<H, S, T, R, W, O, F> Plan<Act<H, S, T, R, W>, Told<H, S, T, R, W, O, F>, Result<End<O>, Unfinished<F>>> for WakeRun<H, F> {
    fn step(self, answer: Told<H, S, T, R, W, O, F>) -> Turn<H, S, T, R, W, O, F> {
        self.on(answer)
    }
}
