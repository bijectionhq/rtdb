//! The acts of a Resume, without their I/O.
//!
//! A Resume writes the head three times: it selects, seats and completes, at three versions in a row. The run names the next
//! write only on what the head was read to hold or on what the write before it answered. A write that failed can still have
//! landed. No other write follows it, and the next caller goes on from the head that stands.
//! `verification/verus/resume_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

use super::pending_resume::{Left, left};

/// What the head holds when the run begins.
#[derive(Clone, Copy)]
pub enum Found {
    /// The parked suspension that this Resume lifts. Nothing is selected.
    Suspended,
    /// The selection of this Resume, in the head of `version` with the writer epoch `writer_epoch`.
    Selected { version: u64, writer_epoch: u64 },
}

/// One act of a Resume. `R` is the report of a writer that equivocated.
pub enum Act<R> {
    /// Write the selection over the parked head of version `over`.
    Select { over: u64 },
    /// Look whether a writer is seated in the head of `version`, whose writer epoch is `writer_epoch`.
    Place { version: u64, writer_epoch: u64 },
    /// Seat the successor of `epoch` over the selection in the head of version `over`.
    Seat { over: u64, epoch: u64 },
    /// Complete the Resume over the seat of `epoch`. The completion takes the version `at`.
    Complete { over: u64, epoch: u64, at: u64 },
    Quarantine(R),
    /// Read whether the head shows this order as completed.
    Look,
}

/// What came of an act. `F` says why one failed, and `C` is the completion as the head records it.
pub enum Told<R, F, C> {
    Placed { hot: bool },
    Landed { version: u64, writer_epoch: u64 },
    Completed { version: u64, writer_epoch: u64, record: C },
    Equivocated(R),
    Quarantined,
    Seen(Option<C>),
    /// A write was refused or never sent. It did nothing and never will.
    NotDone(F),
    /// The act failed. Nothing says that it did not land.
    Failed(F),
}

pub enum Unfinished<F> {
    /// The head is not the one that this Resume wrote, or an answer belongs to another act.
    Unsettled,
    Quarantined,
    /// The head has no version left.
    Exhausted,
    /// The last write did nothing, and every write before it was answered.
    NotDone(F),
    /// Nothing says whether the last act landed.
    Failed(F),
}

/// The Resume that a run is for.
#[derive(Clone, Copy)]
pub struct Order {
    /// The version of the head that holds the selection.
    pub selected_at: u64,
    /// The writer epoch of the one successor.
    pub epoch: u64,
    /// The caller also takes the completion that another node made of the same order.
    pub looks: bool,
}

pub enum Stage<F> {
    Selecting,
    Placing { version: u64, writer_epoch: u64 },
    Seating,
    Completing { at: u64 },
    Quarantining,
    /// The run failed, and the head is asked whether another node completed the order.
    Looking(Unfinished<F>),
}

/// A Resume that waits for the answer to one act.
pub struct ResumeRun<F> {
    pub order: Order,
    pub stage: Stage<F>,
}

pub type Turn<R, F, C> = Next<Act<R>, ResumeRun<F>, Result<C, Unfinished<F>>>;

#[cfg(verus_keep_ghost)]
verus! {

pub ghost struct Goal {
    pub selected_at: u64,
    pub epoch: u64,
}

// The facts about the database at hand. They have no definition, so whatever is proved holds for every history.

/// The head of `version` held the selection of this Resume.
pub uninterp spec fn selected(version: u64) -> bool;
/// The head of `version` seated the writer of `epoch` under this Resume.
pub uninterp spec fn seated(version: u64, epoch: u64) -> bool;
/// The head took `record` as the completion of this Resume.
pub uninterp spec fn completed<C>(record: C) -> bool;
/// The incident that `report` tells is on record.
pub uninterp spec fn marked<R>(report: R) -> bool;

/// No write of this run can still land.
pub uninterp spec fn settled() -> bool;

/// A run ends with a quarantine only over an incident that is on record, and says "not done" only when nothing can still land.
pub open spec fn owed<R, F>(why: Unfinished<F>) -> bool {
    &&& why is Quarantined ==> exists|report: R| #[trigger] marked(report)
    &&& why is NotDone ==> settled()
}

pub open spec fn answered<R, F, C>(act: Act<R>, told: Told<R, F, C>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Select { .. } | Act::Seat { .. } | Act::Complete { .. }, Told::NotDone(_)) => settled(),
        (Act::Select { .. }, Told::Landed { version, .. }) => selected(version),
        (Act::Place { version, writer_epoch }, Told::Placed { hot }) => hot ==> seated(version, writer_epoch),
        (Act::Seat { .. }, Told::Landed { version, writer_epoch }) => seated(version, writer_epoch),
        (Act::Complete { epoch, at, .. }, Told::Completed { version, writer_epoch, record }) =>
            version == at && writer_epoch == epoch ==> completed(record),
        // Only a seat opens a writer, so only a seat finds that one equivocated.
        (Act::Seat { .. }, Told::Equivocated(_)) => true,
        (Act::Quarantine(report), Told::Quarantined) => marked(report),
        (Act::Look, Told::Seen(found)) => found matches Some(record) ==> completed(record),
        _ => false,
    }
}

impl Order {
    pub open spec fn goal(self) -> Goal { Goal { selected_at: self.selected_at, epoch: self.epoch } }
}

/// A selection that was read in the head right behind the cut is the one of this Resume.
pub open spec fn stands_selected(cut_version: u64, found: Found) -> bool {
    match found {
        Found::Suspended => true,
        Found::Selected { version, .. } => version == cut_version + 1 ==> selected(version),
    }
}

// lean-link: cell_lifecycle = RTDB.System.Multi.CellLifecycle.completionMatches
pub open spec fn completion_matches(at: u64, epoch: u64, version: u64, writer_epoch: u64) -> bool {
    version == at && writer_epoch == epoch
}

/// Where a run begins.
pub open spec fn entry<R, F, C>(order: Order, cut_version: u64, found: Found) -> Turn<R, F, C> {
    match found {
        Found::Suspended => Next::Ask(Act::Select { over: cut_version }, ResumeRun { order, stage: Stage::Selecting }),
        Found::Selected { version, writer_epoch } => if version == order.selected_at {
            Next::Ask(Act::Seat { over: version, epoch: order.epoch }, ResumeRun { order, stage: Stage::Seating })
        } else {
            Next::Ask(Act::Place { version, writer_epoch }, ResumeRun { order, stage: Stage::Placing { version, writer_epoch } })
        },
    }
}

/// `told` says that the act of `run` did what the run wanted, over a seat of the selected successor.
pub open spec fn seat_shown<R, F, C>(run: ResumeRun<F>, told: Told<R, F, C>) -> bool {
    let epoch = run.order.epoch;
    match (run.stage, told) {
        (Stage::Seating, Told::Landed { version, writer_epoch }) => version == epoch && writer_epoch == epoch,
        (Stage::Placing { version, writer_epoch }, Told::Placed { hot }) =>
            hot && version == epoch && writer_epoch == epoch && version != run.order.selected_at,
        _ => false,
    }
}

/// Where a run goes that failed.
pub open spec fn failed<R, F, C>(order: Order, why: Unfinished<F>) -> Turn<R, F, C> {
    if order.looks { Next::Ask(Act::Look, ResumeRun { order, stage: Stage::Looking(why) }) } else { Next::Done(Err(why)) }
}

/// Where a run goes whose successor is seated.
pub open spec fn completion<R, F, C>(order: Order) -> Turn<R, F, C> {
    let at = (order.epoch + 1) as u64;
    Next::Ask(Act::Complete { over: order.epoch, epoch: order.epoch, at }, ResumeRun { order, stage: Stage::Completing { at } })
}

pub open spec fn finished<R, F, C>(record: C) -> Turn<R, F, C> { Next::Done(Ok(record)) }

impl<F> ResumeRun<F> {
    /// The run waits for the answer to `act`, and the head has shown what `act` stands on.
    pub open spec fn asks<R>(self, act: Act<R>) -> bool {
        match (self.stage, act) {
            (Stage::Selecting, Act::Select { over }) => over + 1 == self.order.selected_at,
            (Stage::Placing { version: found, writer_epoch: held }, Act::Place { version, writer_epoch }) =>
                version == found && writer_epoch == held && version != self.order.selected_at,
            (Stage::Seating, Act::Seat { over, epoch }) =>
                over == self.order.selected_at && epoch == self.order.epoch && selected(over),
            (Stage::Completing { at: planned }, Act::Complete { over, epoch, at }) =>
                over == self.order.epoch && epoch == self.order.epoch && at == planned && at == epoch + 1 && seated(over, epoch),
            (Stage::Quarantining, Act::Quarantine(_)) => true,
            (Stage::Looking(why), Act::Look) => owed::<R, F>(why),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Selecting => 5,
            Stage::Placing { .. } => 4,
            Stage::Seating => 3,
            Stage::Completing { .. } => 2,
            Stage::Quarantining => 1,
            Stage::Looking(_) => 0,
        })
    }
}

impl<R, F, C> Law<Act<R>, Told<R, F, C>, Result<C, Unfinished<F>>> for ResumeRun<F> {
    type Goal = Goal;

    open spec fn goal(&self) -> Goal { self.order.goal() }

    open spec fn awaits(&self, request: Act<R>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<R>, answer: Told<R, F, C>) -> bool { answered(request, answer) }

    /// A caller is told that the database serves only by a completion that the head took.
    open spec fn meets(goal: Goal, end: Result<C, Unfinished<F>>) -> bool {
        match end {
            Ok(record) => completed(record),
            Err(why) => owed::<R, F>(why),
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Starts or goes on with the Resume of the suspension that is parked at `cut_version`. Its successor has the writer epoch
/// `epoch`. A caller that `looks` is also answered by another node's completion of its order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        cut_version < u64::MAX && stands_selected(cut_version, found) ==> leads::<Act<R>, Told<R, F, C>, Result<C, Unfinished<F>>, ResumeRun<F>>(
                out, Goal { selected_at: (cut_version + 1) as u64, epoch }),
        cut_version == u64::MAX
            ==> out == failed::<R, F, C>(Order { selected_at: cut_version, epoch, looks }, Unfinished::Exhausted),
        cut_version < u64::MAX ==> out == entry::<R, F, C>(
            Order { selected_at: (cut_version + 1) as u64, epoch, looks }, cut_version, found),
))]
pub fn begin<R, F, C>(cut_version: u64, epoch: u64, found: Found, looks: bool) -> Turn<R, F, C> {
    if cut_version == u64::MAX {
        return fail(Order { selected_at: cut_version, epoch, looks }, Unfinished::Exhausted);
    }
    let order = Order { selected_at: cut_version + 1, epoch, looks };
    match found {
        Found::Suspended => Next::Ask(Act::Select { over: cut_version }, ResumeRun { order, stage: Stage::Selecting }),
        Found::Selected { version, writer_epoch } => if version == order.selected_at {
            Next::Ask(Act::Seat { over: version, epoch }, ResumeRun { order, stage: Stage::Seating })
        } else {
            Next::Ask(Act::Place { version, writer_epoch }, ResumeRun { order, stage: Stage::Placing { version, writer_epoch } })
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == failed::<R, F, C>(order, why),
))]
fn fail<R, F, C>(order: Order, why: Unfinished<F>) -> Turn<R, F, C> {
    if order.looks {
        Next::Ask(Act::Look, ResumeRun { order, stage: Stage::Looking(why) })
    } else {
        Next::Done(Err(why))
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if order.epoch < u64::MAX { completion::<R, F, C>(order) } else { failed(order, Unfinished::Exhausted) },
))]
fn complete<R, F, C>(order: Order) -> Turn<R, F, C> {
    if order.epoch == u64::MAX {
        return fail(order, Unfinished::Exhausted);
    }
    let at = order.epoch + 1;
    Next::Ask(Act::Complete { over: order.epoch, epoch: order.epoch, at }, ResumeRun { order, stage: Stage::Completing { at } })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<F> ResumeRun<F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|act: Act<R>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<R>, Told<R, F, C>, Result<C, Unfinished<F>>, ResumeRun<F>>(out, self.order.goal()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            // A failure completes nothing and lets no write follow.
            told is Failed || told is NotDone ==> match out { Next::Ask(act, _) => act is Look, Next::Done(end) => end is Err },
            // Whoever finds the successor seated goes on to its completion.
            seat_shown(self, told) && self.order.epoch < u64::MAX ==> out == completion::<R, F, C>(self.order),
            match (self.stage, told) {
                (Stage::Completing { at }, Told::Completed { version, writer_epoch, record }) =>
                    if completion_matches(at, self.order.epoch, version, writer_epoch) {
                        out == finished::<R, F, C>(record)
                    } else {
                        out == failed::<R, F, C>(self.order, Unfinished::Unsettled)
                    },
                // The next caller of an order that is complete is refused at the head, and reads the completion.
                (Stage::Seating, Told::Failed(why)) => out == failed::<R, F, C>(self.order, Unfinished::Failed(why)),
                (Stage::Seating, Told::NotDone(why)) => out == failed::<R, F, C>(self.order, Unfinished::NotDone(why)),
                (Stage::Looking(_), Told::Seen(Some(record))) => out == finished::<R, F, C>(record),
                _ => true,
            },
    ))]
    pub fn on<R, C>(self, told: Told<R, F, C>) -> Turn<R, F, C> {
        let order = self.order;
        match (self.stage, told) {
            // Nothing was selected for certain, so no other node can have completed it.
            (Stage::Selecting, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Selecting, Told::NotDone(why)) => Next::Done(Err(Unfinished::NotDone(why))),
            (Stage::Selecting, Told::Landed { version, .. }) => if version == order.selected_at {
                Next::Ask(Act::Seat { over: version, epoch: order.epoch }, ResumeRun { order, stage: Stage::Seating })
            } else {
                Next::Done(Err(Unfinished::Unsettled))
            },
            (Stage::Selecting, _) => Next::Done(Err(Unfinished::Unsettled)),
            (Stage::Placing { version, writer_epoch }, Told::Placed { hot }) =>
                match left(order.selected_at, order.epoch, version, writer_epoch, hot) {
                    Left::Complete => complete(order),
                    // The run began at another head than the selection.
                    Left::Seat | Left::Unsettled => fail(order, Unfinished::Unsettled),
                },
            (Stage::Seating, Told::Landed { version, writer_epoch }) => if writer_epoch == order.epoch && version == order.epoch {
                complete(order)
            } else {
                fail(order, Unfinished::Unsettled)
            },
            (Stage::Seating, Told::Equivocated(report)) =>
                Next::Ask(Act::Quarantine(report), ResumeRun { order, stage: Stage::Quarantining }),
            (Stage::Completing { at }, Told::Completed { version, writer_epoch, record }) =>
                if version == at && writer_epoch == order.epoch {
                    Next::Done(Ok(record))
                } else {
                    fail(order, Unfinished::Unsettled)
                },
            (Stage::Quarantining, Told::Quarantined) => fail(order, Unfinished::Quarantined),
            (Stage::Looking(_), Told::Seen(Some(record))) => Next::Done(Ok(record)),
            (Stage::Looking(why), _) => Next::Done(Err(why)),
            (_, Told::Failed(why)) => fail(order, Unfinished::Failed(why)),
            (_, Told::NotDone(why)) => fail(order, Unfinished::NotDone(why)),
            (_, _) => fail(order, Unfinished::Unsettled),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<R, F, C> Plan<Act<R>, Told<R, F, C>, Result<C, Unfinished<F>>> for ResumeRun<F> {
    fn step(self, answer: Told<R, F, C>) -> Turn<R, F, C> {
        self.on(answer)
    }
}
