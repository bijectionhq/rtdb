//! The acts of a Resume, without their I/O.
//!
//! A Resume writes the standing twice: it selects, and then one write seats its writer and completes it. The log gives the
//! writer its epoch, so nobody can name it before. The run names the next write only on what the standing was read to hold or
//! on what the write before it answered. A write that failed can still have landed. No other write follows it, and the next
//! caller goes on from the standing that it finds.
//! `verification/verus/resume_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{fewer, leads}, vstd::prelude::*};

/// What the standing holds when the run begins.
#[derive(Clone, Copy)]
pub enum Found {
    /// The parked suspension that this Resume lifts, in the standing of `version`. Nothing is selected.
    Suspended { version: u64 },
    /// The selection of this Resume, in the standing of `version`. It has no writer, whoever opened the log since.
    Selected { version: u64 },
}

/// One act of a Resume. `R` is the incident of a writer that met a fault in its log.
pub enum Act<R> {
    /// Write the selection over the suspension in the standing of version `over`.
    Select { over: u64 },
    /// Open the log, and seat its writer and complete the Resume in one write over the selection in the standing of version `over`.
    Seat { over: u64 },
    Quarantine(R),
    /// Read whether the standing shows this order as completed.
    Look,
}

/// A writer as one version of the standing seats it.
#[derive(Clone, Copy)]
pub struct Seating {
    pub version: u64,
    pub writer_epoch: u64,
}

/// What came of an act. `F` says why one failed, and `C` is the completion as the standing records it.
pub enum Told<R, F, C> {
    Selected { version: u64 },
    /// The write made the seat `seated`, and the standing then showed the completion `record`, which says of its seat what `shown` holds.
    Completed { seated: Seating, shown: Seating, record: C },
    Equivocated(R),
    Quarantined,
    Seen(Option<C>),
    /// A write was refused or never sent. It did nothing and never will.
    NotDone(F),
    /// The act failed. Nothing says that it did not land.
    Failed(F),
}

pub enum Unfinished<F> {
    /// The standing is not the one that this Resume wrote, or an answer belongs to another act.
    Unsettled,
    Quarantined,
    /// The last write did nothing, and every write before it was answered.
    NotDone(F),
    /// Nothing says whether the last act landed.
    Failed(F),
}

pub enum Stage<F> {
    Selecting,
    Seating,
    Quarantining,
    /// The run failed, and the standing is asked whether another node completed the order.
    Looking(Unfinished<F>),
}

/// A Resume that waits for the answer to one act.
pub struct ResumeRun<F> {
    /// The caller also takes the completion that another node made of the same order.
    pub looks: bool,
    pub stage: Stage<F>,
}

pub type Turn<R, F, C> = Next<Act<R>, ResumeRun<F>, Result<C, Unfinished<F>>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the database at hand. They have no definition, so whatever is proved holds for every history.

/// The standing of `version` held the selection of this Resume.
pub uninterp spec fn selected(version: u64) -> bool;
/// The standing took `record` as the completion of this Resume.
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

// lean-link: cell_lifecycle = RTDB.System.Multi.CellLifecycle.completionMatches
pub open spec fn completion_matches(at: u64, epoch: u64, version: u64, writer_epoch: u64) -> bool {
    version == at && writer_epoch == epoch
}

/// The completion that was shown is the one that the write made.
pub open spec fn is_of(shown: Seating, seated: Seating) -> bool {
    completion_matches(seated.version, seated.writer_epoch, shown.version, shown.writer_epoch)
}

pub open spec fn answered<R, F, C>(act: Act<R>, told: Told<R, F, C>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Select { .. } | Act::Seat { .. }, Told::NotDone(_)) => settled(),
        (Act::Select { .. }, Told::Selected { version }) => selected(version),
        (Act::Seat { .. }, Told::Completed { seated, shown, record }) => is_of(shown, seated) ==> completed(record),
        // Only a seat opens a writer, so only a seat finds that one met a fault.
        (Act::Seat { .. }, Told::Equivocated(_)) => true,
        (Act::Quarantine(report), Told::Quarantined) => marked(report),
        (Act::Look, Told::Seen(found)) => found matches Some(record) ==> completed(record),
        _ => false,
    }
}

/// A selection that was found is the one of this Resume.
pub open spec fn stands_selected(found: Found) -> bool {
    found matches Found::Selected { version } ==> selected(version)
}

/// Where a run goes over the selection in the standing of version `over`.
pub open spec fn seat<R, F, C>(looks: bool, over: u64) -> Turn<R, F, C> {
    Next::Ask(Act::Seat { over }, ResumeRun { looks, stage: Stage::Seating })
}

/// Where a run begins.
pub open spec fn entry<R, F, C>(found: Found, looks: bool) -> Turn<R, F, C> {
    match found {
        Found::Suspended { version } => Next::Ask(Act::Select { over: version }, ResumeRun { looks, stage: Stage::Selecting }),
        Found::Selected { version } => seat(looks, version),
    }
}

/// Where a run goes that failed.
pub open spec fn failed<R, F, C>(looks: bool, why: Unfinished<F>) -> Turn<R, F, C> {
    if looks { Next::Ask(Act::Look, ResumeRun { looks, stage: Stage::Looking(why) }) } else { Next::Done(Err(why)) }
}

pub open spec fn finished<R, F, C>(record: C) -> Turn<R, F, C> { Next::Done(Ok(record)) }

impl<F> ResumeRun<F> {
    /// The run waits for the answer to `act`, and the standing has shown what `act` stands on.
    pub open spec fn asks<R>(self, act: Act<R>) -> bool {
        match (self.stage, act) {
            (Stage::Selecting, Act::Select { .. }) => true,
            (Stage::Seating, Act::Seat { over }) => selected(over),
            (Stage::Quarantining, Act::Quarantine(_)) => true,
            (Stage::Looking(why), Act::Look) => owed::<R, F>(why),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Selecting => 3,
            Stage::Seating => 2,
            Stage::Quarantining => 1,
            Stage::Looking(_) => 0,
        })
    }
}

impl<R, F, C> Law<Act<R>, Told<R, F, C>, Result<C, Unfinished<F>>> for ResumeRun<F> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<R>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<R>, answer: Told<R, F, C>) -> bool { answered(request, answer) }

    /// A caller is told that the database serves only by a completion that the standing took.
    open spec fn meets(goal: (), end: Result<C, Unfinished<F>>) -> bool {
        match end {
            Ok(record) => completed(record),
            Err(why) => owed::<R, F>(why),
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Starts or goes on with a Resume from what was `found`. A caller that `looks` is also answered by another node's completion
/// of its order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        stands_selected(found) ==> leads::<Act<R>, Told<R, F, C>, Result<C, Unfinished<F>>, ResumeRun<F>>(out, ()),
        out == entry::<R, F, C>(found, looks),
))]
pub fn begin<R, F, C>(found: Found, looks: bool) -> Turn<R, F, C> {
    match found {
        Found::Suspended { version } => Next::Ask(Act::Select { over: version }, ResumeRun { looks, stage: Stage::Selecting }),
        Found::Selected { version } => Next::Ask(Act::Seat { over: version }, ResumeRun { looks, stage: Stage::Seating }),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == failed::<R, F, C>(looks, why),
))]
fn fail<R, F, C>(looks: bool, why: Unfinished<F>) -> Turn<R, F, C> {
    if looks {
        Next::Ask(Act::Look, ResumeRun { looks, stage: Stage::Looking(why) })
    } else {
        Next::Done(Err(why))
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<F> ResumeRun<F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|act: Act<R>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<R>, Told<R, F, C>, Result<C, Unfinished<F>>, ResumeRun<F>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            // A failure completes nothing and lets no write follow.
            told is Failed || told is NotDone ==> match out { Next::Ask(act, _) => act is Look, Next::Done(end) => end is Err },
            match (self.stage, told) {
                (Stage::Selecting, Told::Selected { version }) => out == seat::<R, F, C>(self.looks, version),
                (Stage::Seating, Told::Completed { seated, shown, record }) => if is_of(shown, seated) {
                    out == finished::<R, F, C>(record)
                } else {
                    out == failed::<R, F, C>(self.looks, Unfinished::Unsettled)
                },
                // The next caller of an order that is complete is refused its seat, and reads the completion.
                (Stage::Seating, Told::Failed(why)) => out == failed::<R, F, C>(self.looks, Unfinished::Failed(why)),
                (Stage::Seating, Told::NotDone(why)) => out == failed::<R, F, C>(self.looks, Unfinished::NotDone(why)),
                (Stage::Looking(_), Told::Seen(Some(record))) => out == finished::<R, F, C>(record),
                _ => true,
            },
    ))]
    pub fn on<R, C>(self, told: Told<R, F, C>) -> Turn<R, F, C> {
        let looks = self.looks;
        match (self.stage, told) {
            // Nothing was selected for certain, so no other node can have completed it.
            (Stage::Selecting, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Selecting, Told::NotDone(why)) => Next::Done(Err(Unfinished::NotDone(why))),
            (Stage::Selecting, Told::Selected { version }) =>
                Next::Ask(Act::Seat { over: version }, ResumeRun { looks, stage: Stage::Seating }),
            (Stage::Selecting, _) => Next::Done(Err(Unfinished::Unsettled)),
            (Stage::Seating, Told::Completed { seated, shown, record }) =>
                if shown.version == seated.version && shown.writer_epoch == seated.writer_epoch {
                    Next::Done(Ok(record))
                } else {
                    fail(looks, Unfinished::Unsettled)
                },
            (Stage::Seating, Told::Equivocated(report)) =>
                Next::Ask(Act::Quarantine(report), ResumeRun { looks, stage: Stage::Quarantining }),
            (Stage::Quarantining, Told::Quarantined) => fail(looks, Unfinished::Quarantined),
            (Stage::Looking(_), Told::Seen(Some(record))) => Next::Done(Ok(record)),
            (Stage::Looking(why), _) => Next::Done(Err(why)),
            (_, Told::Failed(why)) => fail(looks, Unfinished::Failed(why)),
            (_, Told::NotDone(why)) => fail(looks, Unfinished::NotDone(why)),
            (_, _) => fail(looks, Unfinished::Unsettled),
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl<R, F, C> Law<Act<R>, Told<R, F, C>, Result<C, Unfinished<F>>> for ResumeRun<F> {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<R, F, C> Plan<Act<R>, Told<R, F, C>, Result<C, Unfinished<F>>> for ResumeRun<F> {
    fn step(self, answer: Told<R, F, C>) -> Turn<R, F, C> {
        self.on(answer)
    }
}

/// A seal with a lost reply must stay uncertain when the caller rereads the standing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if definite { Told::<R, F, C>::NotDone(error) } else { Told::<R, F, C>::Failed(error) },
))]
pub(super) fn unwritten_step<R, F, C>(definite: bool, error: F) -> Told<R, F, C> {
    if definite { Told::NotDone(error) } else { Told::Failed(error) }
}

#[cfg(test)]
mod seal_tests {
    use super::*;

    #[test]
    fn a_lost_reply_is_distinct_from_a_refusal() {
        assert!(matches!(unwritten_step::<(), _, ()>(false, 5), Told::Failed(5)));
        assert!(matches!(unwritten_step::<(), _, ()>(true, 6), Told::NotDone(6)));
    }
}
