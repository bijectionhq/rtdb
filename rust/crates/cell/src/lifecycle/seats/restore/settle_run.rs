//! How a restore ends on the parked head that this node holds, without the calls.
//!
//! A new restore goes to the writer only over the head that it was judged on: the same version, parked, under the same
//! suspension, with no commit that its order did not see, and none that the fork that keeps the undone state lacks. One that another caller left pending is decided by the writer
//! alone. Either is told as done only when the timers of the head that it shows are in step.
//! `verification/verus/settle_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

#[derive(Clone, Copy)]
pub enum Job {
    /// The restore of an admitted order.
    New {
        /// The version of the head that the order was judged on.
        expected: u64,
        /// The order ends the suspension that it names.
        ends: bool,
        /// The order names the time of its cut.
        timed: bool,
        /// The version at which the state that is undone was forked, if the order keeps it.
        kept: Option<u64>,
    },
    /// What another caller left pending, if anything.
    Left,
}

pub enum Ask {
    /// Read whether a restore hides the head.
    Pending,
    /// Read the head.
    Head,
    /// Read the standing of the head that is replaced, and the one that follows it.
    Standing,
    /// Judge the order over the last commit of the head.
    Commits,
    /// Read the time of the cut.
    Time,
    /// Let the writer restore, or decide what is pending.
    Write,
    /// Bring the timers in step with the shown head.
    Timers,
    /// Read the head that stands now.
    Outcome,
}

pub enum Told<E> {
    Done,
    Pending(bool),
    Head { version: u64, parked: bool },
    /// The head is the one of the order's database, and `ends` says that a restore ends its suspension.
    Standing { same_database: bool, ends: bool },
    /// Whether the order covers every commit of the head, and the version of the last one.
    Commits { covered: bool, last: u64 },
    /// Whether the writer showed a restored head.
    Shown(bool),
    Failed(E),
}

pub enum Refusal<E> {
    Failed(E),
    /// The head has another version than the order was judged on.
    Moved,
    /// A writer holds the database.
    NotParked,
    /// The suspension that the order names is not the one that stands.
    OtherStanding,
    /// The head holds a commit that the order did not see.
    LaterCommit,
    /// The head holds a commit that the kept fork, cut at `through`, lacks.
    ShortCopy { through: u64 },
    /// An answer belongs to another step.
    Stray,
}

enum Stage {
    Pending,
    Head,
    Standing,
    Commits,
    Time,
    Write,
    Timers,
    Outcome,
}

/// One restore on its way to its end, waiting for one answer.
pub struct SettleRun {
    job: Job,
    stage: Stage,
}

type End<E> = Result<(), Refusal<E>>;
type Step<E> = Next<Ask, SettleRun, End<E>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the database. They have no definition, so whatever is proved holds for every history.

/// The head was read with this version, and whether it was parked.
pub uninterp spec fn head_is(version: u64, parked: bool) -> bool;
/// The head belongs to the order's database, and whether a restore ends its suspension.
pub uninterp spec fn standing_is(same_database: bool, ends: bool) -> bool;
/// The order covers every commit of the head.
pub uninterp spec fn covered() -> bool;
/// The version of the last commit of the head.
pub uninterp spec fn last_commit_is(last: u64) -> bool;
/// The standing of the head that is replaced is known, and so the one that follows it.
pub uninterp spec fn standing_known() -> bool;
/// The time of the cut was read.
pub uninterp spec fn time_read() -> bool;
/// The writer decided: `shown` says that readers see a restored head.
pub uninterp spec fn decided(shown: bool) -> bool;
/// No restore hides the head.
pub uninterp spec fn nothing_pending() -> bool;
/// The timers are in step with the shown head.
pub uninterp spec fn in_step() -> bool;

/// The fork that keeps the undone state has every commit of the head.
pub open spec fn copied(kept: Option<u64>) -> bool {
    kept matches Some(through) ==> exists|last: u64| #[trigger] last_commit_is(last) && last <= through
}

/// The head is the one that the job was judged on.
pub open spec fn judged(job: Job) -> bool {
    match job {
        Job::New { expected, ends, kept, .. } => head_is(expected, true) && standing_is(true, ends) && covered() && copied(kept),
        Job::Left => true,
    }
}

pub open spec fn timely(job: Job) -> bool { job matches Job::New { timed: false, .. } ==> time_read() }

/// The writer decided, and no shown head is left without its timers.
pub open spec fn ended() -> bool { decided(false) || decided(true) && in_step() }

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Pending, Told::Pending(pending)) => !pending ==> nothing_pending(),
        (Ask::Head, Told::Head { version, parked }) => head_is(version, parked),
        (Ask::Standing, Told::Standing { same_database, ends }) => standing_known() && standing_is(same_database, ends),
        (Ask::Commits, Told::Commits { covered: covers, last }) => last_commit_is(last) && (covers ==> covered()),
        (Ask::Time, Told::Done) => time_read(),
        (Ask::Write, Told::Shown(shown)) => decided(shown),
        (Ask::Timers, Told::Done) => in_step(),
        (Ask::Outcome, Told::Done) => true,
        _ => false,
    }
}

impl SettleRun {
    pub closed spec fn wants(self) -> Job { self.job }

    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub closed spec fn asks(self, ask: Ask) -> bool {
        let is_new = self.job is New;
        match (self.stage, ask) {
            (Stage::Pending, Ask::Pending) => !is_new,
            (Stage::Head, Ask::Head) => is_new,
            (Stage::Standing, Ask::Standing) => self.job matches Job::New { expected, .. } ==> head_is(expected, true),
            (Stage::Commits, Ask::Commits) =>
                is_new && standing_known() && (self.job matches Job::New { expected, ends, .. } ==> head_is(expected, true) && standing_is(true, ends)),
            (Stage::Time, Ask::Time) => is_new && standing_known() && judged(self.job),
            (Stage::Write, Ask::Write) => standing_known() && judged(self.job) && timely(self.job),
            (Stage::Timers, Ask::Timers) => judged(self.job) && decided(true),
            (Stage::Outcome, Ask::Outcome) => is_new && judged(self.job) && ended(),
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> nat {
        match self.stage {
            Stage::Pending | Stage::Head => 7,
            Stage::Standing => 6,
            Stage::Commits => 5,
            Stage::Time => 4,
            Stage::Write => 3,
            Stage::Timers => 2,
            Stage::Outcome => 1,
        }
    }
}

/// What the caller hears is true.
pub open spec fn true_of<E>(job: Job, end: End<E>) -> bool {
    match end {
        Ok(_) => judged(job) && (ended() || job is Left && nothing_pending()),
        Err(Refusal::Failed(_)) => true,
        Err(Refusal::Moved) => job matches Job::New { expected, .. }
            && exists|version: u64, parked: bool| #[trigger] head_is(version, parked) && version != expected,
        Err(Refusal::NotParked) => job matches Job::New { expected, .. } && head_is(expected, false),
        Err(Refusal::OtherStanding) => job matches Job::New { ends, .. }
            && exists|same: bool, now: bool| #[trigger] standing_is(same, now) && (!same || now != ends),
        Err(Refusal::LaterCommit) => job is New,
        Err(Refusal::ShortCopy { through }) => job matches Job::New { kept, .. } && kept == Some(through)
            && exists|last: u64| #[trigger] last_commit_is(last) && last > through,
        Err(Refusal::Stray) => false,
    }
}

impl<E> Law<Ask, Told<E>, End<E>> for SettleRun {
    type Goal = Job;

    open spec fn goal(&self) -> Job { self.wants() }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(job: Job, end: End<E>) -> bool { true_of(job, end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

/// The cut of a kept fork that lacks the commit at `last`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out is None <==> (kept matches Some(through) ==> last <= through),
        out is Some ==> out == kept,
))]
fn short_of(kept: Option<u64>, last: u64) -> Option<u64> {
    match kept {
        Some(through) if last > through => Some(through),
        _ => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, SettleRun>(out, job),
))]
pub fn begin<E>(job: Job) -> Step<E> {
    match job {
        Job::New { .. } => Next::Ask(Ask::Head, SettleRun { job, stage: Stage::Head }),
        Job::Left => Next::Ask(Ask::Pending, SettleRun { job, stage: Stage::Pending }),
    }
}

/// The end of a job whose shown head has its timers. A new restore reads the head once more, for its answer.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires judged(job), ended(),
    ensures
        leads::<Ask, Told<E>, End<E>, SettleRun>(out, job),
        out matches Next::Ask(_, run) ==> run.rest() <= 1,
))]
fn close<E>(job: Job) -> Step<E> {
    match job {
        Job::New { .. } => Next::Ask(Ask::Outcome, SettleRun { job, stage: Stage::Outcome }),
        Job::Left => Next::Done(Ok(())),
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for SettleRun {
    fn step(self, answer: Told<E>) -> Step<E> {
        let job = self.job;
        match (self.stage, answer, job) {
            (_, Told::Failed(why), _) => Next::Done(Err(Refusal::Failed(why))),
            (Stage::Pending, Told::Pending(false), _) => Next::Done(Ok(())),
            (Stage::Pending, Told::Pending(true), _) => Next::Ask(Ask::Standing, SettleRun { job, stage: Stage::Standing }),
            (Stage::Head, Told::Head { version, parked }, Job::New { expected, .. }) => {
                if version != expected {
                    Next::Done(Err(Refusal::Moved))
                } else if !parked {
                    Next::Done(Err(Refusal::NotParked))
                } else {
                    Next::Ask(Ask::Standing, SettleRun { job, stage: Stage::Standing })
                }
            }
            (Stage::Standing, Told::Standing { same_database, ends: now }, Job::New { ends, .. }) => {
                if !same_database || now != ends {
                    Next::Done(Err(Refusal::OtherStanding))
                } else {
                    Next::Ask(Ask::Commits, SettleRun { job, stage: Stage::Commits })
                }
            }
            // The order was admitted before its record. Its parked base alone says whether the restored head ends a suspension.
            (Stage::Standing, Told::Standing { .. }, Job::Left) => Next::Ask(Ask::Write, SettleRun { job, stage: Stage::Write }),
            (Stage::Commits, Told::Commits { covered: false, .. }, _) => Next::Done(Err(Refusal::LaterCommit)),
            (Stage::Commits, Told::Commits { covered: true, last }, Job::New { timed, kept, .. }) => match short_of(kept, last) {
                Some(through) => Next::Done(Err(Refusal::ShortCopy { through })),
                None if timed => Next::Ask(Ask::Write, SettleRun { job, stage: Stage::Write }),
                None => Next::Ask(Ask::Time, SettleRun { job, stage: Stage::Time }),
            },
            (Stage::Time, Told::Done, _) => Next::Ask(Ask::Write, SettleRun { job, stage: Stage::Write }),
            (Stage::Write, Told::Shown(true), _) => Next::Ask(Ask::Timers, SettleRun { job, stage: Stage::Timers }),
            (Stage::Write, Told::Shown(false), _) | (Stage::Timers, Told::Done, _) => close(job),
            (Stage::Outcome, Told::Done, _) => Next::Done(Ok(())),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a new order hears of a parked head whose last commit is `last`, with a copy of the undone state at `kept`.
    fn over(kept: Option<u64>, covered: bool, last: u64) -> Step<()> {
        let run = |stage| SettleRun { job: Job::New { expected: 4, ends: false, timed: true, kept }, stage };
        run(Stage::Commits).step(Told::Commits { covered, last })
    }

    #[test]
    fn a_copy_that_lacks_a_commit_stops_the_restore() {
        assert!(matches!(over(Some(9), true, 10), Next::Done(Err(Refusal::ShortCopy { through: 9 }))));
        assert!(matches!(over(Some(9), false, 10), Next::Done(Err(Refusal::LaterCommit))));
        for (kept, last) in [(Some(10), 10), (Some(12), 10), (None, 10)] {
            assert!(matches!(over(kept, true, last), Next::Ask(Ask::Write, _)), "{kept:?} {last}");
        }
    }
}
