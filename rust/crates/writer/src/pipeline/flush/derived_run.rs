//! The order in which the files of a derived job are published, without its reads and writes.
//!
//! The erases that this database owes come first, and the catalog judges the record only if the log did not move meanwhile.
//! The record is appended where it was judged, once its objects are stored, the log's tail claims them and their upload
//! claim outlasts the append. The erase ledgers are read last, after everything else. Whatever fails before the append
//! leaves the log as it was, and the job is planned again. `verification/verus/derived_run` mounts this file.

#![allow(unexpected_cfgs)]

use super::derived_step::{DerivedStep, PlanningRoot, derived_step};
use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::leads, vstd::prelude::*};

/// What the run asks for. `at` is the position that the record is to take.
pub enum Ask {
    /// Say where the next record goes, with nothing in flight and no cut open.
    Place,
    /// Finish the erase that is owed, and resolve every family erase.
    Resolve { at: u64 },
    /// Say again where the next record goes.
    Confirm { at: u64 },
    /// Let the catalog before `at` judge the record.
    Judge { at: u64 },
    /// Apply the encoded record to the head before `at`, and say whether each of its objects is stored.
    Check { at: u64 },
    /// An object is gone. Say whether the claim on the uploads still outlasts an append.
    Lateness,
    /// Claim the objects for the record at `at` of the log's tail.
    Claim { at: u64 },
    /// Say whether the claim on the uploads still outlasts an append.
    Lease { at: u64 },
    /// Read the erase ledgers of the lineage, and say whether one holds an entry that the job was not planned under.
    Ledgers { at: u64 },
    Append { at: u64 },
}

/// `A` is the judgement of the catalog.
pub enum Told<A, E> {
    /// The answer to [`Ask::Resolve`], [`Ask::Claim`] and [`Ask::Append`].
    Done,
    /// The answer to [`Ask::Place`] and [`Ask::Confirm`].
    Placed(u64),
    Judged { answer: A, applied: bool, lacks_sketches: bool, root: PlanningRoot },
    Stored(bool),
    /// The answer to [`Ask::Lateness`] and [`Ask::Lease`].
    Outlasts(bool),
    Overtaken(bool),
    Failed(E),
}

pub enum Refusal<E> {
    Failed(E),
    /// An erase came after the job was planned.
    Overtaken,
    SketchesMoved,
    NoWriter,
    RootMoved,
    /// An object of the record is no longer stored.
    ObjectGone,
    /// The claim on the uploads ends too soon.
    Late,
    /// An answer belongs to another step.
    Stray,
}

enum Stage<A> {
    Placing,
    Resolving { at: u64 },
    Confirming { at: u64 },
    Judging { at: u64 },
    Checking { at: u64, answer: A },
    Losing,
    Claiming { at: u64, answer: A },
    Leasing { at: u64, answer: A },
    Reading { at: u64, answer: A },
    Appending { at: u64, answer: A },
}

/// The publication of one derived job, waiting for one answer.
pub struct DerivedRun<A> {
    stage: Stage<A>,
}

type End<A, E> = Result<A, Refusal<E>>;
type Step<A, E> = Next<Ask, DerivedRun<A>, End<A, E>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the log, the store and the ledgers. They have no definition, so whatever is proved holds for every history.

/// The catalog takes the record that `answer` judges.
pub uninterp spec fn takes<A>(answer: A) -> bool;
/// The erases of this database were resolved after the log stood before `at`.
pub uninterp spec fn resolved(at: u64) -> bool;
/// The log stood before `at` once the erases were resolved, so the catalog there knows each of them.
pub uninterp spec fn settled(at: u64) -> bool;
/// The catalog before `at` takes the record, with its sketches and at the root that the job was planned at.
pub uninterp spec fn judged(at: u64) -> bool;
/// The encoded record applies to the head before `at`, and each of its objects is stored.
pub uninterp spec fn sound(at: u64) -> bool;
/// The log's tail claims the objects for the record at `at`.
pub uninterp spec fn claimed(at: u64) -> bool;
/// After that claim, the claim on the uploads still outlasted the append at `at`.
pub uninterp spec fn leased(at: u64) -> bool;
/// The ledgers, read after all of this, held no entry that the job was not planned under.
pub uninterp spec fn planned_under_all(at: u64) -> bool;
/// The log holds the record at `at`.
pub uninterp spec fn landed(at: u64) -> bool;

/// What stands before the record may go to the log at `at`.
pub open spec fn publishable(at: u64) -> bool {
    settled(at) && judged(at) && sound(at) && claimed(at) && leased(at) && planned_under_all(at)
}

pub open spec fn answered<A, E>(ask: Ask, told: Told<A, E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Place, Told::Placed(_)) => true,
        (Ask::Resolve { at }, Told::Done) => resolved(at),
        (Ask::Confirm { at }, Told::Placed(now)) => now == at ==> settled(at),
        (Ask::Judge { at }, Told::Judged { answer, applied, lacks_sketches, root }) =>
            applied == takes(answer) && (applied && !lacks_sketches && (root is Unbound || root is Same) ==> judged(at)),
        (Ask::Check { at }, Told::Stored(stored)) => stored ==> sound(at),
        (Ask::Lateness, Told::Outlasts(_)) => true,
        (Ask::Claim { at }, Told::Done) => claimed(at),
        (Ask::Lease { at }, Told::Outlasts(outlasts)) => outlasts ==> leased(at),
        (Ask::Ledgers { at }, Told::Overtaken(overtaken)) => !overtaken ==> planned_under_all(at),
        (Ask::Append { at }, Told::Done) => landed(at),
        _ => false,
    }
}

impl<A> DerivedRun<A> {
    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub closed spec fn asks(self, ask: Ask) -> bool {
        match (self.stage, ask) {
            (Stage::Placing, Ask::Place) => true,
            (Stage::Resolving { at }, Ask::Resolve { at: place }) => place == at,
            (Stage::Confirming { at }, Ask::Confirm { at: place }) => place == at && resolved(at),
            (Stage::Judging { at }, Ask::Judge { at: place }) => place == at && settled(at),
            (Stage::Checking { at, .. }, Ask::Check { at: place }) => place == at && settled(at) && judged(at),
            (Stage::Losing, Ask::Lateness) => true,
            (Stage::Claiming { at, .. }, Ask::Claim { at: place }) => place == at && settled(at) && judged(at) && sound(at),
            (Stage::Leasing { at, .. }, Ask::Lease { at: place }) =>
                place == at && settled(at) && judged(at) && sound(at) && claimed(at),
            (Stage::Reading { at, .. }, Ask::Ledgers { at: place }) =>
                place == at && settled(at) && judged(at) && sound(at) && claimed(at) && leased(at),
            (Stage::Appending { at, .. }, Ask::Append { at: place }) => place == at && publishable(at),
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> nat {
        match self.stage {
            Stage::Placing => 9,
            Stage::Resolving { .. } => 8,
            Stage::Confirming { .. } => 7,
            Stage::Judging { .. } => 6,
            Stage::Checking { .. } => 5,
            Stage::Losing => 0,
            Stage::Claiming { .. } => 4,
            Stage::Leasing { .. } => 3,
            Stage::Reading { .. } => 2,
            Stage::Appending { .. } => 1,
        }
    }
}

impl<A, E> Law<Ask, Told<A, E>, End<A, E>> for DerivedRun<A> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<A, E>) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: End<A, E>) -> bool {
        match end {
            Ok(answer) => takes(answer) ==> exists|at: u64| #[trigger] landed(at) && publishable(at),
            Err(refusal) => !(refusal is Stray),
        }
    }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

/// The files of a job go to the log only where the catalog judged them, stored and claimed past the append, and the erase
/// ledgers are read after all of that.
pub proof fn only_a_publishable_job_is_appended<A>(run: DerivedRun<A>, at: u64)
    requires run.asks(Ask::Append { at }),
    ensures publishable(at),
{
}

/// The ledgers are read last. An entry that the read misses came after every other check.
pub proof fn the_ledgers_are_read_last<A>(run: DerivedRun<A>, at: u64)
    requires run.asks(Ask::Ledgers { at }),
    ensures settled(at), judged(at), sound(at), claimed(at), leased(at),
{
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures leads::<Ask, Told<A, E>, End<A, E>, DerivedRun<A>>(out, ()),
))]
pub fn begin<A, E>() -> Step<A, E> {
    Next::Ask(Ask::Place, DerivedRun { stage: Stage::Placing })
}

#[cfg(not(verus_keep_ghost))]
impl<A, E> Law<Ask, Told<A, E>, End<A, E>> for DerivedRun<A> {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<A, E> Plan<Ask, Told<A, E>, End<A, E>> for DerivedRun<A> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures answer matches Told::Failed(cause)
            ==> out == Next::<Ask, DerivedRun<A>, End<A, E>>::Done(Err(Refusal::Failed(cause))),
    ))]
    fn step(self, answer: Told<A, E>) -> Step<A, E> {
        match (self.stage, answer) {
            (Stage::Placing, Told::Placed(at)) => Next::Ask(Ask::Resolve { at }, DerivedRun { stage: Stage::Resolving { at } }),
            (Stage::Resolving { at }, Told::Done) => Next::Ask(Ask::Confirm { at }, DerivedRun { stage: Stage::Confirming { at } }),
            (Stage::Confirming { at }, Told::Placed(now)) => if now == at {
                Next::Ask(Ask::Judge { at }, DerivedRun { stage: Stage::Judging { at } })
            } else {
                // A resolution is an erase that the job was not planned under.
                Next::Done(Err(Refusal::Overtaken))
            },
            (Stage::Judging { at }, Told::Judged { answer, applied, lacks_sketches, root }) =>
                match derived_step(applied, lacks_sketches, root) {
                    DerivedStep::Publish => Next::Ask(Ask::Check { at }, DerivedRun { stage: Stage::Checking { at, answer } }),
                    DerivedStep::Answer => Next::Done(Ok(answer)),
                    DerivedStep::SketchesMoved => Next::Done(Err(Refusal::SketchesMoved)),
                    DerivedStep::NoWriter => Next::Done(Err(Refusal::NoWriter)),
                    DerivedStep::RootMoved => Next::Done(Err(Refusal::RootMoved)),
                },
            (Stage::Checking { at, answer }, Told::Stored(true)) =>
                Next::Ask(Ask::Claim { at }, DerivedRun { stage: Stage::Claiming { at, answer } }),
            // An object can be collected once its claim lapsed, so the refusal says which of the two it was.
            (Stage::Checking { .. }, Told::Stored(false)) => Next::Ask(Ask::Lateness, DerivedRun { stage: Stage::Losing }),
            (Stage::Losing, Told::Outlasts(true)) => Next::Done(Err(Refusal::ObjectGone)),
            (Stage::Claiming { at, answer }, Told::Done) =>
                Next::Ask(Ask::Lease { at }, DerivedRun { stage: Stage::Leasing { at, answer } }),
            (Stage::Leasing { at, answer }, Told::Outlasts(true)) =>
                Next::Ask(Ask::Ledgers { at }, DerivedRun { stage: Stage::Reading { at, answer } }),
            (Stage::Losing, Told::Outlasts(false)) | (Stage::Leasing { .. }, Told::Outlasts(false)) => Next::Done(Err(Refusal::Late)),
            (Stage::Reading { at, answer }, Told::Overtaken(false)) =>
                Next::Ask(Ask::Append { at }, DerivedRun { stage: Stage::Appending { at, answer } }),
            (Stage::Reading { .. }, Told::Overtaken(true)) => Next::Done(Err(Refusal::Overtaken)),
            (Stage::Appending { answer, .. }, Told::Done) => Next::Done(Ok(answer)),
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}

pub(super) enum PlanRead {
    Place,
    Resolve,
    Confirm,
    Judge { at: u64 },
    Check { at: u64 },
}

pub(super) enum PublishAction {
    Lateness,
    Claim { at: u64 },
    Lease,
    Ledgers,
    Append,
}

pub(super) enum DerivedWork {
    Plan(PlanRead),
    Publish(PublishAction),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match ask {
        Ask::Place => DerivedWork::Plan(PlanRead::Place),
        Ask::Resolve { .. } => DerivedWork::Plan(PlanRead::Resolve),
        Ask::Confirm { .. } => DerivedWork::Plan(PlanRead::Confirm),
        Ask::Judge { at } => DerivedWork::Plan(PlanRead::Judge { at }),
        Ask::Check { at } => DerivedWork::Plan(PlanRead::Check { at }),
        Ask::Lateness => DerivedWork::Publish(PublishAction::Lateness),
        Ask::Claim { at } => DerivedWork::Publish(PublishAction::Claim { at }),
        Ask::Lease { .. } => DerivedWork::Publish(PublishAction::Lease),
        Ask::Ledgers { .. } => DerivedWork::Publish(PublishAction::Ledgers),
        Ask::Append { .. } => DerivedWork::Publish(PublishAction::Append),
    },
))]
pub(super) fn derived_work(ask: Ask) -> DerivedWork {
    use DerivedWork as Work;

    match ask {
        Ask::Place => Work::Plan(PlanRead::Place),
        Ask::Resolve { .. } => Work::Plan(PlanRead::Resolve),
        Ask::Confirm { .. } => Work::Plan(PlanRead::Confirm),
        Ask::Judge { at } => Work::Plan(PlanRead::Judge { at }),
        Ask::Check { at } => Work::Plan(PlanRead::Check { at }),
        Ask::Lateness => Work::Publish(PublishAction::Lateness),
        Ask::Claim { at } => Work::Publish(PublishAction::Claim { at }),
        Ask::Lease { .. } => Work::Publish(PublishAction::Lease),
        Ask::Ledgers { .. } => Work::Publish(PublishAction::Ledgers),
        Ask::Append { .. } => Work::Publish(PublishAction::Append),
    }
}
