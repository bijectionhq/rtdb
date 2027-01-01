//! The order in which a root is published, without its reads and writes.
//!
//! A root's object is written first. The erase ledgers are read again after it, so a root that an entry overtook is cut
//! again and not appended. Once it is appended, the erase jobs that its files owe are armed or run, and only then does the
//! log say that the root is covered. A run that is dropped breaks no promise, so no due stands before it: it leaves an object that no
//! root names, which the collection removes, or an appended root that the next writer goes on from. `verification/verus/root_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::leads, vstd::prelude::*};

/// What tells one root from every other.
#[derive(Clone, Copy)]
pub struct Named {
    pub through: u64,
    pub root: [u8; 32],
    /// Whether files retire with it.
    pub retires: bool,
}

/// What the run asks for. `S` is the root's stored object, with whatever its append needs.
pub enum Ask<S> {
    /// Finish the erase that is owed, and drop the sketches that an erase reached.
    Prepare,
    /// Write the object of a new root.
    Stage,
    /// Read the erase ledgers again: does the root still stand on the newest entries?
    Judge { root: Named },
    /// Append the root, unless the claim on its object could end first.
    Append(S),
    /// Arm what the root's files owe, or run it, and say whether something is still owed.
    Follow { root: Named },
    /// Record that the root appended at `at` owes nothing.
    Cover { at: u64, root: Named },
    /// Tell the register of the roots.
    Register { at: u64 },
}

pub enum Told<S, E> {
    /// The answer to [`Ask::Prepare`], [`Ask::Cover`] and [`Ask::Register`].
    Done,
    /// `None` when the claim on the pages could end before the root is written.
    Staged(Option<(S, Named)>),
    Judged(bool),
    /// Where the root was appended.
    Appended(Option<u64>),
    Followed { owes: bool },
    Failed(E),
}

pub enum Refusal<E> {
    Failed(E),
    /// An answer belongs to another step.
    Stray,
}

enum Stage<S> {
    Preparing,
    Staging,
    Judging { stored: S, root: Named },
    Appending { root: Named },
    Following { at: u64, root: Named },
    Covering { at: u64, root: Named },
    Registering { at: u64, root: Named },
}

/// The publication of one root, waiting for one answer. `spare` more roots may be cut when this one is overtaken.
pub struct RootRun<S> {
    spare: usize,
    stage: Stage<S>,
}

type Step<S, E> = Next<Ask<S>, RootRun<S>, Result<Option<u64>, Refusal<E>>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the log and the ledgers at hand. They have no definition, so whatever is proved holds for every history.

/// `stored` is the object of `root`.
pub uninterp spec fn holds<S>(stored: S, root: Named) -> bool;
/// The ledgers, read after the object of `root` was written, named nothing that it lacks.
pub uninterp spec fn current(root: Named) -> bool;
/// The log holds `root` at `at`.
pub uninterp spec fn landed(at: u64, root: Named) -> bool;
/// After `root` was appended, a job was still owed to its files and was not armed.
pub uninterp spec fn owing(root: Named) -> bool;
/// The log says that `root`, appended at `at`, owes nothing.
pub uninterp spec fn covered(at: u64, root: Named) -> bool;
/// The register was told of the root at `at`.
pub uninterp spec fn registered(at: u64) -> bool;

/// The root is in the log, and the log calls it covered or an erase job is owed to it.
pub open spec fn accounted(at: u64, root: Named) -> bool { landed(at, root) && (owing(root) || covered(at, root)) }

pub open spec fn answered<S, E>(ask: Ask<S>, told: Told<S, E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Prepare, Told::Done) => true,
        (Ask::Stage, Told::Staged(staged)) => staged matches Some(staged) ==> holds(staged.0, staged.1),
        (Ask::Judge { root }, Told::Judged(stands)) => stands ==> current(root),
        (Ask::Append(stored), Told::Appended(at)) =>
            at matches Some(at) ==> forall|root: Named| #[trigger] holds(stored, root) ==> landed(at, root),
        (Ask::Follow { root }, Told::Followed { owes }) => owes == owing(root),
        (Ask::Cover { at, root }, Told::Done) => covered(at, root),
        (Ask::Register { at }, Told::Done) => registered(at),
        _ => false,
    }
}

impl<S> RootRun<S> {
    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub closed spec fn asks(self, ask: Ask<S>) -> bool {
        match (self.stage, ask) {
            (Stage::Preparing, Ask::Prepare) => true,
            (Stage::Staging, Ask::Stage) => true,
            (Stage::Judging { stored, root }, Ask::Judge { root: asked }) => asked == root && holds(stored, root),
            (Stage::Appending { root }, Ask::Append(stored)) => holds(stored, root) && current(root),
            (Stage::Following { at, root }, Ask::Follow { root: asked }) => asked == root && landed(at, root),
            (Stage::Covering { at, root }, Ask::Cover { at: place, root: asked }) =>
                place == at && asked == root && landed(at, root) && !owing(root),
            (Stage::Registering { at, root }, Ask::Register { at: place }) => place == at && accounted(at, root),
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> (nat, nat) {
        (self.spare as nat, match self.stage {
            Stage::Preparing => 6,
            Stage::Staging => 5,
            Stage::Judging { .. } => 4,
            Stage::Appending { .. } => 3,
            Stage::Following { .. } => 2,
            Stage::Covering { .. } => 1,
            Stage::Registering { .. } => 0,
        })
    }
}

impl<S, E> Law<Ask<S>, Told<S, E>, Result<Option<u64>, Refusal<E>>> for RootRun<S> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Ask<S>) -> bool { self.asks(request) }

    open spec fn answers(request: Ask<S>, answer: Told<S, E>) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: Result<Option<u64>, Refusal<E>>) -> bool {
        match end {
            Ok(Some(at)) => registered(at) && exists|root: Named| #[trigger] accounted(at, root),
            Ok(None) => true,
            Err(refusal) => !(refusal is Stray),
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

/// A root is appended only on ledgers that were read after its object was written.
pub proof fn an_overtaken_root_is_not_appended<S>(run: RootRun<S>, stored: S)
    requires run.asks(Ask::Append(stored)),
    ensures exists|root: Named| #[trigger] holds(stored, root) && current(root),
{
}

/// The log calls a root covered only once it is in the log and nothing is owed to its files.
pub proof fn a_root_that_is_owed_a_job_stays_withheld<S>(run: RootRun<S>, at: u64, root: Named)
    requires run.asks(Ask::Cover { at, root }),
    ensures landed(at, root), !owing(root),
{
}

}

/// Cuts up to `attempts` roots, one after the other, until one is appended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        leads::<Ask<S>, Told<S, E>, Result<Option<u64>, Refusal<E>>, RootRun<S>>(out, ()),
        out matches Next::Ask(_, run) ==> run.rest().0 < attempts,
))]
pub fn begin<S, E>(attempts: usize) -> Step<S, E> {
    if attempts == 0 { return Next::Done(Ok(None)); }
    Next::Ask(Ask::Prepare, RootRun { spare: attempts - 1, stage: Stage::Preparing })
}

/// Publishes a root whose object is written already, or none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires holds(stored, root),
    ensures leads::<Ask<S>, Told<S, E>, Result<Option<u64>, Refusal<E>>, RootRun<S>>(out, ()),
))]
pub fn begin_stored<S, E>(stored: S, root: Named) -> Step<S, E> {
    Next::Ask(Ask::Judge { root }, RootRun { spare: 0, stage: Stage::Judging { stored, root } })
}

#[cfg(not(verus_keep_ghost))]
impl<S, E> Law<Ask<S>, Told<S, E>, Result<Option<u64>, Refusal<E>>> for RootRun<S> {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<S, E> Plan<Ask<S>, Told<S, E>, Result<Option<u64>, Refusal<E>>> for RootRun<S> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures answer matches Told::Failed(cause)
            ==> out == Next::<Ask<S>, RootRun<S>, Result<Option<u64>, Refusal<E>>>::Done(Err(Refusal::Failed(cause))),
    ))]
    fn step(self, answer: Told<S, E>) -> Step<S, E> {
        let RootRun { spare, stage } = self;
        match (stage, answer) {
            (Stage::Preparing, Told::Done) => Next::Ask(Ask::Stage, RootRun { spare, stage: Stage::Staging }),
            (Stage::Staging, Told::Staged(Some((stored, root)))) =>
                Next::Ask(Ask::Judge { root }, RootRun { spare, stage: Stage::Judging { stored, root } }),
            (Stage::Judging { stored, root }, Told::Judged(true)) =>
                Next::Ask(Ask::Append(stored), RootRun { spare, stage: Stage::Appending { root } }),
            (Stage::Staging, Told::Staged(None))
            | (Stage::Judging { .. }, Told::Judged(false))
            | (Stage::Appending { .. }, Told::Appended(None)) => begin(spare),
            (Stage::Appending { root }, Told::Appended(Some(at))) =>
                Next::Ask(Ask::Follow { root }, RootRun { spare, stage: Stage::Following { at, root } }),
            // Without the record the root is withheld, for this writer's next root and for a successor alike.
            (Stage::Following { at, root }, Told::Followed { owes }) => if owes {
                Next::Ask(Ask::Register { at }, RootRun { spare, stage: Stage::Registering { at, root } })
            } else {
                Next::Ask(Ask::Cover { at, root }, RootRun { spare, stage: Stage::Covering { at, root } })
            },
            (Stage::Covering { at, root }, Told::Done) =>
                Next::Ask(Ask::Register { at }, RootRun { spare, stage: Stage::Registering { at, root } }),
            (Stage::Registering { at, .. }, Told::Done) => Next::Done(Ok(Some(at))),
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}

/// The steps until the record of a root is in the log.
pub(super) enum RootFiling<S> {
    Prepare,
    Stage,
    Judge,
    Append(S),
}

/// The steps that a root in the log still needs.
pub(super) enum RootSettling {
    Follow { root: Named },
    Cover { at: u64, root: Named },
    Register,
}

pub(super) enum RootWork<S> {
    File(RootFiling<S>),
    Settle(RootSettling),
}

/// Who carries a step of the run out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match ask {
        Ask::Prepare => out == RootWork::<S>::File(RootFiling::Prepare),
        Ask::Stage => out == RootWork::<S>::File(RootFiling::Stage),
        Ask::Judge { root: _ } => out == RootWork::<S>::File(RootFiling::Judge),
        Ask::Append(stored) => out == RootWork::File(RootFiling::Append(stored)),
        Ask::Follow { root } => out == RootWork::<S>::Settle(RootSettling::Follow { root }),
        Ask::Cover { at, root } => out == RootWork::<S>::Settle(RootSettling::Cover { at, root }),
        Ask::Register { at: _ } => out == RootWork::<S>::Settle(RootSettling::Register),
    },
))]
pub(super) fn root_work<S>(ask: Ask<S>) -> RootWork<S> {
    use {RootFiling as Filing, RootSettling as Settling};

    match ask {
        Ask::Prepare => RootWork::File(Filing::Prepare),
        Ask::Stage => RootWork::File(Filing::Stage),
        Ask::Judge { .. } => RootWork::File(Filing::Judge),
        Ask::Append(stored) => RootWork::File(Filing::Append(stored)),
        Ask::Follow { root } => RootWork::Settle(Settling::Follow { root }),
        Ask::Cover { at, root } => RootWork::Settle(Settling::Cover { at, root }),
        Ask::Register { .. } => RootWork::Settle(Settling::Register),
    }
}
