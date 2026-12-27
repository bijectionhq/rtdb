//! Where a Drop ends a database, without its I/O.
//!
//! A parked head ends at the position that it records. An Open head ends only if its log is fenced first: at the last batch that
//! the fence shows, or at a batch that Logkeeper itself counts a quorum of fenced keepers for. A quarantined head ends at the
//! held batch of its incident if a quorum corroborates that one. Every End of one Drop names another place, so the next one is
//! sent only after the head refused the one before. `verification/verus/place_run` mounts this file.

#![allow(unexpected_cfgs)]

use super::succession::EndRoute;
use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// Where an End is sent. `H` is a held batch that a quorum corroborated, and `B` a last batch.
pub enum At<H, B> {
    /// At the position that the parked head records.
    Recorded,
    Held(H),
    /// At the end that the fence of an undisputed segment shows. `None`: nothing was appended to it.
    Fenced(Option<B>),
    /// At a batch that may be the last one of a disputed segment, or before that segment where the fence found it empty.
    /// Logkeeper refuses a batch that no quorum of fenced keepers holds.
    Disputed(Option<B>),
}

/// One act of the Drop.
pub enum Act<H, B> {
    /// Ask a quorum whether the held batch of the incident bounds the segment.
    Corroborate,
    /// Fence the segment of a head that no writer can park, and read its last batch.
    Fence,
    /// Fence the disputed segment, and collect the batches that may be its last one.
    Dispute,
    End(At<H, B>),
}

/// What came of an act. `F` says why one failed.
pub enum Told<H, B, O, F> {
    /// `None`: no quorum was seen to corroborate it.
    Corroborated(Option<H>),
    /// `late`: the database may have committed after the order was made.
    Fenced { tail: Option<B>, late: bool },
    /// The fence found the disputed segment empty.
    Bare,
    /// The last one is tried first.
    Guesses(Vec<B>),
    Ended(O),
    /// The head refused the End, because no quorum holds the batch as the last one. Nothing changed.
    NotLast,
    /// The act failed, and nothing says that it did not land.
    Failed(F),
}

pub enum Unfinished<F> {
    /// The answer belongs to another act.
    Unsettled,
    /// No Drop ends this head: it ended, or its writer has to park first.
    NotParked,
    /// The holds were read before the last commit, so the order has to be made again.
    Late,
    /// No batch was seen that a quorum of fenced keepers holds as the last one.
    NoQuorum,
    Failed(F),
}

pub enum Stage<B> {
    Corroborating,
    Fencing,
    Disputing,
    Ending,
    /// It tries a batch, and `left` are the ones that it did not try.
    Guessing { left: Vec<B> },
}

/// The End of one database, that waits for the answer to one act.
pub struct PlaceRun<B> {
    pub route: EndRoute,
    pub stage: Stage<B>,
}

pub type Turn<H, B, O, F> = Next<Act<H, B>, PlaceRun<B>, Result<O, Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the head and its segment. They have no definition, so whatever is proved holds for every history.

/// A quorum corroborates `held` as a bound of the segment that the head has.
pub uninterp spec fn corroborated<H>(held: H) -> bool;
/// The segment is fenced, and `tail` ends it.
pub uninterp spec fn last<B>(tail: Option<B>) -> bool;
/// Nothing was committed after the order read the legal holds.
pub uninterp spec fn in_order() -> bool;
/// The fence of the disputed segment found nothing in it.
pub uninterp spec fn bare() -> bool;
/// The database ended by this Drop.
pub uninterp spec fn ended<O>(outcome: O) -> bool;

pub open spec fn answered<H, B, O, F>(act: Act<H, B>, told: Told<H, B, O, F>) -> bool {
    match (act, told) {
        (Act::Corroborate, Told::Corroborated(held)) => held matches Some(held) ==> corroborated(held),
        (Act::Fence, Told::Fenced { tail, late }) => last(tail) && (!late ==> in_order()),
        (Act::Dispute, Told::Bare) => bare(),
        (Act::Dispute, Told::Guesses(_)) => true,
        (Act::End(_), Told::Ended(outcome)) => ended(outcome),
        (Act::End(At::Disputed(Some(_))), Told::NotLast) => true,
        (_, Told::Failed(_)) => true,
        _ => false,
    }
}

pub open spec fn next<H, B, O, F>(act: Act<H, B>, route: EndRoute, stage: Stage<B>) -> Turn<H, B, O, F> {
    Next::Ask(act, PlaceRun { route, stage })
}

pub open spec fn fails<H, B, O, F>(why: Unfinished<F>) -> Turn<H, B, O, F> { Next::Done(Err(why)) }

/// `out` tries the last one of `left` and keeps the others, or says that no quorum was seen.
pub open spec fn tries<H, B, O, F>(out: Turn<H, B, O, F>, route: EndRoute, left: Seq<B>) -> bool {
    if left.len() == 0 {
        out == fails::<H, B, O, F>(Unfinished::NoQuorum)
    } else {
        out matches Next::Ask(Act::End(At::Disputed(Some(batch))), run) && batch == left.last() && run.route == route
            && (run.stage matches Stage::Guessing { left: rest } && rest@ == left.drop_last())
    }
}

impl<B> PlaceRun<B> {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<H>(self, act: Act<H, B>) -> bool {
        match (self.stage, act) {
            (Stage::Corroborating, Act::Corroborate) => self.route is Disputed,
            (Stage::Fencing, Act::Fence) => self.route is LastHot,
            (Stage::Disputing, Act::Dispute) => self.route is Disputed,
            (Stage::Ending, Act::End(at)) => match at {
                At::Recorded => self.route is Parked,
                At::Held(held) => self.route is Disputed && corroborated(held),
                At::Fenced(tail) => self.route is LastHot && last(tail) && in_order(),
                At::Disputed(batch) => self.route is Disputed && batch is None && bare(),
            },
            (Stage::Guessing { .. }, Act::End(At::Disputed(Some(_)))) => self.route is Disputed,
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        match self.stage {
            Stage::Corroborating => (2, 0),
            Stage::Fencing | Stage::Disputing => (1, 0),
            Stage::Ending => (0, 0),
            Stage::Guessing { left } => (0, left@.len()),
        }
    }
}

impl<H, B, O, F> Law<Act<H, B>, Told<H, B, O, F>, Result<O, Unfinished<F>>> for PlaceRun<B> {
    type Goal = EndRoute;

    open spec fn goal(&self) -> EndRoute { self.route }

    open spec fn awaits(&self, request: Act<H, B>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<H, B>, answer: Told<H, B, O, F>) -> bool { answered(request, answer) }

    /// The caller is told an End only where one landed.
    open spec fn meets(goal: EndRoute, end: Result<O, Unfinished<F>>) -> bool {
        match end {
            Ok(outcome) => ended(outcome) && !(goal is Refused),
            Err(_) => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Ends the head by `route`. `held` says that the incident holds a batch of the segment that the head has, and that the Drop
/// was ordered.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act<H, B>, Told<H, B, O, F>, Result<O, Unfinished<F>>, PlaceRun<B>>(out, route),
        out == match route {
            EndRoute::Parked => next::<H, B, O, F>(Act::End(At::Recorded), route, Stage::Ending),
            EndRoute::Disputed => if held {
                next::<H, B, O, F>(Act::Corroborate, route, Stage::Corroborating)
            } else {
                next::<H, B, O, F>(Act::Dispute, route, Stage::Disputing)
            },
            EndRoute::LastHot => next::<H, B, O, F>(Act::Fence, route, Stage::Fencing),
            EndRoute::Refused => fails::<H, B, O, F>(Unfinished::NotParked),
        },
))]
pub fn begin<H, B, O, F>(route: EndRoute, held: bool) -> Turn<H, B, O, F> {
    match route {
        EndRoute::Parked => Next::Ask(Act::End(At::Recorded), PlaceRun { route, stage: Stage::Ending }),
        EndRoute::Disputed => if held {
            Next::Ask(Act::Corroborate, PlaceRun { route, stage: Stage::Corroborating })
        } else {
            Next::Ask(Act::Dispute, PlaceRun { route, stage: Stage::Disputing })
        },
        EndRoute::LastHot => Next::Ask(Act::Fence, PlaceRun { route, stage: Stage::Fencing }),
        EndRoute::Refused => Next::Done(Err(Unfinished::NotParked)),
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures tries(out, route, left@)))]
fn guess<H, B, O, F>(route: EndRoute, left: Vec<B>) -> Turn<H, B, O, F> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost all = left@; }
    let mut left = left;
    let last = left.pop();
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { if all.len() > 0 { assert(left@ =~= all.drop_last()); } }
    match last {
        Some(batch) => Next::Ask(Act::End(At::Disputed(Some(batch))), PlaceRun { route, stage: Stage::Guessing { left } }),
        None => Next::Done(Err(Unfinished::NoQuorum)),
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<B> PlaceRun<B> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<H, B>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<H, B>, Told<H, B, O, F>, Result<O, Unfinished<F>>, PlaceRun<B>>(out, self.route),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                // The End can have landed, so no other one is sent. The caller reads the head.
                (_, Told::Failed(why)) => out == fails::<H, B, O, F>(Unfinished::Failed(why)),
                (Stage::Corroborating, Told::Corroborated(Some(held))) =>
                    out == next::<H, B, O, F>(Act::End(At::Held(held)), self.route, Stage::Ending),
                (Stage::Corroborating, Told::Corroborated(None)) =>
                    out == next::<H, B, O, F>(Act::Dispute, self.route, Stage::Disputing),
                (Stage::Fencing, Told::Fenced { tail, late }) => out == if late {
                    fails::<H, B, O, F>(Unfinished::Late)
                } else {
                    next::<H, B, O, F>(Act::End(At::Fenced(tail)), self.route, Stage::Ending)
                },
                (Stage::Disputing, Told::Bare) =>
                    out == next::<H, B, O, F>(Act::End(At::Disputed(None)), self.route, Stage::Ending),
                (Stage::Disputing, Told::Guesses(left)) => tries(out, self.route, left@),
                (Stage::Guessing { left }, Told::NotLast) => tries(out, self.route, left@),
                (Stage::Ending | Stage::Guessing { .. }, Told::Ended(outcome)) =>
                    out == Next::<Act<H, B>, PlaceRun<B>, Result<O, Unfinished<F>>>::Done(Ok(outcome)),
                _ => out == fails::<H, B, O, F>(Unfinished::Unsettled),
            },
    ))]
    pub fn on<H, O, F>(self, told: Told<H, B, O, F>) -> Turn<H, B, O, F> {
        let PlaceRun { route, stage } = self;
        match (stage, told) {
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Corroborating, Told::Corroborated(Some(held))) =>
                Next::Ask(Act::End(At::Held(held)), PlaceRun { route, stage: Stage::Ending }),
            (Stage::Corroborating, Told::Corroborated(None)) =>
                Next::Ask(Act::Dispute, PlaceRun { route, stage: Stage::Disputing }),
            (Stage::Fencing, Told::Fenced { tail, late }) => if late {
                Next::Done(Err(Unfinished::Late))
            } else {
                Next::Ask(Act::End(At::Fenced(tail)), PlaceRun { route, stage: Stage::Ending })
            },
            (Stage::Disputing, Told::Bare) => Next::Ask(Act::End(At::Disputed(None)), PlaceRun { route, stage: Stage::Ending }),
            (Stage::Disputing, Told::Guesses(left)) => guess(route, left),
            (Stage::Guessing { left }, Told::NotLast) => guess(route, left),
            (Stage::Ending | Stage::Guessing { .. }, Told::Ended(outcome)) => Next::Done(Ok(outcome)),
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<H, B, O, F> Plan<Act<H, B>, Told<H, B, O, F>, Result<O, Unfinished<F>>> for PlaceRun<B> {
    fn step(self, answer: Told<H, B, O, F>) -> Turn<H, B, O, F> {
        self.on(answer)
    }
}
