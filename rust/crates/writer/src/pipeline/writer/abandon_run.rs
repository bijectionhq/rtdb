//! The order of one Abandon, without its reads and its append.
//!
//! A publication's parts are released once, and the release is kept with the bytes that it gave back. So a run looks first for a
//! release of the key and gives that answer again. It releases parts only of a key that no Publish and no discard has ended.
//! The answer waits until the payload keys that no root holds are gone from custody. A caller hears of a failure after the
//! release as open, never as if nothing had happened. A run that is dropped leaves uploaded pages that no root names, or a release
//! that the next run finds. `verification/verus/abandon_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Outcome, Plan};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_effects::plan::contract::{Law, leads};

pub enum Ask {
    /// Look for an earlier Abandon of the key.
    Prior,
    /// Refuse a key that a Publish used or that lost a part.
    Unused,
    /// Append the root without the parts, with the release.
    Release,
    /// Retire the payload keys that no root holds.
    Retire,
}

/// The release that an earlier Abandon of the key recorded.
pub struct Prior {
    /// It names the manifest that the caller asks for.
    pub same: bool,
    pub bytes: u64,
}

pub enum Told<E> {
    Prior(Option<Prior>),
    /// The answer to [`Ask::Unused`] and to [`Ask::Retire`].
    Done,
    /// How many bytes went.
    Released(Outcome<u64, E, E>),
    /// The step failed. Only [`Ask::Release`] appends, and it answers with [`Told::Released`].
    Failed(E),
}

pub enum Refusal<E> {
    /// This run released nothing.
    Failed(E),
    /// An earlier Abandon of the key released another manifest.
    Foreign,
    /// Nothing says whether this run released the parts.
    Open(E),
    /// The parts are released, and what the writer owes for that isn't finished. The next Abandon finds the release.
    Unsettled(E),
    /// An answer belongs to another request.
    Stray,
}

/// An Abandon that waits for one answer.
pub enum AbandonRun {
    Looking,
    Checking,
    Releasing,
    Settling { bytes: u64 },
}

type End<E> = Result<u64, Refusal<E>>;
type Step<E> = Next<Ask, AbandonRun, End<E>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the publication at hand. They have no definition, so whatever is proved holds for every log.

/// An Abandon of this manifest is in the log. It gave `bytes` back.
pub uninterp spec fn freed(bytes: u64) -> bool;
/// An Abandon of the key is in the log.
pub uninterp spec fn abandoned() -> bool;
/// An Abandon of the key with another manifest is in the log.
pub uninterp spec fn elsewhere() -> bool;
/// A Publish used the key, or a discard ended it.
pub uninterp spec fn used() -> bool;
/// The release of this run was applied.
pub uninterp spec fn applied() -> bool;
/// Custody holds no payload key that the root let go.
pub uninterp spec fn retired() -> bool;

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (Ask::Prior, Told::Prior(Some(prior))) => if prior.same { freed(prior.bytes) } else { elsewhere() },
        (Ask::Prior, Told::Prior(None)) => !abandoned(),
        (Ask::Prior, Told::Failed(_)) => !applied(),
        (Ask::Unused, Told::Done) => !used(),
        (Ask::Unused, Told::Failed(_)) => !applied(),
        (Ask::Release, Told::Released(outcome)) => {
            &&& outcome matches Outcome::Done(bytes) ==> freed(bytes)
            &&& (outcome is Refused || outcome is NotDone) ==> !applied()
        }
        (Ask::Retire, Told::Done) => retired(),
        (Ask::Retire, Told::Failed(_)) => true,
        _ => false,
    }
}

impl AbandonRun {
    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub open spec fn asks(self, ask: Ask) -> bool {
        match (self, ask) {
            (AbandonRun::Looking, Ask::Prior) => true,
            (AbandonRun::Checking, Ask::Unused) => !abandoned(),
            (AbandonRun::Releasing, Ask::Release) => !abandoned() && !used(),
            (AbandonRun::Settling { bytes }, Ask::Retire) => freed(bytes),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self {
            AbandonRun::Looking => 3,
            AbandonRun::Checking => 2,
            AbandonRun::Releasing => 1,
            AbandonRun::Settling { .. } => 0,
        })
    }
}

impl<E> Law<Ask, Told<E>, End<E>> for AbandonRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: End<E>) -> bool {
        match end {
            Ok(bytes) => freed(bytes) && retired(),
            Err(Refusal::Failed(_)) => !applied(),
            Err(Refusal::Foreign) => elsewhere(),
            Err(Refusal::Open(_)) => true,
            Err(Refusal::Unsettled(_)) => exists|bytes: u64| #[trigger] freed(bytes),
            Err(Refusal::Stray) => false,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

#[cfg(all(verus_keep_ghost, feature = "verus"))]
verus! {

// `rtdb_effects::plan::Outcome` is not yet opted into Cargo Verus; this external `Law` impl keeps
// `impl Plan` typechecking under Cargo Verus while `verification/verus/abandon_run` verifies it.
#[verifier::external]
impl<E> rtdb_effects::plan::contract::Law<Ask, Told<E>, End<E>> for AbandonRun {
    type Goal = ();
    open spec fn goal(&self) -> () { () }
    open spec fn awaits(&self, _request: Ask) -> bool { false }
    open spec fn answers(_request: Ask, _answer: Told<E>) -> bool { false }
    open spec fn meets(_goal: (), _end: End<E>) -> bool { true }
    open spec fn left(&self) -> (nat, nat) { (0, 0) }
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, AbandonRun>(out, ()),
))]
pub fn begin<E>() -> Step<E> { Next::Ask(Ask::Prior, AbandonRun::Looking) }

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for AbandonRun {
    fn step(self, answer: Told<E>) -> Step<E> {
        match (self, answer) {
            (AbandonRun::Looking, Told::Prior(None)) => Next::Ask(Ask::Unused, AbandonRun::Checking),
            (AbandonRun::Looking, Told::Prior(Some(Prior { same: true, bytes }))) => Next::Ask(Ask::Retire, AbandonRun::Settling { bytes }),
            (AbandonRun::Looking, Told::Prior(Some(Prior { same: false, .. }))) => Next::Done(Err(Refusal::Foreign)),
            (AbandonRun::Checking, Told::Done) => Next::Ask(Ask::Release, AbandonRun::Releasing),
            (AbandonRun::Releasing, Told::Released(outcome)) => match outcome {
                Outcome::Done(bytes) => Next::Ask(Ask::Retire, AbandonRun::Settling { bytes }),
                Outcome::Refused(why) | Outcome::NotDone(why) => Next::Done(Err(Refusal::Failed(why))),
                Outcome::Unknown(why) => Next::Done(Err(Refusal::Open(why))),
            },
            (AbandonRun::Settling { bytes }, Told::Done) => Next::Done(Ok(bytes)),
            (AbandonRun::Settling { .. }, Told::Failed(why)) => Next::Done(Err(Refusal::Unsettled(why))),
            (AbandonRun::Looking | AbandonRun::Checking, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The names of what a run asked for, whose steps answer `told`, and how it ended.
    fn run(told: Vec<Told<&'static str>>) -> (String, End<&'static str>) {
        let (mut asked, mut told, mut next) = (String::new(), told.into_iter(), begin());
        loop {
            match next {
                Next::Done(end) => return (asked, end),
                Next::Ask(ask, plan) => {
                    asked.push(match ask { Ask::Prior => 'p', Ask::Unused => 'u', Ask::Release => 'r', Ask::Retire => 'k' });
                    next = plan.step(told.next().unwrap());
                }
            }
        }
    }

    #[test]
    fn parts_are_released_once_and_the_answer_waits_for_the_cleanup() {
        let prior = |same| Told::Prior(Some(Prior { same, bytes: 7 }));
        let released = |outcome| vec![Told::Prior(None), Told::Done, Told::Released(outcome)];

        let (asked, end) = run(released(Outcome::Done(7)).into_iter().chain([Told::Done]).collect());
        assert!(asked == "purk" && matches!(end, Ok(7)));
        let (asked, end) = run(vec![prior(true), Told::Done]);
        assert!(asked == "pk" && matches!(end, Ok(7)), "a retry gets the answer of the first");
        assert!(matches!(run(vec![prior(false)]), (asked, Err(Refusal::Foreign)) if asked == "p"));
        assert!(matches!(run(vec![Told::Prior(None), Told::Failed("used")]).1, Err(Refusal::Failed("used"))));

        assert!(matches!(run(released(Outcome::NotDone("moved"))).1, Err(Refusal::Failed("moved"))));
        assert!(matches!(run(released(Outcome::Unknown("no answer"))).1, Err(Refusal::Open("no answer"))));
        let (_, end) = run(released(Outcome::Done(7)).into_iter().chain([Told::Failed("custody")]).collect());
        assert!(matches!(end, Err(Refusal::Unsettled("custody"))), "the parts are gone, whatever the cleanup does");
    }
}
