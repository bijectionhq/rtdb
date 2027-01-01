//! Which births prove that a database's history came from an ancestor, without the reads.
//!
//! Each signed birth names its child and the database that the child took its history from. The proof is a way of such
//! births without a gap: each one is the birth of the database that the one before named.
//! `verification/verus/births_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan, contract::Law};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::leads, vstd::prelude::*};

/// Find the birth of this database.
pub struct Ask {
    pub of: u128,
}

/// What a signed birth says.
#[derive(Clone, Copy)]
pub struct Birth {
    pub child: u128,
    pub source: u128,
}

pub enum Told<E> {
    /// The signed birth, or `None` where it is gone or names no source.
    Birth(Option<Birth>),
    Failed(E),
}

pub enum Refusal<E> {
    Failed(E),
    /// The birth is that of another database.
    Foreign,
}

/// The way from a database to one of its ancestors, waiting for the birth of the database `at`.
pub struct BirthsRun {
    child: u128,
    issuer: u128,
    at: u128,
    /// How many births may still follow this one.
    more: usize,
}

/// Whether the births that were told lead to the ancestor.
type End<E> = Result<bool, Refusal<E>>;
type Step<E> = Next<Ask, BirthsRun, End<E>>;

#[cfg(verus_keep_ghost)]
verus! {

/// A signed birth says that `child` took its history from `source`. It has no definition, so whatever is proved holds for
/// every history.
pub uninterp spec fn born(child: u128, source: u128) -> bool;

/// Each database of `way` was born of the next one.
pub open spec fn linked(way: Seq<u128>) -> bool {
    forall|i: int| 0 <= i < way.len() - 1 ==> born(#[trigger] way[i], way[i + 1])
}

/// A way of births without a gap leads from `child` to `at`.
pub open spec fn reached(child: u128, at: u128) -> bool {
    exists|way: Seq<u128>| #[trigger] linked(way) && way.len() > 0 && way[0] == child && way[way.len() - 1] == at
}

proof fn stays(child: u128)
    ensures reached(child, child),
{
    let way = seq![child];
    assert(linked(way));
}

proof fn goes_on(child: u128, at: u128, source: u128)
    requires reached(child, at), born(at, source),
    ensures reached(child, source),
{
    let way = choose|way: Seq<u128>| #[trigger] linked(way) && way.len() > 0 && way[0] == child && way[way.len() - 1] == at;
    let longer = way.push(source);
    assert forall|i: int| 0 <= i < longer.len() - 1 implies born(#[trigger] longer[i], longer[i + 1]) by {
        assert(longer[i] == way[i]);
        if i < way.len() - 1 { assert(longer[i + 1] == way[i + 1]); }
    }
    assert(linked(longer));
}

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    told matches Told::Birth(Some(birth)) ==> born(birth.child, birth.source)
}

impl BirthsRun {
    pub closed spec fn sought(self) -> (u128, u128) { (self.child, self.issuer) }

    pub closed spec fn asks(self, ask: Ask) -> bool { ask.of == self.at && reached(self.child, self.at) }

    pub closed spec fn rest(self) -> nat { self.more as nat }
}

pub open spec fn true_of<E>(sought: (u128, u128), end: End<E>) -> bool { end matches Ok(true) ==> reached(sought.0, sought.1) }

impl<E> Law<Ask, Told<E>, End<E>> for BirthsRun {
    type Goal = (u128, u128);

    open spec fn goal(&self) -> (u128, u128) { self.sought() }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(sought: (u128, u128), end: End<E>) -> bool { true_of(sought, end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

/// `ancestors` is how many ancestors the head lists. The source of a regional replacement can be missing there, so the way
/// may have one birth more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, BirthsRun>(out, (child, issuer)),
))]
pub fn begin<E>(child: u128, issuer: u128, ancestors: usize) -> Step<E> {
    #[cfg(verus_keep_ghost)]
    proof! { stays(child); }
    Next::Ask(Ask { of: child }, BirthsRun { child, issuer, at: child, more: ancestors })
}

#[cfg(not(verus_keep_ghost))]
impl<E> Law<Ask, Told<E>, End<E>> for BirthsRun {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for BirthsRun {
    #[allow(clippy::arithmetic_side_effects, reason = "Verus proves the difference in range.")]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures answer matches Told::Failed(cause)
            ==> out == Next::<Ask, BirthsRun, End<E>>::Done(Err(Refusal::Failed(cause))),
    ))]
    fn step(self, answer: Told<E>) -> Step<E> {
        let BirthsRun { child, issuer, at, more } = self;
        let birth = match answer {
            Told::Failed(why) => return Next::Done(Err(Refusal::Failed(why))),
            Told::Birth(None) => return Next::Done(Ok(false)),
            Told::Birth(Some(birth)) => birth,
        };
        if birth.child != at { return Next::Done(Err(Refusal::Foreign)); }
        #[cfg(verus_keep_ghost)]
        proof! { if reached(child, at) && born(at, birth.source) { goes_on(child, at, birth.source); } }
        if birth.source == issuer { return Next::Done(Ok(true)); }
        if more == 0 { return Next::Done(Ok(false)); }
        Next::Ask(Ask { of: birth.source }, BirthsRun { child, issuer, at: birth.source, more: more - 1 })
    }
}
