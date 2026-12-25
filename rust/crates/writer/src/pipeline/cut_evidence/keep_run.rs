//! In which order the packs of a segment reach the archive, without the calls.
//!
//! A log record goes once the archive names a pack that holds it. So a pack is named only after it is stored under keys that
//! last, each next pack begins where the one before ended, and "kept" is said only of what the archive's index was asked
//! about or this run named itself. A pack that the archive retired counts as kept: no retry can need its records. `verification/verus/keep_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

pub enum Ask {
    /// Say whether the segment owes a pack, where `missing` is the first record that no pack holds.
    Owes { missing: Option<u64> },
    /// Find the first of these records that no pack of the archive holds.
    Find { base: u64, through: u64 },
    /// Store the pack whose first record is `first`.
    Store { first: u64 },
    /// Make the keys durable that open the stored pack.
    Keys { first: u64, last: u64 },
    /// Name the stored pack in the archive.
    Name { first: u64, last: u64 },
}

pub enum Told<E> {
    /// The answer to [`Ask::Owes`].
    Owes(bool),
    /// The answer to [`Ask::Find`].
    Missing(Option<u64>),
    /// The last record of the stored pack.
    Stored(u64),
    Done,
    Failed(E),
}

pub enum Refusal<E> {
    Failed(E),
    /// A pack is owed that has no first record, or a stored pack ends outside of what it was asked for.
    Astray,
    /// An answer belongs to another step.
    Stray,
}

enum Stage {
    /// Before the archive was asked, when the whole segment counts as missing.
    Unasked,
    Find,
    Owes { missing: Option<u64> },
    Store { first: u64 },
    Keys { first: u64, last: u64 },
    Name { first: u64, last: u64 },
}

/// The packs of the records `base` through `through`, waiting for one answer.
pub struct KeepRun {
    base: u64,
    through: u64,
    stage: Stage,
}

type End<E> = Result<(), Refusal<E>>;
type Step<E> = Next<Ask, KeepRun, End<E>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the segment. They have no definition, so whatever is proved holds for every history.

/// The archive names a pack that holds this record, and durable keys open it. Or it retired that pack, which it does only when
/// no retry can need the record any more.
pub uninterp spec fn named(at: u64) -> bool;
/// A pack of exactly these records is stored.
pub uninterp spec fn stored(first: u64, last: u64) -> bool;
/// The keys of that pack are durable.
pub uninterp spec fn keyed(first: u64, last: u64) -> bool;
/// With this first missing record, the segment owes no pack.
pub uninterp spec fn settled(missing: Option<u64>) -> bool;

/// Every record of the segment before the first missing one is named.
pub open spec fn named_before(base: u64, through: u64, missing: Option<u64>) -> bool {
    forall|at: u64| base <= at <= through && (missing matches Some(first) ==> at < first) ==> #[trigger] named(at)
}

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Owes { missing }, Told::Owes(owes)) => owes || settled(missing),
        (Ask::Find { base, through }, Told::Missing(missing)) => named_before(base, through, missing),
        (Ask::Store { first }, Told::Stored(last)) => stored(first, last),
        (Ask::Keys { first, last }, Told::Done) => keyed(first, last),
        (Ask::Name { first, last }, Told::Done) =>
            stored(first, last) && keyed(first, last) ==> forall|at: u64| first <= at <= last ==> #[trigger] named(at),
        _ => false,
    }
}

impl KeepRun {
    pub closed spec fn span(self) -> (u64, u64) { (self.base, self.through) }

    pub closed spec fn asks(self, ask: Ask) -> bool {
        match (self.stage, ask) {
            (Stage::Unasked, Ask::Owes { missing }) => missing == Some(self.base),
            (Stage::Find, Ask::Find { base, through }) => base == self.base && through == self.through,
            (Stage::Owes { missing }, Ask::Owes { missing: asked }) =>
                asked == missing && named_before(self.base, self.through, missing),
            (Stage::Store { first }, Ask::Store { first: asked }) =>
                asked == first && named_before(self.base, self.through, Some(first)),
            (Stage::Keys { first, last }, Ask::Keys { first: from, last: to }) =>
                from == first && to == last && first <= last <= self.through && stored(first, last)
                    && named_before(self.base, self.through, Some(first)),
            (Stage::Name { first, last }, Ask::Name { first: from, last: to }) =>
                from == first && to == last && first <= last <= self.through && stored(first, last) && keyed(first, last)
                    && named_before(self.base, self.through, Some(first)),
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> (nat, nat) {
        match self.stage {
            Stage::Unasked => (u64::MAX as nat + 3, 0),
            Stage::Find => (u64::MAX as nat + 2, 0),
            Stage::Owes { missing: Some(first) } => ((u64::MAX - first) as nat + 1, 4),
            Stage::Owes { missing: None } => (0, 4),
            Stage::Store { first } => ((u64::MAX - first) as nat + 1, 3),
            Stage::Keys { first, .. } => ((u64::MAX - first) as nat + 1, 2),
            Stage::Name { first, .. } => ((u64::MAX - first) as nat + 1, 1),
        }
    }
}

/// The run ends well only where the archive settles the segment by a first missing record before which all are named.
pub open spec fn true_of<E>(span: (u64, u64), end: End<E>) -> bool {
    end is Ok ==> exists|missing: Option<u64>| #[trigger] settled(missing) && named_before(span.0, span.1, missing)
}

impl<E> Law<Ask, Told<E>, End<E>> for KeepRun {
    type Goal = (u64, u64);

    open spec fn goal(&self) -> (u64, u64) { self.span() }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(span: (u64, u64), end: End<E>) -> bool { true_of(span, end) }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

} // verus!

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, KeepRun>(out, (base, through)),
))]
pub fn begin<E>(base: u64, through: u64) -> Step<E> {
    Next::Ask(Ask::Owes { missing: Some(base) }, KeepRun { base, through, stage: Stage::Unasked })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for KeepRun {
    #[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
    fn step(self, answer: Told<E>) -> Step<E> {
        let KeepRun { base, through, stage } = self;
        let (ask, stage) = match (stage, answer) {
            (_, Told::Failed(why)) => return Next::Done(Err(Refusal::Failed(why))),
            (Stage::Unasked, Told::Owes(true)) => (Ask::Find { base, through }, Stage::Find),
            (Stage::Unasked, Told::Owes(false)) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert(named_before(base, through, Some(base)));
                    if settled(Some(base)) { assert(true_of::<E>((base, through), Ok(()))); }
                }
                return Next::Done(Ok(()));
            }
            (Stage::Find, Told::Missing(missing)) => (Ask::Owes { missing }, Stage::Owes { missing }),
            (Stage::Owes { missing }, Told::Owes(false)) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    if settled(missing) && named_before(base, through, missing) {
                        assert(true_of::<E>((base, through), Ok(())));
                    }
                }
                return Next::Done(Ok(()));
            }
            (Stage::Owes { missing: Some(first) }, Told::Owes(true)) => (Ask::Store { first }, Stage::Store { first }),
            (Stage::Owes { missing: None }, Told::Owes(true)) => return Next::Done(Err(Refusal::Astray)),
            (Stage::Store { first }, Told::Stored(last)) => {
                if last < first || last > through { return Next::Done(Err(Refusal::Astray)); }
                (Ask::Keys { first, last }, Stage::Keys { first, last })
            }
            (Stage::Keys { first, last }, Told::Done) => (Ask::Name { first, last }, Stage::Name { first, last }),
            (Stage::Name { first, last }, Told::Done) => {
                // The run made sure of both when the pack was stored. The comparison keeps the sum in range and each pack behind the
                // one before without that knowledge.
                if last < first || last > through { return Next::Done(Err(Refusal::Astray)); }
                let missing = if last == through { None } else { Some(last + 1) };
                (Ask::Owes { missing }, Stage::Owes { missing })
            }
            _ => return Next::Done(Err(Refusal::Stray)),
        };
        Next::Ask(ask, KeepRun { base, through, stage })
    }
}
