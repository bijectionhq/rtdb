//! What a new writer adds to the archive's index before it serves, without the reads.
//!
//! The root that it opens can cover records of segments that are still held, and nobody indexed them for the archive. A later
//! drop asks the index for each record. So the walk ends only when each held segment has all of them there, and a packet that
//! says less than the one before stops the walk.
//! `verification/verus/prefix_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

/// Held segments are counted from the oldest, which is number 0.
pub enum Ask {
    /// Find the first record of the segment, at or below the opened root, that the archive does not have.
    Missing { segment: u64 },
    /// Read the packet that holds the record at `at`, and index it.
    Index { segment: u64, at: u64 },
}

pub enum Told<E> {
    /// The first record that is not indexed yet. `None` where all are.
    From(Option<u64>),
    Failed(E),
}

pub enum Refusal<E> {
    Failed(E),
    /// A packet ended before the record that it was read for.
    Stuck,
}

enum Stage {
    Missing,
    Index { at: u64 },
}

/// The walk over `count` held segments, waiting for one answer.
pub struct PrefixRun {
    count: u64,
    segment: u64,
    stage: Stage,
}

type End<E> = Result<(), Refusal<E>>;
type Step<E> = Next<Ask, PrefixRun, End<E>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the segments. They have no definition, so whatever is proved holds for every history.

/// The root that is opened covers the record at `at` of this segment.
pub uninterp spec fn covered(segment: u64, at: int) -> bool;
/// The archive, or this writer's own index for it, has that record.
pub uninterp spec fn indexed(segment: u64, at: int) -> bool;

pub open spec fn indexed_below(segment: u64, end: int) -> bool {
    forall|at: int| at < end && #[trigger] covered(segment, at) ==> indexed(segment, at)
}

pub open spec fn whole(segment: u64) -> bool {
    forall|at: int| #[trigger] covered(segment, at) ==> indexed(segment, at)
}

pub open spec fn all_whole(count: int) -> bool { forall|i: u64| i < count ==> #[trigger] whole(i) }

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Missing { segment }, Told::From(None)) => whole(segment),
        (Ask::Missing { segment }, Told::From(Some(first))) => indexed_below(segment, first as int),
        // An index adds what it read, from the record that was asked for.
        (Ask::Index { segment, at }, Told::From(None)) => indexed_below(segment, at as int) ==> whole(segment),
        (Ask::Index { segment, at }, Told::From(Some(next))) =>
            indexed_below(segment, at as int) ==> indexed_below(segment, next as int),
    }
}

impl PrefixRun {
    pub closed spec fn over(self) -> u64 { self.count }

    pub closed spec fn asks(self, ask: Ask) -> bool {
        &&& self.segment < self.count
        &&& all_whole(self.segment as int)
        &&& match (self.stage, ask) {
            (Stage::Missing, Ask::Missing { segment }) => segment == self.segment,
            (Stage::Index { at }, Ask::Index { segment, at: asked }) =>
                segment == self.segment && asked == at && indexed_below(segment, at as int),
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> (nat, nat) {
        (
            if self.segment < self.count { (self.count - self.segment) as nat } else { 0 },
            match self.stage { Stage::Missing => u64::MAX as nat + 1, Stage::Index { at } => (u64::MAX - at) as nat },
        )
    }
}

pub open spec fn true_of<E>(count: u64, end: End<E>) -> bool { end is Ok ==> all_whole(count as int) }

impl<E> Law<Ask, Told<E>, End<E>> for PrefixRun {
    type Goal = u64;

    open spec fn goal(&self) -> u64 { self.over() }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(count: u64, end: End<E>) -> bool { true_of(count, end) }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

} // verus!

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, PrefixRun>(out, count),
))]
pub fn begin<E>(count: u64) -> Step<E> {
    if count == 0 { return Next::Done(Ok(())); }
    Next::Ask(Ask::Missing { segment: 0 }, PrefixRun { count, segment: 0, stage: Stage::Missing })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for PrefixRun {
    #[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
    fn step(self, answer: Told<E>) -> Step<E> {
        let PrefixRun { count, segment, stage } = self;
        match (stage, answer) {
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            (_, Told::From(None)) => {
                if segment >= count || segment + 1 == count { return Next::Done(Ok(())); }
                let segment = segment + 1;
                Next::Ask(Ask::Missing { segment }, PrefixRun { count, segment, stage: Stage::Missing })
            }
            (Stage::Missing, Told::From(Some(at))) =>
                Next::Ask(Ask::Index { segment, at }, PrefixRun { count, segment, stage: Stage::Index { at } }),
            (Stage::Index { at }, Told::From(Some(next))) => {
                if next <= at { return Next::Done(Err(Refusal::Stuck)); }
                Next::Ask(Ask::Index { segment, at: next }, PrefixRun { count, segment, stage: Stage::Index { at: next } })
            }
        }
    }
}

/// The last record of a segment from `base` through `end` that a root through `opened` covers. `None` where it covers none.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out matches Some(last) ==> base <= last && last == if opened < end { opened } else { end },
        out is None ==> base > end || base > opened,
))]
pub fn covered_through(base: u64, end: u64, opened: u64) -> Option<u64> {
    let last = if opened < end { opened } else { end };
    if base > last { None } else { Some(last) }
}
