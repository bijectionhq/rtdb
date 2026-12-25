//! In which order the keys of a covered segment's records are destroyed, without the calls.
//!
//! A destroyed key takes its record with it, so everything that can still be asked for has another holder first: the birth
//! has its copy, the archive accounts for every record of the segment, and a registered root that the head names covers
//! them. Whoever stops in between leaves a prefix without keys, and the next one goes over it again.
//! `verification/verus/puncture_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

pub enum Ask {
    /// Require the copy of the birth record, if this segment can hold the birth.
    Birth,
    /// Require the archive's account of every record.
    Archive,
    /// Say whether the basis covers the segment's end for this database.
    Covers,
    /// Say whether the segment holds nothing but the record of the newest restore.
    Restore,
    /// Read the records from this position on.
    Page { from: u64 },
    /// Destroy the key of this record.
    Puncture { at: u64 },
    /// Say whether no keeper stores the segment any more.
    Nowhere,
    /// Destroy the key of the staged filter that the birth root holds outside the segment.
    Filter,
}

pub enum Told<E> {
    Done,
    Yes(bool),
    /// The page holds this many records, one at each position from the asked one on.
    Page { count: u64 },
    /// The records were not given.
    Unread(E),
    Failed(E),
}

pub enum Refusal<E> {
    /// The act failed or was refused. Whoever comes next begins again.
    Failed(E),
    /// The basis does not cover the segment.
    Basis,
    /// A page is empty or goes past the segment's end.
    Beyond,
    /// An answer belongs to another step.
    Stray,
}

/// The positions of the segment, from its first through the last that goes.
#[derive(Clone, Copy)]
pub struct Span {
    pub base: u64,
    pub through: u64,
}

enum Stage<E> {
    Birth,
    Archive,
    Covers,
    Restore,
    Page { from: u64 },
    // The page holds the records through `end`.
    Puncture { at: u64, end: u64 },
    Nowhere { unread: E },
    Filter,
}

/// The way over one segment, waiting for one answer.
pub struct PunctureRun<E> {
    span: Span,
    stage: Stage<E>,
}

type End<E> = Result<(), Refusal<E>>;
type Step<E> = Next<Ask, PunctureRun<E>, End<E>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the segment. They have no definition, so whatever is proved holds for every history.

/// The birth has a durable copy, or the segment owes none.
pub uninterp spec fn birth_kept() -> bool;
/// The archive accounts for every record of the segment.
pub uninterp spec fn archived() -> bool;
/// A registered root that the head names covers every record of the segment.
pub uninterp spec fn covered() -> bool;
/// The segment holds nothing but the record of the newest restore, whose key its opening needs.
pub uninterp spec fn restore_only() -> bool;
/// No keeper stores the segment.
pub uninterp spec fn nowhere() -> bool;
/// The key of the staged filter is destroyed, or there is none.
pub uninterp spec fn filter_gone() -> bool;
/// The key of the record at `at` is destroyed.
pub uninterp spec fn key_gone(at: u64) -> bool;

/// Nobody needs a key of this segment.
pub open spec fn may_go() -> bool { birth_kept() && archived() && covered() && !restore_only() }

pub open spec fn gone_below(span: Span, at: int) -> bool {
    forall|p: u64| span.base <= p < at ==> #[trigger] key_gone(p)
}

pub open spec fn remaining(at: u64, through: u64) -> nat { if at <= through { (through - at + 1) as nat } else { 0 } }

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Birth, Told::Done) => birth_kept(),
        (Ask::Archive, Told::Done) => archived(),
        (Ask::Covers, Told::Yes(yes)) => yes ==> covered(),
        (Ask::Restore, Told::Yes(yes)) => yes == restore_only(),
        (Ask::Page { .. }, Told::Page { .. }) => true,
        (Ask::Page { .. }, Told::Unread(_)) => true,
        (Ask::Puncture { at }, Told::Done) => key_gone(at),
        (Ask::Nowhere, Told::Yes(yes)) => yes ==> nowhere(),
        (Ask::Filter, Told::Done) => filter_gone(),
        _ => false,
    }
}

impl<E> PunctureRun<E> {
    pub closed spec fn over(self) -> Span { self.span }

    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub closed spec fn asks(self, ask: Ask) -> bool {
        let Span { base, through } = self.span;
        match (self.stage, ask) {
            (Stage::Birth, Ask::Birth) => base <= through,
            (Stage::Archive, Ask::Archive) => base <= through ==> birth_kept(),
            (Stage::Covers, Ask::Covers) => base <= through && birth_kept() && archived(),
            (Stage::Restore, Ask::Restore) => base <= through && birth_kept() && archived() && covered(),
            (Stage::Page { from }, Ask::Page { from: asked }) =>
                asked == from && may_go() && base <= from <= through && gone_below(self.span, from as int),
            (Stage::Puncture { at, end }, Ask::Puncture { at: asked }) =>
                asked == at && may_go() && base <= at <= end && end <= through && gone_below(self.span, at as int),
            (Stage::Nowhere { .. }, Ask::Nowhere) => base <= through && may_go(),
            (Stage::Filter, Ask::Filter) => base <= through && may_go() && nowhere(),
            _ => false,
        }
    }

    pub closed spec fn rest(self) -> (nat, nat) {
        let Span { base, through } = self.span;
        match self.stage {
            Stage::Birth => (remaining(base, through), 6),
            Stage::Archive => (remaining(base, through), 5),
            Stage::Covers => (remaining(base, through), 4),
            Stage::Restore => (remaining(base, through), 3),
            Stage::Page { from } => (remaining(from, through), 2),
            Stage::Puncture { at, .. } => (remaining(at, through), 1),
            Stage::Nowhere { .. } => (0, 1),
            Stage::Filter => (0, 0),
        }
    }

    /// No key goes while somebody can need it.
    pub proof fn no_needed_key_goes(self, at: u64)
        requires self.asks(Ask::Puncture { at }),
        ensures may_go(), self.over().base <= at <= self.over().through,
    {
    }
}

/// What the drop of the segment may rest on. Its own key goes with it, so no record is left that only a keeper opens.
pub open spec fn true_of<E>(span: Span, end: End<E>) -> bool {
    match end {
        Ok(_) => archived() && (span.base <= span.through ==> {
            &&& birth_kept() && covered()
            &&& restore_only() || gone_below(span, span.through + 1) || (nowhere() && filter_gone())
        }),
        Err(Refusal::Stray) => false,
        Err(_) => true,
    }
}

impl<E> Law<Ask, Told<E>, End<E>> for PunctureRun<E> {
    type Goal = Span;

    open spec fn goal(&self) -> Span { self.over() }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(span: Span, end: End<E>) -> bool { true_of(span, end) }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

} // verus!

/// The way over the segment `span`. One that ends below its first position holds no record.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, PunctureRun<E>>(out, span),
))]
pub fn begin<E>(span: Span) -> Step<E> {
    if span.base > span.through {
        Next::Ask(Ask::Archive, PunctureRun { span, stage: Stage::Archive })
    } else {
        Next::Ask(Ask::Birth, PunctureRun { span, stage: Stage::Birth })
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for PunctureRun<E> {
    #[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sums in range.")]
    fn step(self, answer: Told<E>) -> Step<E> {
        let span = self.span;
        match (self.stage, answer) {
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            (Stage::Birth, Told::Done) => Next::Ask(Ask::Archive, PunctureRun { span, stage: Stage::Archive }),
            (Stage::Archive, Told::Done) => if span.base > span.through {
                Next::Done(Ok(()))
            } else {
                Next::Ask(Ask::Covers, PunctureRun { span, stage: Stage::Covers })
            },
            (Stage::Covers, Told::Yes(true)) => Next::Ask(Ask::Restore, PunctureRun { span, stage: Stage::Restore }),
            (Stage::Covers, Told::Yes(false)) => Next::Done(Err(Refusal::Basis)),
            (Stage::Restore, Told::Yes(true)) => Next::Done(Ok(())),
            (Stage::Restore, Told::Yes(false)) =>
                Next::Ask(Ask::Page { from: span.base }, PunctureRun { span, stage: Stage::Page { from: span.base } }),
            (Stage::Page { from }, Told::Page { count }) => if count == 0 || from > span.through || count - 1 > span.through - from {
                Next::Done(Err(Refusal::Beyond))
            } else {
                Next::Ask(Ask::Puncture { at: from }, PunctureRun { span, stage: Stage::Puncture { at: from, end: from + (count - 1) } })
            },
            (Stage::Page { .. }, Told::Unread(unread)) =>
                Next::Ask(Ask::Nowhere, PunctureRun { span, stage: Stage::Nowhere { unread } }),
            (Stage::Puncture { at, end }, Told::Done) => if at >= span.through {
                Next::Done(Ok(()))
            } else if at >= end {
                Next::Ask(Ask::Page { from: at + 1 }, PunctureRun { span, stage: Stage::Page { from: at + 1 } })
            } else {
                Next::Ask(Ask::Puncture { at: at + 1 }, PunctureRun { span, stage: Stage::Puncture { at: at + 1, end } })
            },
            (Stage::Nowhere { .. }, Told::Yes(true)) => Next::Ask(Ask::Filter, PunctureRun { span, stage: Stage::Filter }),
            (Stage::Nowhere { unread }, Told::Yes(false)) => Next::Done(Err(Refusal::Failed(unread))),
            (Stage::Filter, Told::Done) => Next::Done(Ok(())),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
