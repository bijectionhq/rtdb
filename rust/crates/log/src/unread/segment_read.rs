//! The account of one segment, batch by batch, without its reads.
//!
//! Every asked position of the segment ends as opened, or the rest from one position on is given up with the evidence that
//! it can never be read again. `verification/verus/segment_account` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {super::walk::{account_true, lost, may_owe, opened}, rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

use super::walk::SegmentAccount;

/// Where one batch lies, as its seal says.
#[derive(Clone, Copy)]
pub struct Span {
    /// The batch belongs to the segment that was asked.
    pub own: bool,
    /// The last position before the batch.
    pub previous_last: u64,
    pub last: u64,
}

pub enum Ask {
    /// Open the batch that holds `at`, and look for erases up to `last`.
    Batch { at: u64, last: u64 },
    /// The batch did not open. Prove that nothing of the segment can be read from `at` on.
    Loss { at: u64 },
}

pub enum Told<E> {
    /// A batch opened. `owes_erase` is for its positions from the asked one through the last one asked about.
    Batch { span: Span, owes_erase: bool },
    /// The segment's key is gone for good.
    Retired(E),
    /// It did not open, for a reason that proves nothing.
    Closed,
    Lost(E),
}

#[derive(Clone, Copy)]
pub enum Refusal {
    /// A batch of another segment, or one that does not hold the asked position.
    OtherBatch,
    /// An answer belongs to another request.
    Stray,
}

/// An account that waits for an answer about `at`.
#[derive(Clone, Copy)]
pub struct SegmentRead {
    from: u64,
    at: u64,
    last: u64,
    owes_erase: bool,
    /// The batch at `at` did not open, and its loss is asked about.
    closed: bool,
}

type Step<E> = Next<Ask, SegmentRead, Result<SegmentAccount<E>, Refusal>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// The last batch read has this span. It has no definition, so whatever is proved holds for every segment.
pub uninterp spec fn on_batch(at: u64, span: Span) -> bool;

pub open spec fn fits_spec(at: u64, span: Span) -> bool { span.own && span.previous_last < at <= span.last }

pub open spec fn shorter(a: u64, b: u64) -> u64 { if a < b { a } else { b } }

pub ghost struct Goal {
    pub from: u64,
    /// The last position to account for.
    pub last: u64,
}

/// The positions `[from, at)` opened, and `owes_erase` speaks for all of them.
spec fn opened_so_far(from: int, at: int, owes_erase: bool) -> bool {
    &&& forall|p: int| from <= p < at ==> #[trigger] opened(p)
    &&& forall|p: int| from <= p < at && #[trigger] may_owe(p) ==> owes_erase
    &&& owes_erase ==> exists|p: int| from <= p < at && #[trigger] opened(p) && may_owe(p)
}

impl SegmentRead {
    #[verifier::type_invariant]
    closed spec fn in_the_segment(self) -> bool { self.from <= self.at <= self.last }

    spec fn aim(self) -> Goal { Goal { from: self.from, last: self.last } }

    spec fn sound(self) -> bool {
        self.from <= self.at <= self.last && opened_so_far(self.from as int, self.at as int, self.owes_erase)
    }

    spec fn rest(self) -> (nat, nat) { ((self.last - self.at) as nat, if self.closed { 0 } else { 1 }) }
}

impl<E> Law<Ask, Told<E>, Result<SegmentAccount<E>, Refusal>> for SegmentRead {
    type Goal = Goal;

    closed spec fn goal(&self) -> Goal { self.aim() }

    closed spec fn awaits(&self, request: Ask) -> bool {
        self.sound() && match request {
            Ask::Batch { at, last } => !self.closed && at == self.at && last == self.last,
            Ask::Loss { at } => self.closed && at == self.at,
        }
    }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool {
        match (request, answer) {
            (Ask::Batch { at, last }, Told::Batch { span, owes_erase }) => on_batch(at, span) && (fits_spec(at, span) ==> {
                &&& forall|p: int| at <= p <= shorter(span.last, last) ==> #[trigger] opened(p)
                &&& forall|p: int| at <= p <= shorter(span.last, last) && #[trigger] may_owe(p) ==> owes_erase
                &&& owes_erase ==> exists|p: int| at <= p <= shorter(span.last, last) && #[trigger] opened(p) && may_owe(p)
            }),
            (Ask::Batch { .. }, Told::Closed) => true,
            (Ask::Batch { at, last }, Told::Retired(evidence)) => forall|p: int| at <= p <= last ==> #[trigger] lost(evidence, p),
            (Ask::Loss { at }, Told::Lost(evidence)) => forall|p: int| at <= p ==> #[trigger] lost(evidence, p),
            _ => false,
        }
    }

    /// With true answers an account is refused only for a batch that the segment should not have.
    open spec fn meets(goal: Goal, end: Result<SegmentAccount<E>, Refusal>) -> bool {
        match end {
            Ok(account) => account_true(goal.last, goal.from, goal.last, account),
            Err(refusal) => refusal is OtherBatch
                && exists|at: u64, span: Span| #[trigger] on_batch(at, span) && !fits_spec(at, span),
        }
    }

    closed spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Whether the batch at `span` is the segment's own and holds `at`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == fits_spec(at, span)))]
pub fn fits(at: u64, span: Span) -> bool { span.own && span.previous_last < at && at <= span.last }

/// Starts the account of `[from, last]` in a segment that ends at `end`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures leads::<Ask, Told<E>, Result<SegmentAccount<E>, Refusal>, SegmentRead>(out, Goal { from, last: shorter(last, end) }),
))]
pub fn begin<E>(end: u64, from: u64, last: u64) -> Step<E> {
    let last = if last < end { last } else { end };
    if from > last { return Next::Done(Ok(SegmentAccount { through: last, unread: None, owes_erase: false })); }
    Next::Ask(Ask::Batch { at: from, last }, SegmentRead { from, at: from, last, owes_erase: false, closed: false })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl SegmentRead {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            self.sound() && (forall|p: int| self.at <= p <= self.last ==> #[trigger] lost(evidence, p))
                ==> leads::<Ask, Told<E>, Result<SegmentAccount<E>, Refusal>, SegmentRead>(out, self.aim()),
            out is Done,
    ))]
    fn give_up<E>(self, evidence: E) -> Step<E> {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { use_type_invariant(&self); }
        Next::Done(Ok(SegmentAccount { through: self.last, unread: Some((self.at, evidence)), owes_erase: self.owes_erase }))
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<E> Plan<Ask, Told<E>, Result<SegmentAccount<E>, Refusal>> for SegmentRead {
    fn step(self, answer: Told<E>) -> Step<E> {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { use_type_invariant(&self); }
        match (self.closed, answer) {
            (false, Told::Batch { span, owes_erase: owes }) => {
                if !fits(self.at, span) { return Next::Done(Err(Refusal::OtherBatch)); }
                let owes_erase = self.owes_erase || owes;
                let through = if span.last < self.last { span.last } else { self.last };
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    if self.owes_erase && self.sound() {
                        let p = choose|p: int| self.from <= p < self.at && #[trigger] opened(p) && may_owe(p);
                        assert(self.from <= p < through + 1 && opened(p) && may_owe(p));
                    }
                }
                if through >= self.last {
                    Next::Done(Ok(SegmentAccount { through: self.last, unread: None, owes_erase }))
                } else {
                    let at = through + 1;
                    Next::Ask(Ask::Batch { at, last: self.last }, SegmentRead { at, owes_erase, ..self })
                }
            }
            (false, Told::Closed) => Next::Ask(Ask::Loss { at: self.at }, SegmentRead { closed: true, ..self }),
            (false, Told::Retired(evidence)) | (true, Told::Lost(evidence)) => self.give_up(evidence),
            (false, Told::Lost(_)) | (true, Told::Batch { .. } | Told::Closed | Told::Retired(_)) => Next::Done(Err(Refusal::Stray)),
        }
    }
}
