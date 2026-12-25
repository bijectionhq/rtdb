//! Which evidence shows that a record committed, without the reads.
//!
//! A writer signs a batch before a quorum holds it, so a seal shows a commit only by the position that it states as
//! committed. There are five ways to such a statement, from the batch's own seal to the votes of its keepers. A record is
//! told as shown only by a way that reaches it, and as not shown only after all five answered. When none reaches it and one
//! could not be read, whether a signature shows it is not known.
//! `verification/verus/shown_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

/// A way to show that the record committed.
#[derive(Clone, Copy)]
pub enum By {
    /// The seal that the batch has.
    Own,
    /// The same batch, signed again by a writer that still holds the segment.
    Again,
    /// Later seals of the segment that link onto it.
    Links,
    /// The writer of the segment that continues the last of them.
    Successor,
    /// The votes of the segment's keepers, stored before it was fenced.
    Votes,
}

/// Ask whether the record at `at` is shown by this way.
pub struct Ask {
    pub by: By,
    pub at: u64,
}

pub enum Told<E> {
    /// How far the signed statement reaches. `None` where there is none.
    Commit(Option<u64>),
    /// Whether the way reaches the record.
    Reaches(bool),
    /// The way could not be read. Another may still reach the record.
    Unread,
    /// A seal that is needed does not link onto the one before it.
    Broken,
    Failed(E),
}

/// What the search found.
#[derive(Clone, Copy)]
pub enum Found {
    By(By),
    /// Every way answered, and none reaches the record.
    Nowhere,
    /// No way that answered reaches the record, and one did not answer.
    NotKnown,
}

pub enum Refusal<E> {
    Failed(E),
    /// The evidence contradicts itself.
    Broken,
    /// An answer belongs to another step.
    Stray,
}

/// The search for what shows the record at `at`, waiting for the answer of one way.
pub struct ShownRun {
    at: u64,
    by: By,
    /// A way before this one could not be read.
    unread: bool,
}

type End<E> = Result<Found, Refusal<E>>;
type Step<E> = Next<Ask, ShownRun, End<E>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the log. They have no definition, so whatever is proved holds for every history.

/// The record at this position committed.
pub uninterp spec fn committed(at: u64) -> bool;
/// This way shows the record at this position.
pub uninterp spec fn shows(by: By, at: u64) -> bool;
/// The read of this way for the record at this position failed.
pub uninterp spec fn missed(by: By, at: u64) -> bool;

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match told {
        Told::Commit(reach) => (ask.by is Own || ask.by is Again)
            && (shows(ask.by, ask.at) <==> (reach matches Some(commit) && ask.at <= commit))
            && (shows(ask.by, ask.at) ==> committed(ask.at)),
        Told::Reaches(yes) => !(ask.by is Own || ask.by is Again) && shows(ask.by, ask.at) == yes
            && (yes ==> committed(ask.at)),
        Told::Unread => missed(ask.by, ask.at),
        Told::Broken => ask.by is Links,
        Told::Failed(_) => true,
    }
}

/// The ways before `by` were asked and did not reach the record.
pub open spec fn silent_before(by: By, at: u64) -> bool {
    &&& !(by is Own) ==> !shows(By::Own, at)
    &&& by is Links || by is Successor || by is Votes ==> !shows(By::Again, at)
    &&& by is Successor || by is Votes ==> !shows(By::Links, at)
    &&& by is Votes ==> !shows(By::Successor, at)
}

impl ShownRun {
    pub closed spec fn sought(self) -> u64 { self.at }

    pub closed spec fn asks(self, ask: Ask) -> bool {
        &&& ask.at == self.at && ask.by == self.by
        &&& if self.unread { exists|by: By| #[trigger] missed(by, self.at) } else { silent_before(self.by, self.at) }
    }

    pub closed spec fn rest(self) -> nat {
        match self.by { By::Own => 4, By::Again => 3, By::Links => 2, By::Successor => 1, By::Votes => 0 }
    }
}

pub open spec fn true_of<E>(at: u64, end: End<E>) -> bool {
    match end {
        Ok(Found::By(by)) => shows(by, at) && committed(at),
        Ok(Found::Nowhere) => forall|by: By| !(#[trigger] shows(by, at)),
        Ok(Found::NotKnown) => exists|by: By| #[trigger] missed(by, at),
        Err(Refusal::Stray) => false,
        Err(_) => true,
    }
}

impl<E> Law<Ask, Told<E>, End<E>> for ShownRun {
    type Goal = u64;

    open spec fn goal(&self) -> u64 { self.sought() }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(at: u64, end: End<E>) -> bool { true_of(at, end) }

    open spec fn left(&self) -> (nat, nat) { (self.rest(), 0) }
}

} // verus!

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures leads::<Ask, Told<E>, End<E>, ShownRun>(out, at),
))]
pub fn begin<E>(at: u64) -> Step<E> {
    Next::Ask(Ask { by: By::Own, at }, ShownRun { at, by: By::Own, unread: false })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<E> Plan<Ask, Told<E>, End<E>> for ShownRun {
    fn step(self, answer: Told<E>) -> Step<E> {
        let ShownRun { at, by, unread } = self;
        let mut unread = unread;
        let shown = match (by, answer) {
            (_, Told::Failed(why)) => return Next::Done(Err(Refusal::Failed(why))),
            (_, Told::Unread) => {
                unread = true;
                false
            }
            (By::Links, Told::Broken) => return Next::Done(Err(Refusal::Broken)),
            (By::Own | By::Again, Told::Commit(reach)) => match reach {
                Some(commit) => at <= commit,
                None => false,
            },
            (By::Links | By::Successor | By::Votes, Told::Reaches(yes)) => yes,
            _ => return Next::Done(Err(Refusal::Stray)),
        };
        if shown { return Next::Done(Ok(Found::By(by))); }
        let by = match by {
            By::Own => By::Again,
            By::Again => By::Links,
            By::Links => By::Successor,
            By::Successor => By::Votes,
            By::Votes => return Next::Done(Ok(if unread { Found::NotKnown } else { Found::Nowhere })),
        };
        Next::Ask(Ask { by, at }, ShownRun { at, by, unread })
    }
}

/// Whether a seal of the segment that begins at `base` shows how the segment before it ended. Its writer signs a commit of a
/// record of its own only after that end was fixed. `onto` says that the segment continues that very end.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == (onto && base <= commit)))]
pub fn fixes_the_end(commit: u64, base: u64, onto: bool) -> bool { onto && commit >= base }

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    /// The last record of the batch that is reached after `count` links.
    pub open spec fn batch_end(sealed: u64, links: Seq<u64>, count: int) -> u64 {
        if count <= 0 { sealed } else { links[count - 1] }
    }
}

/// How many links lead from the batch that ends at `sealed` to the one that ends at `kept`, for which the votes were stored.
/// `links` are the ends of the later batches. `None` where none of them ends there: votes for another batch show nothing.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out matches Some(count) ==> count <= links@.len() && batch_end(sealed, links@, count as int) == kept
            && forall|i: int| 0 <= i < count ==> #[trigger] batch_end(sealed, links@, i) != kept,
        out is None ==> forall|i: int| 0 <= i <= links@.len() ==> #[trigger] batch_end(sealed, links@, i) != kept,
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
pub fn links_to_votes(kept: u64, sealed: u64, links: &[u64]) -> Option<usize> {
    if kept == sealed { return Some(0); }
    let mut passed = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            passed <= links@.len(),
            forall|i: int| 0 <= i <= passed ==> #[trigger] batch_end(sealed, links@, i) != kept,
        decreases links@.len() - passed,
    ))]
    while passed < links.len() {
        let end = links[passed];
        passed += 1;
        if end == kept { return Some(passed); }
    }
    None
}
