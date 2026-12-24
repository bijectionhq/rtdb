//! What signatures say about a batch's commit, and what a reply that states a decision may claim from it.
//!
//! The seals passed here already verified under their segment's writer key. That the key belongs to a certified writer is
//! the caller's check. That such a writer signs only a commit that it counted is Logkeeper's contract, and Lean
//! `RTDB.Log.SignedCommits.shown_in_journal` puts the position in the journal by it. Keeper votes need nothing of a writer:
//! `HeldVotes::check` answered for them.

#![allow(unexpected_cfgs)]

use logkeeper_contract::{BatchSeal, Digest32, Lsn, SegmentId};
use crate::writer_evidence::{BatchEnd, VerifiedSeal};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// The segment that continues another from exactly `after`, with a seal of its own writer.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
pub struct Continuation {
    pub after: BatchEnd,
    pub base: Lsn,
    pub seal: VerifiedSeal,
}

/// Whether signatures show a signed decision's batch committed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
// lean-link: commit_evidence
pub enum Standing {
    Committed,
    SignedOnly,
}

/// Why a reply proves no decision.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub enum Unsettled {
    /// The writer signed another decision at the cut, or none.
    Other,
    /// The reply claims a new decision and shows no commit of it.
    Unshown,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
pub open spec fn end_of(segment: SegmentId, seal: BatchSeal, links: Seq<VerifiedSeal>, n: int) -> BatchEnd {
    if n == 0 { BatchEnd { segment, last: seal.last, chain: seal.chain } } else { links[n - 1].tip() }
}

pub open spec fn extends(segment: SegmentId, seal: BatchSeal, links: Seq<VerifiedSeal>, i: int) -> bool {
    let end = end_of(segment, seal, links, i);
    let next = links[i].value();
    &&& links[i].tip().segment == segment
    &&& next.previous_last == end.last && next.previous == end.chain && end.last.0 < next.last.0
}

pub open spec fn linked(segment: SegmentId, seal: BatchSeal, links: Seq<VerifiedSeal>) -> bool {
    forall|i: int| 0 <= i < links.len() ==> #[trigger] extends(segment, seal, links, i)
}

pub open spec fn claimed(seal: BatchSeal, links: Seq<VerifiedSeal>, n: int, at: Lsn) -> bool {
    seal.commit.0 >= at.0 || exists|i: int| 0 <= i < n && #[trigger] links[i].value().commit.0 >= at.0
}

// The successor's writer committed a record of its own segment, which
// begins immediately after the end the links reach.
pub open spec fn continued(end: BatchEnd, next: Continuation) -> bool {
    next.after == end && next.base.0 == end.last.0 + 1 && next.seal.value().commit.0 >= next.base.0
}

// The votes a quorum signed are for this batch and no other.
pub open spec fn upheld(segment: SegmentId, seal: BatchSeal, held: BatchEnd) -> bool {
    held == (BatchEnd { segment, last: seal.last, chain: seal.chain })
}

pub open spec fn connected(
    segment: SegmentId, seal: BatchSeal, links: Seq<VerifiedSeal>, next: Option<Continuation>, held: Option<BatchEnd>,
) -> bool {
    &&& linked(segment, seal, links)
    &&& (next matches Some(next) ==> continued(end_of(segment, seal, links, links.len() as int), next))
    &&& (held matches Some(held) ==> upheld(segment, seal, held))
}

/// What a frame shows whose decision commitment no longer opens.
// lean-link: commit_evidence = RTDB.Log.CommitEvidence.attests
pub open spec fn attested<C>(signed: Option<C>, committed: bool) -> Option<Standing> {
    match signed {
        Some(_) => Some(if committed { Standing::Committed } else { Standing::SignedOnly }),
        None => None,
    }
}

pub proof fn advances(segment: SegmentId, seal: BatchSeal, links: Seq<VerifiedSeal>, n: int)
    requires linked(segment, seal, links), 0 <= n <= links.len(),
    ensures seal.last.0 <= end_of(segment, seal, links, n).last.0,
    decreases n,
{
    if n > 0 {
        advances(segment, seal, links, n - 1);
        assert(extends(segment, seal, links, n - 1));
        links[n - 1].endpoint();
    }
}
}

/// Whether signatures show `at` committed, for a batch that `seal` seals in `segment`. `None` when the links do not each
/// extend the one before, `next` does not continue the last, or `held`, the end a quorum's votes hold, is not this batch's:
/// such a proof is refused, never read as a weaker one.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.is_some() == connected(segment, *seal, links@, next, held),
    out matches Some(shown) ==>
        shown == (claimed(*seal, links@, links@.len() as int, at) || next.is_some() || held.is_some()),
    // What a caller relies on: a signed commit at or above `at`, a
    // successor whose own first record lies past `at`, or a quorum
    // that holds the batch.
    out == Some(true) && at.0 <= seal.last.0 ==>
        claimed(*seal, links@, links@.len() as int, at)
        || (next matches Some(next) && at.0 < next.base.0 <= next.seal.value().commit.0)
        || (held matches Some(held) && held.segment == segment && held.last == seal.last && held.chain == seal.chain),
))]
pub fn shown(
    segment: SegmentId, seal: &BatchSeal, links: &[VerifiedSeal], next: Option<Continuation>, held: Option<BatchEnd>, at: Lsn,
) -> Option<bool> {
    let mut end = BatchEnd { segment, last: seal.last, chain: seal.chain };
    if let Some(held) = &held {
        let exact = held.segment.0 == segment.0 && held.last.0 == seal.last.0 && held.chain == seal.chain;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { if exact { assert(held.chain =~= seal.chain); } }
        if !exact { return None; }
    }
    let mut committed = seal.commit.0 >= at.0;
    let mut i = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= links@.len(),
            end == end_of(segment, *seal, links@, i as int),
            end.segment == segment,
            committed == claimed(*seal, links@, i as int, at),
            forall|j: int| 0 <= j < i ==> #[trigger] extends(segment, *seal, links@, j),
        decreases links@.len() - i,
    ))]
    while i < links.len() {
        let link = &links[i];
        if link.segment_id().0 != segment.0 || !link.seal().links_after(end.last, &end.chain) {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { assert(!extends(segment, *seal, links@, i as int)); }
            return None;
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(extends(segment, *seal, links@, i as int));
            if link.value().commit.0 >= at.0 { assert(links@[i as int].value().commit.0 >= at.0); }
        }
        committed = committed || link.seal().commit.0 >= at.0;
        end = link.end();
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { advances(segment, *seal, links@, links@.len() as int); }
    let Some(next) = next else { return Some(committed || held.is_some()); };
    let exact = next.after.segment.0 == end.segment.0 && next.after.last.0 == end.last.0 && next.after.chain == end.chain;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { if exact { assert(next.after.chain =~= end.chain); } }
    if !exact || next.base.0 == 0 || next.base.0 - 1 != end.last.0 || next.seal.seal().commit.0 < next.base.0 {
        return None;
    }
    Some(true)
}

/// What a reply's decision may claim. `signed` is the decision commitment in the authenticated frame at the reply's cut,
/// `stated` the commitment of what the reply says and the caller sent, and `shown` what [`shown`] answered for that frame.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out is Ok ==> signed == Some(*stated),
    (out matches Ok(Standing::Committed)) == (signed == Some(*stated) && shown),
    (out matches Ok(Standing::SignedOnly)) == (signed == Some(*stated) && !shown && replayed),
    (out matches Err(Unsettled::Other)) == (signed != Some(*stated)),
))]
pub fn settle(signed: Option<Digest32>, stated: &Digest32, shown: bool, replayed: bool) -> Result<Standing, Unsettled> {
    let same = match &signed {
        None => false,
        Some(signed) => {
            let same = *signed == *stated;
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { if same { assert(*signed =~= *stated); } }
            same
        }
    };
    if !same { return Err(Unsettled::Other); }
    if shown { return Ok(Standing::Committed); }
    if replayed { Ok(Standing::SignedOnly) } else { Err(Unsettled::Unshown) }
}

/// What a frame shows once the salt of its decision is gone. `signed` is the decision commitment in the authenticated frame,
/// and `shown` what [`shown`] answered for that frame. A frame that commits to no decision shows none.
///
/// Nothing here names a key, a request or an outcome: the commitment no longer opens, so two decisions at one cut would
/// give the same answer.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == attested(signed, shown)))]
pub fn attests(signed: Option<Digest32>, shown: bool) -> Option<Standing> {
    match signed {
        None => None,
        Some(_) => Some(if shown { Standing::Committed } else { Standing::SignedOnly }),
    }
}
