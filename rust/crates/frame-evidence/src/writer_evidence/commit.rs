//! What signatures say about a batch's commit, and what a reply that states a decision may claim from it.
//!
//! The seals passed here already verified under their segment's writer key. That the key belongs to a certified writer is
//! the caller's check. That such a writer signs only a commit that it counted is Logkeeper's contract, and Lean
//! `RTDB.Log.SignedCommits.shown_in_journal` puts the position in the journal by it. Keeper votes need nothing of a writer:
//! `HeldVotes::check` answered for them.

#![allow(unexpected_cfgs)]

use logkeeper_contract::{BatchSeal, Digest32, Lsn, SegmentId};
use crate::writer_evidence::{BatchEnd, VerifiedSeal};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The segment that continues another from exactly `after`, with a seal of its own writer.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Continuation {
    pub after: BatchEnd,
    pub base: Lsn,
    pub seal: VerifiedSeal,
}

/// Whether signatures show a signed decision's batch committed.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: commit_evidence
pub enum Standing {
    Committed,
    SignedOnly,
}

/// Why a reply proves no decision.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unsettled {
    /// The writer signed another decision at the cut, or none.
    Other,
    /// The reply claims a new decision and shows no commit of it.
    Unshown,
}

#[cfg(verus_keep_ghost)]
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

/// The batch of this seal wrote `position` in its segment.
pub open spec fn wrote(link: VerifiedSeal, position: u64) -> bool {
    link.value().previous_last.0 < position <= link.value().last.0
}

/// The end of a chain never moves back from one link to a later one.
pub proof fn ends_rise(segment: SegmentId, seal: BatchSeal, links: Seq<VerifiedSeal>, i: int, j: int)
    requires linked(segment, seal, links), 0 <= i <= j <= links.len(),
    ensures end_of(segment, seal, links, i).last.0 <= end_of(segment, seal, links, j).last.0,
    decreases j,
{
    if i < j {
        ends_rise(segment, seal, links, i, j - 1);
        assert(extends(segment, seal, links, j - 1));
        links[j - 1].endpoint();
    }
}

/// The link whose batch wrote a position above the first seal. A chain that is admitted leaves no position of the
/// segment unwritten: its batches are the appends of one writer, in order.
pub proof fn written_by(segment: SegmentId, seal: BatchSeal, links: Seq<VerifiedSeal>, n: int, position: u64) -> (at: int)
    requires
        linked(segment, seal, links), 0 <= n <= links.len(),
        seal.last.0 < position <= end_of(segment, seal, links, n).last.0,
    ensures 0 <= at < n, wrote(links[at], position),
    decreases n,
{
    if n == 0 {
        0
    } else {
        assert(extends(segment, seal, links, n - 1));
        links[n - 1].endpoint();
        if position <= end_of(segment, seal, links, n - 1).last.0 {
            written_by(segment, seal, links, n - 1, position)
        } else {
            n - 1
        }
    }
}

/// No later batch of an admitted chain writes a position again.
pub proof fn written_once(segment: SegmentId, seal: BatchSeal, links: Seq<VerifiedSeal>, i: int, j: int, position: u64)
    requires linked(segment, seal, links), 0 <= i < j < links.len(), wrote(links[i], position),
    ensures !wrote(links[j], position),
{
    links[i].endpoint();
    assert(end_of(segment, seal, links, i + 1).last == links[i].value().last);
    ends_rise(segment, seal, links, i + 1, j);
    assert(extends(segment, seal, links, j));
}

/// A successor's segment begins where the chain ends. Each position from the first seal to the successor's commit was
/// written by a link, or lies in the successor's segment and in no link.
pub proof fn rolled_without_gap(
    segment: SegmentId, seal: BatchSeal, links: Seq<VerifiedSeal>, next: Continuation, position: u64,
)
    requires
        linked(segment, seal, links), continued(end_of(segment, seal, links, links.len() as int), next),
        seal.last.0 < position <= next.seal.value().commit.0,
    ensures
        (position < next.base.0) == (exists|i: int| 0 <= i < links.len() && #[trigger] wrote(links[i], position)),
{
    let n = links.len() as int;
    if position < next.base.0 {
        let at = written_by(segment, seal, links, n, position);
        assert(wrote(links[at], position));
    } else {
        assert forall|i: int| 0 <= i < n implies !#[trigger] wrote(links[i], position) by {
            links[i].endpoint();
            assert(end_of(segment, seal, links, i + 1).last == links[i].value().last);
            ends_rise(segment, seal, links, i + 1, n);
        }
    }
}
}

/// Whether signatures show `at` committed, for a batch that `seal` seals in `segment`. `None` when the links do not each
/// extend the one before, `next` does not continue the last, or `held`, the end a quorum's votes hold, is not this batch's:
/// such a proof is refused, never read as a weaker one.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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
        #[cfg(verus_keep_ghost)]
        proof! { if exact { assert(held.chain =~= seal.chain); } }
        if !exact { return None; }
    }
    let mut committed = seal.commit.0 >= at.0;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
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
            #[cfg(verus_keep_ghost)]
            proof! { assert(!extends(segment, *seal, links@, i as int)); }
            return None;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(extends(segment, *seal, links@, i as int));
            if link.value().commit.0 >= at.0 { assert(links@[i as int].value().commit.0 >= at.0); }
        }
        committed = committed || link.seal().commit.0 >= at.0;
        end = link.end();
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { advances(segment, *seal, links@, links@.len() as int); }
    let Some(next) = next else { return Some(committed || held.is_some()); };
    let exact = next.after.segment.0 == end.segment.0 && next.after.last.0 == end.last.0 && next.after.chain == end.chain;
    #[cfg(verus_keep_ghost)]
    proof! { if exact { assert(next.after.chain =~= end.chain); } }
    if !exact || next.base.0 == 0 || next.base.0 - 1 != end.last.0 || next.seal.seal().commit.0 < next.base.0 {
        return None;
    }
    Some(true)
}

/// What a reply's decision may claim. `signed` is the decision commitment in the authenticated frame at the reply's cut,
/// `stated` the commitment of what the reply says and the caller sent, and `shown` what [`shown`] answered for that frame.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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
            #[cfg(verus_keep_ghost)]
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
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == attested(signed, shown)))]
pub fn attests(signed: Option<Digest32>, shown: bool) -> Option<Standing> {
    match signed {
        None => None,
        Some(_) => Some(if shown { Standing::Committed } else { Standing::SignedOnly }),
    }
}
