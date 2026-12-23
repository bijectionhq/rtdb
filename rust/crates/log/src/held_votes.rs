//! The keeper votes that show a segment's last acknowledged append held by a quorum, stored before the segment is fenced.
//!
//! A decision's commit rests on a signed commit field, which is the writer's word, unless its reply carries these votes
//! (`rtdb_history::commit_proof`). Keepers sign them only while the segment is open, and they stay valid after the fence.
//! A seat keeps the latest set in memory ([`KeptVotes`]) and stores it before it rolls, parks or gives up its capability.
//! A takeover asks the keepers of a segment that is still open for a fresh round ([`DatabaseLog::keep_open_votes`]).
//! A drop of an open log and a declared loss collect none.
//!
//! Both are evidence and never authority. Each waits [`FENCE_WAIT`] at most, and a fence goes ahead whatever they did. So a
//! segment can end with no stored set, or with one below its last record: its writer died and the round did not succeed,
//! the store did not answer in time, or an append without a reply was recovered above the last acknowledged one. Nothing
//! can form a set afterwards. A decision there is shown by a certified writer's signed commit, or stays signed only.

use std::{future::Future, time::Duration};

use bytes::Bytes;
use logkeeper_contract::{DbRef, Head, HeldVotes, Lsn, PositionState, ReadResult, SegmentId, SegmentRef, Stamps, VerifiedAppend};
use rtdb_history::commit_proof::{MAX_HELD_BYTES, MAX_LINKS};

use crate::DatabaseLog;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod quorum_step;

/// The longest one fence waits for its segment's votes to be collected and stored.
pub const FENCE_WAIT: Duration = Duration::from_millis(250);

/// The newest segments of a database whose votes are kept. A segment lives a day unless its database parks or its writer
/// changes, and a retry is answered for a day, so older sets serve no retry of a database that stays seated.
const MAX_SEGMENTS: usize = 16;

const TAG: &[u8] = b"rtdb/held-votes/v1\0";

/// A quorum's votes for the batch of one segment that ends at `last`. Nothing is proved until [`HeldVotes::check`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeptVotes {
    pub last: Lsn,
    pub votes: HeldVotes,
}

impl KeptVotes {
    pub(crate) fn of(append: &VerifiedAppend) -> Option<Self> {
        Some(Self { last: append.end(), votes: HeldVotes::of(append)? })
    }

    /// The later of two sets of one segment, which also holds every batch of the earlier one.
    pub(crate) fn latest(held: Option<Self>, next: Self) -> Self {
        match held {
            Some(held) if !quorum_step::reaches_past(Some(held.last.0), next.last.0) => held,
            _ => next,
        }
    }
}

/// The highest position that `quorum` members of an open segment accepted.
fn quorum_end(stamps: &Stamps, quorum: usize) -> Option<Lsn> {
    let open: Vec<u64> = stamps.stamps.iter()
        .filter(|vote| matches!(vote.state, PositionState::Open))
        .map(|vote| vote.accepted.0).collect();
    quorum_step::quorum_end(&open, quorum).map(Lsn)
}

/// One database's stored sets, the segment stored last at the end.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct VoteLedger(Vec<(SegmentId, KeptVotes)>);

impl VoteLedger {
    /// Whether the ledger changed: a set at or below the segment's stored one adds nothing.
    pub(crate) fn keep(&mut self, segment: SegmentId, kept: &KeptVotes) -> bool {
        if let Some((at, (_, stored))) = self.0.iter().enumerate().find(|(_, (held, _))| *held == segment) {
            if !quorum_step::reaches_past(Some(stored.last.0), kept.last.0) { return false; }
            self.0.remove(at);
        }
        self.0.push((segment, kept.clone()));
        if self.0.len() > MAX_SEGMENTS { self.0.remove(0); }
        true
    }

    pub(crate) fn of(self, segment: SegmentId) -> Option<KeptVotes> {
        self.0.into_iter().find(|(held, _)| *held == segment).map(|(_, kept)| kept)
    }

    /// `tag | (segment u128 | last u64 | length u32 | votes)..`
    pub(crate) fn encode(&self) -> Bytes {
        let mut bytes = TAG.to_vec();
        for (segment, kept) in &self.0 {
            let mut votes = Vec::new();
            kept.votes.put(&mut votes);
            bytes.extend_from_slice(&segment.0.to_be_bytes());
            bytes.extend_from_slice(&kept.last.0.to_be_bytes());
            // `DatabaseLog::keep_votes` admits no set above `MAX_HELD_BYTES`.
            bytes.extend_from_slice(&(votes.len() as u32).to_be_bytes());
            bytes.extend_from_slice(&votes);
        }
        bytes.into()
    }

    /// The sets that [`Self::encode`] wrote. `None` for anything else, also for more sets than a ledger keeps.
    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        let mut rest = bytes.strip_prefix(TAG)?;
        let mut sets = Vec::new();
        while !rest.is_empty() {
            if sets.len() == MAX_SEGMENTS { return None; }
            let (segment, tail) = rest.split_first_chunk::<16>()?;
            let (last, tail) = tail.split_first_chunk::<8>()?;
            let (length, tail) = tail.split_first_chunk::<4>()?;
            let (votes, tail) = tail.split_at_checked(usize::try_from(u32::from_be_bytes(*length)).ok()?)?;
            let kept = KeptVotes { last: Lsn(u64::from_be_bytes(*last)), votes: HeldVotes::decode(votes)? };
            sets.push((SegmentId(u128::from_be_bytes(*segment)), kept));
            rest = tail;
        }
        Some(Self(sets))
    }
}

/// Where a database's sets are stored, beside its head's annex objects.
pub(crate) fn ledger_key(db: &DbRef) -> String {
    logkeeper::locator::head_annex_key(db, "held-votes")
}

impl DatabaseLog {
    /// Stores `kept`, of `segment`, before that segment is fenced. Waits [`FENCE_WAIT`] at most and reports no failure.
    pub(crate) async fn keep_votes(&self, segment: &SegmentRef, kept: &KeptVotes) {
        self.before_fence(segment, self.store_votes(segment, kept)).await;
    }

    /// Before a takeover fences the open segment that `head` names, asks its keepers what a quorum of them holds and stores
    /// their votes. Waits [`FENCE_WAIT`] at most, reports no failure, and does nothing over any other head.
    pub async fn keep_open_votes(&self, head: &Head) {
        let Some(segment) = head.segment() else { return };
        self.before_fence(&segment, self.collect_votes(&segment)).await;
    }

    async fn collect_votes(&self, segment: &SegmentRef) -> ReadResult<()> {
        if self.scoped_heads.is_none() { return Ok(()); }
        let quorum = self.verifier.replication().quorum();
        let stamps = self.segments.stamp(segment).await?;
        let Some(end) = quorum_end(&stamps, quorum).filter(|end| *end >= segment.genesis.base) else { return Ok(()) };
        let links = if stamps.stamps.iter().any(|vote| vote.accepted > end) {
            self.segments.seals_after(segment, end, MAX_LINKS).await?
        } else {
            Vec::new()
        };
        let Some(votes) = HeldVotes::for_end(&stamps, &links, end, quorum) else { return Ok(()) };
        self.store_votes(segment, &KeptVotes { last: end, votes }).await
    }

    async fn store_votes(&self, segment: &SegmentRef, kept: &KeptVotes) -> ReadResult<()> {
        let Some(registers) = &self.scoped_heads else { return Ok(()) };
        let mut votes = Vec::new();
        kept.votes.put(&mut votes);
        if votes.len() > MAX_HELD_BYTES { return Ok(()); }
        registers.keep_votes(segment, kept).await.map_err(crate::scoped_head::read_error)
    }

    async fn before_fence(&self, segment: &SegmentRef, store: impl Future<Output = ReadResult<()>> + Send) {
        tokio::select! {
            biased;
            stored = store => if let Err(refusal) = stored {
                tracing::debug!(segment = %format_args!("{:032x}", segment.id.0), ?refusal, "A segment is fenced without its last votes");
            },
            _ = self.monotonic.sleep(FENCE_WAIT) => {
                tracing::debug!(segment = %format_args!("{:032x}", segment.id.0), "A segment is fenced before its last votes were stored");
            }
        }
    }

    /// The votes stored for `segment`, unverified. `None` when there are none or they cannot be read.
    pub async fn kept_votes(&self, segment: &SegmentRef) -> Option<KeptVotes> {
        self.scoped_heads.as_ref()?.kept_votes(segment).await.ok().flatten()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kept(last: u64) -> KeptVotes {
        // No votes and no links: the ledger reads neither.
        KeptVotes { last: Lsn(last), votes: HeldVotes::decode(&[0, 0, 0]).unwrap() }
    }

    #[test]
    fn a_ledger_keeps_the_latest_set_of_each_of_the_newest_segments() {
        let mut ledger = VoteLedger::default();
        assert!(ledger.keep(SegmentId(1), &kept(4)));
        assert!(!ledger.keep(SegmentId(1), &kept(4)), "the same end adds nothing");
        assert!(!ledger.keep(SegmentId(1), &kept(3)), "an earlier end never replaces a later one");
        assert!(ledger.keep(SegmentId(1), &kept(9)));
        assert_eq!(VoteLedger::decode(&ledger.encode()), Some(VoteLedger(vec![(SegmentId(1), kept(9))])));
        for segment in 2..=MAX_SEGMENTS as u128 + 1 {
            assert!(ledger.keep(SegmentId(segment), &kept(20)));
        }
        let bytes = ledger.encode();
        let reopened = || VoteLedger::decode(&bytes).unwrap();
        assert_eq!(reopened().of(SegmentId(1)), None, "the oldest segment gives way");
        assert_eq!(reopened().of(SegmentId(2)), Some(kept(20)));
        assert_eq!(VoteLedger::decode(&bytes[..bytes.len() - 1]), None);
        assert_eq!(VoteLedger::decode(b""), None);
        let over = VoteLedger((0..=MAX_SEGMENTS as u128).map(|segment| (SegmentId(segment), kept(20))).collect());
        assert_eq!(VoteLedger::decode(&over.encode()), None, "no ledger keeps that many sets");
    }

    #[test]
    fn the_latest_acknowledged_end_is_the_one_kept() {
        assert_eq!(KeptVotes::latest(None, kept(4)), kept(4));
        assert_eq!(KeptVotes::latest(Some(kept(4)), kept(6)), kept(6));
        assert_eq!(KeptVotes::latest(Some(kept(6)), kept(4)), kept(6), "replies can arrive out of order");
    }
}
