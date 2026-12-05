use std::collections::VecDeque;

use rtdb_budget::kernel::DatabaseId;

pub use crate::cursor_decision::{ClaimDecision, Decision};
use crate::cursor_decision::{classify, classify_claim};

use {rtdb_budget::kernel::Digest, crate::digest::{chain_link, chain_seed, stored_frame_digest}};

pub const CHAIN_WINDOW: usize = 4096;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FrameIdentity {
    pub at: u64,
    pub prev: Digest,
    pub replay_from: Option<u64>,
    pub stored: Digest,
}

impl FrameIdentity {
    pub fn from_stored(at: u64, prev: Digest, replay_from: Option<u64>, bytes: &[u8]) -> Self {
        Self {
            at,
            prev,
            replay_from,
            stored: stored_frame_digest(bytes),
        }
    }

    pub fn chain(self) -> Digest {
        chain_link(self.prev, self.stored)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ChainEntry {
    pub chain: Digest,
    pub inert_frame: Option<Digest>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Cursor {
    database_id: DatabaseId,
    cut: u64,
    chain: Digest,
    replay_from: Option<u64>,
    window: VecDeque<ChainEntry>,
}

impl Cursor {
    pub fn new(database_id: DatabaseId) -> Self {
        Self {
            database_id,
            cut: 0,
            chain: chain_seed(database_id),
            replay_from: None,
            window: VecDeque::new(),
        }
    }

    pub fn database_id(&self) -> DatabaseId {
        self.database_id
    }

    pub fn cut(&self) -> u64 {
        self.cut
    }

    pub fn chain(&self) -> Digest {
        self.chain
    }

    pub fn replay_from(&self) -> Option<u64> {
        self.replay_from
    }

    pub fn retained_chain(&self, at: u64) -> Option<Digest> {
        if at == 0 {
            return Some(chain_seed(self.database_id));
        }
        self.retained(at).map(|entry| entry.chain)
    }

    fn retained(&self, at: u64) -> Option<ChainEntry> {
        let back = usize::try_from(self.cut.checked_sub(at)?).ok()?;
        let index = self.window.len().checked_sub(back.checked_add(1)?)?;
        self.window.get(index).copied()
    }

    fn extends_tip(&self, frame: FrameIdentity) -> bool {
        frame.prev == self.chain && frame.replay_from == self.replay_from
    }

    fn raw_overlap(&self, at: u64, stored: Digest, predecessor: Option<Digest>) -> Option<bool> {
        self.retained(at)
            .map(|expected| match expected.inert_frame {
                Some(frame) => frame == stored,
                None => predecessor.is_some_and(|prev| chain_link(prev, stored) == expected.chain),
            })
    }

    pub fn decide(&self, frame: FrameIdentity) -> Decision {
        classify(
            self.cut,
            frame.at,
            self.extends_tip(frame),
            self.retained(frame.at)
                .map(|expected| expected.inert_frame.is_none() && frame.chain() == expected.chain),
        )
    }

    /// Checks the raw offset and any retained frame identity before term admission.
    pub fn decide_raw_position(
        &self,
        at: u64,
        stored: Digest,
        predecessor: Option<Digest>,
    ) -> Decision {
        classify(
            self.cut,
            at,
            true,
            self.raw_overlap(at, stored, predecessor),
        )
    }

    /// Checks an authenticated Kafka claim before it can open a term.
    pub fn decide_claim(&self, frame: FrameIdentity) -> ClaimDecision {
        let overlap = self.raw_overlap(frame.at, frame.stored, Some(frame.prev));
        classify_claim(self.cut, frame.at, self.extends_tip(frame), overlap)
    }

    pub(crate) fn decide_inert(&self, at: u64, stored: Digest) -> Decision {
        classify(
            self.cut,
            at,
            true,
            self.retained(at)
                .map(|entry| entry.inert_frame == Some(stored)),
        )
    }

    pub(crate) fn advance(&mut self, frame: FrameIdentity, root_publish: bool) {
        self.record(
            frame.at,
            ChainEntry {
                chain: frame.chain(),
                inert_frame: None,
            },
        );
        if root_publish {
            self.replay_from = Some(frame.at);
        }
    }

    pub(crate) fn advance_inert(&mut self, at: u64, stored: Digest) {
        self.record(
            at,
            ChainEntry {
                chain: self.chain,
                inert_frame: Some(stored),
            },
        );
    }

    fn record(&mut self, at: u64, entry: ChainEntry) {
        self.cut = at;
        self.chain = entry.chain;
        if self.window.len() == CHAIN_WINDOW {
            self.window.pop_front();
        }
        self.window.push_back(entry);
    }

    pub(crate) fn from_capture(
        database_id: DatabaseId,
        cut: u64,
        chain: Digest,
        replay_from: Option<u64>,
        window: Vec<ChainEntry>,
    ) -> Option<Self> {
        let expected_window = usize::try_from(cut.min(CHAIN_WINDOW as u64)).ok()?;
        if window.len() != expected_window
            || replay_from.is_some_and(|at| at == 0 || at > cut)
            || (cut == 0 && chain != chain_seed(database_id))
            || window.last().is_some_and(|tip| tip.chain != chain)
        {
            return None;
        }
        Some(Self {
            database_id,
            cut,
            chain,
            replay_from,
            window: window.into(),
        })
    }

    pub(crate) fn chain_window(&self) -> impl Iterator<Item = ChainEntry> + '_ {
        self.window.iter().copied()
    }
}

pub fn decide(cursor: &Cursor, frame: FrameIdentity) -> Decision {
    cursor.decide(frame)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(cursor: &Cursor, bytes: &[u8]) -> FrameIdentity {
        FrameIdentity::from_stored(
            cursor.cut() + 1,
            cursor.chain(),
            cursor.replay_from(),
            bytes,
        )
    }

    #[test]
    fn kafka_claim_that_loses_the_predecessor_race_is_inert_and_retains_its_bytes() {
        let mut cursor = Cursor::new(DatabaseId([1; 32]));
        let incumbent = frame(&cursor, b"incumbent write");
        let contender = FrameIdentity::from_stored(2, incumbent.prev, None, b"stale claim");
        assert_eq!(cursor.decide_claim(contender), ClaimDecision::Gap);
        cursor.advance(incumbent, false);

        assert_eq!(cursor.decide_claim(contender), ClaimDecision::Inert);
        cursor.advance_inert(contender.at, contender.stored);
        assert_eq!(cursor.chain(), incumbent.chain());
        assert_eq!(cursor.decide_claim(contender), ClaimDecision::Duplicate);
        assert_eq!(
            cursor.decide_claim(FrameIdentity {
                stored: [0; 32],
                ..contender
            }),
            ClaimDecision::Regressed,
        );

        let retry = frame(&cursor, b"claim at the refreshed tip");
        assert_eq!(cursor.decide_claim(retry), ClaimDecision::Eligible);
        cursor.advance(retry, false);
        assert_eq!(cursor.decide_claim(retry), ClaimDecision::Duplicate);
    }

    #[test]
    fn kafka_raw_position_checks_overlap_before_term_admission() {
        let mut cursor = Cursor::new(DatabaseId([1; 32]));
        let original = frame(&cursor, b"accepted write in an older term");
        cursor.advance(original, false);
        let barrier = stored_frame_digest(b"barrier");
        cursor.advance_inert(2, barrier);

        assert_eq!(
            cursor.decide_raw_position(1, original.stored, Some(original.prev)),
            Decision::Skip,
        );
        assert_eq!(
            cursor.decide_raw_position(1, original.stored, None),
            Decision::Regressed
        );
        assert_eq!(cursor.decide_raw_position(2, barrier, None), Decision::Skip);
        assert_eq!(
            cursor.decide_raw_position(2, [0; 32], None),
            Decision::Regressed
        );
        assert_eq!(
            cursor.decide_raw_position(3, barrier, None),
            Decision::Apply
        );
        assert_eq!(cursor.decide_raw_position(4, barrier, None), Decision::Gap);
    }

    #[test]
    fn cursor_detects_a_rewrite_behind_the_tip_and_a_gap_ahead() {
        let mut cursor = Cursor::new(DatabaseId([1; 32]));
        let first = frame(&cursor, b"sealed bytes at one");
        assert_eq!(cursor.decide(first), Decision::Apply);
        cursor.advance(first, false);
        let second = frame(&cursor, b"sealed bytes at two");
        cursor.advance(second, false);

        let rewritten = FrameIdentity::from_stored(1, first.prev, None, b"different sealed bytes");
        assert_eq!(cursor.decide(first), Decision::Skip);
        assert_eq!(cursor.decide(rewritten), Decision::Regressed);
        assert_eq!(
            cursor.decide(FrameIdentity { at: 4, ..second }),
            Decision::Gap
        );
        assert_eq!(
            cursor.decide(FrameIdentity { at: 0, ..second }),
            Decision::Regressed
        );
    }

    #[test]
    fn cursor_requires_the_latest_publish_strictly_before_the_record() {
        let mut cursor = Cursor::new(DatabaseId([1; 32]));
        let root_publish = frame(&cursor, b"publish");
        assert_eq!(cursor.decide(root_publish), Decision::Apply);
        cursor.advance(root_publish, true);
        let next = frame(&cursor, b"after publish");
        assert_eq!(next.replay_from, Some(1));
        assert_eq!(cursor.decide(next), Decision::Apply);
        assert_eq!(
            cursor.decide(FrameIdentity {
                replay_from: None,
                ..next
            }),
            Decision::Regressed
        );
        assert_eq!(cursor.decide(root_publish), Decision::Skip);
    }

    #[test]
    fn cursor_retains_only_the_bounded_window() {
        let mut cursor = Cursor::new(DatabaseId([1; 32]));
        for at in 1..=CHAIN_WINDOW + 1 {
            let frame = frame(&cursor, &at.to_be_bytes());
            cursor.advance(frame, false);
        }
        assert_eq!(cursor.chain_window().count(), CHAIN_WINDOW);
        assert_eq!(cursor.retained_chain(1), None);
        assert!(cursor.retained_chain(2).is_some());
        assert_eq!(cursor.retained_chain(cursor.cut()), Some(cursor.chain()));
    }

    #[test]
    fn inert_kafka_offsets_advance_the_cut_without_invalidating_a_concurrent_writer_frame() {
        let mut cursor = Cursor::new(DatabaseId([1; 32]));
        let first = frame(&cursor, b"writer frame");
        cursor.advance(first, false);
        let writer_prev = cursor.chain();
        let barrier = stored_frame_digest(b"barrier");
        assert_eq!(cursor.decide_inert(2, barrier), Decision::Apply);
        cursor.advance_inert(2, barrier);
        assert_eq!(cursor.cut(), 2);
        assert_eq!(cursor.chain(), writer_prev);
        assert_eq!(cursor.decide_inert(2, barrier), Decision::Skip);
        assert_eq!(cursor.decide_inert(2, [0; 32]), Decision::Regressed);
        let next = FrameIdentity::from_stored(3, writer_prev, None, b"next writer frame");
        assert_eq!(cursor.decide(next), Decision::Apply);
    }
}
