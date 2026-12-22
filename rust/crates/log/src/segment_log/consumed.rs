//! The keeper chain over the records a fold consumed.
//!
//! A checkpoint names a keeper chain digest, and that digest lets keepers drop the records below it. The writer looks
//! the digest up by position. The fold takes its records from verified pages, so the page also gives it the chain the
//! records stand on, and certification compares the two. Lean `RTDB.System.Compose.ImageChain`.

use logkeeper_contract::{AcceptedPage, BatchSeal, Checkpoint, Digest32, Lsn, PlainBatch, SegmentId, Tail};

/// The end of a signed packet whose last record a scan delivered. Only a verified page makes one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConsumedTo {
    segment: SegmentId,
    last: Lsn,
    chain: Digest32,
    /// Where a reader stood before the packet.
    opening: Opening,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Opening {
    last: Lsn,
    /// The segment that holds `last` and the chain there. `None` when the packet opens a segment that continues none.
    chain: Option<(SegmentId, Digest32)>,
}

impl ConsumedTo {
    /// The packet `batch` of `page` when it ends at `at`. Inside a packet the signed chain names later records too.
    pub(super) fn of(page: &AcceptedPage, batch: &PlainBatch, at: Lsn) -> Option<Self> {
        let seal = batch.seal();
        if seal.last != at { return None; }
        let chain = if seal.previous_last.0.checked_add(1) == Some(page.base.0) {
            page.previous.as_ref().map(|tail: &Tail| (tail.segment(), tail.chain()))
        } else {
            Some((page.segment, seal.previous))
        };
        Some(Self { segment: page.segment, last: at, chain: seal.chain, opening: Opening { last: seal.previous_last, chain } })
    }

    pub fn last(&self) -> Lsn { self.last }

    /// Whether this packet stands on `prior`, the last end the same fold recorded. Packets the fold took without an end
    /// leave a gap, and an empty segment between the two holds a chain of its own. Neither compares anything.
    pub fn extends(&self, prior: &Self) -> bool {
        self.last > prior.last && (self.opening.last != prior.last || self.opening.chain
            .is_none_or(|(segment, chain)| segment != prior.segment || chain == prior.chain))
    }

    /// Whether `seal` commits the packet that ends here.
    pub fn sealed_by(&self, seal: &BatchSeal) -> bool { seal.last == self.last && seal.chain == self.chain }

    /// Whether `checkpoint` can name the records this fold consumed. It cannot when it names this position under another
    /// chain, or under another segment that holds the position.
    pub fn admits(&self, checkpoint: &Checkpoint) -> bool {
        let genesis = checkpoint.genesis();
        self.admits_end(genesis.id(), genesis.base, checkpoint.through, &checkpoint.chain)
    }

    /// [`Self::admits`] for the end a fence recovered. A segment that ends below its base holds no record.
    pub fn admits_end(&self, segment: SegmentId, base: Lsn, through: Lsn, chain: &Digest32) -> bool {
        through == self.last && if segment == self.segment { *chain == self.chain } else { through < base }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: SegmentId = SegmentId(1);
    const B: SegmentId = SegmentId(2);

    fn end(segment: SegmentId, before: (u64, Option<(SegmentId, u8)>), last: u64, chain: u8) -> ConsumedTo {
        let opening = Opening { last: Lsn(before.0), chain: before.1.map(|(segment, chain)| (segment, [chain; 32])) };
        ConsumedTo { segment, last: Lsn(last), chain: [chain; 32], opening }
    }

    #[test]
    fn a_packet_extends_only_the_chain_the_fold_stands_on() {
        let prior = end(A, (0, None), 3, 7);
        assert!(end(A, (3, Some((A, 7))), 5, 8).extends(&prior));
        assert!(!end(A, (3, Some((A, 9))), 5, 8).extends(&prior));
        assert!(end(B, (3, Some((A, 7))), 5, 8).extends(&prior), "a roll carries the sealed chain");
        assert!(!end(B, (3, Some((A, 9))), 5, 8).extends(&prior));
        assert!(end(B, (3, Some((SegmentId(3), 9))), 5, 8).extends(&prior), "an empty segment lies between");
        assert!(end(A, (4, Some((A, 9))), 5, 8).extends(&prior), "the fold took record 4 without an end");
        assert!(!end(A, (0, None), 3, 7).extends(&prior));
    }

    #[test]
    fn an_image_admits_only_the_end_its_records_reach() {
        let image = end(A, (0, None), 3, 7);
        assert!(image.admits_end(A, Lsn(1), Lsn(3), &[7; 32]));
        assert!(!image.admits_end(A, Lsn(1), Lsn(3), &[8; 32]));
        assert!(!image.admits_end(A, Lsn(1), Lsn(4), &[7; 32]));
        assert!(!image.admits_end(B, Lsn(2), Lsn(3), &[7; 32]), "another segment holds position 3");
        assert!(image.admits_end(B, Lsn(4), Lsn(3), &[9; 32]), "an empty segment ends below its base");
    }
}
