//! The keeper chain over the records a fold consumed.
//!
//! A checkpoint names a keeper chain digest, and that digest lets keepers drop the records below it. The writer looks
//! the digest up by position. The fold takes its records from verified pages, or from a group whose packets a quorum
//! acknowledged to this writer. The page or the packet also gives it the chain the records stand on, and certification
//! compares the two. Lean `RTDB.System.Compose.ImageChain`.

use logkeeper_contract::{AcceptedPage, BatchSeal, Checkpoint, Digest32, Lsn, PlainBatch, Predecessor, SegmentId, SegmentRef, Tail};

use super::PacketSettlement;
use super::image_end::{self, PacketEnd, PacketStart, StartChain};
use crate::seat::Stand;

/// The end of a signed packet whose records a fold took. A verified page, a verified
/// acknowledgement or the checked seal of a restore record makes one.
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

    /// The packet a quorum acknowledged to the seat that sent it. The seat bound the packet to the records it prepared
    /// (`SeatedLog::settle_prepared`), so a writer that applies those records stands here without reading them back.
    pub fn acknowledged(packet: &PacketSettlement) -> Option<Self> {
        let claim = packet.receipt.expectation();
        let (previous, chain) = claim.commitment().sealed_chain()?;
        let segment = &packet.stand.segment;
        let opening = if claim.at() == segment.genesis.base { below(&packet.stand) } else { Some((segment.id, previous)) };
        Some(Self {
            segment: segment.id, last: claim.last(), chain,
            opening: Opening { last: Lsn(claim.at().0.checked_sub(1)?), chain: opening },
        })
    }

    /// The packet of one record that a restore committed on `segment`. The restore holds the seal against the fence that
    /// closed the segment before it stands here.
    pub fn restored(segment: &SegmentRef, seal: &BatchSeal) -> Self {
        let opens = seal.previous_last.0.checked_add(1) == Some(segment.genesis.base.0);
        Self {
            segment: segment.id, last: seal.last, chain: seal.chain,
            opening: Opening { last: seal.previous_last, chain: (!opens).then_some((segment.id, seal.previous)) },
        }
    }

    pub fn last(&self) -> Lsn { self.last }

    /// Whether `other` is the end of the same packet, read again.
    pub fn is(&self, other: &Self) -> bool {
        (self.segment, self.last, self.chain) == (other.segment, other.last, other.chain)
    }

    /// Whether this packet stands on `prior`, the last end the same fold recorded. Packets the fold took without an end
    /// leave a gap, and an empty segment between the two holds a chain of its own. Neither compares anything.
    pub fn extends(&self, prior: &Self) -> bool {
        let opens = match self.opening.chain {
            Some((segment, chain)) => StartChain::Of { segment: segment.0, chain },
            None => StartChain::Fresh,
        };
        image_end::continues(self.end(), PacketStart { last: self.opening.last.0, opens }, prior.end())
    }

    fn end(&self) -> PacketEnd { PacketEnd { segment: self.segment.0, last: self.last.0, chain: self.chain } }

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
        image_end::names(self.end(), segment.0, base.0, through.0, *chain)
    }
}

/// Where the records below a seat's segment end. The empty segments the seat rolled through hold none.
fn below(stand: &Stand) -> Option<(SegmentId, Digest32)> {
    let mut segment = &stand.segment;
    for _ in 0..=stand.tail.len() {
        match &segment.genesis.predecessor {
            Predecessor::Segment { id, base, end, chain, .. } => {
                let empty = end.0.checked_add(1) == Some(base.0);
                match stand.tail.iter().find(|before| empty && before.id == *id) {
                    Some(before) => segment = before,
                    None => return Some((*id, *chain)),
                }
            }
            Predecessor::Checkpoint(checkpoint) => return Some((checkpoint.genesis().id(), checkpoint.chain)),
            Predecessor::Empty | Predecessor::Root { .. } => return None,
        }
    }
    None
}

/// Where a fold's records end on the keeper chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ImageEnd {
    /// The fold took no record. It is the state it opened, which another certificate covers.
    Opened,
    Packet(ConsumedTo),
    /// The fold took a record that no packet end names.
    Unnamed,
}

impl ImageEnd {
    pub fn packet(&self) -> Option<ConsumedTo> {
        match self {
            Self::Packet(end) => Some(*end),
            Self::Opened | Self::Unnamed => None,
        }
    }

    /// Whether `checkpoint` can name this image ([`ConsumedTo::admits`]). An image that no packet names is refused.
    pub fn admits(&self, checkpoint: &Checkpoint) -> bool {
        match self {
            Self::Opened => true,
            Self::Packet(end) => end.admits(checkpoint),
            Self::Unnamed => false,
        }
    }

    /// [`Self::admits`] for the end a fence recovered. A segment that ends below its base took no record of this image,
    /// and what it continues names the image.
    pub fn admits_end(&self, segment: SegmentId, base: Lsn, through: Lsn, chain: &Digest32) -> bool {
        match self {
            Self::Opened => true,
            Self::Packet(end) => end.admits_end(segment, base, through, chain),
            Self::Unnamed => through < base,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_image_that_no_packet_names_certifies_nothing_but_an_empty_segment() {
        let chain = [7; 32];
        assert!(!ImageEnd::Unnamed.admits_end(A, Lsn(1), Lsn(3), &chain));
        assert!(ImageEnd::Unnamed.admits_end(A, Lsn(4), Lsn(3), &chain));
        assert!(ImageEnd::Opened.admits_end(A, Lsn(1), Lsn(3), &chain));
        let packet = ImageEnd::Packet(end(A, (0, None), 3, 7));
        assert!(packet.admits_end(A, Lsn(1), Lsn(3), &chain) && !packet.admits_end(A, Lsn(1), Lsn(3), &[8; 32]));
    }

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
