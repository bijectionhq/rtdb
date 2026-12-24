//! The keeper chain over the records a fold consumed.
//!
//! A checkpoint names a keeper chain digest, and that digest lets keepers drop the records below it. The writer looks
//! the digest up by position. The fold takes its records from verified pages, or from a group whose packets a quorum
//! acknowledged to this writer. The page or the packet also gives it the chain the records stand on, and certification
//! compares the two. Lean `RTDB.System.Compose.ImageChain`.
//!
//! This file reads the ends out of Logkeeper's evidence. [`packet_end`](super::packet_end) says under contract what an
//! end is and compares two of them.

use logkeeper_contract::{AcceptedPage, BatchSeal, Checkpoint, Digest32, Lsn, PlainBatch, Predecessor, SegmentId, SegmentRef, Tail};

use super::PacketSettlement;
pub use super::packet_end::{ConsumedTo, ImageEnd};
use crate::seat::Stand;

impl ConsumedTo {
    /// The packet `batch` of `page` when it ends at `at`. Inside a packet the signed chain names later records too.
    pub(super) fn of(page: &AcceptedPage, batch: &PlainBatch, at: Lsn) -> Option<Self> {
        let before = page.previous.as_ref().map(|tail: &Tail| (tail.segment(), tail.chain()));
        Self::read(page.segment, page.base, before, &batch.seal(), at)
    }

    /// The packet a quorum acknowledged to the seat that sent it. The seat bound the packet to the records it prepared
    /// (`SeatedLog::settle_prepared`), so a writer that applies those records stands here without reading them back.
    pub fn acknowledged(packet: &PacketSettlement) -> Option<Self> {
        let segment = &packet.stand.segment;
        Self::sent(segment.id, segment.genesis.base, below(&packet.stand), packet.receipt.expectation())
    }

    /// The packet of one record that a restore committed on `segment`. The restore holds the seal against the fence that
    /// closed the segment before it stands here.
    pub fn restored(segment: &SegmentRef, seal: &BatchSeal) -> Self {
        Self::packet(segment.id, segment.genesis.base, None, seal)
    }

    /// Whether `checkpoint` can name the records this fold consumed. It cannot when it names this position under another
    /// chain, or under another segment that holds the position.
    pub fn admits(&self, checkpoint: &Checkpoint) -> bool {
        let genesis = checkpoint.genesis();
        self.admits_end(genesis.id(), genesis.base, checkpoint.through, &checkpoint.chain)
    }
}

impl ImageEnd {
    /// Whether `checkpoint` can name this image ([`ConsumedTo::admits`]). An image that no packet names is refused.
    pub fn admits(&self, checkpoint: &Checkpoint) -> bool {
        let genesis = checkpoint.genesis();
        self.admits_named(genesis.id(), genesis.base, checkpoint.through, &checkpoint.chain)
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
