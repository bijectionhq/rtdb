//! The keeper chain over the records a fold consumed.
//!
//! A checkpoint names a keeper chain digest, and that digest lets keepers drop the records below it. The writer looks
//! the digest up by position. The fold takes its records from verified pages, or from a group whose packets a quorum
//! acknowledged to this writer. The page or the packet also gives it the chain the records stand on, and certification
//! compares the two. Lean `RTDB.System.Compose.ImageChain`.
//!
//! This file reads the ends out of Logkeeper's evidence. [`packet_end`](super::packet_end) says under contract what an
//! end is and compares two of them.

use {logkeeper_proto::{AcceptedPage, Predecessor, SegmentRef, Tail}, logkeeper_contract::{BatchSeal, Checkpoint, Digest32, Lsn, PlainBatch, SegmentId}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod consumed_w36_step;
use consumed_w36_step::{Below, below_segment};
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

/// What the genesis of `segment` says stands below it, where `tail` holds the segments the seat rolled through.
fn stands_on<'a>(segment: &SegmentRef, tail: &'a [SegmentRef]) -> Below<&'a SegmentRef, (SegmentId, Digest32)> {
    match &segment.genesis.predecessor {
        Predecessor::Segment { id, base, end, chain, .. } => below_segment(
            tail.iter().find(|before| super::image_end::follow_empty(base.0, end.0, id.0, before.id.0)), (*id, *chain),
        ),
        Predecessor::Checkpoint(checkpoint) => Below::End((checkpoint.genesis().id(), checkpoint.chain)),
        Predecessor::Empty { .. } => Below::Nothing,
    }
}

/// Where the records below a seat's segment end. The empty segments the seat rolled through hold none.
fn below(stand: &Stand) -> Option<(SegmentId, Digest32)> {
    let mut segment = &stand.segment;
    for _ in 0..=stand.tail.len() {
        match stands_on(segment, &stand.tail) {
            Below::Empty(before) => segment = before,
            Below::End(end) => return Some(end),
            Below::Nothing => return None,
        }
    }
    None
}
