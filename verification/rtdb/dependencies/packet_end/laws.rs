//! What the end of a packet decides for the packet after it and for a checkpoint.

use crate::image_end::*;
use crate::packet_end::ConsumedTo;
use crate::{BatchSeal, Digest32, Lsn, SegmentId};
use vstd::prelude::*;

verus! {

/// A packet right after the last one, in its segment, stands on it exactly when its seal signs the chain the last one
/// ended on.
proof fn the_next_seal_continues_the_last(
    prior: ConsumedTo, next: ConsumedTo, segment: SegmentId, base: Lsn,
    below: Option<(SegmentId, Digest32)>, beside: Option<(SegmentId, Digest32)>, first: BatchSeal, second: BatchSeal,
)
    requires
        prior.commits(segment, base, below, first),
        next.commits(segment, base, beside, second),
        base.0 <= first.last.0 < second.last.0,
        second.previous_last.0 == first.last.0,
    ensures
        continues_spec(next.tip(), next.start(), prior.tip()) == (second.previous@ == first.chain@),
{
}

/// The first packet of a segment stands on the segment before it only on the chain that segment was sealed with.
proof fn a_first_packet_stands_on_the_sealed_chain(
    prior: ConsumedTo, next: ConsumedTo, segment: SegmentId, base: Lsn, sealed: SegmentId, chain: Digest32,
    below: Option<(SegmentId, Digest32)>, start: Lsn, first: BatchSeal, second: BatchSeal,
)
    requires
        prior.commits(sealed, start, below, first),
        next.commits(segment, base, Some((sealed, chain)), second),
        second.previous_last.0 + 1 == base.0,
        second.previous_last.0 == first.last.0 < second.last.0,
    ensures
        continues_spec(next.tip(), next.start(), prior.tip()) == (chain@ == first.chain@),
{
}

/// A checkpoint at the last seal of a fold names what the fold took, and no other chain does.
proof fn only_its_own_seal_names_a_packet(
    end: ConsumedTo, segment: SegmentId, base: Lsn, below: Option<(SegmentId, Digest32)>, seal: BatchSeal,
    chain: Digest32,
)
    requires
        end.commits(segment, base, below, seal),
    ensures
        names_spec(end.tip(), segment.0, base.0, seal.last.0, chain) == (chain@ == seal.chain@),
{
}

}
