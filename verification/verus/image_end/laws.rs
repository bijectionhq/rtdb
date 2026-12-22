//! What the comparisons of an image's end decide.

use crate::image_end::*;
use vstd::prelude::*;

verus! {

/// Two checkpoints that hold a position of the image's segment and name one image carry one chain.
proof fn one_image_has_one_chain(tip: PacketEnd, base: u64, through: u64, a: [u8; 32], b: [u8; 32])
    requires
        names_spec(tip, tip.segment, base, through, a),
        names_spec(tip, tip.segment, base, through, b),
    ensures
        a@ == b@,
{
}

/// A checkpoint of another segment that holds the position never names the image.
proof fn another_segment_names_only_what_it_continues(tip: PacketEnd, segment: u128, base: u64, through: u64, chain: [u8; 32])
    requires
        segment != tip.segment,
        base <= through,
    ensures
        !names_spec(tip, segment, base, through, chain),
{
}

/// A packet right after the last one, in its segment, is taken only on its chain.
proof fn the_next_packet_starts_on_the_chain(tip: PacketEnd, prior: PacketEnd, chain: [u8; 32])
    requires
        continues_spec(tip, PacketStart { last: prior.last, opens: StartChain::Of { segment: prior.segment, chain } }, prior),
    ensures
        chain@ == prior.chain@,
{
}

}
