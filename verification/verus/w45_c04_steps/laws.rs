//! A peer frame holds the prefix that its length counts, no protobuf message opens one, and a moved leg moves its offsets.

use crate::feed_codec_w45_step::{holds_prefix, opens_delivery, prefix_bytes};
use crate::slice_w45_step::at_zero;
use vstd::prelude::*;

verus! {

fn a_counted_prefix_is_there_to_read(reply: usize)
    requires reply <= usize::MAX - 28,
{
    let carried = prefix_bytes(true);
    let bare = prefix_bytes(false);
    let whole = holds_prefix(reply + carried);
    let short = holds_prefix(bare);
    assert(whole && !short);
}

/// Field number 0 names no field, so a message begins with no zero byte.
proof fn a_delivery_opens_with_a_zero_byte(tag: u32)
    requires tag == 0x0043_4847u32,
    ensures tag >> 24u32 == 0,
{
    assert(tag >> 24u32 == 0) by (bit_vector)
        requires tag == 0x0043_4847u32;
}

fn a_tag_with_another_first_byte_opens_no_delivery(tag: u32)
    requires tag >> 24u32 != 0,
{
    let opened = opens_delivery(tag);
    proof {
        if tag == 0x0043_4847u32 { a_delivery_opens_with_a_zero_byte(tag); }
    }
    assert(!opened);
}

proof fn one_moved_leg_moves_the_offsets(starts: Seq<usize>, leg: int)
    requires 0 <= leg < starts.len(), starts[leg] != 0,
    ensures !at_zero(starts),
{
}

proof fn legs_at_zero_stay_so_in_front(starts: Seq<usize>, last: usize)
    ensures at_zero(starts.push(last)) <==> at_zero(starts) && last == 0,
{
    let all = starts.push(last);
    assert(all[starts.len() as int] == last);
    assert forall|leg: int| 0 <= leg < starts.len() implies #[trigger] starts[leg] == all[leg] by {}
    if at_zero(all) {
        assert forall|leg: int| 0 <= leg < starts.len() implies #[trigger] starts[leg] == 0 by {
            assert(all[leg] == 0);
        }
    }
}

}
