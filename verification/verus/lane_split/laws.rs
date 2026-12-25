// What a moved lane leaves as it was.

use crate::lane_split::*;
use vstd::prelude::*;

verus! {

/// LANE-SPLIT-1: each hash of a window is in one part of it.
fn each_hash_is_in_one_part(window: (u32, u64), lane: (u32, u64))
    requires window.0 < window.1 <= 0x1_0000_0000, lane.0 < lane.1,
{
    let parts = split(window, lane);
    assert forall|hash: int| #[trigger] has(Some(window), hash) implies {
        ||| has(parts.below, hash) && !(has(parts.inside, hash)) && !(has(parts.above, hash))
        ||| !(has(parts.below, hash)) && has(parts.inside, hash) && !(has(parts.above, hash))
        ||| !(has(parts.below, hash)) && !(has(parts.inside, hash)) && has(parts.above, hash)
    } by {
        assert(has(parts.inside, hash) == (has(Some(window), hash) && has(Some(lane), hash)));
    }
}

}
