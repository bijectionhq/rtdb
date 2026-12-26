//! What the decisions of the production callers hold together.

use crate::{delta_run_step::{agree, agree_back, anchored, block_after}, rounds_step::effects};
use vstd::prelude::*;

verus! {

/// An image is its shared start, its own middle and the end of its predecessor, so a delta that writes these loses nothing.
proof fn an_image_is_rebuilt_from_its_shared_ends(old: Seq<u8>, new: Seq<u8>, prefix: int, suffix: int)
    requires
        agree(old, new, prefix),
        agree_back(old.skip(prefix), new.skip(prefix), suffix),
    ensures
        new == old.take(prefix) + new.subrange(prefix, new.len() - suffix) + old.skip(old.len() - suffix),
{
    let (one, other) = (old.skip(prefix), new.skip(prefix));
    let built = old.take(prefix) + new.subrange(prefix, new.len() - suffix) + old.skip(old.len() - suffix);
    assert(built.len() == new.len());
    assert forall|at: int| 0 <= at < new.len() implies new[at] == #[trigger] built[at] by {
        if at < prefix {
            assert(old[at] == new[at]);
        } else if at >= new.len() - suffix {
            let from = at - new.len() + old.len() - prefix;
            assert(one[from] == other[from - one.len() + other.len()]);
        }
    }
    assert(new =~= built);
}

/// A match that a writer extends in both directions lies inside the predecessor, and its two parts meet at the anchor.
proof fn an_extended_match_lies_in_the_predecessor(old: Seq<u8>, new: Seq<u8>, gap: Seq<u8>, source: int, same: int, back: int)
    requires
        0 <= source <= old.len(),
        agree(old.skip(source), new, same),
        agree_back(old.take(source), gap, back),
    ensures
        0 <= source - back,
        (source - back) + (same + back) <= old.len(),
{
}

/// Each block that the index visits holds a whole anchor and stands behind the last one, so the walk ends.
proof fn the_index_walks_forward_over_whole_anchors(at: usize, end: usize)
    ensures
        block_after(at, end) matches Some(next) ==> at < next && anchored(next as int, end as int),
        block_after(at, end) is Some ==> anchored(at as int, end as int),
{
}

/// A turn starts no second effect.
proof fn a_turn_starts_one_effect_at_most<E>(starts: Option<E>)
    ensures
        effects(starts).len() <= 1,
        effects(starts).len() == 1 <==> starts is Some,
{
}

}
