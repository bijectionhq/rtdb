use crate::slot_end::{SlotEnd, masked};
use vstd::prelude::*;

verus! {

pub open spec fn folded(end: SlotEnd, masks: Seq<crate::coord::Version>) -> SlotEnd
    decreases masks.len(),
{
    if masks.len() == 0 {
        end
    } else {
        let before = folded(end, masks.drop_last());
        if before is Live { SlotEnd::At(masks.last()) } else { before }
    }
}

/// A live sample whose slot stands in rising masks is hidden from the first of them on, whatever later masks repeat it.
pub proof fn the_first_mask_ends_the_sample(masks: Seq<crate::coord::Version>)
    requires masks.len() > 0,
    ensures folded(SlotEnd::Live, masks) == SlotEnd::At(masks[0]),
    decreases masks.len(),
{
    reveal_with_fuel(folded, 2);
    if masks.len() > 1 {
        the_first_mask_ends_the_sample(masks.drop_last());
        assert(masks.drop_last()[0] == masks[0]);
    } else {
        assert(masks.drop_last().len() == 0);
        assert(masks.last() == masks[0]);
    }
}

/// A sample that an edit displaced stays hidden in a block written again, at every retained cut from that edit on.
pub proof fn a_rewrite_brings_no_displaced_sample_back(
    ends: Seq<SlotEnd>, floor: crate::coord::Version, sealed: Seq<u32>, later: Seq<(crate::coord::Version, u32)>,
    slot: int, displaced: crate::coord::Version, cut: u64,
)
    requires
        0 <= slot < ends.len(),
        floor.0 <= cut,
        displaced.0 <= cut,
        ends[slot] == SlotEnd::At(displaced),
        forall|i: int, at: u64| 0 <= i < ends.len() && floor.0 <= at
            ==> #[trigger] masked(sealed, later, i, at) == !ends[i].visible(at),
    ensures masked(sealed, later, slot, cut),
{
    assert(!ends[slot].visible(cut));
}

}
