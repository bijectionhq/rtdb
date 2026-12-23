use crate::slot_end::SlotEnd;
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

}
