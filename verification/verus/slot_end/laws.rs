use crate::{admitted_cut, coord::Version, cut_selection, slot_end::{SlotEnd, masked}};
use crate::displaced::{Displaced, Ended, Found};
use vstd::prelude::*;

verus! {

/// A certain, unerased witness settles displacement permanently.
/// Any other prefix can still change its answer on the next sample.
fn only_a_standing_sample_settles_displacement(found: Found, next: Ended) {
    let before = found.answer();
    let after = found.with(next).answer();
    let witnessed = found.with(Ended { surely: true, erased: false }).answer();
    assert(witnessed is Standing);
    assert(found.stands ==> before == after);
    assert(!found.stands ==> before != witnessed);
}

/// At a cut bounded by the replayed head, series admission agrees with RTDB.Read.CutView.select.
/// Folding the base mask preserves visibility at the requested cut, including the floor itself.
fn admission_preserves_the_requested_cut(end: SlotEnd, floor: Version, head: Version, requested: Version)
    requires requested.0 <= head.0,
{
    let selection = cut_selection::select_cut(floor.0, head.0, requested.0);
    match admitted_cut::admit(floor.0, requested) {
        Some(held) => {
            let at = held.version();
            let compacted = end.above(floor);
            proof {
                admitted_cut::an_admitted_cut_misses_no_sample(end, held);
                assert(selection is Admitted);
                assert(at == requested);
                assert(held.floor() == floor.0);
                assert(compacted.visible(at.0) == end.visible(requested.0));
            }
        }
        None => {
            proof {
                assert(selection is Retired);
                admitted_cut::a_retired_cut_can_miss_a_sample(floor, requested.0);
                assert(SlotEnd::At(floor).visible(requested.0));
                assert(!SlotEnd::At(floor).absorbed(floor.0).visible(requested.0));
            }
        }
    }
}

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
