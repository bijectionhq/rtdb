#[path = "../../../rust/crates/erasure/src/passes/erasure/frame_bound.rs"]
mod production;

use production::{BoundingRoot, EraseTurn};
use vstd::prelude::*;

verus! {

/// One frame of a member's log: its position, the version and time it committed at, and whether it carries a unit the
/// erase closed.
struct Frame {
    position: u64,
    version: u64,
    time: i64,
    carries: bool,
}

spec fn covered(frame: Frame, erased: i64) -> bool {
    frame.time <= erased || frame.carries
}

/// Every covered frame lies at or below the bound a reflecting root gives. The two premises are the log's own: a frame
/// past the root commits at a later version and time than the root covers, and no frame carries a closed unit after the
/// version the member resolved the erase at. The second is the form of the record (`tx` `family/request/recorded.rs`):
/// a frame holds only the arm its answer judged, never the whole request. `RTDB.Erase.FrameBound.recorded_requests_refuse`
/// derives it.
fn a_reflecting_root_bounds_every_covered_frame(
    Ghost(log): Ghost<Set<Frame>>, through: u64, time: i64, erased: i64, version: u64, ordered: Option<u64>, first: Option<u64>,
)
    requires
        forall|frame: Frame| #[trigger] log.contains(frame) && through < frame.position
            ==> version < frame.version && time < frame.time,
        forall|frame: Frame| #[trigger] log.contains(frame) && frame.carries && ordered.is_some()
            ==> frame.version <= ordered->0,
{
    let root = BoundingRoot::judge(through, time, erased, version, ordered);
    if root.is_some() {
        if let Ok(bound) = production::bound(root, None, first) {
            assert(forall|frame: Frame| #[trigger] log.contains(frame) && covered(frame, erased)
                ==> frame.position <= bound);
        }
    }
}

/// A member that has not resolved the erase yields no bounding root, however late the root.
fn an_unresolved_member_has_no_bounding_root(through: u64, time: i64, erased: i64, version: u64) {
    let root = BoundingRoot::judge(through, time, erased, version, None);
    assert(root.is_none());
}

/// A member that recorded the mask of an erase by unit and never resolved it yields no bounding root either.
fn a_member_that_only_masks_has_no_bounding_root(
    through: u64, time: i64, erased: i64, version: u64, position: u64, masked: u64,
) {
    let ordered = production::ordered(false, position, Some(masked), true, None);
    let root = BoundingRoot::judge(through, time, erased, version, ordered);
    assert(root.is_none());
}

/// LAW: a root from before the member knew of the erase proves nothing, neither of the frames nor of the images, however late
/// it was published or audited.
fn a_root_from_before_the_member_knew_proves_nothing(
    through: u64, time: i64, erased: i64, version: u64, position: u64, masked: u64, by_unit: bool, resolution: Option<u64>,
)
    requires version < masked,
{
    let ordered = production::ordered(false, position, Some(masked), by_unit, resolution);
    let clean_from = production::reflected(version, ordered);
    let root = BoundingRoot::judge(through, time, erased, version, ordered);
    assert(clean_from.is_none() && root.is_none());
}

/// LAW: the review waits for each model that a fork took before it recorded that it knows the erase, at any issuer's distance.
fn a_model_taken_before_the_mask_is_waited_for(taken: u64, masked: u64, distance: u64, position: u64)
    requires taken < masked,
{
    let own = EraseTurn { mask: taken, distance: 0, position: taken };
    let out = production::takes_before(own, EraseTurn { mask: masked, distance, position });
    assert(out);
}

/// LAW: erases that wait for one another never close a ring, so each review can finish.
fn no_erase_waits_for_itself(first: EraseTurn, second: EraseTurn, third: EraseTurn) {
    let here = production::takes_before(first, second);
    let there = production::takes_before(second, third);
    let across = production::takes_before(first, third);
    let back = production::takes_before(second, first);
    assert(!(here && back));
    if here && there { assert(across); }
}

}

fn main() {}
