//! What a lower cap takes from a read.

use crate::coord::Version;
use crate::floor_step::has_passed;
use crate::read_caps::{Change, OutOfHistory, ReadCaps, check_time};
use crate::timestamp::Timestamp;
use vstd::prelude::*;

verus! {

/// A known cut fails the read floor exactly when the snapshot reports that refusal.
/// An absent cut time needs the entire history, unlike an absent cap, which requests no stop.
fn floor_and_snapshot_agree(floor: Timestamp, at: Timestamp, head: Option<Timestamp>)
{
    let passed = has_passed(floor.0, Some(at.0));
    let stopped = check_time(Some(at), floor, head);
    assert(passed <==> stopped == Err::<(), _>(OutOfHistory::BelowFloor));
    assert(!passed && (head matches Some(end) && at.0 <= end.0) <==> stopped is Ok);
    let unknown = has_passed(floor.0, None);
    let uncapped = check_time(None, floor, head);
    assert(unknown <==> floor.0 > i64::MIN);
    assert(uncapped is Ok);
}

/// READ-CAPS-1: a cut set on a read hides every recorded change above it, shows no change that was hidden before, and hides no
/// erase. Setting two cuts is setting the lower one, in either order.
fn a_cut_hides_what_came_after_it_and_no_erase(caps: ReadCaps, first: Version, second: Version)
{
    let cut = caps.lowered(first);
    let twice = cut.lowered(second);
    let turned = caps.lowered(second).lowered(first);
    assert(forall|change: Change| #[trigger] cut.reaches(change) ==> caps.reaches(change));
    assert(forall|change: Change| !change.erase && change.position is Some && change.position->Some_0 > first.0
        ==> !#[trigger] cut.reaches(change));
    assert(forall|change: Change| change.erase ==> #[trigger] cut.reaches(change));
    assert(forall|change: Change| #[trigger] twice.reaches(change) <==> turned.reaches(change));
}

}
