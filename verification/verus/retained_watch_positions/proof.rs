#[path = "../../../rust/crates/index/src/branches/store/watch/positions.rs"]
mod positions;

use positions::{LaterPositions, singleton};
use vstd::prelude::*;

verus! {

fn past_and_future_positions_stay_independently_addressable<S: LaterPositions>() {
    let mut positions = singleton::<S>(12);
    positions.record(7);
    positions.record(13);
    positions.record(12);
    let first = positions.first_after(0);
    assert(positions.contents() =~= Set::empty().insert(7u64).insert(12u64).insert(13u64));
    assert(positions.contents().contains(7));
    assert(first == Some(7));
    let kept = positions.forget(12);
    assert(kept);
    let following = positions.first_after(7);
    assert(positions.contents() =~= Set::empty().insert(7u64).insert(13u64));
    assert(positions.contents().contains(13));
    assert(following == Some(13));
    let kept = positions.forget(7);
    assert(kept);
    let current = positions.first_after(0);
    assert(positions.contents() =~= Set::empty().insert(13u64));
    assert(current == Some(13));
    let kept = positions.forget(13);
    assert(!kept);
}

}
