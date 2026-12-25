//! A held answer is deleted behind a fence that no later change opens again.

use crate::fence_step::{Changed, WitnessChange, WitnessFence};
use vstd::prelude::*;

verus! {

/// A purge refuses every read that began before it.
fn a_purge_ends_every_reading_of_before(fence: WitnessFence, admitted: WitnessFence, minimum: u64)
    requires admitted.generation <= fence.generation,
{
    if let Changed::Write(next) = fence.changed(WitnessChange::Purge) {
        let admits = next.admits(admitted, minimum);
        assert(!admits);
    }
}

/// No answer below a raised floor is recorded any more.
fn a_raised_floor_admits_nothing_below_it(fence: WitnessFence, floor: u64, admitted: WitnessFence, minimum: u64)
    requires minimum < floor,
{
    let now = match fence.changed(WitnessChange::Raise(floor)) {
        Changed::Write(next) => next,
        Changed::Stands | Changed::Exhausted => fence,
    };
    let admits = now.admits(admitted, minimum);
    assert(!admits);
}

/// What the fence refused stays refused after any change, so a pass may delete an answer that it saw refused.
fn a_refused_answer_stays_refused(fence: WitnessFence, change: WitnessChange, admitted: WitnessFence, minimum: u64)
    requires admitted.generation <= fence.generation,
{
    let before = fence.admits(admitted, minimum);
    if let Changed::Write(next) = fence.changed(change) {
        let after = next.admits(admitted, minimum);
        assert(!before ==> !after);
    }
}

}
