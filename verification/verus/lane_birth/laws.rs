//! A database that is born on the history of another one passes no change in silence that a keyed lane was owed.

use crate::{lane_birth::{goes_on_after, passed_at_birth}, named_step::Line};
use vstd::prelude::*;

verus! {

/// LANE-BIRTH-1: a change that a lane was owed at the birth lies in the first range of the lane there. The line of the child
/// names it, or the loss of that range covers it. `owed` holds the versions that the lane was owed, and a pending wake stands
/// for them.
fn no_owed_change_is_passed_in_silence(
    line: Line, stands: u64, waits: bool, birth: u64, through: u64, at: u64, owed: Ghost<Set<int>>,
)
    requires
        stands < at <= birth <= through,
        owed@.contains(at as int),
        forall|version: int| stands < version <= birth && #[trigger] owed@.contains(version) ==> waits,
{
    let passed = passed_at_birth(waits, birth);
    assert(goes_on_after(stands as int, passed) == stands);
    let start = match passed {
        Some(end) => if stands < end { end } else { stands },
        None => stands,
    };
    assert(start == stands);
    match line.lost(start + 1, through) {
        Some((last, _)) => {
            assert(at <= last ==> !line.names(at as int));
            assert(last < at ==> line.names(at as int));
        }
        None => { assert(line.names(at as int)); }
    }
}

/// LANE-BIRTH-2: a lane that was owed nothing hears of no loss, where the child names all of its own versions.
fn a_lane_that_was_owed_nothing_loses_nothing(line: Line, stands: u64, birth: u64, through: u64)
    requires
        stands <= birth < through,
        forall|version: int| birth < version ==> #[trigger] line.names(version),
{
    let passed = passed_at_birth(false, birth);
    assert(goes_on_after(stands as int, passed) == birth);
    let lost = line.lost(birth + 1, through);
    if let Some((last, _)) = lost { assert(line.names(last as int)); }
    assert(lost is None);
}

}
