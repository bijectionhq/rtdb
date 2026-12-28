//! What an exact read can open after a restore, and while the head moves on.

use crate::basis::RestoreLink;
use crate::coord::Version;
use crate::selection::*;
use crate::time_span::chained;
use vstd::prelude::*;

verus! {

/// BASIS-SELECTION-1: both ends of a restore can be opened once it is in the history, and none of what it undid can.
fn both_ends_of_a_restore_open(floor: Version, head: Version, restores: &[RestoreLink], which: usize, asked: Version) -> (out: (Selection, Selection, Selection))
    requires
        chained(restores@), which < restores@.len(), restores@[which as int].marker.0 <= head.0,
        floor.0 <= restores@[which as int].cap.0,
        survives(restores@.take(which as int), restores@[which as int].cap),
        survives(restores@.take(which as int), restores@[which as int].marker),
    ensures
        out.0 is Admitted,
        out.1 is Admitted,
        restores@[which as int].cap.0 < asked.0 < restores@[which as int].marker.0 ==> out.2 is Undone,
{
    let link = restores[which];
    proof {
        assert forall|i: int| 0 <= i < restores@.len() implies {
            let other = #[trigger] restores@[i];
            &&& !(other.cap.0 < link.cap.0 < other.marker.0)
            &&& !(other.cap.0 < link.marker.0 < other.marker.0)
        } by {
            if i < which { assert(restores@.take(which as int)[i] == restores@[i]); }
        }
    }
    (classify_version(floor, head, restores, link.cap), classify_version(floor, head, restores, link.marker), classify_version(floor, head, restores, asked))
}

/// BASIS-SELECTION-2: a version that opens at one head opens at every later head too, until a restore undoes it or the floor
/// passes it.
fn an_admitted_version_stays_open(
    floor: Version, head: Version, restores: &[RestoreLink], later_floor: Version, later_head: Version, later: &[RestoreLink], version: Version,
) -> (out: (Selection, Selection))
    requires head.0 <= later_head.0, later_floor.0 <= version.0, survives(later@, version),
    ensures out.0 is Admitted ==> out.1 is Admitted,
{
    (classify_version(floor, head, restores, version), classify_version(later_floor, later_head, later, version))
}

}
