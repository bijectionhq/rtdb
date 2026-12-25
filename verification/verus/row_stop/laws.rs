use crate::row_stop::{Stand, counts, newer};
use vstd::prelude::*;

verus! {

/// One stored version of a row.
pub struct Held {
    pub stand: Stand,
    /// The cut shows it: its transaction is not above the cut, or it is an erase.
    pub shown: bool,
    /// A read that comes to it stops there: it holds the valid time asked for, or it is an erase.
    pub ends: bool,
}

/// A read of the whole history of a row stops at `at`.
pub open spec fn answers(history: Seq<Held>, at: int) -> bool {
    &&& 0 <= at < history.len() && history[at].shown && history[at].ends
    &&& forall|other: int| 0 <= other < history.len() && (#[trigger] history[other]).shown && history[other].ends
        ==> !newer(history[other].stand, history[at].stand)
}

/// A read that already knows the version `stop` needs the version `at`.
pub open spec fn needed(history: Seq<Held>, stop: int, at: int) -> bool {
    history[at].shown && !newer(history[stop].stand, history[at].stand)
}

/// LAW ROW-STOP-1. A point read stops at the version at which a read of the whole history stops, also where versions of
/// several transactions share a system time. `stop` is any version found so far that the cut shows and that ends a read.
proof fn a_point_read_answers_as_a_whole_read(history: Seq<Held>, stop: int, at: int)
    requires
        0 <= stop < history.len(),
        history[stop].shown,
        history[stop].ends,
        0 <= at < history.len(),
    ensures
        answers(history, at) <==> {
            &&& needed(history, stop, at) && history[at].ends
            &&& forall|other: int| 0 <= other < history.len() && #[trigger] needed(history, stop, other) && history[other].ends
                ==> !newer(history[other].stand, history[at].stand)
        },
{
    if needed(history, stop, at) && history[at].ends
        && (forall|other: int| 0 <= other < history.len() && #[trigger] needed(history, stop, other) && history[other].ends
            ==> !newer(history[other].stand, history[at].stand))
    {
        assert forall|other: int| 0 <= other < history.len() && (#[trigger] history[other]).shown && history[other].ends
            implies !newer(history[other].stand, history[at].stand) by {
            assert(needed(history, stop, other) || newer(history[stop].stand, history[other].stand));
        }
    }
}

/// LAW ROW-STOP-2. The function that production asks keeps exactly the versions that such a read needs, and none that the cut
/// hides, whatever its system time is.
fn production_keeps_what_is_needed(version: Held, stop: Held) -> (out: bool)
    ensures
        out == needed(seq![stop, version], 0, 1),
        !version.shown ==> !out,
{
    let out = counts(version.shown, version.stand, Some(stop.stand));
    proof {
        assert(seq![stop, version][0] == stop);
        assert(seq![stop, version][1] == version);
    }
    out
}

}
