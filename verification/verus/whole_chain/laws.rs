//! What the authorization of older keys takes from the walk.

use crate::whole_chain::*;
use vstd::prelude::*;

verus! {

/// PREMISE of the driver: the judge accepts a link only if the end that the segment above carries is the older one's last
/// position, and its base comes right after it.
pub(crate) open spec fn touching<F: Fn(usize, usize) -> bool>(follows: F, base: Seq<int>, end: Seq<int>) -> bool {
    forall|above: usize, older: usize| above < base.len() && older < base.len()
        && #[trigger] call_ensures(follows, (above, older), true) ==> end[older as int] + 1 == base[above as int]
}

/// Every segment that the sweep was given, except the oldest, stands right on the one that it names.
pub(crate) proof fn no_segment_is_left_out<F: Fn(usize, usize) -> bool>(
    path: Seq<usize>, head: usize, parent: usize, below: Seq<Option<usize>>, follows: F, base: Seq<int>, end: Seq<int>,
    segment: usize,
)
    requires
        descends(path, head, below),
        path[path.len() - 1] == parent,
        judged(path, follows),
        forall|s: int| 0 <= s < below.len() ==> #[trigger] reaches(path, s),
        base.len() == below.len(),
        end.len() == below.len(),
        touching(follows, base, end),
        segment < below.len(),
        segment != parent,
    ensures
        below[segment as int] matches Some(older) && older < below.len() && end[older as int] + 1 == base[segment as int],
{
    assert(reaches(path, segment as int));
    let k = choose|k: int| 0 <= k < path.len() && #[trigger] path[k] == segment;
    assert(k < path.len() - 1);
    assert(path[k + 1] < below.len());
    assert(step_of(path, k) == (path[k], path[k + 1]));
    assert(call_ensures(follows, (path[k], path[k + 1]), true));
}

}
