use vstd::prelude::*;

use crate::run_starts::*;

verus! {

/// Two rows are in one partition exactly when no partition starts after the first and at the second or before it.
pub proof fn rows_share_a_partition(
    starts: Seq<usize>, total: usize, left: usize, right: usize, one: (usize, usize), other: (usize, usize),
)
    requires
        left <= right,
        partitions(starts, total, left, one.0, one.1),
        partitions(starts, total, right, other.0, other.1),
    ensures one == other <==> forall|i: int| 0 <= i < starts.len() ==> !(left < #[trigger] starts[i] <= right),
{
    if one == other {
        assert forall|i: int| 0 <= i < starts.len() implies !(left < #[trigger] starts[i] <= right) by {
            assert(!(one.0 < starts[i] < one.1));
        }
    }
    if forall|i: int| 0 <= i < starts.len() ==> !(left < #[trigger] starts[i] <= right) {
        if one.1 <= right {
            let at = choose|at: int| 0 <= at < starts.len() && starts[at] == one.1;
            assert(left < starts[at] <= right);
        }
        if one.0 < other.0 {
            let at = choose|at: int| 0 <= at < starts.len() && starts[at] == other.0;
            assert(!(one.0 < starts[at] < one.1));
        }
        if other.0 < one.0 {
            let at = choose|at: int| 0 <= at < starts.len() && starts[at] == one.0;
            assert(!(other.0 < starts[at] < other.1));
        }
        if one.1 < other.1 {
            let at = choose|at: int| 0 <= at < starts.len() && starts[at] == one.1;
            assert(!(other.0 < starts[at] < other.1));
        }
        if other.1 < one.1 {
            let at = choose|at: int| 0 <= at < starts.len() && starts[at] == other.1;
            assert(!(one.0 < starts[at] < one.1));
        }
    }
}

}
