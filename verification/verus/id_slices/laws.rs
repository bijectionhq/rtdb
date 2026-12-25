//! The parts of one answer read each identity once.

use crate::slice_step::id_slices;
use vstd::prelude::*;

verus! {

spec fn holds(slice: (u128, u128), id: u128) -> bool { slice.0 <= id <= slice.1 }

spec fn chained(slices: Seq<(u128, u128)>) -> bool {
    &&& forall|i: int| 0 <= i < slices.len() ==> (#[trigger] slices[i]).0 <= slices[i].1
    &&& forall|i: int, next: int| 0 <= i && next == i + 1 && next < slices.len() ==> (#[trigger] slices[i]).1 + 1 == (#[trigger] slices[next]).0
}

proof fn later_begins_behind(slices: Seq<(u128, u128)>, i: int, j: int)
    requires chained(slices), 0 <= i < j < slices.len(),
    ensures slices[i].1 < slices[j].0,
    decreases j - i,
{
    assert(slices[j - 1].1 + 1 == slices[j].0);
    if i + 1 < j {
        later_begins_behind(slices, i, j - 1);
        assert(slices[j - 1].0 <= slices[j - 1].1);
    }
}

proof fn found(slices: Seq<(u128, u128)>, id: u128, count: int) -> (i: int)
    requires chained(slices), 0 < count <= slices.len(), slices[0].0 == 0, id <= slices[count - 1].1,
    ensures 0 <= i < count, holds(slices[i], id),
    decreases count,
{
    if slices[count - 1].0 <= id {
        count - 1
    } else {
        assert(slices[count - 2].1 + 1 == slices[count - 1].0);
        found(slices, id, count - 1)
    }
}

/// ID-SLICES-1. Whatever the number of parts, each identity is in the slice of one of them, and of no other.
fn each_identity_is_in_one_slice(count: u32, id: u128) -> (out: Vec<(u128, u128)>)
    requires 0 < count,
    ensures
        exists|i: int| 0 <= i < out@.len() && #[trigger] holds(out@[i], id),
        forall|i: int, j: int| 0 <= i < out@.len() && 0 <= j < out@.len() && #[trigger] holds(out@[i], id) && #[trigger] holds(out@[j], id) ==> i == j,
{
    let slices = id_slices(count);
    proof {
        assert(chained(slices@));
        let at = found(slices@, id, slices@.len() as int);
        assert(holds(slices@[at], id));
        assert forall|i: int, j: int| 0 <= i < slices@.len() && 0 <= j < slices@.len() && #[trigger] holds(slices@[i], id) && #[trigger] holds(slices@[j], id) implies i == j by {
            if i < j { later_begins_behind(slices@, i, j); }
            if j < i { later_begins_behind(slices@, j, i); }
        }
    }
    slices
}

}
