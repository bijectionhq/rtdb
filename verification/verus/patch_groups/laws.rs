use crate::patch_groups::{grouped, places};
use vstd::prelude::*;

verus! {

/// A group holds exactly the documents of its label, each after the ones that came before it.
proof fn a_group_is_its_label(labels: Seq<usize>, group: int, count: int)
    requires 0 <= count <= labels.len(), labels.len() <= usize::MAX,
    ensures
        forall|k: int| 0 <= k < places(labels, group, count).len() ==> {
            let at = #[trigger] places(labels, group, count)[k];
            at < count && labels[at as int] == group
        },
        forall|j: int, k: int| 0 <= j < k < places(labels, group, count).len()
            ==> #[trigger] places(labels, group, count)[j] < #[trigger] places(labels, group, count)[k],
        forall|at: int| 0 <= at < count && #[trigger] labels[at] == group ==> places(labels, group, count).contains(at as usize),
    decreases count,
{
    reveal(places);
    if count > 0 {
        a_group_is_its_label(labels, group, count - 1);
        let before = places(labels, group, count - 1);
        let after = places(labels, group, count);
        assert forall|at: int| 0 <= at < count && #[trigger] labels[at] == group implies after.contains(at as usize) by {
            if at == count - 1 {
                assert(after[before.len() as int] == at as usize);
            } else {
                assert(before.contains(at as usize));
                let k = choose|k: int| 0 <= k < before.len() && before[k] == at as usize;
                assert(after[k] == at as usize);
            }
        }
    }
}

/// Every document lies in the group of its label, and in no other place of any group.
pub fn every_document_has_one_place(labels: &[usize], groups: usize) -> (out: Vec<Vec<usize>>)
    requires forall|at: int| 0 <= at < labels@.len() ==> #[trigger] labels@[at] < groups,
    ensures
        out@.len() == groups,
        forall|at: int| 0 <= at < labels@.len() ==> out@[#[trigger] labels@[at] as int]@.contains(at as usize),
        forall|g: int, h: int, j: int, k: int|
            0 <= g < groups && 0 <= h < groups && 0 <= j < out@[g]@.len() && 0 <= k < out@[h]@.len()
                && #[trigger] out@[g]@[j] == #[trigger] out@[h]@[k] ==> g == h && j == k,
        forall|g: int, j: int, k: int| 0 <= g < groups && 0 <= j < k < out@[g]@.len()
            ==> #[trigger] out@[g]@[j] < #[trigger] out@[g]@[k],
{
    let _ = labels.len();
    let out = grouped(labels, groups);
    proof {
        let count = labels@.len() as int;
        assert forall|g: int| 0 <= g < groups implies #[trigger] out@[g]@ == places(labels@, g, count)
            && (forall|k: int| 0 <= k < out@[g]@.len() ==> labels@[#[trigger] out@[g]@[k] as int] == g)
            && (forall|j: int, k: int| 0 <= j < k < out@[g]@.len() ==> #[trigger] out@[g]@[j] < #[trigger] out@[g]@[k])
            && (forall|at: int| 0 <= at < count && #[trigger] labels@[at] == g ==> out@[g]@.contains(at as usize)) by {
            a_group_is_its_label(labels@, g, count);
        }
        assert forall|g: int, h: int, j: int, k: int|
            0 <= g < groups && 0 <= h < groups && 0 <= j < out@[g]@.len() && 0 <= k < out@[h]@.len()
                && #[trigger] out@[g]@[j] == #[trigger] out@[h]@[k] implies g == h && j == k by {
            assert(labels@[out@[g]@[j] as int] == g);
            assert(labels@[out@[h]@[k] as int] == h);
            if j < k { assert(out@[g]@[j] < out@[g]@[k]); }
            if k < j { assert(out@[g]@[k] < out@[g]@[j]); }
        }
    }
    out
}

}
