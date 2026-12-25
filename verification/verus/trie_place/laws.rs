// What the catalog, the merges and the artefacts rely on when a file names its place.

use crate::trie_place::*;
use vstd::prelude::*;

verus! {

/// TRIE-PLACE-1: a trie is among the siblings of its own group, and each of them names that group.
fn a_trie_is_one_of_its_siblings(level: i64, dated: bool, part: &[u8])
    requires bucketed(part@),
{
    if let Some(parent) = shared_part(level, dated, part) {
        let four = siblings(parent.as_slice());
        let bucket = part[part.len() - 1];
        assert(parent@.push(bucket) =~= part@);
        assert(four@[bucket as int]@ == part@);
        let mut at = 0usize;
        while at < 4
            invariant
                at <= 4, four@.len() == 4, tiered(level, dated),
                forall|i: int| 0 <= i < 4 ==> (#[trigger] four@[i])@ == parent@.push(i as u8),
            decreases 4 - at,
        {
            let again = shared_part(level, dated, four[at].as_slice());
            assert(parent@.push(at as u8).drop_last() =~= parent@);
            assert(again is Some && again->0@ == parent@);
            at += 1;
        }
    }
}

/// TRIE-PLACE-2: no row belongs to two members of a pack.
fn a_row_has_one_member(parts: &[&[u8]], path: Ghost<Seq<u8>>, one: Ghost<int>, other: Ghost<int>)
    requires
        0 <= one@ < other@ < parts@.len(), takes(parts@[one@]@, path@), takes(parts@[other@]@, path@),
{
    let sound = all_apart(parts);
    proof {
        if sound {
            let (left, right) = (parts@[one@]@, parts@[other@]@);
            assert(apart(left, right));
            let at = choose|at: int| #[trigger] parts_at(left, right, at);
            assert(left[at] == path@[at] && right[at] == path@[at]);
        }
        assert(!sound);
    }
}

/// TRIE-PLACE-3: a reader that resumes after `seen` and passes over a merge has seen every input of it.
fn a_merge_that_is_passed_over_was_seen(throughs: &[u64], seen: u64, at: Ghost<int>)
    requires 0 <= at@ < throughs@.len(),
{
    if let Some(last) = last_of(throughs) {
        if last <= seen { assert(throughs@[at@] <= seen); }
    }
}

}
