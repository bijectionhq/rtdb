//! The join is the pairs of rows whose keys meet, in the order of the left side, by each of the four ways.

use crate::{join_runs::*, rows::{Told, gathered}};
use vstd::{laws_cmp::obeys_cmp, prelude::*};

verus! {

/// A left row beside each of its partners.
pub open spec fn paired(left: usize, found: Seq<usize>) -> Seq<(usize, usize)> { Seq::new(found.len(), |nth: int| (left, found[nth])) }

/// The join: the left rows in their order, each with its partners in theirs.
pub open spec fn joined<K: Ord>(left: Seq<Option<K>>, right: Seq<Option<K>>) -> Seq<(usize, usize)>
    decreases left.len(),
{
    if left.len() == 0 {
        Seq::empty()
    } else {
        joined(left.drop_last(), right) + paired((left.len() - 1) as usize, partners(left.last(), right))
    }
}

pub open spec fn earlier(one: (usize, usize), other: (usize, usize)) -> bool {
    one.0 < other.0 || (one.0 == other.0 && one.1 < other.1)
}

/// JOIN-RUNS-1. The join holds a pair exactly where the keys of its two rows meet, each once, in the order of the left side
/// and then of the right one.
proof fn the_join_is_the_pairs_that_meet<K: Ord>(left: Seq<Option<K>>, right: Seq<Option<K>>)
    requires left.len() <= usize::MAX, right.len() <= usize::MAX,
    ensures
        forall|a: usize, b: usize| #[trigger] joined(left, right).contains((a, b))
            <==> a < left.len() && b < right.len() && meets(left[a as int], right[b as int]),
        forall|n: int, m: int| 0 <= n < m < joined(left, right).len()
            ==> earlier(#[trigger] joined(left, right)[n], #[trigger] joined(left, right)[m]),
    decreases left.len(),
{
    let all = joined(left, right);
    if left.len() > 0 {
        let (fewer, last) = (left.drop_last(), (left.len() - 1) as usize);
        let found = partners(left.last(), right);
        let (before, own) = (joined(fewer, right), paired(last, found));
        the_join_is_the_pairs_that_meet(fewer, right);
        chosen_places(picks(left.last(), right), right.len() as int);
        assert(all == before + own);
        assert forall|a: usize, b: usize| #[trigger] all.contains((a, b))
            <==> a < left.len() && b < right.len() && meets(left[a as int], right[b as int]) by {
            let pair = (a, b);
            if all.contains(pair) {
                let n = choose|n: int| 0 <= n < all.len() && all[n] == pair;
                if n < before.len() {
                    assert(before[n] == pair && before.contains(pair));
                    assert(fewer[a as int] == left[a as int]);
                } else {
                    assert(own[n - before.len()] == pair);
                    assert(found[n - before.len()] == b && found.contains(b));
                }
            }
            if a < left.len() && b < right.len() && meets(left[a as int], right[b as int]) {
                if a < last {
                    assert(fewer[a as int] == left[a as int]);
                    assert(before.contains(pair));
                    let n = choose|n: int| 0 <= n < before.len() && before[n] == pair;
                    assert(all[n] == pair);
                } else {
                    assert(found.contains(b));
                    let n = choose|n: int| 0 <= n < found.len() && found[n] == b;
                    assert(own[n] == pair);
                    assert(all[before.len() + n] == pair);
                }
            }
        }
        assert forall|n: int, m: int| 0 <= n < m < all.len() implies earlier(#[trigger] all[n], #[trigger] all[m]) by {
            if m < before.len() {
                assert(all[n] == before[n] && all[m] == before[m]);
            } else {
                assert(all[m] == own[m - before.len()]);
                if n < before.len() {
                    let pair = before[n];
                    assert(all[n] == pair && before.contains((pair.0, pair.1)));
                } else {
                    assert(all[n] == own[n - before.len()]);
                    assert(found[n - before.len()] < found[m - before.len()]);
                }
            }
        }
    }
}

/// JOIN-RUNS-2. Each way gives the join, from whatever place a merge looks. So the planner's choice decides no answer.
pub fn every_way_gives_the_join<K: Ord>(
    left: &Vec<Option<K>>, right: &Vec<Option<K>>, wanted: JoinStrategy, reached: usize,
) -> (out: Vec<(usize, usize)>)
    requires obeys_cmp::<K>(),
    ensures out@ == joined(left@, right@),
{
    let runs = Right::of(right.as_slice()).matched_by(wanted);
    let mut out: Vec<(usize, usize)> = Vec::new();
    let mut i: usize = 0;
    proof { assert(left@.take(0).len() == 0); }
    while i < left.len()
        invariant i <= left@.len(), obeys_cmp::<K>(), runs.valid(), runs.rows() == right@, out@ == joined(left@.take(i as int), right@),
        decreases left@.len() - i,
    {
        let run = runs.run(left[i].as_ref(), reached);
        let ghost found = partners(left@[i as int], right@);
        let ghost before = out@;
        let many = run.len();
        let mut nth: usize = 0;
        proof { assert(before + paired(i, found.take(0)) =~= before); }
        while nth < many
            invariant nth <= many, many == found.len(), run.slots() == found, out@ == before + paired(i, found.take(nth as int)),
            decreases many - nth,
        {
            if let Some(slot) = run.get(nth) { out.push((i, slot)); }
            proof { assert(before + paired(i, found.take(nth + 1)) =~= (before + paired(i, found.take(nth as int))).push((i, found[nth as int]))); }
            nth += 1;
        }
        proof {
            let more = left@.take(i + 1);
            assert(found.take(many as int) =~= found);
            assert(more.drop_last() =~= left@.take(i as int));
            assert(more.last() == left@[i as int]);
        }
        i += 1;
    }
    proof { assert(left@.take(i as int) =~= left@); }
    out
}

/// JOIN-RUNS-3. Two ways give one answer, row by row.
fn two_ways_agree(left: &Vec<Option<u64>>, right: &Vec<Option<u64>>, one: JoinStrategy, other: JoinStrategy)
    -> (out: (Vec<(usize, usize)>, Vec<(usize, usize)>))
    ensures out.0@ == out.1@,
{
    broadcast use vstd::laws_cmp::group_laws_cmp;
    assert(obeys_cmp::<u64>());
    (every_way_gives_the_join(left, right, one, 0), every_way_gives_the_join(left, right, other, right.len()))
}

}
