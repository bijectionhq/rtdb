// A staged list comes back as the client sent it.
use crate::gathered::{gathered, joined, rows};
use vstd::prelude::*;

verus! {

/// The parts cut `list` in order: part `k` runs from `ends[k]` to `ends[k + 1]`.
pub open spec fn cuts<T>(list: Seq<T>, parts: Seq<&[T]>, ends: Seq<int>) -> bool {
    &&& ends.len() == parts.len() + 1
    &&& ends[0] == 0
    &&& ends.last() == list.len()
    &&& forall|k: int| 0 <= k < parts.len() ==>
        0 <= ends[k] <= ends[k + 1] <= list.len() && (#[trigger] parts[k])@ == list.subrange(ends[k], ends[k + 1])
}

proof fn a_prefix_is_whole<T>(list: Seq<T>, parts: Seq<&[T]>, ends: Seq<int>, n: int)
    requires cuts(list, parts, ends), 0 <= n <= parts.len(),
    ensures 0 <= ends[n] <= list.len(), joined(parts.take(n)) == list.take(ends[n]),
    decreases n,
{
    reveal(joined);
    if n == 0 {
        assert(parts.take(0).len() == 0);
        assert(joined(parts.take(0)) =~= list.take(0));
    } else {
        a_prefix_is_whole(list, parts, ends, n - 1);
        assert(parts[n - 1]@ == list.subrange(ends[n - 1], ends[n - 1 + 1]));
        assert(parts.take(n).drop_last() =~= parts.take(n - 1));
        assert(parts.take(n).last() == parts[n - 1]);
        assert(list.take(ends[n - 1]) + list.subrange(ends[n - 1], ends[n]) =~= list.take(ends[n]));
    }
}

/// No row is lost, doubled or moved, however the client cut the list.
pub fn a_list_cut_in_order_comes_back<'a, T>(parts: &[&'a [T]], list: Ghost<Seq<T>>, ends: Ghost<Seq<int>>) -> (out: Vec<&'a T>)
    requires cuts(list@, parts@, ends@),
    ensures rows(out@) == list@,
{
    let out = gathered(parts);
    proof {
        let n = parts@.len() as int;
        a_prefix_is_whole(list@, parts@, ends@, n);
        assert(ends@.last() == ends@[n]);
        assert(parts@.take(n) =~= parts@);
        assert(list@.take(list@.len() as int) =~= list@);
    }
    out
}

}
