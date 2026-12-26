//! The order in which the nodes of a level are packed: by the middles of their boxes, in tiles.
//!
//! No answer of a search rests on the order, only its cost. So what is proved is that arranging loses no node and repeats
//! none in place of another, and how long a tile is. `verification/verus/box_tree` mounts this file.

#![allow(unexpected_cfgs)]

use super::nodes::{Arranges, Nodes};
use crate::float::{at_most, raised};

#[cfg(verus_keep_ghost)]
use super::nodes::present;
#[cfg(verus_keep_ghost)]
use crate::float::{ieee, more};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Accounts for the steps of putting so many nodes in order. It promises nothing.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) trait Spends<E> {
    fn sort(&mut self, length: usize) -> Result<(), E>;
}

/// Sorts the nodes of a level by the middles of their boxes, and charges for it.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct ByMiddles<W>(pub(crate) W);

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn square(side: int) -> int { side * side }

/// The tile has `side` nodes of 16 children, and `side` is the least number whose square has room for all of them.
pub open spec fn tiles(length: int, tile: int) -> bool {
    exists|side: int| side >= 1 && tile == 16 * side && length <= 16 * #[trigger] square(side)
        && (side == 1 || 16 * square(side - 1) < length)
}

/// `out` has what it had before, and of `ids` those from `lo` to `i` and from `mid` to `j`.
pub open spec fn merged_to(before: Seq<usize>, ids: Seq<usize>, lo: int, i: int, mid: int, j: int, out: Seq<usize>) -> bool {
    out.to_multiset() == before.to_multiset().add(ids.subrange(lo, i).to_multiset()).add(ids.subrange(mid, j).to_multiset())
}

proof fn an_empty_one_has_none(ids: Seq<usize>)
    requires ids.len() == 0,
    ensures ids.to_multiset() == vstd::multiset::Multiset::<usize>::empty(),
{
    broadcast use vstd::multiset::group_multiset_axioms;
    ids.to_multiset_ensures();
    assert forall|id: usize| ids.to_multiset().count(id) == 0 by { assert(!ids.contains(id)); }
    assert(ids.to_multiset() =~= vstd::multiset::Multiset::<usize>::empty());
}

proof fn nothing_is_merged_yet(before: Seq<usize>, ids: Seq<usize>, lo: int, mid: int)
    requires 0 <= lo <= ids.len(), 0 <= mid <= ids.len(),
    ensures merged_to(before, ids, lo, lo, mid, mid, before),
{
    broadcast use vstd::multiset::group_multiset_axioms;
    an_empty_one_has_none(ids.subrange(lo, lo));
    an_empty_one_has_none(ids.subrange(mid, mid));
    assert(before.to_multiset() =~= before.to_multiset().add(ids.subrange(lo, lo).to_multiset()).add(ids.subrange(mid, mid).to_multiset()));
}

proof fn one_more(ids: Seq<usize>, from: int, to: int)
    requires 0 <= from <= to < ids.len(),
    ensures ids.subrange(from, to + 1).to_multiset() == ids.subrange(from, to).to_multiset().insert(ids[to]),
{
    ids.subrange(from, to).to_multiset_ensures();
    assert(ids.subrange(from, to + 1) =~= ids.subrange(from, to).push(ids[to]));
}

proof fn one_of_the_first(before: Seq<usize>, ids: Seq<usize>, lo: int, i: int, mid: int, j: int, out: Seq<usize>)
    requires merged_to(before, ids, lo, i, mid, j, out), 0 <= lo <= i < ids.len(),
    ensures merged_to(before, ids, lo, i + 1, mid, j, out.push(ids[i])),
{
    broadcast use vstd::multiset::group_multiset_axioms;
    out.to_multiset_ensures();
    one_more(ids, lo, i);
    assert(out.push(ids[i]).to_multiset()
        =~= before.to_multiset().add(ids.subrange(lo, i + 1).to_multiset()).add(ids.subrange(mid, j).to_multiset()));
}

proof fn one_of_the_second(before: Seq<usize>, ids: Seq<usize>, lo: int, i: int, mid: int, j: int, out: Seq<usize>)
    requires merged_to(before, ids, lo, i, mid, j, out), 0 <= mid <= j < ids.len(),
    ensures merged_to(before, ids, lo, i, mid, j + 1, out.push(ids[j])),
{
    broadcast use vstd::multiset::group_multiset_axioms;
    out.to_multiset_ensures();
    one_more(ids, mid, j);
    assert(out.push(ids[j]).to_multiset()
        =~= before.to_multiset().add(ids.subrange(lo, i).to_multiset()).add(ids.subrange(mid, j + 1).to_multiset()));
}

proof fn both_are_merged(before: Seq<usize>, ids: Seq<usize>, lo: int, mid: int, hi: int, out: Seq<usize>)
    requires merged_to(before, ids, lo, mid, mid, hi, out), 0 <= lo <= mid <= hi <= ids.len(),
    ensures out.to_multiset() == before.to_multiset().add(ids.subrange(lo, hi).to_multiset()),
{
    broadcast use vstd::multiset::group_multiset_axioms;
    joined_ranges(ids, lo, mid, hi);
    assert(out.to_multiset() =~= before.to_multiset().add(ids.subrange(lo, hi).to_multiset()));
}

proof fn added_to_nothing(before: Seq<usize>, part: Seq<usize>, out: Seq<usize>)
    requires before.len() == 0, out.to_multiset() == before.to_multiset().add(part.to_multiset()),
    ensures out.to_multiset() == part.to_multiset(),
{
    broadcast use vstd::multiset::group_multiset_axioms;
    an_empty_one_has_none(before);
    assert(out.to_multiset() =~= part.to_multiset());
}

proof fn joined_ranges(ids: Seq<usize>, from: int, middle: int, to: int)
    requires 0 <= from <= middle <= to <= ids.len(),
    ensures
        ids.subrange(from, to).to_multiset()
            == ids.subrange(from, middle).to_multiset().add(ids.subrange(middle, to).to_multiset()),
{
    vstd::seq_lib::lemma_multiset_commutative(ids.subrange(from, middle), ids.subrange(middle, to));
    assert(ids.subrange(from, to) =~= ids.subrange(from, middle) + ids.subrange(middle, to));
}

proof fn same_members(a: Seq<usize>, b: Seq<usize>)
    requires a.to_multiset() == b.to_multiset(),
    ensures a.len() == b.len(), forall|id: usize| #[trigger] a.contains(id) == b.contains(id),
{
    a.to_multiset_ensures();
    b.to_multiset_ensures();
    assert forall|id: usize| #[trigger] a.contains(id) == b.contains(id) by {
        assert(a.contains(id) <==> a.to_multiset().count(id) > 0);
        assert(b.contains(id) <==> b.to_multiset().count(id) > 0);
    }
}

proof fn in_either_part(a: Seq<usize>, b: Seq<usize>, id: usize)
    ensures (a + b).contains(id) == (a.contains(id) || b.contains(id)),
{
    let all = a + b;
    if all.contains(id) {
        let i = choose|i: int| 0 <= i < all.len() && all[i] == id;
        if i < a.len() { assert(a[i] == id); } else { assert(b[i - a.len()] == id); }
    }
    if a.contains(id) {
        let i = choose|i: int| 0 <= i < a.len() && a[i] == id;
        assert(all[i] == id);
    }
    if b.contains(id) {
        let i = choose|i: int| 0 <= i < b.len() && b[i] == id;
        assert(all[a.len() + i] == id);
    }
}

}

/// How many nodes of a level are arranged together: 16 times the side of the least square that has room for all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures tiles(length as int, out as int)))]
fn tile_of(length: usize) -> usize {
    if length <= 16 {
        #[cfg(verus_keep_ghost)]
        proof! { assert(square(1) == 1) by (compute); }
        return 16;
    }
    let mut side: usize = 1;
    #[cfg(verus_keep_ghost)]
    proof! { assert(square(1) == 1) by (compute); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant length > 16, 1 <= side <= length / 32 + 2, side == 1 || 16 * square(side - 1) < length,
        ensures length <= 16 * square(side as int), 1 <= side <= length / 32 + 2, side == 1 || 16 * square(side - 1) < length,
        decreases length - side,
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(side * side <= 0xffff_ffff_ffff_ffff * 0xffff_ffff_ffff_ffff) by (nonlinear_arith)
                requires 0 <= side <= 0xffff_ffff_ffff_ffff;
        }
        let room = side as u128 * side as u128;
        if room >= (length / 16 + if length % 16 > 0 { 1 } else { 0 }) as u128 {
            break;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(side >= 2 ==> 2 * side <= side * side) by (nonlinear_arith);
            assert(16 * square(side as int) < length);
            assert(side == 1 || side <= length / 32);
        }
        side += 1;
    }
    side * 16
}

/// The sum of two opposite sides of a node's box, twice their middle.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(), id < nodes.nodes().len(),
    ensures
        across ==> more(nodes.bounds(id as int)@[0], nodes.bounds(id as int)@[2], out),
        !across ==> more(nodes.bounds(id as int)@[1], nodes.bounds(id as int)@[3], out),
))]
fn middle(nodes: &Nodes, id: usize, across: bool) -> f64 {
    let bbox = nodes.bbox(id);
    if across { raised(bbox[0], bbox[2]) } else { raised(bbox[1], bbox[3]) }
}

/// Puts two runs that stand one behind the other into `out` as one, the lower middle first. Of two equal ones the first
/// run's comes first.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        ieee(), lo <= mid <= hi <= ids@.len(), forall|k: int| lo <= k < hi ==> (#[trigger] ids@[k]) < nodes.nodes().len(),
    ensures
        final(out)@.to_multiset() == old(out)@.to_multiset().add(ids@.subrange(lo as int, hi as int).to_multiset()),
))]
fn merge(nodes: &Nodes, ids: &[usize], lo: usize, mid: usize, hi: usize, across: bool, out: &mut Vec<usize>) {
    let mut i = lo;
    let mut j = mid;
    #[cfg(verus_keep_ghost)]
    proof! { nothing_is_merged_yet(out@, ids@, lo as int, mid as int); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ieee(), lo <= i <= mid <= j <= hi <= ids@.len(),
            forall|k: int| lo <= k < hi ==> (#[trigger] ids@[k]) < nodes.nodes().len(),
            merged_to(old(out)@, ids@, lo as int, i as int, mid as int, j as int, out@),
        decreases (mid - i) + (hi - j),
    ))]
    while i < mid || j < hi {
        let first = if i == mid {
            false
        } else if j == hi {
            true
        } else {
            at_most(middle(nodes, ids[i], across), middle(nodes, ids[j], across))
        };
        if first {
            #[cfg(verus_keep_ghost)]
            proof! { one_of_the_first(old(out)@, ids@, lo as int, i as int, mid as int, j as int, out@); }
            out.push(ids[i]);
            i += 1;
        } else {
            #[cfg(verus_keep_ghost)]
            proof! { one_of_the_second(old(out)@, ids@, lo as int, i as int, mid as int, j as int, out@); }
            out.push(ids[j]);
            j += 1;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { both_are_merged(old(out)@, ids@, lo as int, mid as int, hi as int, out@); }
}

/// The nodes `ids[from..to]` in the order of their middles, by merging runs of twice the length each time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(), from <= to <= ids@.len(), present(nodes.nodes(), ids@),
    ensures out@.to_multiset() == ids@.subrange(from as int, to as int).to_multiset(),
))]
fn in_order_of_middles(nodes: &Nodes, ids: &[usize], from: usize, to: usize, across: bool) -> Vec<usize> {
    let n = to - from;
    let mut run: Vec<usize> = Vec::with_capacity(n);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost part = ids@.subrange(from as int, to as int); }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|k: int| from <= k < to implies (#[trigger] ids@[k]) < nodes.nodes().len() by { assert(ids@.contains(ids@[k])); }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost empty = run@; }
    merge(nodes, ids, from, to, to, across, &mut run);
    #[cfg(verus_keep_ghost)]
    proof! {
        added_to_nothing(empty, part, run@);
        same_members(run@, part);
    }
    let mut width: usize = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ieee(), width > 0, n == to - from, from <= to <= ids@.len(), run@.len() == n, present(nodes.nodes(), ids@),
            part == ids@.subrange(from as int, to as int), run@.to_multiset() == part.to_multiset(),
        decreases n - width,
    ))]
    while width < n {
        #[cfg(verus_keep_ghost)]
        proof! {
            same_members(run@, part);
            assert forall|k: int| 0 <= k < n implies (#[trigger] run@[k]) < nodes.nodes().len() by {
                assert(run@.contains(run@[k]));
                assert(part.contains(run@[k]));
                let i = choose|i: int| 0 <= i < part.len() && part[i] == run@[k];
                assert(ids@[from + i] == run@[k]);
                assert(ids@.contains(run@[k]));
            }
        }
        let mut next: Vec<usize> = Vec::with_capacity(n);
        let mut lo: usize = 0;
        #[cfg(verus_keep_ghost)]
        proof! { assert(next@ =~= run@.subrange(0, 0)); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                ieee(), width > 0, lo <= n, n == run@.len(), next@.to_multiset() == run@.subrange(0, lo as int).to_multiset(),
                forall|k: int| 0 <= k < n ==> (#[trigger] run@[k]) < nodes.nodes().len(),
            decreases n - lo,
        ))]
        while lo < n {
            let mid = if n - lo > width { lo + width } else { n };
            let hi = if n - mid > width { mid + width } else { n };
            merge(nodes, run.as_slice(), lo, mid, hi, across, &mut next);
            #[cfg(verus_keep_ghost)]
            proof! { joined_ranges(run@, 0, lo as int, hi as int); }
            lo = hi;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(run@.subrange(0, n as int) =~= run@);
            same_members(next@, run@);
        }
        run = next;
        width = if width > n / 2 { n } else { width * 2 };
    }
    run
}

/// Puts `ids[from..to]` in the order of their middles and leaves the others where they are.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires ieee(), from <= to <= old(ids)@.len(), present(nodes.nodes(), old(ids)@),
    ensures
        final(ids)@.len() == old(ids)@.len(),
        forall|id: usize| #[trigger] final(ids)@.contains(id) == old(ids)@.contains(id),
        forall|k: int| 0 <= k < from || to <= k < old(ids)@.len() ==> #[trigger] final(ids)@[k] == old(ids)@[k],
))]
fn arrange_part(nodes: &Nodes, ids: &mut Vec<usize>, from: usize, to: usize, across: bool) {
    let run = in_order_of_middles(nodes, ids.as_slice(), from, to, across);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = ids@; let ghost part = before.subrange(from as int, to as int); }
    #[cfg(verus_keep_ghost)]
    proof! { same_members(run@, part); }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= run@.len(), run@.len() == to - from, from <= to <= before.len(), ids@.len() == before.len(),
            forall|k: int| 0 <= k < at ==> #[trigger] ids@[from + k] == run@[k],
            forall|k: int| 0 <= k < from || from + at <= k < before.len() ==> #[trigger] ids@[k] == before[k],
        decreases run@.len() - at,
    ))]
    while at < run.len() {
        ids[from + at] = run[at];
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let (head, tail) = (before.subrange(0, from as int), before.subrange(to as int, before.len() as int));
        assert(before =~= head + part + tail);
        assert forall|k: int| from <= k < to implies #[trigger] ids@[k] == run@[k - from] by { assert(ids@[from + (k - from)] == run@[k - from]); }
        assert(ids@ =~= head + run@ + tail);
        assert forall|id: usize| #[trigger] ids@.contains(id) == before.contains(id) by {
            in_either_part(head + part, tail, id);
            in_either_part(head, part, id);
            in_either_part(head + run@, tail, id);
            in_either_part(head, run@, id);
            assert(run@.contains(id) == part.contains(id));
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E, W> Arranges<E> for ByMiddles<W>
where
    W: Spends<E>,
{
    fn tile(&self, length: usize) -> usize { tile_of(length) }

    fn arrange(&mut self, nodes: &Nodes, ids: &mut Vec<usize>, from: usize, to: usize, across: bool) -> Result<(), E> {
        match self.0.sort(to - from) { Ok(()) => {}, Err(error) => return Err(error) }
        arrange_part(nodes, ids, from, to, across);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{super::nodes::packed, *};

    struct Free;

    impl Spends<()> for Free {
        fn sort(&mut self, _: usize) -> Result<(), ()> { Ok(()) }
    }

    #[test]
    fn a_tile_is_what_the_square_root_gives() {
        for length in (0..5000).chain([65_535, 65_536, 65_537, 1_000_000, 16 * 1000 * 1000, 16 * 1000 * 1000 + 1]) {
            let rooted = (((length as f64 / 16.0).ceil().sqrt().ceil() as usize) * 16).max(16);
            assert_eq!(tile_of(length), rooted, "{length}");
        }
        assert_eq!(tile_of(1 << 40), 16 << 18);
    }

    #[test]
    fn nodes_are_sorted_as_the_library_sorts_them() {
        let mut state = 17_u64;
        let mut next = || {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            f64::from((state >> 60) as u32)
        };
        for length in [0, 1, 2, 3, 7, 16, 17, 100] {
            let boxes: Vec<_> = (0..length).map(|_| [next(), next(), next(), next()]).collect();
            let (nodes, _) = packed::<(), _>(&boxes, 0, &mut ByMiddles(Free)).unwrap();
            for (across, side) in [(true, 0), (false, 1)] {
                let mut ids: Vec<usize> = (0..length).rev().collect();
                let mut sorted = ids.clone();
                let part = length / 5..length - length / 7;
                arrange_part(&nodes, &mut ids, part.start, part.end, across);
                sorted[part].sort_by(|&a, &b| (boxes[a][side] + boxes[a][side + 2]).total_cmp(&(boxes[b][side] + boxes[b][side + 2])));
                assert_eq!(ids, sorted);
            }
        }
    }
}
