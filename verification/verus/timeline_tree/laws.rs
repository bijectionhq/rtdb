//! A timeline kept as a tree and one kept as a list of its points hold the same points after an edit and answer the same.

use vstd::prelude::*;

use crate::{
    place::Place,
    scan::{At, Point, Scan, canonical, merge, quantity, scanned},
    tree::{Fault, Node, Timeline, list_of, run_stands, whole},
};

verus! {

/// Two instants with no point between them have the same quantity.
proof fn nothing_moves_between(run: Seq<Point>, t: u64, u: u64)
    requires forall|i: int| 0 <= i < run.len() ==> ((#[trigger] run[i]).at.0 <= t <==> run[i].at.0 <= u),
    ensures quantity(run, t) == quantity(run, u),
    decreases run.len(),
{
    if run.len() > 0 {
        let fewer = run.drop_last();
        assert forall|i: int| 0 <= i < fewer.len() implies ((#[trigger] fewer[i]).at.0 <= t <==> fewer[i].at.0 <= u) by {
            assert(fewer[i] == run[i]);
        }
        nothing_moves_between(fewer, t, u);
        assert(run.last() == run[run.len() - 1]);
    }
}

/// What the quantity moves by at the instant `t`.
spec fn step(run: Seq<Point>, t: u64) -> int { quantity(run, t) - if t > 0 { quantity(run, (t - 1) as u64) } else { 0 } }

/// The quantity steps by the change of the last point at its instant, and does not step past the last point.
proof fn the_last_step(run: Seq<Point>, t: u64)
    requires canonical(run), run.len() > 0 ==> run.last().at.0 <= t,
    ensures step(run, t) == if run.len() > 0 && run.last().at.0 == t { run.last().change as int } else { 0 },
{
    if run.len() > 0 {
        let fewer = run.drop_last();
        assert(run.last() == run[run.len() - 1]);
        assert forall|i: int| 0 <= i < fewer.len() implies (#[trigger] fewer[i]).at.0 < run.last().at.0 by {
            assert(fewer[i] == run[i]);
        }
        if t > 0 { nothing_moves_between(fewer, t, (t - 1) as u64); } else {
            assert(fewer.len() == 0) by { if fewer.len() > 0 { assert(fewer[0].at.0 < 0); } }
        }
    }
}

/// Canonical lists with the same quantity at every instant are the same list.
proof fn one_list(left: Seq<Point>, right: Seq<Point>)
    requires canonical(left), canonical(right), forall|t: u64| #[trigger] quantity(left, t) == quantity(right, t),
    ensures left == right,
    decreases left.len() + right.len(),
{
    if left.len() == 0 && right.len() == 0 {
        assert(left =~= right);
    } else {
        let t = if right.len() == 0 || (left.len() > 0 && left.last().at.0 >= right.last().at.0) { left.last().at.0 } else { right.last().at.0 };
        the_last_step(left, t);
        the_last_step(right, t);
        assert(quantity(left, t) == quantity(right, t));
        if t > 0 { assert(quantity(left, (t - 1) as u64) == quantity(right, (t - 1) as u64)); }
        if left.len() > 0 { assert(left.last() == left[left.len() - 1]); }
        if right.len() > 0 { assert(right.last() == right[right.len() - 1]); }
        assert(left.len() > 0 && right.len() > 0 && left.last().at.0 == t && right.last().at.0 == t);
        assert(left.last() == right.last());
        let (one, other) = (left.drop_last(), right.drop_last());
        assert(canonical(one)) by { assert forall|i: int| 0 <= i < one.len() implies one[i] == left[i] by {} }
        assert(canonical(other)) by { assert forall|i: int| 0 <= i < other.len() implies other[i] == right[i] by {} }
        assert forall|t: u64| #[trigger] quantity(one, t) == quantity(other, t) by {
            assert(quantity(left, t) == quantity(right, t));
        }
        one_list(one, other);
        assert(left =~= one.push(left.last()));
        assert(right =~= other.push(right.last()));
    }
}

/// An edit leaves the tree with exactly the points of a list with the same edit, and a scan of the tree answers what a scan
/// of the list answers, whatever shape the edits have left.
fn a_tree_answers_as_a_list<R: Fn(Place) -> Result<Option<Option<Node>>, Fault>>(
    tree: &mut Timeline<R>, points: &mut Vec<Point>, at: At, change: i128, from: At, to: Option<At>,
)
    requires
        old(tree).ready(), whole(old(tree).view()), list_of(old(tree).view()) == old(points)@, canonical(old(points)@),
        old(points)@.len() < usize::MAX, change != 0, to matches Some(to) ==> from.0 < to.0,
{
    let ghost before = points@;
    if let Ok(()) = tree.shift(at, change) {
        if let Ok(()) = merge(points, Point { at, change }) {
            let ghost list = list_of(tree.view());
            proof {
                assert forall|t: u64| #[trigger] quantity(list, t) == quantity(points@, t) by {
                    assert(quantity(points@, t) == quantity(before, t) + if at.0 <= t { change as int } else { 0 });
                }
                if tree.view()(Place::ROOT) is Some { run_stands(tree.view(), Place::ROOT); } else {
                    assert(list =~= Seq::<Point>::empty());
                }
                one_list(list, points@);
            }
            let mut scan = Scan::new(from, to);
            proof { assert(Seq::<Point>::empty() + points@ =~= points@); }
            if let Ok(()) = scan.leaf(points.as_slice()) {
                proof { scanned(scan, points@); }
                let of_list = scan.answer();
                if let Ok(of_tree) = tree.highest(from, to) {
                    assert(of_tree == of_list);
                }
            }
        }
    }
}

} // verus!
