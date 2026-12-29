//! A timeline kept as a tree and one kept as a list of its points hold the same points after an edit and answer the same.
//! What a decision writes of the tree reads back, and the next decision begins with the tree that this one left.

use vstd::prelude::*;

use crate::{
    big_endian,
    signed_word::signed_words,
    node_bytes::one_shape,
    place::Place,
    scan::{At, Point, Scan, canonical, merge, quantity, scanned},
    tree::{Disk, Fault, Node, Timeline, held, list_of, run_stands, tree_kept, whole, writable},
};

verus! {

/// Two instants with no point between them have the same quantity.
proof fn nothing_moves_between(run: Seq<Point>, t: u64, u: u64)
    requires forall|i: int| 0 <= i < run.len() ==> ((#[trigger] run[i]).at.0 <= t <==> run[i].at.0 <= u),
    ensures quantity(run, t) == quantity(run, u),
    decreases run.len(),
{
    reveal(quantity);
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
    reveal(quantity);
    if run.len() > 0 {
        let fewer = run.drop_last();
        assert(run.last() == run[run.len() - 1]);
        assert forall|i: int| 0 <= i < fewer.len() implies (#[trigger] fewer[i]).at.0 < run.last().at.0 by {
            assert(fewer[i] == run[i]);
        }
        if t > 0 { nothing_moves_between(fewer, t, (t - 1) as u64); } else {
            assert(fewer.len() == 0) by { if fewer.len() > 0 { assert(fewer[0].at.0 < 0); } }
            assert(quantity(fewer, 0) == 0);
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
            reveal(quantity);
            assert(quantity(left, t) == quantity(right, t));
        }
        one_list(one, other);
        assert(left =~= one.push(left.last()));
        assert(right =~= other.push(right.last()));
    }
}

/// An edit leaves the tree with exactly the points of a list with the same edit, and a scan of the tree answers what a scan
/// of the list answers, whatever shape the edits have left.
#[verifier::spinoff_prover]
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

/// `after` is the store `before` once the listed nodes are written.
spec fn written_over(before: Disk, after: Disk, moved: Seq<(Place, Option<&Node>)>) -> bool {
    &&& forall|i: int| 0 <= i < moved.len() ==> after((#[trigger] moved[i]).0) == held(moved[i].1)
    &&& forall|place: Place| (forall|i: int| 0 <= i < moved.len() ==> (#[trigger] moved[i]).0 != place) ==> #[trigger] after(place) == before(place)
}

/// LAW: the store that has what a decision moved holds the tree that the decision left, so the next one begins with a whole tree.
fn the_next_decision_begins_whole<R: Fn(Place) -> Result<Option<Option<Node>>, Fault>>(tree: &Timeline<R>)
    requires tree.ready(), whole(tree.view()),
{
    let moved = tree.moved();
    proof {
        let view = tree.view();
        assert forall|next: Disk| #[trigger] written_over(tree.disk(), next, moved@) implies whole(next) && list_of(next) == list_of(view) by {
            assert forall|q: Place| view(q) is Some || q == Place::ROOT implies view(q) == #[trigger] next(q) by {
                if exists|i: int| 0 <= i < moved@.len() && (#[trigger] moved@[i]).0 == q {
                    let i = choose|i: int| 0 <= i < moved@.len() && (#[trigger] moved@[i]).0 == q;
                    assert(held(moved@[i].1) == view(q));
                }
            }
            if view(Place::ROOT) is Some { tree_kept(view, next, Place::ROOT); }
        }
    }
}

/// LAW: a node that the canonical tree can hold is read as it was written.
fn a_written_node_reads_back(place: Place, node: &Node)
    requires place.proper(), writable(place, node.shape()),
{
    let bytes = node.encode();
    let read = Node::decode(place, bytes.as_slice());
    assert(read is Some);
    proof { one_shape(read->0.shape(), node.shape()); }
    assert(read->0.shape() == node.shape());
}

/// LAW: an instant is read as it was written, and the tree has the instants in their order.
fn an_instant_reads_back(a: i64, b: i64) {
    let (x, y) = (At::new(a), At::new(b));
    proof { signed_words(a, b); }
    assert(x.0 < y.0 <==> a < b);
    let back = x.micros();
    proof { signed_words(back, a); }
    assert(back == a);
}

/// LAW: two places never share a key.
fn a_place_has_its_own_key(a: Place, b: Place) {
    let (x, y) = (a.to_bytes(), b.to_bytes());
    proof {
        if x@ == y@ {
            assert(x@[0] == a.depth && y@[0] == b.depth);
            assert(x@.skip(1) =~= big_endian::bytes(a.first.0));
            assert(y@.skip(1) =~= big_endian::bytes(b.first.0));
            big_endian::value_bytes(a.first.0);
            big_endian::value_bytes(b.first.0);
        }
    }
    assert(x@ == y@ ==> a == b);
}

} // verus!
