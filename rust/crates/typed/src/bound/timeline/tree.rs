//! The change points of a timeline in a radix tree over time. Every edit and every scan of the tree gives what the same edit
//! and the same scan of one list of the points would give.
//!
//! `verification/verus/timeline_tree` mounts this file.
#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::{btree::*, cmp::OrdSpec, iter::IteratorSpec}};

use super::{
    place::{DEPTHS, Place},
    scan::{At, Point, Scan, merge},
    span::Span,
};
#[cfg(verus_keep_ghost)]
use super::{
    place::{agree_before, digit, free, next_digit, prefix, range_of},
    scan::{canonical, changes, greatest, in_order, quantity, quantity_joined, quantity_of_one, scanned, within},
};

/// The most change points one leaf holds.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const LEAF: usize = 64;

/// A child of an inner node. It is a leaf exactly when it holds at most [`LEAF`] points.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Child {
    pub place: Place,
    pub span: Span,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Node {
    Leaf(Vec<Point>),
    Inner(Vec<Child>),
}

/// Why the timeline could not be read or moved.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Fault {
    /// Nodes to read before the change can be judged.
    Unread(Vec<Place>),
    /// A stored node contradicts the tree, or a sum passes its type.
    Invalid,
}

/// A timeline as one decision reads and moves it. `read` answers `None` for a node not read yet and `Some(None)` for a known
/// absence. A decision that meets a fault drops the timeline.
pub struct Timeline<R> {
    pub(super) read: R,
    /// What `read` answered, by [`Place::to_key`].
    pub(super) stored: BTreeMap<u128, Option<Node>>,
    pub(super) nodes: BTreeMap<u128, Option<Node>>,
}

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {
    axiom_key_obeys_cmp_spec_meaning,
    lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq,
};

/// What a node holds.
pub enum Shape {
    Leaf(Seq<Point>),
    Inner(Seq<Child>),
}

pub type Disk = spec_fn(Place) -> Option<Shape>;

impl Node {
    pub open spec fn shape(self) -> Shape {
        match self {
            Node::Leaf(points) => Shape::Leaf(points@),
            Node::Inner(children) => Shape::Inner(children@),
        }
    }
}

pub(super) open spec fn shape(node: Option<Node>) -> Option<Shape> {
    match node { Some(node) => Some(node.shape()), None => None }
}

/// The points under `place`, in the order that the tree lists them.
pub open spec fn run_of(disk: Disk, place: Place) -> Seq<Point>
    decreases 12 - place.depth, 1nat, 0nat,
{
    if place.depth > DEPTHS {
        Seq::empty()
    } else {
        match disk(place) {
            Some(Shape::Leaf(points)) => points,
            Some(Shape::Inner(children)) => runs(disk, place.depth as int, children),
            None => Seq::empty(),
        }
    }
}

/// The points under `children` of a node at `depth`.
pub open spec fn runs(disk: Disk, depth: int, children: Seq<Child>) -> Seq<Point>
    decreases 12 - depth, 0nat, children.len(),
{
    if children.len() == 0 || !(0 <= depth <= DEPTHS) {
        Seq::empty()
    } else {
        let last = children.last();
        runs(disk, depth, children.drop_last()) + if depth < last.place.depth <= DEPTHS { run_of(disk, last.place) } else { Seq::empty() }
    }
}

pub open spec fn leaf_fits(place: Place, points: Seq<Point>) -> bool {
    &&& 0 < points.len() <= LEAF
    &&& canonical(points)
    &&& forall|i: int| 0 <= i < points.len() ==> prefix((#[trigger] points[i]).at.0, place.depth as int) == place.first.0
}

/// The children of a node at `depth` lie in its range and in the order of their digits there.
pub open spec fn in_digits(depth: int, first: u64, children: Seq<Child>) -> bool {
    &&& forall|i: int| 0 <= i < children.len() ==> prefix((#[trigger] children[i]).place.first.0, depth) == first
    &&& forall|i: int, j: int| 0 <= i < j < children.len() ==>
        digit((#[trigger] children[i]).place.first.0, depth) < digit((#[trigger] children[j]).place.first.0, depth)
}

/// Where a child lies under a node at `depth`: a leaf one digit deeper, a fuller range at the digit its points differ in.
pub open spec fn lies(depth: int, child: Child) -> bool {
    &&& child.place.proper()
    &&& child.span.points > 0
    &&& if child.span.points <= LEAF { child.place.depth == depth + 1 } else { depth < child.place.depth < DEPTHS }
}

/// Whether the canonical tree can hold this node at `place`.
pub open spec fn fits(place: Place, shape: Shape) -> bool {
    match shape {
        Shape::Leaf(points) => leaf_fits(place, points),
        Shape::Inner(children) => {
            &&& place.depth < DEPTHS
            &&& children.len() > 1 || (children.len() == 1 && place.depth == 0 && place.first.0 == 0)
            &&& in_digits(place.depth as int, place.first.0, children)
            &&& forall|i: int| 0 <= i < children.len() ==> lies(place.depth as int, #[trigger] children[i])
        },
    }
}

/// What the spans of `children` add up to, one after another: the points, the change and the peak. `None` where a sum passes
/// its type.
pub open spec fn total(children: Seq<Child>) -> Option<(int, int, int)>
    decreases children.len(),
{
    if children.len() == 0 {
        None
    } else if children.len() == 1 {
        Some((children[0].span.points as int, children[0].span.net as int, children[0].span.high as int))
    } else {
        match total(children.drop_last()) {
            None => None,
            Some((points, net, high)) => {
                let next = children.last().span;
                if points + next.points <= u64::MAX && i128::MIN <= net + next.net <= i128::MAX
                    && i128::MIN <= net + next.high <= i128::MAX
                {
                    Some((points + next.points, net + next.net, if high >= net + next.high { high } else { net + next.high }))
                } else {
                    None
                }
            },
        }
    }
}

/// Whether the bytes of this node at `place` are read again: it fits there, and the sums over its children are numbers.
pub open spec fn writable(place: Place, shape: Shape) -> bool {
    &&& fits(place, shape)
    &&& shape matches Shape::Inner(children) ==> (total(children) matches Some(all) && all.0 > LEAF)
}

/// The tree under `place` is canonical, and each span in it describes what lies under its child.
pub open spec fn sound(disk: Disk, place: Place) -> bool
    decreases 12 - place.depth, 1nat,
{
    &&& place.proper()
    &&& disk(place) is Some
    &&& writable(place, disk(place)->0)
    &&& disk(place)->0 matches Shape::Inner(children) ==> {
        &&& runs(disk, place.depth as int, children).len() > LEAF
        &&& forall|i: int| 0 <= i < children.len() ==> child_ok(disk, place.depth as int, #[trigger] children[i])
    }
}

/// `child` describes the canonical tree under its place, as a child of a node at `depth`.
pub open spec fn child_ok(disk: Disk, depth: int, child: Child) -> bool
    decreases 12 - depth, 0nat,
{
    &&& 0 <= depth < child.place.depth <= DEPTHS
    &&& lies(depth, child)
    &&& sound(disk, child.place)
    &&& child.span.of(changes(run_of(disk, child.place)))
    &&& child.span.points <= LEAF <==> disk(child.place)->0 is Leaf
}

pub(super) open spec fn family(disk: Disk, depth: int, first: u64, children: Seq<Child>) -> bool {
    &&& 0 <= depth < DEPTHS
    &&& in_digits(depth, first, children)
    &&& forall|i: int| 0 <= i < children.len() ==> child_ok(disk, depth, #[trigger] children[i])
}

/// `after` differs from `before` only in the range of `at` at `depth`, at that depth or deeper.
pub(super) open spec fn only_in(before: Disk, after: Disk, depth: int, at: u64) -> bool {
    forall|q: Place| #![trigger after(q)] #![trigger before(q)] !q.below(depth, at) ==> before(q) == after(q)
}

pub(super) open spec fn put(disk: Disk, place: Place, node: Option<Shape>) -> Disk {
    |q: Place| if q == place { node } else { disk(q) }
}

/// Every span describes the points under its child.
pub(super) open spec fn spanned(disk: Disk, depth: int, children: Seq<Child>) -> bool {
    0 <= depth <= DEPTHS && forall|i: int| 0 <= i < children.len() ==> depth < (#[trigger] children[i]).place.depth <= DEPTHS
        && children[i].span.of(changes(run_of(disk, children[i].place)))
}

/// `span` describes the points of a node.
pub(super) open spec fn describes(span: Span, shape: Shape) -> bool {
    match shape {
        Shape::Leaf(points) => span.of(changes(points)),
        Shape::Inner(children) => forall|disk: Disk, depth: int| #[trigger] spanned(disk, depth, children)
            ==> span.of(changes(runs(disk, depth, children))),
    }
}

/// The list of the points that a timeline holds.
pub open spec fn list_of(disk: Disk) -> Seq<Point> { run_of(disk, Place::ROOT) }

pub open spec fn whole(disk: Disk) -> bool { disk(Place::ROOT) is None || sound(disk, Place::ROOT) }

/// `after` is `before` with `change` added from `at` onward.
pub open spec fn moved_by(before: Seq<Point>, after: Seq<Point>, point: Point) -> bool {
    forall|t: u64| #[trigger] quantity(after, t) == quantity(before, t) + if point.at.0 <= t { point.change as int } else { 0 }
}

pub(super) proof fn runs_joined(disk: Disk, depth: int, left: Seq<Child>, right: Seq<Child>)
    ensures runs(disk, depth, left + right) == runs(disk, depth, left) + runs(disk, depth, right),
    decreases right.len(),
{
    if right.len() == 0 {
        assert(left + right =~= left);
        assert(runs(disk, depth, left) + runs(disk, depth, right) =~= runs(disk, depth, left));
    } else {
        assert((left + right).drop_last() =~= left + right.drop_last());
        assert((left + right).last() == right.last());
        runs_joined(disk, depth, left, right.drop_last());
        assert(runs(disk, depth, left + right) =~= runs(disk, depth, left) + runs(disk, depth, right));
    }
}

/// A sum that passes its type does so for every longer list.
proof fn total_ends(children: Seq<Child>, n: int)
    requires 1 <= n <= children.len(), total(children.take(n)) is None,
    ensures total(children) is None,
    decreases children.len(),
{
    if n == children.len() {
        assert(children.take(n) =~= children);
    } else {
        assert(children.drop_last().take(n) =~= children.take(n));
        total_ends(children.drop_last(), n);
    }
}

proof fn runs_of_one(disk: Disk, depth: int, child: Child)
    requires 0 <= depth < child.place.depth <= DEPTHS,
    ensures runs(disk, depth, seq![child]) == run_of(disk, child.place),
{
    assert(seq![child].drop_last() =~= Seq::<Child>::empty());
    assert(runs(disk, depth, seq![child].drop_last()) =~= Seq::<Point>::empty());
    assert(runs(disk, depth, seq![child]) =~= run_of(disk, child.place));
}

/// The points under a canonical tree are canonical and lie in its range.
pub(super) proof fn run_stands(disk: Disk, place: Place)
    requires sound(disk, place),
    ensures
        canonical(run_of(disk, place)), run_of(disk, place).len() > 0,
        forall|k: int| 0 <= k < run_of(disk, place).len() ==>
            prefix((#[trigger] run_of(disk, place)[k]).at.0, place.depth as int) == place.first.0,
    decreases 12 - place.depth, 1nat, 0nat,
{
    if let Some(Shape::Inner(children)) = disk(place) {
        runs_stand(disk, place.depth as int, place.first.0, children);
    }
}

/// The points under the children of a node are canonical, and their digits are among those of the children.
pub(super) proof fn runs_stand(disk: Disk, depth: int, first: u64, children: Seq<Child>)
    requires family(disk, depth, first, children),
    ensures
        canonical(runs(disk, depth, children)), runs(disk, depth, children).len() >= children.len(),
        forall|k: int| 0 <= k < runs(disk, depth, children).len() ==>
            prefix((#[trigger] runs(disk, depth, children)[k]).at.0, depth) == first
            && digit(runs(disk, depth, children)[k].at.0, depth) <= digit(children.last().place.first.0, depth),
    decreases 12 - depth, 0nat, children.len(),
{
    if children.len() > 0 {
        let fewer = children.drop_last();
        let child = children.last();
        assert(child == children[children.len() - 1]);
        assert(family(disk, depth, first, fewer)) by {
            assert forall|i: int| 0 <= i < fewer.len() implies child_ok(disk, depth, #[trigger] fewer[i]) by { assert(fewer[i] == children[i]); }
            assert forall|i: int| 0 <= i < fewer.len() implies prefix((#[trigger] fewer[i]).place.first.0, depth) == first by {
                assert(fewer[i] == children[i]);
            }
            assert forall|i: int, j: int| 0 <= i < j < fewer.len() implies
                digit((#[trigger] fewer[i]).place.first.0, depth) < digit((#[trigger] fewer[j]).place.first.0, depth) by {
                assert(fewer[i] == children[i] && fewer[j] == children[j]);
            }
        }
        runs_stand(disk, depth, first, fewer);
        assert(child_ok(disk, depth, child));
        run_stands(disk, child.place);
        let (left, right) = (runs(disk, depth, fewer), run_of(disk, child.place));
        let all = runs(disk, depth, children);
        assert(all == left + right);
        assert forall|k: int| 0 <= k < right.len() implies prefix((#[trigger] right[k]).at.0, depth) == first
            && digit(right[k].at.0, depth) == digit(child.place.first.0, depth) by {
            shares_digit(right[k].at.0, depth, child.place);
        }
        if fewer.len() > 0 {
            assert(fewer.last() == children[children.len() - 2]);
            assert(digit(children[children.len() - 2].place.first.0, depth) < digit(children[children.len() - 1].place.first.0, depth));
        } else {
            assert(left =~= Seq::<Point>::empty());
        }
        assert forall|k: int| 0 <= k < all.len() implies prefix((#[trigger] all[k]).at.0, depth) == first
            && digit(all[k].at.0, depth) <= digit(child.place.first.0, depth) && all[k].change != 0 by {
            if k < left.len() { assert(all[k] == left[k]); } else { assert(all[k] == right[k - left.len()]); }
        }
        assert forall|i: int, j: int| 0 <= i < j < all.len() implies (#[trigger] all[i]).at.0 < (#[trigger] all[j]).at.0 by {
            if j < left.len() {
                assert(all[i] == left[i] && all[j] == left[j]);
            } else if i >= left.len() {
                assert(all[i] == right[i - left.len()] && all[j] == right[j - left.len()]);
            } else {
                assert(all[i] == left[i] && all[j] == right[j - left.len()]);
                next_digit(all[i].at.0, all[j].at.0, depth);
            }
        }
    }
}

/// What lies in a deeper range has the digits of its first instant.
proof fn shares_digit(at: u64, depth: int, place: Place)
    requires 0 <= depth < place.depth, place.proper(), prefix(at, place.depth as int) == place.first.0,
    ensures
        prefix(at, depth) == prefix(place.first.0, depth), prefix(at, depth + 1) == prefix(place.first.0, depth + 1),
        digit(at, depth) == digit(place.first.0, depth),
{
    agree_before(at, place.first.0, depth, place.depth as int);
    agree_before(at, place.first.0, depth + 1, place.depth as int);
    next_digit(at, place.first.0, depth);
}

/// A tree is as it was where no node in its range changed.
pub(super) proof fn tree_kept(before: Disk, after: Disk, place: Place)
    requires
        sound(before, place),
        forall|q: Place| q.below(place.depth as int, place.first.0) && before(q) is Some ==> before(q) == #[trigger] after(q),
    ensures sound(after, place), run_of(after, place) == run_of(before, place), after(place) == before(place),
    decreases 12 - place.depth, 1nat, 0nat,
{
    assert(place.below(place.depth as int, place.first.0));
    assert(before(place) == after(place));
    if let Some(Shape::Inner(children)) = before(place) {
        let depth = place.depth as int;
        assert(family(before, depth, place.first.0, children));
        assert forall|i: int, q: Place| 0 <= i < children.len() && #[trigger] q.below(children[i].place.depth as int, children[i].place.first.0)
            && before(q) is Some implies before(q) == after(q) by {
            assert(child_ok(before, depth, children[i]));
            agree_before(q.first.0, children[i].place.first.0, depth, children[i].place.depth as int);
            assert(prefix(children[i].place.first.0, depth) == place.first.0);
            assert(q.below(depth, place.first.0));
        }
        family_kept(before, after, depth, place.first.0, children);
        assert forall|i: int| 0 <= i < children.len() implies child_ok(after, depth, #[trigger] children[i]) by {}
        assert(sound(after, place));
    }
}

/// The children of a node are as they were where nothing under any of them changed.
proof fn family_kept(before: Disk, after: Disk, depth: int, first: u64, children: Seq<Child>)
    requires
        family(before, depth, first, children),
        forall|i: int, q: Place| 0 <= i < children.len() && #[trigger] q.below(children[i].place.depth as int, children[i].place.first.0)
            && before(q) is Some ==> before(q) == after(q),
    ensures family(after, depth, first, children), runs(after, depth, children) == runs(before, depth, children),
    decreases 12 - depth, 0nat, children.len(),
{
    if children.len() > 0 {
        let fewer = children.drop_last();
        let n = children.len() - 1;
        let child = children[n];
        assert(child_ok(before, depth, child));
        part_of_family(before, depth, first, children, 0, n);
        assert(children.subrange(0, n) =~= fewer);
        assert forall|i: int, q: Place| 0 <= i < fewer.len() && #[trigger] q.below(fewer[i].place.depth as int, fewer[i].place.first.0)
            && before(q) is Some implies before(q) == after(q) by {
            assert(fewer[i] == children[i]);
            assert(q.below(children[i].place.depth as int, children[i].place.first.0));
        }
        family_kept(before, after, depth, first, fewer);
        assert forall|q: Place| q.below(child.place.depth as int, child.place.first.0) && before(q) is Some
            implies before(q) == #[trigger] after(q) by {
            assert(q.below(children[n].place.depth as int, children[n].place.first.0));
        }
        tree_kept(before, after, child.place);
        assert(child_ok(after, depth, child));
        assert forall|i: int| 0 <= i < children.len() implies child_ok(after, depth, #[trigger] children[i]) by {
            if i < n { assert(fewer[i] == children[i]); }
        }
    }
}

proof fn part_of_family(disk: Disk, depth: int, first: u64, children: Seq<Child>, from: int, to: int)
    requires family(disk, depth, first, children), 0 <= from <= to <= children.len(),
    ensures family(disk, depth, first, children.subrange(from, to)),
{
    let part = children.subrange(from, to);
    assert forall|i: int| 0 <= i < part.len() implies child_ok(disk, depth, #[trigger] part[i])
        && prefix(part[i].place.first.0, depth) == first by { assert(part[i] == children[from + i]); }
    assert forall|i: int, j: int| 0 <= i < j < part.len() implies
        digit((#[trigger] part[i]).place.first.0, depth) < digit((#[trigger] part[j]).place.first.0, depth) by {
        assert(part[i] == children[from + i] && part[j] == children[from + j]);
    }
}

/// Children with another digit than `at` are as they were after a change in the range of `at` one digit deeper.
proof fn others_kept(before: Disk, after: Disk, depth: int, first: u64, children: Seq<Child>, at: u64)
    requires
        family(before, depth, first, children), prefix(at, depth) == first, only_in(before, after, depth + 1, at),
        forall|i: int| 0 <= i < children.len() ==> digit((#[trigger] children[i]).place.first.0, depth) != digit(at, depth),
    ensures family(after, depth, first, children), runs(after, depth, children) == runs(before, depth, children),
{
    assert forall|i: int, q: Place| 0 <= i < children.len() && #[trigger] q.below(children[i].place.depth as int, children[i].place.first.0)
        implies before(q) == after(q) by {
        let place = children[i].place;
        assert(child_ok(before, depth, children[i]));
        agree_before(q.first.0, place.first.0, depth + 1, place.depth as int);
        next_digit(place.first.0, at, depth);
        assert(!q.below(depth + 1, at));
    }
    family_kept(before, after, depth, first, children);
}

/// A leaf that fits its place is a child of a node one digit higher.
proof fn leaf_stands(disk: Disk, depth: int, child: Child, points: Seq<Point>)
    requires
        0 <= depth < DEPTHS, child.place.proper(), child.place.depth == depth + 1, disk(child.place) == Some(Shape::Leaf(points)),
        leaf_fits(child.place, points), child.span.of(changes(points)),
    ensures child_ok(disk, depth, child), run_of(disk, child.place) == points,
{
    assert(sound(disk, child.place));
}

/// An inner node over a sound family is a child of any node above it.
proof fn inner_stands(disk: Disk, depth: int, child: Child, children: Seq<Child>)
    requires
        0 <= depth < child.place.depth < DEPTHS, child.place.proper(), disk(child.place) == Some(Shape::Inner(children)),
        children.len() > 1, family(disk, child.place.depth as int, child.place.first.0, children),
        runs(disk, child.place.depth as int, children).len() > LEAF, describes(child.span, Shape::Inner(children)),
        total(children) matches Some(all) && all.0 == child.span.points,
    ensures child_ok(disk, depth, child), run_of(disk, child.place) == runs(disk, child.place.depth as int, children),
{
    reveal(describes);
    let shape = Shape::Inner(children);
    if let Shape::Inner(inner) = shape { assert(inner == children); }
    family_spanned(disk, child.place.depth as int, child.place.first.0, children);
    assert(spanned(disk, child.place.depth as int, children));
    let list = runs(disk, child.place.depth as int, children);
    assert(child.span.of(changes(list)));
    assert(changes(list).len() == list.len());
    assert(child.span.points > LEAF);
    assert(fits(child.place, Shape::Inner(children)));
    assert(writable(child.place, Shape::Inner(children)));
    assert(sound(disk, child.place));
}

#[verifier::spinoff_prover]
proof fn removed_child_stands(
    before: Disk, after: Disk, depth: int, first: u64, held: Seq<Child>, left: Seq<Child>, right: Seq<Child>, now: Seq<Child>, child: Child, point: Point,
)
    requires
        now == left + right,
        family(before, depth, first, held),
        family(after, depth, first, left),
        family(after, depth, first, right),
        runs(after, depth, left) == runs(before, depth, left),
        runs(after, depth, right) == runs(before, depth, right),
        runs(before, depth, held) == runs(before, depth, left) + run_of(before, child.place) + runs(before, depth, right),
        moved_by(run_of(before, child.place), Seq::empty(), point),
        forall|k: int| 0 <= k < left.len() ==> digit((#[trigger] left[k]).place.first.0, depth) < digit(point.at.0, depth),
        forall|k: int| 0 <= k < right.len() ==> digit((#[trigger] right[k]).place.first.0, depth) > digit(point.at.0, depth),
    ensures
        family(after, depth, first, now),
        runs(after, depth, now) == runs(before, depth, left) + runs(before, depth, right),
        moved_by(runs(before, depth, held), runs(after, depth, now), point),
{
    let none = Seq::<Child>::empty();
    assert(runs(after, depth, none) =~= Seq::<Point>::empty());
    family_joined(after, depth, first, left, none, right, point.at.0);
    assert(now =~= left + none + right);
    moved_within(runs(before, depth, left), run_of(before, child.place), Seq::empty(), runs(before, depth, right), point);
}

#[verifier::spinoff_prover]
proof fn scan_step_take(
    start: Scan, reached: Scan, scan: Scan, done: Seq<Point>, part: Seq<Point>, rest: Seq<Point>, begins: At, ends: At, span: Span,
)
    requires
        within(part, begins, ends),
        span.of(changes(part)),
        !reached.is_past(begins),
        forall|run: Seq<Point>| #[trigger] reached.passed(run) && in_order(run + part) ==> scan.passed(run + part),
        forall|run: Seq<Point>| #[trigger] start.passed(run) && in_order(run + (done + part + rest)) ==>
            exists|n: int| 0 <= n <= done.len() && #[trigger] reached.passed(run + done.take(n)) && reached.stops(done, n),
        forall|run: Seq<Point>, n: int| #![trigger reached.passed(run + done.take(n))]
            start.passed(run) && in_order(run + (done + part + rest)) && 0 <= n < done.len() && reached.stops(done, n)
                ==> reached.is_past(begins),
    ensures
        forall|run: Seq<Point>| #[trigger] start.passed(run) && in_order(run + (done + part + rest)) ==>
            exists|n: int| 0 <= n <= (done + part).len() && #[trigger] scan.passed(run + (done + part).take(n)) && scan.stops(done + part, n),
{
    let all = done + part + rest;
    assert forall|run: Seq<Point>| #[trigger] start.passed(run) && in_order(run + all) implies
        exists|n: int| 0 <= n <= (done + part).len() && #[trigger] scan.passed(run + (done + part).take(n)) && scan.stops(done + part, n) by {
        assert(run + done + part =~= (run + all).take((run.len() + done.len() + part.len()) as int));
        let n = choose|n: int| 0 <= n <= done.len() && #[trigger] reached.passed(run + done.take(n)) && reached.stops(done, n);
        if n < done.len() {
            assert(reached.is_past(begins));
            assert(false);
        }
        assert(done.take(n) =~= done);
        assert(reached.passed(run + done) && in_order(run + done + part));
        assert(scan.passed(run + done + part));
        let m = (done + part).len() as int;
        assert(run + (done + part).take(m) =~= run + done + part);
        assert(scan.stops(done + part, m));
    }
}

#[verifier::spinoff_prover]
proof fn scan_step_child(
    start: Scan, reached: Scan, scan: Scan, done: Seq<Point>, part: Seq<Point>, rest: Seq<Point>, begins: At,
)
    requires
        !reached.is_past(begins),
        reached.reached(scan, part),
        forall|run: Seq<Point>| #[trigger] start.passed(run) && in_order(run + (done + part + rest)) ==>
            exists|n: int| 0 <= n <= done.len() && #[trigger] reached.passed(run + done.take(n)) && reached.stops(done, n),
        forall|run: Seq<Point>, n: int| #![trigger reached.passed(run + done.take(n))]
            start.passed(run) && in_order(run + (done + part + rest)) && 0 <= n < done.len() && reached.stops(done, n)
                ==> reached.is_past(begins),
    ensures
        forall|run: Seq<Point>| #[trigger] start.passed(run) && in_order(run + (done + part + rest)) ==>
            exists|n: int| 0 <= n <= (done + part).len() && #[trigger] scan.passed(run + (done + part).take(n)) && scan.stops(done + part, n),
{
    let all = done + part + rest;
    assert forall|run: Seq<Point>| #[trigger] start.passed(run) && in_order(run + all) implies
        exists|n: int| 0 <= n <= (done + part).len() && #[trigger] scan.passed(run + (done + part).take(n)) && scan.stops(done + part, n) by {
        assert(run + done + part =~= (run + all).take((run.len() + done.len() + part.len()) as int));
        let n = choose|n: int| 0 <= n <= done.len() && #[trigger] reached.passed(run + done.take(n)) && reached.stops(done, n);
        if n < done.len() {
            assert(reached.is_past(begins));
            assert(false);
        }
        assert(done.take(n) =~= done);
        assert(reached.passed(run + done) && in_order(run + done + part));
        let m = choose|m: int| 0 <= m <= part.len() && #[trigger] scan.passed(run + done + part.take(m)) && scan.stops(part, m);
        assert(run + (done + part).take(done.len() + m) =~= run + done + part.take(m));
        assert forall|i: int| done.len() + m <= i < (done + part).len() implies scan.is_past((#[trigger] (done + part)[i]).at) by {
            assert((done + part)[i] == part[i - done.len()]);
        }
        assert(scan.passed(run + (done + part).take(done.len() + m)));
    }
}

proof fn family_spanned(disk: Disk, depth: int, first: u64, children: Seq<Child>)
    requires family(disk, depth, first, children),
    ensures
        spanned(disk, depth, children),
        forall|i: int| 0 <= i < children.len() ==> lies(depth, #[trigger] children[i]),
{
    assert forall|i: int| 0 <= i < children.len() implies depth < (#[trigger] children[i]).place.depth <= DEPTHS
        && children[i].span.of(changes(run_of(disk, children[i].place))) && lies(depth, children[i]) by {
        assert(child_ok(disk, depth, children[i]));
    }
}

/// A family whose child at `i` is replaced, removed or added.
proof fn family_joined(disk: Disk, depth: int, first: u64, left: Seq<Child>, middle: Seq<Child>, right: Seq<Child>, at: u64)
    requires
        family(disk, depth, first, left), family(disk, depth, first, middle), family(disk, depth, first, right),
        forall|i: int| 0 <= i < left.len() ==> digit((#[trigger] left[i]).place.first.0, depth) < digit(at, depth),
        forall|i: int| 0 <= i < middle.len() ==> digit((#[trigger] middle[i]).place.first.0, depth) == digit(at, depth),
        forall|i: int| 0 <= i < right.len() ==> digit((#[trigger] right[i]).place.first.0, depth) > digit(at, depth),
    ensures
        family(disk, depth, first, left + middle + right),
        runs(disk, depth, left + middle + right) == runs(disk, depth, left) + runs(disk, depth, middle) + runs(disk, depth, right),
{
    let all = left + middle + right;
    let (m, r) = (left.len() as int, (left.len() + middle.len()) as int);
    assert forall|i: int| 0 <= i < all.len() implies child_ok(disk, depth, #[trigger] all[i])
        && prefix(all[i].place.first.0, depth) == first by {
        if i < m { assert(all[i] == left[i]); } else if i < r { assert(all[i] == middle[i - m]); } else { assert(all[i] == right[i - r]); }
    }
    assert forall|i: int, j: int| 0 <= i < j < all.len() implies
        digit((#[trigger] all[i]).place.first.0, depth) < digit((#[trigger] all[j]).place.first.0, depth) by {
        if i < m { assert(all[i] == left[i]); } else if i < r { assert(all[i] == middle[i - m]); } else { assert(all[i] == right[i - r]); }
        if j < m { assert(all[j] == left[j]); } else if j < r { assert(all[j] == middle[j - m]); } else { assert(all[j] == right[j - r]); }
    }
    runs_joined(disk, depth, left + middle, right);
    runs_joined(disk, depth, left, middle);
}

/// Points that are moved in the middle of a list are moved in the list.
proof fn moved_within(left: Seq<Point>, before: Seq<Point>, after: Seq<Point>, right: Seq<Point>, point: Point)
    requires moved_by(before, after, point),
    ensures moved_by(left + before + right, left + after + right, point),
{
    assert forall|t: u64| #[trigger] quantity(left + after + right, t)
        == quantity(left + before + right, t) + if point.at.0 <= t { point.change as int } else { 0 } by {
        quantity_joined(left + before, right, t);
        quantity_joined(left, before, t);
        quantity_joined(left + after, right, t);
        quantity_joined(left, after, t);
        assert(quantity(after, t) == quantity(before, t) + if point.at.0 <= t { point.change as int } else { 0 });
    }
}

proof fn moved_from_nothing(point: Point)
    ensures moved_by(Seq::empty(), seq![point], point),
{
    assert forall|t: u64| #[trigger] quantity(seq![point], t)
        == quantity(Seq::empty(), t) + if point.at.0 <= t { point.change as int } else { 0 } by { quantity_of_one(point, t); }
}

proof fn only_in_wider(before: Disk, middle: Disk, after: Disk, depth: int, deeper: int, at: u64, other: u64)
    requires
        only_in(before, middle, depth, at), only_in(middle, after, deeper, other),
        0 <= depth <= deeper <= DEPTHS, prefix(other, depth) == prefix(at, depth),
    ensures only_in(before, after, depth, at),
{
    assert forall|q: Place| #![trigger after(q)] #![trigger before(q)] !q.below(depth, at) implies before(q) == after(q) by {
        if q.below(deeper, other) { agree_before(q.first.0, other, depth, deeper); }
        assert(before(q) == middle(q));
        assert(middle(q) == after(q));
    }
}

proof fn keys_name_places(left: Place, right: Place)
    ensures left.key() == right.key() <==> left == right,
{}

proof fn keys_are_ordered()
    ensures obeys_cmp::<u128>(), obeys_cmp::<&u128>(), obeys_cmp_concrete_eq::<u128>(), key_obeys_cmp_spec::<u128>(),
{
    reveal(obeys_cmp);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(obeys_cmp_concrete_eq);
}

/// What a listed change leaves at its place.
pub open spec fn held(node: Option<&Node>) -> Option<Shape> {
    match node { Some(node) => Some(node.shape()), None => None }
}

pub open spec fn distinct(places: Seq<Place>) -> bool {
    forall|i: int, j: int| 0 <= i < j < places.len() ==> #[trigger] places[i] != #[trigger] places[j]
}

/// `after` has all of `before` in front.
pub(super) open spec fn continues(before: Seq<Place>, after: Seq<Place>) -> bool {
    before.len() <= after.len() && forall|i: int| 0 <= i < before.len() ==> #[trigger] after[i] == before[i]
}

/// A walk of the nodes meets each of them once, in the order of their places.
spec fn walks(all: Seq<(&u128, &Option<Node>)>, nodes: Map<u128, Option<Node>>) -> bool {
    &&& forall|k: int| 0 <= k < all.len() ==> nodes.contains_key(*(#[trigger] all[k]).0) && nodes[*all[k].0] == *all[k].1
    &&& forall|key: u128| #[trigger] nodes.contains_key(key) ==> exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == key
    &&& forall|i: int, j: int| 0 <= i < j < all.len() ==> *(#[trigger] all[i]).0 < *(#[trigger] all[j]).0
}

proof fn nodes_walk(all: Seq<(&u128, &Option<Node>)>, nodes: Map<u128, Option<Node>>)
    requires
        forall|k: int| 0 <= k < all.len() ==> #[trigger] nodes.contains_key(*all[k].0) && nodes[*all[k].0] == *all[k].1,
        forall|key: u128| #[trigger] nodes.contains_key(key) ==> all.contains((&key, &nodes[key])),
        increasing_seq(all.map_values(|kv: (&u128, &Option<Node>)| *kv.0)),
    ensures walks(all, nodes),
{
    keys_are_ordered();
    let keys = all.map_values(|kv: (&u128, &Option<Node>)| *kv.0);
    axiom_increasing_seq_meaning(keys);
    assert forall|k: int| 0 <= k < all.len() implies nodes.contains_key(*(#[trigger] all[k]).0) && nodes[*all[k].0] == *all[k].1 by {
        let _ = nodes.contains_key(*all[k].0);
    }
    assert forall|key: u128| #[trigger] nodes.contains_key(key) implies exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == key by {
        let k = choose|k: int| 0 <= k < all.len() && all[k] == (&key, &nodes[key]);
        assert(*all[k].0 == key);
    }
    assert forall|i: int, j: int| 0 <= i < j < all.len() implies *(#[trigger] all[i]).0 < *(#[trigger] all[j]).0 by {
        assert(keys[i] == *all[i].0 && keys[j] == *all[j].0);
        assert(keys[i].cmp_spec(&keys[j]) is Less);
    }
}

impl<R: Fn(Place) -> Result<Option<Option<Node>>, Fault>> Timeline<R> {
    pub closed spec fn reader(self) -> R { self.read }

    /// Whether the root is read.
    pub closed spec fn roots(self) -> bool { self.stored@.contains_key(0) }

    /// The reader answers for every place, and for one place always the same.
    pub closed spec fn steady(self) -> bool {
        &&& forall|place: Place| #[trigger] call_requires(self.read, (place,))
        &&& forall|place: Place, one: Option<Node>, other: Option<Node>|
            #[trigger] call_ensures(self.read, (place,), Ok(Some(one))) && #[trigger] call_ensures(self.read, (place,), Ok(Some(other)))
                ==> shape(one) == shape(other)
    }

    pub closed spec fn disk(self) -> Disk {
        |place: Place| shape(choose|node: Option<Node>| #[trigger] call_ensures(self.read, (place,), Ok(Some(node))))
    }

    pub closed spec fn ready(self) -> bool {
        &&& self.steady() && btree_map_inv(&self.nodes) && btree_map_inv(&self.stored)
        &&& self.nodes@.contains_key(0) ==> self.roots()
        &&& forall|key: u128| #[trigger] self.nodes@.contains_key(key) ==> key < 0x100_0000_0000_0000_0000
        &&& forall|place: Place| #[trigger] self.stored@.contains_key(place.to_key_spec())
            ==> shape(self.stored@[place.to_key_spec()]) == self.disk()(place)
    }

    /// Whether the edits leave the node under `key` as the store has it.
    pub(super) open spec fn stays(self, key: u128) -> bool {
        if self.stored@.contains_key(key) { shape(self.stored@[key]) == shape(self.nodes@[key]) } else { self.nodes@[key] is None }
    }

    /// The tree as the edits so far leave it.
    pub closed spec fn view(self) -> Disk {
        |place: Place| if self.nodes@.contains_key(place.to_key_spec()) { shape(self.nodes@[place.to_key_spec()]) } else { self.disk()(place) }
    }

    pub open spec fn reads_as(self, other: Self) -> bool {
        self.reader() == other.reader() && self.ready() && (other.roots() ==> self.roots())
    }
}

impl Place {
    pub(super) open spec fn to_key_spec(self) -> u128 { self.key() as u128 }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out matches Some(span) ==> span.of(changes(points@))))]
fn leaf_span(points: &[Point]) -> Option<Span> {
    if points.is_empty() { return None; }
    let mut span = Span::one(points[0].change);
    let mut at: usize = 1;
    #[cfg(verus_keep_ghost)]
    proof! { assert(changes(points@.take(1)) =~= seq![points@[0].change as int]); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant 1 <= at <= points@.len(), span.of(changes(points@.take(at as int))),
        decreases points@.len() - at,
    ))]
    while at < points.len() {
        let next = Span::one(points[at].change);
        let Some(both) = span.then(next) else { return None; };
        #[cfg(verus_keep_ghost)]
        proof! {
            let one = seq![points@[at as int].change as int];
            assert(span.of(changes(points@.take(at as int))) && next.of(one));
            assert(changes(points@.take(at + 1)) =~= changes(points@.take(at as int)) + one);
        }
        span = both;
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(points@.take(at as int) =~= points@); }
    Some(span)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> total(children@) is Some,
    out matches Some(span) ==> describes(span, Shape::Inner(children@))
        && total(children@) == Some((span.points as int, span.net as int, span.high as int)),
))]
fn inner_span(children: &[Child]) -> Option<Span> {
    if children.is_empty() { return None; }
    let mut span = children[0].span;
    let mut at: usize = 1;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|disk: Disk, depth: int| #[trigger] spanned(disk, depth, children@) implies
            span.of(changes(runs(disk, depth, children@.take(1)))) by {
            assert(children@.take(1) =~= seq![children@[0]]);
            runs_of_one(disk, depth, children@[0]);
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at <= children@.len(),
            total(children@.take(at as int)) == Some((span.points as int, span.net as int, span.high as int)),
            forall|disk: Disk, depth: int| #[trigger] spanned(disk, depth, children@) ==>
                span.of(changes(runs(disk, depth, children@.take(at as int)))),
        decreases children@.len() - at,
    ))]
    while at < children.len() {
        let next = children[at].span;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(children@.take(at + 1).drop_last() =~= children@.take(at as int));
            assert(children@.take(at + 1).last() == children@[at as int]);
        }
        let Some(both) = span.then(next) else {
            #[cfg(verus_keep_ghost)]
            proof! { total_ends(children@, at + 1); }
            return None;
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|disk: Disk, depth: int| #[trigger] spanned(disk, depth, children@) implies
                both.of(changes(runs(disk, depth, children@.take(at + 1)))) by {
                let child = children@[at as int];
                let (left, right) = (runs(disk, depth, children@.take(at as int)), run_of(disk, child.place));
                assert(children@.take(at + 1).drop_last() =~= children@.take(at as int));
                assert(children@.take(at + 1).last() == child);
                assert(span.of(changes(left)) && next.of(changes(right)));
                assert(changes(left + right) =~= changes(left) + changes(right));
            }
        }
        span = both;
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(children@.take(at as int) =~= children@); }
    Some(span)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (one == other)))]
fn same_span(one: Span, other: Span) -> bool { one.points == other.points && one.net == other.net && one.high == other.high }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Node {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(span) ==> describes(span, self.shape())
            && (self.shape() matches Shape::Inner(children) ==> (total(children) matches Some(all) && all.0 == span.points)),
    ))]
    pub(super) fn span(&self) -> Option<Span> {
        match self {
            Self::Leaf(points) => leaf_span(points.as_slice()),
            Self::Inner(children) => inner_span(children.as_slice()),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.shape() == self.shape()))]
    fn copy(&self) -> Self {
        match self {
            Self::Leaf(points) => {
                let mut copy: Vec<Point> = Vec::new();
                let mut at: usize = 0;
                #[cfg_attr(verus_keep_ghost, verus_spec(
                    invariant at <= points@.len(), copy@ =~= points@.take(at as int),
                    decreases points@.len() - at,
                ))]
                while at < points.len() {
                    copy.push(points[at]);
                    at += 1;
                }
                #[cfg(verus_keep_ghost)]
                proof! { assert(copy@ =~= points@); }
                Self::Leaf(copy)
            }
            Self::Inner(children) => {
                let mut copy: Vec<Child> = Vec::new();
                let mut at: usize = 0;
                #[cfg_attr(verus_keep_ghost, verus_spec(
                    invariant at <= children@.len(), copy@ =~= children@.take(at as int),
                    decreases children@.len() - at,
                ))]
                while at < children.len() {
                    copy.push(children[at]);
                    at += 1;
                }
                #[cfg(verus_keep_ghost)]
                proof! { assert(copy@ =~= children@); }
                Self::Inner(copy)
            }
        }
    }

    /// Whether the canonical tree can hold this node at `place`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            place.proper(),
            self.shape() matches Shape::Inner(children) ==> forall|i: int| 0 <= i < children.len() ==> (#[trigger] children[i]).place.proper(),
        ensures out == writable(place, self.shape()),
    ))]
    pub(super) fn fits(&self, place: Place) -> bool {
        match self {
            Self::Leaf(points) => {
                if points.is_empty() || points.len() > LEAF { return false; }
                let mut at: usize = 0;
                #[cfg_attr(verus_keep_ghost, verus_spec(
                    invariant
                        at <= points@.len(), self.shape() == Shape::Leaf(points@), place.proper(), canonical(points@.take(at as int)),
                        forall|i: int| 0 <= i < at ==> prefix((#[trigger] points@[i]).at.0, place.depth as int) == place.first.0,
                    decreases points@.len() - at,
                ))]
                while at < points.len() {
                    let point = points[at];
                    if point.change == 0 || !place.contains(point.at) || (at > 0 && points[at - 1].at.0 >= point.at.0) { return false; }
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        let (held, more) = (points@.take(at as int), points@.take(at + 1));
                        assert forall|i: int, j: int| 0 <= i < j < more.len() implies (#[trigger] more[i]).at.0 < (#[trigger] more[j]).at.0 by {
                            if j < at { assert(more[i] == held[i] && more[j] == held[j]); } else if i < at - 1 {
                                assert(held[i].at.0 < held[at - 1].at.0);
                            }
                        }
                        assert forall|i: int| 0 <= i < more.len() implies (#[trigger] more[i]).change != 0 by {
                            if i < at { assert(more[i] == held[i]); }
                        }
                    }
                    at += 1;
                }
                #[cfg(verus_keep_ghost)]
                proof! { assert(points@.take(at as int) =~= points@); }
                true
            }
            Self::Inner(children) => {
                if place.depth >= DEPTHS || children.is_empty() || (children.len() == 1 && !place.is_root()) { return false; }
                let full = match inner_span(children.as_slice()) { Some(span) => span.points > LEAF as u64, None => false };
                if !full { return false; }
                #[cfg(verus_keep_ghost)]
                proof! { range_of(place.first.0, place.depth as int); }
                let mut at: usize = 0;
                #[cfg_attr(verus_keep_ghost, verus_spec(
                    invariant
                        at <= children@.len(), self.shape() == Shape::Inner(children@), place.proper(), place.depth < DEPTHS,
                        forall|i: int| 0 <= i < children@.len() ==> (#[trigger] children@[i]).place.proper(),
                        in_digits(place.depth as int, place.first.0, children@.take(at as int)),
                        forall|i: int| 0 <= i < at ==> lies(place.depth as int, #[trigger] children@[i]),
                    decreases children@.len() - at,
                ))]
                while at < children.len() {
                    let child = children[at];
                    let placed = if child.span.points <= LEAF as u64 {
                        child.span.points > 0 && child.place.depth == place.depth + 1
                    } else {
                        place.depth < child.place.depth && child.place.depth < DEPTHS
                    };
                    if !placed || !place.contains(child.place.first)
                        || (at > 0 && children[at - 1].place.first.digit(place.depth) >= child.place.first.digit(place.depth))
                    {
                        return false;
                    }
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        let depth = place.depth as int;
                        let (held, more) = (children@.take(at as int), children@.take(at + 1));
                        assert forall|i: int, j: int| 0 <= i < j < more.len() implies
                            digit((#[trigger] more[i]).place.first.0, depth) < digit((#[trigger] more[j]).place.first.0, depth) by {
                            if j < at { assert(more[i] == held[i] && more[j] == held[j]); } else if i < at - 1 {
                                assert(digit(held[i].place.first.0, depth) < digit(held[at - 1].place.first.0, depth));
                            }
                        }
                        assert forall|i: int| 0 <= i < more.len() implies prefix((#[trigger] more[i]).place.first.0, depth) == place.first.0 by {
                            if i < at { assert(more[i] == held[i]); }
                        }
                    }
                    at += 1;
                }
                #[cfg(verus_keep_ghost)]
                proof! { assert(children@.take(at as int) =~= children@); }
                true
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == seq![one]))]
fn one_of<T>(one: T) -> Vec<T> {
    let mut list = Vec::new();
    list.push(one);
    #[cfg(verus_keep_ghost)]
    proof! { assert(list@ =~= seq![one]); }
    list
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures shape(out) == shape(*node)))]
fn copy_of(node: &Option<Node>) -> Option<Node> {
    match node {
        Some(node) => Some(node.copy()),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (one@ == other@)))]
fn same_points(one: &[Point], other: &[Point]) -> bool {
    if one.len() != other.len() { return false; }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= one@.len(), one@.len() == other@.len(), forall|i: int| 0 <= i < at ==> #[trigger] one@[i] == other@[i],
        decreases one@.len() - at,
    ))]
    while at < one.len() {
        if one[at].at.0 != other[at].at.0 || one[at].change != other[at].change { return false; }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(one@ =~= other@); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (one@ == other@)))]
fn same_children(one: &[Child], other: &[Child]) -> bool {
    if one.len() != other.len() { return false; }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= one@.len(), one@.len() == other@.len(), forall|i: int| 0 <= i < at ==> #[trigger] one@[i] == other@[i],
        decreases one@.len() - at,
    ))]
    while at < one.len() {
        let (left, right) = (one[at], other[at]);
        if left.place.depth != right.place.depth || left.place.first.0 != right.place.first.0 || !same_span(left.span, right.span) {
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(one@ =~= other@); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (shape(*one) == shape(*other))))]
fn same_node(one: &Option<Node>, other: &Option<Node>) -> bool {
    match (one, other) {
        (None, None) => true,
        (Some(Node::Leaf(one)), Some(Node::Leaf(other))) => same_points(one.as_slice(), other.as_slice()),
        (Some(Node::Inner(one)), Some(Node::Inner(other))) => same_children(one.as_slice(), other.as_slice()),
        _ => false,
    }
}

/// The child whose range holds `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: int| 0 <= i < children@.len() ==> (#[trigger] children@[i]).place.proper(),
    ensures
        out matches Some(place) ==> exists|i: int| 0 <= i < children@.len() && (#[trigger] children@[i]).place == place
            && prefix(at.0, place.depth as int) == place.first.0,
        out is None ==> forall|i: int| 0 <= i < children@.len() ==>
            prefix(at.0, (#[trigger] children@[i]).place.depth as int) != children@[i].place.first.0,
))]
fn toward(children: &[Child], at: At) -> Option<Place> {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= children@.len(), forall|j: int| 0 <= j < children@.len() ==> (#[trigger] children@[j]).place.proper(),
            forall|j: int| 0 <= j < i ==> prefix(at.0, (#[trigger] children@[j]).place.depth as int) != children@[j].place.first.0,
        decreases children@.len() - i,
    ))]
    while i < children.len() {
        let place = children[i].place;
        if place.contains(at) { return Some(place); }
        i += 1;
    }
    None
}

/// Adds each of `more` to `places` once.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires distinct(old(places)@),
    ensures
        distinct(final(places)@), continues(old(places)@, final(places)@),
        forall|i: int| 0 <= i < more@.len() ==> final(places)@.contains(#[trigger] more@[i]),
))]
fn add_each(places: &mut Vec<Place>, more: &[Place]) {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = places@; }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= more@.len(), distinct(places@), continues(before, places@),
            forall|i: int| 0 <= i < at ==> places@.contains(#[trigger] more@[i]),
        decreases more@.len() - at,
    ))]
    while at < more.len() {
        let place = more[at];
        let mut i: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant i <= places@.len(), forall|j: int| 0 <= j < i ==> #[trigger] places@[j] != place,
            decreases places@.len() - i,
        ))]
        while i < places.len() && (places[i].depth != place.depth || places[i].first.0 != place.first.0) {
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost held = places@; }
        if i == places.len() { places.push(place); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(places@[i as int] == place);
            assert forall|j: int| 0 <= j < at + 1 implies places@.contains(#[trigger] more@[j]) by {
                if j < at {
                    let k = choose|k: int| 0 <= k < held.len() && held[k] == more@[j];
                    assert(places@[k] == more@[j]);
                }
            }
        }
        at += 1;
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<R: Fn(Place) -> Result<Option<Option<Node>>, Fault>> Timeline<R> {
    /// A timeline of which nothing is read yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.reader() == read, out.steady() ==> out.ready() && out.view() == out.disk(),
    ))]
    pub fn new(read: R) -> Self {
        let timeline = Self { read, stored: BTreeMap::new(), nodes: BTreeMap::new() };
        #[cfg(verus_keep_ghost)]
        proof! {
            keys_are_ordered();
            assert(timeline.view() =~= timeline.disk());
        }
        timeline
    }

    /// Reads the path to each of `ends`. Every path advances as far as it can before the unread nodes are asked for together.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).ready(), whole(old(self).view()),
        ensures
            final(self).reads_as(*old(self)), final(self).view() == old(self).view(),
            out matches Err(Fault::Unread(places)) ==> places@.len() > 0 && distinct(places@),
    ))]
    pub fn open(&mut self, ends: &[At]) -> Result<(), Fault> {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost disk = self.view(); }
        let mut unread: Vec<Place> = Vec::new();
        let mut at: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= ends@.len(), self.reads_as(*old(self)), self.view() == disk, disk == old(self).view(), whole(disk),
                distinct(unread@),
            decreases ends@.len() - at,
        ))]
        while at < ends.len() {
            let mut place = Place::ROOT;
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    at < ends@.len(), self.reads_as(*old(self)), self.view() == disk, disk == old(self).view(), whole(disk),
                    distinct(unread@), place == Place::ROOT || sound(disk, place), place.depth <= DEPTHS,
                decreases 12 - place.depth,
            ))]
            loop {
                match self.node(place) {
                    Ok(Some(Node::Inner(children))) => {
                        #[cfg(verus_keep_ghost)]
                        proof! {
                            assert(sound(disk, place));
                            assert(forall|i: int| 0 <= i < children@.len() ==> child_ok(disk, place.depth as int, #[trigger] children@[i]));
                        }
                        match toward(children.as_slice(), ends[at]) {
                            Some(child) => place = child,
                            None => break,
                        }
                    }
                    Ok(_) => break,
                    Err(Fault::Unread(more)) => {
                        // A reader that names no place to read gave no answer.
                        if more.is_empty() { return Err(Fault::Invalid); }
                        add_each(&mut unread, more.as_slice());
                        break;
                    }
                    Err(fault) => return Err(fault),
                }
            }
            at += 1;
        }
        if unread.is_empty() { Ok(()) } else { Err(Fault::Unread(unread)) }
    }

    /// The nodes the moves changed, by place: each with its content, or `None` where it is gone.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.ready(),
        ensures
            forall|i: int| 0 <= i < out@.len() ==> held((#[trigger] out@[i]).1) == self.view()(out@[i].0),
            forall|i: int, j: int| 0 <= i < j < out@.len() ==> (#[trigger] out@[i]).0.key() < (#[trigger] out@[j]).0.key(),
            forall|place: Place| (#[trigger] self.view()(place) is Some || place == Place::ROOT) && self.view()(place) != self.disk()(place)
                ==> exists|i: int| 0 <= i < out@.len() && (#[trigger] out@[i]).0 == place,
    ))]
    pub fn moved(&self) -> Vec<(Place, Option<&Node>)> {
        #[cfg(verus_keep_ghost)]
        proof! { keys_are_ordered(); }
        let mut changed: Vec<(Place, Option<&Node>)> = Vec::new();
        let entries = self.nodes.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost nodes = self.nodes@;
            let ghost all = entries.remaining();
        }
        #[cfg(verus_keep_ghost)]
        proof! { nodes_walk(all, nodes); }
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq() == all, walks(all, nodes), nodes == self.nodes@, self.ready(), key_obeys_cmp_spec::<u128>(),
                obeys_cmp_concrete_eq::<u128>(),
                forall|i: int| 0 <= i < changed@.len() ==> nodes.contains_key((#[trigger] changed@[i]).0.to_key_spec())
                    && held(changed@[i].1) == shape(nodes[changed@[i].0.to_key_spec()]),
                forall|i: int, j: int| 0 <= i < j < changed@.len() ==> (#[trigger] changed@[i]).0.key() < (#[trigger] changed@[j]).0.key(),
                forall|i: int, k: int| 0 <= i < changed@.len() && iter.index@ <= k < all.len()
                    ==> (#[trigger] changed@[i]).0.key() < *(#[trigger] all[k]).0,
                forall|k: int| 0 <= k < iter.index@ && !self.stays(*(#[trigger] all[k]).0)
                    ==> exists|i: int| 0 <= i < changed@.len() && (#[trigger] changed@[i]).0.key() == *all[k].0,
        ))]
        for (key, node) in entries {
            #[cfg(verus_keep_ghost)]
            proof! { assert(*all[iter.index@ as int].0 == *key && *all[iter.index@ as int].1 == *node); }
            let stays = match self.stored.get(key) {
                Some(stored) => same_node(stored, node),
                None => node.is_none(),
            };
            if !stays {
                #[cfg(verus_keep_ghost)]
                proof_decl! { let ghost prior = changed@; }
                changed.push((Place::from_key(*key), match node { Some(node) => Some(node), None => None }));
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(changed@[prior.len() as int].0.key() == *key);
                    assert forall|k: int| 0 <= k < iter.index@ && !self.stays(*(#[trigger] all[k]).0)
                        implies exists|i: int| 0 <= i < changed@.len() && (#[trigger] changed@[i]).0.key() == *all[k].0 by {
                        let i = choose|i: int| 0 <= i < prior.len() && (#[trigger] prior[i]).0.key() == *all[k].0;
                        assert(changed@[i].0.key() == *all[k].0);
                    }
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|place: Place| (#[trigger] self.view()(place) is Some || place == Place::ROOT) && self.view()(place) != self.disk()(place)
                implies exists|i: int| 0 <= i < changed@.len() && (#[trigger] changed@[i]).0 == place by {
                let key = place.to_key_spec();
                assert(nodes.contains_key(key));
                let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]).0 == key;
                assert(!self.stays(key));
                let i = choose|i: int| 0 <= i < changed@.len() && (#[trigger] changed@[i]).0.key() == *all[k].0;
                keys_name_places(changed@[i].0, place);
            }
        }
        changed
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).ready(), place.depth > 0 || old(self).roots(),
        ensures final(self).reads_as(*old(self)), final(self).view() == put(old(self).view(), place, shape(node)),
    ))]
    fn set(&mut self, place: Place, node: Option<Node>) {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *self; }
        #[cfg(verus_keep_ghost)]
        proof! { keys_are_ordered(); }
        self.nodes.insert(place.to_key(), node);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|q: Place| #[trigger] self.view()(q) == put(before.view(), place, shape(node))(q) by { keys_name_places(q, place); }
            assert(self.view() =~= put(before.view(), place, shape(node)));
            assert(self.disk() =~= before.disk());
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).ready(),
        ensures
            final(self).reads_as(*old(self)), final(self).view() == old(self).view(),
            out matches Ok(node) ==> shape(node) == old(self).view()(place),
            out is Ok && place == Place::ROOT ==> final(self).roots(),
    ))]
    fn node(&mut self, place: Place) -> Result<Option<Node>, Fault> {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *self; }
        #[cfg(verus_keep_ghost)]
        proof! { keys_are_ordered(); }
        let key = place.to_key();
        if let Some(node) = self.nodes.get(&key) { return Ok(copy_of(node)); }
        let node = match (self.read)(place) {
            Ok(Some(node)) => node,
            Ok(None) => return Err(Fault::Unread(one_of(place))),
            Err(fault) => return Err(fault),
        };
        #[cfg(verus_keep_ghost)]
        proof! { assert(shape(node) == before.disk()(place)); }
        self.stored.insert(key, copy_of(&node));
        self.nodes.insert(key, copy_of(&node));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|q: Place| #[trigger] self.view()(q) == before.view()(q) by { keys_name_places(q, place); }
            assert(self.view() =~= before.view());
            assert(self.disk() =~= before.disk());
            assert forall|q: Place| #[trigger] self.stored@.contains_key(q.to_key_spec())
                implies shape(self.stored@[q.to_key_spec()]) == self.disk()(q) by { keys_name_places(q, place); }
        }
        Ok(node)
    }

    /// The node a parent lists, which must be the one its span describes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).ready(),
        ensures
            final(self).reads_as(*old(self)), final(self).view() == old(self).view(),
            out matches Ok(node) ==> old(self).view()(child.place) == Some(node.shape()),
    ))]
    fn child(&mut self, child: Child) -> Result<Node, Fault> {
        let node = match self.node(child.place) {
            Ok(Some(node)) => node,
            Ok(None) => return Err(Fault::Invalid),
            Err(fault) => return Err(fault),
        };
        match node.span() {
            Some(span) => if same_span(span, child.span) { Ok(node) } else { Err(Fault::Invalid) },
            None => Err(Fault::Invalid),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).ready(), place.depth > 0,
        ensures
            final(self).reads_as(*old(self)),
            out matches Ok(child) ==> child.place == place && describes(child.span, node.shape())
                && (node.shape() matches Shape::Inner(children) ==> (total(children) matches Some(all) && all.0 == child.span.points))
                && final(self).view() == put(old(self).view(), place, Some(node.shape())),
    ))]
    fn store(&mut self, place: Place, node: Node) -> Result<Child, Fault> {
        let Some(span) = node.span() else { return Err(Fault::Invalid); };
        self.set(place, Some(node));
        Ok(Child { place, span })
    }

    /// The greatest quantity at an instant of `[from, to)`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).ready(), whole(old(self).view()), to matches Some(to) ==> from.0 < to.0,
        ensures
            final(self).reads_as(*old(self)), final(self).view() == old(self).view(),
            out matches Ok(high) ==> greatest(list_of(old(self).view()), from, to, high as int),
    ))]
    pub fn highest(&mut self, from: At, to: Option<At>) -> Result<i128, Fault> {
        let mut scan = Scan::new(from, to);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost disk = self.view();
            let ghost list = list_of(disk);
            let ghost none = Seq::<Point>::empty();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if disk(Place::ROOT) is Some { run_stands(disk, Place::ROOT); }
            assert(none + list =~= list);
        }
        match self.node(Place::ROOT) {
            Ok(None) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(list =~= none);
                    assert(none + list.take(0) =~= none);
                    assert(scan.passed(none + list.take(0)) && scan.stops(list, 0));
                }
            }
            Ok(Some(Node::Leaf(points))) => if scan.leaf(points.as_slice()).is_err() { return Err(Fault::Invalid); },
            Ok(Some(Node::Inner(children))) => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(family(disk, 0, 0, children@)); }
                if let Err(fault) = self.scan(0, children.as_slice(), &mut scan) { return Err(fault); }
            }
            Err(fault) => return Err(fault),
        }
        #[cfg(verus_keep_ghost)]
        proof! { scanned(scan, list); }
        Ok(scan.answer())
    }

    /// Passes the points under `children` of a node at `depth` up to the end of the range.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            old(self).ready(), exists|first: u64| family(old(self).view(), depth as int, first, children@),
            !old(scan).is_past(old(scan).from),
        ensures
            final(self).reads_as(*old(self)), final(self).view() == old(self).view(),
            final(scan).from == old(scan).from, final(scan).to == old(scan).to,
            out is Ok ==> old(scan).reached(*final(scan), runs(old(self).view(), depth as int, children@)),
        decreases 12 - depth,
    ))]
    #[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
    #[cfg_attr(verus_keep_ghost, verifier::rlimit(100))]
    fn scan(&mut self, depth: u8, children: &[Child], scan: &mut Scan) -> Result<(), Fault> {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost disk = self.view();
            let ghost start = *scan;
            let ghost first = choose|first: u64| family(disk, depth as int, first, children@);
            let ghost all = runs(disk, depth as int, children@);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            runs_stand(disk, depth as int, first, children@);
            let none = children@.take(0);
            assert forall|run: Seq<Point>| #[trigger] start.passed(run) && in_order(run + all) implies
                exists|n: int| 0 <= n <= runs(disk, depth as int, none).len()
                    && #[trigger] scan.passed(run + runs(disk, depth as int, none).take(n)) && scan.stops(runs(disk, depth as int, none), n) by {
                assert(run + runs(disk, depth as int, none).take(0) =~= run);
            }
        }
        let mut at: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= children@.len(), depth < DEPTHS, self.reads_as(*old(self)), self.view() == disk, disk == old(self).view(),
                family(disk, depth as int, first, children@), all == runs(disk, depth as int, children@), canonical(all),
                scan.from == start.from, scan.to == start.to, !start.is_past(start.from), start == *old(scan),
                forall|run: Seq<Point>| #[trigger] start.passed(run) && in_order(run + all) ==>
                    exists|n: int| 0 <= n <= runs(disk, depth as int, children@.take(at as int)).len()
                        && #[trigger] scan.passed(run + runs(disk, depth as int, children@.take(at as int)).take(n))
                        && scan.stops(runs(disk, depth as int, children@.take(at as int)), n),
            decreases children@.len() - at,
        ))]
        while at < children.len() {
            let child = children[at];
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost done = runs(disk, depth as int, children@.take(at as int));
                let ghost part = run_of(disk, child.place);
                let ghost rest = runs(disk, depth as int, children@.skip(at + 1));
                let ghost reached = *scan;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(child_ok(disk, depth as int, children@[at as int]));
                run_stands(disk, child.place);
                assert(children@.take(at + 1).drop_last() =~= children@.take(at as int));
                assert(runs(disk, depth as int, children@.take(at + 1)) == done + part);
                assert(children@ =~= children@.take(at + 1) + children@.skip(at + 1));
                runs_joined(disk, depth as int, children@.take(at + 1), children@.skip(at + 1));
                assert(all == done + part + rest);
            }
            let (begins, ends) = (child.place.first, child.place.last());
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(within(part, begins, ends)) by {
                    assert forall|i: int| 0 <= i < part.len() implies begins.0 <= (#[trigger] part[i]).at.0 <= ends.0 by {
                        assert(prefix(part[i].at.0, child.place.depth as int) == child.place.first.0);
                    }
                }
                assert forall|run: Seq<Point>| #[trigger] start.passed(run) && in_order(run + all) implies in_order(run + done + part) by {
                    assert(run + done + part =~= (run + all).take((run.len() + done.len() + part.len()) as int));
                }
                part_of_family(disk, depth as int, first, children@, 0, at as int);
                assert(children@.subrange(0, at as int) =~= children@.take(at as int));
                runs_stand(disk, depth as int, first, children@.take(at as int));
                // A scan that stopped before this child has only points past the end in front of it.
                assert forall|run: Seq<Point>, n: int| #![trigger reached.passed(run + done.take(n))]
                    start.passed(run) && in_order(run + all) && 0 <= n < done.len() && reached.stops(done, n) implies reached.is_past(begins) by {
                    assert(reached.is_past(done[n].at));
                    if at > 0 {
                        assert(children@.take(at as int).last() == children@[at - 1]);
                        assert(digit(children@[at - 1].place.first.0, depth as int) < digit(children@[at as int].place.first.0, depth as int));
                        next_digit(done[n].at.0, begins.0, depth as int);
                    } else {
                        assert(done =~= Seq::<Point>::empty());
                    }
                }
            }
            let passed = match scan.take(begins, ends, child.span) {
                Ok(passed) => passed,
                Err(_) => return Err(Fault::Invalid),
            };
            if passed {
                #[cfg(verus_keep_ghost)]
                proof! {
                    scan_step_take(start, reached, *scan, done, part, rest, begins, ends, child.span);
                }
                at += 1;
                continue;
            }
            if scan.ends_before(begins) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|run: Seq<Point>| #[trigger] start.passed(run) && in_order(run + all) implies
                        exists|n: int| 0 <= n <= all.len() && #[trigger] scan.passed(run + all.take(n)) && scan.stops(all, n) by {
                        let n = choose|n: int| 0 <= n <= done.len() && #[trigger] reached.passed(run + done.take(n)) && reached.stops(done, n);
                        assert(all.take(n) =~= done.take(n));
                        assert forall|i: int| n <= i < all.len() implies scan.is_past((#[trigger] all[i]).at) by {
                            if i < done.len() { assert(all[i] == done[i]); } else {
                                assert(all[done.len() as int] == part[0]);
                                assert(begins.0 <= part[0].at.0);
                            }
                        }
                        assert(scan.passed(run + all.take(n)));
                    }
                }
                return Ok(());
            }
            let node = match self.child(child) {
                Ok(node) => node,
                Err(fault) => return Err(fault),
            };
            match node {
                Node::Leaf(points) => if scan.leaf(points.as_slice()).is_err() { return Err(Fault::Invalid); },
                Node::Inner(children) => {
                    #[cfg(verus_keep_ghost)]
                    proof! { assert(family(disk, child.place.depth as int, child.place.first.0, children@)); }
                    if let Err(fault) = self.scan(child.place.depth, children.as_slice(), scan) { return Err(fault); }
                }
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                scan_step_child(start, reached, *scan, done, part, rest, begins);
            }
            at += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(children@.take(at as int) =~= children@); }
        Ok(())
    }

    /// Moves the quantity by `change` from `at` onward.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).ready(), whole(old(self).view()),
        ensures
            final(self).reads_as(*old(self)),
            out is Ok ==> whole(final(self).view())
                && moved_by(list_of(old(self).view()), list_of(final(self).view()), Point { at, change }),
    ))]
    pub fn shift(&mut self, at: At, change: i128) -> Result<(), Fault> {
        if change == 0 { return Ok(()); }
        let point = Point { at, change };
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = self.view();
            let ghost list = list_of(before);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            range_of(at.0, 0);
            if before(Place::ROOT) is Some { run_stands(before, Place::ROOT); }
        }
        let root = match self.node(Place::ROOT) {
            Ok(None) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    moved_from_nothing(point);
                    assert(list =~= Seq::<Point>::empty());
                }
                Some(Node::Leaf(one_of(point)))
            }
            Ok(Some(Node::Leaf(mut points))) => {
                if merge(&mut points, point).is_err() { return Err(Fault::Invalid); }
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|i: int| 0 <= i < points@.len() implies prefix((#[trigger] points@[i]).at.0, 0) == 0 by { range_of(points@[i].at.0, 0); }
                }
                if points.is_empty() {
                    #[cfg(verus_keep_ghost)]
                    proof! { assert(points@ =~= Seq::<Point>::empty()); }
                    None
                } else if points.len() <= LEAF {
                    Some(Node::Leaf(points))
                } else {
                    match self.children(0, points.as_slice()) {
                        Ok(children) => Some(Node::Inner(children)),
                        Err(fault) => return Err(fault),
                    }
                }
            }
            Ok(Some(Node::Inner(mut children))) => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(family(before, 0, 0, children@)); }
                if let Err(fault) = self.shift_child(Place::ROOT, &mut children, point) { return Err(fault); }
                #[cfg(verus_keep_ghost)]
                proof! { runs_stand(self.view(), 0, 0, children@); }
                match self.gather(children.as_slice()) {
                    Ok(Some(points)) => {
                        #[cfg(verus_keep_ghost)]
                        proof! { assert(points@.len() >= LEAF); }
                        Some(Node::Leaf(points))
                    }
                    Ok(None) => Some(Node::Inner(children)),
                    Err(fault) => return Err(fault),
                }
            }
            Err(fault) => return Err(fault),
        };
        // A root whose sums pass their type could not be read again.
        let span = match &root { Some(node) => node.span(), None => None };
        if root.is_some() && span.is_none() { return Err(Fault::Invalid); }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost edited = self.view();
            let ghost held = shape(root);
        }
        self.set(Place::ROOT, root);
        #[cfg(verus_keep_ghost)]
        proof! {
            let after = self.view();
            range_of(0, 0);
            if let Some(Shape::Inner(children)) = held {
                assert(family(edited, 0, 0, children));
                assert forall|i: int, q: Place| 0 <= i < children.len()
                    && #[trigger] q.below(children[i].place.depth as int, children[i].place.first.0) implies edited(q) == after(q) by {
                    assert(child_ok(edited, 0, children[i]));
                }
                family_kept(edited, after, 0, 0, children);
                family_spanned(after, 0, 0, children);
                assert(describes(span->0, Shape::Inner(children)));
                assert(span->0.points == runs(after, 0, children).len());
                assert(children.len() > 0) by {
                    if children.len() == 0 { assert(runs(edited, 0, children) =~= Seq::<Point>::empty()); }
                }
                assert(sound(after, Place::ROOT));
            } else if let Some(Shape::Leaf(points)) = held {
                assert(sound(after, Place::ROOT));
            } else {
                assert(list_of(after) =~= Seq::<Point>::empty());
            }
        }
        Ok(())
    }

    /// Adds `point` under the children of the node at `place`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            old(self).ready(), place.proper(), place.depth < DEPTHS, point.change != 0,
            prefix(point.at.0, place.depth as int) == place.first.0,
            family(old(self).view(), place.depth as int, place.first.0, old(children)@),
        ensures
            final(self).reads_as(*old(self)),
            out is Ok ==> {
                let (before, after) = (old(self).view(), final(self).view());
                let depth = place.depth as int;
                &&& family(after, depth, place.first.0, final(children)@)
                &&& moved_by(runs(before, depth, old(children)@), runs(after, depth, final(children)@), point)
                &&& runs(after, depth, final(children)@).len() + 1 >= runs(before, depth, old(children)@).len()
                &&& only_in(before, after, depth + 1, point.at.0)
            },
        decreases 12 - place.depth, 0nat,
    ))]
    #[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
    #[cfg_attr(verus_keep_ghost, verifier::rlimit(80))]
    fn shift_child(&mut self, place: Place, children: &mut Vec<Child>, point: Point) -> Result<(), Fault> {
        let depth = place.depth;
        let digit_of_point = point.at.digit(depth);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = self.view();
            let ghost held = children@;
            let ghost first = place.first.0;
        }
        let mut i: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= held.len(), children@ == held, depth < DEPTHS, digit_of_point == digit(point.at.0, depth as int),
                forall|j: int| 0 <= j < i ==> digit((#[trigger] held[j]).place.first.0, depth as int) < digit_of_point,
            decreases held.len() - i,
        ))]
        while i < children.len() && children[i].place.first.digit(depth) < digit_of_point {
            i += 1;
        }
        let known = i < children.len() && children[i].place.first.digit(depth) == digit_of_point;
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost left = held.subrange(0, i as int);
            let ghost next = if known { i + 1 } else { i as int };
            let ghost right = held.subrange(next, held.len() as int);
            let ghost none = Seq::<Child>::empty();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            part_of_family(before, depth as int, first, held, 0, i as int);
            part_of_family(before, depth as int, first, held, next, held.len() as int);
            assert forall|j: int| 0 <= j < left.len() implies digit((#[trigger] left[j]).place.first.0, depth as int) < digit_of_point by {
                assert(left[j] == held[j]);
            }
            assert forall|j: int| 0 <= j < right.len() implies digit((#[trigger] right[j]).place.first.0, depth as int) > digit_of_point by {
                assert(right[j] == held[next + j]);
                if i < next + j { assert(digit(held[i as int].place.first.0, depth as int) < digit(held[next + j].place.first.0, depth as int)); }
            }
            assert(runs(before, depth as int, none) =~= Seq::<Point>::empty());
        }
        if known {
            let child = children[i];
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(child_ok(before, depth as int, held[i as int]));
                next_digit(child.place.first.0, point.at.0, depth as int);
                runs_of_one(before, depth as int, child);
                part_of_family(before, depth as int, first, held, i as int, i + 1);
                assert(held.subrange(i as int, i + 1) =~= seq![child]);
                assert(held =~= left + seq![child] + right);
                family_joined(before, depth as int, first, left, seq![child], right, point.at.0);
            }
            let after = match self.shift_in(depth + 1, child, point) {
                Ok(after) => after,
                Err(fault) => return Err(fault),
            };
            #[cfg(verus_keep_ghost)]
            proof! {
                others_kept(before, self.view(), depth as int, first, left, point.at.0);
                others_kept(before, self.view(), depth as int, first, right, point.at.0);
            }
            match after {
                Some(after) => {
                    children[i] = after;
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        let one = seq![after];
                        agree_before(after.place.first.0, point.at.0, depth as int, depth + 1);
                        next_digit(after.place.first.0, point.at.0, depth as int);
                        assert(family(self.view(), depth as int, first, one));
                        runs_of_one(self.view(), depth as int, after);
                        family_joined(self.view(), depth as int, first, left, one, right, point.at.0);
                        assert(children@ =~= left + one + right);
                        moved_within(runs(before, depth as int, left), run_of(before, child.place), run_of(self.view(), after.place),
                            runs(before, depth as int, right), point);
                    }
                }
                None => {
                    children.remove(i);
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert(children@.len() == held.len() - 1) by {};
                        assert(children@ =~= left + right);
                        removed_child_stands(before, self.view(), depth as int, first, held, left, right, children@, child, point);
                    }
                }
            }
        } else {
            return self.add_leaf_child(place, children, i, point);
        }
        Ok(())
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            old(self).ready(), place.proper(), place.depth < DEPTHS, point.change != 0,
            prefix(point.at.0, place.depth as int) == place.first.0,
            family(old(self).view(), place.depth as int, place.first.0, old(children)@),
            i <= old(children)@.len(),
            forall|j: int| 0 <= j < i ==> digit((#[trigger] old(children)@[j]).place.first.0, place.depth as int) < digit(point.at.0, place.depth as int),
            forall|j: int| i <= j < old(children)@.len() ==> digit((#[trigger] old(children)@[j]).place.first.0, place.depth as int) > digit(point.at.0, place.depth as int),
        ensures
            final(self).reads_as(*old(self)),
            out is Ok ==> {
                let (before, after) = (old(self).view(), final(self).view());
                let depth = place.depth as int;
                &&& family(after, depth, place.first.0, final(children)@)
                &&& moved_by(runs(before, depth, old(children)@), runs(after, depth, final(children)@), point)
                &&& runs(after, depth, final(children)@).len() + 1 >= runs(before, depth, old(children)@).len()
                &&& only_in(before, after, depth + 1, point.at.0)
            },
    ))]
    #[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
    fn add_leaf_child(&mut self, place: Place, children: &mut Vec<Child>, i: usize, point: Point) -> Result<(), Fault> {
        let depth = place.depth;
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = self.view();
            let ghost held = children@;
            let ghost first = place.first.0;
            let ghost left = held.subrange(0, i as int);
            let ghost right = held.subrange(i as int, held.len() as int);
            let ghost none = Seq::<Child>::empty();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            part_of_family(before, depth as int, first, held, 0, i as int);
            part_of_family(before, depth as int, first, held, i as int, held.len() as int);
            assert forall|j: int| 0 <= j < left.len() implies digit((#[trigger] left[j]).place.first.0, depth as int) < digit(point.at.0, depth as int) by {
                assert(left[j] == held[j]);
            }
            assert forall|j: int| 0 <= j < right.len() implies digit((#[trigger] right[j]).place.first.0, depth as int) > digit(point.at.0, depth as int) by {
                assert(right[j] == held[i as int + j]);
            }
            assert(runs(before, depth as int, none) =~= Seq::<Point>::empty());
        }
        let added = match self.store(Place::of(depth + 1, point.at), Node::Leaf(one_of(point))) {
            Ok(added) => added,
            Err(fault) => return Err(fault),
        };
        children.insert(i, added);
        #[cfg(verus_keep_ghost)]
        proof! {
            let one = seq![added];
            range_of(point.at.0, depth + 1);
            agree_before(added.place.first.0, point.at.0, depth as int, depth + 1);
            next_digit(added.place.first.0, point.at.0, depth as int);
            assert(only_in(before, self.view(), depth + 1, point.at.0));
            others_kept(before, self.view(), depth as int, first, left, point.at.0);
            others_kept(before, self.view(), depth as int, first, right, point.at.0);
            leaf_stands(self.view(), depth as int, added, seq![point]);
            assert(family(self.view(), depth as int, first, one));
            runs_of_one(self.view(), depth as int, added);
            assert(held =~= left + none + right);
            family_joined(before, depth as int, first, left, none, right, point.at.0);
            family_joined(self.view(), depth as int, first, left, one, right, point.at.0);
            assert(children@ =~= left + one + right);
            moved_from_nothing(point);
            moved_within(runs(before, depth as int, left), Seq::empty(), seq![point], runs(before, depth as int, right), point);
        }
        Ok(())
    }

    /// Adds `point` to the subtree `child` of a parent whose children start at `depth`, and returns what the parent lists after.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            old(self).ready(), 1 <= depth <= DEPTHS, point.change != 0,
            child_ok(old(self).view(), depth - 1, child), prefix(child.place.first.0, depth as int) == prefix(point.at.0, depth as int),
        ensures
            final(self).reads_as(*old(self)),
            out is Ok ==> only_in(old(self).view(), final(self).view(), depth as int, point.at.0),
            out matches Ok(None) ==> run_of(old(self).view(), child.place).len() <= 1
                && moved_by(run_of(old(self).view(), child.place), Seq::empty(), point),
            out matches Ok(Some(after)) ==> {
                &&& child_ok(final(self).view(), depth - 1, after)
                &&& prefix(after.place.first.0, depth as int) == prefix(point.at.0, depth as int)
                &&& moved_by(run_of(old(self).view(), child.place), run_of(final(self).view(), after.place), point)
                &&& run_of(final(self).view(), after.place).len() + 1 >= run_of(old(self).view(), child.place).len()
            },
        decreases 12 - depth, 1nat,
    ))]
    fn shift_in(&mut self, depth: u8, child: Child, point: Point) -> Result<Option<Child>, Fault> {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = self.view();
            let ghost run = run_of(before, child.place);
            let ghost lower = child.place.depth as int;
        }
        #[cfg(verus_keep_ghost)]
        proof! { run_stands(before, child.place); }
        if !child.place.contains(point.at) {
            // The digits the subtree skips no longer agree.
            #[cfg(verus_keep_ghost)]
            proof! { assert(child.place.first.0 != point.at.0); }
            let place = Place::meet(child.place.first, point.at);
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost fork = place.depth as int; }
            #[cfg(verus_keep_ghost)]
            proof! {
                if fork < depth {
                    agree_before(child.place.first.0, point.at.0, fork + 1, depth as int);
                    next_digit(child.place.first.0, point.at.0, fork);
                }
                if fork >= lower { agree_before(child.place.first.0, point.at.0, lower, fork); }
                assert(depth <= fork < lower);
            }
            let added = match self.store(Place::of(place.depth + 1, point.at), Node::Leaf(one_of(point))) {
                Ok(added) => added,
                Err(fault) => return Err(fault),
            };
            let (one, two) = if child.place.first.0 < point.at.0 { (child, added) } else { (added, child) };
            let mut children = one_of(one);
            children.push(two);
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost forked = self.view();
                let ghost both = children@;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                range_of(point.at.0, fork + 1);
                agree_before(added.place.first.0, point.at.0, fork, fork + 1);
                next_digit(added.place.first.0, point.at.0, fork);
                leaf_stands(forked, fork, added, seq![point]);
                assert forall|q: Place| q.below(lower, child.place.first.0) implies before(q) == #[trigger] forked(q) by {
                    if q == added.place { agree_before(point.at.0, q.first.0, lower, fork + 1); }
                }
                tree_kept(before, forked, child.place);
                assert(child_ok(forked, fork, child));
                next_digit(child.place.first.0, point.at.0, fork);
                next_digit(point.at.0, child.place.first.0, fork);
                assert(family(forked, fork, place.first.0, both));
                assert(both =~= seq![one] + seq![two]);
                runs_joined(forked, fork, seq![one], seq![two]);
                runs_of_one(forked, fork, one);
                runs_of_one(forked, fork, two);
                moved_from_nothing(point);
                let none = Seq::<Point>::empty();
                if child.place.first.0 < point.at.0 {
                    moved_within(run, none, seq![point], none, point);
                    assert(run + none + none =~= run);
                    assert(run + seq![point] + none =~= runs(forked, fork, both));
                } else {
                    moved_within(none, none, seq![point], run, point);
                    assert(none + none + run =~= run);
                    assert(none + seq![point] + run =~= runs(forked, fork, both));
                }
            }
            let after = match self.store(place, Node::Inner(children)) {
                Ok(after) => after,
                Err(fault) => return Err(fault),
            };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|i: int, q: Place| 0 <= i < both.len() && #[trigger] q.below(both[i].place.depth as int, both[i].place.first.0)
                    implies forked(q) == self.view()(q) by { assert(child_ok(forked, fork, both[i])); }
                family_kept(forked, self.view(), fork, place.first.0, both);
                inner_stands(self.view(), depth - 1, after, both);
                range_of(point.at.0, fork);
                agree_before(place.first.0, point.at.0, depth as int, fork);
                assert forall|q: Place| #![trigger self.view()(q)] #![trigger before(q)] !q.below(depth as int, point.at.0)
                    implies before(q) == self.view()(q) by {
                    agree_before(added.place.first.0, point.at.0, depth as int, fork + 1);
                }
            }
            return Ok(Some(after));
        }
        let node = match self.child(child) {
            Ok(node) => node,
            Err(fault) => return Err(fault),
        };
        self.set(child.place, None);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost emptied = self.view(); }
        #[cfg(verus_keep_ghost)]
        proof! { assert(only_in(before, emptied, depth as int, point.at.0)); }
        match node {
            Node::Leaf(mut points) => {
                if merge(&mut points, point).is_err() { return Err(Fault::Invalid); }
                if points.is_empty() {
                    #[cfg(verus_keep_ghost)]
                    proof! { assert(points@ =~= Seq::<Point>::empty()); }
                    return Ok(None);
                }
                #[cfg(verus_keep_ghost)]
                proof! {
                    // The leaf lies at `depth`, so its instants and the new one share the digits before it.
                    assert(lower == depth);
                    let ends = At(child.place.first.0 | free(lower));
                    range_of(child.place.first.0, lower);
                    assert(within(run, child.place.first, ends)) by {
                        assert forall|i: int| 0 <= i < run.len() implies child.place.first.0 <= (#[trigger] run[i]).at.0 <= ends.0 by {
                            assert(prefix(run[i].at.0, lower) == child.place.first.0);
                        }
                    }
                    assert(prefix(point.at.0, lower) == child.place.first.0);
                    assert(within(points@, child.place.first, ends));
                    assert forall|i: int| 0 <= i < points@.len() implies
                        prefix((#[trigger] points@[i]).at.0, depth as int) == child.place.first.0 by {
                        assert(child.place.first.0 <= points@[i].at.0 <= ends.0);
                    }
                    assert(prefix(points@[0].at.0, depth as int) == child.place.first.0);
                }
                #[cfg(verus_keep_ghost)]
                proof_decl! { let ghost start = points@[0].at.0; }
                match self.build(depth, points) {
                    Ok(after) => {
                        #[cfg(verus_keep_ghost)]
                        proof! { only_in_wider(before, emptied, self.view(), depth as int, depth as int, point.at.0, start); }
                        Ok(Some(after))
                    }
                    Err(fault) => Err(fault),
                }
            }
            Node::Inner(mut children) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    let held = children@;
                    assert(family(before, lower, child.place.first.0, held));
                    assert forall|i: int, q: Place| 0 <= i < held.len() && #[trigger] q.below(held[i].place.depth as int, held[i].place.first.0)
                        implies before(q) == emptied(q) by { assert(child_ok(before, lower, held[i])); }
                    family_kept(before, emptied, lower, child.place.first.0, held);
                }
                if let Err(fault) = self.shift_child(child.place, &mut children, point) { return Err(fault); }
                #[cfg(verus_keep_ghost)]
                proof_decl! {
                    let ghost edited = self.view();
                    let ghost now = children@;
                    let ghost list = runs(edited, lower, now);
                }
                #[cfg(verus_keep_ghost)]
                proof! {
                    only_in_wider(before, emptied, edited, depth as int, lower + 1, point.at.0, point.at.0);
                    runs_stand(edited, lower, child.place.first.0, now);
                }
                match self.gather(children.as_slice()) {
                    Ok(Some(points)) => {
                        #[cfg(verus_keep_ghost)]
                        proof_decl! { let ghost gathered = self.view(); }
                        #[cfg(verus_keep_ghost)]
                        proof! {
                            assert(points@ == list && list.len() >= LEAF);
                            assert forall|i: int| 0 <= i < list.len() implies
                                prefix((#[trigger] list[i]).at.0, depth as int) == prefix(point.at.0, depth as int) by {
                                agree_before(list[i].at.0, point.at.0, depth as int, lower);
                            }
                            assert forall|q: Place| #![trigger gathered(q)] #![trigger edited(q)] !q.below(depth as int, point.at.0)
                                implies edited(q) == gathered(q) by {
                                assert forall|i: int| 0 <= i < now.len() implies q != (#[trigger] now[i]).place by {
                                    assert(child_ok(edited, lower, now[i]));
                                    agree_before(now[i].place.first.0, point.at.0, depth as int, lower);
                                }
                            }
                        }
                        match self.build(depth, points) {
                            Ok(after) => {
                                #[cfg(verus_keep_ghost)]
                                proof! {
                                    only_in_wider(before, edited, gathered, depth as int, depth as int, point.at.0, point.at.0);
                                    only_in_wider(before, gathered, self.view(), depth as int, depth as int, point.at.0, list[0].at.0);
                                }
                                Ok(Some(after))
                            }
                            Err(fault) => Err(fault),
                        }
                    }
                    Ok(None) => {
                        #[cfg(verus_keep_ghost)]
                        proof! {
                            assert(now.len() > 0) by {
                                if now.len() == 0 { assert(list =~= Seq::<Point>::empty()); }
                            }
                            agree_before(child.place.first.0, point.at.0, depth as int, lower);
                        }
                        if children.len() == 1 {
                            #[cfg(verus_keep_ghost)]
                            proof! {
                                assert(children@.len() == 1) by {};
                                let only = now[0];
                                assert(child_ok(edited, lower, only));
                                assert(now =~= seq![only]);
                                runs_of_one(edited, lower, only);
                                assert(child_ok(edited, depth - 1, only));
                                agree_before(only.place.first.0, point.at.0, depth as int, lower);
                            }
                            return Ok(Some(children[0]));
                        }
                        match self.store(child.place, Node::Inner(children)) {
                            Ok(after) => {
                                #[cfg(verus_keep_ghost)]
                                proof! {
                                    assert forall|i: int, q: Place| 0 <= i < now.len()
                                        && #[trigger] q.below(now[i].place.depth as int, now[i].place.first.0)
                                        implies edited(q) == self.view()(q) by { assert(child_ok(edited, lower, now[i])); }
                                    family_kept(edited, self.view(), lower, child.place.first.0, now);
                                    inner_stands(self.view(), depth - 1, after, now);
                                }
                                Ok(Some(after))
                            }
                            Err(fault) => Err(fault),
                        }
                    }
                    Err(fault) => Err(fault),
                }
            }
        }
    }

    /// The points of `children`, whose nodes it removes, once one leaf can hold them all.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).ready(), forall|i: int| 0 <= i < children@.len() ==> (#[trigger] children@[i]).place.depth > 0,
        ensures
            final(self).reads_as(*old(self)),
            out matches Ok(None) ==> final(self).view() == old(self).view() && forall|depth: int, first: u64|
                #[trigger] family(old(self).view(), depth, first, children@) ==> runs(old(self).view(), depth, children@).len() > LEAF,
            out matches Ok(Some(points)) ==> {
                &&& forall|depth: int, first: u64| #[trigger] family(old(self).view(), depth, first, children@)
                    ==> points@ == runs(old(self).view(), depth, children@) && points@.len() <= LEAF
                &&& forall|q: Place| (forall|i: int| 0 <= i < children@.len() ==> q != (#[trigger] children@[i]).place)
                    ==> #[trigger] final(self).view()(q) == old(self).view()(q)
            },
    ))]
    fn gather(&mut self, children: &[Child]) -> Result<Option<Vec<Point>>, Fault> {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = self.view(); }
        let mut held: u64 = 0;
        let mut at: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= children@.len(), self.reads_as(*old(self)), self.view() == before, before == old(self).view(),
                forall|depth: int, first: u64| #[trigger] family(before, depth, first, children@) ==>
                    held == runs(before, depth, children@.take(at as int)).len(),
            decreases children@.len() - at,
        ))]
        while at < children.len() {
            let Some(more) = held.checked_add(children[at].span.points) else { return Err(Fault::Invalid); };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|depth: int, first: u64| #[trigger] family(before, depth, first, children@) implies
                    more == runs(before, depth, children@.take(at + 1)).len() by {
                    assert(child_ok(before, depth, children@[at as int]));
                    assert(children@.take(at + 1).drop_last() =~= children@.take(at as int));
                    assert(children@.take(at + 1).last() == children@[at as int]);
                }
            }
            held = more;
            at += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(children@.take(at as int) =~= children@); }
        if held > LEAF as u64 { return Ok(None); }
        let mut points: Vec<Point> = Vec::new();
        let mut unread: Vec<Place> = Vec::new();
        let mut at: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= children@.len(), self.reads_as(*old(self)), self.view() == before, before == old(self).view(),
                unread@.len() == 0 ==> forall|depth: int, first: u64| #[trigger] family(before, depth, first, children@) ==>
                    points@ == runs(before, depth, children@.take(at as int)),
            decreases children@.len() - at,
        ))]
        while at < children.len() {
            let child = children[at];
            match self.child(child) {
                Ok(Node::Leaf(mut leaf)) => {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert forall|depth: int, first: u64| #[trigger] family(before, depth, first, children@) && unread@.len() == 0 implies
                            points@ + leaf@ == runs(before, depth, children@.take(at + 1)) by {
                            assert(child_ok(before, depth, children@[at as int]));
                            assert(children@.take(at + 1).drop_last() =~= children@.take(at as int));
                            assert(children@.take(at + 1).last() == children@[at as int]);
                        }
                    }
                    points.append(&mut leaf);
                }
                Ok(Node::Inner(_)) => return Err(Fault::Invalid),
                Err(Fault::Unread(mut more)) => {
                    unread.append(&mut more);
                    // A reader that names no place to read gave no answer.
                    if unread.is_empty() { return Err(Fault::Invalid); }
                }
                Err(fault) => return Err(fault),
            }
            at += 1;
        }
        if !unread.is_empty() { return Err(Fault::Unread(unread)); }
        #[cfg(verus_keep_ghost)]
        proof! { assert(children@.take(at as int) =~= children@); }
        let mut at: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= children@.len(), self.reads_as(*old(self)), before == old(self).view(),
                forall|i: int| 0 <= i < children@.len() ==> (#[trigger] children@[i]).place.depth > 0,
                forall|q: Place| (forall|i: int| 0 <= i < children@.len() ==> q != (#[trigger] children@[i]).place)
                    ==> #[trigger] self.view()(q) == before(q),
            decreases children@.len() - at,
        ))]
        while at < children.len() {
            self.set(children[at].place, None);
            at += 1;
        }
        Ok(Some(points))
    }

    /// The canonical subtree of `points`, which agree in every digit before `depth`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            old(self).ready(), 1 <= depth <= DEPTHS, canonical(points@), points@.len() > 0,
            forall|i: int| 0 <= i < points@.len() ==>
                prefix((#[trigger] points@[i]).at.0, depth as int) == prefix(points@[0].at.0, depth as int),
        ensures
            final(self).reads_as(*old(self)),
            out matches Ok(child) ==> {
                &&& child_ok(final(self).view(), depth - 1, child) && run_of(final(self).view(), child.place) == points@
                &&& prefix(child.place.first.0, depth as int) == prefix(points@[0].at.0, depth as int)
                &&& only_in(old(self).view(), final(self).view(), depth as int, points@[0].at.0)
            },
        decreases 12 - depth, 1nat,
    ))]
    fn build(&mut self, depth: u8, points: Vec<Point>) -> Result<Child, Fault> {
        let first = points[0].at;
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = self.view();
            let ghost list = points@;
        }
        #[cfg(verus_keep_ghost)]
        proof! { range_of(first.0, depth as int); }
        if points.len() <= LEAF {
            let place = Place::of(depth, first);
            return match self.store(place, Node::Leaf(points)) {
                Ok(child) => {
                    #[cfg(verus_keep_ghost)]
                    proof! { leaf_stands(self.view(), depth - 1, child, list); }
                    Ok(child)
                }
                Err(fault) => Err(fault),
            };
        }
        let last = points[points.len() - 1].at;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(list[0].at.0 < list[list.len() - 1].at.0);
            assert(prefix(list[list.len() - 1].at.0, depth as int) == prefix(list[0].at.0, depth as int));
        }
        let place = Place::meet(first, last);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost fork = place.depth as int; }
        #[cfg(verus_keep_ghost)]
        proof! {
            if fork < depth {
                agree_before(first.0, last.0, fork + 1, depth as int);
                next_digit(first.0, last.0, fork);
            }
            assert(depth <= fork);
            range_of(first.0, fork);
            assert forall|i: int| 0 <= i < list.len() implies prefix((#[trigger] list[i]).at.0, fork) == prefix(list[0].at.0, fork) by {
                if 0 < i { assert(list[0].at.0 < list[i].at.0); }
                if i < list.len() - 1 { assert(list[i].at.0 < list[list.len() - 1].at.0); }
            }
        }
        let children = match self.children(place.depth, points.as_slice()) {
            Ok(children) => children,
            Err(fault) => return Err(fault),
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost built = self.view();
            let ghost held = children@;
        }
        match self.store(place, Node::Inner(children)) {
            Ok(child) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|i: int, q: Place| 0 <= i < held.len() && #[trigger] q.below(held[i].place.depth as int, held[i].place.first.0)
                        implies built(q) == self.view()(q) by { assert(child_ok(built, fork, held[i])); }
                    family_kept(built, self.view(), fork, place.first.0, held);
                    inner_stands(self.view(), depth - 1, child, held);
                    agree_before(place.first.0, first.0, depth as int, fork);
                    assert(only_in(built, self.view(), fork, first.0));
                    assert(only_in(before, before, depth as int, first.0));
                    only_in_wider(before, before, built, depth as int, fork, first.0, first.0);
                    only_in_wider(before, built, self.view(), depth as int, fork, first.0, first.0);
                }
                Ok(child)
            }
            Err(fault) => Err(fault),
        }
    }

    /// The children at `depth` of a node over `points`: one for each digit that is present.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            old(self).ready(), depth < DEPTHS, canonical(points@), points@.len() > 0,
            forall|i: int| 0 <= i < points@.len() ==>
                prefix((#[trigger] points@[i]).at.0, depth as int) == prefix(points@[0].at.0, depth as int),
        ensures
            final(self).reads_as(*old(self)),
            out matches Ok(children) ==> {
                &&& family(final(self).view(), depth as int, prefix(points@[0].at.0, depth as int), children@)
                &&& runs(final(self).view(), depth as int, children@) == points@
                &&& digit(points@[0].at.0, depth as int) != digit(points@.last().at.0, depth as int) ==> children@.len() > 1
                &&& only_in(old(self).view(), final(self).view(), depth as int, points@[0].at.0)
            },
        decreases 12 - depth, 0nat,
    ))]
    #[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
    fn children(&mut self, depth: u8, points: &[Point]) -> Result<Vec<Child>, Fault> {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = self.view();
            let ghost list = points@;
            let ghost d = depth as int;
            let ghost first = prefix(points@[0].at.0, depth as int);
        }
        let mut children: Vec<Child> = Vec::new();
        let mut at: usize = 0;
        #[cfg(verus_keep_ghost)]
        proof! { assert(runs(before, d, children@) =~= list.take(0)); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= list.len(), points@ == list, d == depth, depth < DEPTHS, canonical(list), list.len() > 0,
                first == prefix(list[0].at.0, d), before == old(self).view(),
                forall|i: int| 0 <= i < list.len() ==> prefix((#[trigger] list[i]).at.0, d) == first,
                self.reads_as(*old(self)), family(self.view(), d, first, children@),
                runs(self.view(), d, children@) == list.take(at as int), only_in(before, self.view(), d, list[0].at.0),
                at == 0 ==> children@.len() == 0,
                at > 0 ==> children@.len() > 0 && digit(children@.last().place.first.0, d) == digit(list[at - 1].at.0, d)
                    && (at < list.len() ==> digit(list[at - 1].at.0, d) != digit(list[at as int].at.0, d)),
                children@.len() == 1 && at > 0 ==> digit(list[at - 1].at.0, d) == digit(list[0].at.0, d),
            decreases list.len() - at,
        ))]
        while at < points.len() {
            let from = at;
            let here = points[from].at.digit(depth);
            let mut run: Vec<Point> = Vec::new();
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    from <= at <= list.len(), from < list.len(), points@ == list, d == depth, depth < DEPTHS,
                    here == digit(list[from as int].at.0, d), run@ =~= list.subrange(from as int, at as int),
                    forall|i: int| from <= i < at ==> digit((#[trigger] list[i]).at.0, d) == here,
                decreases list.len() - at,
            ))]
            while at < points.len() && points[at].at.digit(depth) == here {
                run.push(points[at]);
                at += 1;
            }
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost part = run@;
                let ghost held = children@;
                let ghost standing = self.view();
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(at > from) by { if at == from { assert(digit(list[from as int].at.0, d) == here); } }
                assert(canonical(part)) by {
                    assert forall|i: int, j: int| 0 <= i < j < part.len() implies (#[trigger] part[i]).at.0 < (#[trigger] part[j]).at.0 by {
                        assert(part[i] == list[from + i] && part[j] == list[from + j]);
                    }
                    assert forall|i: int| 0 <= i < part.len() implies (#[trigger] part[i]).change != 0 by { assert(part[i] == list[from + i]); }
                }
                assert forall|i: int| 0 <= i < part.len() implies
                    prefix((#[trigger] part[i]).at.0, d + 1) == prefix(part[0].at.0, d + 1) by {
                    assert(part[i] == list[from + i] && part[0] == list[from as int]);
                    next_digit(part[i].at.0, part[0].at.0, d);
                }
                assert forall|i: int| 0 <= i < held.len() implies digit((#[trigger] held[i]).place.first.0, d) < here by {
                    assert(list[from - 1].at.0 < list[from as int].at.0);
                    next_digit(list[from as int].at.0, list[from - 1].at.0, d);
                    if i < held.len() - 1 { assert(digit(held[i].place.first.0, d) < digit(held[held.len() - 1].place.first.0, d)); }
                }
            }
            let child = match self.build(depth + 1, run) {
                Ok(child) => child,
                Err(fault) => return Err(fault),
            };
            children.push(child);
            #[cfg(verus_keep_ghost)]
            proof! {
                let start = part[0].at.0;
                assert(start == list[from as int].at.0);
                others_kept(standing, self.view(), d, first, held, start);
                agree_before(child.place.first.0, start, d, d + 1);
                next_digit(child.place.first.0, start, d);
                let (one, none) = (seq![child], Seq::<Child>::empty());
                assert(family(self.view(), d, first, one));
                family_joined(self.view(), d, first, held, one, none, start);
                assert(held + one + none =~= children@);
                runs_of_one(self.view(), d, child);
                assert(runs(self.view(), d, none) =~= Seq::<Point>::empty());
                assert(runs(self.view(), d, children@) =~= list.take(at as int));
                only_in_wider(before, standing, self.view(), d, d + 1, list[0].at.0, start);
                if at < list.len() { assert(digit(list[at - 1].at.0, d) == here); }
                assert(children@.last() == child);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(list.take(at as int) =~= list); }
        Ok(children)
    }
}
