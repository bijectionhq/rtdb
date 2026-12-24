//! The bytes of a stored timeline node, of its place and of an instant. What was written reads back, and what is read is a
//! node that the canonical tree can hold there.
//!
//! `verification/verus/timeline_tree` mounts this file.
#![allow(unexpected_cfgs)]

use rtdb_value::{
    big_endian,
    codec::{CanonicalCodec, Committed, split_tag},
    framing::Framing,
    index_key::signed_order,
};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::{
    codec::{Image, Pair, tagged, tagged_first, tagged_same},
    index_key::signed_spec,
};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use super::{
    place::Place,
    scan::{At, Point},
    span::Span,
    stored,
    tree::{Child, Node},
};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::tree::{Shape, writable};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub(super) open spec fn point_row(point: Point) -> stored::Point {
    stored::Point { at: point.at.0, change: point.change as u128 }
}

pub(super) open spec fn child_row(child: Child) -> stored::Child {
    stored::Child {
        depth: [child.place.depth], first: child.place.first.0,
        points: child.span.points, net: child.span.net as u128, high: child.span.high as u128,
    }
}

pub(super) open spec fn point_rows(points: Seq<Point>) -> Seq<stored::Point> { points.map_values(|point: Point| point_row(point)) }

pub(super) open spec fn child_rows(children: Seq<Child>) -> Seq<stored::Child> { children.map_values(|child: Child| child_row(child)) }

/// The bytes of rows one after another, in front of `rest`.
pub(super) open spec fn laid<T: Image>(rows: Seq<T>, rest: Seq<u8>) -> Seq<u8>
    decreases rows.len(),
{
    if rows.len() == 0 { rest } else { laid(rows.drop_last(), rows.last().ahead(rest)) }
}

/// All bytes of a node.
pub(super) open spec fn written(shape: Shape) -> Seq<u8> {
    match shape {
        Shape::Leaf(points) => tagged(0, laid(point_rows(points), Seq::empty())),
        Shape::Inner(children) => tagged(1, laid(child_rows(children), Seq::empty())),
    }
}

pub(super) open spec fn all_fit<T: Image>(rows: Seq<T>) -> bool { forall|i: int| 0 <= i < rows.len() ==> (#[trigger] rows[i]).fits() }

/// Every row takes bytes, so a list of rows ends where its bytes do.
pub(super) open spec fn takes_bytes<T: Image>() -> bool {
    forall|row: T, rest: Seq<u8>| (#[trigger] row.ahead(rest)).len() > rest.len()
}

/// Lists of one length that have the same bytes are one list.
proof fn laid_exact<T: Image>(a: Seq<T>, b: Seq<T>, rest: Seq<u8>, tail: Seq<u8>)
    requires a.len() == b.len(), all_fit(a), all_fit(b), laid(a, rest) == laid(b, tail),
    ensures forall|i: int| 0 <= i < a.len() ==> (#[trigger] a[i]).same(&b[i]), rest == tail,
    decreases a.len(),
{
    if a.len() > 0 {
        let n = a.len() - 1;
        let (x, y) = (a.drop_last(), b.drop_last());
        assert forall|i: int| 0 <= i < x.len() implies (#[trigger] x[i]).fits() by { assert(x[i] == a[i]); }
        assert forall|i: int| 0 <= i < y.len() implies (#[trigger] y[i]).fits() by { assert(y[i] == b[i]); }
        assert(a[n].fits() && b[n].fits());
        laid_exact(x, y, a.last().ahead(rest), b.last().ahead(tail));
        a.last().exact(&b.last(), rest, tail);
        assert forall|i: int| 0 <= i < a.len() implies (#[trigger] a[i]).same(&b[i]) by {
            if i < n { assert(x[i] == a[i] && y[i] == b[i]); }
        }
    }
}

/// Where a list ends inside a longer one, the next row of the longer one follows.
proof fn laid_next<T: Image>(items: Seq<T>, all: Seq<T>, rest: Seq<u8>, tail: Seq<u8>) -> (after: Seq<u8>)
    requires items.len() < all.len(), all_fit(items), all_fit(all), laid(items, rest) == laid(all, tail),
    ensures rest == all[items.len() as int].ahead(after),
    decreases all.len(),
{
    let fewer = all.drop_last();
    assert forall|i: int| 0 <= i < fewer.len() implies (#[trigger] fewer[i]).fits() by { assert(fewer[i] == all[i]); }
    if items.len() == fewer.len() {
        laid_exact(items, fewer, rest, all.last().ahead(tail));
        tail
    } else {
        let after = laid_next(items, fewer, rest, all.last().ahead(tail));
        assert(fewer[items.len() as int] == all[items.len() as int]);
        after
    }
}

/// Where bytes are left behind the rows that were read, a list of just these bytes has another row.
proof fn laid_on<T: Image>(items: Seq<T>, all: Seq<T>, rest: Seq<u8>) -> (after: Seq<u8>)
    requires takes_bytes::<T>(), all_fit(items), all_fit(all), rest.len() > 0, laid(items, rest) == laid(all, Seq::empty()),
    ensures items.len() < all.len(), rest == all[items.len() as int].ahead(after),
{
    let none = Seq::<u8>::empty();
    if items.len() < all.len() {
        laid_next(items, all, rest, none)
    } else {
        if items.len() == all.len() {
            laid_exact(items, all, rest, none);
        } else {
            let after = laid_next(all, items, none, rest);
            assert(items[all.len() as int].ahead(after).len() > after.len());
        }
        assert(false);
        none
    }
}

/// Bytes are of one list.
proof fn one_laid<T: Image>(a: Seq<T>, b: Seq<T>)
    requires takes_bytes::<T>(), all_fit(a), all_fit(b), laid(a, Seq::empty()) == laid(b, Seq::empty()),
    ensures a.len() == b.len(), forall|i: int| 0 <= i < a.len() ==> (#[trigger] a[i]).same(&b[i]),
{
    let none = Seq::<u8>::empty();
    if a.len() < b.len() {
        let after = laid_next(a, b, none, none);
        assert(b[a.len() as int].ahead(after).len() > after.len());
    } else if b.len() < a.len() {
        let after = laid_next(b, a, none, none);
        assert(a[b.len() as int].ahead(after).len() > after.len());
    } else {
        laid_exact(a, b, none, none);
    }
}

proof fn a_point_row(row: stored::Point, other: stored::Point, rest: Seq<u8>)
    ensures row.fits(), row.ahead(rest).len() == 24 + rest.len(), row.same(&other) ==> row == other,
{
    reveal(stored::Point::__codec_pack);
    reveal(Pair::__same);
    reveal(Pair::__fits);
    reveal(Pair::__ahead);
}

proof fn a_child_row(row: stored::Child, other: stored::Child, rest: Seq<u8>)
    ensures
        row.fits(), row.ahead(rest).len() == 49 + rest.len(),
        row.same(&other) ==> row.depth@ == other.depth@ && row.first == other.first && row.points == other.points
            && row.net == other.net && row.high == other.high,
{
    reveal(stored::Child::__codec_pack);
    reveal(Pair::__same);
    reveal(Pair::__fits);
    reveal(Pair::__ahead);
}

proof fn rows_take_bytes()
    ensures
        takes_bytes::<stored::Point>(), forall|row: stored::Point| #[trigger] row.fits(),
        takes_bytes::<stored::Child>(), forall|row: stored::Child| #[trigger] row.fits(),
{
    let none = Seq::<u8>::empty();
    assert forall|row: stored::Point, rest: Seq<u8>| (#[trigger] row.ahead(rest)).len() > rest.len() by { a_point_row(row, row, rest); }
    assert forall|row: stored::Point| #[trigger] row.fits() by { a_point_row(row, row, none); }
    assert forall|row: stored::Child, rest: Seq<u8>| (#[trigger] row.ahead(rest)).len() > rest.len() by { a_child_row(row, row, rest); }
    assert forall|row: stored::Child| #[trigger] row.fits() by { a_child_row(row, row, none); }
}

proof fn one_number(a: i128, b: i128)
    requires a as u128 == b as u128,
    ensures a == b,
{
    assert(a == b) by (bit_vector) requires a as u128 == b as u128;
}

/// The tag tells a leaf from an inner node.
proof fn tag_of(shape: Shape, tag: u8, body: Seq<u8>)
    requires written(shape) == tagged(tag, body),
    ensures match shape {
        Shape::Leaf(points) => tag == 0 && body == laid(point_rows(points), Seq::empty()),
        Shape::Inner(children) => tag == 1 && body == laid(child_rows(children), Seq::empty()),
    },
{
    match shape {
        Shape::Leaf(points) => { tagged_same(0, tag, laid(point_rows(points), Seq::empty()), body); }
        Shape::Inner(children) => { tagged_same(1, tag, laid(child_rows(children), Seq::empty()), body); }
    }
}

/// Bytes are of one node.
pub(super) proof fn one_shape(a: Shape, b: Shape)
    requires written(a) == written(b),
    ensures a == b,
{
    rows_take_bytes();
    match b {
        Shape::Leaf(right) => {
            tag_of(a, 0, laid(point_rows(right), Seq::empty()));
            let left = a->Leaf_0;
            let (rows, others) = (point_rows(left), point_rows(right));
            one_laid(rows, others);
            assert forall|i: int| 0 <= i < left.len() implies #[trigger] left[i] == right[i] by {
                assert(rows[i].same(&others[i]));
                a_point_row(rows[i], others[i], Seq::empty());
                one_number(left[i].change, right[i].change);
            }
            assert(left =~= right);
        }
        Shape::Inner(right) => {
            tag_of(a, 1, laid(child_rows(right), Seq::empty()));
            let left = a->Inner_0;
            let (rows, others) = (child_rows(left), child_rows(right));
            one_laid(rows, others);
            assert forall|i: int| 0 <= i < left.len() implies #[trigger] left[i] == right[i] by {
                assert(rows[i].same(&others[i]));
                a_child_row(rows[i], others[i], Seq::empty());
                assert(rows[i].depth@[0] == left[i].place.depth && others[i].depth@[0] == right[i].place.depth);
                one_number(left[i].span.net, right[i].span.net);
                one_number(left[i].span.high, right[i].span.high);
            }
            assert(left =~= right);
        }
    }
}

} // verus!

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl At {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.0 == signed_spec(micros)))]
    pub fn new(micros: i64) -> Self { Self(signed_order(micros)) }

    /// The order flips one bit, so it is its own inverse.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures signed_spec(out) == self.0))]
    pub fn micros(self) -> i64 {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            let word = self.0;
            assert((((((word as i64) as u64) ^ 0x8000_0000_0000_0000u64) as i64) as u64) ^ 0x8000_0000_0000_0000u64 == word) by (bit_vector);
        }
        signed_order(self.0 as i64) as i64
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Place {
    /// The bytes that follow a group's identity in the node's key, in time order at each depth.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out@ == seq![self.depth] + big_endian::bytes(self.first.0)))]
    pub fn to_bytes(self) -> [u8; 9] {
        let first = big_endian::encode(self.first.0);
        let bytes = [self.depth, first[0], first[1], first[2], first[3], first[4], first[5], first[6], first[7]];
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(bytes@ =~= seq![self.depth] + big_endian::bytes(self.first.0)); }
        bytes
    }
}

/// The rows that fill `bytes`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires takes_bytes::<T>(),
    ensures
        out matches Some(rows) ==> all_fit(rows@) && bytes@ == laid(rows@, Seq::empty()),
        out is None ==> forall|rows: Seq<T>| all_fit(rows) ==> #[trigger] laid(rows, Seq::empty()) != bytes@,
))]
fn read_rows<T: CanonicalCodec>(bytes: &[u8]) -> Option<Vec<T>> {
    let mut rows: Vec<T> = Vec::new();
    let mut rest = bytes;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant takes_bytes::<T>(), all_fit(rows@), laid(rows@, rest@) == bytes@,
        decreases rest@.len(),
    ))]
    while !rest.is_empty() {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost held = rows@; }
        match T::restore(rest) {
            Ok((row, after)) => {
                rows.push(row);
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert(rows@.drop_last() =~= held);
                    assert(rows@.last() == row);
                    assert(row.ahead(after@).len() > after@.len());
                }
                rest = after;
            }
            Err(_) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|all: Seq<T>| all_fit(all) implies #[trigger] laid(all, Seq::empty()) != bytes@ by {
                        if laid(all, Seq::empty()) == bytes@ {
                            let after = laid_on(held, all, rest@);
                            assert(all[held.len() as int].fits());
                            assert(all[held.len() as int].ahead(after) != rest@);
                        }
                    }
                }
                return None;
            }
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(rest@ =~= Seq::<u8>::empty()); }
    Some(rows)
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out matches Some(points) ==> bytes@ == laid(point_rows(points@), Seq::empty()),
    out is None ==> forall|points: Seq<Point>| laid(#[trigger] point_rows(points), Seq::empty()) != bytes@,
))]
fn read_points(bytes: &[u8]) -> Option<Vec<Point>> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { rows_take_bytes(); }
    let rows = match read_rows::<stored::Point>(bytes) {
        Some(rows) => rows,
        None => {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|points: Seq<Point>| laid(#[trigger] point_rows(points), Seq::empty()) != bytes@ by {
                    assert(all_fit(point_rows(points)));
                }
            }
            return None;
        }
    };
    let mut points: Vec<Point> = Vec::new();
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant at <= rows@.len(), point_rows(points@) =~= rows@.take(at as int),
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        let (instant, change) = (rows[at].at, rows[at].change);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost held = points@; }
        points.push(Point { at: At(instant), change: change as i128 });
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert((change as i128) as u128 == change) by (bit_vector);
            assert(point_row(points@[at as int]) == rows@[at as int]) by { assert(point_rows(held).len() == at); }
            assert forall|i: int| 0 <= i < at + 1 implies #[trigger] point_rows(points@)[i] == rows@.take(at + 1)[i] by {
                if i < at { assert(point_rows(held)[i] == rows@.take(at as int)[i]); }
            }
        }
        at += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(rows@.take(at as int) =~= rows@); }
    Some(points)
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out matches Some(children) ==> bytes@ == laid(child_rows(children@), Seq::empty())
        && forall|i: int| 0 <= i < children@.len() ==> (#[trigger] children@[i]).place.proper(),
    out is None ==> forall|children: Seq<Child>| (forall|i: int| 0 <= i < children.len() ==> (#[trigger] children[i]).place.proper())
        ==> laid(#[trigger] child_rows(children), Seq::empty()) != bytes@,
))]
fn read_children(bytes: &[u8]) -> Option<Vec<Child>> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { rows_take_bytes(); }
    let rows = match read_rows::<stored::Child>(bytes) {
        Some(rows) => rows,
        None => {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|children: Seq<Child>| (forall|i: int| 0 <= i < children.len() ==> (#[trigger] children[i]).place.proper())
                    implies laid(#[trigger] child_rows(children), Seq::empty()) != bytes@ by {
                    assert(all_fit(child_rows(children)));
                }
            }
            return None;
        }
    };
    let mut children: Vec<Child> = Vec::new();
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= rows@.len(), bytes@ == laid(rows@, Seq::empty()), child_rows(children@) =~= rows@.take(at as int),
            forall|i: int| 0 <= i < children@.len() ==> (#[trigger] children@[i]).place.proper(),
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        let row = &rows[at];
        let (depth, first) = (row.depth[0], row.first);
        let Some(place) = Place::stored(depth, At(first)) else {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                rows_take_bytes();
                assert forall|others: Seq<Child>| (forall|i: int| 0 <= i < others.len() ==> (#[trigger] others[i]).place.proper())
                    implies laid(#[trigger] child_rows(others), Seq::empty()) != bytes@ by {
                    if laid(child_rows(others), Seq::empty()) == bytes@ {
                        let k = at as int;
                        assert(all_fit(child_rows(others)) && all_fit(rows@));
                        one_laid(rows@, child_rows(others));
                        assert(rows@[k].same(&child_rows(others)[k]));
                        a_child_row(rows@[k], child_rows(others)[k], Seq::empty());
                        assert(child_rows(others)[k].depth@[0] == others[k].place.depth);
                        assert(others[k].place == Place { depth, first: At(first) });
                    }
                }
            }
            return None;
        };
        let (net, high) = (row.net, row.high);
        let child = Child { place, span: Span { points: row.points, net: net as i128, high: high as i128 } };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost held = children@; }
        children.push(child);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert((net as i128) as u128 == net) by (bit_vector);
            assert((high as i128) as u128 == high) by (bit_vector);
            assert(child_row(child).depth =~= rows@[at as int].depth);
            assert(child_row(child) == rows@[at as int]);
            assert(child_rows(held).len() == at);
            assert forall|i: int| 0 <= i < at + 1 implies #[trigger] child_rows(children@)[i] == rows@.take(at + 1)[i] by {
                if i < at { assert(child_rows(held)[i] == rows@.take(at as int)[i]); }
            }
        }
        at += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(rows@.take(at as int) =~= rows@); }
    Some(children)
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Node {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out@ == written(self.shape())))]
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Framing::new(&[]);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost none = Seq::<u8>::empty(); }
        match self {
            Self::Leaf(points) => {
                bytes.tag(0);
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert(bytes@ =~= seq![0u8]);
                    assert(point_rows(points@.take(0)).len() == 0);
                }
                let mut at: usize = 0;
                #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
                    invariant
                        at <= points@.len(),
                        forall|rest: Seq<u8>| #[trigger] (bytes@ + rest) == tagged(0, laid(point_rows(points@.take(at as int)), rest)),
                    decreases points@.len() - at,
                ))]
                while at < points.len() {
                    let point = points[at];
                    let row = stored::Point { at: point.at.0, change: point.change as u128 };
                    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                    proof_decl! { let ghost before = bytes@; }
                    row.commit(&mut bytes);
                    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                    proof! {
                        let more = point_rows(points@.take(at + 1));
                        assert(more.drop_last() =~= point_rows(points@.take(at as int)));
                        assert(more.last() == row);
                        assert forall|rest: Seq<u8>| #[trigger] (bytes@ + rest) == tagged(0, laid(more, rest)) by {
                            assert(bytes@ + rest == before + row.ahead(rest));
                        }
                    }
                    at += 1;
                }
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert(points@.take(at as int) =~= points@);
                    assert(bytes@ + none =~= bytes@);
                }
            }
            Self::Inner(children) => {
                bytes.tag(1);
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert(bytes@ =~= seq![1u8]);
                    assert(child_rows(children@.take(0)).len() == 0);
                }
                let mut at: usize = 0;
                #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
                    invariant
                        at <= children@.len(),
                        forall|rest: Seq<u8>| #[trigger] (bytes@ + rest) == tagged(1, laid(child_rows(children@.take(at as int)), rest)),
                    decreases children@.len() - at,
                ))]
                while at < children.len() {
                    let (place, span) = (children[at].place, children[at].span);
                    let row = stored::Child {
                        depth: [place.depth], first: place.first.0,
                        points: span.points, net: span.net as u128, high: span.high as u128,
                    };
                    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                    proof_decl! { let ghost before = bytes@; }
                    row.commit(&mut bytes);
                    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                    proof! {
                        let more = child_rows(children@.take(at + 1));
                        assert(more.drop_last() =~= child_rows(children@.take(at as int)));
                        assert(more.last().depth =~= row.depth);
                        assert(more.last() == row);
                        assert forall|rest: Seq<u8>| #[trigger] (bytes@ + rest) == tagged(1, laid(more, rest)) by {
                            assert(bytes@ + rest == before + row.ahead(rest));
                        }
                    }
                    at += 1;
                }
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert(children@.take(at as int) =~= children@);
                    assert(bytes@ + none =~= bytes@);
                }
            }
        }
        bytes.into_bytes()
    }

    /// The node stored at `place`, `None` for bytes no tree writes there.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires place.proper(),
        ensures
            out matches Some(node) ==> writable(place, node.shape()) && bytes@ == written(node.shape()),
            out is None ==> forall|shape: Shape| writable(place, shape) ==> #[trigger] written(shape) != bytes@,
    ))]
    pub fn decode(place: Place, bytes: &[u8]) -> Option<Self> {
        let Some((tag, body)) = split_tag(bytes) else {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|shape: Shape| writable(place, shape) implies #[trigger] written(shape) != bytes@ by {
                    match shape {
                        Shape::Leaf(points) => { tagged_first(0, laid(point_rows(points), Seq::empty())); }
                        Shape::Inner(children) => { tagged_first(1, laid(child_rows(children), Seq::empty())); }
                    }
                }
            }
            return None;
        };
        let node = match tag {
            0 => match read_points(body) { Some(points) => Some(Self::Leaf(points)), None => None },
            1 => match read_children(body) { Some(children) => Some(Self::Inner(children)), None => None },
            _ => None,
        };
        let Some(node) = node else {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|shape: Shape| writable(place, shape) implies #[trigger] written(shape) != bytes@ by {
                    if written(shape) == bytes@ { tag_of(shape, tag, body@); }
                }
            }
            return None;
        };
        if !node.fits(place) {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|shape: Shape| writable(place, shape) implies #[trigger] written(shape) != bytes@ by {
                    if written(shape) == bytes@ { one_shape(shape, node.shape()); }
                }
            }
            return None;
        }
        Some(node)
    }
}
