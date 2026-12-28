// The short comparison of two keys of one kind answers `=` as the order over all values does.

use crate::{
    flat_key::{FlatKey, cell_of, one_kind, stands_for},
    flat_truth::{compares, placed},
    key::OrderKey,
    lex,
    list_node::{ListNode, list},
    node::{KeyHead, Rest, head_equality},
    settled::settled_order,
    tree::{Shape, TreeNode},
    truth::{NullEquality, Relation},
};
use vstd::prelude::*;

verus! {

/// One level of a decoded key walks every child at its original position.
fn decoded_child<'a, T>(source: &'a T, size: usize, at: usize) -> (out: ListNode<'a, T>)
    requires at < size,
    ensures out.tree().head == (source, Some(at)),
{
    let root = list(source, 0, size);
    let count = root.count();
    assert(count == size);
    assert(root.tree().members[at as int].head == (source, Some(at)));
    root.member(at)
}

/// `place` gives two keys the order that their families settle, wherever they do.
pub open spec fn settles<'a>(place: Rest<'a>) -> bool {
    forall|a: OrderKey<'a>, b: OrderKey<'a>| (#[trigger] settled_order(a, b)) matches Some(order) ==> place(a, b) == order
}

/// FLAT-KEY-1. Two keys of one kind stand in the order over all values where their cells stand, whichever absent keys the
/// comparison puts together, and `=` of the two is the comparison of the cells.
proof fn a_flat_key_answers_as_its_order_key<'a>(
    left: FlatKey<'a>, right: FlatKey<'a>, a: OrderKey<'a>, b: OrderKey<'a>, nulls: NullEquality, place: Rest<'a>,
)
    requires one_kind(left, right), stands_for(a, left), stands_for(b, right), settles(place),
    ensures
        settled_order(a, b) == Some(placed(cell_of(left), cell_of(right))),
        head_equality(nulls, place, KeyHead::Key(a), KeyHead::Key(b))
            == Some(compares(Relation::Eq, Some(cell_of(left)), Some(cell_of(right)))),
{
    match (left, right) {
        (FlatKey::Text(x), FlatKey::Text(y)) => { lex::order(vstd::utf8::encode_utf8(x@), vstd::utf8::encode_utf8(y@)); }
        (FlatKey::Bytes(x), FlatKey::Bytes(y)) => { lex::order(x@, y@); }
        _ => {}
    }
}

/// FLAT-KEY-2. The shipped comparison, where it answers, gives what the order over all values gives for the keys that the
/// shipped conversion makes.
fn the_short_way_is_the_long_way<'a>(left: FlatKey<'a>, right: FlatKey<'a>, place: Ghost<Rest<'a>>) -> (out: Option<bool>)
    requires settles(place@),
    ensures out matches Some(equal) ==> exists|a: OrderKey<'a>, b: OrderKey<'a>| stands_for(a, left) && stands_for(b, right)
        && #[trigger] head_equality(NullEquality::Unknown, place@, KeyHead::Key(a), KeyHead::Key(b)) == Some(Some(equal)),
{
    let (a, b) = (left.order_key(), right.order_key());
    let out = left.equal(right);
    proof {
        if out is Some {
            a_flat_key_answers_as_its_order_key(left, right, a, b, NullEquality::Unknown, place@);
            assert(head_equality(NullEquality::Unknown, place@, KeyHead::Key(a), KeyHead::Key(b)) == Some(out));
        }
    }
    out
}

}
