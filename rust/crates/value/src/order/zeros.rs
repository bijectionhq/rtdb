//! Which scalars of a value are a negative zero, in the order in which its key reads them.
//!
//! MIN, MAX, LEAST and GREATEST put -0.0 below 0.0 where two values tie otherwise (`extremum::by_zeros`). A value shows its
//! zeros as [`Zeros`], a tree of the shape of its key, and [`by_zeros`] compares two of them scalar by scalar. Two values
//! that tie have one shape, so no scalar of one is left without a partner (`keys_that_tie_have_one_shape`).
//!
//! `verification/verus/w28_c01_steps` mounts this file without the laws over keys, which only the build in place proves.

#![allow(unexpected_cfgs)]

use crate::{extremum, truth::Order};
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use super::{key::OrderKey, matching::members_that_tie, node::{Rest, has_members, key_tree, place_rule}};
#[cfg(verus_keep_ghost)]
use crate::extremum::zeros_order;
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use crate::tree::order;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Zeros {
    /// A value without members, and whether it is a negative zero.
    Scalar(bool),
    Members(Vec<Zeros>),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn width(zeros: Zeros) -> int {
    match zeros { Zeros::Scalar(_) => 0, Zeros::Members(members) => members.len() as int }
}

proof fn member_decreases(zeros: Zeros, members: Vec<Zeros>, at: int)
    requires zeros == Zeros::Members(members), 0 <= at < members@.len(),
    ensures decreases_to!(zeros => members@[at]),
{}

/// The scalars below the members from `at` on.
pub(super) open spec fn listed_from(zeros: Zeros, at: int) -> Seq<bool>
    decreases zeros, width(zeros) - at,
{
    match zeros {
        Zeros::Scalar(negative) => seq![negative],
        Zeros::Members(members) =>
            if 0 <= at < members.len() { listed_from(members[at], 0) + listed_from(zeros, at + 1) } else { Seq::empty() },
    }
}

pub(super) open spec fn one_shape(a: Zeros, b: Zeros, at: int) -> bool
    decreases a, width(a) - at,
{
    match (a, b) {
        (Zeros::Scalar(_), Zeros::Scalar(_)) => true,
        (Zeros::Members(x), Zeros::Members(y)) => {
            &&& x.len() == y.len()
            &&& 0 <= at < x.len() ==> one_shape(x[at], y[at], 0) && one_shape(a, b, at + 1)
        }
        _ => false,
    }
}

// LAW: values of one shape list equally many scalars.
pub(super) proof fn one_shape_has_one_length(a: Zeros, b: Zeros, at: int)
    requires one_shape(a, b, at),
    ensures listed_from(a, at).len() == listed_from(b, at).len(),
    decreases a, width(a) - at,
{
    if let (Zeros::Members(x), Zeros::Members(y)) = (a, b) {
        if 0 <= at < x.len() {
            one_shape_has_one_length(x[at], y[at], 0);
            one_shape_has_one_length(a, b, at + 1);
        }
    }
}

} // verus!

#[cfg(all(verus_keep_ghost, feature = "verus"))]
verus! {

/// Whether `zeros` has the shape of `key`: a scalar for a key without members, and else a tree for each member. An entry
/// of a map has two, and a field shows its value alone.
pub(super) open spec fn shaped(key: OrderKey<'_>, zeros: Zeros) -> bool
    decreases key,
{
    match (key, zeros) {
        (OrderKey::List(items), Zeros::Members(members)) => {
            &&& items.len() == members.len()
            &&& forall|i: int| 0 <= i < items.len() ==> shaped(#[trigger] items[i], members[i])
        }
        (OrderKey::Set(items), Zeros::Members(members)) => {
            &&& items.len() == members.len()
            &&& forall|i: int| 0 <= i < items.len() ==> shaped(#[trigger] items[i], members[i])
        }
        (OrderKey::Map(entries), Zeros::Members(members)) => {
            &&& entries.len() == members.len()
            &&& forall|i: int| 0 <= i < entries.len() ==> {
                &&& width(members[i]) == 2
                &&& members[i] matches Zeros::Members(pair) && shaped((#[trigger] entries[i]).0, pair[0]) && shaped(entries[i].1, pair[1])
            }
        }
        (OrderKey::Struct(fields), Zeros::Members(members)) => {
            &&& fields.len() == members.len()
            &&& forall|i: int| 0 <= i < fields.len() ==> shaped((#[trigger] fields[i]).1, members[i])
        }
        _ => zeros is Scalar && !has_members(key),
    }
}

/// Members of one shape each make one shape.
proof fn members_make_the_shape(a: Zeros, b: Zeros, at: int)
    requires
        a is Members, b is Members, a->Members_0.len() == b->Members_0.len(), 0 <= at,
        forall|i: int| 0 <= i < a->Members_0.len() ==> one_shape(#[trigger] a->Members_0[i], b->Members_0[i], 0),
    ensures one_shape(a, b, at),
    decreases width(a) - at,
{
    if at < width(a) {
        assert(one_shape(a->Members_0[at], b->Members_0[at], 0));
        members_make_the_shape(a, b, at + 1);
    }
}

// LAW: two keys that tie show their zeros in one shape, so no scalar of one is left without a partner.
pub(super) proof fn keys_that_tie_have_one_shape<'a>(rest: Rest<'a>, a: OrderKey<'a>, b: OrderKey<'a>, left: Zeros, right: Zeros)
    requires order(place_rule(rest), key_tree(a), key_tree(b)) == Order::Equal, shaped(a, left), shaped(b, right),
    ensures one_shape(left, right, 0), listed_from(left, 0).len() == listed_from(right, 0).len(),
    decreases a,
{
    let rule = place_rule(rest);
    let (one, other) = (key_tree(a), key_tree(b));
    assert((rule(one.head, other.head) is None) == has_members(a));
    if has_members(a) {
        members_that_tie(rule, one.members, other.members, 0);
        assert(has_members(b));
        let (x, y) = (left->Members_0, right->Members_0);
        assert forall|i: int| 0 <= i < x.len() implies one_shape(#[trigger] x[i], y[i], 0) by {
            assert(order(rule, one.members[i], other.members[i]) == Order::Equal);
            match (a, b) {
                (OrderKey::List(p), OrderKey::List(q)) => {
                    assert(shaped(p[i], x[i]) && shaped(q[i], y[i]));
                    keys_that_tie_have_one_shape(rest, p[i], q[i], x[i], y[i]);
                }
                (OrderKey::Set(p), OrderKey::Set(q)) => {
                    assert(shaped(p[i], x[i]) && shaped(q[i], y[i]));
                    keys_that_tie_have_one_shape(rest, p[i], q[i], x[i], y[i]);
                }
                (OrderKey::Map(p), OrderKey::Map(q)) => {
                    let (mine, theirs) = (one.members[i], other.members[i]);
                    assert(shaped(p[i].0, x[i]->Members_0[0]) && shaped(q[i].0, y[i]->Members_0[0]));
                    members_that_tie(rule, mine.members, theirs.members, 0);
                    assert(order(rule, mine.members[0], theirs.members[0]) == Order::Equal);
                    assert(order(rule, mine.members[1], theirs.members[1]) == Order::Equal);
                    keys_that_tie_have_one_shape(rest, p[i].0, q[i].0, x[i]->Members_0[0], y[i]->Members_0[0]);
                    keys_that_tie_have_one_shape(rest, p[i].1, q[i].1, x[i]->Members_0[1], y[i]->Members_0[1]);
                    members_make_the_shape(x[i], y[i], 0);
                }
                (OrderKey::Struct(p), OrderKey::Struct(q)) => {
                    let (mine, theirs) = (one.members[i], other.members[i]);
                    assert(shaped(p[i].1, x[i]) && shaped(q[i].1, y[i]));
                    members_that_tie(rule, mine.members, theirs.members, 0);
                    assert(order(rule, mine.members[1], theirs.members[1]) == Order::Equal);
                    keys_that_tie_have_one_shape(rest, p[i].1, q[i].1, x[i], y[i]);
                }
                _ => {}
            }
        }
        members_make_the_shape(left, right, 0);
    }
    one_shape_has_one_length(left, right, 0);
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(out)@ == old(out)@ + listed_from(*zeros, 0),
    decreases *zeros,
))]
fn list(zeros: &Zeros, out: &mut Vec<bool>) {
    let members = match zeros {
        Zeros::Scalar(negative) => {
            out.push(*negative);
            #[cfg(verus_keep_ghost)]
            proof! { assert(out@ =~= old(out)@ + seq![*negative]); }
            return;
        }
        Zeros::Members(members) => members,
    };
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            *zeros == Zeros::Members(*members), at <= members@.len(),
            out@ + listed_from(*zeros, at as int) == old(out)@ + listed_from(*zeros, 0),
        decreases members@.len() - at,
    ))]
    while at < members.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = out@; }
        #[cfg(verus_keep_ghost)]
        proof! { member_decreases(*zeros, *members, at as int); }
        list(&members[at], out);
        #[cfg(verus_keep_ghost)]
        proof! {
            let (first, rest) = (listed_from(members@[at as int], 0), listed_from(*zeros, at + 1));
            assert(before + (first + rest) =~= (before + first) + rest);
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ + Seq::<bool>::empty() =~= out@); }
}

/// `order`, and where it ties, that of the first scalar where one side alone is a negative zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == zeros_order(order, listed_from(*left, 0), listed_from(*right, 0)),
))]
pub(super) fn by_zeros(order: Order, left: &Zeros, right: &Zeros) -> Order {
    let (mut one, mut other) = (Vec::new(), Vec::new());
    list(left, &mut one);
    list(right, &mut other);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(one@ =~= listed_from(*left, 0));
        assert(other@ =~= listed_from(*right, 0));
    }
    extremum::by_zeros(order, one.as_slice(), other.as_slice())
}
