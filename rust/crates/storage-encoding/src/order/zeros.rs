//! Which scalars of a value are a negative zero, in the order in which its key reads them.
//!
//! MIN, MAX, LEAST and GREATEST put -0.0 below 0.0 where two values tie otherwise (`extremum::by_zeros`). A value shows its
//! zeros as [`Zeros`], a tree of the shape of its key, and [`by_zeros`] compares two of them scalar by scalar. Two values
//! that tie have one shape, so no scalar of one is left without a partner (`keys_that_tie_have_one_shape`).
//!
//! `verification/verus/w28_c01_steps` mounts this file without the laws over keys, which only the build in place proves.

#![allow(unexpected_cfgs)]

use {rtdb_scalar::extremum, rtdb_scalar::truth::Order};
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use super::{key::OrderKey, matching::members_that_tie, node::{KeyHead, Rest, has_members, key_tree, place_rule}};
#[cfg(verus_keep_ghost)]
use rtdb_scalar::extremum::zeros_order;
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use crate::tree::{Rule, order};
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
    ensures is_smaller_than(members@[at], zeros),
{
    match zeros {
        Zeros::Members(m) => {
            assert(m == members);
            vstd::std_specs::vec::axiom_vec_index_decreases(m, at);
            assert(is_smaller_than(m[at], m));
        }
        Zeros::Scalar(_) => {}
    }
}

/// The scalars below the members from `at` on.
#[verifier::opaque]
pub(super) open spec fn listed_from(zeros: Zeros, at: int) -> Seq<bool>
    decreases zeros, width(zeros) - at,
{
    match zeros {
        Zeros::Scalar(negative) => seq![negative],
        Zeros::Members(members) =>
            if 0 <= at < members.len() { listed_from(members[at], 0) + listed_from(zeros, at + 1) } else { Seq::empty() },
    }
}

#[verifier::opaque]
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
    reveal(one_shape);
    reveal(listed_from);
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
#[verifier::opaque]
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

spec fn members_of(zeros: Zeros) -> Seq<Zeros> {
    match zeros {
        Zeros::Members(members) => members@,
        Zeros::Scalar(_) => Seq::empty(),
    }
}

/// Members of one shape each make one shape.
proof fn members_make_the_shape(a: Zeros, b: Zeros, at: int)
    requires
        a is Members, b is Members, members_of(a).len() == members_of(b).len(), 0 <= at,
        forall|i: int| 0 <= i < members_of(a).len() ==> one_shape(#[trigger] members_of(a)[i], members_of(b)[i], 0),
    ensures one_shape(a, b, at),
    decreases width(a) - at,
{
    reveal(one_shape);
    if at < width(a) {
        assert(one_shape(members_of(a)[at], members_of(b)[at], 0));
        members_make_the_shape(a, b, at + 1);
    }
}

#[verifier::opaque]
spec fn tied_rule<'a>(rest: Rest<'a>) -> Rule<KeyHead<'a>> { place_rule(rest) }

proof fn tied_heads<'a>(rest: Rest<'a>, a: OrderKey<'a>, b: OrderKey<'a>)
    requires order(tied_rule(rest), key_tree(a), key_tree(b)) == Order::Equal,
    ensures
        (tied_rule(rest)(key_tree(a).head, key_tree(b).head) is None) == has_members(a),
        has_members(a) == has_members(b),
        tied_rule(rest)(KeyHead::Pair, KeyHead::Pair) is None,
        has_members(a) ==> (
            (a is List && b is List) || (a is Set && b is Set) || (a is Map && b is Map) || (a is Struct && b is Struct)
        ),
{
    reveal(tied_rule);
}

proof fn keys_that_tie_match_shape<'a>(rest: Rest<'a>, a: OrderKey<'a>, b: OrderKey<'a>, left: Zeros, right: Zeros)
    requires order(tied_rule(rest), key_tree(a), key_tree(b)) == Order::Equal, shaped(a, left), shaped(b, right),
    ensures one_shape(left, right, 0),
    decreases a,
{
    reveal(shaped);
    let rule = tied_rule(rest);
    let (one, other) = (key_tree(a), key_tree(b));
    tied_heads(rest, a, b);
    if has_members(a) {
        members_that_tie(rule, one.members, other.members, 0);
        let (x, y) = (members_of(left), members_of(right));
        match (a, b) {
            (OrderKey::List(p), OrderKey::List(q)) => {
                assert forall|i: int| 0 <= i < x.len() implies one_shape(#[trigger] x[i], y[i], 0) by {
                    assert(order(rule, one.members[i], other.members[i]) == Order::Equal);
                    assert(shaped(p[i], x[i]) && shaped(q[i], y[i]));
                    keys_that_tie_match_shape(rest, p[i], q[i], x[i], y[i]);
                }
            }
            (OrderKey::Set(p), OrderKey::Set(q)) => {
                assert forall|i: int| 0 <= i < x.len() implies one_shape(#[trigger] x[i], y[i], 0) by {
                    assert(order(rule, one.members[i], other.members[i]) == Order::Equal);
                    assert(shaped(p[i], x[i]) && shaped(q[i], y[i]));
                    keys_that_tie_match_shape(rest, p[i], q[i], x[i], y[i]);
                }
            }
            (OrderKey::Map(p), OrderKey::Map(q)) => {
                assert forall|i: int| 0 <= i < x.len() implies one_shape(#[trigger] x[i], y[i], 0) by {
                    assert(order(rule, one.members[i], other.members[i]) == Order::Equal);
                    let (mine, theirs) = (one.members[i], other.members[i]);
                    assert(width(x[i]) == 2 && width(y[i]) == 2);
                    assert(x[i] is Members && y[i] is Members);
                    let (mx, my) = (members_of(x[i]), members_of(y[i]));
                    assert(shaped(p[i].0, mx[0]) && shaped(q[i].0, my[0]));
                    assert(shaped(p[i].1, mx[1]) && shaped(q[i].1, my[1]));
                    members_that_tie(rule, mine.members, theirs.members, 0);
                    assert(order(rule, mine.members[0], theirs.members[0]) == Order::Equal);
                    assert(order(rule, mine.members[1], theirs.members[1]) == Order::Equal);
                    keys_that_tie_match_shape(rest, p[i].0, q[i].0, mx[0], my[0]);
                    keys_that_tie_match_shape(rest, p[i].1, q[i].1, mx[1], my[1]);
                    assert forall|j: int| 0 <= j < mx.len() implies one_shape(#[trigger] mx[j], my[j], 0) by {
                        if j == 0 {} else { assert(j == 1); }
                    }
                    members_make_the_shape(x[i], y[i], 0);
                }
            }
            (OrderKey::Struct(p), OrderKey::Struct(q)) => {
                assert forall|i: int| 0 <= i < x.len() implies one_shape(#[trigger] x[i], y[i], 0) by {
                    assert(order(rule, one.members[i], other.members[i]) == Order::Equal);
                    let (mine, theirs) = (one.members[i], other.members[i]);
                    assert(shaped(p[i].1, x[i]) && shaped(q[i].1, y[i]));
                    members_that_tie(rule, mine.members, theirs.members, 0);
                    assert(order(rule, mine.members[1], theirs.members[1]) == Order::Equal);
                    keys_that_tie_match_shape(rest, p[i].1, q[i].1, x[i], y[i]);
                }
            }
            _ => {
                assert(false);
            }
        }
        members_make_the_shape(left, right, 0);
    } else {
        assert(one_shape(left, right, 0)) by { reveal(one_shape); }
    }
}

// LAW: two keys that tie show their zeros in one shape, so no scalar of one is left without a partner.
pub(super) proof fn keys_that_tie_have_one_shape<'a>(rest: Rest<'a>, a: OrderKey<'a>, b: OrderKey<'a>, left: Zeros, right: Zeros)
    requires order(place_rule(rest), key_tree(a), key_tree(b)) == Order::Equal, shaped(a, left), shaped(b, right),
    ensures one_shape(left, right, 0), listed_from(left, 0).len() == listed_from(right, 0).len(),
{
    reveal(tied_rule);
    keys_that_tie_match_shape(rest, a, b, left, right);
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
            proof! {
                reveal(listed_from);
                assert(out@ =~= old(out)@ + seq![*negative]);
            }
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
            reveal(listed_from);
            let (first, rest) = (listed_from(members@[at as int], 0), listed_from(*zeros, at + 1));
            assert(before + (first + rest) =~= (before + first) + rest);
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(listed_from);
        assert(out@ + Seq::<bool>::empty() =~= out@);
    }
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
