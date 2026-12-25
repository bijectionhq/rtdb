//! Which scalars of a value are a negative zero, in the order in which its key reads them.
//!
//! MIN, MAX, LEAST and GREATEST put -0.0 below 0.0 where two values tie otherwise (`extremum::by_zeros`). A value shows its
//! zeros as [`Zeros`], a tree of the shape of its key, and [`by_zeros`] compares two of them scalar by scalar. Two values
//! that tie have one shape, so no scalar of one is left without a partner (`one_shape_has_one_length`).

#![allow(unexpected_cfgs)]

use crate::{extremum, truth::Order};
#[cfg(verus_keep_ghost)]
use crate::extremum::zeros_order;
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
        proof! { assert(decreases_to!(*zeros => members@[at as int])); }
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
