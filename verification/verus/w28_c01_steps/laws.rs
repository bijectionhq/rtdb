//! What the archived births, the held units and the zeros of a value promise beyond their single steps.

use crate::evidence_step::{admitted, answer, opened, seen};
use crate::extremum::zeros_order;
use crate::held_form::tagged;
use crate::truth::Order;
use crate::zeros::{Zeros, listed_from, one_shape, width};
use vstd::prelude::*;

verus! {

/// A birth reads as none only where the archive holds none or its lineage is not admitted. A failed proof is told.
pub(crate) fn a_failed_proof_never_reads_as_no_birth<T, E>(found: Option<T>, admits: bool, verdict: Result<(), E>) -> (out: Result<Option<T>, E>)
    ensures
        out matches Ok(None) ==> found is None || !admits,
        out matches Ok(Some(birth)) ==> found == Some(birth) && admits && verdict is Ok,
{
    match admitted(found, admits) {
        None => Ok(None),
        Some(birth) => opened(birth, verdict),
    }
}

/// A birth of a foreign lineage is not seen, and an answer stands only where the proof held.
proof fn a_foreign_birth_stays_unseen<T, E>(birth: T, verdict: Result<(), E>)
    ensures
        seen(Some(birth), false) is None,
        answer(birth, verdict) is Ok <==> verdict is Ok,
{
}

/// A unit has the held form under one tag at most, so no two formats can claim it.
proof fn a_held_unit_has_one_tag(one: Seq<u8>, other: Seq<u8>, unit: Seq<u8>)
    requires tagged(one, unit), tagged(other, unit),
    ensures one == other,
{
}

/// Whichever of two values is asked about first, they have one shape or they have not.
proof fn one_shape_reads_the_same_from_either_side(a: Zeros, b: Zeros, at: int)
    requires one_shape(a, b, at),
    ensures one_shape(b, a, at),
    decreases a, width(a) - at,
{
    if let (Zeros::Members(x), Zeros::Members(y)) = (a, b) {
        if 0 <= at < x.len() {
            one_shape_reads_the_same_from_either_side(x[at], y[at], 0);
            one_shape_reads_the_same_from_either_side(a, b, at + 1);
        }
    }
}

/// Of two numbers that tie, the negative zero comes first.
proof fn a_negative_zero_is_below_the_other()
    ensures
        zeros_order(Order::Equal, listed_from(Zeros::Scalar(true), 0), listed_from(Zeros::Scalar(false), 0)) == Order::Less,
{
    reveal_with_fuel(zeros_order, 2);
    assert(seq![true].skip(1).len() == 0);
}

}
