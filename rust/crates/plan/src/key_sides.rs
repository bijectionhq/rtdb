//! Which equality of a join's condition is a key, and which operand is the key of which side.
//!
//! A join computes the key of a row once and finds its partners by it, where the condition speaks of pairs. The two agree if
//! each operand has one value for a row, whatever row it is paired with. [`side_of`] gives an operand to a side only then,
//! and `the_keys_are_the_equality` says that the pairs whose keys are equal are those that the equality holds. The keys then
//! give the join by each way to match them (Verus area `join_runs`, laws JOIN-RUNS-1 and JOIN-RUNS-2). Verus area `key_sides`
//! checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub enum Side { Left, Right }

/// What an operand of an equality reads.
#[derive(Clone, Copy)]
pub struct Operand {
    /// It can have another value each time it is asked.
    pub volatile: bool,
    /// It reads some column.
    pub reads: bool,
    /// Each column that it reads is one of the left side.
    pub of_left: bool,
    pub of_right: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// An operand by its value for a left and a right row.
pub type Value<L, R, K> = spec_fn(L, R) -> K;

/// The value is that of the left row alone.
pub open spec fn is_of_left<L, R, K>(value: Value<L, R, K>) -> bool {
    forall|l: L, r: R, other: R| #[trigger] value(l, r) == #[trigger] value(l, other)
}

pub open spec fn is_of_right<L, R, K>(value: Value<L, R, K>) -> bool {
    forall|l: L, r: R, other: L| #[trigger] value(l, r) == #[trigger] value(other, r)
}

/// `operand` tells the truth about `value`.
pub open spec fn describes<L, R, K>(operand: Operand, value: Value<L, R, K>) -> bool {
    !operand.volatile ==> (operand.of_left ==> is_of_left(value)) && (operand.of_right ==> is_of_right(value))
}

pub open spec fn stands_on<L, R, K>(side: Side, value: Value<L, R, K>) -> bool {
    match side {
        Side::Left => is_of_left(value),
        Side::Right => is_of_right(value),
    }
}

/// The key of a left row computed beside any right row `some`, and that of a right row beside any left row `one`, are equal
/// exactly for the pairs whose operands are.
pub proof fn the_keys_are_the_equality<L, R, K>(first: Value<L, R, K>, second: Value<L, R, K>, l: L, r: R, one: L, some: R)
    requires
        is_of_left(first),
        is_of_right(second),
    ensures
        (first(l, some) == second(one, r)) == (first(l, r) == second(l, r)),
{
}

} // verus!

/// The side whose rows each have one value of the operand. A constant has none: it finds no partner.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (if operand.volatile || !operand.reads { None } else if operand.of_left { Some(Side::Left) }
            else if operand.of_right { Some(Side::Right) } else { None }),
        forall|value: Value<int, int, int>| #[trigger] describes(operand, value) && out is Some ==> stands_on(out->0, value),
))]
pub fn side_of(operand: Operand) -> Option<Side> {
    if operand.volatile || !operand.reads {
        None
    } else if operand.of_left {
        Some(Side::Left)
    } else if operand.of_right {
        Some(Side::Right)
    } else {
        None
    }
}

/// The side of the first operand where the equality is a key: the second one is then of the other side.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match (first, second) {
        (Some(Side::Left), Some(Side::Right)) => Some(Side::Left),
        (Some(Side::Right), Some(Side::Left)) => Some(Side::Right),
        _ => None::<Side>,
    }),
))]
pub fn key_side(first: Option<Side>, second: Option<Side>) -> Option<Side> {
    match (first, second) {
        (Some(Side::Left), Some(Side::Right)) => Some(Side::Left),
        (Some(Side::Right), Some(Side::Left)) => Some(Side::Right),
        _ => None,
    }
}
