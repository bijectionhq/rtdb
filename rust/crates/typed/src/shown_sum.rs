//! How an exact sum or mean is shown, by a fresh read and by a live query.
//!
//! Both keep the same state, which depends on the rows and not on their order (Verus area `exact_sum`). They differ where
//! the answer's type does not hold the sum. A fresh read then shows null for an integer, and the infinity or the NaN for a
//! double. A live query cannot show that as a change of a group, so it refuses and its reader waits. [`live`] asks
//! [`fresh`], so what a live query shows is what a fresh read shows. Verus area `shown_sum`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_value::float_bits::magnitude_of;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The exact answer before it is shown. A double is given by its bits.
#[derive(Clone, Copy)]
pub(crate) enum Exact {
    /// No row contributes.
    Empty,
    Integer(i128),
    Double(u64),
}

#[derive(Clone, Copy)]
pub(crate) enum Shown {
    Null,
    Integer(i64),
    Double(u64),
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the answer's type holds the sum.
pub(crate) open spec fn holds(sum: Exact) -> bool {
    match sum {
        Exact::Empty => true,
        Exact::Integer(total) => i64::MIN <= total && total <= i64::MAX,
        Exact::Double(bits) => magnitude_of(bits) < 9218868437227405312,
    }
}

pub(crate) open spec fn fresh_of(sum: Exact) -> Shown {
    match sum {
        Exact::Empty => Shown::Null,
        Exact::Integer(total) => if holds(sum) { Shown::Integer(total as i64) } else { Shown::Null },
        Exact::Double(bits) => Shown::Double(bits),
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == holds(sum)))]
fn held(sum: Exact) -> bool {
    match sum {
        Exact::Empty => true,
        Exact::Integer(total) => i64::MIN as i128 <= total && total <= i64::MAX as i128,
        Exact::Double(bits) => {
            let size = if bits >= 0x8000_0000_0000_0000 { bits - 0x8000_0000_0000_0000 } else { bits };
            size < 0x7ff0_0000_0000_0000
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fresh_of(sum)))]
pub(crate) fn fresh(sum: Exact) -> Shown {
    match sum {
        Exact::Empty => Shown::Null,
        Exact::Integer(total) => if held(sum) { Shown::Integer(total as i64) } else { Shown::Null },
        Exact::Double(bits) => Shown::Double(bits),
    }
}

/// What a live query shows, or nothing where it has to refuse.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> holds(sum),
        out is Some ==> out->0 == fresh_of(sum),
))]
pub(crate) fn live(sum: Exact) -> Option<Shown> { if held(sum) { Some(fresh(sum)) } else { None } }
