//! What a caller of the coefficient steps relies on across two calls.

use crate::coefficient_step::{added, held, limbs_of, narrowed, opposite, widened};
use crate::limbs::{low_is_below_its_place, place};
use crate::state::{same, same_sum, same_through, wraps};
use vstd::prelude::*;

verus! {

/// COEFFICIENT-BYTES-1: every integer of 128 bits is read back from its 32 bytes.
pub fn a_widened_integer_is_read_back(value: i128) -> (out: Option<i128>)
    ensures out == Some(value),
{
    let bytes = widened(value);
    let out = narrowed(bytes);
    proof {
        assert((((((value as u128) >> 64u128) as u64) as u128) << 64u128 | (value as u64) as u128) as i128 == value)
            by (bit_vector);
    }
    out
}

/// COEFFICIENT-BYTES-2: a coefficient and its opposite add up to zero, also where the opposite wraps.
pub fn opposites_cancel(bytes: [u8; 32]) -> (out: [u8; 32])
    ensures held(out@) == 0,
{
    let turned = opposite(bytes);
    let out = added(bytes, turned);
    proof {
        let (size, number) = (place(4), held(bytes@));
        assert(wraps(number, number, size, 0));
        same_sum(number, number, held(turned@), -number, size);
        same_through(held(out@), number + held(turned@), number + -number, size);
        let turns = choose|turns: int| #[trigger] wraps(held(out@), number + -number, size, turns);
        low_is_below_its_place(limbs_of(out@), 4);
        let left = held(out@);
        assert(turns == 0) by (nonlinear_arith) requires left == turns * size, 0 <= left < size;
    }
    out
}

}
