//! One step of an `Int64` column: a value is stored as its distance from the value before it.
//!
//! The distance of two `i64` can need 65 bits, so it is taken and written at 128. [`follow`] takes back what [`step`] wrote,
//! and refuses a distance that leads out of `i64`. `verification/verus/int_step` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_scalar::varint;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn followed(before: i64, code: u128) -> Option<i64> {
    let value = before + varint::decoded_signed_u128(code);
    if i64::MIN <= value <= i64::MAX { Some(value as i64) } else { None }
}

}

/// The stored distance from `before` to `value`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures followed(before, out) == Some(value)))]
pub fn step(before: i64, value: i64) -> u128 {
    varint::zigzag_u128(value as i128 - before as i128)
}

/// The value at the stored distance `code` from `before`. `None` where that is no `i64`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == followed(before, code)))]
pub fn follow(before: i64, code: u128) -> Option<i64> {
    let distance = varint::unzigzag_u128(code);
    let before = before as i128;
    if distance < i64::MIN as i128 - before || i64::MAX as i128 - before < distance { return None; }
    Some((before + distance) as i64)
}

#[cfg(test)]
mod tests {
    use super::{follow, step};

    #[test]
    fn every_distance_is_taken_back_and_none_leads_out_of_range() {
        let values = [i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX - 1, i64::MAX];
        for before in values {
            for value in values { assert_eq!(follow(before, step(before, value)), Some(value), "{before} {value}"); }
        }
        assert_eq!(follow(i64::MAX, step(0, 1)), None);
        assert_eq!(follow(i64::MIN, step(0, -1)), None);
        for before in values { assert_eq!((follow(before, u128::MAX), follow(before, u128::MAX - 1)), (None, None)); }
    }
}
