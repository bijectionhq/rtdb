//! `left op right` over two whole numbers, exact in 128 bits.
//!
//! One rule for every reader: the caller gives the result the type that its own plan names and refuses what that type does
//! not hold. A result past 128 bits is refused and never wraps. `verification/verus/operator_row` mounts this file.

#![allow(unexpected_cfgs)]

use crate::division::{Refusal, quotient, remainder};

#[cfg(verus_keep_ghost)]
use crate::division::{quotient_of, remainder_of, size};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The five operators of arithmetic.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Arithmetic { Add, Subtract, Multiply, Divide, Remainder }

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn whole_result(op: Arithmetic, left: int, right: int) -> int {
    match op {
        Arithmetic::Add => left + right,
        Arithmetic::Subtract => left - right,
        Arithmetic::Multiply => left * right,
        Arithmetic::Divide => quotient_of(left, right),
        Arithmetic::Remainder => remainder_of(left, right),
    }
}

} // verus!

/// The exact result. A quotient truncates toward zero, and a remainder has the sign of the dividend.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(value) ==> value == whole_result(op, left as int, right as int),
    out matches Err(Refusal::ByZero) ==> (op is Divide || op is Remainder) && right == 0,
    out matches Err(Refusal::Overflow) ==> {
        let exact = whole_result(op, left as int, right as int);
        exact < i128::MIN || exact > i128::MAX
    },
))]
pub fn whole(op: Arithmetic, left: i128, right: i128) -> Result<i128, Refusal> {
    let computed = match op {
        Arithmetic::Add => left.checked_add(right),
        Arithmetic::Subtract => left.checked_sub(right),
        Arithmetic::Multiply => left.checked_mul(right),
        Arithmetic::Divide => match quotient(left, right) {
            Ok(whole) => Some(whole),
            Err(Refusal::ByZero) => return Err(Refusal::ByZero),
            Err(Refusal::Overflow) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(size(left as int) == 0x8000_0000_0000_0000_0000_0000_0000_0000 && size(right as int) == 1);
                    assert(quotient_of(left as int, right as int) == 0x8000_0000_0000_0000_0000_0000_0000_0000);
                };
                None
            }
        },
        Arithmetic::Remainder => match remainder(left, right) {
            Ok(rest) => Some(rest),
            Err(_) => return Err(Refusal::ByZero),
        },
    };
    match computed {
        Some(value) => Ok(value),
        None => Err(Refusal::Overflow),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn whole_numbers_are_exact_and_a_result_past_128_bits_is_refused() {
        use Arithmetic::{Add, Divide, Multiply, Remainder, Subtract};
        for (op, gives) in [(Add, -5), (Subtract, -9), (Multiply, -14), (Divide, -3), (Remainder, -1)] {
            assert_eq!(whole(op, -7, 2), Ok(gives), "{op:?}");
        }
        for (op, left, right) in [(Add, i128::MAX, 1), (Subtract, i128::MIN, 1), (Multiply, i128::MAX, 2), (Divide, i128::MIN, -1)] {
            assert_eq!(whole(op, left, right), Err(Refusal::Overflow), "{op:?}");
        }
        assert_eq!(whole(Remainder, i128::MIN, -1), Ok(0));
        for op in [Divide, Remainder] { assert_eq!(whole(op, 1, 0), Err(Refusal::ByZero)); }
    }

    /// Every operator over two integers of 64 bits stays within 128 bits, so a caller narrows once.
    #[test]
    fn no_operator_over_64_bits_overflows_here() {
        for left in [i64::MIN, -1, 1, i64::MAX] {
            for right in [i64::MIN, -1, 1, i64::MAX] {
                for op in [Arithmetic::Add, Arithmetic::Subtract, Arithmetic::Multiply, Arithmetic::Divide, Arithmetic::Remainder] {
                    assert!(whole(op, left.into(), right.into()).is_ok(), "{left} {op:?} {right}");
                }
            }
        }
    }
}
