//! SQL integer division and remainder.
//!
//! `a / b` truncates toward zero: the quotient `q` leaves a remainder `a - b * q` that has the dividend's sign (or is
//! zero) and is smaller than the divisor in size (`truncates`, which fixes `q`: Lean `Arithmetic.truncates_unique`).
//! `a % b` is that remainder, so `a = b * (a / b) + a % b` and `-7 / 2 = -3`, `-7 % 2 = -1`, `7 % -2 = 1`. Division
//! or remainder by zero is refused (`Refusal::ByZero`). The one quotient outside the signed range of its operands is
//! `MIN / -1`: here `i128::MIN / -1` is refused as overflow, and a BIGINT or INTEGER result narrows the quotient once,
//! which refuses `MIN / -1` of that width and nothing else (Lean `Arithmetic.quotient_within`,
//! `Controls.min_by_minus_one`). `MIN % -1` is `0`.
//!
//! Both decisions divide the sizes of the operands as unsigned numbers and give the result its sign
//! (`quotient_of`, `remainder_of`); Verus area `division` proves them against those specs and against `truncates`,
//! and link area `division` proves `truncates` equal to Lean `RTDB.Query.Arithmetic.truncates`, where
//! `quotient_truncates` shows the Lean quotient is the one that truncates.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use vstd::arithmetic::div_mod::{lemma_div_pos_is_pos, lemma_fundamental_div_mod, lemma_mod_pos_bound};

/// Why a division answers no number.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Refusal {
    /// The divisor is zero.
    ByZero,
    /// The quotient lies outside the range of the operands (`MIN / -1`).
    Overflow,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The size of an integer.
pub open spec fn size(x: int) -> int {
    if x < 0 { -x } else { x }
}

/// `quotient` truncates `dividend / divisor`: the remainder it leaves has the dividend's sign, or is zero, and is
/// smaller than the divisor in size. Lean `RTDB.Query.Arithmetic.truncates` (link area `division`).
// lean-link: division = RTDB.Query.Arithmetic.truncates
pub open spec fn truncates(dividend: int, divisor: int, quotient: int) -> bool {
    divisor != 0
        && (0 <= dividend ==> 0 <= dividend - divisor * quotient)
        && (dividend < 0 ==> dividend - divisor * quotient <= 0)
        && (0 < divisor ==> -divisor < dividend - divisor * quotient && dividend - divisor * quotient < divisor)
        && (divisor < 0 ==> divisor < dividend - divisor * quotient && dividend - divisor * quotient < -divisor)
}

/// The quotient truncated toward zero: the quotient of the sizes, negative when the signs differ.
pub open spec fn quotient_of(dividend: int, divisor: int) -> int {
    if (dividend < 0) == (divisor < 0) {
        size(dividend) / size(divisor)
    } else {
        -(size(dividend) / size(divisor))
    }
}

/// The remainder of the truncated quotient.
pub open spec fn remainder_of(dividend: int, divisor: int) -> int {
    dividend - divisor * quotient_of(dividend, divisor)
}

/// The quotient of the sizes truncates, and it is at most the dividend's size.
pub proof fn sizes_truncate(dividend: int, divisor: int)
    requires
        divisor != 0,
    ensures
        truncates(dividend, divisor, quotient_of(dividend, divisor)),
        size(dividend) / size(divisor) <= size(dividend),
        0 <= size(dividend) % size(divisor) <= size(dividend),
        size(dividend) % size(divisor) < size(divisor),
        remainder_of(dividend, divisor) == if dividend < 0 {
            -(size(dividend) % size(divisor))
        } else {
            size(dividend) % size(divisor)
        },
{
    let (a, b) = (size(dividend), size(divisor));
    lemma_fundamental_div_mod(a, b);
    lemma_mod_pos_bound(a, b);
    lemma_div_pos_is_pos(a, b);
    let (q, r) = (a / b, a % b);
    assert(q <= a && r <= a) by (nonlinear_arith)
        requires
            a == b * q + r,
            b >= 1,
            q >= 0,
            r >= 0,
    ;
    let quotient = quotient_of(dividend, divisor);
    let rest = dividend - divisor * quotient;
    if dividend < 0 {
        if divisor < 0 {
            assert(rest == -r) by (nonlinear_arith)
                requires
                    dividend == -a,
                    divisor == -b,
                    quotient == q,
                    a == b * q + r,
                    rest == dividend - divisor * quotient,
            ;
        } else {
            assert(rest == -r) by (nonlinear_arith)
                requires
                    dividend == -a,
                    divisor == b,
                    quotient == -q,
                    a == b * q + r,
                    rest == dividend - divisor * quotient,
            ;
        }
    } else {
        if divisor < 0 {
            assert(rest == r) by (nonlinear_arith)
                requires
                    dividend == a,
                    divisor == -b,
                    quotient == -q,
                    a == b * q + r,
                    rest == dividend - divisor * quotient,
            ;
        } else {
            assert(rest == r) by (nonlinear_arith)
                requires
                    dividend == a,
                    divisor == b,
                    quotient == q,
                    a == b * q + r,
                    rest == dividend - divisor * quotient,
            ;
        }
    }
}

}

/// The size of an integer, as an unsigned number: `i128::MIN` has size `2^127`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == size(x as int),
))]
fn magnitude(x: i128) -> u128 {
    if x < 0 { (-(x + 1)) as u128 + 1 } else { x as u128 }
}

/// A size given the negative sign.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires size <= 170141183460469231731687303715884105728,
    ensures out as int == -(size as int),
))]
fn negated(size: u128) -> i128 {
    if size == 170141183460469231731687303715884105728 { i128::MIN } else { -(size as i128) }
}

/// SQL integer division: the quotient truncated toward zero. Refuses a zero divisor and `i128::MIN / -1`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out matches Err(Refusal::ByZero)) == (divisor == 0),
        out matches Err(Refusal::Overflow) ==> dividend == i128::MIN && divisor == -1,
        out matches Ok(quotient) ==> quotient as int == quotient_of(dividend as int, divisor as int)
            && truncates(dividend as int, divisor as int, quotient as int),
))]
pub fn quotient(dividend: i128, divisor: i128) -> Result<i128, Refusal> {
    if divisor == 0 {
        return Err(Refusal::ByZero);
    }
    let (sized, by) = (magnitude(dividend), magnitude(divisor));
    let whole = sized / by;
    #[cfg(verus_keep_ghost)]
    proof! { sizes_truncate(dividend as int, divisor as int); };
    if (dividend < 0) == (divisor < 0) {
        if whole > i128::MAX as u128 {
            // whole <= sized <= 2^127, so whole == sized == 2^127 and the divisor has size one.
            #[cfg(verus_keep_ghost)]
            proof! {
                let (a, b, q) = (sized as int, by as int, whole as int);
                lemma_fundamental_div_mod(a, b);
                lemma_mod_pos_bound(a, b);
                assert(b <= 1) by (nonlinear_arith)
                    requires
                        a == b * q + a % b,
                        a % b >= 0,
                        a <= q,
                        q > 0,
                ;
            };
            return Err(Refusal::Overflow);
        }
        Ok(whole as i128)
    } else {
        Ok(negated(whole))
    }
}

/// SQL integer remainder: what the truncated quotient leaves, with the dividend's sign. Refuses a zero divisor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out matches Err(Refusal::ByZero)) == (divisor == 0),
        !(out matches Err(Refusal::Overflow)),
        out matches Ok(rest) ==> rest as int == remainder_of(dividend as int, divisor as int)
            && truncates(dividend as int, divisor as int, quotient_of(dividend as int, divisor as int)),
))]
pub fn remainder(dividend: i128, divisor: i128) -> Result<i128, Refusal> {
    if divisor == 0 {
        return Err(Refusal::ByZero);
    }
    let rest = magnitude(dividend) % magnitude(divisor);
    #[cfg(verus_keep_ghost)]
    proof! { sizes_truncate(dividend as int, divisor as int); };
    Ok(if dividend < 0 { negated(rest) } else { rest as i128 })
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    /// Control: the floored rule (remainder with the divisor's sign) answers differently on every mixed sign.
    #[test]
    fn division_truncates_toward_zero() {
        assert_eq!(quotient(-7, 2), Ok(-3));
        assert_eq!(remainder(-7, 2), Ok(-1));
        assert_eq!(quotient(7, -2), Ok(-3));
        assert_eq!(remainder(7, -2), Ok(1));
        assert_eq!(quotient(-7, -2), Ok(3));
        assert_eq!(remainder(-7, -2), Ok(-1));
        assert_ne!(remainder(-7, 2), Ok((-7_i128).rem_euclid(2)));
        assert_ne!(quotient(-7, 2), Ok((-7_i128).div_euclid(2)));
    }

    #[test]
    fn zero_and_the_one_overflow_are_refused() {
        assert_eq!(quotient(5, 0), Err(Refusal::ByZero));
        assert_eq!(remainder(5, 0), Err(Refusal::ByZero));
        assert_eq!(quotient(i128::MIN, -1), Err(Refusal::Overflow));
        assert_eq!(remainder(i128::MIN, -1), Ok(0));
        assert_eq!(quotient(i128::MIN, 1), Ok(i128::MIN));
        assert_eq!(quotient(i128::from(i64::MIN), -1), Ok(1_i128 << 63));
    }

    #[test]
    fn division_agrees_with_rust_truncation() {
        let values = [i128::MIN, i128::MIN + 1, -9, -7, -2, -1, 0, 1, 2, 7, 9, i128::MAX];
        for a in values {
            for b in values {
                if b == 0 || (a == i128::MIN && b == -1) {
                    continue;
                }
                assert_eq!(quotient(a, b), Ok(a / b), "{a} / {b}");
                assert_eq!(remainder(a, b), Ok(a % b), "{a} % {b}");
            }
        }
    }
}
