//! How a stored decimal coefficient fills 32 bytes, and which bound its precision sets.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The byte before the first digit of a number in two's complement.
pub open spec fn sign_byte(held: Seq<u8>, start: int) -> u8 {
    if 0 <= start < held.len() && held[start] >= 128 { 255 } else { 0 }
}

/// The byte at `at` once the number that starts at `start` fills every byte before it.
pub open spec fn filled(held: Seq<u8>, start: int, at: int) -> u8 {
    if at < start { sign_byte(held, start) } else { held[at] }
}
}

/// What the coefficients of a precision lie within.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Bound {
    /// No digit: a bound of zero, which no coefficient lies within.
    Zero,
    /// Ten to this power.
    PowerOfTen(u32),
    /// 256 bits hold no larger power of ten, so every coefficient fits.
    Unbounded,
}

/// Compare the coefficient with the lower and upper limits in that order.
/// Both limits are exclusive, even when they coincide at zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match sides {
        None => true,
        Some((lower, upper)) => lower == Ordering::Greater && upper == Ordering::Less,
    },
))]
pub(super) fn inside_bounds(sides: Option<(Ordering, Ordering)>) -> bool {
    match sides {
        None => true,
        Some((lower, upper)) => matches!(lower, Ordering::Greater) && matches!(upper, Ordering::Less),
    }
}

/// The whole bytes of a coefficient of `bits` bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out * 8 <= bits, bits < out * 8 + 8,
))]
pub(super) fn whole_bytes(bits: u16) -> usize {
    (bits / 8) as usize
}

/// Where a coefficient of `width` bytes starts in the 32 that hold it at their end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= 32,
        width <= 32 ==> out + width == 32,
        width > 32 ==> out == 0,
))]
pub(super) fn start_of(width: usize) -> usize {
    if width <= 32 { 32 - width } else { 0 }
}

/// Whether the coefficient that starts at `start` is below zero. One without a digit is not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start < 32 && held@[start as int] >= 128),
))]
pub(super) fn is_negative(held: &[u8; 32], start: usize) -> bool {
    start < 32 && held[start] >= 128
}

/// The coefficient of the last `width` bytes as a number of 32 bytes: its sign goes on through every byte before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        width <= 32 ==> forall|i: int| 0 <= i < 32 ==> #[trigger] out@[i] == filled(held@, 32 - width, i),
        width > 32 ==> forall|i: int| 0 <= i < 32 ==> #[trigger] out@[i] == held@[i],
))]
pub(super) fn sign_extended(held: [u8; 32], width: usize) -> [u8; 32] {
    let start = start_of(width);
    let sign: u8 = if is_negative(&held, start) { 255 } else { 0 };
    let mut out = held;
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= start, start <= 32,
            forall|i: int| 0 <= i < 32 ==> #[trigger] out@[i] == if i < at { sign } else { held@[i] },
        decreases start - at,
    ))]
    while at < start {
        out[at] = sign;
        at += 1;
    }
    out
}

/// Only a physical Arrow decimal width may pick the suffix whose sign is extended.
/// Check the bit count before converting it to whole bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (bits == 32 || bits == 64 || bits == 128 || bits == 256),
    out matches Some(extended) ==> forall|i: int| 0 <= i < 32 ==>
        #[trigger] extended@[i] == filled(held@, 32 - bits as int / 8, i),
))]
pub(super) fn projected_coefficient(held: [u8; 32], bits: u16) -> Option<[u8; 32]> {
    if !crate::values_step::decimal_bit_width_valid(bits) { return None; }
    let width = whole_bytes(bits);
    Some(sign_extended(held, width))
}

/// The bound that `precision` digits set. 76 digits are the most whose power of ten 256 bits hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Bound::Zero => precision <= 0,
        Bound::PowerOfTen(digits) => 1 <= precision <= 76 && digits as int == precision as int,
        Bound::Unbounded => precision > 76,
    },
))]
pub(super) fn bound_of(precision: i32) -> Bound {
    if precision <= 0 {
        Bound::Zero
    } else if precision <= 76 {
        Bound::PowerOfTen(precision as u32)
    } else {
        Bound::Unbounded
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_coefficient_keeps_its_sign_in_every_width() {
        for bits in [32, 64, 128, 256] {
            let width = whole_bytes(bits);
            let mut held = [7; 32];
            held[32 - width..].fill(0);
            held[31] = 5;
            let mut told = [0; 32];
            told[31] = 5;
            assert_eq!(sign_extended(held, width), told);
            held[32 - width..].fill(0xff);
            assert_eq!(sign_extended(held, width), [0xff; 32]);
        }
        assert_eq!(sign_extended([0xff; 32], 0), [0; 32]);
    }

    #[test]
    fn only_the_first_stored_byte_sets_the_sign_of_the_padding() {
        for bits in [32, 64, 128, 256] {
            let first = 32 - usize::from(bits / 8);
            for (sign, fill) in [(0x7f, 0), (0x80, 0xff)] {
                let mut bytes = [0x55; 32];
                bytes[first] = sign;
                let extended = projected_coefficient(bytes, bits).unwrap();
                assert!(extended[..first].iter().all(|byte| *byte == fill));
                assert_eq!(&extended[first..], &bytes[first..]);
            }
        }
        for bits in [0, 31, 33, 40, 255, 257, u16::MAX] {
            assert!(projected_coefficient([0; 32], bits).is_none());
        }
    }

    #[test]
    fn a_precision_past_76_digits_bounds_nothing() {
        assert_eq!([i32::MIN, -1, 0].map(bound_of), [Bound::Zero; 3]);
        assert_eq!([1, 76].map(bound_of), [Bound::PowerOfTen(1), Bound::PowerOfTen(76)]);
        assert_eq!([77, i32::MAX].map(bound_of), [Bound::Unbounded; 2]);
    }
}
