//! How a number of 128 bits becomes digits, and which whole numbers one limb holds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The number that four digits write, the lowest first.
pub open spec fn written(first: u32, second: u32, third: u32, fourth: u32) -> int {
    first + 0x1_0000_0000 * (second + 0x1_0000_0000 * (third + 0x1_0000_0000 * fourth))
}

/// The number of `limbs` limbs without a leading zero, of which `lowest` is the lowest, if one limb holds it.
pub open spec fn in_one_limb(limbs: usize, lowest: Option<u64>) -> Option<u64> {
    if limbs > 1 { None } else { match lowest { Some(limb) => Some(limb), None => Some(0) } }
}

}

/// The lowest digit of a number, and the number without it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 as int == n as int % 0x1_0000_0000,
    out.1 as int == n as int / 0x1_0000_0000,
    out.0 + 0x1_0000_0000 * out.1 == n,
))]
pub(super) fn lowest_half(n: u128) -> (u32, u128) {
    ((n % 0x1_0000_0000) as u32, n / 0x1_0000_0000)
}

/// The four digits of a number, the lowest first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures written(out@[0], out@[1], out@[2], out@[3]) == n))]
pub(super) fn halves(n: u128) -> [u32; 4] {
    let (first, rest) = lowest_half(n);
    let (second, rest) = lowest_half(rest);
    let (third, rest) = lowest_half(rest);
    #[cfg(verus_keep_ghost)]
    proof! { assert(rest < 0x1_0000_0000); }
    [first, second, third, rest as u32]
}

/// The number that one limb holds, or nothing where it has more of them. Zero has no limb.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == in_one_limb(limbs, lowest)))]
pub(super) fn one_limb(limbs: usize, lowest: Option<u64>) -> Option<u64> {
    if limbs > 1 {
        return None;
    }
    match lowest {
        Some(limb) => Some(limb),
        None => Some(0),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use super::super::{Wide, of, quotient};

    #[test]
    fn a_number_of_128_bits_keeps_every_digit() {
        assert_eq!(halves(0x0000_0004_0000_0003_0000_0002_0000_0001), [1, 2, 3, 4]);
        for n in [0, 1, u128::from(u32::MAX), 1 << 32, u128::from(u64::MAX), 1 << 64, 1 << 96, u128::MAX - 1, u128::MAX] {
            assert_eq!(of(n), Wide::from(n));
        }
    }

    #[test]
    fn a_quotient_of_one_limb_is_told_and_a_larger_one_is_not() {
        assert_eq!(quotient(&of(0), &of(7)), 0);
        assert_eq!(quotient(&of(u128::MAX), &of(1 << 64)), u64::MAX);
        assert_eq!(one_limb(2, Some(0)), None);
    }
}
