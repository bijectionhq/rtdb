//! The text of the bytes that a kept vote holds.
//!
//! `verification/verus/w21_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The ASCII code of a digit: `0` to `9`, then `a` to `f`.
pub open spec fn digit(value: int) -> int {
    if value < 10 { 48 + value } else { 87 + value }
}

}

/// The hexadecimal digit of a number below 16.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires value < 16,
    ensures out == digit(value as int),
))]
fn hex_digit(value: u8) -> u8 {
    if value > 9 { 87 + value } else { 48 + value }
}

/// The two hexadecimal digits of a byte, the high one first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == digit(byte as int / 16),
        out.1 == digit(byte as int % 16),
))]
pub(crate) fn hex_pair(byte: u8) -> (u8, u8) {
    (hex_digit(byte / 16), hex_digit(byte % 16))
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn each_byte_has_the_digits_that_the_formatter_writes() {
        for byte in 0..=u8::MAX {
            let (high, low) = hex_pair(byte);
            assert_eq!([high, low].map(char::from).iter().collect::<String>(), format!("{byte:02x}"));
        }
    }
}
