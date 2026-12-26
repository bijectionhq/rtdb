//! Which bytes the name of a row deadline may hold.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn digit(byte: u8) -> bool { 0x30 <= byte <= 0x39 }

pub open spec fn letter(byte: u8) -> bool { 0x41 <= byte <= 0x5a || 0x61 <= byte <= 0x7a }

pub open spec fn mark(byte: u8) -> bool { byte == 0x2d || byte == 0x5f }

/// An ASCII letter or digit, `-` or `_`.
pub open spec fn role_byte(byte: u8) -> bool { digit(byte) || letter(byte) || mark(byte) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == digit(byte)))]
fn is_digit(byte: u8) -> bool {
    matches!(byte, b'0'..=b'9')
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == letter(byte)))]
fn is_letter(byte: u8) -> bool {
    matches!(byte, b'A'..=b'Z' | b'a'..=b'z')
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == mark(byte)))]
fn is_mark(byte: u8) -> bool {
    matches!(byte, b'-' | b'_')
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == role_byte(byte)))]
pub(super) fn is_role_byte(byte: u8) -> bool {
    is_letter(byte) || is_digit(byte) || is_mark(byte)
}
