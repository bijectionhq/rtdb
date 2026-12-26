//! The bytes that a name may hold, and how the id of a zone is divided.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// `a` to `z`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (97 <= byte && byte <= 122),
))]
pub(super) fn is_lower(byte: u8) -> bool {
    matches!(byte, b'a'..=b'z')
}

/// `0` to `9`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (48 <= byte && byte <= 57),
))]
pub(super) fn is_digit(byte: u8) -> bool {
    matches!(byte, b'0'..=b'9')
}

/// A digit of a lowercase hexadecimal number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((48 <= byte && byte <= 57) || (97 <= byte && byte <= 102)),
))]
pub(super) fn is_hex(byte: u8) -> bool {
    matches!(byte, b'0'..=b'9' | b'a'..=b'f')
}

/// An ASCII letter, a digit, `-`, `_` or `.`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((97 <= byte && byte <= 122) || (48 <= byte && byte <= 57) || (65 <= byte && byte <= 90)
        || byte == 45 || byte == 95 || byte == 46),
))]
pub(super) fn is_root_byte(byte: u8) -> bool {
    matches!(byte, b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'.')
}

/// Whether an id of `length` bytes has letters up to `number`, digits up to `dash`, and more than the zone mark after them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires dash <= length,
    ensures out == (length <= 63 && 0 < number && number < dash && dash + 3 < length),
))]
pub(super) fn zone_spans(length: usize, number: usize, dash: usize) -> bool {
    length <= 63 && 0 < number && number < dash && length - dash > 3
}

/// Whether `-az` stands at `dash`.
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires dash + 2 < id@.len(),
    ensures out == (id@[dash as int] == 45 && id@[dash + 1] == 97 && id@[dash + 2] == 122),
))]
pub(super) fn zone_mark(id: &[u8], dash: usize) -> bool {
    id[dash] == b'-' && id[dash + 1] == b'a' && id[dash + 2] == b'z'
}

/// Whether a number names a node. Zero is the nil UUID.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (id == 0),
))]
pub(super) fn names_node(id: u128) -> bool {
    id != 0
}
