//! Which bytes the name of a feature has.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::manual_range_contains, reason = "Verus reads the two comparisons.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A lower case letter, a digit, a dot or a hyphen.
pub open spec fn lawful(byte: u8) -> bool {
    (97 <= byte && byte <= 122) || (48 <= byte && byte <= 57) || byte == 46 || byte == 45
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> lawful(byte)))]
pub(crate) fn is_name_byte(byte: u8) -> bool {
    (byte >= 97 && byte <= 122) || (byte >= 48 && byte <= 57) || byte == 46 || byte == 45
}

/// Whether a set of `count` names has a header. An empty set has none, never an empty one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count > 0))]
pub(crate) fn has_header(count: usize) -> bool {
    count != 0
}
