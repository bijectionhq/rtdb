//! The fields of a float and the sign of the integer it is taken for.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::EDGE;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the sign bit is set, as it also is on negative zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bits >= 0x8000_0000_0000_0000))]
pub(super) fn is_negative(bits: u64) -> bool {
    bits >= 0x8000_0000_0000_0000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if bits >= 0x8000_0000_0000_0000 { bits - 0x8000_0000_0000_0000 } else { bits as int },
))]
pub(super) fn without_sign(bits: u64) -> u64 {
    if bits >= 0x8000_0000_0000_0000 { bits - 0x8000_0000_0000_0000 } else { bits }
}

/// The significand from its stored fraction. Every field but the lowest leaves out a leading bit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires fraction < 0x0010_0000_0000_0000,
    ensures out as int == if field == 0 { fraction as int } else { fraction + 0x0010_0000_0000_0000 },
))]
pub(super) fn with_hidden_bit(field: u64, fraction: u64) -> u64 {
    if field == 0 { fraction } else { fraction + 0x0010_0000_0000_0000 }
}

/// The power of two that the significand counts, from the least one on. The two lowest fields share it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if field == 0 { 0int } else { field - 1 },
))]
pub(super) fn place_of_field(field: u64) -> u64 {
    if field == 0 { 0 } else { field - 1 }
}

/// The integer of a size and a sign, or `None` from 2^127 on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is None) == (size >= EDGE),
        out matches Some(n) ==> n as int == if negative { -(size as int) } else { size as int },
))]
pub(super) fn signed_size(size: u128, negative: bool) -> Option<i128> {
    if size >= EDGE {
        None
    } else if negative {
        Some(-(size as i128))
    } else {
        Some(size as i128)
    }
}
