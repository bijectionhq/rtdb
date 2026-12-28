//! Which symbols write a DE-9IM pattern, and which dimensions of an intersection each one takes.
//!
//! `verification/verus/ground_shapes` mounts this file and `rust/crates/geometry` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// `*`, a `T` or `F` of either case, or a dimension.
pub(crate) open spec fn writes(symbol: u8) -> bool {
    symbol == 42 || symbol == 84 || symbol == 116 || symbol == 70 || symbol == 102 || 48 <= symbol <= 50
}
}

/// Whether a byte is a symbol of a pattern.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> writes(symbol)))]
pub(crate) fn is_symbol(symbol: u8) -> bool {
    matches!(symbol, b'*' | b'T' | b't' | b'F' | b'f' | b'0' | b'1' | b'2')
}

/// Whether a symbol takes what a matrix holds: `F` for no intersection, or the dimension of one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires writes(symbol),
    ensures out <==> {
        ||| symbol == 42
        ||| (symbol == 84 || symbol == 116) && held != 70
        ||| (symbol == 70 || symbol == 102) && held == 70
        ||| 48 <= symbol <= 50 && held == symbol
    },
))]
pub(crate) fn takes(symbol: u8, held: u8) -> bool {
    match symbol {
        b'*' => true,
        b'T' | b't' => held != b'F',
        b'F' | b'f' => held == b'F',
        digit => held == digit,
    }
}
