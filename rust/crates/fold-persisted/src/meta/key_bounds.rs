//! Whether a key lies in the range of a counted index. A row on the wrong side of a bound changes the count that a decision takes.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use rtdb_value::lex;
use rtdb_value::lex_native;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The lower bound is in the range and the upper one is not. A missing bound limits nothing, and an empty upper one leaves no key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (lower matches Some(low) ==> !lex::before(key@, low@)) && (upper matches Some(high) ==> lex::before(key@, high@)),
))]
pub(super) fn lies_between(key: &[u8], lower: Option<&[u8]>, upper: Option<&[u8]>) -> bool {
    if let Some(low) = lower {
        if matches!(lex_native::compare(key, low), Ordering::Less) { return false; }
    }
    match upper {
        Some(high) => matches!(lex_native::compare(key, high), Ordering::Less),
        None => true,
    }
}
