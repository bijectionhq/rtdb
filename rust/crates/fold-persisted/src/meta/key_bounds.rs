//! Whether a key lies in the range of a counted index. A row on the wrong side of a bound changes the count that a decision takes.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use rtdb_value::lex;
use rtdb_value::lex_native;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The first `width` bytes of a key, or all of it without a width. None where the key is shorter.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    width is None ==> (out matches Some(part) && part@ == key@),
    width matches Some(width) ==> match out { Some(part) => part@ == key@.take(width as int), None => key@.len() < width },
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves the range in bounds.")]
pub(crate) fn group_part(key: &[u8], width: Option<u32>) -> Option<&[u8]> {
    match width {
        None => Some(key),
        Some(width) => if key.len() < width as usize { None } else {
            let part = &key[0..width as usize];
            #[cfg(verus_keep_ghost)]
            proof! { assert(part@ =~= key@.take(width as int)); }
            Some(part)
        },
    }
}

/// The lower bound is in the range and the upper one is not. A missing bound limits nothing, and an empty upper one leaves no key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (lower matches Some(low) ==> !lex::before(key@, low@)) && (upper matches Some(high) ==> lex::before(key@, high@)),
))]
pub(crate) fn lies_between(key: &[u8], lower: Option<&[u8]>, upper: Option<&[u8]>) -> bool {
    if let Some(low) = lower {
        if matches!(lex_native::compare(key, low), Ordering::Less) { return false; }
    }
    match upper {
        Some(high) => matches!(lex_native::compare(key, high), Ordering::Less),
        None => true,
    }
}
