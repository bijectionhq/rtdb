//! What the bounds of a data page say of its rows, and what they take in memory.
//!
//! `verification/verus/w41_c02_steps` mounts this file and `rust/crates/format` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A size that no count of bytes can pass.
pub(super) open spec fn capped(bytes: int) -> int {
    if bytes <= usize::MAX { bytes } else { usize::MAX as int }
}

}

/// The one row of a page whose first and last row are the same. `one` says that they are.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    one ==> (bounds matches Some(ends) ==> out == Some(ends.0)),
    !one || bounds is None ==> out is None,
))]
pub(super) fn sole<T>(bounds: Option<(T, T)>, one: bool) -> Option<T> {
    match bounds {
        Some((first, _)) => if one { Some(first) } else { None },
        None => None,
    }
}

/// The bytes of a page's own fields with those of its two keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == capped(own + min + max)))]
pub(super) fn page_bytes(own: usize, min: usize, max: usize) -> usize {
    if min > usize::MAX - own {
        return usize::MAX;
    }
    let held = own + min;
    if max > usize::MAX - held { usize::MAX } else { held + max }
}
