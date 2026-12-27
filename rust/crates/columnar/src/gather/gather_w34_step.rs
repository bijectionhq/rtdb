//! How many bytes of a lent span are visible.
//!
//! `verification/verus/w34_c06_steps` mounts this file and `rust/crates/columnar` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn joined(sum: int, slice: Option<usize>) -> Option<usize> {
    match slice {
        Some(bytes) => if sum + bytes <= usize::MAX { Some((sum + bytes) as usize) } else { None },
        None => None,
    }
}

}

/// The visible bytes with one more view. A view without a size leaves no sum, and neither does one past the last count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == joined(sum as int, slice)))]
pub(super) fn visible_after(sum: usize, slice: Option<usize>) -> Option<usize> {
    match slice {
        Some(bytes) => sum.checked_add(bytes),
        None => None,
    }
}

/// The visible bytes that the backing is held against. An unknown sum counts as nothing, so a large backing is compacted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    total matches Some(bytes) ==> out == bytes,
    total is None ==> out == 0,
))]
pub(super) fn known_visible(total: Option<usize>) -> usize {
    match total {
        Some(bytes) => bytes,
        None => 0,
    }
}
