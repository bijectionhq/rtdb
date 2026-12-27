//! The process signer allows at most four draws from its entropy source.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn draw_after(rejected: u8) -> Option<u8> {
    if rejected < 4 { Some((rejected + 1) as u8) } else { None }
}

}

/// The next draw is numbered from one, so another rejection gives the next count directly.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rejected <= 4,
    ensures
        out == draw_after(rejected),
        out matches Some(n) ==> rejected < n <= 4,
))]
pub(super) fn next_draw(rejected: u8) -> Option<u8> {
    if rejected >= 4 { None } else { Some(rejected + 1) }
}
