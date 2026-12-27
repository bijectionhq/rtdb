//! What a page over an ordered index charges and asks for, and when it stops reading.
//!
//! `verification/verus/w32_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A sum that stops at the greatest size.
pub(super) open spec fn capped(sum: int) -> int {
    if sum <= usize::MAX { sum } else { usize::MAX as int }
}

}

/// The bytes that one range of a page holds: its two keys and its own `fixed` size.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(from + to + fixed)))]
pub(super) fn range_bytes(from: usize, to: usize, fixed: usize) -> usize {
    if to > usize::MAX - from || fixed > usize::MAX - from - to {
        usize::MAX
    } else {
        from + to + fixed
    }
}

/// How many rows a page of `limit` asks for. The one more tells whether another page follows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(limit + 1)))]
pub(super) fn with_lookahead(limit: usize) -> usize {
    if limit < usize::MAX { limit + 1 } else { limit }
}

/// Whether a page reads no further range: it found the row behind its last one, or did all the work that it may.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!lookahead && !capped_work)))]
pub(super) fn ends_page(lookahead: bool, capped_work: bool) -> bool {
    lookahead || capped_work
}
