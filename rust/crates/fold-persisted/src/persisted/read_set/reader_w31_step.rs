//! Which deleted rows a seek of keys leaves unnamed, and what the candidates of a count hold.
//!
//! `verification/verus/w31_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The first room for the candidates of a count, and that of each one.
pub open spec fn held_bytes(candidates: int) -> int { 4096 + candidates * 64 }

}

/// Whether a row that a delete took is left unnamed. A spent window names it, because the next window starts after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> deleted && !spent))]
pub(super) fn leaves_unnamed(deleted: bool, spent: bool) -> bool {
    deleted && !spent
}

/// The bytes that the candidates of a count hold, up to the greatest number.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    held_bytes(candidates as int) <= usize::MAX ==> out == held_bytes(candidates as int),
    held_bytes(candidates as int) > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn candidate_bytes(candidates: usize) -> usize {
    match candidates.checked_mul(64) {
        Some(bytes) => if bytes <= usize::MAX - 4096 { 4096 + bytes } else { usize::MAX },
        None => usize::MAX,
    }
}
