//! What a page of the databases with a fire counts, and where the next one goes on.
//!
//! `verification/verus/w34_c09_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many names were no database's, after `more` in the next listing. A walk that long tells the largest count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        before + more <= u64::MAX ==> out == before + more,
        before + more > u64::MAX ==> out == u64::MAX,
))]
pub(super) fn passed_names(before: u64, more: u64) -> u64 {
    if more <= u64::MAX - before { before + more } else { u64::MAX }
}

/// Where the next page goes on: behind `past` if this page ends there, and nowhere while it goes on itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> ends, out matches Some(at) ==> at == past,
))]
pub(super) fn resume_after<P>(ends: bool, past: P) -> Option<P> {
    if ends { Some(past) } else { None }
}
