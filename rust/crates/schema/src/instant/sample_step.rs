//! When a stored sample holds.
//!
//! `verification/verus/w17_c09_steps` mounts this file and `rust/crates/schema` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// `at` lies in `[from, to)`, which goes on for good without a `to`.
pub open spec fn spans(from: i64, to: Option<i64>, at: i64) -> bool { from <= at && (to matches Some(end) ==> at < end) }
}

/// The end of a sample at `at`: it holds at that instant and at no other. The last instant has no exclusive end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(end) ==> end == at + 1,
        out is None <==> at == i64::MAX,
        forall|other: i64| #[trigger] spans(at, out, other) == (other == at),
))]
pub fn sample_end(at: i64) -> Option<i64> {
    if at < i64::MAX { Some(at + 1) } else { None }
}
