//! Whether a request deadline still admits work, whichever budget the work then draws on.
//!
//! `verification/verus/w22_c19_steps` mounts this file and `rust/crates/query` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// `before` says whether the clock stands before the deadline, and is None where the request has none.
pub open spec fn live(before: Option<bool>) -> bool { before != Some(false) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == live(before),
))]
pub(crate) fn deadline_live(before: Option<bool>) -> bool {
    match before { Some(early) => early, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Ok) == live(before),
))]
pub(crate) fn deadline_result(before: Option<bool>) -> Result<(), ()> {
    if deadline_live(before) { Ok(()) } else { Err(()) }
}
