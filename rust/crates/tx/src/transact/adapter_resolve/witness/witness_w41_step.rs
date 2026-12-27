//! Where the answer of an instant series is told to have changed.
//!
//! `verification/verus/w41_c09_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The version at which a selected series changed. The `first` edit that reaches the answer names it. Without one, an answer
/// that no longer `agrees` changed by time alone, and is told at the judged `head`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        first is Some ==> out == first,
        first is None ==> (out is None <==> agrees),
        first is None && out is Some ==> out == Some(head),
))]
pub(super) fn series_change(first: Option<u64>, agrees: bool, head: u64) -> Option<u64> {
    match first {
        Some(at) => Some(at),
        None => if agrees { None } else { Some(head) },
    }
}
