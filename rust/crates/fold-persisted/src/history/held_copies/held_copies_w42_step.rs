//! The last fully visible position before an open preparation of held copies.
//!
//! Mounted by `verification/verus/w42_a02_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn visible_through(head: u64, first: Option<u64>) -> int {
    match first {
        None => head as int,
        Some(at) => at as int - 1,
    }
}

}

/// Record positions start at one. An open span hides its first record, too.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first != Some(0u64),
    ensures out == visible_through(head, first),
))]
pub(super) fn settled(head: u64, first: Option<u64>) -> u64 {
    match first {
        None => head,
        Some(at) => at - 1,
    }
}
