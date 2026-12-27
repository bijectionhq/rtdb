//! Whether a page of a scan tells the times that it was asked for, and which changes belong to one commit.
//!
//! `verification/verus/w40_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `last` is the version of the newest commit of the page, if it has one.
pub(super) open spec fn joined(last: Option<u64>, at: u64) -> bool { last == Some(at) }

}

/// Whether an answer has the commit times of its rows exactly where the scan asked for them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (asked <==> told)))]
pub(super) fn answers_times(asked: bool, told: bool) -> bool {
    asked == told
}

/// Whether changes at `at` go on with the newest commit of the page. The limits of a look can cut a commit in two.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> joined(last, at)))]
pub(super) fn continues_commit(last: Option<u64>, at: u64) -> bool {
    match last {
        Some(version) => version == at,
        None => false,
    }
}
