//! What a pin concludes from the hold that it answers for and from the bounds that its caller gives.
//!
//! `verification/verus/w33_c03_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The cursor of a hold and the time that its admission is judged by. A feed brings both, and a pin at a time has no cursor.
pub open spec fn asked(feed: Option<(u64, i64)>, expires: i64) -> (Option<u64>, i64) {
    match feed {
        Some((cursor, until)) => (Some(cursor), until),
        None => (None, expires),
    }
}

}

/// Whether an acknowledgement answers for the pin that a name holds: the same enrollment, of a cursor, and not lapsed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at == Some(enrollment) && cursor && holds))]
pub(crate) fn is_enrolled(at: Option<u64>, enrollment: u64, cursor: bool, holds: bool) -> bool {
    match at {
        Some(at) => at == enrollment && cursor && holds,
        None => false,
    }
}

/// Whether a cursor names a commit, which has a time. The cursor before the first commit has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> cursor != 0))]
pub(crate) fn names_commit(cursor: u64) -> bool {
    cursor > 0
}

/// A renewal may keep a later expiry than its feed asks for, so its admission is judged by what was asked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == asked(feed, expires)))]
pub(crate) fn bounds_asked(feed: Option<(u64, i64)>, expires: i64) -> (Option<u64>, i64) {
    match feed {
        Some((cursor, until)) => (Some(cursor), until),
        None => (None, expires),
    }
}
