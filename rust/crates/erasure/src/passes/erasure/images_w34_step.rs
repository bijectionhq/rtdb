//! What an ended member still answers from, and what an upload has to prove to a review of its images.
//!
//! `verification/verus/w34_c10_steps` mounts this file and `rust/crates/erasure` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A member whose disposal settled answers from no root.
pub open spec fn answered_from<T>(oldest: Option<T>, disposed: bool) -> Option<T> {
    if disposed { None } else { oldest }
}

pub open spec fn stands(ended: bool, disposed: bool) -> bool {
    !ended && !disposed
}

/// The position that a review records for the roots that a member published itself: zero where it keeps none.
pub open spec fn recorded(oldest: Option<u64>) -> u64 {
    match oldest { Some(at) => at, None => 0 }
}

}

/// The oldest root that a member still answers from.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == answered_from(oldest, disposed)))]
pub(super) fn history_left<T>(oldest: Option<T>, disposed: bool) -> Option<T> {
    if disposed { None } else { oldest }
}

/// Whether the newest root of a member has to say that it owes no erase. One that ended publishes no other root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stands(ended, disposed)))]
pub(super) fn newest_root_answers(ended: bool, disposed: bool) -> bool {
    !ended && !disposed
}

/// Whether a claimed object holds the erase where no kept root names it: it can hold a row, and no claim proves it later.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> rows && !proven))]
pub(super) fn holds_upload(rows: bool, proven: bool) -> bool {
    rows && !proven
}

/// The position to record for the oldest root that a member published itself and still keeps.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == recorded(oldest)))]
pub(super) fn first_kept(oldest: Option<u64>) -> u64 {
    match oldest {
        Some(at) => at,
        None => 0,
    }
}
