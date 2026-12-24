//! How long an entry of an erase ledger waits past its due time, and whether that was told.
//!
//! Verus area `late_retirement`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How long a review counts, in microseconds. A pending collection comes again after minutes, so a database that moved to
/// another node, or that ended, leaves the gauge by it.
pub(super) const REVIEW_STANDS: u64 = 3_600_000_000;

/// From which age a node logs the entry, once, in microseconds.
pub(super) const LATE: u64 = 86_400_000_000;

/// The entry that a database waits to retire, as the last pass over it found it.
#[derive(Clone, Copy)]
pub(super) struct Wait {
    pub(super) position: u64,
    pub(super) due: i64,
    pub(super) reviewed: i64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn age(earlier: int, now: int) -> int { if now > earlier { now - earlier } else { 0 } }

/// The pass that found the entry so told that it is late.
pub(crate) open spec fn told(wait: Wait) -> bool { age(wait.due as int, wait.reviewed as int) >= LATE }

}

/// The time from `earlier` to `now`, and none where the clock went back.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == age(earlier as int, now as int)))]
pub(super) fn since(earlier: i64, now: i64) -> u64 {
    if now > earlier { (now as i128 - earlier as i128) as u64 } else { 0 }
}

/// Whether the review still counts at `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (age(wait.reviewed as int, now as int) < REVIEW_STANDS)))]
pub(super) fn stands(wait: Wait, now: i64) -> bool { since(wait.reviewed, now) < REVIEW_STANDS }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == told(wait)))]
fn is_late(wait: Wait) -> bool { since(wait.due, wait.reviewed) >= LATE }

/// Whether `found` is the first review here that finds its entry late. `before` is the last one that still stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (told(found) && !(before matches Some(last) && last.position == found.position && told(last))),
))]
pub(super) fn first_late(before: Option<Wait>, found: Wait) -> bool {
    if !is_late(found) { return false; }
    match before {
        Some(last) => last.position != found.position || !is_late(last),
        None => true,
    }
}
