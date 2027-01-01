//! How long an entry of an erase ledger waits past its due time, and whether that was told.
//!
//! Verus area `late_retirement`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How long a review counts, in microseconds. A pending collection comes again after minutes, so a database that moved to
/// another node, or that ended, leaves the gauge by it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const REVIEW_STANDS: u64 = 3_600_000_000;

/// From which age a node logs the entry, once, in microseconds.
#[cfg_attr(verus_keep_ghost, verus_verify)]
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
pub(super) open spec fn told(wait: Wait) -> bool { age(wait.due as int, wait.reviewed as int) >= LATE }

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

/// A review at the deadline itself clears the previous observation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> age(due as int, now as int) > 0,
        out matches Some(wait) ==> wait.position == position && wait.due == due && wait.reviewed == now,
))]
pub(super) fn review(position: u64, due: i64, now: i64) -> Option<Wait> {
    if now > due { Some(Wait { position, due, reviewed: now }) } else { None }
}

/// One review supplies both the replacement observation and the decision to report it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> now > due,
    out matches Some((wait, report)) ==> wait.position == position && wait.due == due && wait.reviewed == now
        && (report <==> (told(wait) && !(before matches Some(last) && last.position == position && told(last)))),
))]
pub(super) fn observe(before: Option<Wait>, position: u64, due: i64, now: i64) -> Option<(Wait, bool)> {
    match review(position, due, now) {
        Some(found) => Some((found, first_late(before, found))),
        None => None,
    }
}

/// Keep issuer and observation together. The last issuer in key order wins a tie.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if next.1.due >= prior.1.due { next } else { prior }),
    out.1.due >= prior.1.due, out.1.due >= next.1.due,
))]
pub(super) fn youngest<T>(prior: (T, Wait), next: (T, Wait)) -> (T, Wait) {
    if prior.1.due > next.1.due { prior } else { next }
}

/// The oldest wait cannot get younger as more entries enter the same sample.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= prior,
        out >= age(due as int, now as int),
        out == prior || out == age(due as int, now as int),
))]
pub(super) fn oldest(prior: u64, due: i64, now: i64) -> u64 {
    let elapsed = since(due, now);
    if elapsed > prior { elapsed } else { prior }
}

/// A full gauge still has room for all its current observations.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count > capacity))]
pub(super) fn over_capacity(count: usize, capacity: usize) -> bool {
    count > capacity
}
