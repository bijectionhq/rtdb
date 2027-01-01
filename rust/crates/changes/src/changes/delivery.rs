//! Which part of the change order one feed page answers.
//!
//! A cursor is a commit, or one delivery inside it: a receipt and the interest it was delivered to. A page answers what
//! lies after its cursor, up to the cursor it returns (`RTDB.Read.WholeAnswer`).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A delivery at `at` lies after the cursor. `past` says how it compares with the delivery the cursor names, if any.
// lean-link: feed_delivery = RTDB.Read.FeedPage.owed
pub open spec fn is_owed(at: u64, after: u64, past: Option<bool>) -> bool {
    at > after || (at == after && past == Some(true))
}

/// A scan reads the version. With `resumes` it reads the cursor's own version again, for the deliveries left in it.
// lean-link: feed_delivery = RTDB.Read.FeedPage.within
pub open spec fn is_within(at: u64, after: u64, through: u64, resumes: bool) -> bool {
    (at > after || (resumes && at == after)) && at <= through
}

/// No write of this point falls in the completed interval, irrespective of later overwrites.
pub open spec fn point_untouched_since(writes: Set<u64>, after: u64, through: u64) -> bool {
    forall|at: u64| #[trigger] writes.contains(at) ==> at <= after || through < at
}

/// The page end leaves the restore for a later page: neither the cursor nor a version of the page is one it undid.
// lean-link: feed_delivery = RTDB.Read.FeedPage.clear
pub open spec fn stays_clear(after: u64, through: u64, cap: u64, marker: u64) -> bool {
    &&& !(cap <= after < marker)
    &&& after < cap ==> through <= cap
}

/// The histories no longer hold every version after the cursor. `dropped` says that the time floor passed a version that a
/// page from the cursor can show, so that a merge can have removed one that ended by then. No cursor is exempt, the first one included:
/// a fork or an import inherits the floor of its source with the pruned files.
// lean-link: feed_delivery = RTDB.Read.FeedPage.expired
pub open spec fn is_expired(after: u64, floor: u64, after_time: i64, floor_time: i64, dropped: bool) -> bool {
    after < floor || (after_time < floor_time && dropped)
}

pub open spec fn advances(previous: Option<u64>, at: u64, through: u64) -> bool {
    at <= through && (previous matches Some(previous) ==> previous < at)
}

// lean-link: feed_delivery = RTDB.Read.FeedPage.charge
pub open spec fn charged(used: usize, limit: usize, fragment: bool, accepted: bool, next: usize) -> bool {
    if fragment {
        accepted && next == used
    } else if used < limit {
        accepted && (next as int) == (used as int) + 1
    } else {
        !accepted && next == used
    }
}

// lean-link: feed_delivery = RTDB.Read.FeedPage.nativeFits
pub open spec fn native_fits(
    used: usize, limit: usize, groups: usize, cap: usize, bytes: usize, ceiling: usize, hard: usize,
) -> bool {
    used < limit && groups <= cap && (used == 0 || bytes <= ceiling) && bytes <= hard
}

// lean-link: feed_delivery = RTDB.Read.FeedPage.shortens
pub open spec fn shorter_source(current: Option<u64>, offered: u64) -> bool {
    match current {
        None => true,
        Some(known) => known > offered,
    }
}

// lean-link: feed_delivery = RTDB.Read.FeedPage.Assembly.intersectSource
pub open spec fn common_bound(current: u64, offered: u64) -> u64 {
    if offered < current { offered } else { current }
}

// lean-link: feed_delivery = RTDB.Read.FeedPage.Assembly.coverageEnd
pub open spec fn closed_prefix(through: u64, omitted: Option<u64>, last: u64) -> u64 {
    match omitted {
        None => through,
        Some(stop) => if stop <= through { last } else { through },
    }
}

} // verus!

/// The latest commit covered by both inclusive bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == common_bound(current, offered)))]
pub fn intersect_source(current: u64, offered: u64) -> u64 {
    if current <= offered { current } else { offered }
}

/// Every source must complete its original window, possibly over several pages.
/// A source may read beyond the user's upper bound for a witness.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match through {
        None => if after <= opened { Some(opened) } else { None },
        Some(limit) => if after <= opened && after <= limit { Some(common_bound(opened, limit)) } else { None },
    }),
))]
pub fn ceiling(after: u64, through: Option<u64>, opened: u64) -> Option<u64> {
    let stop = match through {
        Some(limit) => intersect_source(opened, limit),
        None => opened,
    };
    if after <= stop { Some(stop) } else { None }
}

/// A retained prefix loses quiet coverage only if the omitted group is inside it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == closed_prefix(through, omitted, last)))]
pub fn coverage_end(through: u64, omitted: Option<u64>, last: u64) -> u64 {
    if let Some(stop) = omitted {
        if stop <= through { return last; }
    }
    through
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == is_owed(at, after, past)))]
pub fn owed(at: u64, after: u64, past: Option<bool>) -> bool {
    match past {
        Some(true) => at >= after,
        _ => at > after,
    }
}

/// A split at a complete commit leaves every owed write on exactly one side.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == is_within(at, after, through, resumes),
    forall|end: u64| after <= through <= end ==>
        (#[trigger] is_within(at, after, end, resumes) == (out || is_within(at, through, end, false))),
    out ==> at <= through,
))]
pub fn within(at: u64, after: u64, through: u64, resumes: bool) -> bool {
    let started = if resumes { after <= at } else { after < at };
    started && at <= through
}

/// The one rule by which every feed refuses a cursor (`RTDB.Read.Changes.admitWindow`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == is_expired(after, floor, after_time, floor_time, dropped)))]
pub fn expired(after: u64, floor: u64, after_time: i64, floor_time: i64, dropped: bool) -> bool {
    if after < floor { return true; }
    dropped && after_time < floor_time
}

/// The rule of [`expired`] for a history that drops versions by their number alone. No merge there removes a version for its
/// time, so no time floor has passed one and the times of the cursor and of the floor say nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (after < floor),
    forall|after_time: i64, floor_time: i64| out == #[trigger] is_expired(after, floor, after_time, floor_time, false),
))]
pub fn expired_by_version(after: u64, floor: u64) -> bool { expired(after, floor, 0, 0, false) }

/// The floor that a feed names when it ends at a cursor: `floor`, or the first commit after the cursor if that is later. The
/// end of the commit that holds the cursor lies after a cursor `inside` it. So a follower that starts again there never
/// meets the same end at the same cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= floor,
    out >= after,
    !inside && after < u64::MAX ==> out > after,
    out == floor || out == after || (!inside && out == after + 1),
))]
pub fn floor_after(after: u64, inside: bool, floor: u64) -> u64 {
    let next = if inside || after == u64::MAX { after } else { after + 1 };
    if floor < next { next } else { floor }
}

/// The receipts a page examines to deliver up to `limit`. A page that resumes inside a commit reads its cursor's receipt
/// again, for the interests that have not had it, and needs another one to advance.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        limit <= out <= limit + 2,
        out >= 1,
        resumes ==> out >= 2,
))]
pub fn examined(limit: usize, resumes: bool) -> usize {
    let limit = if limit == 0 { 1 } else { limit };
    if resumes && limit < usize::MAX { limit + 1 } else { limit }
}

/// What a page that may hold only so many receipts does with one more. It collects them place after place, each place in
/// order, and ends with the least of them.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Keep {
    /// The page has room.
    Add,
    /// The receipt takes the place of the last one held.
    Replace,
    /// The receipt lies after all that the full page holds, and so does each later one of its place.
    Stop,
}

/// `full` says that the page holds its allowance, and `later` that the receipt lies after the last one held.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Add <==> !full,
    out is Stop <==> full && later,
))]
pub fn keep(full: bool, later: bool) -> Keep {
    if !full { return Keep::Add; }
    if later { Keep::Stop } else { Keep::Replace }
}

/// What a restore of `[cap, marker)` asks of a page.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RestoreStep {
    /// The restore undid the cursor's version. The reader rebuilds from the cap.
    Inside,
    /// The cursor is the cap. The reader goes on after the marker.
    AtCap,
    /// The page may end here.
    Through(u64),
}

/// `inside` says that the restore undid `after`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires inside == (cap < after < marker),
    ensures
        out is Inside == inside,
        out is AtCap == (cap == after && after < marker),
        out matches RestoreStep::Through(end) ==> {
            &&& stays_clear(after, end, cap, marker)
            &&& end <= through
            &&& after < through ==> after < end
        },
))]
pub fn restore_step(after: u64, through: u64, cap: u64, marker: u64, inside: bool) -> RestoreStep {
    if inside {
        RestoreStep::Inside
    } else if cap == after && after < marker {
        RestoreStep::AtCap
    } else if cap > after && cap < through {
        RestoreStep::Through(cap)
    } else {
        RestoreStep::Through(through)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (asked == after && after <= through && (end is Some ==> through <= end->0)),
))]
pub fn page_window(asked: u64, after: u64, through: u64, end: Option<u64>) -> bool {
    let fits = match end { Some(cap) => through <= cap, None => true };
    asked == after && after <= through && fits
}

/// Only a new delivery consumes a slot. The repeated projections of the
/// last delivery stay admissible at the limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    charged(used, limit, fragment, out.is_some(), match out { Some(next) => next, None => used }),
    used <= limit && out is Some ==> out->0 <= limit,
))]
pub fn charge(used: usize, limit: usize, fragment: bool) -> Option<usize> {
    if fragment { Some(used) } else if used < limit { Some(used + 1) } else { None }
}

/// The first indivisible delivery may exceed the page target within the native hard limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> native_fits(used, limit, groups, cap, bytes, ceiling, hard),
    out matches Some(next) ==> next == used + 1 && next <= limit,
))]
pub(super) fn native_charge(
    used: usize, limit: usize, groups: usize, cap: usize, bytes: usize, ceiling: usize, hard: usize,
) -> Option<usize> {
    if bytes > hard { return None; }
    if groups > cap { return None; }
    match charge(used, limit, false) {
        Some(next) => if within_limits(next, limit, bytes, ceiling) { Some(next) } else { None },
        None => None,
    }
}

/// Whether a commit of a page comes after the one before it, within the page, and shows something.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (advances(previous, at, through) && events > 0)))]
pub fn group_advances(previous: Option<u64>, at: u64, through: u64, events: usize) -> bool {
    let later = match previous {
        Some(previous) => previous < at,
        None => true,
    };
    later && at <= through && events > 0
}

/// Whether a page shows only a part of the commit at `at`: it resumes within it, or it stops within it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((resumes && at == after) || (stops && at == through)),
))]
pub fn partly_shown(resumes: bool, after: u64, stops: bool, through: u64, at: u64) -> bool {
    (resumes && at == after) || (stops && at == through)
}

/// Whether a page that says it stops within a commit does: it is read by events, and its last event is of the last commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (by_event && previous == Some(through) && last_named),
))]
pub fn stops_within(by_event: bool, previous: Option<u64>, through: u64, last_named: bool) -> bool {
    let reached = match previous {
        Some(previous) => previous == through,
        None => false,
    };
    by_event && reached && last_named
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((after || through) ==> enabled),
))]
pub fn may_name_events(enabled: bool, after: bool, through: bool) -> bool {
    enabled || !(after || through)
}

/// Whether a page takes its reader on. One that ends at the position where it began does so only by an event within it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (through != after || (began_within && !same_event))))]
// lean-link: feed_delivery = RTDB.Read.FeedPage.movesOn
pub fn moves_on(after: u64, through: u64, began_within: bool, same_event: bool) -> bool {
    through != after || (began_within && !same_event)
}

/// A single delivery may exceed the page target. Each representation enforces its own hard limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (deliveries <= most && (deliveries == 1 || bytes <= most_bytes)),
))]
// lean-link: feed_delivery = RTDB.Read.FeedPage.wireFits
pub fn within_limits(deliveries: usize, most: usize, bytes: usize, most_bytes: usize) -> bool {
    deliveries <= most && (deliveries == 1 || bytes <= most_bytes)
}

/// A partial commit at the inclusive bound still needs its suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (inside && through <= upper),
))]
// lean-link: feed_delivery = RTDB.Read.FeedPage.needsDrain
pub fn needs_drain(through: u64, inside: bool, upper: u64) -> bool {
    through <= upper && inside
}

/// Include quiet sources when intersecting the complete intervals.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == shorter_source(current, offered),
))]
pub fn shortens(current: Option<u64>, offered: u64) -> bool {
    match current {
        None => true,
        Some(known) => offered < known,
    }
}

/// Called only when there is another complete group within the shared cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (kept >= limit)))]
// lean-link: feed_delivery = RTDB.Read.FeedPage.wouldTruncate
pub fn would_truncate(kept: usize, limit: usize) -> bool {
    limit <= kept
}

/// A fragment may repeat the previous key in this group, but the cursor itself is excluded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (after_cursor && !backwards)))]
// lean-link: feed_delivery = RTDB.Read.FeedPage.receiptAdmitted
pub(super) fn receipt_admitted(after_cursor: bool, backwards: bool) -> bool {
    after_cursor && !backwards
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match step {
    RestoreStep::Inside => out == Result::<(Option<T>, u64), T>::Err(current),
    RestoreStep::AtCap => out == Result::<(Option<T>, u64), T>::Ok((
        if saved is Some { saved } else { Some(current) }, through)),
    RestoreStep::Through(end) => out == Result::<(Option<T>, u64), T>::Ok((saved, end)),
}))]
pub(super) fn restore_progress<T>(
    step: RestoreStep, current: T, saved: Option<T>, through: u64,
) -> Result<(Option<T>, u64), T> {
    match step {
        RestoreStep::Inside => Err(current),
        RestoreStep::AtCap => Ok((match saved { Some(first) => Some(first), None => Some(current) }, through)),
        RestoreStep::Through(end) => Ok((saved, end)),
    }
}
