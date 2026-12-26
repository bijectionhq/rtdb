//! Bounds, temporal selection and continuation rules of an instant series page.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn key_size(len: usize, max: usize) -> bool {
    1 <= len && len <= max
}

pub open spec fn before_end(at: i64, end: Option<i64>) -> bool {
    end is None || (end matches Some(t) && at < t)
}

pub open spec fn inside(at: i64, from: i64, end: Option<i64>) -> bool {
    from <= at && before_end(at, end)
}

// lean-link: served_page = RTDB.Read.PageLaws.straddles
pub open spec fn straddles(prior: i64, now: i64, next: i64) -> bool {
    prior <= now && now < next
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes == 32,
))]
pub(crate) fn context_width(bytes: usize) -> bool {
    bytes == 32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> key_size(bytes, max),
))]
pub(crate) fn key_width(bytes: usize, max: usize) -> bool {
    bytes > 0 && bytes <= max
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes is None || (bytes matches Some(n) && n <= max)),
))]
pub(crate) fn prefix_width(bytes: Option<usize>, max: usize) -> bool {
    match bytes { Some(n) => n <= max, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> before_end(at, end),
))]
pub(crate) fn open_at(at: i64, end: Option<i64>) -> bool {
    match end { Some(t) => at < t, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> inside(at, from, end),
))]
pub(crate) fn in_window(at: i64, from: i64, end: Option<i64>) -> bool {
    at >= from && open_at(at, end)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> at <= horizon,
))]
pub(crate) fn at_or_before(at: i64, horizon: i64) -> bool {
    at <= horizon
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (ordered && (!same_key || within_key)),
))]
// lean-link: served_page = RTDB.Read.PageLaws.seriesAdvance
pub(crate) fn advance(ordered: bool, same_key: bool, within_key: bool) -> bool {
    ordered && (!same_key || within_key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> straddles(previous, now, next),
))]
pub(crate) fn crosses_present(previous: i64, now: i64, next: i64) -> bool {
    previous <= now && now < next
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SeriesOrder { Single, Around(i64), Increasing }

/// A point query admits one sample per key. A present query can cross its instant only once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (ordered && (!same_key || match order {
        SeriesOrder::Single => false,
        SeriesOrder::Around(now) => straddles(previous, now, next),
        SeriesOrder::Increasing => true,
    })),
))]
pub(crate) fn follows_sample(order: SeriesOrder, ordered: bool, same_key: bool, previous: i64, next: i64) -> bool {
    let within_key = match order {
        SeriesOrder::Single => false,
        SeriesOrder::Around(now) => crosses_present(previous, now, next),
        SeriesOrder::Increasing => true,
    };
    advance(ordered, same_key, within_key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (live is None || (live matches Some(now) && before_end(now, expires))),
))]
pub(crate) fn unexpired(live: Option<i64>, expires: Option<i64>) -> bool {
    match live { None => true, Some(now) => open_at(now, expires) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (count == limit && same),
))]
// lean-link: served_page = RTDB.Read.PageLaws.seriesResume
pub(crate) fn resume_at_last(count: usize, limit: usize, same: bool) -> bool {
    same && count == limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_table && place_allowed),
))]
pub(crate) fn edit_allowed(same_table: bool, place_allowed: bool) -> bool {
    same_table && place_allowed
}
