//! Which parts of a row's history are still needed, and how to read them.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PageRoute { Prefetch, Direct, NewestFirst }

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum OpenMode { SetAside, Whole, Feed }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn position(settled: Option<u64>) -> u64 {
    match settled { None => 0, Some(at) => at }
}

pub open spec fn earliest(a: u64, b: u64) -> u64 { if a <= b { a } else { b } }

pub open spec fn floor(inherits: bool, settled: Option<u64>) -> u64 {
    if inherits { 0 } else { position(settled) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> in_part && takes_file,
))]
pub(super) fn is_open(in_part: bool, takes_file: bool) -> bool {
    in_part && takes_file
}

/// A row without a known settling position must see the whole archive.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == position(settled),
))]
pub(super) fn position_of(settled: Option<u64>) -> u64 {
    match settled { Some(at) => at, None => 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == earliest(a, b), out <= a, out <= b,
))]
pub(super) fn earlier_settled(a: u64, b: u64) -> u64 {
    if a < b { a } else { b }
}

/// Inherited run keys do not order the history in this branch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == floor(inherits, settled),
))]
pub(super) fn archive_floor(inherits: bool, settled: Option<u64>) -> u64 {
    if inherits { 0 } else { position_of(settled) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if count * stride > usize::MAX { usize::MAX as int } else { count * stride },
))]
pub(super) fn scratch_bytes(count: usize, stride: usize) -> usize {
    count.saturating_mul(stride)
}

/// A full location vector doubles its capacity, starting with one location.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out > 0, out == if held == 0 { 1usize } else { held },
))]
pub(super) fn grown_by(held: usize) -> usize {
    if held == 0 { 1 } else { held }
}

/// Only a newest-first run may settle a prefix before all its headers have been read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ordered && located == next))]
pub(super) fn checks_prefix(ordered: bool, located: usize, next: usize) -> bool {
    ordered && located == next
}

/// Double the gap between prefix checks without wrapping the last check back to zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if 2 * checked > usize::MAX { usize::MAX as int } else { 2 * checked },
    0 < checked < usize::MAX ==> checked < out,
))]
pub(super) fn next_check(checked: usize) -> usize {
    checked.saturating_mul(2)
}

/// Histories split across pages need the newest page first, even for a feed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is NewestFirst) <==> pages > rows,
        (out is Prefetch) <==> pages <= rows && feed,
        (out is Direct) <==> pages <= rows && !feed,
))]
pub(super) fn page_route(feed: bool, pages: usize, rows: usize) -> PageRoute {
    if pages > rows { PageRoute::NewestFirst }
    else if feed { PageRoute::Prefetch }
    else { PageRoute::Direct }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is SetAside) <==> aside,
        (out is Feed) <==> !aside && feed,
        (out is Whole) <==> !aside && !feed,
))]
pub(super) fn open_mode(aside: bool, feed: bool) -> OpenMode {
    if aside { OpenMode::SetAside }
    else if feed { OpenMode::Feed }
    else { OpenMode::Whole }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> available > wanted,
))]
pub(super) fn leaves_older(wanted: usize, available: usize) -> bool {
    wanted < available
}

/// An unknown newest time must rank at least as high as any timestamp.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        newest is None ==> out == i64::MAX,
        newest matches Some(at) ==> out == at,
))]
pub(super) fn page_rank(newest: Option<i64>) -> i64 {
    match newest { Some(at) => at, None => i64::MAX }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_ordered_prefixes_stop_at_the_next_check() {
        assert_eq!((grown_by(0), grown_by(8)), (1, 8));
        assert!(checks_prefix(true, 8, 8));
        assert!(!checks_prefix(false, 8, 8) && !checks_prefix(true, 7, 8));
        assert_eq!(next_check(8), 16);
        assert_eq!(next_check(usize::MAX / 2 + 1), usize::MAX);
        assert_eq!(next_check(usize::MAX), usize::MAX);
    }

    #[test]
    fn only_a_nonempty_set_of_settled_rows_can_skip_archive_runs() {
        let settled = [Some(7), Some(12)].into_iter().map(position_of).reduce(earlier_settled);
        assert_eq!(archive_floor(false, settled), 7);
        assert_eq!(archive_floor(true, settled), 0);
        assert_eq!(archive_floor(false, None), 0);
        let open = [Some(7), None, Some(12)].into_iter().map(position_of).reduce(earlier_settled);
        assert_eq!(archive_floor(false, open), 0);
    }

    #[test]
    fn a_split_history_takes_precedence_over_prefetch() {
        assert_eq!(page_route(true, 3, 2), PageRoute::NewestFirst);
        assert_eq!(page_route(true, 2, 2), PageRoute::Prefetch);
        assert_eq!(page_route(false, 2, 2), PageRoute::Direct);
        assert_eq!(page_rank(None), page_rank(Some(i64::MAX)));
        assert_eq!(page_rank(Some(i64::MIN)), i64::MIN);
        assert_eq!(open_mode(true, true), OpenMode::SetAside);
        assert!(leaves_older(1, 2));
        assert!(!leaves_older(2, 2));
        assert_eq!(scratch_bytes(usize::MAX, 2), usize::MAX);
    }
}
