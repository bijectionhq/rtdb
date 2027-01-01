//! Which parts of a row's history are still needed, and how to read them.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PageRoute { Prefetch, Direct, NewestFirst }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum OpenMode { SetAside, Whole, Feed }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum LiveRun { Feed, Row { newest_first: bool } }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Prefix { SortAll, At(usize) }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn position(settled: Option<u64>) -> u64 {
    match settled { None => 0, Some(at) => at }
}

pub open spec fn earliest(a: u64, b: u64) -> u64 { if a <= b { a } else { b } }

pub open spec fn floor(inherits: bool, settled: Option<u64>) -> u64 {
    if inherits { 0 } else { position(settled) }
}

pub open spec fn capped(n: usize, stride: usize) -> usize {
    if n * stride > usize::MAX { usize::MAX } else { (n * stride) as usize }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> in_part && takes_file,
))]
pub(super) fn is_open(in_part: bool, takes_file: bool) -> bool {
    in_part && takes_file
}

/// A single point can narrow the file set only for a singleton request.
#[allow(clippy::indexing_slicing, reason = "The sole id is indexed only at length one.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> ids@.len() == 1,
        out matches Some(id) ==> *id == ids@[0],
))]
pub(super) fn sole_point<I>(ids: &[I]) -> Option<&I> {
    if ids.len() == 1 { Some(&ids[0]) } else { None }
}

/// What a mask leaves of one version, after file clipping.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Visit<E, C> {
    Pass,
    Stop,
    Offer(E, Option<C>),
}

/// An erase stops the history unless the window needs earlier versions.
/// A surviving put alone can have unread cells.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Pass <==> event is None && passes,
        out is Stop <==> event is None && !passes,
        event matches Some((row, put)) ==> out == Visit::Offer(row, if put { Some(unread) } else { None }),
))]
pub(super) fn after_mask<E, C>(event: Option<(E, bool)>, passes: bool, unread: C) -> Visit<E, C> {
    match event {
        None => if passes { Visit::Pass } else { Visit::Stop },
        Some((row, put)) => Visit::Offer(row, if put { Some(unread) } else { None }),
    }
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
        out == capped(count, stride),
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

/// Reserve locations, their sort and the transient vectors used to select wanted headers together.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) <==> held == capacity,
    out matches Some((more, bytes)) ==> (
        more == (if held == 0 { 1usize } else { held }) && bytes == capped(more, capped(8, stride))
    ),
))]
pub(super) fn location_growth(held: usize, capacity: usize, stride: usize) -> Option<(usize, usize)> {
    if held != capacity { return None; }
    let more = grown_by(held);
    Some((more, scratch_bytes(more, scratch_bytes(8, stride))))
}

/// A feed needs even the puts above its window, regardless of the run's order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match run {
        LiveRun::Row { newest_first: true } => Prefix::At(8),
        LiveRun::Feed | LiveRun::Row { newest_first: false } => Prefix::SortAll,
    },
))]
pub(super) fn first_check(run: LiveRun) -> Prefix {
    match run {
        LiveRun::Feed => Prefix::SortAll,
        LiveRun::Row { newest_first } => if newest_first { Prefix::At(8) } else { Prefix::SortAll },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> plan == Prefix::At(located)))]
pub(super) fn checks_prefix(plan: Prefix, located: usize) -> bool {
    match plan {
        Prefix::SortAll => false,
        Prefix::At(next) => located == next,
    }
}

/// Double the gap between prefix checks without wrapping the last check back to zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if 2 * checked > usize::MAX { usize::MAX as int } else { 2 * checked },
    0 < checked < usize::MAX ==> checked < out,
))]
pub(super) fn next_check(checked: usize) -> usize {
    checked.saturating_mul(2)
}

/// Stop only with a witness of the older tail for the history reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is None) <==> wanted < checked,
    out matches Some(plan) ==> plan == Prefix::At(capped(2, checked)),
))]
pub(super) fn after_check(checked: usize, wanted: usize) -> Option<Prefix> {
    if leaves_older(wanted, checked) { None } else { Some(Prefix::At(next_check(checked))) }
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if wanted <= available { wanted as int } else { available as int },
))]
pub(super) fn take_count(wanted: usize, available: usize) -> usize {
    if wanted < available { wanted } else { available }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count == 0,
))]
pub(super) fn no_locations(count: usize) -> bool {
    count == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        2 * iid + history <= usize::MAX ==> out as int == 2 * iid + history,
        2 * iid + history > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn history_stride(iid: usize, history: usize) -> usize {
    iid.saturating_mul(2).saturating_add(history)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_singleton_narrows_files_and_only_a_surviving_put_keeps_damage() {
        assert_eq!(sole_point::<u32>(&[]), None);
        assert_eq!(sole_point(&[3]), Some(&3));
        assert_eq!(sole_point(&[3, 5]), None);
        assert_eq!(after_mask::<u8, _>(None, false, 9), Visit::Stop);
        assert_eq!(after_mask::<u8, _>(None, true, 9), Visit::Pass);
        for passes in [false, true] {
            assert_eq!(after_mask(Some((7, false)), passes, 9), Visit::Offer(7, None));
            assert_eq!(after_mask(Some((7, true)), passes, 9), Visit::Offer(7, Some(9)));
        }
    }

    #[test]
    fn only_ordered_prefixes_stop_at_the_next_check() {
        assert_eq!((grown_by(0), grown_by(8)), (1, 8));
        assert_eq!(location_growth(0, 0, 16), Some((1, 128)));
        assert_eq!(location_growth(8, 8, 16), Some((8, 1024)));
        assert_eq!(location_growth(7, 8, 16), None);
        assert_eq!(location_growth(8, 8, usize::MAX), Some((8, usize::MAX)));
        let plan = first_check(LiveRun::Row { newest_first: true });
        assert!(checks_prefix(plan, 8) && !checks_prefix(plan, 7));
        assert!(!checks_prefix(first_check(LiveRun::Row { newest_first: false }), 8));
        assert_eq!(first_check(LiveRun::Feed), Prefix::SortAll);
        assert_eq!(after_check(8, 8), Some(Prefix::At(16)));
        assert_eq!(after_check(8, 7), None);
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
