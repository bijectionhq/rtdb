//! How a page of a change feed ends where an erase or a drop stops the feed.
//!
//! Such a page gives what came before the stop and says that there is more. The read that resumes there has nothing before
//! the stop and is refused, so no follower takes a feed that lost rows for a whole one.

#![allow(unexpected_cfgs)]

use rtdb_typed_engine::changes::Reach;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The first position at which something ends the feed. No page holds it or what follows it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct FeedStop {
    pub at: u64,
    /// A drop of a table ends it, which the reader may be told by name.
    pub dropped: bool,
}

/// What the reader of a page gets.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PageEnd {
    /// The groups of the page. `more`: they are not all that was asked for.
    Answers { more: bool },
    /// The refusal of an expired cursor, which names no erase.
    Expired,
    /// The refusal that names the dropped table.
    Dropped,
}

/// The first of an erase and a drop. A drop at the position of an erase is told as the drop.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> erase is None && drop is None,
    out matches Some(stop) ==> (if stop.dropped { drop == Some(stop.at) } else { erase == Some(stop.at) })
        && (erase matches Some(at) ==> stop.at <= at)
        && (drop matches Some(at) ==> stop.at <= at && (stop.at == at ==> stop.dropped)),
))]
pub fn first_stop(erase: Option<u64>, drop: Option<u64>) -> Option<FeedStop> {
    match (erase, drop) {
        (Some(erase), Some(drop)) => {
            if erase < drop { Some(FeedStop { at: erase, dropped: false }) } else { Some(FeedStop { at: drop, dropped: true }) }
        }
        (Some(erase), None) => Some(FeedStop { at: erase, dropped: false }),
        (None, Some(drop)) => Some(FeedStop { at: drop, dropped: true }),
        (None, None) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    stop is None ==> out,
    stop matches Some(end) ==> out == (at < end.at),
))]
pub(super) fn before_stop(stop: Option<FeedStop>, at: u64) -> bool {
    match stop {
        Some(end) => at < end.at,
        None => true,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum GroupStep {
    Omit,
    Resume,
    Emit,
}

/// A batch hidden by scope supplies neither a group nor a continuation, even on a full page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Omit) == (writes == 0 && !unrestricted),
    (out is Resume) == ((writes > 0 || unrestricted) && groups == limit),
    (out is Emit) == ((writes > 0 || unrestricted) && groups != limit),
))]
pub(super) fn group_step(writes: usize, unrestricted: bool, groups: usize, limit: usize) -> GroupStep {
    if writes == 0 && !unrestricted { GroupStep::Omit }
    else if groups == limit { GroupStep::Resume }
    else { GroupStep::Emit }
}

#[cfg(test)]
#[test]
fn only_a_group_the_reader_can_receive_extends_a_full_page() {
    let stop = first_stop(Some(5), Some(7));
    assert!(before_stop(stop, 4));
    assert!(!before_stop(stop, 5));
    assert!(before_stop(None, u64::MAX));
    assert_eq!(group_step(0, false, 1, 1), GroupStep::Omit);
    assert_eq!(group_step(0, true, 1, 1), GroupStep::Resume);
    assert_eq!(group_step(1, false, 1, 1), GroupStep::Resume);
    assert_eq!(group_step(1, false, 0, 1), GroupStep::Emit);
    assert_eq!(group_step(0, true, 0, 1), GroupStep::Emit);
}

/// `full`: the page left a group out because it had as many as were asked for. `empty`: it has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    stop is None ==> out == (PageEnd::Answers { more: full }),
    stop is Some && (full || !empty) ==> out == (PageEnd::Answers { more: true }),
    stop matches Some(stop) ==> (!full && empty ==> out == (if stop.dropped { PageEnd::Dropped } else { PageEnd::Expired })),
))]
pub fn page_end(stop: Option<FeedStop>, full: bool, empty: bool) -> PageEnd {
    match stop {
        Some(stop) if !full && empty => if stop.dropped { PageEnd::Dropped } else { PageEnd::Expired },
        Some(_) => PageEnd::Answers { more: true },
        None => PageEnd::Answers { more: full },
    }
}

#[cfg(test)]
#[test]
fn a_page_before_a_stop_says_that_there_is_more_and_the_next_one_is_refused() {
    let erase = first_stop(Some(4), Some(9));
    assert_eq!(erase, Some(FeedStop { at: 4, dropped: false }));
    assert_eq!(page_end(erase, false, false), PageEnd::Answers { more: true });
    assert_eq!(page_end(erase, false, true), PageEnd::Expired);
    let drop = first_stop(Some(9), Some(9));
    assert_eq!(page_end(drop, true, false), PageEnd::Answers { more: true });
    assert_eq!(page_end(drop, false, true), PageEnd::Dropped);
    assert_eq!(page_end(first_stop(None, None), false, true), PageEnd::Answers { more: false });
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PageBound {
    Inverted,
    Ahead,
    Through(u64),
}

/// An inverted interval is refused even when the start also exceeds the applied head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Inverted) == (until matches Some(end) && end < after),
    (out is Ahead) == (after > head && !(out is Inverted)),
    out matches PageBound::Through(at) ==> after <= at && at <= head
        && (until matches Some(end) ==> at <= end)
        && (at == head || until == Some(at)),
))]
pub(super) fn page_bound(after: u64, until: Option<u64>, head: u64) -> PageBound {
    let end = match until {
        Some(end) if end < after => return PageBound::Inverted,
        Some(end) if end < head => end,
        _ => head,
    };
    if after > head { PageBound::Ahead } else { PageBound::Through(end) }
}

#[cfg(test)]
#[test]
fn inversion_precedes_lag_and_the_head_clips_a_future_end() {
    assert_eq!(page_bound(5, Some(4), 3), PageBound::Inverted);
    assert_eq!(page_bound(5, Some(5), 3), PageBound::Ahead);
    assert_eq!(page_bound(3, Some(3), 5), PageBound::Through(3));
    assert_eq!(page_bound(3, Some(u64::MAX), 5), PageBound::Through(5));
    assert_eq!(page_bound(u64::MAX, None, u64::MAX), PageBound::Through(u64::MAX));
}

/// Only an empty page without a restore may wait for more applied work.
/// A bounded request is done when whole, and a partial page can continue immediately.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (groups == 0 && !restored && remaining_ns > 0
        && (reach is Ahead || (reach is Whole && !bounded))),
))]
pub(super) fn await_progress(reach: Reach, bounded: bool, groups: usize, restored: bool, remaining_ns: u128) -> bool {
    if groups != 0 || restored || remaining_ns == 0 { return false; }
    match reach {
        Reach::Whole => !bounded,
        Reach::More => false,
        Reach::Ahead => true,
    }
}

#[cfg(test)]
#[test]
fn a_restore_or_group_returns_even_when_the_requested_end_is_ahead() {
    assert!(await_progress(Reach::Ahead, true, 0, false, 1));
    assert!(!await_progress(Reach::Ahead, true, 0, true, 1));
    assert!(!await_progress(Reach::Ahead, true, 1, false, 1));
    assert!(!await_progress(Reach::Ahead, true, 0, false, 0));
    assert!(!await_progress(Reach::More, false, 0, false, 1));
    assert!(!await_progress(Reach::Whole, true, 0, false, 1));
    assert!(await_progress(Reach::Whole, false, 0, false, 1));
}
