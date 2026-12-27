//! The interval that a scoped page of changes answers, in the coordinates of its reader, and where the page ends.
//!
//! `verification/verus/w35_c09_steps` mounts this file and `rust/crates/session` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a request asks of a feed whose head stands at some position.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Asked {
    /// It ends before it starts.
    Inverted,
    /// It starts at a basis that has not applied.
    Ahead,
    /// Every change after this position.
    After(u64),
}

/// What a restore leaves of a page.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PageCap<S> {
    /// The interval ends in what the restore undid: the page stays where it started.
    Held,
    /// The page ends at the cap of the next restore.
    Stopped(S),
    Open,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn start(after: Option<u64>) -> u64 {
    match after { Some(at) => at, None => 0 }
}

pub(super) open spec fn inverted(after: Option<u64>, until: Option<u64>) -> bool {
    until is Some && until->0 < start(after)
}

pub(super) open spec fn undone(upper: u64, restored: Option<u64>) -> bool {
    restored is Some && upper < restored->0
}

} // verus!

/// An inverted interval is told before one that starts past the head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Inverted <==> inverted(after, until),
    out is Ahead <==> (!inverted(after, until) && start(after) > head),
    out matches Asked::After(at) ==> at == start(after) && at <= head,
))]
pub(super) fn asked(after: Option<u64>, until: Option<u64>, head: u64) -> Asked {
    let from = match after {
        Some(at) => at,
        None => 0,
    };
    let ends_before = match until {
        Some(until) => until < from,
        None => false,
    };
    if ends_before {
        Asked::Inverted
    } else if from > head {
        Asked::Ahead
    } else {
        Asked::After(from)
    }
}

/// The lower of `end` and the limit, where there is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= end,
    limit is None ==> out == end,
    limit matches Some(at) ==> out <= at && (out == at || out == end),
))]
pub(super) fn capped_at(limit: Option<u64>, end: u64) -> u64 {
    match limit {
        Some(at) => if at < end { at } else { end },
        None => end,
    }
}

/// `restored` is the position of the restore that the page's cursor crosses, and `stop` the next one. Every number above the
/// record of a restore is at least the position of the record, and every number below it is less.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Held <==> undone(upper, restored),
    out is Open <==> (!undone(upper, restored) && stop is None),
    out matches PageCap::Stopped(at) ==> stop == Some(at),
))]
pub(super) fn page_cap<S>(upper: u64, restored: Option<u64>, stop: Option<S>) -> PageCap<S> {
    let held = match restored {
        Some(at) => upper < at,
        None => false,
    };
    if held {
        return PageCap::Held;
    }
    match stop {
        Some(at) => PageCap::Stopped(at),
        None => PageCap::Open,
    }
}

/// Whether the batch at `at` is where the feed ends, or behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (stop matches Some(end) && end <= at),
))]
pub(super) fn past_stop(stop: Option<u64>, at: u64) -> bool {
    match stop {
        Some(end) => at >= end,
        None => false,
    }
}

/// Whether a page that holds `held` groups has no place for another one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> held >= limit,
))]
pub(super) fn is_full(held: usize, limit: usize) -> bool {
    held >= limit
}

/// The newest position that a page shows: a descending page starts at the upper end, and an ascending one ends at `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    descending ==> out == upper,
    !descending ==> out == through,
))]
pub(super) fn newest_shown(descending: bool, upper: u64, through: u64) -> u64 {
    if descending { upper } else { through }
}
