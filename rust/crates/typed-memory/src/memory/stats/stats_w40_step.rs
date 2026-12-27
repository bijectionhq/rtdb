//! What a snapshot tells of the statistics of a table, and from what its reader starts.
//!
//! `verification/verus/w40_c06_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a reader gets the statistics of a table from, before it is told the trackers.
pub(super) enum Start {
    /// An erase took the statistics.
    Dropped,
    /// They are counted from all rows of the table.
    Counted,
    /// They follow from those of the cut before, by the rows that changed.
    Turned,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn tag_of(start: Start) -> u8 {
    match start { Start::Dropped => 0, Start::Counted => 1, Start::Turned => 2 }
}

pub(super) open spec fn starts(dropped: bool, follows: bool) -> Start {
    if dropped { Start::Dropped } else if follows { Start::Turned } else { Start::Counted }
}

pub(super) open spec fn leads(sketched: bool, next: Option<bool>) -> bool {
    match next { Some(next) => sketched ==> next, None => false }
}

pub(super) open spec fn unchanged(follows: bool, uncounted: int, sketches: int) -> bool {
    follows && uncounted == 0 && sketches == 0
}

}

/// `follows` says that the changed rows alone lead from the statistics of the cut before to these.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == starts(dropped, follows)))]
pub(super) fn start(dropped: bool, follows: bool) -> Start {
    if dropped {
        Start::Dropped
    } else if follows {
        Start::Turned
    } else {
        Start::Counted
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tag_of(start)))]
pub(super) fn start_tag(start: Start) -> u8 {
    match start {
        Start::Dropped => 0,
        Start::Counted => 1,
        Start::Turned => 2,
    }
}

/// The start that a tag announces. Statistics that follow from the cut before need those of that cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(start) => tag_of(start) == tag && (start is Turned ==> prior),
        None => tag > 2 || (tag == tag_of(Start::Turned) && !prior),
    },
))]
pub(super) fn tagged_start(tag: u8, prior: bool) -> Option<Start> {
    if tag == 0 {
        Some(Start::Dropped)
    } else if tag == 1 {
        Some(Start::Counted)
    } else if tag == 2 && prior {
        Some(Start::Turned)
    } else {
        None
    }
}

/// Whether the trackers follow a tag. Dropped statistics have none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> tag != tag_of(Start::Dropped)))]
pub(super) fn tells_trackers(tag: u8) -> bool {
    tag != 0
}

/// Whether changed rows can lead from one tracker to the next. They take no tracker away, and turn no sketch back into counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> leads(sketched, next)))]
pub(super) fn leads_on(sketched: bool, next: Option<bool>) -> bool {
    match next {
        Some(next) => next || !sketched,
        None => false,
    }
}

/// Whether statistics stay as they are while no row changes: they follow, and there is no tracker to tell of.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> unchanged(follows, uncounted.0 + uncounted.1, sketches.0 + sketches.1)))]
pub(super) fn stays(follows: bool, uncounted: (usize, usize), sketches: (usize, usize)) -> bool {
    follows && uncounted.0 == 0 && uncounted.1 == 0 && sketches.0 == 0 && sketches.1 == 0
}

/// Whether a tracker of counted keys has to be told by name: no row shows one that is empty, unless the reader knows it already.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !known && keys == 0))]
pub(super) fn is_uncounted(known: bool, keys: usize) -> bool {
    !known && keys == 0
}

/// Whether a sketch that the reader holds is told again: some of its bytes changed, or whether a deletion made it stale did.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> edits == 0 && was_stale == stale))]
pub(super) fn tells_sketch(edits: usize, was_stale: bool, stale: bool) -> bool {
    edits > 0 || was_stale != stale
}

/// Whether rows are counted into the statistics of a table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> eligible && !dropped))]
pub(super) fn counts_rows(eligible: bool, dropped: bool) -> bool {
    eligible && !dropped
}
