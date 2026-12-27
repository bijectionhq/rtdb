//! Where a writer opens, and when this node seats the next one.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the first segment above a parked head names below itself.
#[derive(Clone, Copy)]
pub(super) enum Link {
    /// Nothing: the log begins with it.
    Start,
    /// A checkpoint or a root through this position, with or without the chain of the parked end.
    At { through: u64, same_chain: bool },
    /// Another segment, which a parked head never has below it.
    Segment,
}

/// Whether a writer opens on the head that its seal installed.
#[derive(Clone, Copy)]
pub(super) enum Gate {
    Opens,
    /// The head is not `Open`.
    NoSegment,
    /// The writer would append to another segment.
    OtherSegment,
}

/// What a caller is told of a seat at an epoch that may not serve.
#[derive(Clone, Copy)]
pub(super) enum Outside {
    /// The Resume selected another epoch.
    OtherSelection,
    /// The epoch is retired.
    Retired,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The position that a segment goes on from, where it goes on from one.
pub(super) open spec fn goes_on_from(link: Link) -> Option<u64> {
    match link {
        Link::Start => Some(0),
        Link::At { through, same_chain } => if same_chain { Some(through) } else { None },
        Link::Segment => None,
    }
}

}

/// Whether a woken segment continues a head that was parked at `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> goes_on_from(link) == Some(end),
))]
pub(super) fn continues_end(link: Link, end: u64) -> bool {
    match link {
        Link::Start => end == 0,
        Link::At { through, same_chain } => same_chain && through == end,
        Link::Segment => false,
    }
}

/// Whether a writer opens, where `same` says of a `Open` head whether the writer appends to the segment that it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Opens <==> same == Some(true),
        out is NoSegment <==> same is None,
        out is OtherSegment <==> same == Some(false),
))]
pub(super) fn gate_of(same: Option<bool>) -> Gate {
    match same {
        Some(true) => Gate::Opens,
        Some(false) => Gate::OtherSegment,
        None => Gate::NoSegment,
    }
}

/// Whether a writer covers fenced segments below its own, as after a roll, a failover or a move.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> tail > 0,
))]
pub(super) fn has_tail(tail: usize) -> bool {
    tail != 0
}

/// What a seat at an epoch outside of its order is told as.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is OtherSelection <==> resuming,
        out is Retired <==> !resuming,
))]
pub(super) fn outside_of(resuming: bool) -> Outside {
    if resuming { Outside::OtherSelection } else { Outside::Retired }
}

/// Whether a roll left its database without a writer, so that the next one is due.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!refused || held),
))]
pub(super) fn lost_writer(refused: bool, held: bool) -> bool {
    refused && !held
}

/// Whether the due of the next writer is armed. A head that could not be read may owe one, so it is armed then too.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> owed == Some(false),
))]
pub(super) fn arms_next(owed: Option<bool>) -> bool {
    match owed {
        Some(owes) => owes,
        None => true,
    }
}

/// Whether this node owes a database its writer: the head names this node, and the database is served and not under quarantine.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (here && serving && !quarantined),
))]
pub(super) fn owes_seat(here: bool, serving: bool, quarantined: bool) -> bool {
    here && serving && !quarantined
}
