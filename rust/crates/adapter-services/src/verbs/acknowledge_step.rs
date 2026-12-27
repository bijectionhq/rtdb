//! Whether a reader of a pinned feed may acknowledge a cursor. The acknowledgement lets the writer release history.
//!
//! The Verus area `cursor_acknowledgement` proves that it never goes back, and never passes what the feed delivered.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the event that one cursor ends at stands to the event of another cursor in the same commit.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Reach {
    /// The first cursor ends its commit.
    Whole,
    /// The first cursor ends at an event, and the other ends the commit.
    Part,
    /// Both end at an event, and the first is not before the other.
    Reaches,
    Short,
}

/// The event that an acknowledged cursor ends at.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Event {
    /// None. The cursor ends its commit.
    None,
    Named { key_is_digest: bool },
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn covered(through: u64, after: u64, reach: Reach) -> bool {
    through > after || (through == after && (reach is Whole || reach is Reaches))
}

} // verus!

/// Whether the cursor at `through` covers the one at `after`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == covered(through, after, reach)))]
pub(super) fn covers(through: u64, after: u64, reach: Reach) -> bool {
    if through != after {
        return through > after;
    }
    match reach {
        Reach::Whole | Reach::Reaches => true,
        Reach::Part | Reach::Short => false,
    }
}

/// `splits` says that the feed splits a commit into events. `from_last` stands the cursor to the last acknowledged one, and
/// `from_delivered` stands the delivered one to the cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (covered(position, last, from_last) && covered(delivered, position, from_delivered)
            && (event matches Event::Named { key_is_digest } ==> splits && position != 0 && key_is_digest)),
))]
pub(super) fn may_acknowledge(
    position: u64, event: Event, splits: bool, last: u64, from_last: Reach, delivered: u64, from_delivered: Reach,
) -> bool {
    let formed = match event {
        Event::None => true,
        Event::Named { key_is_digest } => splits && position != 0 && key_is_digest,
    };
    formed && covers(position, last, from_last) && covers(delivered, position, from_delivered)
}
