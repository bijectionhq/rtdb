//! Whose birth record is read, where a segment is looked for and what a successor says of a commit.
//!
//! `verification/verus/w30_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the segment after a batch says of the commit of that batch.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum BySuccessor {
    /// The writer was not asked, and nothing else held an answer.
    Unread,
    /// Whether a seal was found that continues the end of the batch.
    Reaches(bool),
}

/// Whether a search for a birth asks for this database's own record and not for that of an ancestor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> asked == own))]
pub(super) fn is_own_birth(asked: u128, own: u128) -> bool {
    asked == own
}

/// Whether the parked log is asked for a segment. The seat's own log answers first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !held && parked))]
pub(super) fn asks_parked_log(held: bool, parked: bool) -> bool {
    !held && parked
}

/// The place of the fenced segment after the one at `place`. `None` where the active segment follows it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> place + 1 < fenced,
        out matches Some(next) ==> next == place + 1,
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves both results in range.")]
pub(super) fn fenced_after(place: usize, fenced: usize) -> Option<usize> {
    if fenced > 0 && place < fenced - 1 { Some(place + 1) } else { None }
}

/// A seal that was found answers, also where the writer was not asked.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unread <==> unread && !found,
        out matches BySuccessor::Reaches(reaches) ==> reaches == found,
))]
pub(super) fn by_successor(unread: bool, found: bool) -> BySuccessor {
    if unread && !found { BySuccessor::Unread } else { BySuccessor::Reaches(found) }
}
