//! Where one frame of the log is looked for, and what a page or a chain says of it.
//!
//! `verification/verus/frame_lookup` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a page says that was asked for from one position on.
pub(super) enum Page {
    Holds,
    /// Its quorum has not committed the position yet, so its rows prove nothing.
    NotYet,
    /// It is a page of another segment or of another position.
    Foreign,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Holds <==> same_segment && from == at && committed >= at,
        out is NotYet <==> same_segment && from == at && committed < at,
))]
pub(super) fn page(same_segment: bool, from: u64, committed: u64, at: u64) -> Page {
    if !same_segment || from != at {
        Page::Foreign
    } else if committed < at {
        Page::NotYet
    } else {
        Page::Holds
    }
}

/// Why the keepers gave no frame at a position that an append acknowledged.
#[derive(Clone, Copy)]
pub(super) enum Withheld {
    Missing,
    /// Everything before this position is trimmed.
    Trimmed(u64),
    Other,
}

/// Whether the reader asks again for a frame that an append acknowledged. The commit reaches the reader's quorum after the
/// acknowledgement, but nothing comes back below a trim or in a segment that has ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!ended && match withheld {
        Withheld::Missing => true,
        Withheld::Trimmed(base) => base <= at,
        Withheld::Other => false,
    }),
))]
pub(super) fn asks_again(ended: bool, withheld: Withheld, at: u64) -> bool {
    if ended { return false; }
    match withheld {
        Withheld::Missing => true,
        Withheld::Trimmed(base) => base <= at,
        Withheld::Other => false,
    }
}

/// Whether a segment of the installed chain is above the segment that is looked for. Otherwise the chain has another segment
/// at this position, or the looked-for one is still the installed one, and no fence closed it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!is_sought && at < base)))]
pub(super) fn lies_above(is_sought: bool, base: u64, at: u64) -> bool { !is_sought && at < base }

/// Whether a segment that a fence closed at `end` holds `at` within its own limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (at <= end <= last_allowed)))]
pub(super) fn closed_over(at: u64, end: u64, last_allowed: u64) -> bool { at <= end && end <= last_allowed }
