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
        out is Foreign <==> got != segment || from != at,
        out is Holds <==> got == segment && from == at && committed >= at,
        out is NotYet <==> got == segment && from == at && committed < at,
))]
pub(super) fn page(got: u128, from: u64, committed: u64, segment: u128, at: u64) -> Page {
    if !birth_page(got, from, segment, at) {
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
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (at <= end && end <= last_allowed),
))]
// lean-link: frame_address = RTDB.Log.FrameAddress.closedOver
pub(super) fn closed_over(at: u64, end: u64, last_allowed: u64) -> bool { at <= end && end <= last_allowed }

/// A cold head can settle a stale nomination only at the sealed cut of the same genesis.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (sealed && same_header && through == cut),
))]
// lean-link: frame_address = RTDB.Log.FrameAddress.sealedCut
pub(super) fn sealed_cut(sealed: bool, same_header: bool, through: u64, cut: u64) -> bool {
    through == cut && same_header && sealed
}

/// A missing checkpoint or one for a different cut leaves the original refusal in force.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if checkpoint == Some((true, true, cut)) { Some(cut) } else { None },
))]
pub(super) fn sealed_puncture_step(checkpoint: Option<(bool, bool, u64)>, cut: u64) -> Option<u64> {
    let Some((sealed, same_header, through)) = checkpoint else { return None };
    if sealed_cut(sealed, same_header, through, cut) { Some(through) } else { None }
}

pub(super) enum Link {
    Segment(u128, u64),
    Checkpoint,
    Empty,
}

pub(super) enum Walk {
    Refused,
    Cycle,
    Fence,
    Read(u64),
}

/// Only descend through distinct segments above the requested position.
/// A checkpoint or the nominated predecessor requires a fence against the original genesis.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Walk::Refused => current == sought || base <= at || (fresh && link is Empty),
        Walk::Cycle => current != sought && at < base && !fresh,
        Walk::Fence => current != sought && at < base && fresh &&
            (link is Checkpoint || (link matches Link::Segment(id, _) && id == sought)),
        Walk::Read(from) => current != sought && at < base && fresh &&
            (link matches Link::Segment(id, start) && id != sought && from == start),
    },
))]
pub(super) fn puncture_step(current: u128, sought: u128, base: u64, at: u64, fresh: bool, link: Link) -> Walk {
    if !lies_above(current == sought, base, at) { return Walk::Refused; }
    if !fresh { return Walk::Cycle; }
    match link {
        Link::Segment(id, start) if id != sought => Walk::Read(start),
        Link::Segment(_, _) | Link::Checkpoint => Walk::Fence,
        Link::Empty => Walk::Refused,
    }
}

/// The installed hot head must name the writer and segment of its own genesis.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (segment == opened && same_writer && same_database),
))]
pub(super) fn hot_source(segment: u128, opened: u128, same_writer: bool, same_database: bool) -> bool {
    same_database && same_writer && segment == opened
}

/// A page must start at the requested segment and position, the genesis base for a birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (page == segment && start == base),
))]
// lean-link: frame_address = RTDB.Log.FrameAddress.birthPage
pub(super) fn birth_page(page: u128, start: u64, segment: u128, base: u64) -> bool {
    start == base && page == segment
}

/// Where the body of a frame says that it belongs.
#[derive(Clone, Copy)]
pub(super) enum Place {
    /// At its own position. It needs no extension.
    Aligned,
    /// The installed extension reads it.
    Told,
    /// It needs an extension that this node does not have.
    Uninstalled,
    /// The installed extension knows the frame, and what the frame says is wrong.
    Malformed,
}

pub(super) enum Opens {
    Yes,
    /// A node with the extension can read it. Nothing is wrong with the record.
    Extension,
    /// Its writer signed a frame that no reader can place.
    Fault,
    /// The log has no protection to open it with.
    Unprotected,
}

/// Whether a frame whose seal and commitment hold may be opened here.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Extension <==> place is Uninstalled,
        out is Fault <==> protected && place is Malformed,
        out is Yes <==> protected && (place is Aligned || place is Told),
))]
pub(super) fn opens(protected: bool, place: Place) -> Opens {
    match place {
        Place::Uninstalled => Opens::Extension,
        Place::Malformed => if protected { Opens::Fault } else { Opens::Unprotected },
        Place::Aligned | Place::Told => if protected { Opens::Yes } else { Opens::Unprotected },
    }
}
