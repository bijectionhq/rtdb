//! Why a feed ends at a cursor, and where its reader goes on.
//!
//! A reader of every row is told the cause. The versions after its cursor are not all there any more, or an erase took a row
//! that it may hold, or a page cannot tell it of a change. Only the first says that something is gone, so only the first
//! names a floor. An erase ends the feed of whoever may hold the row, and the versions beside it stand.
//!
//! A reader of labels must not learn of an erase (`erase_notice`). It gets one answer for every cause, which depends on its
//! cursor and on the head alone.
//!
//! `verification/verus/feed_end` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::delivery::floor_after;

/// How a feed ended. Each position is a whole commit at or after the cursor ([`floor_after`]), at which the reader can read
/// again and from which it can follow that read.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum FeedEnd {
    /// The history no longer holds every version after the cursor. From `floor` on it does. A version below `floor` can still
    /// be read where a cut or a pin keeps it, but no feed tells of all of them. `floor` can also stand for an erase whose rows
    /// no page can name any more, so the reader reads anew at `floor` or later, in place of all that it holds.
    Retired { floor: u64 },
    /// An erase at or below `head` ended the feed. The history after the cursor stands. The feed ends in the same way each time
    /// that it is read from this cursor by a reader who may still hold the row. A reader who drops what he holds opens again at
    /// this cursor and says that he holds nothing, where the feed takes that ([`holds_nothing_of`]), and passes every erase up
    /// to the head. Any other reads anew at `head` or later.
    Cut { head: u64 },
    /// The history stands and no erase ended the feed, but no page can tell this reader of a change at or below its cursor. It
    /// reads anew at `from` or later, in place of all that it holds.
    Reread { from: u64 },
    /// The reader reads anew at `at` or later, in place of all that it holds. A reader of labels gets this for every cause.
    Anew { at: u64 },
}

/// What a feed found that lets no page follow its cursor.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum WhyEnded {
    /// The history is whole from `readable` on, and not after the cursor.
    Unread { readable: u64 },
    /// An erase at or below the head took a row that the reader may hold, and no page can show it.
    Erased,
    /// A change at or below the cursor became known after it, and the feed goes on from `from`.
    Untold { from: u64 },
}

#[cfg(verus_keep_ghost)]
verus! {

/// The first whole commit at or after `at` that lies after the cursor.
pub open spec fn next_after(after: u64, inside: bool, at: u64) -> int {
    let next = if inside || after == u64::MAX { after as int } else { after + 1 };
    if at < next { next } else { at as int }
}

/// The cursor lies below the readable floor: what follows it is not all there.
pub open spec fn lies_below(after: u64, inside: bool, readable: u64) -> bool {
    after < readable || (inside && after == readable)
}

/// The reader can hold nothing that the erase at `at` took. It follows from before the first commit, or it held nothing when
/// its feed opened at the head `opened`, which had the erase.
pub open spec fn cannot_hold(after: u64, inside: bool, opened: Option<u64>, at: u64) -> bool {
    (after == 0 && !inside) || (opened matches Some(head) && at <= head)
}

impl FeedEnd {
    pub open spec fn position(self) -> u64 {
        match self {
            FeedEnd::Retired { floor } => floor,
            FeedEnd::Cut { head } => head,
            FeedEnd::Reread { from } => from,
            FeedEnd::Anew { at } => at,
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FeedEnd {
    /// The earliest version at which the reader reads again.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.position()))]
    pub fn at(self) -> u64 {
        match self {
            FeedEnd::Retired { floor } => floor,
            FeedEnd::Cut { head } => head,
            FeedEnd::Reread { from } => from,
            FeedEnd::Anew { at } => at,
        }
    }
}

/// How a feed ends at the cursor `after`, or `inside` that commit, on a history whose line ends at `head`. `whole` says that
/// its reader reads every row of every table that the feed follows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !whole ==> (out matches FeedEnd::Anew { at } && at == next_after(after, inside, head)),
    whole && why is Erased ==> (out matches FeedEnd::Cut { head: cut } && cut == next_after(after, inside, head)),
    whole ==> (why matches WhyEnded::Untold { from } ==>
        (out matches FeedEnd::Reread { from: again } && again == next_after(after, inside, from))),
    whole ==> (why matches WhyEnded::Unread { readable } ==>
        (lies_below(after, inside, readable) ==> (out matches FeedEnd::Retired { floor } && floor == readable))
        && (!lies_below(after, inside, readable)
            ==> (out matches FeedEnd::Reread { from } && from == next_after(after, inside, head)))),
))]
pub fn feed_end(whole: bool, after: u64, inside: bool, head: u64, why: WhyEnded) -> FeedEnd {
    if !whole {
        return FeedEnd::Anew { at: floor_after(after, inside, head) };
    }
    match why {
        WhyEnded::Erased => FeedEnd::Cut { head: floor_after(after, inside, head) },
        WhyEnded::Untold { from } => FeedEnd::Reread { from: floor_after(after, inside, from) },
        WhyEnded::Unread { readable } => {
            if after < readable || (inside && after == readable) {
                FeedEnd::Retired { floor: readable }
            } else {
                FeedEnd::Reread { from: floor_after(after, inside, head) }
            }
        }
    }
}

/// Whether a reader at the cursor cannot hold what the erase at `at` took. `opened` is the head at which its feed opened, if it
/// then held nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == cannot_hold(after, inside, opened, at)))]
pub fn holds_nothing_of(after: u64, inside: bool, opened: Option<u64>, at: u64) -> bool {
    if after == 0 && !inside { return true; }
    match opened {
        Some(head) => at <= head,
        None => false,
    }
}

/// The version at which the newest erase of a sample counts for a reader at the cap of the restore that `marker` records. A table
/// keeps one mark, so an erase above the marker can stand for an earlier one that the restore undid the batch of. `told_later`:
/// the feed that goes on after the marker ends at the mark, whichever sample was taken. Then an erase above the marker is no
/// erase of the undone interval. A feed that names no rows has no such end, and there the mark counts into the interval.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if told_later || newest < marker { newest } else { marker }),
))]
pub fn mark_counts_at(newest: u64, marker: u64, told_later: bool) -> u64 {
    if told_later || newest < marker { newest } else { marker }
}
