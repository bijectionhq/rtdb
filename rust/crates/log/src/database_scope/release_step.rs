//! Which keepers still owe the bytes of a segment, and how a walk down a chain ends.
//!
//! `verification/verus/release_walk` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a segment on the way down says of the live keys of this pool.
pub(super) enum Seen {
    /// Its key is gone, and so are the keys of all older ones, because drops go from the oldest segment up.
    AllGone,
    /// It is a segment of this pool with a key.
    Kept,
    Older,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is AllGone <==> tombstoned,
        out is Kept <==> !tombstoned && own_pool,
))]
pub(super) fn seen(tombstoned: bool, own_pool: bool) -> Seen {
    if tombstoned { Seen::AllGone } else if own_pool { Seen::Kept } else { Seen::Older }
}

/// The reply of a keeper that did not settle a member's duty.
#[derive(Clone, Copy)]
pub(super) enum Reply {
    Silent,
    /// A signed drop. It names the store that signed it.
    Signed { same_store: bool },
    Other,
}

/// Whether the reply can come from the exact store of the member. One that replaced it says that the member's store is gone
/// from that keeper.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match reply { Reply::Silent => false, Reply::Signed { same_store } => same_store, Reply::Other => true },
))]
pub(super) fn answered(reply: Reply) -> bool {
    match reply {
        Reply::Silent => false,
        Reply::Signed { same_store } => same_store,
        Reply::Other => true,
    }
}

pub(super) enum Ask {
    Asks,
    /// The request names a segment that was not shown as dropped, or a member that the segment never had.
    Mismatch,
    /// Nodes of another pool ask.
    OtherPool,
}

/// Whether this node may ask keepers to drop the bytes of a segment. `erased` says that the deletion of the key that was
/// shown is that of this segment of this database, and `members` that every keeper to ask is one of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Asks <==> erased && members && own_keepers,
        out is Mismatch <==> !erased || !members,
))]
pub(super) fn may_ask(erased: bool, members: bool, own_keepers: bool) -> Ask {
    if !erased || !members { Ask::Mismatch } else if own_keepers { Ask::Asks } else { Ask::OtherPool }
}

/// Whether a segment that only its successor names can end at `through`. An empty one ends right before its base.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (through < u64::MAX && base <= through + 1)))]
pub(super) fn ends_after_base(base: u64, through: u64) -> bool {
    through < u64::MAX && base <= through + 1
}

/// Whether two names of a segment's keepers ask the same members to let go of the same bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_database && same_segment && same_members && same_issue)))]
// lean-link: keeper_round = RTDB.Log.KeeperRound.sameDuty
pub(super) fn same_duty(same_database: bool, same_segment: bool, same_members: bool, same_issue: bool) -> bool {
    same_database && same_segment && same_members && same_issue
}

/// How a history ended.
#[derive(Clone, Copy)]
pub(super) enum Ended {
    /// By a terminal seal of an open segment.
    Opened,
    /// By a terminal seal of a parked head.
    Parked,
    Split,
    Lost,
}

/// What an End stands on.
#[derive(Clone, Copy)]
pub(super) enum Rests {
    Nothing,
    /// The history of another database up to `cap`.
    Fork { cap: u64 },
    /// `own` says that the checkpoint is of the database that ended.
    Checkpoint { own: bool, through: u64 },
    Lost,
}

/// Which segment of an ended database is its newest.
pub(super) enum Newest {
    /// The one that the seal ended.
    Last,
    /// The one of the checkpoint.
    OfCheckpoint,
    /// The one that was declared lost.
    OfLoss,
    /// It never had one.
    Never,
    /// The End doesn't say, so nothing may be concluded about its keys.
    Unconfirmed,
}

/// The checked head must end exactly where the history was given up.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        observed != end ==> out is Unconfirmed,
        out is Last <==> observed == end && ended is Opened,
        out is OfLoss <==> observed == end && ended is Lost && rests is Lost,
        out is OfCheckpoint <==> observed == end && (ended is Parked || ended is Split)
            && rests == (Rests::Checkpoint { own: true, through: end }),
        out is Never <==> observed == end && ended is Parked
            && ((rests is Nothing && end == 0) || rests == (Rests::Fork { cap: end })),
))]
pub(super) fn newest(ended: Ended, rests: Rests, end: u64, observed: u64) -> Newest {
    if observed != end { return Newest::Unconfirmed; }
    match (ended, rests) {
        (Ended::Opened, _) => Newest::Last,
        (Ended::Lost, Rests::Lost) => Newest::OfLoss,
        (Ended::Parked, Rests::Nothing) => if end == 0 { Newest::Never } else { Newest::Unconfirmed },
        (Ended::Parked, Rests::Fork { cap }) => if cap == end { Newest::Never } else { Newest::Unconfirmed },
        (Ended::Parked | Ended::Split, Rests::Checkpoint { own, through }) =>
            if own && through == end { Newest::OfCheckpoint } else { Newest::Unconfirmed },
        _ => Newest::Unconfirmed,
    }
}

/// An opened segment has to cover the end of its predecessor in this database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_database && predecessor_end <= through,
))]
pub(super) fn local_extent(same_database: bool, predecessor_end: u64, through: u64) -> bool {
    same_database && through >= predecessor_end
}

/// A keeper's successful read must match every coordinate the successor named.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if named == found && base == start && same_members { Some(segment) } else { None },
))]
pub(super) fn predecessor<T>(
    named: u128, base: u64, found: u128, start: u64, same_members: bool, segment: T,
) -> Option<T> {
    if found == named && start == base && same_members { Some(segment) } else { None }
}

/// Only the owning pool can inspect or release this database's segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_database && same_pool { port } else { None },
))]
pub(super) fn inspection<T>(port: Option<T>, same_database: bool, same_pool: bool) -> Option<T> {
    if same_database && same_pool { port } else { None }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_release_requires_the_observed_end_and_the_named_predecessor() {
        let basis = Rests::Checkpoint { own: true, through: 7 };
        assert!(matches!(newest(Ended::Split, basis, 7, 7), Newest::OfCheckpoint));
        assert!(matches!(newest(Ended::Split, basis, 7, 8), Newest::Unconfirmed));
        assert!(matches!(newest(Ended::Opened, basis, 7, 6), Newest::Unconfirmed));
        assert!(local_extent(true, u64::MAX, u64::MAX));
        assert!(!local_extent(false, 0, u64::MAX));
        assert!(!local_extent(true, 8, 7));
        assert_eq!(predecessor(9, 3, 9, 3, true, 42), Some(42));
        assert_eq!(predecessor(9, 3, 8, 3, true, 42), None);
        assert_eq!(predecessor(9, 3, 9, 4, true, 42), None);
        assert_eq!(predecessor(9, 3, 9, 3, false, 42), None);
    }
}
