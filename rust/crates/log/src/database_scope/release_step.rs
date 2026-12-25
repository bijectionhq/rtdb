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
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_database && same_segment && same_members)))]
pub(super) fn same_duty(same_database: bool, same_segment: bool, same_members: bool) -> bool {
    same_database && same_segment && same_members
}
