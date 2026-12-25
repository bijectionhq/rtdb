//! What one turn of a followed replica publishes to its readers.
//!
//! The replica counts keepers' answers without a loss certificate, so each position a reader can see was first kept as a
//! claim. The claim can be refused, for ever when a declared loss revoked the position. So the head readers see is always
//! the one the last kept claim covers, also when the replica stops following and asks for no claim any more.
//!
//! `verification/verus/replica_publication` mounts this file; the link area `replica_publication` proves `shows` and
//! `asks` equal to those of Lean `RTDB.Read.ReplicaPublication`, whose `readers_see_only_kept_positions` follows a replica
//! through any number of turns.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Publication {
    /// The folded head, whose position the kept claim covers.
    Folded,
    /// The folded head once a claim on its position is kept, and nothing if it is refused.
    Claimed,
    /// The head readers already see, with the replica's end or fault.
    Unchanged,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The folded head is shown without asking.
// lean-link: replica_publication = RTDB.Read.ReplicaPublication.shows
pub open spec fn shows(folded: u64, claimed: u64, stands: bool, follows: bool) -> bool {
    folded == claimed && (stands || !follows)
}

// lean-link: replica_publication = RTDB.Read.ReplicaPublication.asks
pub open spec fn asks(folded: u64, claimed: u64, stands: bool, follows: bool) -> bool {
    follows && !shows(folded, claimed, stands, follows)
}

}

/// `folded` is the position the follower applied and `claimed` the one its last claim was kept for. `stands`: that claim
/// need not be asked again yet. `follows`: the replica neither ended nor latched a fault, so it may ask.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Folded <==> shows(folded, claimed, stands, follows),
        out is Claimed <==> asks(folded, claimed, stands, follows),
))]
pub(super) fn publication(folded: u64, claimed: u64, stands: bool, follows: bool) -> Publication {
    if folded == claimed && (stands || !follows) {
        Publication::Folded
    } else if follows {
        Publication::Claimed
    } else {
        Publication::Unchanged
    }
}
