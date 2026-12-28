//! Which event the standing of a database takes, and which record may stand or reserve a loss.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a record has to hold beside the end of its database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum EndNeeds {
    /// The database lives, or was never born.
    None,
    /// The order of a drop or of a terminal decision.
    Order,
    /// What the log gave for a declared loss.
    Proof,
}

/// Whether a standing takes an event that comes without evidence. A reserved loss admits no other decision, and no event alone
/// ends a database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!reserved && !ends),
))]
pub(super) fn takes(reserved: bool, ends: bool) -> bool {
    !reserved && !ends
}

/// Whether a proof of `bytes` bytes, whose cursor ends at `through`, is of the loss that was reserved at `reserved`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_database && through == reserved && of_loss && bytes > 0),
))]
pub(super) fn proves_loss(same_database: bool, through: u64, reserved: u64, of_loss: bool, bytes: usize) -> bool {
    same_database && through == reserved && of_loss && bytes > 0
}

/// Whether a record holds exactly the evidence that its standing `needs`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (proven == (needs is Proof) && ordered == (needs is Order)),
))]
pub(super) fn is_evidenced(needs: EndNeeds, proven: bool, ordered: bool) -> bool {
    match needs {
        EndNeeds::None => !proven && !ordered,
        EndNeeds::Order => !proven && ordered,
        EndNeeds::Proof => proven && !ordered,
    }
}

/// The revision after `revision`, `None` where none is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(next) => next == revision + 1, None => revision == u64::MAX },
))]
pub(super) fn next_revision(revision: u64) -> Option<u64> {
    if revision < u64::MAX { Some(revision + 1) } else { None }
}

/// Whether a record read under a database's key is that of the database. The first revision is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_database && revision > 0),
))]
pub(super) fn is_addressed(same_database: bool, revision: u64) -> bool {
    same_database && revision != 0
}

/// Whether a loss may be reserved: once, with an order of `order` bytes, and for a successor other than the database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!reserved && order > 0 && !succeeds_itself),
))]
pub(super) fn may_reserve(reserved: bool, order: usize, succeeds_itself: bool) -> bool {
    !reserved && order > 0 && !succeeds_itself
}

/// Whether a recorded writer is that of the log generation that was read. The epoch alone does not name a generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (recorded == observed && same_id),
))]
pub(super) fn same_generation(recorded: u64, observed: u64, same_id: bool) -> bool {
    recorded == observed && same_id
}

/// Whether what a writer recorded at the end `recorded` is of a log that is parked at `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> recorded == through))]
pub(super) fn is_parked_at(recorded: u64, through: u64) -> bool {
    recorded == through
}

/// Whether the writer at the epoch `next` may be recorded after the last one, at the epoch `last`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!ended && last <= next),
))]
pub(super) fn may_seat(ended: bool, last: u64, next: u64) -> bool {
    !ended && last <= next
}

#[test]
fn an_older_writer_never_replaces_a_newer_one() {
    assert!(may_seat(false, 4, 5) && may_seat(false, 4, 4) && may_seat(false, 0, 1));
    assert!(!may_seat(false, 5, 4) && !may_seat(true, 0, 1));
    assert!(same_generation(4, 4, true) && !same_generation(4, 5, true) && !same_generation(4, 4, false));
}
