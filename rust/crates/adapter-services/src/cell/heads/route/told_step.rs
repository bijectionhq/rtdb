//! What a caller hears when a database or a feed did not answer. Verus area `directory_told`.
//!
//! An end is told only where one is recorded. What could not be read is told as such, and the caller asks again.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why the archive of a sealed database did not open.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Unopened {
    HoldExpired,
    Disposed,
    /// Nothing sealed the database.
    NotSealed,
    /// The registers say what became of it.
    Gone,
    /// Something could not be read.
    Unread,
}

/// What a read of the changes or the rows of a sealed database is told.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ArchiveTold {
    HoldExpired,
    Disposed,
    NoDecision,
    Gone,
    Error,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is HoldExpired <==> unopened is HoldExpired,
    out is Disposed <==> unopened is Disposed,
    out is NoDecision <==> unopened is NotSealed,
    out is Gone <==> unopened is Gone,
))]
pub(super) fn archive_told(unopened: Unopened) -> ArchiveTold {
    match unopened {
        Unopened::HoldExpired => ArchiveTold::HoldExpired,
        Unopened::Disposed => ArchiveTold::Disposed,
        Unopened::NotSealed => ArchiveTold::NoDecision,
        Unopened::Gone => ArchiveTold::Gone,
        Unopened::Unread => ArchiveTold::Error,
    }
}

/// Why the feed of a pool gave no page.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FeedFault {
    /// The keepers hold bytes that are not what was written.
    Corrupted,
    /// The keepers refused this node's own request as malformed.
    Malformed,
    /// The keepers do not let this node read the range.
    NotInScope,
    /// Any other answer of the keepers.
    Keeper,
}

/// What the caller of a feed is told.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FeedTold {
    IncompleteHistory,
    Internal,
    Forbidden,
    /// The caller gets the error of the keepers.
    Error,
}

/// Lost history is always told as lost, and a request that this node formed wrongly is told as its own fault.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is IncompleteHistory <==> fault is Corrupted,
    out is Internal <==> fault is Malformed,
    out is Forbidden <==> fault is NotInScope,
))]
pub(super) fn feed_told(fault: FeedFault) -> FeedTold {
    match fault {
        FeedFault::Corrupted => FeedTold::IncompleteHistory,
        FeedFault::Malformed => FeedTold::Internal,
        FeedFault::NotInScope => FeedTold::Forbidden,
        FeedFault::Keeper => FeedTold::Error,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_database_that_nothing_sealed_did_not_end() {
        assert_eq!(archive_told(Unopened::NotSealed), ArchiveTold::NoDecision);
    }
}

/// The three keeper protocol failures without an attached error.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is NotInScope <==> denied,
    out is Malformed <==> !denied && malformed,
    out is Corrupted <==> !denied && !malformed,
))]
pub(super) fn keeper_protocol_fault(denied: bool, malformed: bool) -> FeedFault {
    if denied { FeedFault::NotInScope } else if malformed { FeedFault::Malformed } else { FeedFault::Corrupted }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn keeper_faults_preserve_scope_and_integrity() {
    assert!(matches!(keeper_protocol_fault(true, false), FeedFault::NotInScope));
    assert!(matches!(keeper_protocol_fault(false, true), FeedFault::Malformed));
    assert!(matches!(keeper_protocol_fault(false, false), FeedFault::Corrupted));
}
