//! What a caller hears when a database or a feed did not answer. Verus area `directory_told`.
//!
//! An end is told only where one is recorded. What could not be read is told as such, and the caller asks again.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why the archive of a sealed database did not open.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

/// What a list of pending deadlines is told.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum DuesTold {
    /// The database ended, and its deadlines with it.
    Ended,
    Gone,
    Error,
    /// The caller asks again and learns nothing else.
    AskAgain,
}

/// A caller that does not see `every_row` gets no error of the read, because an error can name a row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ended <==> unopened is HoldExpired || unopened is Disposed,
    out is Gone <==> unopened is Gone,
    out is Error <==> unopened is Unread && every_row,
))]
pub(super) fn dues_told(unopened: Unopened, every_row: bool) -> DuesTold {
    match unopened {
        Unopened::HoldExpired | Unopened::Disposed => DuesTold::Ended,
        Unopened::Gone => DuesTold::Gone,
        Unopened::Unread if every_row => DuesTold::Error,
        Unopened::Unread | Unopened::NotSealed => DuesTold::AskAgain,
    }
}

/// Why the feed of a pool gave no page.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum FeedFault {
    /// The caller asked for a span that the feed cannot replay.
    Span,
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
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum FeedTold {
    InvalidRequest,
    IncompleteHistory,
    Internal,
    Forbidden,
    /// The caller gets the error of the keepers.
    Error,
}

/// Only a caller's own mistake is told as one, and lost history is always told as lost.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is InvalidRequest <==> fault is Span,
    out is IncompleteHistory <==> fault is Corrupted,
    out is Internal <==> fault is Malformed,
    out is Forbidden <==> fault is NotInScope,
))]
pub(super) fn feed_told(fault: FeedFault) -> FeedTold {
    match fault {
        FeedFault::Span => FeedTold::InvalidRequest,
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
        assert_eq!(dues_told(Unopened::NotSealed, true), DuesTold::AskAgain);
        assert_eq!(archive_told(Unopened::NotSealed), ArchiveTold::NoDecision);
    }
}
