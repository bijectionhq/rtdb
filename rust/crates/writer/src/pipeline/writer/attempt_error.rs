//! What a failed append attempt says of its batch.
//!
//! `verification/verus/writer_upkeep` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The append attempt failure that the deadline port shares with its caller. `A` is what stopped the writer itself, and `S` is
/// an answer of the segment log.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AttemptError<A, S> {
    /// Nothing was sent, and a writer that serves at its prefix goes on without a recovery.
    BeforeAppend(A),
    /// The log holds none of the batch, and the writer recovers before it decides again.
    Local(A),
    /// The batch landed or may have, and what follows its append failed.
    Unresolved(A),
    /// The log holds none of the batch, by a refusal of it (Logkeeper API-v1 §5.2) or because nothing was sent.
    SegmentLog(S),
    /// The batch was sent and the log may hold some of it: a lost or short acknowledgement, or a group refused after an
    /// earlier group of the same batch committed. The error is the log's diagnostic and is never evidence that nothing
    /// landed, whatever refusal it names (`Fenced`, `PastEnd`, `Expired`, ...). Only the writer's recovery settles it.
    MayHold(S),
    /// The head may hold, or a late write may still give it, a deadline reservation whose group was not sent. The position
    /// is free again only once the writer's recovery has rolled the segment.
    Reserving(A),
}

#[cfg(verus_keep_ghost)]
verus! {

impl<A, S> AttemptError<A, S> {
    /// The attempt says that the log holds none of the batch.
    pub open spec fn excludes(self) -> bool { self is BeforeAppend || self is Local || self is SegmentLog }

    /// What stopped the attempt: the writer's own error, or the segment log's.
    pub open spec fn cause(self) -> (Option<A>, Option<S>) {
        match self {
            Self::BeforeAppend(why) | Self::Local(why) | Self::Unresolved(why) | Self::Reserving(why) => (Some(why), None),
            Self::SegmentLog(why) | Self::MayHold(why) => (None, Some(why)),
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<A, S> AttemptError<A, S> {
    /// The error of a batch the log may hold: no part of it says that the batch was refused.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        !out.excludes(),
        out.cause() == self.cause(),
        out is Reserving == self is Reserving,
    ))]
    pub(super) fn unresolved(self) -> Self {
        match self {
            Self::BeforeAppend(error) | Self::Local(error) | Self::Unresolved(error) => Self::Unresolved(error),
            Self::SegmentLog(error) | Self::MayHold(error) => Self::MayHold(error),
            Self::Reserving(error) => Self::Reserving(error),
        }
    }
}
