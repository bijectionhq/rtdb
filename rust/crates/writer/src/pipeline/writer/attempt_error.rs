//! What a failed append attempt says of its batch.
//!
//! `verification/verus/writer_upkeep` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The append attempt failure that the deadline port shares with its caller. `A` is what stopped the writer itself, and `S` is
/// an answer of the log.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AttemptError<A, S> {
    /// Nothing was sent, and a writer that serves at its prefix goes on without a recovery.
    BeforeAppend(A),
    /// The log holds none of the batch, and the writer recovers before it decides again.
    Local(A),
    /// The batch landed or may have, and what follows its append failed.
    Unresolved(A),
    /// The log holds none of the batch, by a refusal of it or because nothing was sent.
    Log(S),
    /// The batch was sent and the log may hold it. The error is the log's diagnostic and is never evidence that nothing
    /// landed, whatever refusal it names. Only the writer's recovery settles it.
    MayHold(S),
}

#[cfg(verus_keep_ghost)]
verus! {

impl<A, S> AttemptError<A, S> {
    /// The attempt says that the log holds none of the batch.
    pub open spec fn excludes(self) -> bool { self is BeforeAppend || self is Local || self is Log }

    /// What stopped the attempt: the writer's own error, or the log's.
    pub open spec fn cause(self) -> (Option<A>, Option<S>) {
        match self {
            Self::BeforeAppend(why) | Self::Local(why) | Self::Unresolved(why) => (Some(why), None),
            Self::Log(why) | Self::MayHold(why) => (None, Some(why)),
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<A, S> AttemptError<A, S> {
    /// Recovery needs the log diagnostic even when it cannot rule out a committed batch.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out {
            Some(why) => (*self).cause().1 == Some(*why),
            None => (*self).cause().1 is None,
        },
    ))]
    pub(super) fn log_refusal_step(&self) -> Option<&S> {
        match self {
            Self::Log(why) | Self::MayHold(why) => Some(why),
            Self::BeforeAppend(_) | Self::Local(_) | Self::Unresolved(_) => None,
        }
    }

    /// The error of a batch the log may hold: no part of it says that the batch was refused.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        !out.excludes(),
        out.cause() == self.cause(),
    ))]
    pub(super) fn unresolved(self) -> Self {
        match self {
            Self::BeforeAppend(error) | Self::Local(error) | Self::Unresolved(error) => Self::Unresolved(error),
            Self::Log(error) | Self::MayHold(error) => Self::MayHold(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::AttemptError;

    #[test]
    fn uncertainty_preserves_the_log_diagnostic_only_for_log_errors() {
        type Failure = AttemptError<u8, u8>;
        assert_eq!(Failure::Log(3).log_refusal_step(), Some(&3));
        assert_eq!(Failure::Log(3).unresolved().log_refusal_step(), Some(&3));
        assert_eq!(Failure::BeforeAppend(3).log_refusal_step(), None);
        assert_eq!(Failure::Local(3).unresolved().log_refusal_step(), None);
    }
}
