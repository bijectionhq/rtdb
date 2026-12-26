//! Which findings about the object itself survive a failure of its surroundings.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an error of a read says. A new error says [`Self::NotKnown`] until somebody decides here that it says more.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FailedRead {
    /// The store was asked and does not hold the thing.
    Absent,
    /// The thing is damaged, or its key was destroyed. No later read says more.
    Lost,
    /// Nothing. The read was stopped, refused or not answered, or something beside the thing has to be repaired first.
    NotKnown,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FailedRead {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if repairable { FailedRead::NotKnown } else { evidence },
    ))]
    pub(super) fn classify(repairable: bool, evidence: Self) -> Self {
        if repairable { Self::NotKnown } else { evidence }
    }

    /// Whether no later read can answer otherwise.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Absent || self is Lost)))]
    pub fn is_final(self) -> bool { !matches!(self, Self::NotKnown) }
}
