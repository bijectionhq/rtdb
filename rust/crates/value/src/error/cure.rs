//! The fact that a refusal names beside its kind, such as the greatest position that a request could name, and whether the
//! same request is refused each time.
//!
//! A caller that asks only what became of its request reads `OutcomeClass` in `storage.rs`, which takes the reason from the
//! fact and never from [`Repeat`].
//!
//! `verification/verus/error_table` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::timestamp::Timestamp;

/// How the caller can cure a refusal that its kind alone tells like a malformed request.
/// A refusal without one is not cured by a repeat, or this node does not know how.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum Remedy {
    /// The pin would end before it is held. No end before `earliest` is admitted any more.
    PinEndTooEarly { earliest: Timestamp },
    /// The settling of a hold came before its repeat. The next repeat finds no hold and places a new one.
    PinSettled,
    /// The token of a paged read is genuine, and its time is over.
    PageTokenExpired,
    /// The position is above the head, which can still reach it. `greatest` is the head, where the caller may know it.
    CutPastHead { greatest: Option<u64> },
    /// A restore only goes back. `greatest` is the last position that this order could name.
    RestorePastHead { greatest: u64 },
    /// The read asks for a cut before `floor`, which its own session must see, or the restore for one before the earliest
    /// version to which a restore still goes.
    CutBeforeFloor { floor: u64 },
    /// The database committed after the owner of its retention holds looked at them.
    HoldDecisionOutdated,
    /// The time in the retry key is ahead of the clock of the cell by more than the skew that it allows.
    KeyFromFuture,
    /// The cursor of a feed fits neither the feed nor the cut that the request names.
    CursorUnusable,
    /// The hold of a terminal seal is longer than the history policy of the cell allows.
    RetentionTooLong { greatest_seconds: u64 },
    /// The writer committed another order while it checked this one.
    PredecessorMoved,
    /// The declared stale-work bound of a founder is only raised.
    BoundLowered,
    /// A restore that nobody can finish hides the head, and the hold decision of the drop does not name it. `restore` is the
    /// digest of its order. `None` if the decision names one and none hides the head any more.
    HoldsOverRestore { restore: Option<[u8; 32]> },
}

/// What of a refused request the caller changes before it asks again.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Repeat {
    AsItIs,
    WithOtherValues,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Remedy {
    /// The same request can succeed later. Every other remedy names a value that the caller has to change.
    pub open spec fn cured_as_it_is(self) -> bool {
        self is PinSettled || self is CutPastHead || self is KeyFromFuture || self is PredecessorMoved
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Remedy {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out is AsItIs) == self.cured_as_it_is()))]
    pub fn repeat(self) -> Repeat {
        match self {
            Self::PinSettled | Self::CutPastHead { .. } | Self::KeyFromFuture | Self::PredecessorMoved => Repeat::AsItIs,
            Self::PinEndTooEarly { .. } | Self::PageTokenExpired | Self::RestorePastHead { .. } | Self::CutBeforeFloor { .. }
            | Self::HoldDecisionOutdated | Self::CursorUnusable | Self::RetentionTooLong { .. } | Self::BoundLowered
            | Self::HoldsOverRestore { .. } => {
                Repeat::WithOtherValues
            }
        }
    }
}
