//! The cut that a database's log records may go through. Every call of the log
//! that destroys one takes a value resting on it, and checks its own
//! position, segment end or page against it.

#![allow(unexpected_cfgs)]

use logkeeper_contract::{Checkpoint, LogRef, Lsn};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A checkpoint that the root register selects and whose stored object holds exactly its cut.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct TrimCut { checkpoint: Checkpoint }

#[cfg(verus_keep_ghost)]
verus! {
/// The last position at or below `asked` that a checkpoint ending at `held` lets go.
// lean-link: trim_release = RTDB.System.Compose.TrimRelease.limit
pub open spec fn trim_limit(asked: nat, held: nat) -> nat {
    if asked < held { asked } else { held }
}

impl TrimCut {
    pub closed spec fn named(self) -> Checkpoint { self.checkpoint }
    pub open spec fn end(self) -> u64 { self.named().through.0 }
}
}

/// `opened` is the cut that the checkpoint's stored object holds. Nothing past it can be recovered from there, so an
/// object that holds another cut lets nothing go. The ledger's `collection::basis::Selected` calls this for a checkpoint
/// that the register selects.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_some() == (opened.0 == checkpoint.through.0),
    out matches Some(cut) ==> cut.named() == checkpoint,
))]
pub fn held(checkpoint: Checkpoint, opened: Lsn) -> Option<TrimCut> {
    if opened.0 != checkpoint.through.0 { return None; }
    Some(TrimCut { checkpoint })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TrimCut {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.named()))]
    pub fn checkpoint(&self) -> &Checkpoint { &self.checkpoint }

    /// Whether the records of `log_ref` through `through` may go.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.named().log_ref.identity() == log_ref.identity() && through.0 <= self.end()),
    ))]
    pub fn covers(&self, log_ref: &LogRef, through: Lsn) -> bool {
        self.checkpoint.log_ref.same_log(log_ref) && through.0 <= self.checkpoint.through.0
    }

    /// The last position at or below `most` whose record may go.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0 as nat == trim_limit(most.0 as nat, self.end() as nat),
    ))]
    pub fn limit(&self, most: Lsn) -> Lsn {
        if most.0 < self.checkpoint.through.0 { most } else { self.checkpoint.through }
    }
}
