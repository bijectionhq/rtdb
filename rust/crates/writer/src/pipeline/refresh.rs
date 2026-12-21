#![allow(unexpected_cfgs)]

//! Admission to replay and the physical position at an empty segment.

#[cfg(not(verus_keep_ghost))]
use rtdb_log::segment_log::replay_order;
#[cfg(verus_keep_ghost)]
use crate::replay_order;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A prefix strictly before the predecessor still has a gap.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (applied + 1 == base),
))]
pub(super) fn empty_at(applied: u64, base: u64) -> bool {
    matches!(replay_order::following(applied), Some(next) if next == base)
}

/// What a refresh does when the keepers report this writer's segment fenced.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(PartialEq, Eq))]
pub(super) enum Refresh {
    /// Withdraw the writer and keep the applied prefix.
    Read,
    /// A fenced prefix cannot establish receipt absence or the current masks.
    Current,
    /// An empty segment can still be named by the head when a keeper expires it.
    /// The upcoming append distinguishes expiry from a successor's pre-CAS fence.
    Write,
}

impl Refresh {
    /// A recovering writer cannot answer a current lookup. Only a writer
    /// already serving at entry can defer a fence decision to an append.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self {
            Refresh::Current if recovering => None,
            Refresh::Write if !serving => Some(Refresh::Read),
            _ => Some(self),
        },
    ))]
    pub(super) fn start(self, serving: bool, recovering: bool) -> Option<Self> {
        match self {
            Self::Current if recovering => None,
            Self::Write if !serving => Some(Self::Read),
            _ => Some(self),
        }
    }
}
