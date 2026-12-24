//! Evidence retained by or returned from a typed submission.

#![allow(unexpected_cfgs)]

use rtdb_value::hash::Digest;
use crate::submit::{AddResult, BoundGroup, Branch, Head, Refusal, RowDeadlineCancelled, RowDeadlineEdited};

/// What a transaction receipt says of an adapter submission beyond its cut.
/// An applied batch carries its original head, branch, the SHA-256 of its submit frame, its add results and its erasures.
/// A validation and an unrecorded refusal answer at the head and are never stored.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize))]
pub enum Evidence {
    Applied {
        head: Head,
        branch: Branch,
        batch_digest: Digest,
        adds: Vec<AddResult>,
        condition_adds: Vec<AddResult>,
        row_deadlines: Vec<RowDeadlineEdited>,
        cancelled: Vec<RowDeadlineCancelled>,
        erasures: Vec<[u8; 16]>,
        #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(default, skip_serializing_if = "Vec::is_empty"))]
        fit_denials: Vec<BoundGroup>,
        #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(default, skip_serializing_if = "Vec::is_empty"))]
        fences: Vec<crate::fence::FenceState>,
    },
    Refused(Refusal),
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(skip))]
    Validated { head: Head, branch: Branch, fences: Option<Vec<crate::fence::FenceState>> },
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(skip))]
    Unrecorded(Refusal),
}
