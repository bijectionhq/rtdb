//! The permission to destroy log records, held by every call of this crate that does.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "trim_basis_step.rs"]
mod trim_basis_step;

use logkeeper_contract::{Checkpoint, LogRef, Lsn, NamedCheckpoint, ReadResult, SegmentRef};
use crate::release_evidence::TrimCut;

use crate::{DatabaseLog, ReleasedRecord, proven_root::ProvenRoot};

/// The durable checkpoint that log records are let go below. It joins the ledger's decision ([`TrimCut`]) to Logkeeper's own
/// permission to reclaim ([`NamedCheckpoint`]).
///
/// `rtdb_reclaim_ledger::collection::CollectionRecords::trim_basis` is the one decision that ends in this value.
/// [`crate::segment_log::SegmentLog::puncture_frame`], [`DatabaseLog::drop_covered_segment`] and
/// [`DatabaseLog::authorize_pre_barrier_retirement`] take it, so none of them can outrun recovery. It stays good however
/// late the deletion lands: a covered root always answers for the records through [`Self::checkpoint`]'s cut (Lean
/// `System.PublishedPoint.published_point`).
#[derive(Clone)]
pub struct TrimBasis {
    cut: TrimCut,
    named: NamedCheckpoint,
    root: ProvenRoot,
}

impl TrimBasis {
    pub fn checkpoint(&self) -> &Checkpoint { self.named.checkpoint() }

    pub fn named(&self) -> &NamedCheckpoint { &self.named }

    /// The proof that the root of [`Self::checkpoint`] was read back.
    pub fn root(&self) -> &ProvenRoot { &self.root }

    /// Whether the records of `log` through `through` may go.
    pub fn covers(&self, log: &LogRef, through: Lsn) -> bool { self.cut.covers(log, through) }

    /// Lets `segment`'s record at `at` go, if the segment's id is that of its genesis and the cut covers the record.
    pub(crate) fn release(&self, segment: &SegmentRef, at: Lsn) -> Option<ReleasedRecord> {
        ReleasedRecord::of(&self.cut, segment.consistent(), segment.log_ref(), at)
    }

    /// The last position at or below `most` whose record may go.
    pub fn limit(&self, most: Lsn) -> Lsn {
        Lsn(trim_basis_step::limit(most.0, self.cut.checkpoint().through.0))
    }
}

impl DatabaseLog {
    /// Completes the ledger's decision: Logkeeper verifies the evidence and the stored root of `cut`'s checkpoint and finds
    /// it on the chain that the public head names. Only the ledger can make a [`TrimCut`], and `TrimBasis` never gives its
    /// own back, so no other caller has one to pass.
    pub async fn confirm_trim(
        &self, cut: TrimCut, root: &ProvenRoot, unheld: &dyn logkeeper_contract::UnheldSource,
    ) -> ReadResult<TrimBasis> {
        let named = self.name_checkpoint_past(cut.checkpoint(), root, unheld).await?;
        Ok(TrimBasis { cut, named, root: root.clone() })
    }
}
