//! The permission to destroy log records, held by every call of this crate that does.

use logkeeper_contract::{Checkpoint, DbRef, Lsn, NamedCheckpoint, ReadResult, RootFetch};

use crate::{DatabaseLog, TrimCut};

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
}

impl TrimBasis {
    pub fn checkpoint(&self) -> &Checkpoint { self.named.checkpoint() }

    pub fn named(&self) -> &NamedCheckpoint { &self.named }

    /// Whether `db`'s records through `through` may go.
    pub fn covers(&self, db: &DbRef, through: Lsn) -> bool { self.cut.covers(db, through) }

    /// The last position at or below `most` whose record may go.
    pub fn limit(&self, most: Lsn) -> Lsn { self.cut.limit(most) }
}

impl DatabaseLog {
    /// Completes the ledger's decision: Logkeeper verifies the evidence and the stored root of `cut`'s checkpoint and finds
    /// it on the chain that the public head names.
    pub async fn confirm_trim(&self, cut: TrimCut, roots: &dyn RootFetch) -> ReadResult<TrimBasis> {
        let named = self.name_checkpoint(cut.checkpoint(), roots).await?;
        Ok(TrimBasis { cut, named })
    }
}
