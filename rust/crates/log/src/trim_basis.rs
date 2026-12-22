//! The permission to destroy log records, held by every call of this crate that does.

use logkeeper_contract::{Checkpoint, DbRef, Lsn, NamedCheckpoint, ReadResult, RootFetch, SegmentRef};

use uuid::Uuid;

use crate::{DatabaseLog, ReleasedRecord, TrimCut};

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

    /// Lets `segment`'s record at `at` go, if the segment's id is that of its genesis and the cut covers the record.
    pub(crate) fn release(&self, segment: &SegmentRef, at: Lsn) -> Option<ReleasedRecord> {
        if segment.consistent() { self.cut.release(segment.db(), at) } else { None }
    }

    /// The last position at or below `most` whose record may go.
    pub fn limit(&self, most: Lsn) -> Lsn { self.cut.limit(most) }
}

/// The archive accounts for every record of `database`'s own log through a position, in whichever segment it lies.
///
/// This crate cannot see the archive's index, so [`Self::by_archive`] takes that on trust. Only the ledger's
/// `Archive::accounted_below` calls it, and a source rule refuses any other caller. It stays good: a pack goes only once
/// nothing needs its frames (Lean `System.DroppedRecord.account_lasts`).
#[derive(Clone, Copy, Debug)]
pub struct AccountedHistory { database: Uuid, through: Lsn }

impl AccountedHistory {
    pub fn by_archive(database: Uuid, through: Lsn) -> Self { Self { database, through } }

    pub fn covers(&self, database: Uuid, through: Lsn) -> bool { self.database == database && through <= self.through }
}

impl DatabaseLog {
    /// Completes the ledger's decision: Logkeeper verifies the evidence and the stored root of `cut`'s checkpoint and finds
    /// it on the chain that the public head names.
    pub async fn confirm_trim(&self, cut: TrimCut, roots: &dyn RootFetch) -> ReadResult<TrimBasis> {
        let named = self.name_checkpoint(cut.checkpoint(), roots).await?;
        Ok(TrimBasis { cut, named })
    }
}
