//! A decision between its judgement at the speculative head and the append that records it.
//!
//! The record of a decision and its place in the pending queue must come from one candidate. So the record is a type of
//! its own here: [`UnpublishedDecision::of`] makes it, [`SpeculativeHead::stage_decided`] gives it out when the candidate
//! enters the queue, and an [`Append`] takes nothing else.

use super::*;
use rtdb_format::log_record::ContinuingRecord;
use rtdb_log::segment_log::{CapturedFrame, Entry, PreparedFrame};
use rtdb_tx::replay::RecordedDecision;

/// A decision still private to the ordering call, with all the state needed for its installation.
#[must_use]
pub(crate) struct UnpublishedDecision {
    pub(super) generation: SpeculativeGeneration,
    pub(super) predecessor: Arc<DbHead>,
    pub(super) pending: InFlight,
    pub(super) footprint: ReadFootprint,
    pub(super) decision: HeadDecision,
}

impl UnpublishedDecision {
    pub(super) fn of(
        generation: SpeculativeGeneration, predecessor: Arc<DbHead>, identity: TxKey, prepared: PreparedAppend,
        footprint: ReadFootprint,
    ) -> Result<Self> {
        let cut = prepared.cut();
        let meta = Arc::clone(prepared.meta());
        let (batch, decision) = StagedBatch::from_decision(prepared)?;
        let pending = InFlight::new(cut, identity, batch, meta);
        Ok(Self { generation, predecessor, pending, footprint, decision: HeadDecision(decision) })
    }

    pub(crate) fn cut(&self) -> Cut { self.pending.cut() }

    pub(crate) fn write(&self) -> &StagedWrite { self.pending.write() }

    pub(crate) fn transaction(&self) -> &ResolvedTransact { self.decision.transaction() }
}

/// The record of a decision that the speculative head made. It is not `Clone`, so one decision reaches one append.
#[must_use]
pub(crate) struct HeadDecision(RecordedDecision);

impl HeadDecision {
    pub(crate) fn transaction(&self) -> &ResolvedTransact { self.0.transaction() }

    pub(crate) fn is_deferred(&self) -> bool { self.0.is_deferred() }

    pub(crate) fn body(&self) -> Option<&rtdb_history::Entry> { self.0.body() }

    /// Encodes a deferred body.
    pub(crate) fn materialize(self) -> Result<Self> { self.0.materialize().map(Self) }

    /// Seals the frame that carries this decision. The body moves into `entry`.
    pub(crate) async fn encode(
        self, frame: CapturedFrame, entry: &mut Entry<ContinuingRecord>,
    ) -> Result<(PreparedFrame, Self)> {
        let (frame, decision) = rtdb_tx::log_entry::encode_decided(frame, entry, self.0).await?;
        Ok((frame, Self(decision)))
    }

    /// Settles the staging that this decision's erase releases, in the pending `batch` and in the record.
    pub(super) fn settle_erased_staging(
        self, batch: &mut StagedBatch, edit: rtdb_fold_persisted::history::StagingRootEdit,
    ) -> Result<Self> {
        batch.settle_erased_staging(self.0, edit).map(Self)
    }
}
