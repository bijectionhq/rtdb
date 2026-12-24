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
        let decision = HeadDecision::over(&predecessor, decision);
        Ok(Self { generation, predecessor, pending, footprint, decision })
    }

    pub(crate) fn cut(&self) -> Cut { self.pending.cut() }

    pub(crate) fn write(&self) -> &StagedWrite { self.pending.write() }

    pub(crate) fn transaction(&self) -> &ResolvedTransact { self.decision.transaction() }
}

/// The record of a decision that the speculative head made. It is not `Clone`, so one decision reaches one append.
#[must_use]
pub(crate) struct HeadDecision {
    record: RecordedDecision,
    /// The earliest fence of a history pin armed on the key of the decision.
    settles_before: Option<Timestamp>,
}

impl HeadDecision {
    /// `record`, decided over `predecessor`. The metadata that the record stages has settled its pins already, so the fence is
    /// read from the metadata before it.
    fn over(predecessor: &DbHead, record: RecordedDecision) -> Self {
        let settles_before = predecessor.arm_fence(record.transaction().receipt().key.as_bytes()).map(|armed| armed.fence);
        Self { record, settles_before }
    }

    pub(crate) fn transaction(&self) -> &ResolvedTransact { self.record.transaction() }

    pub(crate) fn is_deferred(&self) -> bool { self.record.is_deferred() }

    pub(crate) fn body(&self) -> Option<&rtdb_history::Entry> { self.record.body() }

    /// The time from which no frame that holds this decision may carry a witness. A replay folds the witness first, and one at
    /// or past this time settles the key as refused, so the record would commit a request whose pins are freed.
    pub(crate) fn settles_before(&self) -> Option<Timestamp> { self.settles_before }

    /// Encodes a deferred body.
    pub(crate) fn materialize(self) -> Result<Self> { Ok(Self { record: self.record.materialize()?, ..self }) }

    /// Seals the frame that carries this decision. The body moves into `entry`.
    pub(crate) async fn encode(
        self, frame: CapturedFrame, entry: &mut Entry<ContinuingRecord>,
    ) -> Result<(PreparedFrame, Self)> {
        let (frame, record) = rtdb_tx::log_entry::encode_decided(frame, entry, self.record).await?;
        Ok((frame, Self { record, settles_before: self.settles_before }))
    }

    /// Settles the staging that this decision's erase releases, in the pending `batch` and in the record.
    pub(super) fn settle_erased_staging(
        self, batch: &mut StagedBatch, edit: rtdb_fold_persisted::history::StagingRootEdit,
    ) -> Result<Self> {
        Ok(Self { record: batch.settle_erased_staging(self.record, edit)?, ..self })
    }
}
