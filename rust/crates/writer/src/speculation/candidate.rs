//! A decision between its judgement at the speculative head and the append that records it.
//!
//! The record of a decision and its place in the pending queue must come from one candidate. So the record is a type of
//! its own here: [`UnpublishedDecision::of`] makes it, [`SpeculativeHead::stage_decided`] gives it out when the candidate
//! enters the queue, and an [`Append`] takes nothing else.

use super::*;
use rtdb_format_keys::log_record::ContinuingRecord;
use rtdb_tx::{log_entry::CapturedFrame, record_codec::{Entry, PreparedFrame}};
use rtdb_tx::replay::RecordedDecision;

use candidate_step::Fenced;

#[path = "candidate_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod candidate_step;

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
    /// The record, with the earliest fence of a history pin armed on the key of the decision.
    fenced: Fenced<RecordedDecision, Timestamp>,
}

impl HeadDecision {
    /// `record`, decided over `predecessor`. The metadata that the record stages has settled its pins already, so the fence is
    /// read from the metadata before it.
    fn over(predecessor: &DbHead, record: RecordedDecision) -> Self {
        let armed = predecessor.arm_fence(record.transaction().receipt().key.as_bytes()).map(|settling| settling.fence);
        Self { fenced: candidate_step::decided(record, armed) }
    }

    pub(crate) fn transaction(&self) -> &ResolvedTransact { self.fenced.record.transaction() }

    pub(crate) fn is_deferred(&self) -> bool { self.fenced.record.is_deferred() }

    pub(crate) fn body(&self) -> Option<&rtdb_history::Entry> { self.fenced.record.body() }

    /// The time from which no frame that holds this decision may carry a witness. A replay folds the witness first, and one at
    /// or past this time settles the key as refused, so the record would commit a request whose pins are freed.
    pub(crate) fn settles_before(&self) -> Option<Timestamp> { candidate_step::fence_of(&self.fenced) }

    /// Encodes a deferred body.
    pub(crate) fn materialize(self) -> Result<Self> {
        let (record, fence) = candidate_step::parted(self.fenced);
        Ok(Self { fenced: candidate_step::rewritten(record.materialize()?, fence) })
    }

    /// Seals the frame that carries this decision. The body moves into `entry`.
    pub(crate) async fn encode(
        self, frame: CapturedFrame, entry: &mut Entry<ContinuingRecord>,
    ) -> Result<(PreparedFrame, Self)> {
        let (record, fence) = candidate_step::parted(self.fenced);
        let (frame, record) = rtdb_tx::replay::encode_decided(frame, entry, record).await?;
        let (frame, fenced) = candidate_step::sealed(frame, record, fence);
        Ok((frame, Self { fenced }))
    }

    /// Settles the staging that this decision's erase releases, in the pending `batch` and in the record.
    pub(super) fn settle_erased_staging(
        self, batch: &mut StagedBatch, edit: rtdb_fold_persisted::history::StagingRootEdit,
    ) -> Result<Self> {
        let (record, fence) = candidate_step::parted(self.fenced);
        Ok(Self { fenced: candidate_step::rewritten(batch.settle_erased_staging(record, edit)?, fence) })
    }
}
