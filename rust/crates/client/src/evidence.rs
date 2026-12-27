//! What the handles of `rtdb_client_api` rest on: the checks of a reply under an authority that the caller holds itself.
use std::sync::Arc;

use rtdb_adapter_api::{
    data::v1::{self as proto, submit_reply::Outcome},
    evidence::{certificate::PageRecord, cut::CutStanding, reply::ReplyVerifier, request::DecisionRequest},
};
use rtdb_client_api::{CommitReceipt, CutRecord, VerifiedCut};
use rtdb_history::certificate::EvidenceVerifier;
use rtdb_trust::receipt_namespace::OwnerId;
use rtdb_value::{
    coord::{Cut, DatabaseId, TimedCut},
    error::Anomaly,
    timestamp::Timestamp,
};

/// Whom the caller believes about the writers of a cell. It comes from the installation, and never from a reply.
pub struct WriterEvidence {
    pub cell: String,
    /// The authority that certifies the writers of `cell`.
    pub writers: Arc<dyn EvidenceVerifier>,
    /// Under whose name the submissions of the handle are decided. A decision of anyone else does not verify.
    pub owner: OwnerId,
}

impl WriterEvidence {
    fn verifier(&self, id: DatabaseId) -> ReplyVerifier<'_> { ReplyVerifier::new(&self.cell, id.0, &*self.writers) }

    /// Verifies the record at the cut of a page. `cut` is that cut, decoded.
    pub(crate) fn page(&self, id: DatabaseId, cut: TimedCut, page: &proto::ReadPage) -> Result<VerifiedCut, Anomaly> {
        let verifier = self.verifier(id);
        let record = match verifier.page_record(page).map_err(unproven)? {
            PageRecord::Empty => CutRecord::Empty,
            PageRecord::Frame { digest, signs_time } => CutRecord::Frame { digest, signs_time },
            PageRecord::Birth { digest, .. } => CutRecord::Birth { digest },
        };
        // A follower has no signature for a cut that the caller named, and leaves it out. One that is there has to hold.
        let committed = match &page.signed_cut {
            Some(_) => verifier.read_page(page, None).map_err(unproven)?.standing == CutStanding::Committed,
            None => false,
        };
        Ok(VerifiedCut::new(cut, record, committed))
    }

    /// Verifies the record of a decision. `None` for an answer that claims no record, and for one whose record is erased.
    pub(crate) fn decision(
        &self, id: DatabaseId, request: &DecisionRequest, reply: &proto::SubmitReply,
    ) -> Result<Option<CommitReceipt>, Anomaly> {
        let (verifier, owner) = (self.verifier(id), self.owner.into_bytes());
        let commitment = match &reply.outcome {
            Some(Outcome::Applied(applied)) if applied.batch_digest.is_empty() => {
                // The fences stood already. An answer that lost its record on the way does not pass for this.
                let _ = verifier.unrecorded(reply).map_err(unproven)?;
                return Ok(None);
            }
            Some(Outcome::Applied(applied)) => verifier.applied(applied, &owner, request),
            Some(Outcome::ErasedLate(late)) => verifier.erased_late(late, &owner, request),
            Some(Outcome::Refusal(refusal)) if refusal.recorded_cut.is_some() => {
                verifier.refused(reply, &owner, request).map(|(_, commitment)| commitment)
            }
            Some(Outcome::AnswerErased(_)) => {
                let _ = verifier.erased(reply).map_err(unproven)?;
                return Ok(None);
            }
            Some(Outcome::Refusal(_) | Outcome::Validated(_) | Outcome::Decided(_)) | None => return Ok(None),
        }.map_err(unproven)?;
        let opening = commitment.opening();
        let cut = TimedCut { basis: Cut::new(id.0, opening.version), system_time: Timestamp(opening.time) };
        Ok(Some(CommitReceipt::new(cut, opening.header_digest, commitment.evidence())))
    }
}

/// A reply that does not prove what it says. It settles nothing.
fn unproven(anomaly: Anomaly) -> Anomaly { anomaly.with_prior_use_unknown() }
