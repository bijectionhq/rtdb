use logkeeper_contract::{
    BatchSeal, CheckpointEvidence, EvidenceVerifier, Lsn, Predecessor, SegmentGenesis,
};
use rtdb_history::writer_evidence::{BatchEnd, SealVerificationError, VerifiedSeal};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod carried;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cold_install;

use carried::{Carried, carried_end, held_agrees};
pub use carried::ContinuityRefusal;

/// A Cold wake has no prior segment to roll from.
/// The installed genesis must reproduce all four fields of the plan for the selected Cold head.
pub(crate) fn matches_cold_install(
    genesis: &SegmentGenesis, base: Lsn, last_allowed: Lsn, predecessor: &Predecessor, masking: Lsn,
) -> bool {
    cold_install::same_plan(
        cold_install::Bounds { base: genesis.base.0, last_allowed: genesis.last_allowed.0, masking: genesis.masking_base.0 },
        cold_install::Bounds { base: base.0, last_allowed: last_allowed.0, masking: masking.0 },
        &genesis.predecessor == predecessor,
    )
}

impl From<SealVerificationError> for ContinuityRefusal {
    fn from(error: SealVerificationError) -> Self {
        match error {
            SealVerificationError::BadSignature => Self::BadSignature,
            SealVerificationError::BadSpan => Self::BadSpan,
        }
    }
}

/// Checks a successor against an independently held predecessor genesis.
pub trait SegmentContinuation {
    /// Verify the fenced end the successor carries against trusted keeper identities.
    /// When supplied, the held seal must reach the same end and match any carried final batch seal.
    /// `HeldBehind` identifies an authenticated end the held seal has yet to reach.
    fn continuation_of(
        &self, prior: &SegmentGenesis, held: Option<&BatchSeal>, verifier: Option<&dyn EvidenceVerifier>,
    ) -> Result<BatchEnd, ContinuityRefusal>;
}

impl SegmentContinuation for SegmentGenesis {
    fn continuation_of(
        &self, prior: &SegmentGenesis, held: Option<&BatchSeal>, verifier: Option<&dyn EvidenceVerifier>,
    ) -> Result<BatchEnd, ContinuityRefusal> {
        use ContinuityRefusal::*;

        // A live move changes the placement. Each writer binding is still
        // checked against its own pool below.
        if !carried::same_stream(self.db.same_database(&prior.db), self.feed_key == prior.feed_key) {
            return Err(OtherPredecessor);
        }
        let prior_header = prior.header();
        let prior_id = prior_header.id();
        // The carried end and the gap are decided by the verified `carried_end`.
        let (carried, final_seal) = match &self.predecessor {
            Predecessor::Segment { id, base, end, members, chain, seal, .. } => (
                Carried::Segment {
                    names_prior: *id == prior_id && *base == prior.base,
                    same_members: members == &prior.members,
                    end: end.0,
                    chain: *chain,
                },
                seal.as_ref(),
            ),
            Predecessor::Checkpoint(checkpoint) if checkpoint.genesis() == &prior_header && checkpoint.db.same_database(&prior.db) => {
                (Carried::Checkpoint { through: checkpoint.through.0, chain: checkpoint.chain }, None)
            }
            _ => (Carried::Other, None),
        };
        let (last, chain) = carried_end(carried, self.base.0)?;
        let end = BatchEnd { segment: prior_id, last: Lsn(last), chain };
        let replication = verifier.map_or(logkeeper_contract::Replication::Standard, |verifier| verifier.now().replication());
        // One log has one policy, so a predecessor of another one than its successor is damage.
        if replication.refuse_other(&self.members).is_err() { return Err(OtherReplication); }
        // The header alone omits the checkpoint carried by a wake or handover.
        // A bare terminal or split fence cannot supply either reference.
        if !prior.well_formed_with_replication(replication) || !self.well_formed_with_replication(replication) {
            return Err(MalformedGenesis);
        }

        let verifier = verifier.ok_or(Unfenced)?;
        if !prior.verify_kept_writer_binding(verifier) || !self.verify_kept_writer_binding(verifier) {
            return Err(MalformedGenesis);
        }
        match &self.predecessor {
            Predecessor::Segment { fence, checkpoint, .. } => {
                let reached = match final_seal {
                    Some(seal) => VerifiedSeal::verify(prior, seal)?.end(),
                    None => BatchEnd::genesis(prior),
                };
                if !carried::final_end(reached == end, final_seal.map(|seal| seal.last.0), prior.base.0) {
                    return Err(WrongEnd);
                }
                if fence.check_for(prior_id, prior.predecessor_end(), &prior.members, verifier).ok()
                    != Some((end.last, end.chain, true))
                {
                    return Err(Unfenced);
                }
                if let Some(checkpoint) = checkpoint
                    && checkpoint.verify_evidence(verifier).is_err()
                {
                    return Err(BadCheckpoint);
                }
            }
            Predecessor::Checkpoint(checkpoint) => {
                if !matches!(&checkpoint.evidence, CheckpointEvidence::Sealed { .. })
                    || checkpoint.verify_evidence(verifier).is_err()
                {
                    return Err(Unfenced);
                }
            }
            _ => return Err(OtherPredecessor),
        }
        if let Some(held) = held {
            let held_end = VerifiedSeal::verify(prior, held)?.end();
            let reseals = final_seal.is_none_or(|seal| seal.reseals(held));
            held_agrees(held_end.last.0, end.last.0, held_end == end, reseals)?;
        }
        Ok(end)
    }
}

#[cfg(test)]
mod tests;
