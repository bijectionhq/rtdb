use logkeeper_contract::{
    BatchSeal, CheckpointEvidence, IdentityVerifier, Lsn, Predecessor, SegmentGenesis,
};
use rtdb_history::writer_evidence::{BatchEnd, SealVerificationError, VerifiedSeal};

/// A Cold wake has no prior segment to roll from.
/// The installed genesis must reproduce all four fields of the plan for the selected Cold head.
pub(crate) fn matches_cold_install(
    genesis: &SegmentGenesis, base: Lsn, last_allowed: Lsn, predecessor: &Predecessor, masking: Lsn,
) -> bool {
    genesis.base == base && genesis.last_allowed == last_allowed
        && &genesis.predecessor == predecessor && genesis.masking_base == masking
}

/// The first failed continuity check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContinuityRefusal {
    OtherPredecessor,
    Gap,
    WrongMembers,
    MalformedGenesis,
    WrongEnd,
    BadSignature,
    BadSpan,
    Unfenced,
    BadCheckpoint,
    ResealMismatch,
    HeldBehind,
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
        &self, prior: &SegmentGenesis, held: Option<&BatchSeal>, verifier: Option<&dyn IdentityVerifier>,
    ) -> Result<BatchEnd, ContinuityRefusal>;
}

impl SegmentContinuation for SegmentGenesis {
    fn continuation_of(
        &self, prior: &SegmentGenesis, held: Option<&BatchSeal>, verifier: Option<&dyn IdentityVerifier>,
    ) -> Result<BatchEnd, ContinuityRefusal> {
        use ContinuityRefusal::*;

        // A live move changes the placement. Each writer binding is still
        // checked against its own pool below.
        if !self.db.same_database(&prior.db) || self.feed_key != prior.feed_key {
            return Err(OtherPredecessor);
        }
        let prior_header = prior.header();
        let prior_id = prior_header.id();
        let (end, final_seal) = match &self.predecessor {
            Predecessor::Segment { id, base, end, members, chain, seal, .. } => {
                if *id != prior_id || *base != prior.base {
                    return Err(OtherPredecessor);
                }
                if members != &prior.members {
                    return Err(WrongMembers);
                }
                (BatchEnd { segment: prior_id, last: *end, chain: *chain }, seal.as_ref())
            }
            Predecessor::Checkpoint(checkpoint) if checkpoint.genesis() == &prior_header && checkpoint.db.same_database(&prior.db) => {
                (BatchEnd { segment: prior_id, last: checkpoint.through, chain: checkpoint.chain }, None)
            }
            _ => return Err(OtherPredecessor),
        };
        if end.last.0.checked_add(1) != Some(self.base.0) {
            return Err(Gap);
        }
        let replication = verifier.map_or(logkeeper_contract::Replication::Standard, IdentityVerifier::replication);
        if !prior.well_formed_with_replication(replication) || !self.header().well_formed_with_replication(replication) {
            return Err(MalformedGenesis);
        }

        let verifier = verifier.ok_or(Unfenced)?;
        if !prior.verify_writer_binding(verifier) || !self.verify_writer_binding(verifier) {
            return Err(MalformedGenesis);
        }
        match &self.predecessor {
            Predecessor::Segment { fence, checkpoint, .. } => {
                let reached = match final_seal {
                    Some(seal) => VerifiedSeal::verify(prior, seal)?.end(),
                    None => BatchEnd::genesis(prior),
                };
                if reached != end || final_seal.is_some_and(|seal| seal.last < prior.base) {
                    return Err(WrongEnd);
                }
                if fence.check_for(prior_id, prior.predecessor_end(), &prior.members, verifier).ok()
                    != Some((end.last, end.chain, true))
                {
                    return Err(Unfenced);
                }
                if let Some(checkpoint) = checkpoint
                    && (!checkpoint.db.same_database(&self.db) || checkpoint.through > end.last
                        || checkpoint.verify_evidence(verifier).is_err())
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
                if checkpoint.last_masking != self.masking_base {
                    return Err(BadCheckpoint);
                }
            }
            _ => return Err(OtherPredecessor),
        }
        if let Some(held) = held {
            let held_end = VerifiedSeal::verify(prior, held)?.end();
            if held_end.last < end.last {
                return Err(HeldBehind);
            }
            if held_end != end || final_seal.is_some_and(|seal| !seal.reseals(held)) {
                return Err(ResealMismatch);
            }
        }
        Ok(end)
    }
}

#[cfg(test)]
mod tests;
