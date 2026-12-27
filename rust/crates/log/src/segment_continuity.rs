use {logkeeper_contract::{BatchSeal, CheckpointEvidence, EvidenceVerifier, Lsn}, logkeeper_proto::{KeptGenesisError, Predecessor, SegmentGenesis}};
use rtdb_frame_evidence::writer_evidence::{BatchEnd, SealVerificationError, VerifiedSeal};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod carried;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cold_install;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod prior_step;

use carried::{Carried, carried_end, held_agrees};
pub use carried::ContinuityRefusal;

/// A wake has no prior segment to roll from.
/// The installed genesis must reproduce every field of the plan for the selected sealed head.
pub(crate) fn matches_cold_install(
    genesis: &SegmentGenesis, base: Lsn, last_allowed: Lsn, predecessor: &Predecessor,
) -> bool {
    cold_install::same_plan(
        cold_install::Bounds { base: genesis.base.0, last_allowed: genesis.last_allowed.0 },
        cold_install::Bounds { base: base.0, last_allowed: last_allowed.0 },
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
        if !carried::same_stream(self.log_ref.same_log(&prior.log_ref), self.feed_key == prior.feed_key) {
            return Err(OtherPredecessor);
        }
        let (end, final_seal) = predecessor_end(self, prior)?;
        let verifier = verifier.ok_or(Unfenced)?;
        authenticate_roll(self, prior, verifier)?;
        if let Some(held) = held {
            let held_end = VerifiedSeal::verify(prior, held)?.end();
            let reseals = final_seal.is_none_or(|seal| seal.reseals(held));
            held_agrees(held_end.last.0, end.last.0, held_end == end, reseals)?;
        }
        Ok(end)
    }
}

fn predecessor_end<'a>(
    successor: &'a SegmentGenesis, prior: &SegmentGenesis,
) -> Result<(BatchEnd, Option<&'a BatchSeal>), ContinuityRefusal> {
    let prior_header = prior.header();
    let prior_id = prior_header.id();
    // The carried end and the gap are decided by the verified `carried_end`.
    let (carried, final_seal) = match &successor.predecessor {
        Predecessor::Segment { id, base, end, members, chain, seal, .. } => (
            Carried::Segment {
                names_prior: prior_step::names_prior(id.0, prior_id.0, base.0, prior.base.0),
                same_members: members == &prior.members,
                end: end.0,
                chain: *chain,
            },
            seal.as_ref(),
        ),
        Predecessor::Checkpoint(checkpoint) if prior_step::checkpoint_of(
            checkpoint.genesis() == &prior_header, checkpoint.log_ref.same_log(&prior.log_ref),
        ) => {
            (Carried::Checkpoint { through: checkpoint.through.0, chain: checkpoint.chain }, None)
        }
        _ => (Carried::Other, None),
    };
    let (last, chain) = carried_end(carried, successor.base.0)?;
    let end = BatchEnd { segment: prior_id, last: Lsn(last), chain };
    Ok((end, final_seal))
}

fn authenticate_roll(
    successor: &SegmentGenesis, prior: &SegmentGenesis, verifier: &dyn EvidenceVerifier,
) -> Result<(), ContinuityRefusal> {
    use ContinuityRefusal::*;

    let replication = verifier.now().replication();
    if logkeeper_proto::Cause::refuse_other(replication, &successor.members).is_err() { return Err(OtherReplication); }
    if !prior.well_formed_with_replication(replication) || !prior.verify_kept_writer_binding(verifier) {
        return Err(MalformedGenesis);
    }
    // Only Logkeeper authenticates the carried predecessor. A writer commit
    // alone can certify a cut, but cannot end the prior segment.
    successor.verify_kept(verifier)?;
    let checkpoint = match &successor.predecessor {
        Predecessor::Checkpoint(cp) => Some(matches!(&cp.evidence, CheckpointEvidence::Sealed { .. })),
        Predecessor::Segment { .. } | Predecessor::Empty { .. } => None,
    };
    if !prior_step::fenced(checkpoint) { return Err(Unfenced); }
    Ok(())
}

impl From<KeptGenesisError> for ContinuityRefusal {
    fn from(why: KeptGenesisError) -> Self {
        use ContinuityRefusal::*;
        match why {
            KeptGenesisError::Malformed => MalformedGenesis,
            KeptGenesisError::BadSpan => BadSpan,
            KeptGenesisError::BadSignature => BadSignature,
            KeptGenesisError::WrongEnd => WrongEnd,
            KeptGenesisError::Unfenced => Unfenced,
            KeptGenesisError::BadCheckpoint => BadCheckpoint,
        }
    }
}

#[cfg(test)]
mod tests;
