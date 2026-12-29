//! Portable evidence. Only a scoped log verifier may turn these bytes into a cursor. A frame certificate reads one thing of an
//! append proof without a log: whether a quorum of the frame's segment holds the frame's batch.
use bytes::Bytes;
use {logkeeper_contract::{BATCH_SEAL_BYTES, BatchSeal, EvidenceVerifier}, logkeeper_proto::{HeldVotes, SegmentGenesis, SegmentRef}};

use crate::{certificate::Invalid, writer_evidence::CommitEvidence};

#[path = "commit_proof_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod commit_proof_step;
pub use commit_proof_step::{CommitRequirement, ProofKind};
pub(crate) use commit_proof_step::{admits_envelope, matches_frame};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommitProof {
    pub kind: ProofKind,
    pub bytes: Bytes,
}

impl CommitProof {
    pub fn from_wire(kind: u32, bytes: Bytes) -> Option<Self> {
        commit_proof_step::proof_kind(kind, bytes.is_empty()).map(|kind| Self { kind, bytes })
    }

    /// The segment genesis and writer batch seal carried by an append proof.
    pub fn sealed_batch(&self) -> Option<(SegmentGenesis, BatchSeal)> {
        if !commit_proof_step::is_append(self.kind) { return None; }
        let (genesis, seal, _) = append_packet(&self.bytes)?;
        Some((genesis, seal))
    }

    /// Whether the keeper votes of this append proof hold the batch that `seal` seals in `segment`. The caller has
    /// authenticated both. The votes must be kept for that batch or for the next one of the segment. A proof that does not
    /// verify is an error, never a weaker answer.
    pub fn verify(&self, segment: &SegmentGenesis, seal: &BatchSeal, trust: &dyn EvidenceVerifier) -> Result<CommitEvidence, Invalid> {
        if !commit_proof_step::is_append(self.kind) { return Err(Invalid::Malformed); }
        let (genesis, voted, votes) = append_packet(&self.bytes).ok_or(Invalid::Malformed)?;
        let between = commit_proof_step::vote_path::<&[BatchSeal]>(
            genesis.bytes() == segment.bytes(), voted == *seal, &[], std::slice::from_ref(&voted),
        ).ok_or(Invalid::Seal)?;
        votes.check(&SegmentRef::new(segment.clone()), seal, between, trust).map(|_| CommitEvidence::KeeperQuorum).ok_or(Invalid::Seal)
    }
}

/// The genesis, the seal and the keeper votes of an append proof, in Logkeeper's order.
fn append_packet(bytes: &[u8]) -> Option<(SegmentGenesis, BatchSeal, HeldVotes)> {
    let (genesis, seal, votes) = commit_proof_step::packet_parts(bytes, BATCH_SEAL_BYTES)?;
    Some((SegmentGenesis::decode(genesis)?, BatchSeal::decode(seal)?, HeldVotes::decode(votes)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parsing_preserves_the_kind_and_never_authenticates_the_payload() {
        assert!(commit_proof_step::is_append(ProofKind::Append));
        assert!(!commit_proof_step::is_append(ProofKind::Loss));
        let bytes = Bytes::from_static(b"untrusted");
        assert_eq!(CommitProof::from_wire(2, bytes.clone()), Some(CommitProof { kind: ProofKind::Loss, bytes: bytes.clone() }));
        assert!(CommitProof::from_wire(0, bytes).is_none());
        assert!(CommitProof::from_wire(1, Bytes::new()).is_none());
    }
}
