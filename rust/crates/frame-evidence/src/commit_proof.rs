//! Portable evidence. Only a scoped log verifier may turn these bytes into a cursor. A frame certificate reads one thing of an
//! append proof without a log: whether a quorum of the frame's segment holds the frame's batch.
use bytes::Bytes;
use {logkeeper_contract::{BATCH_SEAL_BYTES, BatchSeal, EvidenceVerifier, Lsn}, logkeeper_proto::{HeldVotes, SegmentGenesis, SegmentRef}};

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

    /// Whether the keeper votes of this append proof hold the batch that `seal` seals in `segment`. The caller has
    /// authenticated both. The votes must be kept for that batch or for the next one of the segment. A proof that does not
    /// verify is an error, never a weaker answer.
    pub fn verify(&self, segment: &SegmentGenesis, seal: &BatchSeal, trust: &dyn EvidenceVerifier) -> Result<CommitEvidence, Invalid> {
        if self.kind != ProofKind::Append { return Err(Invalid::Malformed); }
        let (genesis, voted, votes) = append_packet(&self.bytes).ok_or(Invalid::Malformed)?;
        if genesis.bytes() != segment.bytes() { return Err(Invalid::Seal); }
        let between: &[BatchSeal] = if voted == *seal { &[] } else { std::slice::from_ref(&voted) };
        votes.check(&SegmentRef::new(segment.clone()), seal, between, trust).map(|_| CommitEvidence::KeeperQuorum).ok_or(Invalid::Seal)
    }
}

/// What the writer's own seal says of the commit at `at`, without keeper votes.
pub(crate) fn writer_only(segment: &SegmentGenesis, seal: &BatchSeal, at: Lsn) -> Result<CommitEvidence, Invalid> {
    let committed = crate::writer_evidence::shown(segment.id(), seal, &[], None, None, at);
    commit_proof_step::graded(
        committed, false, CommitEvidence::KeeperQuorum, CommitEvidence::CertifiedWriter, CommitEvidence::SignedOnly,
    ).ok_or(Invalid::Seal)
}

/// The genesis, the seal and the keeper votes of an append proof, in Logkeeper's order: the genesis length as four big-endian
/// bytes, the genesis, the seal, the votes.
fn append_packet(bytes: &[u8]) -> Option<(SegmentGenesis, BatchSeal, HeldVotes)> {
    let (size, rest) = bytes.split_first_chunk::<4>()?;
    let (genesis, rest) = rest.split_at_checked(usize::try_from(u32::from_be_bytes(*size)).ok()?)?;
    let (seal, votes) = rest.split_at_checked(BATCH_SEAL_BYTES)?;
    Some((SegmentGenesis::decode(genesis)?, BatchSeal::decode(seal)?, HeldVotes::decode(votes)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parsing_preserves_the_kind_and_never_authenticates_the_payload() {
        let bytes = Bytes::from_static(b"untrusted");
        assert_eq!(CommitProof::from_wire(2, bytes.clone()), Some(CommitProof { kind: ProofKind::Loss, bytes: bytes.clone() }));
        assert!(CommitProof::from_wire(0, bytes).is_none());
        assert!(CommitProof::from_wire(1, Bytes::new()).is_none());
    }
}
