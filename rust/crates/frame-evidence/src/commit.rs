//! Commit evidence for a particular signed frame.
//! A cut alone cannot identify the frame because control records can share a version.

use rtdb_storage_encoding::{coord::Cut, hash::Digest};

use crate::{certificate::Invalid, commit_proof, writer_evidence::CommitEvidence};

/// An untrusted, versioned proof accompanying the signed frame.
/// Absence leaves only the evidence in the frame itself.
#[derive(Clone, Copy)]
pub struct CommitEnvelope<'a> {
    pub kind: u32,
    pub bytes: &'a [u8],
}

/// The verifier derives these facts from the frame independently of the caller's expectation.
pub struct VerifiedCommit {
    pub cut: Cut,
    pub header_digest: Digest,
    pub evidence: CommitEvidence,
}

/// A verifier scoped to one authenticated frame and its admitted writer.
/// Invalid additional evidence must fail even when the frame alone establishes commitment.
pub trait ProofVerifier {
    fn verify(&self, proof: Option<CommitEnvelope<'_>>) -> Result<VerifiedCommit, Invalid>;
}

pub fn verify_at(
    verifier: &dyn ProofVerifier, proof: Option<CommitEnvelope<'_>>, cut: Cut, header_digest: Digest,
) -> Result<CommitEvidence, Invalid> {
    let envelope = proof.map(|p| (p.kind, p.bytes.len()));
    if !commit_proof::admits_envelope(envelope, rtdb_history::proof::COMMIT_PATH_V1) {
        return Err(Invalid::Malformed);
    }
    let verified = verifier.verify(proof)?;
    commit_proof::matches_frame(
        (verified.cut.database_id(), verified.cut.position(), verified.header_digest),
        (cut.database_id(), cut.position(), header_digest),
    ).then_some(verified.evidence).ok_or(Invalid::Ack)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Frame;

    impl ProofVerifier for Frame {
        fn verify(&self, proof: Option<CommitEnvelope<'_>>) -> Result<VerifiedCommit, Invalid> {
            let evidence = match proof {
                None => CommitEvidence::CertifiedWriter,
                Some(CommitEnvelope { kind: rtdb_history::proof::COMMIT_PATH_V1, bytes: [4, 5] }) => CommitEvidence::KeeperQuorum,
                Some(_) => return Err(Invalid::Seal),
            };
            Ok(VerifiedCommit { cut: Cut::new([1; 16], 7), header_digest: [2; 32], evidence })
        }
    }

    #[test]
    fn only_a_quorum_request_requires_keeper_evidence() {
        use crate::commit_proof::CommitRequirement;

        assert_eq!(CommitRequirement::for_reply(false), CommitRequirement::Standard);
        assert_eq!(CommitRequirement::for_reply(true), CommitRequirement::KeeperQuorum);
    }

    #[test]
    fn commitment_binds_the_database_version_and_exact_frame() {
        let cut = Cut::new([1; 16], 7);
        let digest = [2; 32];
        assert_eq!(verify_at(&Frame, None, cut, digest), Ok(CommitEvidence::CertifiedWriter));
        assert_eq!(verify_at(&Frame, None, Cut::new([0; 16], 7), digest), Err(Invalid::Ack));
        assert_eq!(verify_at(&Frame, None, Cut::new([1; 16], 8), digest), Err(Invalid::Ack));
        assert_eq!(verify_at(&Frame, None, cut, [3; 32]), Err(Invalid::Ack));
    }

    #[test]
    fn supplied_path_keeps_its_grade_only_for_the_verified_header() {
        let proof = Some(CommitEnvelope { kind: rtdb_history::proof::COMMIT_PATH_V1, bytes: &[4, 5] });
        let cut = Cut::new([1; 16], 7);
        assert_eq!(verify_at(&Frame, proof, cut, [2; 32]), Ok(CommitEvidence::KeeperQuorum));
        assert_eq!(verify_at(&Frame, proof, cut, [3; 32]), Err(Invalid::Ack));
    }

    #[test]
    fn bad_additional_evidence_never_falls_back_to_the_frame() {
        let check = |kind, bytes: &[u8]| verify_at(&Frame, Some(CommitEnvelope { kind, bytes }), Cut::new([1; 16], 7), [2; 32]);
        assert_eq!(check(rtdb_history::proof::BATCH_V1, &[1]), Err(Invalid::Malformed));
        assert_eq!(check(rtdb_history::proof::COMMIT_PATH_V1, &[]), Err(Invalid::Malformed));
        assert_eq!(check(rtdb_history::proof::COMMIT_PATH_V1, &[1]), Err(Invalid::Seal));
    }
}
