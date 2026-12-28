//! The wire form of what shows a batch committed.

use rtdb_frame_evidence::{
    certificate::Invalid, commit::{self, CommitEnvelope, ProofVerifier}, commit_proof::CommitProof,
    writer_evidence::CommitEvidence,
};
use rtdb_storage_encoding::{coord::Cut, hash::Digest};

use crate::v1::tables as proto;

/// Logkeeper's portable commit evidence, as it travels.
pub fn to_wire(proof: &CommitProof) -> proto::CommitProof {
    proto::CommitProof { kind: proof.kind as u32, bytes: proof.bytes.clone() }
}

/// Absence means the original batch is the only evidence. Decoding verifies nothing: [`CommitProof::verify`] does.
pub fn from_wire(wire: Option<&proto::CommitProof>) -> Result<Option<CommitProof>, Invalid> {
    wire.map(|wire| CommitProof::from_wire(wire.kind, wire.bytes.clone()).ok_or(Invalid::Malformed)).transpose()
}

fn envelope(wire: Option<&proto::CommitProof>) -> Option<CommitEnvelope<'_>> {
    wire.map(|wire| CommitEnvelope { kind: wire.kind, bytes: &wire.bytes })
}

pub(super) fn verify_at(
    verifier: &dyn ProofVerifier, wire: Option<&proto::CommitProof>, database: [u8; 16], version: u64, header_digest: Digest,
) -> Result<CommitEvidence, Invalid> {
    commit::verify_at(verifier, envelope(wire), Cut::new(database, version), header_digest)
}

#[cfg(test)]
mod tests {
    use rtdb_frame_evidence::commit_proof::ProofKind;

    use super::*;

    #[test]
    fn absent_evidence_stays_absent_and_unknown_or_empty_evidence_is_malformed() {
        assert_eq!(from_wire(None), Ok(None));
        let proof = CommitProof { kind: ProofKind::Append, bytes: bytes::Bytes::from_static(b"votes") };
        assert_eq!(from_wire(Some(&to_wire(&proof))), Ok(Some(proof)));
        for wire in [
            proto::CommitProof::default(),
            proto::CommitProof { kind: ProofKind::Append as u32, bytes: bytes::Bytes::new() },
            proto::CommitProof { kind: 3, bytes: bytes::Bytes::from_static(b"votes") },
        ] {
            assert_eq!(from_wire(Some(&wire)), Err(Invalid::Malformed));
        }
    }
}
