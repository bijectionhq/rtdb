//! The wire form of what shows a batch committed.

use rtdb_frame_evidence::{
    certificate::Invalid, commit::{self, CommitEnvelope, ProofVerifier}, commit_proof::CommitProof,
    writer_evidence::CommitEvidence,
};
use rtdb_storage_encoding::{coord::Cut, hash::Digest};

use rtdb_history::proof;
use crate::v1::tables as proto;

/// Absence means the original batch is the only evidence.
pub fn to_wire(proof: &CommitProof) -> Option<proto::CommitProof> {
    if *proof == CommitProof::default() { return None; }
    let (links, successor, seal, held) = proof.encode();
    let parts = [successor.as_slice(), seal.as_slice(), held.as_slice()];
    let bytes = proof::encode(parts.into_iter().chain(links.iter().map(Vec::as_slice)));
    Some(proto::CommitProof { kind: proof::COMMIT_PATH_V1, bytes: bytes.into() })
}

/// Decoding verifies nothing: [`CommitProof::verify`] does.
pub fn from_wire(wire: Option<&proto::CommitProof>) -> Result<CommitProof, Invalid> {
    CommitProof::from_envelope(envelope(wire))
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
    use rtdb_frame_evidence::commit_proof::MAX_HELD_BYTES;

    use super::*;

    #[test]
    fn only_empty_commit_evidence_can_be_omitted() {
        let empty = CommitProof::default();
        assert_eq!(to_wire(&empty), None);
        assert_eq!(from_wire(None), Ok(empty.clone()));
        let path = |fields: &[&[u8]]| proto::CommitProof {
            kind: proof::COMMIT_PATH_V1, bytes: proof::encode(fields.iter().copied()).into(),
        };
        for wire in [
            proto::CommitProof::default(),
            proto::CommitProof::batch(&[0; 16], &[1], &[]),
            path(&[&[], &[], &[]]),
            path(&[&[1], &[], &[]]),
            path(&[&[], &[1], &[]]),
            path(&[&[], &[], &[], &[]]),
            path(&[&[], &[], &vec![0; MAX_HELD_BYTES + 1]]),
        ] {
            assert_eq!(from_wire(Some(&wire)), Err(Invalid::Malformed));
        }
    }
}
