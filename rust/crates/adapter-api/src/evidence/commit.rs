//! The wire form of what shows a batch committed.

use rtdb_frame_evidence::{certificate::Invalid, commit_proof::CommitProof};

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
    let Some(wire) = wire else { return Ok(CommitProof::default()) };
    let path = proof::path(wire.kind, &wire.bytes, rtdb_frame_evidence::commit_proof::MAX_LINKS).ok_or(Invalid::Malformed)?;
    CommitProof::decode(&path.links, path.successor, path.seal, path.votes)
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
