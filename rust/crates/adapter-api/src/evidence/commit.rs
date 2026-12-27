//! The wire form of what shows a batch committed.

use rtdb_frame_evidence::{certificate::Invalid, commit_proof::CommitProof};

use crate::data::v1 as proto;

/// `None` for an empty proof: the batch's own seal is then all there is.
pub fn to_wire(proof: &CommitProof) -> Option<proto::CommitEvidence> {
    if *proof == CommitProof::default() { return None; }
    let (links, successor, successor_seal, held) = proof.encode();
    Some(proto::CommitEvidence {
        links: links.into_iter().map(Into::into).collect(), successor: successor.into(), successor_seal: successor_seal.into(),
        held: held.into(),
    })
}

/// Decoding verifies nothing: [`CommitProof::verify`] does.
pub fn from_wire(wire: Option<&proto::CommitEvidence>) -> Result<CommitProof, Invalid> {
    wire.map_or_else(|| Ok(CommitProof::default()), |wire| {
        CommitProof::decode(&wire.links, &wire.successor, &wire.successor_seal, &wire.held)
    })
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
        assert_eq!(from_wire(Some(&proto::CommitEvidence::default())), Ok(empty));
        for wire in [
            proto::CommitEvidence { successor: vec![1].into(), ..Default::default() },
            proto::CommitEvidence { successor_seal: vec![1].into(), ..Default::default() },
            proto::CommitEvidence { links: vec![Default::default()], ..Default::default() },
            proto::CommitEvidence { held: vec![0; MAX_HELD_BYTES + 1].into(), ..Default::default() },
        ] {
            assert_eq!(from_wire(Some(&wire)), Err(Invalid::Malformed));
        }
    }
}
