//! The wire form of what shows a batch committed.

use rtdb_history::{certificate::Invalid, commit_proof::CommitProof};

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

/// Decoding verifies nothing: [`CommitProof::commits`] does.
pub fn from_wire(wire: Option<&proto::CommitEvidence>) -> Result<CommitProof, Invalid> {
    wire.map_or_else(|| Ok(CommitProof::default()), |wire| {
        CommitProof::decode(&wire.links, &wire.successor, &wire.successor_seal, &wire.held)
    })
}
