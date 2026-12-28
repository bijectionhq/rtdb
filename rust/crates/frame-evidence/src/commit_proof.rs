//! Portable evidence. Only a scoped log verifier may turn these bytes into a cursor.
use bytes::Bytes;

#[path = "commit_proof_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod commit_proof_step;
pub use commit_proof_step::CommitRequirement;
pub(crate) use commit_proof_step::{admits_envelope, matches_frame};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u32)]
pub enum ProofKind {
    Append = 1,
    Loss = 2,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommitProof {
    pub kind: ProofKind,
    pub bytes: Bytes,
}

impl CommitProof {
    pub fn from_wire(kind: u32, bytes: Bytes) -> Option<Self> {
        if bytes.is_empty() { return None; }
        let kind = match kind {
            1 => ProofKind::Append,
            2 => ProofKind::Loss,
            _ => return None,
        };
        Some(Self { kind, bytes })
    }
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
