//! What `history/src/writer_evidence/path.rs` names of Logkeeper and this area doesn't mount.
//!
//! A segment's identity, the seed of its chain and the check of a signature are hashes and a library's cryptography. Here
//! they have no contract, and their bodies never answer, so no proof takes anything from them. The header and the
//! checkpoint have the fields that the file reads, and `genesis` has the contract and the body that it has in Logkeeper.

use crate::batch_wire::BatchSeal;
use crate::positions::{Lsn, SegmentId};
use crate::sign_kind::SignKind;
use crate::{Digest32, lineage};
use vstd::prelude::*;

pub type SegmentGenesis = lineage::SegmentGenesis<(), (), (), Checkpoint, ()>;

verus! {

pub struct SegmentHeader {
    pub segment_key: Digest32,
    pub base: Lsn,
    pub last_allowed: Lsn,
}

pub struct Checkpoint {
    pub through: Lsn,
    pub chain: Digest32,
    pub evidence: CheckpointEvidence,
}

pub enum CheckpointEvidence {
    Committed { genesis: SegmentHeader, batch_seal: BatchSeal },
    Sealed { genesis: SegmentHeader },
}

impl Checkpoint {
    pub open spec fn header(self) -> SegmentHeader {
        match self.evidence {
            CheckpointEvidence::Committed { genesis, .. } => genesis,
            CheckpointEvidence::Sealed { genesis, .. } => genesis,
        }
    }

    pub fn genesis(&self) -> (out: &SegmentHeader)
        ensures *out == self.header(),
    {
        match &self.evidence {
            CheckpointEvidence::Committed { genesis, .. } | CheckpointEvidence::Sealed { genesis, .. } => genesis,
        }
    }
}

impl SegmentHeader {
    #[verifier::exec_allows_no_decreases_clause]
    pub fn id(&self) -> SegmentId { loop {} }
}

impl lineage::SegmentGenesis<(), (), (), Checkpoint, ()> {
    #[verifier::exec_allows_no_decreases_clause]
    pub fn id(&self) -> SegmentId { loop {} }
}

#[verifier::exec_allows_no_decreases_clause]
pub fn chain_base(segment: SegmentId) -> Digest32 { loop {} }

#[verifier::exec_allows_no_decreases_clause]
pub fn verify_signature(key: &[u8; 32], kind: SignKind, bytes: &[u8], signature: &[u8; 64]) -> bool { loop {} }

}
