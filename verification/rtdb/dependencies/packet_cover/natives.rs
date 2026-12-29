//! Logkeeper inputs to `frame-evidence/src/writer_evidence/seal_admission.rs`.
//!
//! The caller supplies the result of native identification with each genesis or checkpoint header.
//! Every identity is possible for every key and pair of bounds.
//! The model checks which identity is returned and assumes nothing about collision resistance.
//! The chain seed and signature check still have no contract and never answer.

use crate::batch_wire::BatchSeal;
use crate::positions::{Lsn, SegmentId};
use crate::sign_kind::SignKind;
use crate::{Digest32, lineage};
use vstd::prelude::*;

verus! {

pub struct SegmentGenesis {
    pub reference_id: SegmentId,
    pub segment_key: Digest32,
    pub base: Lsn,
    pub last_allowed: Lsn,
}

pub struct SegmentHeader {
    pub segment: SegmentId,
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
    pub fn id(&self) -> (out: SegmentId)
        ensures out == self.segment,
    {
        self.segment
    }
}

impl SegmentGenesis {
    /// Project the fields read by seal admission from one named segment.
    pub fn from_reference<D, N, C>(reference: &lineage::SegmentRef<D, N, C>) -> (out: Self)
        ensures
            out.reference_id == reference.id,
            out.segment_key == reference.genesis.segment_key,
            out.base == reference.genesis.base,
            out.last_allowed == reference.genesis.last_allowed,
    {
        Self {
            reference_id: reference.id,
            segment_key: reference.genesis.segment_key,
            base: reference.genesis.base,
            last_allowed: reference.genesis.last_allowed,
        }
    }

    pub fn id(&self) -> (out: SegmentId)
        ensures out == self.reference_id,
    {
        self.reference_id
    }
}

#[verifier::exec_allows_no_decreases_clause]
pub fn chain_base(segment: SegmentId) -> Digest32 { loop {} }

#[verifier::exec_allows_no_decreases_clause]
pub fn verify_signature(key: &[u8; 32], kind: SignKind, bytes: &[u8], signature: &[u8; 64]) -> bool { loop {} }

}
