//! Adapter bindings for the closed RTDB evidence formats.
use rtdb_history::proof;
use crate::{admin::observation::v1::GenesisStart, v1::tables::{CommitProof, HistoryProof, SealEvidence}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod proof_w45_step;

impl CommitProof {
    pub fn batch(id: &[u8], genesis: &[u8], seal: &[u8]) -> Self {
        Self { kind: proof::BATCH_V1, bytes: proof::encode([id, genesis, seal]).into() }
    }

    pub fn batch_fields(&self) -> Option<[&[u8]; 3]> {
        let [id, genesis, seal] = proof::fields(self.kind, proof::BATCH_V1, &self.bytes)?;
        proof_w45_step::batch_fits(id.len(), genesis.len(), rtdb_frame_evidence::certificate::MAX_GENESIS_BYTES)
            .then_some([id, genesis, seal])
    }
}

impl SealEvidence {
    pub fn batch_fields(&self) -> Option<[&[u8]; 3]> {
        crate::v1::tables::SealKind::try_from(self.kind).ok()?;
        self.proof.as_ref()?.batch_fields()
    }
}

impl GenesisStart {
    pub fn new(id: &[u8], chain: &[u8], position: u64) -> Self {
        Self { position, proof: Some(HistoryProof { kind: proof::START_V1, bytes: proof::encode([id, chain]).into() }) }
    }

    pub fn opening(&self) -> Option<[&[u8]; 2]> {
        match &self.proof {
            None => Some([&[], &[]]),
            Some(p) => {
                let [id, chain] = proof::fields(p.kind, proof::START_V1, &p.bytes)?;
                proof_w45_step::start_fits(id.len(), chain.len()).then_some([id, chain])
            }
        }
    }
}

impl HistoryProof {
    pub fn parked(chain: &[u8], point: &[u8]) -> Self {
        Self { kind: proof::PARKED_V1, bytes: proof::encode([chain, point]).into() }
    }

    pub fn parked_fields(&self) -> Option<[&[u8]; 2]> {
        proof::fields(self.kind, proof::PARKED_V1, &self.bytes)
    }

    pub fn fence(checkpoint: Vec<u8>) -> Self {
        Self { kind: proof::FENCE_V1, bytes: checkpoint.into() }
    }

    pub fn checkpoint(&self) -> Option<&[u8]> {
        (self.kind == proof::FENCE_V1).then_some(&self.bytes)
    }
}
