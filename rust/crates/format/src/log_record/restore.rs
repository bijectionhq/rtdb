use serde::{Deserialize, Serialize};

/// The scope and surviving cut authenticated by a scoped restore record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreScopeChange {
    pub database: [u8; 16],
    pub retry_digest: [u8; 32],
    pub predecessor_epoch: u64,
    pub successor_epoch: u64,
    pub pool: String,
    pub cell: String,
    pub cut_time_micros: Option<i64>,
    pub proof: Option<RestoreCutProof>,
    pub kept_database: Option<[u8; 16]>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoredCutSeal {
    pub frame_digest: [u8; 32],
    pub sealed: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RestoreCutProof {
    Genesis,
    Exact(RestoredCutSeal),
    ForkBirth(Vec<u8>),
    DeclaredLoss(DeclaredLossBasis),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeclaredLossBasis {
    pub predecessor: [u8; 16],
    pub basis: Vec<u8>,
}
