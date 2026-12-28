//! What a query claims to have read, as a value: the opaque token a caller carries, and the evidence sealed in it.
//!
//! `rtdb-unit-store` seals and opens the token.

use serde::{Deserialize, Serialize};
use {rtdb_storage_encoding::coord::Cut as Basis, rtdb_value::{error::Result, timestamp::Timestamp}, crate::claim::footprint::{ClaimFootprint, MAX_FOOTPRINT_BYTES}};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Claim(Vec<u8>);

impl Claim {
    pub fn from_bytes(bytes: Vec<u8>) -> Self { Self(bytes) }
    pub fn as_bytes(&self) -> &[u8] { &self.0 }
    pub fn into_bytes(self) -> Vec<u8> { self.0 }
}

/// The largest evidence that a claim seals.
pub const MAX_CLAIM_PAYLOAD_BYTES: usize = MAX_FOOTPRINT_BYTES + 2048;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClaimBinding {
    #[default]
    Unbound,
    Grant([u8; 32]),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimEvidence {
    pub basis: Basis,
    pub footprint: ClaimFootprint,
    pub binding: ClaimBinding,
    /// The instant the statements judged each row's lifetime at; absent where the claim's cut judged it. A write judges it at
    /// its transaction's time, and a read at its cut.
    pub live_at: Option<Timestamp>,
    /// The current valid time of the statements; absent where it is the time of the claim's cut. A write takes its
    /// transaction's time, and a read the clock of its node, which is later than the cut or, on a slow clock, earlier.
    pub valid_at: Option<Timestamp>,
}

pub trait ClaimVerifier: Send + Sync {
    fn verify(&self, claim: &Claim) -> Result<ClaimEvidence>;
}
