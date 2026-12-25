use serde::{Deserialize, Serialize};
use rtdb_value::{error::{Anomaly, Result}, claim::{ClaimFootprint, MAX_FOOTPRINT_BYTES}, coord::Cut as Basis, timestamp::Timestamp};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Claim(Vec<u8>);

impl Claim {
    pub fn from_bytes(bytes: Vec<u8>) -> Self { Self(bytes) }
    pub fn as_bytes(&self) -> &[u8] { &self.0 }
    pub fn into_bytes(self) -> Vec<u8> { self.0 }
}

impl rtdb_index::read_token::TokenPayload for Claim {
    const PURPOSE: &'static str = "rtdb.read/claim";
    const MAX_BYTES: usize = MAX_CLAIM_PAYLOAD_BYTES;

    fn invalid() -> Anomaly {
        invalid_claim()
    }
}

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

fn invalid_claim() -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_CLAIM, "Invalid query claim")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_index::read_token::TokenSealer;
    use rtdb_crypto::symmetric::{Aes256Gcm, GCM_NONCE_BYTES};

    #[test]
    fn query_claim_uses_the_shared_token_envelope_and_refuses_the_retired_format() {
        let database = [1; 16];
        let key = [2; 32];
        let basis = Basis::new(database, 256);
        let evidence = ClaimEvidence {
            basis,
            footprint: ClaimFootprint::default(),
            binding: ClaimBinding::Unbound,
            live_at: None,
            valid_at: None,
        };
        let payload = serde_json::to_vec(&evidence).unwrap();
        let sealer = TokenSealer::new(database);
        let sealed = sealer.seal::<Claim>(1, &key, &payload).unwrap().into_bytes();
        let read = sealer.open::<Claim>(1, &key, &sealed).unwrap();
        assert_eq!(serde_json::from_slice::<ClaimEvidence>(&read).unwrap(), evidence);
        assert!(TokenSealer::new([3; 16]).open::<Claim>(1, &key, &sealed).is_err());
        assert!(sealer.open::<Claim>(1, &[4; 32], &sealed).is_err());

        let bound = ClaimEvidence {
            basis,
            footprint: ClaimFootprint::default(),
            binding: ClaimBinding::Grant([7; 32]),
            live_at: Some(Timestamp(300)),
            valid_at: Some(Timestamp(400)),
        };
        let bound_sealed = sealer.seal::<Claim>(1, &key, &serde_json::to_vec(&bound).unwrap()).unwrap().into_bytes();
        let bound_read = sealer.open::<Claim>(1, &key, &bound_sealed).unwrap();
        assert_eq!(serde_json::from_slice::<ClaimEvidence>(&bound_read).unwrap(), bound);

        // Retired branch/layer ClaimScope payload is refused by ClaimEvidence decode.
        let retired_scope = serde_json::json!({
            "scope": { "branch": "main", "basis": basis, "layer": "Merged" },
            "footprint": null,
        });
        assert!(serde_json::from_slice::<ClaimEvidence>(&serde_json::to_vec(&retired_scope).unwrap()).is_err());

        let nonce = [0; GCM_NONCE_BYTES];
        let mut old_payload = basis.to_bytes().to_vec();
        old_payload.extend_from_slice(b"\0main");
        Aes256Gcm::new(&key).seal_in_place_append_tag(nonce, b"rtdb.v1/branch-claim/1", &mut old_payload).unwrap();
        let mut retired = nonce.to_vec();
        retired.extend_from_slice(&old_payload);
        assert!(sealer.open::<Claim>(1, &key, &retired).is_err());
    }
}
