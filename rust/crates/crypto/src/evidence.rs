//! Pool evidence attestation and custody. These keys give no database role.
use std::future::Future;
use crate::{PublicKey, SignatureAlgorithm, Signer, SigningKey, cbor::{Reader, Writer}, signed::{Signable, Signed, SigningDomain}};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};

const ATTESTATION_MICROS: i64 = 30_000_000;

pub trait SignerCustody: Send + Sync {
    fn stage(&self, version: u64) -> impl Future<Output = Result<PoolSigner>> + Send;
    fn open(&self, version: u64) -> impl Future<Output = Result<PoolSigner>> + Send;
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolSignerSlot {
    version: u64,
    key: PublicKey,
}

impl PoolSignerSlot {
    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn key(&self) -> &PublicKey {
        &self.key
    }

    fn valid(&self) -> bool {
        self.version > 0 && self.key.algorithm() == SignatureAlgorithm::Ed25519
    }
}

impl PoolSignerSlot {
    /// The signer under the activation that its pool names. Whoever makes one has the key from a source that it authenticated.
    pub fn new(version: u64, key: PublicKey) -> Result<Self> { Self { version, key }.checked() }

    /// A slot as its pool's register holds it: valid, or refused.
    pub fn checked(self) -> Result<Self> {
        if self.valid() { Ok(self) } else { Err(invalid_attestation()) }
    }
}

pub trait Attestable: Sized {
    const DOMAIN: SigningDomain;
    const MAX_PAYLOAD_BYTES: usize;

    fn encode_cbor(&self) -> Vec<u8>;
    fn decode_cbor(bytes: &[u8]) -> Option<Self>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Attestation<S> {
    pub activation: u64,
    pub expires_at: Timestamp,
    pub statement: S,
}

impl<S: Attestable> Signable for Attestation<S> {
    const DOMAIN: SigningDomain = S::DOMAIN;
    const MAX_PAYLOAD_BYTES: usize = S::MAX_PAYLOAD_BYTES.saturating_add(32);

    fn encode_cbor(&self) -> Vec<u8> {
        let mut buffer = Writer::new();
        buffer.array(3).u64(self.activation).i64(self.expires_at.0).bytes(&self.statement.encode_cbor());
        buffer.finish()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Reader::new(bytes);
        if decoder.array()? != 3 {
            return None;
        }
        let activation = decoder.u64()?;
        let expires_at = Timestamp(decoder.i64()?);
        let encoded = decoder.bytes()?;
        if encoded.len() > S::MAX_PAYLOAD_BYTES || !decoder.finished() {
            return None;
        }
        let statement = S::decode_cbor(encoded)?;
        Some(Self { activation, expires_at, statement })
    }
}

impl<S: Attestable> Attestation<S> {
    pub fn verify_at(signed: &Signed<Self>, slot: &PoolSignerSlot, now: Timestamp) -> Result<Self> {
        if !slot.valid() {
            return Err(invalid_attestation());
        }
        let attestation = signed.verify(slot.key())?;
        if attestation.activation != slot.version() || now >= attestation.expires_at {
            return Err(invalid_attestation());
        }
        Ok(attestation)
    }
}

pub struct PoolSigner {
    version: u64,
    key: SigningKey,
}

impl PoolSigner {
    pub fn new(version: u64, seed: &[u8; 32]) -> Self {
        Self { version, key: SigningKey::from_ed25519_seed(seed) }
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn slot(&self) -> PoolSignerSlot {
        PoolSignerSlot { version: self.version, key: self.key.public_key().clone() }
    }

    pub fn attest<S: Attestable>(&self, statement: S, now: Timestamp) -> Option<Signed<Attestation<S>>> {
        let expires_at = Timestamp(now.0.checked_add(ATTESTATION_MICROS)?);
        Signed::sign(&Attestation { activation: self.version, expires_at, statement }, self).ok()
    }
}

impl Signer for PoolSigner {
    fn sign(&self, message: &[u8]) -> Result<Vec<u8>> {
        self.key.sign(message)
    }

    fn sign_cose(&self, message: &[u8]) -> Result<[u8; 64]> {
        self.key.sign_cose(message)
    }

    fn public_key(&self) -> &PublicKey {
        self.key.public_key()
    }
}

fn invalid_attestation() -> Anomaly {
    Anomaly::from_code(crate::errors::SIGNATURE, "Invalid pool signer attestation")
}

