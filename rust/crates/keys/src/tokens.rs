use std::marker::PhantomData;

use aes_siv::{KeyInit, siv::Aes256Siv};
use async_trait::async_trait;
use rtdb_crypto::symmetric::hkdf_sha256;
use rtdb_value::error::{Anomaly, Result};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

const FORMAT: &[u8] = b"RTDBT\x03";
const DERIVATION_CONTEXT: &[u8] = b"rtdb.v1/aes-siv-512/1";
const HEADER_BYTES: usize = FORMAT.len() + 16 + 8 + 32;
const TAG_BYTES: usize = 16;

pub trait TokenPayload {
    const PURPOSE: &'static str;
    const MAX_BYTES: usize;

    fn invalid() -> Anomaly;
}

/// Distinct envelope purpose for typed derived-index read evidence.
pub struct DerivedReadToken;

impl TokenPayload for DerivedReadToken {
    const PURPOSE: &'static str = "rtdb.read/derived-witness/v1";
    const MAX_BYTES: usize = 16 * 1024;

    fn invalid() -> Anomaly {
        let kind = rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidReadWitness);
        Anomaly::from_code(kind.code(), "The derived read witness is invalid or expired")
    }
}

/// An opaque work position for a typed section scan.
pub struct SectionCursorToken;

impl TokenPayload for SectionCursorToken {
    const PURPOSE: &'static str = "rtdb.read/section-cursor/v1";
    const MAX_BYTES: usize = 32 * 1024 * 1024;

    fn invalid() -> Anomaly {
        let kind = rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidPredicate);
        Anomaly::from_code(kind.code(), "The section cursor does not match the retained read")
    }
}

/// Unwrapped symmetric key material for one token key generation.
#[derive(Clone)]
pub struct TokenKeyMaterial {
    pub generation: u64,
    pub key: Zeroizing<[u8; 32]>,
}

/// Port supplying unwrapped token key generations and readability checks to [`TokenSealer`] callers.
#[async_trait]
pub trait TokenKeyRing: Send + Sync {
    async fn current(&self) -> Result<TokenKeyMaterial>;
    async fn get(&self, number: u64) -> Result<Option<TokenKeyMaterial>>;
    async fn check_readable(&self, generation: u64) -> Result<()>;
}

pub struct Sealed<P: TokenPayload> {
    bytes: Vec<u8>,
    payload: PhantomData<P>,
}

impl<P: TokenPayload> Sealed<P> {
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

pub struct TokenSealer {
    database: [u8; 16],
}

impl TokenSealer {
    pub fn new(database: [u8; 16]) -> Self {
        Self { database }
    }

    pub fn seal<P: TokenPayload>(&self, generation: u64, key: &[u8; 32], payload: &[u8]) -> Result<Sealed<P>> {
        if payload.len() > P::MAX_BYTES {
            return Err(P::invalid());
        }
        let mut bytes = Vec::with_capacity(HEADER_BYTES + payload.len() + TAG_BYTES);
        bytes.extend_from_slice(FORMAT);
        bytes.extend_from_slice(&self.database);
        bytes.extend_from_slice(&generation.to_be_bytes());
        bytes.extend_from_slice(&Sha256::digest(P::PURPOSE.as_bytes()));
        let sealed = cipher(key)?.encrypt([bytes.as_slice(), P::PURPOSE.as_bytes()], payload).map_err(|_| P::invalid())?;
        bytes.extend_from_slice(&sealed);
        Ok(Sealed { bytes, payload: PhantomData })
    }

    pub fn generation<P: TokenPayload>(&self, bytes: &[u8]) -> Result<u64> {
        let (header, encrypted) = bytes.split_at_checked(HEADER_BYTES).ok_or_else(P::invalid)?;
        if !(TAG_BYTES..=P::MAX_BYTES.saturating_add(TAG_BYTES)).contains(&encrypted.len()) {
            return Err(P::invalid());
        }
        let fields = header.strip_prefix(FORMAT).ok_or_else(P::invalid)?;
        let (database, fields) = fields.split_first_chunk::<16>().ok_or_else(P::invalid)?;
        let (generation, purpose) = fields.split_first_chunk::<8>().ok_or_else(P::invalid)?;
        let expected_purpose: [u8; 32] = Sha256::digest(P::PURPOSE.as_bytes()).into();
        if database != &self.database || purpose != expected_purpose {
            return Err(P::invalid());
        }
        Ok(u64::from_be_bytes(*generation))
    }

    pub fn open<P: TokenPayload>(&self, generation: u64, key: &[u8; 32], bytes: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
        if self.generation::<P>(bytes)? != generation {
            return Err(P::invalid());
        }
        let (header, encrypted) = bytes.split_at(HEADER_BYTES);
        let plaintext = cipher(key)?.decrypt([header, P::PURPOSE.as_bytes()], encrypted).map_err(|_| P::invalid())?;
        Ok(Zeroizing::new(plaintext))
    }
}

fn cipher(key: &[u8; 32]) -> Result<Aes256Siv> {
    let derived = hkdf_sha256::<64>(DERIVATION_CONTEXT, key, &[DERIVATION_CONTEXT])
        .map_err(|_| Anomaly::from_code(crate::errors::TOKEN_KEY, "Invalid token key generation metadata"))?;
    Ok(Aes256Siv::new((&*derived).into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct First;
    struct Second;

    impl TokenPayload for First {
        const PURPOSE: &'static str = "rtdb.keys.test/first";
        const MAX_BYTES: usize = 4;
        fn invalid() -> Anomaly { Anomaly::from_code(rtdb_value::error::Code::new("test/token", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "Invalid token") }
    }

    impl TokenPayload for Second {
        const PURPOSE: &'static str = "rtdb.keys.test/second";
        const MAX_BYTES: usize = 4;
        fn invalid() -> Anomaly { First::invalid() }
    }

    #[test]
    fn token_sealer_binds_database_purpose_generation_and_key() {
        let sealer = TokenSealer::new([1; 16]);
        let key = [2; 32];
        let bytes = sealer.seal::<First>(3, &key, b"body").unwrap().into_bytes();
        assert_eq!(sealer.open::<First>(3, &key, &bytes).unwrap().as_slice(), b"body");
        assert!(sealer.seal::<First>(3, &key, b"too long").is_err());
        assert!(sealer.open::<First>(4, &key, &bytes).is_err());
        assert!(sealer.open::<First>(3, &[5; 32], &bytes).is_err());
        assert!(TokenSealer::new([6; 16]).open::<First>(3, &key, &bytes).is_err());
        assert!(sealer.generation::<Second>(&bytes).is_err());

        let mut relabeled = bytes;
        relabeled[HEADER_BYTES - 32..HEADER_BYTES].copy_from_slice(&Sha256::digest(Second::PURPOSE.as_bytes()));
        assert!(sealer.open::<Second>(3, &key, &relabeled).is_err());
    }

    #[test]
    fn token_sealer_refuses_the_retired_purpose_byte_header() {
        let mut old = b"RTDBT\x01".to_vec();
        old.extend_from_slice(&[1; 16]);
        old.extend_from_slice(&3_u64.to_be_bytes());
        old.push(2);
        old.extend_from_slice(&[0; 20]);
        let sealer = TokenSealer::new([1; 16]);
        assert!(sealer.generation::<First>(&old).is_err());

        let mut wrong_format = sealer.seal::<First>(3, &[2; 32], b"body").unwrap().into_bytes();
        wrong_format[FORMAT.len() - 1] = 1;
        assert!(sealer.generation::<First>(&wrong_format).is_err());
    }
}
