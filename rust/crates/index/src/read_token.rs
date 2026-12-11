use std::marker::PhantomData;

use aes_siv::{KeyInit, siv::Aes256Siv};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use rtdb_value::error::{Anomaly, IncorrectKind, Kind, Result};

const FORMAT: &[u8] = b"RTDBT\x03";
const DERIVATION_CONTEXT: &[u8] = b"rtdb.v1/aes-siv-512/1";
const HEADER_BYTES: usize = FORMAT.len() + 16 + 8 + 32;
const TAG_BYTES: usize = 16;

/// Byte budget for a typed read request or the sealed answer recipes replayed by a Submit.
pub const READ_ENVELOPE_BYTES: usize = 4 * 1024 * 1024;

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
        let kind = Kind::Incorrect(IncorrectKind::InvalidReadWitness);
        Anomaly::from_code(kind.code(), "The derived read witness is invalid or its cut is no longer retained")
    }
}

/// Distinct envelope purpose for the content address of a typed answer's held ranges.
pub struct AnswerReadToken;

impl TokenPayload for AnswerReadToken {
    const PURPOSE: &'static str = "rtdb.read/answer-handle/v1";
    const MAX_BYTES: usize = AnswerHandle::WIDTH;

    fn invalid() -> Anomaly { DerivedReadToken::invalid() }
}

/// Opaque caller-carried replay operands, separate from the held observation address.
pub struct AnswerRecipeToken;

impl TokenPayload for AnswerRecipeToken {
    const PURPOSE: &'static str = "rtdb.read/answer-recipe/v1";
    const MAX_BYTES: usize = READ_ENVELOPE_BYTES - HEADER_BYTES - TAG_BYTES;

    fn invalid() -> Anomaly { AnswerReadToken::invalid() }
}

/// Content address of an answer observation within its retained cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct AnswerHandle {
    pub position: u64,
    pub digest: [u8; 32],
}

impl AnswerHandle {
    pub const WIDTH: usize = 8 + 32;

    pub fn from_body(position: u64, body: &[u8]) -> Self {
        Self { position, digest: Sha256::new_with_prefix(b"rtdb.read/held-answer/v1\0").chain_update(body).finalize().into() }
    }

    pub fn to_bytes(self) -> [u8; Self::WIDTH] {
        let mut bytes = [0; Self::WIDTH];
        bytes[..8].copy_from_slice(&self.position.to_be_bytes());
        bytes[8..].copy_from_slice(&self.digest);
        bytes
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let (position, digest) = bytes.split_first_chunk::<8>().ok_or_else(AnswerReadToken::invalid)?;
        let digest = digest.try_into().map_err(|_| AnswerReadToken::invalid())?;
        Ok(Self { position: u64::from_be_bytes(*position), digest })
    }
}

/// An opaque work position for a typed section scan.
pub struct SectionCursorToken;

impl SectionCursorToken {
    /// The largest section cursor the token sealer can put on the wire, including its envelope.
    pub const MAX_SEALED_BYTES: usize = Self::MAX_BYTES + HEADER_BYTES + TAG_BYTES;
}

impl TokenPayload for SectionCursorToken {
    const PURPOSE: &'static str = "rtdb.read/section-cursor/v1";
    const MAX_BYTES: usize = 32 * 1024 * 1024;

    fn invalid() -> Anomaly {
        let kind = Kind::Incorrect(IncorrectKind::InvalidPredicate);
        Anomaly::from_code(kind.code(), "The section cursor does not match the retained read")
    }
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
        let sealed = cipher(key).encrypt([bytes.as_slice(), P::PURPOSE.as_bytes()], payload).map_err(|_| P::invalid())?;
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
        let plaintext = cipher(key).decrypt([header, P::PURPOSE.as_bytes()], encrypted).map_err(|_| P::invalid())?;
        Ok(Zeroizing::new(plaintext))
    }
}

fn cipher(key: &[u8; 32]) -> Aes256Siv {
    use hmac::{Hmac, Mac};

    fn mac(key: &[u8]) -> Hmac<Sha256> {
        <Hmac<Sha256> as Mac>::new_from_slice(key).expect("HMAC accepts keys of any length")
    }

    // HKDF-SHA256 with the existing read-token salt and info, expanded to the 64-byte SIV key.
    let mut extract = mac(DERIVATION_CONTEXT);
    extract.update(key);
    let prk = Zeroizing::new(<[u8; 32]>::from(extract.finalize().into_bytes()));

    let mut first = mac(prk.as_ref());
    first.update(DERIVATION_CONTEXT);
    first.update(&[1]);
    let first = Zeroizing::new(<[u8; 32]>::from(first.finalize().into_bytes()));

    let mut second = mac(prk.as_ref());
    second.update(first.as_ref());
    second.update(DERIVATION_CONTEXT);
    second.update(&[2]);
    let second = Zeroizing::new(<[u8; 32]>::from(second.finalize().into_bytes()));

    let mut output = Zeroizing::new([0u8; 64]);
    output[..32].copy_from_slice(first.as_ref());
    output[32..].copy_from_slice(second.as_ref());
    Aes256Siv::new((&*output).into())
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
    fn index_read_tokens_keep_their_distinct_envelope_purposes() {
        fn header<P: TokenPayload>(sealer: &TokenSealer, purpose: &str) -> Vec<u8> {
            let sealed = sealer.seal::<P>(3, &[2; 32], b"body").unwrap().into_bytes();
            let purpose_digest: [u8; 32] = Sha256::digest(purpose.as_bytes()).into();
            let expected = [
                b"RTDBT\x03".as_slice(),
                &[1; 16],
                &3_u64.to_be_bytes(),
                &purpose_digest,
            ].concat();
            assert!(sealed.starts_with(&expected));
            sealed
        }

        let sealer = TokenSealer::new([1; 16]);
        let derived = header::<DerivedReadToken>(&sealer, "rtdb.read/derived-witness/v1");
        let answer = header::<AnswerReadToken>(&sealer, "rtdb.read/answer-handle/v1");
        let cursor = header::<SectionCursorToken>(&sealer, "rtdb.read/section-cursor/v1");
        assert!(sealer.open::<DerivedReadToken>(3, &[2; 32], &answer).is_err());
        assert!(sealer.open::<AnswerReadToken>(3, &[2; 32], &cursor).is_err());
        assert!(sealer.open::<SectionCursorToken>(3, &[2; 32], &derived).is_err());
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
