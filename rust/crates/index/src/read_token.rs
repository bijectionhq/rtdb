#[cfg(any(test, feature = "token-sealing"))]
use std::marker::PhantomData;

#[cfg(any(test, feature = "token-sealing"))]
use rtdb_seal::{Binding, KeyMaterial, KeySource, NonceMode, Record};
use sha2::{Digest, Sha256};
#[cfg(any(test, feature = "token-sealing"))]
use crate::token_place;
#[cfg(any(test, feature = "token-sealing"))]
use zeroize::Zeroizing;

use rtdb_value::{codec::{image, read_image}, error::{Anomaly, IncorrectKind, Kind, Result}};

#[path = "read_token_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_token_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;

const LOCATOR_BYTES: usize = read_token_step::locator_width(16, 32);
#[cfg(any(test, feature = "token-sealing"))]
const _: () = assert!(LOCATOR_BYTES == crate::token_place::PLACE_BYTES);
/// Fixed derived-mode `Record` overhead: 5-byte magic + format + mode + 16-byte SIV tag.
const RECORD_DERIVED_OVERHEAD: usize = read_token_step::record_overhead(5, 16);
#[cfg(any(test, feature = "token-sealing"))]
const _: () = assert!(RECORD_DERIVED_OVERHEAD == Record::sealed_size(false, 0).unwrap());
const TOKEN_OVERHEAD: usize = read_token_step::token_overhead(LOCATOR_BYTES, RECORD_DERIVED_OVERHEAD);

#[cfg(any(test, feature = "token-sealing"))]
struct ReadTokenKey;

#[cfg(any(test, feature = "token-sealing"))]
impl KeySource for ReadTokenKey {
    const DOMAIN: &'static str = "rtdb.read/token-key/v1";
}

/// Byte budget for a typed read request or the sealed answer recipes replayed by a Submit.
pub const READ_ENVELOPE_BYTES: usize = 4 * 1024 * 1024;

pub trait TokenPayload {
    const PURPOSE: &'static str;
    const MAX_BYTES: usize;
    /// The largest token including its wire envelope.
    const MAX_SEALED_BYTES: usize = read_token_step::sealed_limit(Self::MAX_BYTES, TOKEN_OVERHEAD);

    fn invalid() -> Anomaly;
}

/// Distinct envelope purpose for typed derived-index read evidence.
pub struct DerivedReadToken;

impl TokenPayload for DerivedReadToken {
    const PURPOSE: &'static str = "rtdb.read/derived-witness/v1";
    const MAX_BYTES: usize = read_token_step::witness_limit();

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
    const MAX_BYTES: usize = READ_ENVELOPE_BYTES - TOKEN_OVERHEAD;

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

    pub fn to_bytes(self) -> Vec<u8> {
        let Self { position, digest } = self;
        image(&stored::Handle { position, digest })
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if !read_token_step::handle_width(bytes.len(), Self::WIDTH) {
            return Err(AnswerReadToken::invalid());
        }
        let stored::Handle { position, digest } = read_image(bytes).map_err(|_| AnswerReadToken::invalid())?;
        Ok(Self { position, digest })
    }
}

/// An opaque work position for a typed section scan.
pub struct SectionCursorToken;

impl TokenPayload for SectionCursorToken {
    const PURPOSE: &'static str = "rtdb.read/section-cursor/v1";
    const MAX_BYTES: usize = read_token_step::cursor_limit();

    fn invalid() -> Anomaly {
        let kind = Kind::Incorrect(IncorrectKind::InvalidPredicate);
        Anomaly::from_code(kind.code(), "The section cursor does not match the retained read")
    }
}

#[cfg(any(test, feature = "token-sealing"))]
pub struct Sealed<P: TokenPayload> {
    bytes: Vec<u8>,
    payload: PhantomData<P>,
}

#[cfg(any(test, feature = "token-sealing"))]
impl<P: TokenPayload> Sealed<P> {
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

#[cfg(any(test, feature = "token-sealing"))]
fn purpose<P: TokenPayload>() -> [u8; 32] { Sha256::digest(P::PURPOSE.as_bytes()).into() }

#[cfg(any(test, feature = "token-sealing"))]
pub struct TokenSealer {
    database: [u8; 16],
}

#[cfg(any(test, feature = "token-sealing"))]
impl TokenSealer {
    pub fn new(database: [u8; 16]) -> Self {
        Self { database }
    }

    pub fn seal<P: TokenPayload>(&self, generation: u64, key: &[u8; 32], payload: &[u8]) -> Result<Sealed<P>> {
        if !read_token_step::payload_fits(payload.len(), P::MAX_BYTES) {
            return Err(P::invalid());
        }
        let binding = self.binding::<P>(generation);
        let sealed = Record::seal(&KeyMaterial::<ReadTokenKey>::copy_from(key), &binding, NonceMode::Derived, payload)
            .map_err(|_| P::invalid())?;
        let bytes = token_place::written(&self.database, generation, &purpose::<P>(), sealed.as_bytes());
        Ok(Sealed { bytes, payload: PhantomData })
    }

    pub fn generation<P: TokenPayload>(&self, bytes: &[u8]) -> Result<u64> {
        self.parts::<P>(bytes).map(|(generation, _)| generation)
    }

    pub fn open<P: TokenPayload>(&self, generation: u64, key: &[u8; 32], bytes: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
        let (stored_generation, record) = self.parts::<P>(bytes)?;
        if stored_generation != generation {
            return Err(P::invalid());
        }
        Record::open_bytes(&KeyMaterial::<ReadTokenKey>::copy_from(key), &self.binding::<P>(generation), record)
            .map_err(|_| P::invalid())
    }

    fn parts<'a, P: TokenPayload>(&self, bytes: &'a [u8]) -> Result<(u64, &'a [u8])> {
        let (generation, record) = token_place::read(&self.database, &purpose::<P>(), bytes).ok_or_else(P::invalid)?;
        let payload_size = Record::derived_payload_size(record).ok_or_else(P::invalid)?;
        if payload_size > P::MAX_BYTES {
            return Err(P::invalid());
        }
        Ok((generation, record))
    }

    fn binding<P: TokenPayload>(&self, generation: u64) -> Binding {
        Binding::new(P::PURPOSE).with_part(&self.database).with_u64(generation)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_answer_handle_is_its_position_and_its_digest_and_nothing_else() {
        let handle = AnswerHandle { position: 0x0102_0304_0506_0708, digest: [9; 32] };
        let bytes = handle.to_bytes();
        assert_eq!(bytes, [&[1, 2, 3, 4, 5, 6, 7, 8][..], &[9; 32]].concat());
        assert_eq!(bytes.len(), AnswerHandle::WIDTH);
        assert_eq!(AnswerHandle::from_bytes(&bytes).unwrap(), handle);
        for other in [&bytes[1..], &bytes[..39], &[&bytes[..], &[0]].concat()] {
            assert_eq!(AnswerHandle::from_bytes(other).unwrap_err().code, AnswerReadToken::invalid().code);
        }
    }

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
        assert_eq!(&bytes[LOCATOR_BYTES..], &[
            b'R', b'T', b'D', b'B', b'R', 1, 0,
            0xf3, 0xd2, 0x83, 0xd9, 0x30, 0x0e, 0xbb, 0x44, 0x18, 0x7a,
            0x2d, 0x18, 0x49, 0xda, 0x2a, 0xfb, 0x97, 0x12, 0xec, 0x85,
        ]);
        assert_eq!(sealer.open::<First>(3, &key, &bytes).unwrap().as_slice(), b"body");
        assert!(sealer.seal::<First>(3, &key, b"too long").is_err());
        assert!(sealer.open::<First>(4, &key, &bytes).is_err());
        let mut changed_generation = bytes.clone();
        changed_generation[16..24].copy_from_slice(&4_u64.to_be_bytes());
        assert_eq!(sealer.generation::<First>(&changed_generation).unwrap(), 4);
        assert!(sealer.open::<First>(4, &key, &changed_generation).is_err());
        assert!(sealer.open::<First>(3, &[5; 32], &bytes).is_err());
        let other_database = TokenSealer::new([6; 16]);
        assert!(other_database.open::<First>(3, &key, &bytes).is_err());
        let mut moved = bytes.clone();
        moved[..16].copy_from_slice(&[6; 16]);
        assert!(other_database.open::<First>(3, &key, &moved).is_err());
        assert!(sealer.generation::<Second>(&bytes).is_err());

        let mut relabeled = bytes;
        relabeled[LOCATOR_BYTES - 32..LOCATOR_BYTES].copy_from_slice(&Sha256::digest(Second::PURPOSE.as_bytes()));
        assert!(sealer.open::<Second>(3, &key, &relabeled).is_err());
    }

    #[test]
    fn index_read_tokens_keep_their_distinct_envelope_purposes() {
        fn header<P: TokenPayload>(sealer: &TokenSealer, purpose: &str) -> Vec<u8> {
            let sealed = sealer.seal::<P>(3, &[2; 32], b"body").unwrap().into_bytes();
            let purpose_digest: [u8; 32] = Sha256::digest(purpose.as_bytes()).into();
            let expected = [
                [1; 16].as_slice(),
                &3_u64.to_be_bytes(),
                &purpose_digest,
                b"RTDBR\x01\x00",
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
    fn token_sealer_refuses_previous_formats_and_oversize_records_before_key_lookup() {
        let sealer = TokenSealer::new([1; 16]);
        let key = [2; 32];
        let bytes = sealer.seal::<First>(3, &key, b"body").unwrap().into_bytes();
        assert_eq!(bytes.len(), First::MAX_SEALED_BYTES);
        assert_eq!(sealer.generation::<First>(&bytes).unwrap(), 3);

        let mut old = b"RTDBT\x03".to_vec();
        old.extend_from_slice(&bytes[..LOCATOR_BYTES]);
        old.extend_from_slice(&[0; 20]);
        assert!(sealer.generation::<First>(&old).is_err());

        let mut oversized = bytes.clone();
        oversized.push(0);
        assert!(sealer.generation::<First>(&oversized).is_err());

        let mut wrong_format = bytes;
        wrong_format[LOCATOR_BYTES + b"RTDBR".len()] ^= 1;
        assert!(sealer.generation::<First>(&wrong_format).is_err());
    }
}
