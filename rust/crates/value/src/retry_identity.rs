//! Typed retry identity: the one representation of a retry key's lifetime, horizon, and canonical ledger bytes.
//!
//! Every retry key belongs to exactly one closed lifetime class:
//! - [`RetryIdentity::Perpetual`] (`[0x00, ..payload]`, 17..=64 ledger bytes, 16..=63 non-zero payload bytes): never
//!   expires, and its leading `0x00` tag byte is disjoint from both bounded keys (`>= 0x80`) and rejected untagged
//!   raw byte slices (`0x01..=0x7F`).
//! - [`RetryIdentity::Bounded`] (`[(horizon_be | 0x80), ..nonce]`, 24..=64 ledger bytes, nonnegative `i64` horizon in
//!   microseconds since the Unix epoch, 16..=56 non-zero nonce bytes): carries its own horizon in its canonical ledger
//!   bytes so no caller can present the identity with another horizon, and admission, replay, and reclamation all judge
//!   expiry from the same typed horizon.
//!
//! No public constructor accepts an untagged raw byte slice as an arbitrary retry key without explicit lifetime decoding;
//! untagged `0x01..=0x7F` prefixes, truncated bounded keys (`< 24` bytes), negative horizons, all-zero payloads/nonces,
//! and out-of-range lengths are rejected at construction and deserialization.

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{
    error::{Anomaly, Code, IncorrectKind, Kind, Result},
    timestamp::Timestamp,
};

pub const INVALID_RETRY_IDENTITY: Code = Code::new("rtdb/invalid-retry-identity", Kind::Incorrect(IncorrectKind::Invalid));

/// Leading canonical ledger byte identifying a [`RetryIdentity::Perpetual`] key.
pub const PERPETUAL_TAG: u8 = 0x00;
/// High bit on the leading canonical ledger byte identifying a [`RetryIdentity::Bounded`] key.
pub const BOUNDED_BIT: u8 = 0x80;

/// The bytes of a bounded key that hold its class bit and big-endian horizon.
pub const HORIZON_BYTES: usize = 8;
/// Payload length bounds for a perpetual key (excluding its leading [`PERPETUAL_TAG`] byte).
pub const MIN_PERPETUAL_PAYLOAD_BYTES: usize = 16;
pub const MAX_PERPETUAL_PAYLOAD_BYTES: usize = 63;
/// Total canonical ledger length of the shortest perpetual key (`1 + 16 = 17` bytes).
pub const MIN_PERPETUAL_LEDGER_BYTES: usize = 1 + MIN_PERPETUAL_PAYLOAD_BYTES;
/// Nonce length bounds for a bounded key (excluding its 8-byte horizon header).
pub const MIN_NONCE_BYTES: usize = 16;
pub const MAX_NONCE_BYTES: usize = 56;
/// Total canonical ledger length of the shortest bounded key (`8 + 16 = 24` bytes).
pub const MIN_BOUNDED_LEDGER_BYTES: usize = HORIZON_BYTES + MIN_NONCE_BYTES;
/// Maximum canonical ledger length for any retry identity.
pub const MAX_LEDGER_BYTES: usize = 64;

/// Closed lifetime classification of a [`RetryIdentity`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RetryLifetime {
    Perpetual,
    Bounded,
}

/// A validated perpetual retry identity whose canonical ledger form is `[0x00, ..payload]` (17..=64 bytes).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PerpetualIdentity {
    bytes: Vec<u8>,
}

impl PerpetualIdentity {
    /// Constructs a perpetual identity from a caller payload of 16..=63 non-zero bytes.
    pub fn new(payload: impl AsRef<[u8]>) -> Result<Self> {
        let payload = payload.as_ref();
        if !(MIN_PERPETUAL_PAYLOAD_BYTES..=MAX_PERPETUAL_PAYLOAD_BYTES).contains(&payload.len()) {
            return Err(Anomaly::from_code(
                INVALID_RETRY_IDENTITY,
                "A perpetual retry identity needs a payload of 16 to 63 bytes",
            ));
        }
        if payload.iter().all(|&byte| byte == 0) {
            return Err(Anomaly::from_code(
                INVALID_RETRY_IDENTITY,
                "A perpetual retry identity payload must not be all zero",
            ));
        }
        let mut bytes = Vec::with_capacity(1 + payload.len());
        bytes.push(PERPETUAL_TAG);
        bytes.extend_from_slice(payload);
        Ok(Self { bytes })
    }

    /// Constructs a perpetual identity preserving all 32 bytes of a non-zero digest (`[0x00, ..digest]`, 33 ledger bytes).
    pub fn from_digest(digest: [u8; 32]) -> Result<Self> {
        Self::new(digest)
    }

    /// The perpetual payload bytes without the leading [`PERPETUAL_TAG`] byte.
    pub fn payload(&self) -> &[u8] {
        &self.bytes[1..]
    }

    /// Canonical ledger bytes (`[0x00, ..payload]`, 17..=64 bytes).
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Consumes the identity and returns its canonical ledger bytes.
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

/// A validated bounded retry identity whose canonical ledger form is `[(horizon_be | 0x80), ..nonce]` (24..=64 bytes).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BoundedIdentity {
    bytes: Vec<u8>,
    horizon: Timestamp,
}

impl PartialOrd for BoundedIdentity {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for BoundedIdentity {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.bytes.cmp(&other.bytes)
    }
}

impl BoundedIdentity {
    /// Constructs a bounded retry identity valid until `horizon` (`>= 0`) with a non-zero `nonce` of 16..=56 bytes.
    pub fn new(horizon: Timestamp, nonce: impl AsRef<[u8]>) -> Result<Self> {
        let nonce = nonce.as_ref();
        if horizon.0 < 0 || !(MIN_NONCE_BYTES..=MAX_NONCE_BYTES).contains(&nonce.len()) {
            return Err(Anomaly::from_code(
                INVALID_RETRY_IDENTITY,
                "A bounded retry identity needs a horizon at or after the Unix epoch and a nonce of 16 to 56 bytes",
            ));
        }
        if nonce.iter().all(|&byte| byte == 0) {
            return Err(Anomaly::from_code(
                INVALID_RETRY_IDENTITY,
                "A bounded retry identity nonce must not be all zero",
            ));
        }
        let mut head = horizon.0.to_be_bytes();
        head[0] |= BOUNDED_BIT;
        let mut bytes = Vec::with_capacity(HORIZON_BYTES + nonce.len());
        bytes.extend_from_slice(&head);
        bytes.extend_from_slice(nonce);
        Ok(Self { bytes, horizon })
    }

    /// Constructs a bounded retry identity minted for one call under a non-zero 16-byte random `nonce`.
    /// A horizon before the Unix epoch clamps to `Timestamp(0)`, which every admission refuses as expired.
    pub fn minted(horizon: Timestamp, nonce: [u8; 16]) -> Result<Self> {
        Self::new(Timestamp(horizon.0.max(0)), nonce)
    }

    /// The horizon encoded into this identity.
    pub fn horizon(&self) -> Timestamp {
        self.horizon
    }

    /// The caller nonce bytes without the 8-byte horizon header.
    pub fn nonce(&self) -> &[u8] {
        &self.bytes[HORIZON_BYTES..]
    }

    /// Canonical ledger bytes (`[(horizon_be | 0x80), ..nonce]`, 24..=64 bytes).
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Consumes the identity and returns its canonical ledger bytes.
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }

    /// Whether this bounded identity has reached its horizon at `witnessed`.
    pub fn expired(&self, witnessed: Option<Timestamp>) -> bool {
        witnessed.is_some_and(|witnessed| witnessed >= self.horizon)
    }
}

/// Sealed retry identity carrying its lifetime class explicitly.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum RetryIdentity {
    Perpetual(PerpetualIdentity),
    Bounded(BoundedIdentity),
}

impl PartialOrd for RetryIdentity {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RetryIdentity {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.as_bytes().cmp(other.as_bytes())
    }
}

impl From<PerpetualIdentity> for RetryIdentity {
    fn from(value: PerpetualIdentity) -> Self {
        Self::Perpetual(value)
    }
}

impl From<BoundedIdentity> for RetryIdentity {
    fn from(value: BoundedIdentity) -> Self {
        Self::Bounded(value)
    }
}

impl RetryIdentity {
    /// Constructs a perpetual retry identity from 16..=63 non-zero payload bytes.
    pub fn perpetual(payload: impl AsRef<[u8]>) -> Result<Self> {
        PerpetualIdentity::new(payload).map(Self::Perpetual)
    }

    /// Constructs a perpetual retry identity from a non-zero 32-byte digest.
    pub fn perpetual_digest(digest: [u8; 32]) -> Result<Self> {
        PerpetualIdentity::from_digest(digest).map(Self::Perpetual)
    }

    /// Constructs a bounded retry identity from a nonnegative `horizon` and 16..=56 non-zero nonce bytes.
    pub fn bounded(horizon: Timestamp, nonce: impl AsRef<[u8]>) -> Result<Self> {
        BoundedIdentity::new(horizon, nonce).map(Self::Bounded)
    }

    /// Decodes canonical ledger bytes into a typed [`RetryIdentity`].
    ///
    /// - `0x00` prefix requires 17..=64 bytes with a non-zero payload ([`Self::Perpetual`]).
    /// - `>= 0x80` prefix requires 24..=64 bytes with a nonnegative horizon and non-zero nonce ([`Self::Bounded`]).
    /// - `0x01..=0x7F` prefixes, empty inputs, and out-of-range lengths are rejected.
    pub fn decode_ledger_bytes(bytes: &[u8]) -> Result<Self> {
        let Some((&first, rest)) = bytes.split_first() else {
            return Err(Anomaly::from_code(INVALID_RETRY_IDENTITY, "A retry identity cannot be empty"));
        };
        if bytes.len() > MAX_LEDGER_BYTES {
            return Err(Anomaly::from_code(INVALID_RETRY_IDENTITY, "A retry identity exceeds 64 bytes"));
        }
        if first == PERPETUAL_TAG {
            return PerpetualIdentity::new(rest).map(Self::Perpetual);
        }
        if first & BOUNDED_BIT != 0 {
            if bytes.len() < MIN_BOUNDED_LEDGER_BYTES {
                return Err(Anomaly::from_code(
                    INVALID_RETRY_IDENTITY,
                    "A bounded retry identity must contain 24 to 64 bytes",
                ));
            }
            let mut head = [0u8; HORIZON_BYTES];
            head.copy_from_slice(&bytes[..HORIZON_BYTES]);
            head[0] &= !BOUNDED_BIT;
            let horizon = Timestamp(i64::from_be_bytes(head));
            return BoundedIdentity::new(horizon, &bytes[HORIZON_BYTES..]).map(Self::Bounded);
        }
        Err(Anomaly::from_code(
            INVALID_RETRY_IDENTITY,
            "Untagged retry identity bytes (leading byte 0x01..=0x7F) are refused",
        ))
    }

    /// The lifetime class of this identity.
    pub fn lifetime(&self) -> RetryLifetime {
        match self {
            Self::Perpetual(_) => RetryLifetime::Perpetual,
            Self::Bounded(_) => RetryLifetime::Bounded,
        }
    }

    /// The horizon of a bounded identity, or `None` for a perpetual identity.
    pub fn horizon(&self) -> Option<Timestamp> {
        match self {
            Self::Perpetual(_) => None,
            Self::Bounded(bounded) => Some(bounded.horizon()),
        }
    }

    /// Whether this identity has reached its horizon at `witnessed`. A perpetual identity never expires, and nothing
    /// expires while no bound is witnessed.
    pub fn expired(&self, witnessed: Option<Timestamp>) -> bool {
        match self {
            Self::Perpetual(_) => false,
            Self::Bounded(bounded) => bounded.expired(witnessed),
        }
    }

    /// Canonical ledger bytes (`17..=64` bytes for perpetual, `24..=64` bytes for bounded).
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Perpetual(perpetual) => perpetual.as_bytes(),
            Self::Bounded(bounded) => bounded.as_bytes(),
        }
    }

    /// Consumes this identity and returns its canonical ledger bytes.
    pub fn into_bytes(self) -> Vec<u8> {
        match self {
            Self::Perpetual(perpetual) => perpetual.into_bytes(),
            Self::Bounded(bounded) => bounded.into_bytes(),
        }
    }

    /// Derives a ledger identity from `digest` preserving this identity's lifetime class and horizon.
    pub fn derived(&self, digest: [u8; 32]) -> Result<Self> {
        match self {
            Self::Perpetual(_) => Self::perpetual_digest(digest),
            Self::Bounded(bounded) => Self::bounded(bounded.horizon(), digest),
        }
    }

    /// Decodes canonical ledger bytes and returns their horizon (`None` for perpetual, `Some(h)` for bounded).
    /// Malformed or untagged bytes return `Err(INVALID_RETRY_IDENTITY)` instead of silently reading as perpetual.
    pub fn horizon_of_ledger_bytes(bytes: &[u8]) -> Result<Option<Timestamp>> {
        Ok(Self::decode_ledger_bytes(bytes)?.horizon())
    }

    /// Decodes canonical ledger bytes and reports whether the identity has expired at `witnessed`.
    /// Malformed or untagged bytes return `Err(INVALID_RETRY_IDENTITY)` instead of silently reading as perpetual.
    pub fn expired_ledger_bytes(bytes: &[u8], witnessed: Option<Timestamp>) -> Result<bool> {
        Ok(Self::decode_ledger_bytes(bytes)?.expired(witnessed))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "lifetime", rename_all = "snake_case", deny_unknown_fields)]
enum RetryIdentityWire<'a> {
    Perpetual {
        payload: std::borrow::Cow<'a, [u8]>,
    },
    Bounded {
        horizon_micros: i64,
        nonce: std::borrow::Cow<'a, [u8]>,
    },
}

impl Serialize for RetryIdentity {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let wire = match self {
            Self::Perpetual(perpetual) => RetryIdentityWire::Perpetual {
                payload: std::borrow::Cow::Borrowed(perpetual.payload()),
            },
            Self::Bounded(bounded) => RetryIdentityWire::Bounded {
                horizon_micros: bounded.horizon().0,
                nonce: std::borrow::Cow::Borrowed(bounded.nonce()),
            },
        };
        wire.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for RetryIdentity {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let wire = RetryIdentityWire::deserialize(deserializer)?;
        match wire {
            RetryIdentityWire::Perpetual { payload } => {
                Self::perpetual(payload.as_ref()).map_err(serde::de::Error::custom)
            }
            RetryIdentityWire::Bounded { horizon_micros, nonce } => {
                Self::bounded(Timestamp(horizon_micros), nonce.as_ref()).map_err(serde::de::Error::custom)
            }
        }
    }
}

impl Serialize for PerpetualIdentity {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        RetryIdentityWire::Perpetual {
            payload: std::borrow::Cow::Borrowed(self.payload()),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for PerpetualIdentity {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        match RetryIdentity::deserialize(deserializer)? {
            RetryIdentity::Perpetual(perpetual) => Ok(perpetual),
            RetryIdentity::Bounded(_) => Err(serde::de::Error::custom("expected perpetual retry identity")),
        }
    }
}

impl Serialize for BoundedIdentity {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        RetryIdentityWire::Bounded {
            horizon_micros: self.horizon().0,
            nonce: std::borrow::Cow::Borrowed(self.nonce()),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for BoundedIdentity {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        match RetryIdentity::deserialize(deserializer)? {
            RetryIdentity::Bounded(bounded) => Ok(bounded),
            RetryIdentity::Perpetual(_) => Err(serde::de::Error::custom("expected bounded retry identity")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bounded_identity_carries_its_horizon_and_expires_exactly_there() {
        for at in [0, 1, 1_800_000_000_000_000, i64::MAX] {
            let key = RetryIdentity::bounded(Timestamp(at), [7; 24]).unwrap();
            assert_eq!(key.lifetime(), RetryLifetime::Bounded);
            assert_eq!((key.as_bytes().len(), key.horizon()), (32, Some(Timestamp(at))));
            assert_eq!(RetryIdentity::decode_ledger_bytes(key.as_bytes()).unwrap(), key);
            assert!(key.expired(Some(Timestamp(at))));
            assert!(!key.expired(None));
            if at > 0 {
                assert!(!key.expired(Some(Timestamp(at - 1))));
            }
        }
    }

    #[test]
    fn a_perpetual_identity_never_expires_and_preserves_full_digest() {
        let digest = [0xff; 32];
        let key = RetryIdentity::perpetual_digest(digest).unwrap();
        assert_eq!(key.lifetime(), RetryLifetime::Perpetual);
        assert_eq!(key.horizon(), None);
        assert!(!key.expired(Some(Timestamp::MAX)));
        assert_eq!(key.as_bytes().len(), 33);
        assert_eq!(key.as_bytes()[0], PERPETUAL_TAG);
        assert_eq!(&key.as_bytes()[1..], &digest);
        assert_eq!(RetryIdentity::decode_ledger_bytes(key.as_bytes()).unwrap(), key);
    }

    #[test]
    fn a_derived_identity_keeps_its_class_and_horizon() {
        let bounded = RetryIdentity::bounded(Timestamp(42), [7; 16]).unwrap();
        let derived_bounded = bounded.derived([0x11; 32]).unwrap();
        assert_eq!(derived_bounded.lifetime(), RetryLifetime::Bounded);
        assert_eq!(derived_bounded.horizon(), Some(Timestamp(42)));
        assert_eq!(&derived_bounded.as_bytes()[HORIZON_BYTES..], [0x11; 32].as_slice());

        let perpetual = RetryIdentity::perpetual([7; 16]).unwrap();
        let derived_perpetual = perpetual.derived([0xff; 32]).unwrap();
        assert_eq!(derived_perpetual.lifetime(), RetryLifetime::Perpetual);
        assert_eq!(derived_perpetual.horizon(), None);
        assert_eq!(&derived_perpetual.as_bytes()[1..], [0xff; 32].as_slice());
    }

    #[test]
    fn another_horizon_is_another_key() {
        let nonce = [7; 24];
        assert_ne!(
            RetryIdentity::bounded(Timestamp(1), nonce).unwrap(),
            RetryIdentity::bounded(Timestamp(2), nonce).unwrap(),
        );
    }

    #[test]
    fn malformed_constructions_and_untagged_ledger_bytes_are_refused() {
        assert!(RetryIdentity::bounded(Timestamp(-1), [1; 16]).is_err());
        assert!(RetryIdentity::bounded(Timestamp(1), [1; 15]).is_err());
        assert!(RetryIdentity::bounded(Timestamp(1), [1; 57]).is_err());
        assert!(RetryIdentity::bounded(Timestamp(1), [0; 16]).is_err());

        assert!(RetryIdentity::perpetual([1; 15]).is_err());
        assert!(RetryIdentity::perpetual([1; 64]).is_err());
        assert!(RetryIdentity::perpetual([0; 16]).is_err());

        assert!(RetryIdentity::decode_ledger_bytes(&[]).is_err());
        assert!(RetryIdentity::decode_ledger_bytes(&[0x00; 16]).is_err());
        assert!(RetryIdentity::decode_ledger_bytes(&[0x00; 17]).is_err());
        assert!(RetryIdentity::decode_ledger_bytes(&[0x01; 16]).is_err());
        assert!(RetryIdentity::decode_ledger_bytes(&[0x7f; 32]).is_err());
        assert!(RetryIdentity::decode_ledger_bytes(&[0x80; 23]).is_err());
        assert!(RetryIdentity::decode_ledger_bytes(&[0x80; 24]).is_err());
        assert!(RetryIdentity::decode_ledger_bytes(&[0xff; 16]).is_err());
        assert!(RetryIdentity::horizon_of_ledger_bytes(&[0x01; 16]).is_err());
        assert!(RetryIdentity::expired_ledger_bytes(&[0x80; 23], Some(Timestamp::MAX)).is_err());
    }

    #[test]
    fn serde_round_trips_tagged_identities_and_rejects_raw_byte_arrays() {
        let perpetual = RetryIdentity::perpetual([3; 16]).unwrap();
        let json = serde_json::to_string(&perpetual).unwrap();
        assert_eq!(serde_json::from_str::<RetryIdentity>(&json).unwrap(), perpetual);

        let bounded = RetryIdentity::bounded(Timestamp(99), [4; 16]).unwrap();
        let json = serde_json::to_string(&bounded).unwrap();
        assert_eq!(serde_json::from_str::<RetryIdentity>(&json).unwrap(), bounded);

        assert!(serde_json::from_str::<RetryIdentity>("[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16]").is_err());
        assert!(serde_json::from_str::<RetryIdentity>(r#"{"lifetime":"perpetual","payload":[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]}"#).is_err());
        assert!(serde_json::from_str::<RetryIdentity>(r#"{"lifetime":"bounded","horizon_micros":-1,"nonce":[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]}"#).is_err());
    }
}
