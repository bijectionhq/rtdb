//! The retry key's canonical bytes determine its lifetime and horizon.
//!
//! A caller states an opaque [`IdempotencyKey`] and its horizon apart, and [`RetryIdentity::keyed`] joins them.
//! The layout below is the ledger's own, and no caller builds it.
//!
//! A [`RetryIdentity::Perpetual`] has a leading zero and 16 to 63 payload bytes.
//! A [`RetryIdentity::Bounded`] starts with a big-endian horizon in microseconds
//! since the Unix epoch, tagged with the high bit, followed by 16 to 56 nonce bytes.
//! Each payload or nonce must contain at least one nonzero byte.
//! Construction and deserialization reject untagged prefixes (`0x01..=0x7f`),
//! negative horizons, invalid lengths and all-zero payloads or nonces.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use rtdb_storage_encoding::hash::Digest;
use rtdb_value::{error::{Anomaly, Code, IncorrectKind, Kind, Result}, timestamp::Timestamp};

/// The part of an order digest carried beside its lifecycle issue stamp.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == identity@.take(24)))]
pub fn lifecycle_nonce(identity: &[u8; 32]) -> [u8; 24] {
    let (prefix, _) = identity.split_at(24);
    let mut nonce = [0; 24];
    nonce.copy_from_slice(prefix);
    nonce
}

/// Fixed-width administrative key shared by Fork, Attach, DiscardFork and other lifecycle orders.
/// The cell separately admits the unsigned issue stamp against its register clock.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == rtdb_value::big_endian::bytes(issued_at_millis) + nonce@,
))]
pub fn lifecycle_key(issued_at_millis: u64, nonce: [u8; 24]) -> [u8; 32] {
    let mut bytes = [0; 32];
    let (stamp, tail) = bytes.split_at_mut(8);
    stamp.copy_from_slice(&rtdb_value::big_endian::encode(issued_at_millis));
    tail.copy_from_slice(&nonce);
    bytes
}

/// Decode the exact wire shape before applying clock policy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> bytes@.len() == 32,
    out matches Some((stamp, nonce)) ==> stamp == rtdb_value::big_endian::value(bytes@)
        && nonce@ == bytes@.skip(8) && bytes@ == rtdb_value::big_endian::bytes(stamp) + nonce@,
))]
pub fn lifecycle_parts(bytes: &[u8]) -> Option<(u64, [u8; 24])> {
    let (stamp, tail) = rtdb_value::big_endian::split(bytes)?;
    if tail.len() != 24 { return None; }
    let mut nonce = [0; 24];
    nonce.copy_from_slice(tail);
    Some((stamp, nonce))
}

#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const INVALID_RETRY_IDENTITY: Code = Code {
    name: "rtdb/invalid-retry-identity",
    kind: Kind::Incorrect(IncorrectKind::Invalid),
    detail: None,
};

/// How long a receipt whose key names no horizon of its own answers a retry, measured from its decision. No configuration
/// lengthens it, so collection may count on it as the last instant a retry can ask for a decision's evidence.
/// A bounded key's horizon is admitted at most an hour ahead of its decision, which is shorter.
pub const RECEIPT_RETENTION: std::time::Duration = std::time::Duration::from_secs(24 * 3600);

#[allow(clippy::indexing_slicing, clippy::unwrap_used, reason = "Verus proves that nothing here panics.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ledger;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod minted_step;
mod idempotency;
mod receipt;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod slot;
pub use idempotency::IdempotencyKey;
pub use slot::same_slot;
pub use ledger::{
    BOUNDED_BIT, BoundedIdentity, HORIZON_BYTES, MAX_LEDGER_BYTES, MAX_NONCE_BYTES, MAX_PERPETUAL_PAYLOAD_BYTES,
    MIN_BOUNDED_LEDGER_BYTES, MIN_NONCE_BYTES, MIN_PERPETUAL_LEDGER_BYTES, MIN_PERPETUAL_PAYLOAD_BYTES,
    PERPETUAL_TAG, PerpetualIdentity, ReceiptKey, RetryIdentity, RetryWindow, earlier_horizon, expired, retain_unexpired, split_derived,
};
#[cfg(verus_keep_ghost)]
pub use ledger::{Deadlines, column, deadline, derived, derived_prefix, reached, window};

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.raised_by(INVALID_RETRY_IDENTITY), out.message is Some,
))]
fn invalid(error: ledger::Invalid) -> Anomaly { Anomaly::from_code(INVALID_RETRY_IDENTITY, error.said()) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> result is Ok,
    result matches Ok(key) ==> out == Ok(key),
    out matches Err(error) ==> error.raised_by(INVALID_RETRY_IDENTITY) && error.message is Some,
))]
fn identity_result(result: std::result::Result<RetryIdentity, ledger::Invalid>) -> Result<RetryIdentity> {
    result.map_err(invalid)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReceiptKey<'_> {
    /// Validate the stored deadline before redaction, summarization or reclamation.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Ok <==> ledger::agrees(self, stored),
            out matches Ok(h) ==> h == ledger::carried(self, stored) && (h matches Some(t) ==> t.0 >= 0),
            out matches Err(error) ==> error.raised_by(INVALID_RETRY_IDENTITY),
    ))]
    pub fn horizon(self, stored: Option<Timestamp>) -> Result<Option<Timestamp>> {
        match ledger::receipt_horizon(self, stored) {
            Ok(value) => Ok(value),
            Err(reason) => Err(invalid(reason)),
        }
    }
}

/// Closed lifetime classification of a [`RetryIdentity`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RetryLifetime {
    Perpetual,
    Bounded,
}

impl PerpetualIdentity {
    /// Constructs a perpetual identity from a caller payload of 16..=63 non-zero bytes.
    pub fn new(payload: impl AsRef<[u8]>) -> Result<Self> {
        Self::checked_payload(payload.as_ref())
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PerpetualIdentity {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> ledger::payload_ok(payload@),
        out matches Ok(key) ==> ledger::is_perpetual(key.wire()) && key.wire() == seq![0u8] + payload@,
        out matches Err(error) ==> error.raised_by(INVALID_RETRY_IDENTITY),
    ))]
    fn checked_payload(payload: &[u8]) -> Result<Self> {
        match ledger::perpetual(payload) {
            Ok(key) => Ok(key),
            Err(reason) => Err(invalid(reason)),
        }
    }

    /// Constructs a perpetual identity preserving all 32 bytes of a non-zero digest (`[0x00, ..digest]`, 33 ledger bytes).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> ledger::nonzero(digest@),
        out matches Ok(key) ==> ledger::is_perpetual(key.wire()) && key.wire() == seq![0u8] + digest@,
        out matches Err(error) ==> error.raised_by(INVALID_RETRY_IDENTITY),
    ))]
    pub fn from_digest(digest: [u8; 32]) -> Result<Self> {
        Self::checked_payload(&digest)
    }
}

impl BoundedIdentity {
    /// Constructs a bounded retry identity valid until `horizon` (`>= 0`) with a non-zero `nonce` of 16..=56 bytes.
    pub fn new(horizon: Timestamp, nonce: impl AsRef<[u8]>) -> Result<Self> {
        Self::checked_nonce(horizon, nonce.as_ref())
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BoundedIdentity {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> ledger::nonce_ok(horizon.0, nonce@),
        out matches Ok(key) ==> ledger::is_bounded(key.wire()) && ledger::opens(key.wire()) == horizon.0
            && key.wire() == ledger::prefix(horizon.0) + nonce@,
        out matches Err(error) ==> error.raised_by(INVALID_RETRY_IDENTITY),
    ))]
    fn checked_nonce(horizon: Timestamp, nonce: &[u8]) -> Result<Self> {
        match ledger::bounded(horizon, nonce) {
            Ok(key) => Ok(key),
            Err(reason) => Err(invalid(reason)),
        }
    }

    /// Constructs a bounded retry identity minted for one call under a non-zero 16-byte random `nonce`.
    /// A horizon before the Unix epoch clamps to `Timestamp(0)`, which every admission refuses as expired.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> ledger::nonzero(nonce@),
        out matches Ok(key) ==> ledger::is_bounded(key.wire())
            && ledger::opens(key.wire()) == minted_step::minted(horizon.0)
            && key.wire() == ledger::prefix(minted_step::minted(horizon.0)) + nonce@,
        out matches Err(error) ==> error.raised_by(INVALID_RETRY_IDENTITY),
    ))]
    pub fn minted(horizon: Timestamp, nonce: [u8; 16]) -> Result<Self> {
        Self::checked_nonce(Timestamp(minted_step::minted_horizon(horizon.0)), &nonce)
    }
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
        Self::from_perpetual(value)
    }
}

impl From<BoundedIdentity> for RetryIdentity {
    fn from(value: BoundedIdentity) -> Self {
        Self::from_bounded(value)
    }
}

impl RetryIdentity {
    /// The key of the receipt that `principal`'s request under this key leaves, in the class and under the horizon of this one.
    pub fn receipt(&self, domain: &[u8], principal: &Digest) -> Result<Self> {
        self.receipt_with(domain, principal, receipt::derived)
    }

    /// Constructs a perpetual retry identity from 16..=63 payload bytes with at least one nonzero byte.
    pub fn perpetual(payload: impl AsRef<[u8]>) -> Result<Self> {
        PerpetualIdentity::new(payload).map(Self::from_perpetual)
    }

    /// Constructs a bounded retry identity from a nonnegative `horizon` and 16..=56 nonce bytes with at least one nonzero byte.
    pub fn bounded(horizon: Timestamp, nonce: impl AsRef<[u8]>) -> Result<Self> {
        BoundedIdentity::new(horizon, nonce).map(Self::from_bounded)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RetryIdentity {
    /// The reply_inputs area checks the concrete derivation against the receipt layout.
    /// For any such derivation, pass it the original inputs and translate only its refusals.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires forall|scope: &[u8], owner: &Digest| #[trigger] call_requires(derive, (self, scope, owner)),
        ensures
            out matches Ok(key) ==> call_ensures(derive, (self, domain, principal), Ok(key)),
            out matches Err(error) ==> error.raised_by(INVALID_RETRY_IDENTITY) && error.message is Some
                && (exists|reason: ledger::Invalid| #[trigger] call_ensures(derive, (self, domain, principal), Err(reason))),
    ))]
    fn receipt_with<F>(&self, domain: &[u8], principal: &Digest, derive: F) -> Result<Self>
    where
        F: FnOnce(&Self, &[u8], &Digest) -> std::result::Result<Self, ledger::Invalid>,
    {
        let result = derive(self, domain, principal);
        #[cfg(verus_keep_ghost)]
        proof! {
            if let Err(reason) = result {
                assert(call_ensures(derive, (self, domain, principal), Err(reason)));
            }
        }
        identity_result(result)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == Self::Perpetual(value), out.wire() == value.wire(),
        out.valid() <==> ledger::is_perpetual(value.wire()),
        out.valid() ==> ledger::deadline(out.wire()) == None,
    ))]
    fn from_perpetual(value: PerpetualIdentity) -> Self {
        Self::Perpetual(value)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == Self::Bounded(value), out.wire() == value.wire(),
        out.valid() <==> ledger::is_bounded(value.wire()),
        out.valid() ==> ledger::deadline(out.wire()) == Some(Timestamp(ledger::opens(value.wire()))),
    ))]
    fn from_bounded(value: BoundedIdentity) -> Self {
        Self::Bounded(value)
    }

    /// Constructs a perpetual retry identity from a non-zero 32-byte digest.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> ledger::nonzero(digest@),
        out matches Ok(key) ==> (key is Perpetual) && key.valid() && key.wire() == seq![0u8] + digest@,
        out matches Err(error) ==> error.raised_by(INVALID_RETRY_IDENTITY),
    ))]
    pub fn perpetual_digest(digest: [u8; 32]) -> Result<Self> {
        match PerpetualIdentity::from_digest(digest) {
            Ok(key) => Ok(Self::from_perpetual(key)),
            Err(error) => Err(error),
        }
    }

    /// Decodes canonical ledger bytes into a typed [`RetryIdentity`].
    ///
    /// - `0x00` prefix requires 17..=64 bytes with a non-zero payload ([`Self::Perpetual`]).
    /// - `>= 0x80` prefix requires 24..=64 bytes with a nonnegative horizon and non-zero nonce ([`Self::Bounded`]).
    /// - `0x01..=0x7F` prefixes, empty inputs, and out-of-range lengths are rejected.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Ok <==> ledger::canonical(bytes@),
            out matches Ok(key) ==> key.valid() && key.wire() == bytes@,
            out matches Err(error) ==> error.raised_by(INVALID_RETRY_IDENTITY),
    ))]
    pub fn decode_ledger_bytes(bytes: &[u8]) -> Result<Self> {
        identity_result(ledger::decode(bytes))
    }

    /// The lifetime class of this identity.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Perpetual) == (self is Perpetual),
        (out is Bounded) == (self is Bounded),
    ))]
    pub fn lifetime(&self) -> RetryLifetime {
        match self {
            Self::Perpetual(_) => RetryLifetime::Perpetual,
            Self::Bounded(_) => RetryLifetime::Bounded,
        }
    }

    /// Derives a ledger identity from `digest` preserving this identity's lifetime class and horizon.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures
            out is Ok <==> ledger::nonzero(digest@),
            out matches Ok(key) ==> key.valid() && ledger::deadline(key.wire()) == ledger::deadline(self.wire())
                && match self {
                    Self::Perpetual(_) => key.wire() == seq![0u8] + digest@,
                    Self::Bounded(b) => key.wire() == ledger::prefix(ledger::opens(b.wire())) + digest@,
                },
            out matches Err(error) ==> error.raised_by(INVALID_RETRY_IDENTITY),
    ))]
    pub fn derived(&self, digest: [u8; 32]) -> Result<Self> {
        identity_result(self.derive_key(&digest))
    }

    /// Decodes canonical ledger bytes and returns their horizon (`None` for perpetual, `Some(h)` for bounded).
    /// Malformed or untagged bytes return `Err(INVALID_RETRY_IDENTITY)` instead of silently reading as perpetual.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Ok <==> ledger::canonical(bytes@),
            out matches Ok(h) ==> h == ledger::deadline(bytes@),
            out matches Err(error) ==> error.raised_by(INVALID_RETRY_IDENTITY),
    ))]
    pub fn horizon_of_ledger_bytes(bytes: &[u8]) -> Result<Option<Timestamp>> {
        match ledger::inspect(bytes) {
            Ok(value) => Ok(value),
            Err(reason) => Err(invalid(reason)),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> self is Perpetual,
        out matches Some(key) ==> self == Self::Perpetual(key),
        self.valid() ==> (out is Some <==> ledger::deadline(self.wire()) is None),
        out matches Some(key) ==> key.wire() == self.wire(),
    ))]
    fn into_perpetual(self) -> Option<PerpetualIdentity> {
        match self {
            Self::Perpetual(key) => Some(key),
            Self::Bounded(_) => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> self is Bounded,
        out matches Some(key) ==> self == Self::Bounded(key),
        self.valid() ==> (out is Some <==> ledger::deadline(self.wire()) is Some),
        out matches Some(key) ==> key.wire() == self.wire(),
        out matches Some(key) ==> (self.valid() ==> ledger::deadline(self.wire()) == Some(Timestamp(ledger::opens(key.wire())))),
    ))]
    fn into_bounded(self) -> Option<BoundedIdentity> {
        match self {
            Self::Bounded(key) => Some(key),
            Self::Perpetual(_) => None,
        }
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
        RetryIdentity::deserialize(deserializer)?
            .into_perpetual()
            .ok_or_else(|| serde::de::Error::custom("expected perpetual retry identity"))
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
        RetryIdentity::deserialize(deserializer)?
            .into_bounded()
            .ok_or_else(|| serde::de::Error::custom("expected bounded retry identity"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifecycle_keys_require_the_entire_stamp_and_nonce() {
        let issued = 0x0102_0304_0506_0708;
        let identity = std::array::from_fn(|i| i as u8);
        let key = lifecycle_key(issued, lifecycle_nonce(&identity));
        assert_eq!(&key[..8], &[1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!(&key[8..], &identity[..24]);
        assert_eq!(lifecycle_parts(&key), Some((issued, std::array::from_fn(|i| i as u8))));
        assert_eq!(lifecycle_parts(&key[..31]), None);
        assert_eq!(lifecycle_parts(&[0; 33]), None);
    }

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
    fn borrowed_receipt_inspection_and_recovered_key_agree_at_every_prefix_boundary() {
        let mut nonce = [0; MAX_NONCE_BYTES];
        nonce[MAX_NONCE_BYTES - 1] = 1;
        for at in [0, 1, 255, 256, 1 << 56, i64::MAX] {
            let key = RetryIdentity::bounded(Timestamp(at), nonce).unwrap();
            let mut prefix = at.to_be_bytes();
            prefix[0] |= BOUNDED_BIT;
            assert_eq!(key.as_bytes(), [prefix.as_slice(), nonce.as_slice()].concat());
            let bytes = key.into_bytes();
            let recovered = RetryIdentity::decode_ledger_bytes(&bytes).unwrap();
            assert_eq!(recovered.horizon(), RetryIdentity::horizon_of_ledger_bytes(&bytes).unwrap());
        }
    }

    #[test]
    fn repeated_rewrites_keep_live_rows_in_order_with_multiplicity() {
        let rows = vec![(1, Some(Timestamp(4))), (2, None), (3, Some(Timestamp(5))), (2, None), (4, Some(Timestamp(9)))];
        let mut compacted = rows.clone();
        for floor in [None, Some(Timestamp(4)), Some(Timestamp(3)), Some(Timestamp(5))] {
            retain_unexpired(&mut compacted, floor, |row| row.1);
        }
        let mut direct = rows;
        retain_unexpired(&mut direct, Some(Timestamp(5)), |row| row.1);
        assert_eq!(compacted, direct);
        assert_eq!(direct, [(2, None), (2, None), (4, Some(Timestamp(9)))]);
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
    fn a_receipt_key_hashes_the_principal_and_the_whole_original() {
        use sha2::{Digest as _, Sha256};
        let (domain, principal) = (b"test/receipt\0".as_slice(), [3; 32]);
        for (key, kept) in [
            (RetryIdentity::bounded(Timestamp(42), [7; 24]).unwrap(), HORIZON_BYTES), (RetryIdentity::perpetual([7; 16]).unwrap(), 1),
        ] {
            let receipt = key.receipt(domain, &principal).unwrap();
            let digest = Sha256::new_with_prefix(domain).chain_update(principal).chain_update([0]).chain_update(key.as_bytes()).finalize();
            assert_eq!(receipt.as_bytes(), [&key.as_bytes()[..kept], &digest].concat());
            assert_eq!(receipt.horizon(), key.horizon());
            assert_ne!(receipt, key.receipt(b"other/receipt\0", &principal).unwrap());
            assert_ne!(receipt, key.receipt(domain, &[4; 32]).unwrap(), "another principal's receipt");
        }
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
    fn inspection_and_decode_report_the_same_ledger_defect() {
        let mut zero_nonce = [0; 24];
        zero_nonce[0] = 0x80;
        for (bytes, message) in [
            (&[][..], "A retry identity cannot be empty"),
            (&[1; 65][..], "A retry identity exceeds 64 bytes"),
            (&[1][..], "Untagged retry identity bytes (leading byte 0x01..=0x7F) are refused"),
            (&[0; 16][..], "A perpetual retry identity needs a payload of 16 to 63 bytes"),
            (&[0; 17][..], "A perpetual retry identity payload must not be all zero"),
            (&[0x80; 23][..], "A bounded retry identity must contain 24 to 64 bytes"),
            (&zero_nonce[..], "A bounded retry identity nonce must not be all zero"),
        ] {
            let inspected = RetryIdentity::horizon_of_ledger_bytes(bytes).unwrap_err();
            let decoded = RetryIdentity::decode_ledger_bytes(bytes).unwrap_err();
            for error in [inspected, decoded] {
                assert_eq!(error.code, INVALID_RETRY_IDENTITY);
                assert_eq!(error.message.as_deref(), Some(message));
            }
        }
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
        let mut zero_nonce = [0; 24];
        zero_nonce[0] = 0x80;
        assert!(RetryIdentity::decode_ledger_bytes(&zero_nonce).is_err());
        assert!(RetryIdentity::decode_ledger_bytes(&[0xff; 16]).is_err());
        assert!(RetryIdentity::horizon_of_ledger_bytes(&[0x01; 16]).is_err());
    }

    #[test]
    fn serde_round_trips_tagged_identities_and_rejects_raw_byte_arrays() {
        let perpetual = RetryIdentity::perpetual([3; 16]).unwrap();
        let json = serde_json::to_string(&perpetual).unwrap();
        assert_eq!(serde_json::from_str::<RetryIdentity>(&json).unwrap(), perpetual);
        assert_eq!(RetryIdentity::Perpetual(serde_json::from_str::<PerpetualIdentity>(&json).unwrap()), perpetual);
        assert!(serde_json::from_str::<BoundedIdentity>(&json).is_err());

        let bounded = RetryIdentity::bounded(Timestamp(99), [4; 16]).unwrap();
        let json = serde_json::to_string(&bounded).unwrap();
        assert_eq!(serde_json::from_str::<RetryIdentity>(&json).unwrap(), bounded);
        assert_eq!(RetryIdentity::Bounded(serde_json::from_str::<BoundedIdentity>(&json).unwrap()), bounded);
        assert!(serde_json::from_str::<PerpetualIdentity>(&json).is_err());

        assert!(serde_json::from_str::<RetryIdentity>("[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16]").is_err());
        assert!(serde_json::from_str::<RetryIdentity>(r#"{"lifetime":"perpetual","payload":[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]}"#).is_err());
        assert!(serde_json::from_str::<RetryIdentity>(r#"{"lifetime":"bounded","horizon_micros":-1,"nonce":[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]}"#).is_err());
    }
}
