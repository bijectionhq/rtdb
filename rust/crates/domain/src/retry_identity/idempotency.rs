//! The key that a caller chooses for a request, apart from how long it lives.
//!
//! A caller hands over opaque bytes and, beside them, the time until which a repeat is answered. How the two share one
//! ledger word is this crate's matter alone.

#[allow(clippy::indexing_slicing, reason = "Verus proves the index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod idempotency_step;

use super::{INVALID_RETRY_IDENTITY, MAX_NONCE_BYTES, MIN_NONCE_BYTES, RetryIdentity};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
#[cfg(verus_keep_ghost)]
use super::ledger;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Opaque bytes that name one request of one principal: 16 to 56, not all zero. A key of that size fits with a horizon and
/// without one.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct IdempotencyKey(Vec<u8>);

impl IdempotencyKey {
    pub fn new(bytes: impl Into<Vec<u8>>) -> Result<Self> {
        Self::checked(bytes.into())
    }
}

#[cfg(verus_keep_ghost)]
verus! {
impl IdempotencyKey {
    pub closed spec fn bytes(&self) -> Seq<u8> { self.0@ }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl IdempotencyKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> idempotency_step::names_request(bytes@, 16, 56),
        out matches Ok(key) ==> key.bytes() == bytes@,
        out matches Err(error) ==> error.raised_by(INVALID_RETRY_IDENTITY) && error.message is Some,
    ))]
    fn checked(bytes: Vec<u8>) -> Result<Self> {
        if !idempotency_step::is_key(&bytes, MIN_NONCE_BYTES, MAX_NONCE_BYTES) {
            return Err(Anomaly::from_code(INVALID_RETRY_IDENTITY, "An idempotency key needs 16 to 56 bytes that are not all zero"));
        }
        Ok(Self(bytes))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.bytes()))]
    pub fn as_bytes(&self) -> &[u8] { self.0.as_slice() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RetryIdentity {
    /// The identity of a request under `key`. With a `horizon` its receipt answers until then. Without one the key is decided
    /// at most once for good, and its answer lapses after [`super::RECEIPT_RETENTION`]. The same key under another horizon is
    /// another identity, so a repeat states both as the first send did.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> match horizon {
            Some(h) => ledger::nonce_ok(h.0, key.bytes()),
            None => ledger::payload_ok(key.bytes()),
        },
        out matches Ok(id) ==> id.valid() && ledger::deadline(id.wire()) == horizon
            && match horizon {
                Some(h) => (id is Bounded) && id.wire() == ledger::prefix(h.0) + key.bytes(),
                None => (id is Perpetual) && id.wire() == seq![0u8] + key.bytes(),
            },
        out matches Err(error) ==> error.raised_by(INVALID_RETRY_IDENTITY),
    ))]
    pub fn keyed(key: &IdempotencyKey, horizon: Option<Timestamp>) -> Result<Self> {
        match horizon {
            Some(horizon) => Self::checked_bounded(horizon, key.as_bytes()),
            None => Self::checked_perpetual(key.as_bytes()),
        }
    }

    /// The caller's bytes and the horizon beside them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures
            out.1 == ledger::deadline(self.wire()),
            out.0@ == if self is Perpetual { self.wire().skip(1) } else { self.wire().skip(8) },
    ))]
    pub fn parts(&self) -> (&[u8], Option<Timestamp>) {
        match self {
            Self::Perpetual(perpetual) => (perpetual.payload(), None),
            Self::Bounded(bounded) => (bounded.nonce(), Some(bounded.horizon())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_and_its_horizon_come_back_apart() {
        for length in [MIN_NONCE_BYTES, MAX_NONCE_BYTES] {
            let bytes: Vec<u8> = (0..length).map(|i| i as u8).collect();
            let key = IdempotencyKey::new(bytes.clone()).unwrap();
            assert_eq!(key.as_bytes(), bytes.as_slice());
            for horizon in [None, Some(Timestamp(0)), Some(Timestamp(0x0102_0304_0506_0708)), Some(Timestamp(i64::MAX))] {
                let identity = RetryIdentity::keyed(&key, horizon).unwrap();
                let expected = match horizon {
                    Some(h) => RetryIdentity::bounded(h, &bytes),
                    None => RetryIdentity::perpetual(&bytes),
                };
                assert_eq!(identity, expected.unwrap());
                assert_eq!(identity.parts(), (bytes.as_slice(), horizon));
                assert_eq!(identity.horizon(), horizon);
            }
        }
    }

    #[test]
    fn a_key_of_another_size_or_of_zeros_and_a_horizon_before_the_epoch_are_refused() {
        for bytes in [vec![1; MIN_NONCE_BYTES - 1], vec![1; MAX_NONCE_BYTES + 1], vec![0; MIN_NONCE_BYTES], Vec::new()] {
            assert_eq!(IdempotencyKey::new(bytes).unwrap_err().code, INVALID_RETRY_IDENTITY);
        }
        let key = IdempotencyKey::new([1; MIN_NONCE_BYTES]).unwrap();
        assert_eq!(RetryIdentity::keyed(&key, Some(Timestamp(-1))).unwrap_err().code, INVALID_RETRY_IDENTITY);
    }
}
