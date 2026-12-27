//! The key that a caller chooses for a request, apart from how long it lives.
//!
//! A caller hands over opaque bytes and, beside them, the time until which a repeat is answered. How the two share one
//! ledger word is this crate's matter alone.

#[allow(clippy::indexing_slicing, reason = "Verus proves the index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod idempotency_step;

use super::{INVALID_RETRY_IDENTITY, MAX_NONCE_BYTES, MIN_NONCE_BYTES, RetryIdentity};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

/// Opaque bytes that name one request of one principal: 16 to 56, not all zero. A key of that size fits with a horizon and
/// without one.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IdempotencyKey(Vec<u8>);

impl IdempotencyKey {
    pub fn new(bytes: impl Into<Vec<u8>>) -> Result<Self> {
        let bytes = bytes.into();
        if !idempotency_step::is_key(&bytes, MIN_NONCE_BYTES, MAX_NONCE_BYTES) {
            return Err(Anomaly::from_code(INVALID_RETRY_IDENTITY, "An idempotency key needs 16 to 56 bytes that are not all zero"));
        }
        Ok(Self(bytes))
    }

    pub fn as_bytes(&self) -> &[u8] { &self.0 }
}

impl RetryIdentity {
    /// The identity of a request under `key`. With a `horizon` its receipt answers until then. Without one the key is decided
    /// at most once for good, and its answer lapses after [`super::RECEIPT_RETENTION`]. The same key under another horizon is
    /// another identity, so a repeat states both as the first send did.
    pub fn keyed(key: &IdempotencyKey, horizon: Option<Timestamp>) -> Result<Self> {
        match horizon {
            Some(horizon) => Self::bounded(horizon, key.as_bytes()),
            None => Self::perpetual(key.as_bytes()),
        }
    }

    /// The caller's bytes and the horizon beside them.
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
            let key = IdempotencyKey::new(vec![0xff; length]).unwrap();
            for horizon in [None, Some(Timestamp(0)), Some(Timestamp(i64::MAX))] {
                let identity = RetryIdentity::keyed(&key, horizon).unwrap();
                assert_eq!(identity.parts(), (key.as_bytes(), horizon));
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
        assert!(RetryIdentity::keyed(&key, Some(Timestamp(-1))).is_err());
    }
}
