//! The retry key of a request: how a caller states it, how far ahead its horizon may lie, and its refusal once it expired.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retry_key_step;

use std::time::Duration;

use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_domain::retry_identity::RetryIdentity};

/// Default upper bound on a retry key's horizon less the witnessed lower bound when a deployment names none (1 hour).
pub const DEFAULT_MAX_RETRY_WINDOW: Duration = Duration::from_secs(3_600);

/// Decodes canonical ledger bytes into a typed [`RetryIdentity`], refusing untagged or malformed keys.
pub fn validate_key(key: &[u8]) -> Result<RetryIdentity> {
    retry_key_step::decoded(RetryIdentity::decode_ledger_bytes(key)).ok_or_else(|| {
        Anomaly::from_code(
            crate::errors::INVALID_IDEMPOTENCY_KEY,
            "An idempotency key must be a valid perpetual (17..=64 bytes, 0x00 tag) or bounded (24..=64 bytes) retry identity",
        )
    })
}

/// The refusal of a key whose horizon `not_after` the keeper-witnessed lower bound has reached.
pub fn key_expired(not_after: Timestamp) -> Anomaly {
    Anomaly::from_code(
        crate::errors::KEY_EXPIRED,
        "The retry key has reached its horizon, so no answer under it says whether an earlier request applied. The rows that \
            the request writes say it",
    )
    .with_context("not-after-micros", not_after.0.into())
}

/// The refusal of a key the head's folded bound has passed. Its row may have been dropped, so whether the key was ever
/// used is unknown, and no read of the row may tell the two cases apart.
pub fn expired_key(horizon: Timestamp) -> Anomaly { key_expired(horizon).with_prior_use_unknown() }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_expired_key_leaves_its_prior_use_unknown() {
        let refused = expired_key(Timestamp(5_000));
        assert_eq!(refused.code, crate::errors::KEY_EXPIRED);
        assert!(refused.prior_use_unknown());
    }

    #[test]
    fn a_key_without_a_valid_tag_and_length_is_refused() {
        assert!(validate_key(&[1; 16]).is_err(), "untagged 0x01..=0x7F bytes are refused");
        assert!(validate_key(&[0x80; 23]).is_err(), "bounded keys shorter than 24 bytes are refused");
    }
}
