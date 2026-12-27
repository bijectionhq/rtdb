//! The retry key of a request: how a caller states it, how far ahead its horizon may lie, and its refusal once it expired.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod binding_horizon;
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

/// The refusal of a key whose horizon `not_after` lies further ahead than the longest window, of `max_window_micros`.
pub fn key_window_too_long(not_after: Timestamp, max_window_micros: i64) -> Anomaly {
    Anomaly::from_code(
        crate::errors::KEY_WINDOW_TOO_LONG,
        "The retry key's horizon exceeds the configured maximum retry window",
    )
    .with_context("not-after-micros", not_after.0.into())
    .with_context("max-window-micros", max_window_micros.into())
}

/// How far the wall clock that judges a binding may lie behind the writer's witnessed time.
const BINDING_CLOCK_SKEW: Duration = Duration::from_secs(60);

/// Judges a key before its birth is first bound, by the wall clock of the process that binds it. The writer admits no
/// horizon further ahead than [`DEFAULT_MAX_RETRY_WINDOW`], so a binding past it would answer no write and would stay
/// until that horizon.
pub fn admit_binding(horizon: Timestamp, wall: Timestamp) -> Result<()> {
    let ahead = (DEFAULT_MAX_RETRY_WINDOW + BINDING_CLOCK_SKEW).as_micros() as u64;
    if !binding_horizon::is_within(horizon.0, wall.0, ahead) {
        return Err(key_window_too_long(horizon, DEFAULT_MAX_RETRY_WINDOW.as_micros() as i64));
    }
    Ok(())
}

/// The refusal of a key the head's folded bound has passed. Its row may have been dropped, so whether the key was ever
/// used is unknown, and no read of the row may tell the two cases apart.
pub fn expired_key(horizon: Timestamp) -> Anomaly { key_expired(horizon).with_prior_use_unknown() }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_binding_is_judged_by_the_longest_window_and_the_clock_skew() {
        let latest = 3_660_000_000;
        for wall in [0, 5_000_000] {
            assert!(admit_binding(Timestamp(wall + latest), Timestamp(wall)).is_ok());
            let refused = admit_binding(Timestamp(wall + latest + 1), Timestamp(wall)).unwrap_err();
            assert_eq!(refused, key_window_too_long(Timestamp(wall + latest + 1), 3_600_000_000));
            assert_eq!(refused.code, crate::errors::KEY_WINDOW_TOO_LONG);
        }
        assert!(admit_binding(Timestamp::MAX, Timestamp::MAX).is_ok());
    }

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
