//! The single retry-receipt ledger (`rtdb$receipts`), keyed by `(receipt namespace, retry key)`.
//!
//! A retry key carries its own horizon or none ([`rtdb_domain::retry_identity`]). A fresh request whose horizon lies past
//! `min(configured_max_window, history_window)` is refused `KeyWindowTooLong` (never clamped), and one whose horizon the
//! keeper-witnessed lower bound has reached is refused `KeyExpired` (unreceipted). Its receipt answers retries until that
//! same bound, judged from the key before any row is read, so a retry is never applied twice, and compaction may drop the
//! row afterwards. A conflicting body under an already-decided key returns [`SubmitRefusal::KeyConflict`] carrying the
//! durable [`Receipt`], and never before that receipt is durable.

#[path = "ledger_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ledger_step;

use std::time::Duration;

use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_domain::{retry_identity::{RetryIdentity, RetryWindow}}};

use crate::receipt::Receipt;
use rtdb_domain::retry_key::{DEFAULT_MAX_RETRY_WINDOW, key_expired, key_window_too_long};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_admission;

/// Domain refusal produced by the retry-receipt ledger (Pass E §3.3, Pass N §3.1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SubmitRefusal {
    /// A different request body was submitted under a `(Principal, RetryKey)` that already has a
    /// durable decided receipt. Never constructed from an unacknowledged speculative entry.
    KeyConflict { receipt: Receipt },
    /// The keeper-witnessed lower bound has reached the key's horizon `not_after`: unreceipted refusal.
    KeyExpired { not_after: Timestamp },
    /// The horizon exceeds the witnessed lower bound by more than the effective maximum retry window: refused,
    /// never clamped.
    KeyWindowTooLong { not_after: Timestamp, max_window: Duration },
}

impl From<SubmitRefusal> for Anomaly {
    fn from(refusal: SubmitRefusal) -> Self {
        match refusal {
            SubmitRefusal::KeyConflict { receipt } => conflicting_key_with(&receipt),
            SubmitRefusal::KeyExpired { not_after } => key_expired(not_after),
            SubmitRefusal::KeyWindowTooLong { not_after, max_window } =>
                key_window_too_long(not_after, ledger_step::window_micros(max_window.as_micros())),
        }
    }
}

/// Builds a `KeyConflict` anomaly carrying the durable receipt's decided position, system time,
/// and outcome (Pass N §3.1, N-5a).
pub fn conflicting_key_with(receipt: &Receipt) -> Anomaly {
    use crate::transaction_api::settlement::Outcome;
    let decision = match &receipt.outcome {
        Outcome::Then => Ok(true),
        Outcome::Otherwise { .. } => Ok(false),
        Outcome::Refused { error } => Err(error.code.name),
    };
    let (outcome, refusal) = ledger_step::conflict_details(decision, "then", "otherwise", "refused");
    let mut anomaly = Anomaly::from_code(
        crate::errors::IDEMPOTENCY_KEY,
        "The key belongs to a different transaction",
    )
    .with_context("receipt-position", receipt.basis.position().into())
    .with_context("receipt-system-time-micros", receipt.system_time.0.into())
    .with_context("receipt-outcome", outcome.into());
    if let Some(not_after) = receipt.key.horizon() {
        anomaly = anomaly.with_context("receipt-not-after-micros", not_after.0.into());
    }
    if let Some(code) = refusal {
        anomaly = anomaly.with_context("receipt-refusal-code", code.into());
    }
    anomaly
}

/// Refusal returned when a retry matches a committed receipt whose comparison body was erased.
pub fn retry_unverifiable(position: u64) -> Anomaly {
    let kind = rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::RetryUnverifiable { position });
    Anomaly::from_code(kind.code(), "The recorded body cannot be compared at this key")
}

/// Judges the key of a request no receipt answers, at the greater of the admission's keeper sample `witnessed_lower` and
/// the bound the head folded (`folded`), which a row may already have been dropped under. A perpetual key always passes: its
/// row is never dropped, so the lookup before this answers each repeat of it.
pub fn admit_key(
    key: &RetryIdentity, witnessed_lower: Timestamp, folded: Option<Timestamp>, history_window: Duration,
) -> std::result::Result<(), SubmitRefusal> {
    let max_window = DEFAULT_MAX_RETRY_WINDOW.min(history_window);
    match key_admission::judge_key(
        key, witnessed_lower, folded, DEFAULT_MAX_RETRY_WINDOW.as_micros(), history_window.as_micros(),
    ) {
        RetryWindow::Open => Ok(()),
        RetryWindow::Expired(not_after) => Err(SubmitRefusal::KeyExpired { not_after }),
        RetryWindow::TooLong(not_after) => Err(SubmitRefusal::KeyWindowTooLong { not_after, max_window }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::transaction_api::settlement::Outcome;
    use rtdb_storage_encoding::coord::Cut as Basis;
    use rtdb_value::error::AnomalyCategory;

    #[test]
    fn staging_release_expires_at_the_witnessed_retention_boundary() {
        let check = |lower| require_retained_staging_release(
            Timestamp(10), Duration::from_micros(5),
            Some(rtdb_domain::lapse::WitnessedLower::from_persisted_widened(Timestamp(lower))),
        );
        assert!(check(14).is_ok());
        assert_eq!(check(15).unwrap_err().code, expired_publication().code);
    }

    fn sample_receipt(key: RetryIdentity) -> Receipt {
        Receipt {
            key,
            basis: Basis::new([2; 16], 7),
            system_time: Timestamp(1_000),
            outcome: Outcome::Then,
            replayed: false,
            erasure: None,
            adapter: None,
            reservation_guard: None, decision: None,
        }
    }

    #[test]
    fn admission_refuses_expired_and_window_too_long_without_clamping() {
        let cap = Duration::from_secs(600);
        let check = |sample, horizon, history| {
            let key = RetryIdentity::bounded(Timestamp(horizon), [1; 16]).unwrap();
            admit_key(&key, Timestamp(sample), None, history)
        };
        assert_eq!(
            check(1_000, 1_000, cap),
            Err(SubmitRefusal::KeyExpired { not_after: Timestamp(1_000) })
        );
        assert_eq!(
            check(1_001, 1_000, cap),
            Err(SubmitRefusal::KeyExpired { not_after: Timestamp(1_000) })
        );
        assert_eq!(check(1_000, 1_000 + 600_000_000, cap), Ok(()));
        assert_eq!(
            check(1_000, 1_000 + 600_000_001, cap),
            Err(SubmitRefusal::KeyWindowTooLong {
                not_after: Timestamp(1_000 + 600_000_001),
                max_window: cap,
            })
        );
        assert_eq!(
            check(i64::MIN, i64::MAX, Duration::MAX),
            Err(SubmitRefusal::KeyWindowTooLong { not_after: Timestamp::MAX, max_window: DEFAULT_MAX_RETRY_WINDOW })
        );
        assert_eq!(check(-1, 0, Duration::from_micros(1)), Ok(()));
        assert_eq!(
            check(-1, 0, Duration::from_nanos(999)),
            Err(SubmitRefusal::KeyWindowTooLong { not_after: Timestamp(0), max_window: Duration::from_nanos(999) })
        );
    }

    #[test]
    fn admission_and_reclamation_share_the_exact_horizon() {
        let key = RetryIdentity::bounded(Timestamp(5_000), [1; 16]).unwrap();
        let window = Duration::from_secs(10);
        assert!(!key.expired(Some(Timestamp(4_999))));
        assert_eq!(admit_key(&key, Timestamp(4_999), None, window), Ok(()));
        assert!(key.expired(Some(Timestamp(5_000))));
        let refused = Err(SubmitRefusal::KeyExpired { not_after: Timestamp(5_000) });
        assert_eq!(admit_key(&key, Timestamp(5_000), None, window), refused);
        assert_eq!(admit_key(&key, Timestamp(1), Some(Timestamp(5_000)), window), refused, "a lagging sample never readmits a key");
        let perpetual = RetryIdentity::perpetual([1; 16]).unwrap();
        assert_eq!(admit_key(&perpetual, Timestamp::MAX, Some(Timestamp::MAX), window), Ok(()), "a perpetual key has no horizon");
    }

    #[test]
    fn durable_key_conflict_carries_the_decided_receipt_diagnostics() {
        let receipt = sample_receipt(RetryIdentity::bounded(Timestamp(9_000), [1; 16]).unwrap());
        let anomaly: Anomaly = SubmitRefusal::KeyConflict { receipt }.into();
        assert_eq!(anomaly.category(), AnomalyCategory::Conflict);
        assert_eq!(anomaly.code, crate::errors::IDEMPOTENCY_KEY);
        assert_eq!(anomaly.context.get("receipt-position").and_then(|v| v.as_u64()), Some(7));
        assert_eq!(
            anomaly.context.get("receipt-system-time-micros").and_then(|v| v.as_i64()),
            Some(1_000)
        );
        assert_eq!(
            anomaly.context.get("receipt-outcome").and_then(|v| v.as_str()),
            Some("then")
        );
        assert_eq!(
            anomaly.context.get("receipt-not-after-micros").and_then(|v| v.as_i64()),
            Some(9_000)
        );
    }
}

/// A staged release is answerable only while its decision is retained.
pub fn require_retained_staging_release(
    decided_at: Timestamp, retention: std::time::Duration, witnessed: Option<rtdb_domain::lapse::WitnessedLower>,
) -> Result<()> {
    if rtdb_domain::lapse::expired_deadline(decided_at, retention, witnessed).is_some() { return Err(expired_publication()); }
    Ok(())
}

pub fn expired_publication() -> Anomaly {
    let kind = rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::KeyExpired);
    Anomaly::from_code(kind.code(), "The answer of this publication key is no longer kept, and no repeat settles whether it was published. Read the rows \
        that it adds before you publish them under a new key")
}
