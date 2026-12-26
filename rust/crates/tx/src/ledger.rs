//! The single retry-receipt ledger (`rtdb$receipts`), keyed by `(receipt namespace, retry key)`.
//!
//! A retry key carries its own horizon or none ([`rtdb_value::retry_identity`]). A fresh request whose horizon lies past
//! `min(configured_max_window, history_window)` is refused `KeyWindowTooLong` (never clamped), and one whose horizon the
//! keeper-witnessed lower bound has reached is refused `KeyExpired` (unreceipted). Its receipt answers retries until that
//! same bound, judged from the key before any row is read, so a retry is never applied twice, and compaction may drop the
//! row afterwards. A conflicting body under an already-decided key returns [`SubmitRefusal::KeyConflict`] carrying the
//! durable [`Receipt`], and never before that receipt is durable.

#[path = "ledger_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ledger_step;

use std::{sync::Arc, time::Duration};

use rtdb_fold_persisted::head::HeadState;
use rtdb_value::{
    coord::Cut,
    error::{Anomaly, Result},
    labels::LabelScope,
    retry_identity::{RetryIdentity, RetryWindow},
    timestamp::Timestamp,
};

use crate::model::Receipt;
pub use crate::model::TxKey;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod binding_horizon;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_admission;

/// Default upper bound on a retry key's horizon less the witnessed lower bound when a deployment names none (1 hour).
pub const DEFAULT_MAX_RETRY_WINDOW: Duration = Duration::from_secs(3_600);

/// Decodes canonical ledger bytes into a typed [`RetryIdentity`], refusing untagged or malformed keys.
pub fn validate_key(key: &[u8]) -> Result<RetryIdentity> {
    ledger_step::decoded(RetryIdentity::decode_ledger_bytes(key)).ok_or_else(|| {
        Anomaly::from_code(
            crate::errors::INVALID_IDEMPOTENCY_KEY,
            "An idempotency key must be a valid perpetual (17..=64 bytes, 0x00 tag) or bounded (24..=64 bytes) retry identity",
        )
    })
}

/// Domain refusal produced by the retry-receipt ledger (Pass E §3.3, Pass N §3.1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SubmitRefusal {
    /// A different request body was submitted under a `(Principal, RetryKey)` that already has a
    /// durable decided receipt. Never constructed from an unacknowledged speculative entry.
    KeyConflict { receipt: ProjectedReceipt },
    /// The keeper-witnessed lower bound has reached the key's horizon `not_after`: unreceipted refusal.
    KeyExpired { not_after: Timestamp },
    /// The horizon exceeds the witnessed lower bound by more than the effective maximum retry window: refused,
    /// never clamped.
    KeyWindowTooLong { not_after: Timestamp, max_window: Duration },
}

/// A durable receipt at the position its caller can see.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectedReceipt(Receipt);

impl ProjectedReceipt {
    pub async fn project(
        head: &HeadState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
        mut receipt: Receipt, labels: Option<&LabelScope>,
    ) -> Result<Self> {
        let projected = if let Some(labels) = labels {
            let cut = receipt.timed_cut();
            Some(Box::pin(rtdb_fold_persisted::persisted::projected_basis(head, buffers, memory, cut, labels)).await?)
        } else {
            None
        };
        let (database, position) = ledger_step::receipt_basis(receipt.basis.database_id(), receipt.basis.position(), projected);
        receipt.basis = Cut::new(database, position);
        Ok(Self(receipt))
    }

    pub fn into_receipt(self) -> Receipt { self.0 }
}

impl From<SubmitRefusal> for Anomaly {
    fn from(refusal: SubmitRefusal) -> Self {
        match refusal {
            SubmitRefusal::KeyConflict { receipt } => conflicting_key_with(&receipt),
            SubmitRefusal::KeyExpired { not_after } => Anomaly::from_code(
                crate::errors::KEY_EXPIRED,
                "The retry key has reached its horizon, so no answer under it says whether an earlier request applied. The rows that \
                    the request writes say it",
            )
            .with_context("not-after-micros", not_after.0.into()),
            SubmitRefusal::KeyWindowTooLong { not_after, max_window } => Anomaly::from_code(
                crate::errors::KEY_WINDOW_TOO_LONG,
                "The retry key's horizon exceeds the configured maximum retry window",
            )
            .with_context("not-after-micros", not_after.0.into())
            .with_context(
                "max-window-micros",
                ledger_step::window_micros(max_window.as_micros()).into(),
            ),
        }
    }
}

/// Builds a `KeyConflict` anomaly carrying the durable receipt's decided position, system time,
/// and outcome (Pass N §3.1, N-5a).
pub fn conflicting_key_with(ProjectedReceipt(receipt): &ProjectedReceipt) -> Anomaly {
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

/// How far the wall clock that judges a binding may lie behind the writer's witnessed time.
const BINDING_CLOCK_SKEW: Duration = Duration::from_secs(60);

/// Judges a key before its birth is first bound, by the wall clock of the process that binds it. The writer admits no
/// horizon further ahead than [`DEFAULT_MAX_RETRY_WINDOW`], so a binding past it would answer no write and would stay
/// until that horizon.
pub fn admit_binding(horizon: Timestamp, wall: Timestamp) -> std::result::Result<(), SubmitRefusal> {
    let ahead = (DEFAULT_MAX_RETRY_WINDOW + BINDING_CLOCK_SKEW).as_micros() as u64;
    if !binding_horizon::is_within(horizon.0, wall.0, ahead) {
        return Err(SubmitRefusal::KeyWindowTooLong { not_after: horizon, max_window: DEFAULT_MAX_RETRY_WINDOW });
    }
    Ok(())
}

/// The refusal of a key the head's folded bound has passed. Its row may have been dropped, so whether the key was ever
/// used is unknown, and no read of the row may tell the two cases apart.
pub fn expired_key(horizon: Timestamp) -> Anomaly {
    Anomaly::from(SubmitRefusal::KeyExpired { not_after: horizon }).with_prior_use_unknown()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transaction_api::settlement::Outcome;
    use rtdb_value::{coord::Cut as Basis, error::AnomalyCategory};

    fn sample_receipt(key: RetryIdentity) -> Receipt {
        Receipt {
            key,
            basis: Basis::new([2; 16], 7),
            system_time: Timestamp(1_000),
            outcome: Outcome::Then,
            replayed: false,
            erasure: None,
            adapter: None,
            reservation_guard: None, admission: None, decision: None,
            cancelled_deadlines: Vec::new(),
        }
    }

    #[test]
    fn a_binding_is_judged_by_the_longest_window_and_the_clock_skew() {
        let latest = 3_660_000_000;
        for wall in [0, 5_000_000] {
            assert_eq!(admit_binding(Timestamp(wall + latest), Timestamp(wall)), Ok(()));
            assert_eq!(admit_binding(Timestamp(wall + latest + 1), Timestamp(wall)), Err(SubmitRefusal::KeyWindowTooLong {
                not_after: Timestamp(wall + latest + 1), max_window: DEFAULT_MAX_RETRY_WINDOW,
            }));
        }
        assert_eq!(admit_binding(Timestamp::MAX, Timestamp::MAX), Ok(()));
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
        assert!(validate_key(&[1; 16]).is_err(), "untagged 0x01..=0x7F bytes are refused");
        assert!(validate_key(&[0x80; 23]).is_err(), "bounded keys shorter than 24 bytes are refused");
    }

    #[test]
    fn an_expired_key_leaves_its_prior_use_unknown() {
        let refused = expired_key(Timestamp(5_000));
        assert_eq!(refused.code, crate::errors::KEY_EXPIRED);
        assert!(refused.prior_use_unknown());
    }

    #[test]
    fn durable_key_conflict_carries_the_decided_receipt_diagnostics() {
        let receipt = sample_receipt(RetryIdentity::bounded(Timestamp(9_000), [1; 16]).unwrap());
        let anomaly: Anomaly = SubmitRefusal::KeyConflict { receipt: ProjectedReceipt(receipt) }.into();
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
