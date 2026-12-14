//! The single retry-receipt ledger (`rtdb$receipts`), keyed by `(PrincipalKey, RetryKey)`.
//!
//! Every write carries a non-optional [`RetryKey`] (`Client` or `Session`) and a `not_after`
//! horizon capped by `min(configured_max_window, history_window)`. A request past `not_after`
//! is refused `KeyExpired` (unreceipted); a `not_after` past the cap is refused
//! `KeyWindowTooLong` (never clamped). Receipts are retained until the same `not_after` bound on
//! keeper-witnessed lower time, so a retry is never applied twice. A conflicting body under an
//! already-decided key returns [`SubmitRefusal::KeyConflict`] carrying the durable [`Receipt`],
//! and never before that receipt is durable.

use std::{sync::Arc, time::Duration};

use rtdb_fold_persisted::{
    head::HeadState,
    persisted::{ReadKey, ReadSet},
};
use rtdb_value::{
    coord::{Cut, TimedCut},
    error::{Anomaly, AnomalyCategory, Result},
    labels::LabelScope,
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::transact::{Lookup, Receipt, TxKey, db_writer::ReceiptRow};

/// Default upper bound on `not_after - witnessed_lower` when a deployment names none (1 hour).
pub const DEFAULT_MAX_RETRY_WINDOW: Duration = Duration::from_secs(3_600);

/// Anomaly code for a retry key whose `not_after` has been reached by keeper-witnessed lower time.
pub const KEY_EXPIRED: &str = "rtdb/key-expired";

/// Anomaly code for a retry key whose `not_after` exceeds the configured window (refused, never clamped).
pub const KEY_WINDOW_TOO_LONG: &str = "rtdb/key-window-too-long";

/// Anomaly code for a different body submitted under an already-decided `(Principal, RetryKey)`.
pub const KEY_CONFLICT: &str = "rtdb/idempotency-key";

const CLIENT_KEY_TAG: u8 = 0x00;
const SESSION_KEY_TAG: u8 = 0x01;
const MIN_CLIENT_KEY_BYTES: usize = 16;
const MAX_CLIENT_KEY_BYTES: usize = 64;

/// Canonical principal identity digest in `rtdb$receipts`.
///
/// Principals absorb all receipt namespaces so two principals never share retry-key space.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct PrincipalKey(pub [u8; 32]);

impl PrincipalKey {
    /// Anonymous / unscoped principal digest used when no authenticated principal namespace applies.
    pub const ANONYMOUS: Self = Self([0; 32]);

    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn from_namespace(namespace: Option<[u8; 32]>) -> Self {
        Self(namespace.unwrap_or([0; 32]))
    }

    /// Derives a principal key from a canonical Pass M principal identity string.
    pub fn of_identity(identity: &str) -> Self {
        let digest = Sha256::new()
            .chain_update(b"rtdb.principal-key.v1\0")
            .chain_update(identity.as_bytes())
            .finalize();
        Self(digest.into())
    }

    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub fn as_namespace(&self) -> Option<[u8; 32]> {
        (self.0 != [0; 32]).then_some(self.0)
    }
}

/// Non-optional retry identity for every write submitted to the writer.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum RetryKey {
    /// Client-supplied retry key: queryable through status-by-key on any replica.
    Client(Vec<u8>),
    /// Session-minted random 16-byte key for a keyless write: lives only for that commit call.
    Session([u8; 16]),
}

impl RetryKey {
    /// Constructs a validated client retry key (16..=64 bytes).
    pub fn client(bytes: Vec<u8>) -> Result<Self> {
        Self::validate_client(&bytes)?;
        Ok(Self::Client(bytes))
    }

    pub fn validate_client(bytes: &[u8]) -> Result<()> {
        if !(MIN_CLIENT_KEY_BYTES..=MAX_CLIENT_KEY_BYTES).contains(&bytes.len()) {
            return Err(Anomaly::from_code(
                crate::errors::INVALID_IDEMPOTENCY_KEY,
                "An idempotency key must contain 16 to 64 bytes",
            ));
        }
        Ok(())
    }

    /// Constructs a session-minted retry key for a keyless write.
    pub const fn session(nonce: [u8; 16]) -> Self {
        Self::Session(nonce)
    }

    pub const fn is_client(&self) -> bool {
        matches!(self, Self::Client(_))
    }

    pub fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Client(bytes) => bytes.as_slice(),
            Self::Session(nonce) => nonce.as_slice(),
        }
    }

    /// Domain-tagged key bytes stored in `rtdb$receipts` so `Client` and `Session` keys cannot collide.
    pub fn ledger_bytes(&self) -> Vec<u8> {
        match self {
            Self::Client(bytes) => {
                let mut out = Vec::with_capacity(1 + bytes.len());
                out.push(CLIENT_KEY_TAG);
                out.extend_from_slice(bytes);
                out
            }
            Self::Session(nonce) => {
                let mut out = Vec::with_capacity(1 + nonce.len());
                out.push(SESSION_KEY_TAG);
                out.extend_from_slice(nonce);
                out
            }
        }
    }
}

/// The sole ledger identity in `rtdb$receipts`: `(Principal, RetryKey)`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct LedgerKey {
    pub principal: PrincipalKey,
    pub key: RetryKey,
}

impl LedgerKey {
    pub const fn new(principal: PrincipalKey, key: RetryKey) -> Self {
        Self { principal, key }
    }

    pub fn read_key(&self) -> ReadKey {
        ReceiptRow::read_key(self.principal.as_namespace(), &self.key.ledger_bytes())
    }

    pub fn to_tx_key(&self) -> TxKey {
        TxKey {
            namespace: self.principal.as_namespace(),
            key: self.key.ledger_bytes(),
        }
    }
}

/// Domain refusal produced by the retry-receipt ledger (Pass E §3.3, Pass N §3.1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SubmitRefusal {
    /// A different request body was submitted under a `(Principal, RetryKey)` that already has a
    /// durable decided receipt. Never constructed from an unacknowledged speculative entry.
    KeyConflict { receipt: ProjectedReceipt },
    /// The keeper-witnessed lower bound has reached `not_after`: unreceipted refusal.
    KeyExpired { not_after: Timestamp },
    /// `not_after - witnessed_lower` exceeds the effective maximum retry window: refused, never clamped.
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
        if let Some(labels) = labels {
            let cut = TimedCut { basis: receipt.basis, system_time: receipt.system_time };
            let position = rtdb_fold_persisted::persisted::projected_basis(head, buffers, memory, cut, labels).await?;
            receipt.basis = Cut::new(receipt.basis.database_id(), position);
        }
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
                "The retry key has reached its not_after bound",
            )
            .with_context("not-after-micros", not_after.0.into()),
            SubmitRefusal::KeyWindowTooLong { not_after, max_window } => Anomaly::from_code(
                crate::errors::KEY_WINDOW_TOO_LONG,
                "The retry key not_after exceeds the configured maximum retry window",
            )
            .with_context("not-after-micros", not_after.0.into())
            .with_context(
                "max-window-micros",
                i64::try_from(max_window.as_micros()).unwrap_or(i64::MAX).into(),
            ),
        }
    }
}

/// Builds a `KeyConflict` anomaly carrying the durable receipt's decided position, system time,
/// and outcome (Pass N §3.1, N-5a).
pub fn conflicting_key_with(ProjectedReceipt(receipt): &ProjectedReceipt) -> Anomaly {
    let outcome = match &receipt.outcome {
        crate::transaction_api::settlement::Outcome::Then => "then",
        crate::transaction_api::settlement::Outcome::Otherwise { .. } => "otherwise",
        crate::transaction_api::settlement::Outcome::Refused { .. } => "refused",
    };
    let mut anomaly = Anomaly::from_code(
        crate::errors::IDEMPOTENCY_KEY,
        "The key belongs to a different transaction",
    )
    .with_context("receipt-position", receipt.basis.position().into())
    .with_context("receipt-system-time-micros", receipt.system_time.0.into())
    .with_context("receipt-outcome", outcome.into());
    if let Some(not_after) = receipt.not_after {
        anomaly = anomaly.with_context("receipt-not-after-micros", not_after.0.into());
    }
    if let crate::transaction_api::settlement::Outcome::Refused { error } = &receipt.outcome {
        anomaly = anomaly.with_context("receipt-refusal-code", error.code.name.into());
    }
    anomaly
}

/// Refusal returned when a retry matches a committed receipt whose comparison body was erased.
pub fn retry_unverifiable(position: u64) -> Anomaly {
    let kind = rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::RetryUnverifiable { position });
    Anomaly::from_code(kind.code(), "The recorded body cannot be compared at this key")
}

/// Effective maximum retry window: the configured cap bounded by the database's history window.
pub fn effective_max_window(configured: Duration, history_window: Duration) -> Duration {
    configured.min(history_window)
}

/// Judges a request's `not_after` horizon against the keeper-witnessed lower bound `witnessed_lower`
/// and `max_window`. Refuses `KeyExpired` when `witnessed_lower >= not_after`, and refuses
/// `KeyWindowTooLong` (never clamps!) when `not_after - witnessed_lower > max_window`.
pub fn check_not_after(
    witnessed_lower: Timestamp,
    not_after: Timestamp,
    max_window: Duration,
) -> std::result::Result<(), SubmitRefusal> {
    if witnessed_lower >= not_after {
        return Err(SubmitRefusal::KeyExpired { not_after });
    }
    let span = i128::from(not_after.0) - i128::from(witnessed_lower.0);
    if span > i128::try_from(max_window.as_micros()).unwrap_or(i128::MAX) {
        return Err(SubmitRefusal::KeyWindowTooLong { not_after, max_window });
    }
    Ok(())
}

/// Whether a receipt with horizon `not_after` must still be retained at `witnessed_lower`.
///
/// Retention uses the exact same `witnessed_lower < not_after` inequality as request admission,
/// so a key can never be admitted after its receipt became eligible for collection.
pub const fn receipt_retained(witnessed_lower: Timestamp, not_after: Timestamp) -> bool {
    witnessed_lower.0 < not_after.0
}

/// Answer of a read-path status query over `rtdb$receipts` at a captured read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReceiptStatus {
    Decided(Receipt),
    NotDecided,
}

/// Read-path status result answerable on any replica without contacting the writer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatusRead {
    pub status: ReceiptStatus,
    /// The last system time assigned to a record contained in the captured head.
    pub head_system_time: Timestamp,
    /// The keeper-witnessed lower bound observed for the capture.
    pub witnessed_lower: Timestamp,
}

/// Reads the status of `key` from `rtdb$receipts` at a captured `head` (Pass E §3.3).
///
/// Session-minted keys always read `NotDecided` because status by key is meaningful only for
/// `RetryKey::Client`. A client key whose receipt is present and still retained at
/// `witnessed_lower` answers `Decided(receipt)`; otherwise `NotDecided`.
pub fn read_receipt_status(
    head: &HeadState,
    reads: &ReadSet,
    key: &LedgerKey,
    witnessed_lower: Timestamp,
    facts: &dyn rtdb_format::log_record::RecordFacts,
) -> Result<Lookup<StatusRead>> {
    let head_system_time = head.cut().system_time;
    if !key.key.is_client() {
        return Ok(Lookup::Found(StatusRead {
            status: ReceiptStatus::NotDecided,
            head_system_time,
            witnessed_lower,
        }));
    }
    let namespace = key.principal.as_namespace();
    let tagged = key.key.ledger_bytes();
    crate::transact::receipts::lookup_view(reads, head, facts, |view| {
        let status = match view.receipt(namespace, &tagged)? {
            Some(stored)
                if stored
                    .receipt
                    .not_after
                    .is_none_or(|not_after| receipt_retained(witnessed_lower, not_after)) =>
            {
                ReceiptStatus::Decided(Receipt {
                    replayed: true,
                    ..stored.receipt
                })
            }
            _ => ReceiptStatus::NotDecided,
        };
        Ok(StatusRead {
            status,
            head_system_time,
            witnessed_lower,
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transaction_api::settlement::Outcome;
    use rtdb_value::coord::Cut as Basis;

    fn sample_receipt(not_after: Option<Timestamp>) -> Receipt {
        Receipt {
            key: vec![1; 16],
            basis: Basis::new([2; 16], 7),
            system_time: Timestamp(1_000),
            outcome: Outcome::Then,
            replayed: false,
            erasure: None,
            adapter: None,
            reservation_guard: None, extension: None,
            cancelled_deadlines: Vec::new(),
            not_after,
        }
    }

    #[test]
    fn client_and_session_keys_have_disjoint_ledger_encodings_and_principal_isolation() {
        let raw = [9u8; 16];
        let client = RetryKey::client(raw.to_vec()).unwrap();
        let session = RetryKey::session(raw);
        assert_ne!(client.ledger_bytes(), session.ledger_bytes());
        assert!(client.is_client());
        assert!(!session.is_client());

        let alice = LedgerKey::new(PrincipalKey::of_identity("alice"), client.clone());
        let bob = LedgerKey::new(PrincipalKey::of_identity("bob"), client);
        assert_ne!(alice.principal, bob.principal);
        assert_ne!(alice.to_tx_key(), bob.to_tx_key());
    }

    #[test]
    fn check_not_after_refuses_expired_and_window_too_long_without_clamping() {
        let cap = effective_max_window(Duration::from_secs(3_600), Duration::from_secs(600));
        assert_eq!(cap, Duration::from_secs(600));

        assert_eq!(
            check_not_after(Timestamp(1_000), Timestamp(1_000), cap),
            Err(SubmitRefusal::KeyExpired { not_after: Timestamp(1_000) })
        );
        assert_eq!(
            check_not_after(Timestamp(1_001), Timestamp(1_000), cap),
            Err(SubmitRefusal::KeyExpired { not_after: Timestamp(1_000) })
        );
        assert_eq!(
            check_not_after(Timestamp(1_000), Timestamp(1_000 + 600_000_000), cap),
            Ok(())
        );
        assert_eq!(
            check_not_after(Timestamp(1_000), Timestamp(1_000 + 600_000_001), cap),
            Err(SubmitRefusal::KeyWindowTooLong {
                not_after: Timestamp(1_000 + 600_000_001),
                max_window: cap,
            })
        );
    }

    #[test]
    fn receipt_retention_shares_the_exact_not_after_boundary_with_admission() {
        let not_after = Timestamp(5_000);
        assert!(receipt_retained(Timestamp(4_999), not_after));
        assert!(check_not_after(Timestamp(4_999), not_after, Duration::from_secs(10)).is_ok());
        assert!(!receipt_retained(Timestamp(5_000), not_after));
        assert!(matches!(
            check_not_after(Timestamp(5_000), not_after, Duration::from_secs(10)),
            Err(SubmitRefusal::KeyExpired { .. })
        ));
    }

    #[test]
    fn durable_key_conflict_carries_the_decided_receipt_diagnostics() {
        let receipt = sample_receipt(Some(Timestamp(9_000)));
        let anomaly: Anomaly = SubmitRefusal::KeyConflict { receipt: ProjectedReceipt(receipt) }.into();
        assert_eq!(anomaly.category(), AnomalyCategory::Conflict);
        assert_eq!(anomaly.code.name, KEY_CONFLICT);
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
