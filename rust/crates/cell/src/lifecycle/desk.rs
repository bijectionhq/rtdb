//! Passive request admission (`LifecycleDesk`) for the control process
//! (Pass C §1.3, §2, §3.2, §3.5, T6, T7, T37, I05-04, I05-09, I09-48).
//!
//! [`LifecycleDesk`] owns:
//! - typed caller scope ([`CallerScope`], no `Pool::new("control")` or `armed_by: "control"`),
//! - [`DatabaseName`] validation,
//! - [`HistoryPolicy`] checks,
//! - pass M access authorization via [`AccessAuthorizer`],
//! - durable idempotent typed receipts ([`LifecycleOutcome`]) keyed by [`ReceiptKey`] with skew
//!   bound and per-pool `expired_through` watermark,
//! - dispatching typed [`LifecycleAct`] to the holding node via [`ActDispatcher`].
//!
//! It NEVER reads or seals a database head.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rtdb_store::directory::{Cell, Db, Pool};
use rtdb_store::register::UpdateOutcome;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use sha2::{Digest, Sha256};

use crate::name::DatabaseName;
use crate::records::{
    ControlRecords, HistoryPolicy, LifecycleOutcome, ReceiptKey, ReceiptRecord,
};
use crate::standing::{ExpectedHead, SuspensionId};

/// Typed caller scope admitted by [`LifecycleDesk`] (replaces `Pool::new("control")`, I05-09).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallerScope {
    /// A caller authorized to act within one data pool.
    Pool { principal: String, pool: Pool },
    /// An operator / control-plane caller authorized across pools in the cell.
    Control { principal: String },
}

impl CallerScope {
    pub fn principal(&self) -> &str {
        match self {
            Self::Pool { principal, .. } | Self::Control { principal } => principal,
        }
    }

    pub fn admits_pool(&self, pool: &Pool) -> bool {
        match self {
            Self::Control { .. } => true,
            Self::Pool { pool: allowed, .. } => allowed == pool,
        }
    }
}

/// Lifecycle verb passed to Pass M's access authorizer (`admits(principal, name, verb)`, T7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LifecycleVerb {
    Create,
    Fork,
    Drop,
    Restore,
    Suspend,
    Resume,
    MovePool,
    EditHistoryWindow,
    ClearQuarantine,
    SealTerminal,
}

/// Passive authorization port answered by Pass M (no control-plane copy of tenant access, T7).
#[async_trait]
pub trait AccessAuthorizer: Send + Sync {
    async fn admits(&self, principal: &str, name: &DatabaseName, verb: LifecycleVerb) -> Result<bool>;
}

/// Typed request admitted by [`LifecycleDesk`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LifecycleRequest {
    Create {
        name: DatabaseName,
        pool: Pool,
        history_window: Option<Duration>,
        planned: Db,
    },
    Fork {
        parent: DatabaseName,
        child: DatabaseName,
        pool: Pool,
        history_window: Option<Duration>,
        planned: Db,
    },
    Drop {
        name: DatabaseName,
        pool: Pool,
        db: Db,
    },
    Restore {
        name: DatabaseName,
        pool: Pool,
        db: Db,
        target_position: u64,
        keep_as: Option<(DatabaseName, Db)>,
    },
    Suspend {
        name: DatabaseName,
        pool: Pool,
        db: Db,
        identity: SuspensionId,
    },
    Resume {
        name: DatabaseName,
        pool: Pool,
        db: Db,
        expected_head: ExpectedHead,
    },
    MovePool {
        name: DatabaseName,
        from_pool: Pool,
        to_pool: Pool,
        db: Db,
    },
    EditHistoryWindow {
        name: DatabaseName,
        pool: Pool,
        db: Db,
        window: Duration,
    },
    ClearQuarantine {
        name: DatabaseName,
        pool: Pool,
        db: Db,
    },
}

impl LifecycleRequest {
    pub fn name(&self) -> &DatabaseName {
        match self {
            Self::Create { name, .. }
            | Self::Drop { name, .. }
            | Self::Restore { name, .. }
            | Self::Suspend { name, .. }
            | Self::Resume { name, .. }
            | Self::MovePool { name, .. }
            | Self::EditHistoryWindow { name, .. }
            | Self::ClearQuarantine { name, .. } => name,
            Self::Fork { child, .. } => child,
        }
    }

    pub fn pool(&self) -> &Pool {
        match self {
            Self::Create { pool, .. }
            | Self::Fork { pool, .. }
            | Self::Drop { pool, .. }
            | Self::Restore { pool, .. }
            | Self::Suspend { pool, .. }
            | Self::Resume { pool, .. }
            | Self::EditHistoryWindow { pool, .. }
            | Self::ClearQuarantine { pool, .. } => pool,
            Self::MovePool { from_pool, .. } => from_pool,
        }
    }

    pub const fn verb(&self) -> LifecycleVerb {
        match self {
            Self::Create { .. } => LifecycleVerb::Create,
            Self::Fork { .. } => LifecycleVerb::Fork,
            Self::Drop { .. } => LifecycleVerb::Drop,
            Self::Restore { .. } => LifecycleVerb::Restore,
            Self::Suspend { .. } => LifecycleVerb::Suspend,
            Self::Resume { .. } => LifecycleVerb::Resume,
            Self::MovePool { .. } => LifecycleVerb::MovePool,
            Self::EditHistoryWindow { .. } => LifecycleVerb::EditHistoryWindow,
            Self::ClearQuarantine { .. } => LifecycleVerb::ClearQuarantine,
        }
    }

    pub fn planned(&self) -> Option<Db> {
        match self {
            Self::Create { planned, .. } | Self::Fork { planned, .. } => Some(*planned),
            Self::Restore { keep_as: Some((_, kept)), .. } => Some(*kept),
            _ => None,
        }
    }

    /// Deterministic SHA-256 fingerprint of the typed request for receipt idempotence.
    pub fn fingerprint(&self) -> [u8; 32] {
        let mut h = Sha256::new();
        h.update(b"rtdb/lifecycle-request/v1\0");
        let tag: u8 = match self {
            Self::Create { .. } => 1,
            Self::Fork { .. } => 2,
            Self::Drop { .. } => 3,
            Self::Restore { .. } => 4,
            Self::Suspend { .. } => 5,
            Self::Resume { .. } => 6,
            Self::MovePool { .. } => 7,
            Self::EditHistoryWindow { .. } => 8,
            Self::ClearQuarantine { .. } => 9,
        };
        h.update([tag]);
        h.update(self.name().as_str().as_bytes());
        h.update([0]);
        h.update(self.pool().as_str().as_bytes());
        h.update([0]);
        match self {
            Self::Create { history_window, planned, .. } => {
                h.update(planned.0.as_bytes());
                h.update(history_window.map_or(0u64, |d| d.as_secs()).to_be_bytes());
            }
            Self::Fork { parent, history_window, planned, .. } => {
                h.update(parent.as_str().as_bytes());
                h.update(planned.0.as_bytes());
                h.update(history_window.map_or(0u64, |d| d.as_secs()).to_be_bytes());
            }
            Self::Drop { db, .. } | Self::ClearQuarantine { db, .. } => {
                h.update(db.0.as_bytes());
            }
            Self::Restore { db, target_position, keep_as, .. } => {
                h.update(db.0.as_bytes());
                h.update(target_position.to_be_bytes());
                if let Some((keep_name, kept)) = keep_as {
                    h.update(keep_name.as_str().as_bytes());
                    h.update(kept.0.as_bytes());
                }
            }
            Self::Suspend { db, identity, .. } => {
                h.update(db.0.as_bytes());
                h.update(identity.writer_epoch.to_be_bytes());
                h.update(&identity.retry_key);
            }
            Self::Resume { db, expected_head, .. } => {
                h.update(db.0.as_bytes());
                h.update(expected_head.position.to_be_bytes());
                h.update(expected_head.version.to_be_bytes());
            }
            Self::MovePool { to_pool, db, .. } => {
                h.update(to_pool.as_str().as_bytes());
                h.update(db.0.as_bytes());
            }
            Self::EditHistoryWindow { db, window, .. } => {
                h.update(db.0.as_bytes());
                h.update(window.as_secs().to_be_bytes());
            }
        }
        h.finalize().into()
    }
}

/// Typed `Act` dispatched from [`LifecycleDesk`] to the holding node's `LifecycleActs`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LifecycleAct {
    Create { name: DatabaseName, db: Db, window: Duration },
    Fork { parent: DatabaseName, child: DatabaseName, db: Db, window: Duration },
    Drop { name: DatabaseName, db: Db },
    Restore { name: DatabaseName, db: Db, target_position: u64, keep_as: Option<(DatabaseName, Db)> },
    Suspend { name: DatabaseName, db: Db, identity: SuspensionId },
    Resume { name: DatabaseName, db: Db, expected_head: ExpectedHead },
    MovePool { name: DatabaseName, db: Db, to_pool: Pool },
    EditHistoryWindow { name: DatabaseName, db: Db, window: Duration },
    ClearQuarantine { name: DatabaseName, db: Db },
}

/// Pure decision of receipt admission given the confirmed pool watermark, skew ceiling,
/// request fingerprint, and any existing receipt record (no async, no store types; Pass C3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReceiptAdmissionStep {
    /// Key `issued_at_millis` is at or below the pool's `expired_through` watermark.
    Expired,
    /// Key `issued_at_millis` exceeds `now_millis + max_future_skew_millis`.
    FutureSkew,
    /// An existing receipt carries a different request fingerprint.
    Conflict,
    /// An existing receipt already holds a recorded outcome — replay without dispatching.
    Replay(LifecycleOutcome),
    /// Proceed to dispatch the lifecycle act.
    Dispatch,
}

/// Pure step function for C3 receipt admission (Verus-verifiable, no async, no store types).
pub fn admit_receipt_step(
    issued_at_millis: i64,
    now_millis: i64,
    max_future_skew_millis: i64,
    watermark_millis: i64,
    fingerprint: [u8; 32],
    existing: Option<&ReceiptRecord>,
) -> ReceiptAdmissionStep {
    if issued_at_millis <= watermark_millis {
        return ReceiptAdmissionStep::Expired;
    }
    if issued_at_millis > now_millis.saturating_add(max_future_skew_millis) {
        return ReceiptAdmissionStep::FutureSkew;
    }
    if let Some(record) = existing {
        if record.request_fingerprint != fingerprint {
            return ReceiptAdmissionStep::Conflict;
        }
        if let Some(outcome) = &record.outcome {
            return ReceiptAdmissionStep::Replay(outcome.clone());
        }
    }
    ReceiptAdmissionStep::Dispatch
}

/// Pure decision after attempting `finish_receipt` CAS (no async, no store types; Pass C3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FinishReceiptStep {
    /// Our CAS won; our dispatched outcome is now the recorded receipt outcome.
    Recorded(LifecycleOutcome),
    /// Another concurrent caller won `finish_receipt`; answer from the recorded receipt.
    ReplayWinner(LifecycleOutcome),
    /// The receipt now holds a different request fingerprint.
    Conflict,
    /// Receipt was missing or remained unfinished after contention.
    Unavailable,
}

/// Pure step function resolving the `finish_receipt` race (Verus-verifiable, no async, no store types).
pub fn finish_receipt_step(
    fingerprint: [u8; 32],
    dispatched: LifecycleOutcome,
    applied: bool,
    recorded: Option<&ReceiptRecord>,
) -> FinishReceiptStep {
    if applied {
        return FinishReceiptStep::Recorded(dispatched);
    }
    match recorded {
        Some(existing) if existing.request_fingerprint != fingerprint => FinishReceiptStep::Conflict,
        Some(existing) => match &existing.outcome {
            Some(winner) => FinishReceiptStep::ReplayWinner(winner.clone()),
            None => FinishReceiptStep::Unavailable,
        },
        None => FinishReceiptStep::Unavailable,
    }
}

/// Passive dispatch port to the pool node hosting `LifecycleActs`.
#[async_trait]
pub trait ActDispatcher: Send + Sync {
    async fn dispatch(&self, pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome>;
}

/// Passive lifecycle admission desk hosted by the control process (Pass C §3.2).
/// Never reads or seals a head.
pub struct LifecycleDesk {
    cell: Cell,
    records: ControlRecords,
    policy: HistoryPolicy,
    max_future_skew_millis: i64,
    authorizer: Arc<dyn AccessAuthorizer>,
    dispatcher: Arc<dyn ActDispatcher>,
}

impl LifecycleDesk {
    pub fn new(
        cell: Cell,
        records: ControlRecords,
        policy: HistoryPolicy,
        max_future_skew_millis: i64,
        authorizer: Arc<dyn AccessAuthorizer>,
        dispatcher: Arc<dyn ActDispatcher>,
    ) -> Self {
        Self { cell, records, policy, max_future_skew_millis, authorizer, dispatcher }
    }

    pub fn cell(&self) -> &Cell { &self.cell }
    pub fn policy(&self) -> HistoryPolicy { self.policy }

    /// Admits `request` under `caller` and `receipt_key`, returning its idempotent
    /// [`LifecycleOutcome`].
    pub async fn admit(
        &self,
        caller: &CallerScope,
        receipt_key: &ReceiptKey,
        now_millis: i64,
        request: LifecycleRequest,
    ) -> Result<LifecycleOutcome> {
        let pool = request.pool().clone();
        if !caller.admits_pool(&pool) {
            return Err(Anomaly::new(
                AnomalyCategory::Forbidden,
                "rtdb.auth/pool-scope",
                format!("Caller is not authorized to act on pool {pool}"),
            ));
        }
        if !self.authorizer.admits(caller.principal(), request.name(), request.verb()).await? {
            return Err(Anomaly::new(
                AnomalyCategory::Forbidden,
                "rtdb.auth/access-denied",
                "Caller is not authorized for this lifecycle verb",
            ));
        }

        // Check HistoryPolicy at admission before writing a receipt or dispatching an act (T6).
        let act = match &request {
            LifecycleRequest::Create { name, history_window, planned, .. } => {
                let window = self.policy.resolve(*history_window)?;
                LifecycleAct::Create { name: name.clone(), db: *planned, window }
            }
            LifecycleRequest::Fork { parent, child, history_window, planned, .. } => {
                let window = self.policy.resolve(*history_window)?;
                LifecycleAct::Fork { parent: parent.clone(), child: child.clone(), db: *planned, window }
            }
            LifecycleRequest::EditHistoryWindow { name, db, window, .. } => {
                self.policy.check(*window)?;
                LifecycleAct::EditHistoryWindow { name: name.clone(), db: *db, window: *window }
            }
            LifecycleRequest::Drop { name, db, .. } => LifecycleAct::Drop { name: name.clone(), db: *db },
            LifecycleRequest::Restore { name, db, target_position, keep_as, .. } => LifecycleAct::Restore {
                name: name.clone(),
                db: *db,
                target_position: *target_position,
                keep_as: keep_as.clone(),
            },
            LifecycleRequest::Suspend { name, db, identity, .. } => {
                LifecycleAct::Suspend { name: name.clone(), db: *db, identity: identity.clone() }
            }
            LifecycleRequest::Resume { name, db, expected_head, .. } => {
                LifecycleAct::Resume { name: name.clone(), db: *db, expected_head: *expected_head }
            }
            LifecycleRequest::MovePool { name, to_pool, db, .. } => {
                LifecycleAct::MovePool { name: name.clone(), db: *db, to_pool: to_pool.clone() }
            }
            LifecycleRequest::ClearQuarantine { name, db, .. } => {
                LifecycleAct::ClearQuarantine { name: name.clone(), db: *db }
            }
        };

        // Check receipt key against the single per-pool `expired_through` watermark and skew (T37).
        let watermark = self
            .records
            .receipt_watermarks()
            .read(&self.records.receipt_watermark_key(&pool)?)
            .await?
            .map_or(i64::MIN, |t| t.value);
        receipt_key.check_admission(now_millis, self.max_future_skew_millis, watermark)?;

        let fingerprint = request.fingerprint();
        let initial = ReceiptRecord {
            request_fingerprint: fingerprint,
            planned: request.planned(),
            outcome: None,
            issued_at_millis: receipt_key.issued_at_millis,
        };

        let (created_fresh, existing) = match self.records.begin_receipt(&pool, receipt_key, &initial).await? {
            Ok(_) => (true, None),
            Err(existing) => (false, Some(existing.value)),
        };

        // Re-read the pool watermark after receipt creation/lookup so an admission that observed a
        // stale watermark cannot recreate a deleted receipt and dispatch after the watermark passed
        // the key.
        let confirmed_watermark = self
            .records
            .receipt_watermarks()
            .read(&self.records.receipt_watermark_key(&pool)?)
            .await?
            .map_or(i64::MIN, |t| t.value);
        match admit_receipt_step(
            receipt_key.issued_at_millis,
            now_millis,
            self.max_future_skew_millis,
            confirmed_watermark,
            fingerprint,
            existing.as_ref(),
        ) {
            ReceiptAdmissionStep::Expired => {
                if created_fresh {
                    let _ = self.records.delete_unfinished_receipt(&pool, receipt_key, fingerprint).await;
                }
                return Err(Anomaly::new(
                    AnomalyCategory::Conflict,
                    "rtdb.multi/receipt-expired",
                    "Retry key issued_at is at or below the pool's expired_through watermark",
                ));
            }
            ReceiptAdmissionStep::FutureSkew => {
                if created_fresh {
                    let _ = self.records.delete_unfinished_receipt(&pool, receipt_key, fingerprint).await;
                }
                return Err(Anomaly::incorrect(
                    "rtdb.multi/receipt-skew",
                    "Retry key issued_at exceeds allowed clock skew",
                ));
            }
            ReceiptAdmissionStep::Conflict => {
                return Err(Anomaly::new(
                    AnomalyCategory::Conflict,
                    "rtdb.multi/retry-conflict",
                    "Retry key was already used for a different lifecycle request",
                ));
            }
            ReceiptAdmissionStep::Replay(outcome) => return Ok(outcome),
            ReceiptAdmissionStep::Dispatch => {}
        }

        // Dispatch typed Act to the holding pool node; if a concurrent retry won `finish_receipt`,
        // answer from the recorded receipt rather than the losing caller's outcome.
        let outcome = self.dispatcher.dispatch(&pool, act).await?;
        let finish = self
            .records
            .finish_receipt(&pool, receipt_key, fingerprint, outcome.clone())
            .await?;
        let (applied, recorded) = match finish {
            UpdateOutcome::Applied(tagged) => (true, Some(tagged.value)),
            UpdateOutcome::Unchanged(existing) => (false, existing.map(|t| t.value)),
            UpdateOutcome::Contended => {
                let latest = self
                    .records
                    .receipts()
                    .read(&self.records.receipt_key(&pool, receipt_key)?)
                    .await?
                    .map(|t| t.value);
                (false, latest)
            }
        };
        match finish_receipt_step(fingerprint, outcome, applied, recorded.as_ref()) {
            FinishReceiptStep::Recorded(recorded) | FinishReceiptStep::ReplayWinner(recorded) => {
                Ok(recorded)
            }
            FinishReceiptStep::Conflict => Err(Anomaly::new(
                AnomalyCategory::Conflict,
                "rtdb.multi/retry-conflict",
                "Retry key was already used for a different lifecycle request",
            )),
            FinishReceiptStep::Unavailable => {
                let latest_watermark = self
                    .records
                    .receipt_watermarks()
                    .read(&self.records.receipt_watermark_key(&pool)?)
                    .await?
                    .map_or(i64::MIN, |t| t.value);
                receipt_key.check_admission(now_millis, self.max_future_skew_millis, latest_watermark)?;
                Err(Anomaly::new(
                    AnomalyCategory::Unavailable,
                    rtdb_store::register::OUTCOME_UNKNOWN,
                    "Lifecycle receipt could not be finalized or read back",
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use rtdb_testkit::memory_store::MemoryStore;
    use uuid::Uuid;

    struct AllowAll;
    #[async_trait]
    impl AccessAuthorizer for AllowAll {
        async fn admits(&self, _p: &str, _n: &DatabaseName, _v: LifecycleVerb) -> Result<bool> { Ok(true) }
    }

    struct DenyAll;
    #[async_trait]
    impl AccessAuthorizer for DenyAll {
        async fn admits(&self, _p: &str, _n: &DatabaseName, _v: LifecycleVerb) -> Result<bool> { Ok(false) }
    }

    struct CountingDispatcher(AtomicUsize);
    #[async_trait]
    impl ActDispatcher for CountingDispatcher {
        async fn dispatch(&self, pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
            self.0.fetch_add(1, Ordering::SeqCst);
            match act {
                LifecycleAct::Create { db, .. } => Ok(LifecycleOutcome::Created {
                    database: db,
                    writer_epoch: 1,
                    pool: pool.clone(),
                    birth_bytes: vec![1, 2, 3],
                }),
                other => panic!("unexpected act {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn desk_checks_policy_access_idempotence_and_key_conflicts() {
        let records = ControlRecords::new(Arc::new(MemoryStore::default()));
        let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
        let dispatcher = Arc::new(CountingDispatcher(AtomicUsize::new(0)));
        let desk = LifecycleDesk::new(
            Cell::new("c1"),
            records.clone(),
            policy,
            30_000,
            Arc::new(AllowAll),
            dispatcher.clone(),
        );

        let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
        let key = ReceiptKey { issued_at_millis: 1_000, principal: "alice".into(), key: "req-1".into() };
        let db = Db(Uuid::from_u128(10));
        let req = LifecycleRequest::Create {
            name: DatabaseName::parse("orders").unwrap(),
            pool: Pool::new("p1"),
            history_window: Some(Duration::from_secs(7200)),
            planned: db,
        };

        // First call dispatches once and persists the typed receipt.
        let first = desk.admit(&caller, &key, 1_000, req.clone()).await.unwrap();
        assert_eq!(dispatcher.0.load(Ordering::SeqCst), 1);

        // Retry replays the persisted typed outcome without dispatching again.
        let second = desk.admit(&caller, &key, 1_001, req).await.unwrap();
        assert_eq!(first, second);
        assert_eq!(dispatcher.0.load(Ordering::SeqCst), 1);

        // Different request under the same key conflicts.
        let conflict = LifecycleRequest::Create {
            name: DatabaseName::parse("billing").unwrap(),
            pool: Pool::new("p1"),
            history_window: None,
            planned: Db(Uuid::from_u128(11)),
        };
        assert_eq!(desk.admit(&caller, &key, 1_002, conflict).await.unwrap_err().code, "rtdb.multi/retry-conflict");

        // Window exceeding policy is refused before dispatch.
        let bad_window = LifecycleRequest::Create {
            name: DatabaseName::parse("big").unwrap(),
            pool: Pool::new("p1"),
            history_window: Some(Duration::from_secs(90_000)),
            planned: Db(Uuid::from_u128(12)),
        };
        let key2 = ReceiptKey { issued_at_millis: 1_002, principal: "alice".into(), key: "req-2".into() };
        assert_eq!(desk.admit(&caller, &key2, 1_002, bad_window).await.unwrap_err().code, "rtdb.multi/history-window");

        // Unauthorized caller is refused.
        let denied_desk = LifecycleDesk::new(
            Cell::new("c1"),
            records,
            policy,
            30_000,
            Arc::new(DenyAll),
            dispatcher,
        );
        let req3 = LifecycleRequest::Create {
            name: DatabaseName::parse("secret").unwrap(),
            pool: Pool::new("p1"),
            history_window: None,
            planned: Db(Uuid::from_u128(13)),
        };
        assert_eq!(denied_desk.admit(&caller, &key2, 1_002, req3).await.unwrap_err().code, "rtdb.auth/access-denied");
    }

    #[tokio::test]
    async fn concurrent_retry_race_returns_the_recorded_outcome_to_both_callers() {
        use tokio::sync::Barrier;

        struct RacingDispatcher {
            calls: AtomicUsize,
            barrier: Arc<Barrier>,
        }

        #[async_trait]
        impl ActDispatcher for RacingDispatcher {
            async fn dispatch(&self, pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
                let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
                // Wait so both concurrent retries dispatch before either finishes the receipt.
                self.barrier.wait().await;
                match act {
                    LifecycleAct::Create { db, .. } => Ok(LifecycleOutcome::Created {
                        database: db,
                        writer_epoch: n as u64,
                        pool: pool.clone(),
                        birth_bytes: vec![n as u8],
                    }),
                    other => panic!("unexpected act {other:?}"),
                }
            }
        }

        let records = ControlRecords::new(Arc::new(MemoryStore::default()));
        let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
        let dispatcher = Arc::new(RacingDispatcher {
            calls: AtomicUsize::new(0),
            barrier: Arc::new(Barrier::new(2)),
        });
        let desk = Arc::new(LifecycleDesk::new(
            Cell::new("c1"),
            records.clone(),
            policy,
            30_000,
            Arc::new(AllowAll),
            dispatcher.clone(),
        ));

        let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
        let key = ReceiptKey { issued_at_millis: 2_000, principal: "alice".into(), key: "race-1".into() };
        let db = Db(Uuid::from_u128(42));
        let req = LifecycleRequest::Create {
            name: DatabaseName::parse("orders").unwrap(),
            pool: Pool::new("p1"),
            history_window: None,
            planned: db,
        };

        let (a, b) = tokio::join!(
            desk.admit(&caller, &key, 2_000, req.clone()),
            desk.admit(&caller, &key, 2_000, req),
        );
        let a = a.unwrap();
        let b = b.unwrap();
        assert_eq!(a, b);
        let stored = records
            .receipts()
            .read(&records.receipt_key(&Pool::new("p1"), &key).unwrap())
            .await
            .unwrap()
            .unwrap()
            .value
            .outcome
            .unwrap();
        assert_eq!(a, stored);
    }

    #[tokio::test]
    async fn expired_key_retry_is_refused_and_not_redispatched_even_across_stale_watermark_race() {
        use bytes::Bytes;
        use rtdb_blob::key::ObjectKey;
        use rtdb_store::{Condition, ObjectRead, ObjectStore, PutOutcome, StoredObject};
        use std::sync::atomic::AtomicBool;

        struct WatermarkRacingStore {
            inner: Arc<MemoryStore>,
            watermark_key: String,
            watermark_bytes: Bytes,
            armed: AtomicBool,
        }

        #[async_trait]
        impl ObjectStore for WatermarkRacingStore {
            async fn get_object(&self, key: &ObjectKey) -> rtdb_blob::error::Result<Option<Bytes>> {
                self.inner.get_object(key).await
            }
            async fn get_with_tag(&self, key: &ObjectKey) -> rtdb_blob::error::Result<Option<(Bytes, rtdb_store::Tag)>> {
                self.inner.get_with_tag(key).await
            }
            async fn put(&self, key: &ObjectKey, data: Bytes) -> rtdb_blob::error::Result<()> {
                self.inner.put(key, data).await
            }
            async fn put_if(&self, key: &ObjectKey, data: Bytes, condition: Condition, staging: rtdb_store::UploadStaging<'_>) -> rtdb_blob::error::Result<PutOutcome> {
                let outcome = self.inner.put_if(key, data, condition, staging).await?;
                if key.as_str().contains("/receipt/") && self.armed.swap(false, Ordering::SeqCst) {
                    let wm = ObjectKey::new(&self.watermark_key).unwrap();
                    self.inner.put(&wm, self.watermark_bytes.clone()).await?;
                }
                Ok(outcome)
            }
            async fn delete(&self, key: &ObjectKey) -> rtdb_blob::error::Result<()> {
                self.inner.delete(key).await
            }
            async fn list(&self, prefix: &ObjectKey) -> rtdb_blob::error::Result<Vec<ObjectKey>> {
                self.inner.list(prefix).await
            }
            async fn list_page(&self, prefix: &ObjectKey, after: Option<&ObjectKey>, limit: usize) -> rtdb_blob::error::Result<Vec<ObjectKey>> {
                self.inner.list_page(prefix, after, limit).await
            }
            async fn head(&self, key: &ObjectKey) -> rtdb_blob::error::Result<StoredObject> {
                self.inner.head(key).await
            }
            async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> rtdb_blob::error::Result<Bytes> {
                self.inner.read_object(key, read).await
            }
            async fn put_file(&self, key: &ObjectKey, file: &std::path::Path, staging: rtdb_store::UploadStaging<'_>) -> rtdb_blob::error::Result<()> {
                self.inner.put_file(key, file, staging).await
            }
        }

        let inner = Arc::new(MemoryStore::default());
        let seed_records = ControlRecords::new(inner.clone());
        let pool = Pool::new("p1");
        let wm_key = seed_records.receipt_watermark_key(&pool).unwrap();
        let wm_bytes = Bytes::from(rtdb_store::register::encode_envelope(1, &5_000i64).unwrap());

        let racing_store = Arc::new(WatermarkRacingStore {
            inner: inner.clone(),
            watermark_key: wm_key.as_str().to_owned(),
            watermark_bytes: wm_bytes,
            armed: AtomicBool::new(true),
        });
        let records = ControlRecords::new(racing_store);
        let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
        let dispatcher = Arc::new(CountingDispatcher(AtomicUsize::new(0)));
        let desk = LifecycleDesk::new(
            Cell::new("c1"),
            records.clone(),
            policy,
            30_000,
            Arc::new(AllowAll),
            dispatcher.clone(),
        );

        let caller = CallerScope::Pool { principal: "alice".into(), pool: pool.clone() };
        let expired_key = ReceiptKey { issued_at_millis: 4_000, principal: "alice".into(), key: "old-1".into() };
        let req = LifecycleRequest::Create {
            name: DatabaseName::parse("orders").unwrap(),
            pool: pool.clone(),
            history_window: None,
            planned: Db(Uuid::from_u128(99)),
        };

        // Watermark races past 4_000 after initial read and receipt create; post-create re-read
        // refuses with rtdb.multi/receipt-expired without dispatching and cleans up the receipt.
        let err = desk.admit(&caller, &expired_key, 6_000, req.clone()).await.unwrap_err();
        assert_eq!(err.code, "rtdb.multi/receipt-expired");
        assert_eq!(dispatcher.0.load(Ordering::SeqCst), 0);
        assert!(records.receipts().read(&records.receipt_key(&pool, &expired_key).unwrap()).await.unwrap().is_none());

        // Subsequent retry after watermark already moved past key is refused immediately.
        let err2 = desk.admit(&caller, &expired_key, 6_001, req).await.unwrap_err();
        assert_eq!(err2.code, "rtdb.multi/receipt-expired");
        assert_eq!(dispatcher.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn pure_receipt_step_functions_enforce_watermark_conflict_replay_and_race_winner() {
        let fp = [7u8; 32];
        let winner = LifecycleOutcome::Dropped { database: Db(Uuid::from_u128(1)), end_position: 5 };
        let loser = LifecycleOutcome::Dropped { database: Db(Uuid::from_u128(1)), end_position: 6 };
        let pending = ReceiptRecord { request_fingerprint: fp, planned: None, outcome: None, issued_at_millis: 100 };
        let finished = ReceiptRecord { request_fingerprint: fp, planned: None, outcome: Some(winner.clone()), issued_at_millis: 100 };
        let other = ReceiptRecord { request_fingerprint: [9u8; 32], planned: None, outcome: None, issued_at_millis: 100 };

        assert_eq!(admit_receipt_step(100, 200, 10, 100, fp, None), ReceiptAdmissionStep::Expired);
        assert_eq!(admit_receipt_step(250, 200, 10, 50, fp, None), ReceiptAdmissionStep::FutureSkew);
        assert_eq!(admit_receipt_step(100, 200, 10, 50, fp, Some(&other)), ReceiptAdmissionStep::Conflict);
        assert_eq!(admit_receipt_step(100, 200, 10, 50, fp, Some(&finished)), ReceiptAdmissionStep::Replay(winner.clone()));
        assert_eq!(admit_receipt_step(100, 200, 10, 50, fp, Some(&pending)), ReceiptAdmissionStep::Dispatch);

        assert_eq!(finish_receipt_step(fp, winner.clone(), true, Some(&finished)), FinishReceiptStep::Recorded(winner.clone()));
        assert_eq!(finish_receipt_step(fp, loser, false, Some(&finished)), FinishReceiptStep::ReplayWinner(winner));
        assert_eq!(finish_receipt_step(fp, LifecycleOutcome::Dropped { database: Db(Uuid::from_u128(1)), end_position: 7 }, false, Some(&other)), FinishReceiptStep::Conflict);
        assert_eq!(finish_receipt_step(fp, LifecycleOutcome::Dropped { database: Db(Uuid::from_u128(1)), end_position: 7 }, false, Some(&pending)), FinishReceiptStep::Unavailable);
    }
}
