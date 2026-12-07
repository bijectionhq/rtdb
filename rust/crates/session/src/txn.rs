//! Sealed session transaction state, typed session settings, client retry keys, and the
//! call-local [`Submitting`] write-resubmission transient (Pass N §3.1, N-1..N-6).
//!
//! - [`TxnState`] is a sealed enum `Idle | Reading | Writing | Failed` with no closed state.
//! - [`TxnCharacteristics`] carries `ClientKey { nonce, not_after }` on the read-write arm alone;
//!   changing characteristics after the first statement or switching a keyed transaction to
//!   `READ ONLY` is refused with `IncorrectKind::TransactionCharacteristicsFixed` (`25001`).
//! - [`SessionSettings`] holds typed settings with no reserved GUC names and never carries a
//!   capability chain or retry key.
//! - [`Submitting`] is a call-local passive transient owned by `commit(&mut self)` that resubmits
//!   under one stable [`SubmissionKey`] within `min(statement_deadline, not_after)` and ends in
//!   `Interrupted::{Cancelled, DeadlineExceeded, CompletionUnknown}` with `last_reply` diagnostics.

use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use rtdb_effects::WallClock;
use rtdb_value::{
    error::{
        Anomaly, BusyKind, Code, ConflictKind, IncorrectKind, InterruptedKind, Kind, OutcomeEffect,
        Result,
    },
    instant_text::Instant,
    timestamp::Timestamp,
};
use tokio_util::sync::CancellationToken;

pub const LATE_KEY: Code = Code::new(
    "rtdb.session/late-key",
    Kind::Incorrect(IncorrectKind::TransactionCharacteristicsFixed),
);
pub const KEYED_READ_ONLY: Code = Code::new(
    "rtdb.session/keyed-read-only",
    Kind::Incorrect(IncorrectKind::TransactionCharacteristicsFixed),
);
pub const CHARACTERISTICS_FIXED: Code = Code::new(
    "rtdb.session/characteristics-fixed",
    Kind::Incorrect(IncorrectKind::TransactionCharacteristicsFixed),
);
pub const COMMIT_CANCELLED: Code = Code::new(
    "rtdb.session/commit-cancelled",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
pub const COMMIT_DEADLINE_EXCEEDED: Code = Code::new(
    "rtdb.session/commit-deadline-exceeded",
    Kind::Interrupted(InterruptedKind::DeadlineExceeded),
);
pub const COMMIT_COMPLETION_UNKNOWN: Code = Code::new(
    "rtdb.session/commit-completion-unknown",
    Kind::Interrupted(InterruptedKind::CompletionUnknown),
);
pub const SERIALIZATION_FAILURE: Code = Code::new(
    "rtdb.session/serialization-failure",
    Kind::Conflict(ConflictKind::SerializationFailure),
);

/// Client-chosen retry key for a read-write transaction (`BEGIN ... KEY '<nonce>' UNTIL <ts>`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientKey {
    pub nonce: Vec<u8>,
    pub not_after: Timestamp,
}

impl ClientKey {
    pub fn new(nonce: Vec<u8>, not_after: Timestamp) -> Result<Self> {
        if nonce.is_empty() || nonce.len() > 64 {
            return Err(Anomaly::from_code(
                Code::new(
                    "rtdb.session/invalid-client-key",
                    Kind::Incorrect(IncorrectKind::Invalid),
                ),
                "Client retry key nonce must be 1 to 64 bytes",
            ));
        }
        Ok(Self { nonce, not_after })
    }
}

/// Sealed transaction access mode: only the read-write arm carries a [`ClientKey`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TxnCharacteristics {
    ReadOnly,
    ReadWrite { key: Option<ClientKey> },
}

impl TxnCharacteristics {
    pub fn read_only() -> Self {
        Self::ReadOnly
    }

    pub fn read_write(key: Option<ClientKey>) -> Self {
        Self::ReadWrite { key }
    }

    pub fn key(&self) -> Option<&ClientKey> {
        match self {
            Self::ReadOnly => None,
            Self::ReadWrite { key } => key.as_ref(),
        }
    }

    pub fn is_read_only(&self) -> bool {
        matches!(self, Self::ReadOnly)
    }
}

/// Typed session settings with no reserved GUC names; never holds a capability chain or retry key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionSettings {
    pub database: String,
    pub timezone: String,
    pub search_path: Vec<String>,
    pub default_read_only: bool,
    pub statement_timeout: Option<Duration>,
    pub pinned_clock: Option<Instant>,
    pub application_name: Option<String>,
    pub user_gucs: BTreeMap<String, String>,
}

impl SessionSettings {
    pub fn new(database: impl Into<String>, default_statement_timeout: Option<Duration>) -> Self {
        Self {
            database: database.into(),
            timezone: "UTC".into(),
            search_path: vec!["public".into()],
            default_read_only: false,
            statement_timeout: default_statement_timeout,
            pinned_clock: None,
            application_name: None,
            user_gucs: BTreeMap::new(),
        }
    }

    pub fn default_characteristics(&self) -> TxnCharacteristics {
        if self.default_read_only {
            TxnCharacteristics::ReadOnly
        } else {
            TxnCharacteristics::ReadWrite { key: None }
        }
    }

    /// Applies a typed `rtdb.session.v1.Settings` wire message to this session's settings.
    pub fn apply_wire(&mut self, wire: rtdb_wire::session::v1::Settings) -> Result<()> {
        if let Some(database) = wire.database {
            self.database = database;
        }
        if let Some(timezone) = wire.timezone {
            self.timezone = timezone;
        }
        if !wire.search_path.is_empty() {
            self.search_path = wire.search_path;
        }
        if let Some(default_read_only) = wire.default_read_only {
            self.default_read_only = default_read_only;
        }
        if let Some(timeout) = wire.statement_timeout {
            if timeout.seconds < 0 || timeout.nanos < 0 || timeout.nanos >= 1_000_000_000 {
                return Err(Anomaly::from_code(
                    Code::new("rtdb.session/invalid-timeout", Kind::Incorrect(IncorrectKind::Invalid)),
                    "Invalid statement timeout duration",
                ));
            }
            self.statement_timeout = Some(Duration::new(timeout.seconds as u64, timeout.nanos as u32));
        }
        if let Some(clock) = wire.pinned_clock {
            let micros = clock
                .seconds
                .checked_mul(1_000_000)
                .and_then(|s| s.checked_add(i64::from(clock.nanos / 1_000)))
                .ok_or_else(|| {
                    Anomaly::from_code(
                        Code::new("rtdb.session/invalid-clock", Kind::Incorrect(IncorrectKind::Invalid)),
                        "Pinned clock timestamp overflow",
                    )
                })?;
            self.pinned_clock = Some(Timestamp(micros).into());
        }
        if let Some(app) = wire.application_name {
            self.application_name = Some(app);
        }
        for (k, v) in wire.user_gucs {
            self.user_gucs.insert(k, v);
        }
        Ok(())
    }
}

impl TryFrom<rtdb_wire::session::v1::TxnCharacteristics> for TxnCharacteristics {
    type Error = Anomaly;

    fn try_from(wire: rtdb_wire::session::v1::TxnCharacteristics) -> Result<Self> {
        use rtdb_wire::session::v1::txn_characteristics::Access;
        match wire.access {
            Some(Access::ReadOnly(_)) => Ok(Self::ReadOnly),
            Some(Access::ReadWrite(rw)) => {
                let key = match rw.key {
                    None => None,
                    Some(wire_key) => {
                        let ts = wire_key.not_after.ok_or_else(|| {
                            Anomaly::from_code(
                                Code::new(
                                    "rtdb.session/invalid-client-key",
                                    Kind::Incorrect(IncorrectKind::Invalid),
                                ),
                                "ClientKey requires not_after timestamp",
                            )
                        })?;
                        let micros = ts
                            .seconds
                            .checked_mul(1_000_000)
                            .and_then(|s| s.checked_add(i64::from(ts.nanos / 1_000)))
                            .ok_or_else(|| {
                                Anomaly::from_code(
                                    Code::new(
                                        "rtdb.session/invalid-client-key",
                                        Kind::Incorrect(IncorrectKind::Invalid),
                                    ),
                                    "ClientKey not_after timestamp overflow",
                                )
                            })?;
                        Some(ClientKey::new(wire_key.nonce, Timestamp(micros))?)
                    }
                };
                Ok(Self::ReadWrite { key })
            }
            None => Err(Anomaly::from_code(
                Code::new(
                    "rtdb.session/missing-access-mode",
                    Kind::Incorrect(IncorrectKind::Invalid),
                ),
                "TxnCharacteristics requires read_only or read_write",
            )),
        }
    }
}

/// Open read-only transaction metadata held inside [`TxnState::Reading`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadTxn {
    pub statements_executed: bool,
}

/// Open read-write transaction metadata held inside [`TxnState::Writing`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriteTxn {
    pub key: Option<ClientKey>,
    pub statements_executed: bool,
    pub has_read: bool,
}

/// Failed transaction marker held inside [`TxnState::Failed`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailedTxn {
    pub reason: String,
}

/// Sealed four-phase transaction state machine: `Idle | Reading | Writing | Failed`.
/// There is no `Closed` variant; `Session::close(self)` consumes the session by value.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum TxnState {
    #[default]
    Idle,
    Reading(ReadTxn),
    Writing(WriteTxn),
    Failed(FailedTxn),
}

impl TxnState {
    pub fn is_idle(&self) -> bool {
        matches!(self, Self::Idle)
    }

    pub fn is_failed(&self) -> bool {
        matches!(self, Self::Failed(_))
    }

    /// Begins a transaction with `characteristics` (or defaults from `settings`).
    /// Refuses `BEGIN KEY ...` under a resolved read-only default with `KEYED_READ_ONLY` (`25001`).
    pub fn begin(
        &mut self,
        requested_read_only: Option<bool>,
        key: Option<ClientKey>,
        settings: &SessionSettings,
    ) -> Result<()> {
        if !self.is_idle() {
            return Err(Anomaly::from_code(
                CHARACTERISTICS_FIXED,
                "A transaction is already in progress",
            ));
        }
        let read_only = requested_read_only.unwrap_or(settings.default_read_only);
        if read_only && key.is_some() {
            return Err(Anomaly::from_code(
                KEYED_READ_ONLY,
                "A read-only transaction cannot carry a retry key",
            ));
        }
        *self = if read_only {
            Self::Reading(ReadTxn {
                statements_executed: false,
            })
        } else {
            Self::Writing(WriteTxn {
                key,
                statements_executed: false,
                has_read: false,
            })
        };
        Ok(())
    }

    /// Applies `SET TRANSACTION ...` before the transaction's first statement.
    /// Any change after the first statement or switching a keyed transaction to `READ ONLY`
    /// returns `IncorrectKind::TransactionCharacteristicsFixed` (`25001`).
    pub fn set_transaction_characteristics(
        &mut self,
        characteristics: TxnCharacteristics,
    ) -> Result<()> {
        match self {
            Self::Idle => Err(Anomaly::from_code(
                CHARACTERISTICS_FIXED,
                "SET TRANSACTION can only be used in transaction blocks",
            )),
            Self::Failed(_) => Err(Anomaly::from_code(
                CHARACTERISTICS_FIXED,
                "Current transaction is aborted; commands ignored until ROLLBACK",
            )),
            Self::Reading(tx) => {
                if tx.statements_executed {
                    return Err(Anomaly::from_code(
                        CHARACTERISTICS_FIXED,
                        "SET TRANSACTION must be called before any query",
                    ));
                }
                match characteristics {
                    TxnCharacteristics::ReadOnly => Ok(()),
                    TxnCharacteristics::ReadWrite { key } => {
                        *self = Self::Writing(WriteTxn {
                            key,
                            statements_executed: false,
                            has_read: false,
                        });
                        Ok(())
                    }
                }
            }
            Self::Writing(tx) => {
                if tx.statements_executed {
                    let code = if characteristics.key().is_some() {
                        LATE_KEY
                    } else {
                        CHARACTERISTICS_FIXED
                    };
                    return Err(Anomaly::from_code(
                        code,
                        "Transaction characteristics cannot change after the first statement",
                    ));
                }
                match characteristics {
                    TxnCharacteristics::ReadOnly => {
                        if tx.key.is_some() {
                            return Err(Anomaly::from_code(
                                KEYED_READ_ONLY,
                                "Cannot switch a keyed transaction to READ ONLY",
                            ));
                        }
                        *self = Self::Reading(ReadTxn {
                            statements_executed: false,
                        });
                        Ok(())
                    }
                    TxnCharacteristics::ReadWrite { key } => {
                        if let Some(new_key) = key {
                            tx.key = Some(new_key);
                        }
                        Ok(())
                    }
                }
            }
        }
    }

    pub fn mark_statement_executed(&mut self, read: bool) {
        match self {
            Self::Reading(tx) => tx.statements_executed = true,
            Self::Writing(tx) => {
                tx.statements_executed = true;
                tx.has_read |= read;
            }
            Self::Idle | Self::Failed(_) => {}
        }
    }

    pub fn fail(&mut self, reason: impl Into<String>) {
        if !self.is_idle() {
            *self = Self::Failed(FailedTxn {
                reason: reason.into(),
            });
        }
    }

    pub fn finish(&mut self) -> Self {
        std::mem::replace(self, Self::Idle)
    }
}

/// Key carried by one call-local [`Submitting`] transient (matches Pass E's `RetryKey`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SubmissionKey {
    Client(ClientKey),
    Session { nonce: [u8; 16], not_after: Timestamp },
}

impl SubmissionKey {
    pub fn nonce_bytes(&self) -> &[u8] {
        match self {
            Self::Client(key) => &key.nonce,
            Self::Session { nonce, .. } => nonce,
        }
    }

    pub fn not_after(&self) -> Timestamp {
        match self {
            Self::Client(key) => key.not_after,
            Self::Session { not_after, .. } => *not_after,
        }
    }
}

/// Whether a send's fate is currently unknown (`InDoubt`) or proved not in flight (`Clean`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Clean,
    InDoubt,
}

/// Outcome of one writer attempt observed by [`Submitting::run`].
pub enum SubmitReply<R> {
    /// Writer returned a durable receipt or decided domain refusal.
    Decided(R),
    /// Non-deciding reply issued after ledger lookup under the same key (proves nothing in flight).
    NotYet {
        kind: Kind,
        retry_after: Option<Duration>,
        reason: String,
    },
    /// Claim conflict on a transaction (`Read` fails 40001; `Unread` re-resolves under the same key).
    ClaimConflict,
    /// Send fate is unknown (writer link lost or post-send timeout).
    InDoubt(Anomaly),
    /// Definite non-retryable refusal from the writer.
    Refused(Anomaly),
}

/// Call-local passive transient owned by `commit(&mut self)` on the frontend's task (Pass N §3.1, N-6).
///
/// Resubmits under one stable [`SubmissionKey`] within `min(statement_deadline, not_after)` without
/// spawning background tasks or persisting retry keys into `TxnState` or `SessionImage`.
pub struct Submitting {
    pub key: SubmissionKey,
    pub not_after: Timestamp,
    pub budget_end: Timestamp,
    pub standing: Standing,
    pub has_read: bool,
    last_non_deciding: Option<(Kind, Option<Duration>)>,
}

impl Submitting {
    /// Constructs a call-local submission with budget `min(statement_deadline, not_after)`.
    pub fn new(
        key: SubmissionKey,
        now: Timestamp,
        statement_timeout: Option<Duration>,
        has_read: bool,
    ) -> Self {
        let not_after = key.not_after();
        let budget_end = match statement_timeout {
            Some(timeout) => {
                let micros = i64::try_from(timeout.as_micros()).unwrap_or(i64::MAX);
                Timestamp(now.0.saturating_add(micros).min(not_after.0))
            }
            None => not_after,
        };
        Self {
            key,
            not_after,
            budget_end,
            standing: Standing::Clean,
            has_read,
            last_non_deciding: None,
        }
    }

    pub fn standing(&self) -> Standing {
        self.standing
    }

    /// Runs the resubmission loop until a decision, definite refusal, cancellation, or budget lapse.
    pub async fn run<R, SendFn, SendFut, SleepFn, SleepFut>(
        &mut self,
        clock: &dyn WallClock,
        cancellation: &CancellationToken,
        mut send: SendFn,
        mut sleep: SleepFn,
    ) -> Result<R>
    where
        SendFn: FnMut(&SubmissionKey, bool) -> SendFut,
        SendFut: Future<Output = SubmitReply<R>>,
        SleepFn: FnMut(Duration) -> SleepFut,
        SleepFut: Future<Output = ()>,
    {
        let mut backoff = Duration::from_millis(10);
        let mut needs_resolve = false;
        loop {
            if cancellation.is_cancelled() {
                return Err(self.finish_cancelled());
            }
            let now = clock.now();
            if now >= self.budget_end {
                return Err(self.finish_budget_lapsed());
            }
            let reply = tokio::select! {
                biased;
                _ = cancellation.cancelled() => {
                    // Send was already polled/outstanding: standing becomes InDoubt.
                    self.standing = Standing::InDoubt;
                    return Err(self.finish_cancelled());
                }
                reply = send(&self.key, needs_resolve) => reply,
            };
            needs_resolve = false;
            match reply {
                SubmitReply::Decided(receipt) => return Ok(receipt),
                SubmitReply::Refused(error) => return Err(error),
                SubmitReply::ClaimConflict => {
                    // Non-deciding reply for the same key proves nothing is in flight.
                    self.standing = Standing::Clean;
                    if self.has_read {
                        return Err(Anomaly::from_code(
                            SERIALIZATION_FAILURE,
                            "The database changed after the transaction read it",
                        ));
                    }
                    needs_resolve = true;
                }
                SubmitReply::NotYet {
                    kind,
                    retry_after,
                    ..
                } => {
                    // Non-deciding reply after ledger lookup returns standing to Clean.
                    self.standing = Standing::Clean;
                    self.last_non_deciding = Some((kind, retry_after));
                    let wait = retry_after.map_or(backoff, |floor| backoff.max(floor));
                    if !self.wait_within_budget(clock, cancellation, wait, &mut sleep).await? {
                        return Err(self.finish_budget_lapsed());
                    }
                    backoff = (backoff * 2).min(Duration::from_millis(500));
                }
                SubmitReply::InDoubt(error) => {
                    self.standing = Standing::InDoubt;
                    self.last_non_deciding = Some((error.typed_kind().clone(), error.retry_after()));
                    let wait = error
                        .retry_after()
                        .map_or(backoff, |floor| backoff.max(floor));
                    if !self.wait_within_budget(clock, cancellation, wait, &mut sleep).await? {
                        return Err(self.finish_budget_lapsed());
                    }
                    backoff = (backoff * 2).min(Duration::from_millis(500));
                }
            }
        }
    }

    async fn wait_within_budget<SleepFn, SleepFut>(
        &self,
        clock: &dyn WallClock,
        cancellation: &CancellationToken,
        wait: Duration,
        sleep: &mut SleepFn,
    ) -> Result<bool>
    where
        SleepFn: FnMut(Duration) -> SleepFut,
        SleepFut: Future<Output = ()>,
    {
        let now = clock.now();
        let remaining_micros = self.budget_end.0.saturating_sub(now.0);
        if remaining_micros <= 0 {
            return Ok(false);
        }
        let remaining = Duration::from_micros(remaining_micros as u64);
        // A wait that would cross the budget is not started (Pass N §3.1, Pass E:121).
        if wait >= remaining {
            return Ok(false);
        }
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => Err(self.finish_cancelled()),
            _ = sleep(wait) => Ok(true),
        }
    }

    fn finish_cancelled(&self) -> Anomaly {
        match self.standing {
            Standing::Clean => Anomaly::from_code(
                COMMIT_CANCELLED,
                "Statement cancelled before the write was sent; not applied",
            )
            .with_effect(OutcomeEffect::NotApplied),
            Standing::InDoubt => self.completion_unknown(
                "Statement cancelled while the write outcome was unknown; completion unknown",
            ),
        }
    }

    fn finish_budget_lapsed(&self) -> Anomaly {
        match self.standing {
            Standing::Clean => {
                let mut error = Anomaly::from_code(
                    COMMIT_DEADLINE_EXCEEDED,
                    "Statement budget exhausted before the write was decided; not applied",
                )
                .with_effect(OutcomeEffect::NotApplied);
                if let Some((_, Some(retry_after))) = &self.last_non_deciding {
                    error = error.with_retry_after(*retry_after);
                }
                error
            }
            Standing::InDoubt => self.completion_unknown(
                "Statement budget exhausted while the write outcome was unknown; completion unknown",
            ),
        }
    }

    fn completion_unknown(&self, message: &str) -> Anomaly {
        let mut error = Anomaly::from_code(COMMIT_COMPLETION_UNKNOWN, message)
            .with_effect(OutcomeEffect::MayHaveApplied);
        if let Some((_, Some(retry_after))) = &self.last_non_deciding {
            error = error.with_retry_after(*retry_after);
        }
        error
    }
}

/// Helper converting a writer's `NotYet` busy error into a [`SubmitReply::NotYet`].
pub fn not_yet_reply<R>(error: Anomaly) -> SubmitReply<R> {
    SubmitReply::NotYet {
        kind: error.typed_kind().clone(),
        retry_after: error.retry_after(),
        reason: error.message.unwrap_or(error.code),
    }
}

/// Helper classifying whether an anomaly is a non-deciding `Busy` reply.
pub fn is_non_deciding_busy(error: &Anomaly) -> bool {
    matches!(error.typed_kind(), Kind::Busy(BusyKind::Busy | BusyKind::Overloaded))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering};

    use super::*;

    struct SteppingClock(AtomicI64);
    impl SteppingClock {
        fn new(start: i64) -> Self {
            Self(AtomicI64::new(start))
        }
        fn advance(&self, delta: Duration) {
            self.0
                .fetch_add(delta.as_micros() as i64, Ordering::SeqCst);
        }
    }
    impl WallClock for SteppingClock {
        fn now(&self) -> Timestamp {
            Timestamp(self.0.load(Ordering::SeqCst))
        }
    }

    #[test]
    fn txn_state_enforces_25001_on_late_key_and_keyed_read_only() {
        let mut settings = SessionSettings::new("app", Some(Duration::from_secs(5)));
        let key = ClientKey::new(b"order-1".to_vec(), Timestamp(10_000_000)).unwrap();

        // BEGIN KEY under read-only default is refused with KEYED_READ_ONLY (25001).
        settings.default_read_only = true;
        let mut state = TxnState::Idle;
        let err = state.begin(None, Some(key.clone()), &settings).unwrap_err();
        assert_eq!(err.code, KEYED_READ_ONLY.name());
        assert_eq!(
            err.typed_kind(),
            &Kind::Incorrect(IncorrectKind::TransactionCharacteristicsFixed)
        );
        assert!(state.is_idle());

        // Switching a keyed read-write transaction to READ ONLY is refused, never dropping the key.
        settings.default_read_only = false;
        state.begin(Some(false), Some(key.clone()), &settings).unwrap();
        let err = state
            .set_transaction_characteristics(TxnCharacteristics::ReadOnly)
            .unwrap_err();
        assert_eq!(err.code, KEYED_READ_ONLY.name());

        // Setting a key after the first statement is refused with LATE_KEY (25001).
        state.mark_statement_executed(false);
        let err = state
            .set_transaction_characteristics(TxnCharacteristics::ReadWrite { key: Some(key) })
            .unwrap_err();
        assert_eq!(err.code, LATE_KEY.name());
    }

    #[tokio::test]
    async fn submitting_ends_deadline_exceeded_from_clean_and_preserves_retry_after() {
        let clock = SteppingClock::new(1_000_000);
        let key = SubmissionKey::Client(
            ClientKey::new(b"k1".to_vec(), Timestamp(1_050_000)).unwrap(),
        );
        let mut sub = Submitting::new(key, clock.now(), Some(Duration::from_secs(10)), false);
        let cancel = CancellationToken::new();
        let err = sub
            .run(
                &clock,
                &cancel,
                |_, _| async {
                    SubmitReply::<()>::NotYet {
                        kind: Kind::Busy(BusyKind::Overloaded),
                        retry_after: Some(Duration::from_millis(80)),
                        reason: "window pending".into(),
                    }
                },
                |wait| {
                    clock.advance(wait);
                    async {}
                },
            )
            .await
            .unwrap_err();
        assert_eq!(
            err.typed_kind(),
            &Kind::Interrupted(InterruptedKind::DeadlineExceeded)
        );
        assert_eq!(err.effect(), OutcomeEffect::NotApplied);
        assert_eq!(err.retry_after(), Some(Duration::from_millis(80)));
    }

    #[tokio::test]
    async fn submitting_ends_completion_unknown_when_in_doubt_at_budget_lapse() {
        let clock = SteppingClock::new(1_000_000);
        let key = SubmissionKey::Session {
            nonce: [7u8; 16],
            not_after: Timestamp(1_020_000),
        };
        let mut sub = Submitting::new(key, clock.now(), None, false);
        let cancel = CancellationToken::new();
        let err = sub
            .run(
                &clock,
                &cancel,
                |_, _| async {
                    clock.advance(Duration::from_millis(25));
                    SubmitReply::<()>::InDoubt(Anomaly::from_code(
                        COMMIT_COMPLETION_UNKNOWN,
                        "link lost",
                    ))
                },
                |_| async {},
            )
            .await
            .unwrap_err();
        assert_eq!(
            err.typed_kind(),
            &Kind::Interrupted(InterruptedKind::CompletionUnknown)
        );
        assert_eq!(err.effect(), OutcomeEffect::MayHaveApplied);
    }

    #[tokio::test]
    async fn submitting_returns_to_clean_on_non_deciding_reply_after_in_doubt() {
        let clock = SteppingClock::new(0);
        let key = SubmissionKey::Session {
            nonce: [9u8; 16],
            not_after: Timestamp(1_000_000),
        };
        let mut sub = Submitting::new(key, clock.now(), None, false);
        let cancel = CancellationToken::new();
        let mut step = 0u8;
        let err = sub
            .run(
                &clock,
                &cancel,
                |_, _| {
                    step += 1;
                    async move {
                        if step == 1 {
                            SubmitReply::<()>::InDoubt(Anomaly::from_code(
                                COMMIT_COMPLETION_UNKNOWN,
                                "transient drop",
                            ))
                        } else {
                            // Proves nothing is in flight; next wait crosses budget -> DeadlineExceeded, not CompletionUnknown.
                            SubmitReply::<()>::NotYet {
                                kind: Kind::Busy(BusyKind::Overloaded),
                                retry_after: Some(Duration::from_secs(5)),
                                reason: "overloaded".into(),
                            }
                        }
                    }
                },
                |wait| {
                    clock.advance(wait);
                    async {}
                },
            )
            .await
            .unwrap_err();
        assert_eq!(sub.standing(), Standing::Clean);
        assert_eq!(
            err.typed_kind(),
            &Kind::Interrupted(InterruptedKind::DeadlineExceeded)
        );
        assert_eq!(err.effect(), OutcomeEffect::NotApplied);
    }

    #[tokio::test]
    async fn submitting_returns_cancelled_when_cancelled_before_send() {
        let clock = SteppingClock::new(0);
        let key = SubmissionKey::Session {
            nonce: [1u8; 16],
            not_after: Timestamp(1_000_000),
        };
        let mut sub = Submitting::new(key, clock.now(), None, false);
        let cancel = CancellationToken::new();
        cancel.cancel();
        let err = sub
            .run(&clock, &cancel, |_, _| async { SubmitReply::Decided(()) }, |_| async {})
            .await
            .unwrap_err();
        assert_eq!(
            err.typed_kind(),
            &Kind::Interrupted(InterruptedKind::Cancelled)
        );
        assert_eq!(err.effect(), OutcomeEffect::NotApplied);
    }
}
