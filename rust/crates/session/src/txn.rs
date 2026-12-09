//! Typed session settings, client retry keys, and the call-local [`Submitting`] write-resubmission
//! transient (Pass N §3.1, N-1..N-6).
//!
//! - The session's transaction value is [`crate::session::TxnState`]; its characteristics codes are here.
//! - [`TxnCharacteristics`] carries `ClientKey { nonce, not_after }` on the read-write arm alone;
//!   changing characteristics after the first statement or switching a keyed transaction to
//!   `READ ONLY` is refused with `IncorrectKind::TransactionCharacteristicsFixed` (`25001`).
//! - [`SessionSettings`] holds typed settings with no reserved GUC names and never carries a
//!   capability chain or retry key.
//! - [`Submitting`] is a call-local passive transient owned by the commit call that resubmits
//!   under one stable [`SubmissionKey`] within `min(statement_deadline, not_after)` and ends in
//!   `Interrupted::{Cancelled, DeadlineExceeded, CompletionUnknown}`, the last non-deciding reply's
//!   `retry_after` kept as a diagnostic.

use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use rtdb_effects::{Monotonic, WallClock};
use rtdb_value::{
    error::{
        Anomaly, Code, ConflictKind, IncorrectKind, InterruptedKind, Kind, Result,
    },
    instant_text::Instant,
    timestamp::Timestamp,
};
use sha2::{Digest, Sha256};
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

/// The resubmission window of a keyless write's minted key when its session sets no statement timeout.
pub const MINTED_KEY_WINDOW: Duration = Duration::from_secs(60);

/// The longest pause between two sends of one submission.
const MAX_BACKOFF: Duration = Duration::from_millis(500);

/// The key of one submission (Pass E's `RetryKey`): the transaction's client key, or a key the session mints at
/// commit for a keyless write, which lives only in that commit call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SubmissionKey {
    Client(ClientKey),
    Session { nonce: [u8; 16], not_after: Timestamp },
}

impl SubmissionKey {
    /// The key a write commits under: its transaction's client key, or, without one, a random 128-bit `Session` key
    /// minted at commit start `now` whose `not_after` is `now` plus the resubmission budget (the statement timeout, or
    /// [`MINTED_KEY_WINDOW`] without one), under the writer's cap.
    pub fn for_commit(client: Option<ClientKey>, now: Timestamp, statement_timeout: Option<Duration>) -> Self {
        match client {
            Some(key) => Self::Client(key),
            None => {
                let window = statement_timeout.filter(|timeout| !timeout.is_zero()).unwrap_or(MINTED_KEY_WINDOW)
                    .min(rtdb_tx::ledger::DEFAULT_MAX_RETRY_WINDOW);
                let micros = i64::try_from(window.as_micros()).unwrap_or(i64::MAX);
                Self::Session { nonce: uuid::Uuid::new_v4().into_bytes(), not_after: Timestamp(now.0.saturating_add(micros)) }
            }
        }
    }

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

    /// Whether the writer may already hold a decision under this key from an earlier commit call: only a client key
    /// outlives one call.
    pub fn resumable(&self) -> bool {
        matches!(self, Self::Client(_))
    }

    /// The bytes the writer's ledger keys this submission by, scoped to the submitting principal's `user` and to the
    /// key's kind, so a client nonce never names a minted key.
    pub fn wire_key(&self, user: Option<&str>) -> Vec<u8> {
        let mut hash = Sha256::new();
        hash.update(b"rtdb.session/retry-key/v2\0");
        hash.update([match self { Self::Client(_) => 0u8, Self::Session { .. } => 1u8 }]);
        for part in [user.unwrap_or_default().as_bytes(), self.nonce_bytes()] {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part);
        }
        hash.finalize().to_vec()
    }
}

/// Whether a send's fate is currently unknown (`InDoubt`) or proved not in flight (`Clean`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Clean,
    InDoubt,
}

/// Call-local passive transient owned by the commit call on the frontend's task (Pass N §3.1, N-6).
///
/// Its owner sends one request at a time under the one [`SubmissionKey`]: [`Self::admit`] before each send,
/// [`Self::send`] around it, and [`Self::not_decided`] or [`Self::in_doubt`] after a reply that decided nothing. Every
/// wait stays within `budget_end = min(statement deadline, not_after)`; no task, timer or queue outlives the call, and
/// the key never reaches `TxnState`, the image or a reply. The loop ends undecided in one `Interrupted` leaf:
/// `Cancelled` or `DeadlineExceeded` from `Clean`, `CompletionUnknown` with a send outstanding.
pub struct Submitting {
    key: SubmissionKey,
    budget_end: Timestamp,
    standing: Standing,
    backoff: Duration,
    last_non_deciding: Option<(Kind, Option<Duration>)>,
}

impl Submitting {
    /// A submission starting at `now`, with budget `min(now + statement_timeout, not_after)`.
    pub fn new(key: SubmissionKey, now: Timestamp, statement_timeout: Option<Duration>) -> Self {
        let not_after = key.not_after();
        let budget_end = match statement_timeout.filter(|timeout| !timeout.is_zero()) {
            Some(timeout) => {
                let micros = i64::try_from(timeout.as_micros()).unwrap_or(i64::MAX);
                Timestamp(now.0.saturating_add(micros).min(not_after.0))
            }
            None => not_after,
        };
        Self { key, budget_end, standing: Standing::Clean, backoff: Duration::from_millis(10), last_non_deciding: None }
    }

    pub fn key(&self) -> &SubmissionKey {
        &self.key
    }

    pub fn not_after(&self) -> Timestamp {
        self.key.not_after()
    }

    pub fn budget_end(&self) -> Timestamp {
        self.budget_end
    }

    pub fn standing(&self) -> Standing {
        self.standing
    }

    /// Admits the next send: refused once the call is cancelled or its budget has lapsed.
    pub fn admit(&self, wall: &dyn WallClock, cancellation: &CancellationToken) -> Result<()> {
        if cancellation.is_cancelled() {
            return Err(self.finish_cancelled());
        }
        if Timestamp(wall.now().as_micros()) >= self.budget_end {
            return Err(self.finish_budget_lapsed());
        }
        Ok(())
    }

    /// Awaits one send; a cancellation while it is outstanding leaves its fate unknown.
    pub async fn send<T>(&mut self, cancellation: &CancellationToken, send: impl Future<Output = T>) -> Result<T> {
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => {
                self.standing = Standing::InDoubt;
                Err(self.finish_cancelled())
            }
            reply = send => Ok(reply),
        }
    }

    /// A claim conflict on an unread transaction: a non-deciding reply under the key, so nothing is in flight.
    pub fn claim_conflict(&mut self) {
        self.standing = Standing::Clean;
    }

    /// A reply that decided nothing under the key, issued after the writer's ledger lookup (overload, lost seat, window
    /// pending): nothing is in flight. Waits before the next send, or ends when that wait would cross the budget.
    pub async fn not_decided(
        &mut self, reply: &Anomaly, wall: &dyn WallClock, monotonic: &dyn Monotonic, cancellation: &CancellationToken,
    ) -> Result<()> {
        self.standing = Standing::Clean;
        self.pause(reply, wall, monotonic, cancellation).await
    }

    /// A send whose fate is unknown (a lost writer link): the next send carries the same key, so the writer answers it
    /// from whatever it decided. Waits before it, or ends `CompletionUnknown` when that wait would cross the budget.
    pub async fn in_doubt(
        &mut self, reply: &Anomaly, wall: &dyn WallClock, monotonic: &dyn Monotonic, cancellation: &CancellationToken,
    ) -> Result<()> {
        self.standing = Standing::InDoubt;
        self.pause(reply, wall, monotonic, cancellation).await
    }

    /// Waits the backoff, floored by the reply's diagnosed `retry_after`; a wait that would cross the budget is not
    /// started (Pass N §3.1, Pass E:121).
    async fn pause(
        &mut self, reply: &Anomaly, wall: &dyn WallClock, monotonic: &dyn Monotonic, cancellation: &CancellationToken,
    ) -> Result<()> {
        self.last_non_deciding = Some((reply.kind.clone(), reply.retry_after()));
        let wait = reply.retry_after().map_or(self.backoff, |floor| self.backoff.max(floor));
        let remaining = self.budget_end.0.saturating_sub(wall.now().as_micros());
        if remaining <= 0 || wait >= Duration::from_micros(remaining as u64) {
            return Err(self.finish_budget_lapsed());
        }
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(self.finish_cancelled()),
            _ = monotonic.sleep(wait) => {}
        }
        self.backoff = self.backoff.saturating_mul(2).min(MAX_BACKOFF);
        Ok(())
    }

    fn finish_cancelled(&self) -> Anomaly {
        match self.standing {
            Standing::Clean => Anomaly::from_code(
                COMMIT_CANCELLED,
                "Statement cancelled before the write was sent; not applied",
            ),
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
                );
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
        let mut error = Anomaly::from_code(COMMIT_COMPLETION_UNKNOWN, message);
        if let Some((_, Some(retry_after))) = &self.last_non_deciding {
            error = error.with_retry_after(*retry_after);
        }
        error
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering};

    use rtdb_effects::{Pause, Tick, WallTime};
    use rtdb_value::error::{BusyKind, OutcomeEffect, Overload};

    use super::*;

    /// A wall clock whose sleeps advance it, so a submission's waits run instantly against its budget.
    struct SteppingClock(AtomicI64);
    impl SteppingClock {
        fn new(start: i64) -> Self {
            Self(AtomicI64::new(start))
        }
        fn advance(&self, delta: Duration) {
            self.0.fetch_add(delta.as_micros() as i64, Ordering::SeqCst);
        }
    }
    impl WallClock for SteppingClock {
        fn now(&self) -> WallTime {
            WallTime::from_micros(self.0.load(Ordering::SeqCst))
        }
    }
    impl Monotonic for SteppingClock {
        fn now(&self) -> Tick { Tick::from_tokio(tokio::time::Instant::now()) }
        fn sleep_until(&self, _: Tick) -> Pause<'_> { Box::pin(async {}) }
        fn yield_now(&self) -> Pause<'_> { Box::pin(async {}) }
        fn cooperate(&self) -> Pause<'_> { Box::pin(async {}) }
        fn sleep(&self, duration: Duration) -> Pause<'_> {
            self.advance(duration);
            Box::pin(async {})
        }
    }

    fn overloaded(retry_after: Duration) -> Anomaly {
        Anomaly::from_code(Code::new("rtdb.test/overloaded", Kind::Busy(BusyKind::Overloaded(Overload::Connections))), "overloaded")
            .with_retry_after(retry_after)
    }

    fn link_lost() -> Anomaly {
        Anomaly::from_code(COMMIT_COMPLETION_UNKNOWN, "link lost")
    }

    #[test]
    fn a_client_key_is_kept_and_a_keyless_commit_mints_a_session_key_within_its_budget() {
        let client = ClientKey::new(b"order-7".to_vec(), Timestamp(9_000_000)).unwrap();
        assert_eq!(SubmissionKey::for_commit(Some(client.clone()), Timestamp(1), None), SubmissionKey::Client(client));
        let minted = SubmissionKey::for_commit(None, Timestamp(1_000_000), Some(Duration::from_secs(5)));
        assert!(matches!(minted, SubmissionKey::Session { not_after: Timestamp(6_000_000), .. }));
        assert!(!minted.resumable());
        let unbounded = SubmissionKey::for_commit(None, Timestamp(0), None);
        assert_eq!(unbounded.not_after(), Timestamp(MINTED_KEY_WINDOW.as_micros() as i64));
        assert_ne!(SubmissionKey::for_commit(None, Timestamp(0), None).nonce_bytes(), unbounded.nonce_bytes());
    }

    #[test]
    fn a_wire_key_is_stable_per_principal_nonce_and_kind() {
        let key = |nonce: &[u8]| SubmissionKey::Client(ClientKey::new(nonce.to_vec(), Timestamp(9)).unwrap());
        assert_eq!(key(b"order-7").wire_key(Some("alice")), key(b"order-7").wire_key(Some("alice")));
        assert_ne!(key(b"order-7").wire_key(Some("alice")), key(b"order-7").wire_key(Some("bob")));
        assert_ne!(key(b"order-7").wire_key(Some("alice")), key(b"order-8").wire_key(Some("alice")));
        let nonce = [7u8; 16];
        let session = SubmissionKey::Session { nonce, not_after: Timestamp(9) };
        assert_ne!(session.wire_key(Some("alice")), key(&nonce).wire_key(Some("alice")));
        assert_eq!(session.wire_key(None).len(), 32);
    }

    #[test]
    fn the_budget_is_the_earlier_of_the_statement_deadline_and_not_after() {
        let key = SubmissionKey::Session { nonce: [1; 16], not_after: Timestamp(5_000_000) };
        assert_eq!(Submitting::new(key.clone(), Timestamp(1_000_000), Some(Duration::from_secs(1))).budget_end(), Timestamp(2_000_000));
        assert_eq!(Submitting::new(key.clone(), Timestamp(1_000_000), Some(Duration::from_secs(10))).budget_end(), Timestamp(5_000_000));
        assert_eq!(Submitting::new(key, Timestamp(1_000_000), None).budget_end(), Timestamp(5_000_000));
    }

    #[tokio::test]
    async fn submitting_ends_deadline_exceeded_from_clean_and_preserves_retry_after() {
        let clock = SteppingClock::new(1_000_000);
        let key = SubmissionKey::Client(ClientKey::new(b"k1".to_vec(), Timestamp(1_050_000)).unwrap());
        let mut sub = Submitting::new(key, Timestamp(1_000_000), Some(Duration::from_secs(10)));
        let cancel = CancellationToken::new();
        let ended = loop {
            if let Err(error) = sub.admit(&clock, &cancel) { break error; }
            if let Err(error) = sub.not_decided(&overloaded(Duration::from_millis(80)), &clock, &clock, &cancel).await { break error; }
        };
        assert_eq!(ended.kind, Kind::Interrupted(InterruptedKind::DeadlineExceeded));
        assert_eq!(ended.effect(), OutcomeEffect::NotApplied);
        assert_eq!(ended.retry_after(), Some(Duration::from_millis(80)));
    }

    #[tokio::test]
    async fn submitting_ends_completion_unknown_when_in_doubt_at_budget_lapse() {
        let clock = SteppingClock::new(1_000_000);
        let key = SubmissionKey::Session { nonce: [7u8; 16], not_after: Timestamp(1_020_000) };
        let mut sub = Submitting::new(key, Timestamp(1_000_000), None);
        let cancel = CancellationToken::new();
        let ended = loop {
            if let Err(error) = sub.admit(&clock, &cancel) { break error; }
            clock.advance(Duration::from_millis(25));
            if let Err(error) = sub.in_doubt(&link_lost(), &clock, &clock, &cancel).await { break error; }
        };
        assert_eq!(ended.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
        assert_eq!(ended.effect(), OutcomeEffect::MayHaveApplied);
    }

    #[tokio::test]
    async fn submitting_returns_to_clean_on_non_deciding_reply_after_in_doubt() {
        let clock = SteppingClock::new(0);
        let key = SubmissionKey::Session { nonce: [9u8; 16], not_after: Timestamp(1_000_000) };
        let mut sub = Submitting::new(key, Timestamp(0), None);
        let cancel = CancellationToken::new();
        sub.in_doubt(&link_lost(), &clock, &clock, &cancel).await.unwrap();
        assert_eq!(sub.standing(), Standing::InDoubt);
        let ended = sub.not_decided(&overloaded(Duration::from_secs(5)), &clock, &clock, &cancel).await.unwrap_err();
        assert_eq!(sub.standing(), Standing::Clean);
        assert_eq!(ended.kind, Kind::Interrupted(InterruptedKind::DeadlineExceeded));
        assert_eq!(ended.effect(), OutcomeEffect::NotApplied);
    }

    #[tokio::test]
    async fn submitting_returns_cancelled_when_cancelled_before_send() {
        let clock = SteppingClock::new(0);
        let key = SubmissionKey::Session { nonce: [1u8; 16], not_after: Timestamp(1_000_000) };
        let sub = Submitting::new(key, Timestamp(0), None);
        let cancel = CancellationToken::new();
        cancel.cancel();
        let ended = sub.admit(&clock, &cancel).unwrap_err();
        assert_eq!(ended.kind, Kind::Interrupted(InterruptedKind::Cancelled));
        assert_eq!(ended.effect(), OutcomeEffect::NotApplied);
    }

    #[tokio::test]
    async fn a_cancel_while_a_send_is_outstanding_is_completion_unknown() {
        let key = SubmissionKey::Session { nonce: [2u8; 16], not_after: Timestamp(1_000_000) };
        let mut sub = Submitting::new(key, Timestamp(0), None);
        let cancel = CancellationToken::new();
        let outstanding = async {
            cancel.cancel();
            std::future::pending::<()>().await
        };
        let ended = sub.send(&cancel, outstanding).await.unwrap_err();
        assert_eq!(ended.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
        assert_eq!(sub.standing(), Standing::InDoubt);
    }
}
