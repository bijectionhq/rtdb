use std::{collections::BTreeMap, future::Future};
use std::sync::Arc;
use std::time::Duration;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::AccessMode;
use rtdb_value::{coord::Cut, cut_selection::FloorHeld};
use rtdb_value::instant_text::Instant;
use rtdb_tx::{scheduled_operation::ScheduledWrite, values::{SqlArguments, SqlBinding, TxOp}};
use rtdb_tx::transaction_api::submission::{SubmitOptions, UserMetadata};
use rtdb_tx::transaction_result::{SubmittedTx, TransactionResult};
use rtdb_value::{error::{AfterApply, Anomaly, ConflictKind, Kind, OutcomeEffect, Result, WriteEnd}, position::{TimeBasis, TransactionKey}, timestamp::Timestamp, value::Value};
use rtdb_value::error::Key;
use crate::statement::SessionWrites;
use crate::txn::{CHARACTERISTICS_FIXED, ClientKey, KEYED_READ_ONLY, LATE_KEY, Lone, unasked_step::{Found, ends_as_rollback, stays_open, unasked}, access_step::{Opens, has_access, lone_opens, read_begins, opens, takes_writes}, basis::{Asks, Confirm, Declares, Heard, ReadAt, Rows, Shape, Stage, Stands, Zone, confirm, hears, moves_zone, opens_confirmed, read_at, rows, shape, stage}};
use crate::portable::{ReadFloor, SessionImage};
use crate::settings::{is_identity, HeldSettings, SessionClock, SessionSettings, SessionSettingsHandle, ToldSettings};
use crate::statement_time::StatementTime;
use crate::sql_preparation::{SqlPreparation, SqlPreparationImage, SqlPreparedBody};
use rtdb_database::{read_progress::InflightBasis, read_selector::ReadSelector};
use rtdb_query::{HeldJudgement, QueryAdmission};
use crate::{QueryCapture, capture::{HeldTransactionRead, HeldWatch}, node_runtime::Database, connection::{CommitKey, OpenWrite, SessionPlacement, WriteReadMode, may_draw}, session::{AccessSettings, AutonomousTxOptions, CommitMode, CommitResult, OptionUpdate, TransactionSettings, TransactionStatus}};
use tokio_util::sync::CancellationToken;
use crate::portable::floor_step::lets_go;
use end_step::{Ended, Heard as Reply, last_decision, stand_after};

mod applied;
mod end_step;
mod phase;

use applied::head_covers;
use phase::ReadPin;
pub use crate::txn::basis::FailedBy;
pub use phase::{FailedTxn, ReadTxn, TxnState, WriteTxn};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryBasis<C> {
    pub snapshot: TimeBasis,
    pub capture: Option<C>,
    pub resume_token: Option<String>,
    pub await_floor: Option<rtdb_value::coord::Cut>,
    pub snapshot_time: Option<Timestamp>,
    pub current_time: Instant,
    pub timezone: String,
    /// The search path of the session when the statement began.
    pub search_path: Vec<String>,
}

impl<C> QueryBasis<C> {
    /// What a statement reads under: its observed clock, time zone and search path, `SNAPSHOT_TIME` cap and
    /// admitted scope, for the account of `principal`, which it was admitted for.
    pub fn read_settings<V>(&self, principal: &rtdb_auth::Principal, reader_scope: V, delivery_guard: Arc<dyn rtdb_query::QueryDeliveryGuard>) -> rtdb_query::ReadSettings<V> {
        rtdb_query::ReadSettings {
            system_time_cap: self.snapshot_time,
            ..rtdb_query::ReadSettings::at(self.current_time, self.timezone.clone(), rtdb_query::Asker::new(principal.user_id(), &self.search_path), reader_scope, rtdb_query::DeliveryGuard::Judged(delivery_guard))
        }
    }

    pub fn require_applied(&self, database: &str, applied: Option<TransactionKey>) -> Result<()> {
        let requested = self.snapshot.databases.get(database).and_then(|partitions| partitions.first()).copied().flatten();
        if let Some(requested) = requested.filter(|requested| !head_covers(applied, *requested)) {
            return Err(unindexed_tx(requested, applied));
        }
        Ok(())
    }
}


#[derive(Clone, Debug, Default)]
struct ReadOptions {
    snapshot_token: Option<RetainedText>,
    snapshot_time: Option<Timestamp>,
    clock_time: Option<Instant>,
    await_floor: Option<Arc<HeldReadFloor>>,
}

#[derive(Clone, Debug, Default)]
struct WriteOptions {
    system_time: Option<Timestamp>,
    user_metadata: Option<UserMetadata>,
    asynchronous: bool,
}

#[derive(Clone, Debug)]
struct RetainedText { value: Arc<String>, _reservation: Arc<MemoryReservation> }
impl RetainedText {
    fn new(value: String, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = memory.reserve(value.capacity().checked_add(128).ok_or_else(allocation_overflow)?)?;
        Ok(Self { value: Arc::new(value), _reservation: reservation })
    }
}
impl std::ops::Deref for RetainedText { type Target = str; fn deref(&self) -> &str { &self.value } }

#[derive(Debug)]
struct HeldReadFloor {
    value: ReadFloor,
    _reservation: Arc<MemoryReservation>,
}

impl HeldReadFloor {
    fn charge(value: ReadFloor, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::reserve(value, 0, memory).map(Arc::new)
    }

    fn reserve(value: ReadFloor, additional: usize, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let entry_bytes = std::mem::size_of::<([u8; 16], rtdb_value::coord::Version)>() + 64;
        let bytes = value.len().checked_add(additional)
            .and_then(|entries| entries.checked_mul(entry_bytes))
            .and_then(|bytes| bytes.checked_add(128)).ok_or_else(allocation_overflow)?;
        Ok(Self { value, _reservation: memory.reserve(bytes)? })
    }
}

impl SessionSettingsHandle {
    /// Whether `session`'s settings are still the ones this handle was taken from.
    pub fn matches(&self, session: &SessionState) -> bool {
        self.0.upgrade().is_some_and(|settings| Arc::ptr_eq(&settings, &session.settings))
    }
}

const IMAGE_REQUIRES_IDLE: rtdb_value::error::Code = rtdb_value::error::Code::new(
    "rtdb.session/image-requires-idle",
    rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::TransactionCharacteristicsFixed),
);
struct BufferedOperation<O> { operation: O, _reservation: Arc<MemoryReservation> }
struct DmlBuffer<O> { operations: Vec<BufferedOperation<O>> }
type WriteBuffer = DmlBuffer<SessionWrites<TxOp>>;
impl<O> Default for DmlBuffer<O> {
    fn default() -> Self { Self { operations: Vec::new() } }
}
impl<O: ScheduledWrite> DmlBuffer<O> {
    fn append(&mut self, operation: O, memory: &Arc<MemoryBudget>) -> Result<()> {
        let bytes = operation.operation().retained_bytes(allocation_overflow)?
            .checked_add(std::mem::size_of::<BufferedOperation<O>>() * 2 + 128).ok_or_else(allocation_overflow)?;
        let reservation = memory.reserve(bytes)?;
        let operation = match self.operations.last_mut() {
            Some(entry) => entry.operation.append_sql(operation)?,
            None => Some(operation),
        };
        if let Some(operation) = operation {
            self.operations.push(BufferedOperation { operation, _reservation: reservation });
        }
        Ok(())
    }
    fn is_empty(&self) -> bool { self.operations.is_empty() }
}

/// What an open transaction holds of the settings of its session. A `SET` inside the transaction replaces the settings of
/// the session, and every end of the transaction but its commit puts back the ones it began with.
#[derive(Clone)]
struct Scope {
    before: Arc<HeldSettings>,
    /// The access that the transaction has. Every way to open one gives it, and every write and the commit ask it.
    access: Opens,
    /// The transaction's own `TIME ZONE` characteristic, which its commit does not keep.
    timezone: Option<RetainedText>,
    /// Whether the client gave the transaction a retry key under which an earlier one may have been applied. A failure does not
    /// make it forgotten, and only a lookup closes it.
    key_open: bool,
}

impl WriteTxn {
    /// The client retry key the transaction was declared with.
    pub fn key(&self) -> Option<&ClientKey> { self.key.as_ref() }
}

impl TxnState {
    fn writing(scope: Scope) -> Self {
        Self::Writing(WriteTxn { key: None, buffer: DmlBuffer::default(), options: WriteOptions::default(), open: None, scope })
    }
    /// A transaction that begins with the access that its scope says.
    fn opened(scope: Scope) -> Self {
        match scope.access {
            Opens::ReadOnly => Self::reading(ReadPin::Declared(ReadOptions::default()), scope),
            Opens::ReadWrite => Self::writing(scope),
            Opens::Undeclared => Self::reading(ReadPin::Undeclared, scope),
        }
    }
    fn reading(pin: ReadPin, scope: Scope) -> Self { Self::Reading(ReadTxn { pin, scope }) }
    fn scope_mut(&mut self) -> Option<&mut Scope> {
        match self {
            Self::Idle => None,
            Self::Reading(ReadTxn { scope, .. }) | Self::Writing(WriteTxn { scope, .. }) | Self::Failed(FailedTxn { scope, .. }) => Some(scope),
        }
    }
    /// Puts an open transaction in the zone of its session.
    fn follow_session_zone(&mut self) {
        if let Some(scope) = self.scope_mut() { scope.timezone = None; }
    }
}

struct RetainedBasis {
    basis: QueryBasis<QueryCapture<Database>>,
    /// The captured read, judged while the transaction keeps it; a basis that captured none holds no rows.
    held: Option<Arc<HeldTransactionRead<Database>>>,
    _reservation: Arc<MemoryReservation>,
}
impl RetainedBasis {
    /// `judgement` began before `basis` was captured.
    fn copy(basis: &QueryBasis<QueryCapture<Database>>, judgement: HeldJudgement, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let mut bytes = basis.timezone.capacity().checked_add(256)
            .and_then(|bytes| bytes.checked_add(basis.resume_token.as_ref().map_or(0, String::capacity)))
            .and_then(|bytes| basis.search_path.iter().try_fold(bytes, |bytes, schema| bytes.checked_add(schema.capacity())?.checked_add(std::mem::size_of::<String>())))
            .ok_or_else(allocation_overflow)?;
        for (name, values) in &basis.snapshot.databases {
            bytes = bytes.checked_add(name.capacity()).and_then(|bytes| bytes.checked_add(values.capacity().checked_mul(std::mem::size_of::<Option<rtdb_value::instant_text::Instant>>())?)).and_then(|bytes| bytes.checked_add(256)).ok_or_else(allocation_overflow)?;
        }
        let reservation = memory.reserve(bytes)?;
        let held = match &basis.capture {
            Some(QueryCapture::Log(log)) => Some(Arc::new(HeldTransactionRead::new(log.attachment.clone(), InflightBasis::of(&log.read), judgement))),
            // A write transaction's own capture is judged by the write that made it.
            Some(QueryCapture::Transaction(_)) | None => None,
        };
        Ok(Self { basis: basis.clone(), held, _reservation: reservation })
    }
}

fn read_only() -> Anomaly { Anomaly::from_code(crate::errors::READ_ONLY_TX, "Cannot write in a read-only transaction") }

/// Refuses what a transaction of this access would write.
fn require_access(scope: &Scope) -> Result<()> { if takes_writes(scope.access) { Ok(()) } else { Err(read_only()) } }

/// Refuses a statement whose session asks for more than the snapshot of its open transaction holds. The snapshot stays as
/// it is, so only a new transaction can answer, as after a serialization failure.
fn require_seen(basis: QueryBasis<QueryCapture<Database>>) -> Result<QueryBasis<QueryCapture<Database>>> {
    let (Some(capture), Some(floor)) = (&basis.capture, basis.await_floor) else { return Ok(basis) };
    match capture.floor_held(floor) {
        FloorHeld::Held => Ok(basis),
        FloorHeld::Undone(undone) => Err(undone),
        FloorHeld::HeadBehind | FloorHeld::AskedBefore => Err(Anomaly::from_code(
            crate::errors::SERIALIZATION_FAILURE,
            "The snapshot of this transaction is older than the await token of the session. Roll the transaction back and start it again",
        )),
    }
}

/// Whether `refusal` says that a restore undid `floor`. A refusal of a snapshot that the statement names carries no floor.
fn names_undone(refusal: &Anomaly, floor: Cut) -> bool {
    lets_go(refusal.is(&Kind::Conflict(ConflictKind::CutUndone)), refusal.context.get("floor").and_then(|value| value.as_u64()), floor.position())
}

/// A session's settings and transaction, owned by its [`super::Session`] and served by its [`SessionPlacement`].
///
/// Its settings are one [`SessionSettings`] value, replaced whole by every `SET`, `RESET` and `DISCARD ALL`.
/// Its read floor is carried beside them in its [`SessionImage`] and projected to text at the SQL boundary.
pub struct SessionState {
    pub(crate) service: Arc<SessionPlacement>,
    txn: TxnState,
    auto_commit: bool,
    settings: Arc<HeldSettings>,
    /// The settings from before the first statement of an implicit transaction ([`Self::begin_unit`]). A statement that
    /// only changes settings opens no transaction, so they stand here until one opens or the unit ends.
    unit: Option<Arc<HeldSettings>>,
    /// The settings the session opened with: what `RESET` and `DISCARD ALL` return to.
    initial: Arc<HeldSettings>,
    read_floor: Option<Arc<HeldReadFloor>>,
    sql_preparations: BTreeMap<String, Arc<SqlPreparation>>,
    last_submitted: Option<TransactionResult>,
    cancellation: CancellationToken,
    /// What the statements run under: a child of `cancellation`, which the time of a statement cancels when it runs out.
    work: CancellationToken,
    watch: HeldWatch,
}

impl SessionState {
    pub(crate) fn new(service: Arc<SessionPlacement>, database: impl Into<String>, timezone: &str, statement_timeout: Option<Duration>, parent: &CancellationToken) -> Result<Self> {
        let initial = SessionSettings::new(database, timezone, statement_timeout)?;
        service.check_open()?;
        let initial = HeldSettings::charge(initial, service.memory())?;
        let cancellation = parent.child_token();
        let watch = HeldWatch::new(service.monotonic(), cancellation.clone());
        Ok(Self { service, watch, txn: TxnState::Idle, auto_commit: true, settings: Arc::clone(&initial), unit: None, initial,
            read_floor: None, sql_preparations: BTreeMap::new(), last_submitted: None, work: cancellation.child_token(), cancellation })
    }
    /// The session's settings.
    pub fn settings(&self) -> &SessionSettings { &self.settings.settings }
    /// Weak identity of the current settings; stops matching once any setting is replaced.
    pub fn settings_handle(&self) -> SessionSettingsHandle { SessionSettingsHandle(Arc::downgrade(&self.settings)) }
    /// Replaces the settings whole, charging the new value before the old one is released; unchanged settings keep
    /// their identity.
    fn replace_settings(&mut self, next: SessionSettings) -> Result<()> {
        self.ensure_open()?;
        if next != self.settings.settings {
            let placement = if next.database() != self.database() {
                if self.txn.is_open() || self.unit.is_some() {
                    return Err(Anomaly::from_code(crate::errors::INVALID_TRANSACTION_OPTION,
                        "The session database can change only while its transaction is idle"));
                }
                Some(self.service.rebind(next.database())?)
            } else {
                None
            };
            let settings = HeldSettings::charge(next, self.service.memory())?;
            if let Some(placement) = placement { self.service = placement; }
            self.settings = settings;
        }
        Ok(())
    }
    /// What the open transaction holds of the settings and its access, or what one that begins now takes.
    fn scope(&self) -> Scope {
        let open = self.txn.scope();
        let access = has_access(open.map(|scope| scope.access), self.clock().is_fixed(), self.set_read_only());
        match open {
            Some(scope) => Scope { access, ..scope.clone() },
            None => Scope { before: Arc::clone(self.unit.as_ref().unwrap_or(&self.settings)), timezone: None, access, key_open: false },
        }
    }
    /// Starts an implicit transaction with the statement that runs next, unless one or an explicit one is under way. Until
    /// [`Self::end_unit`] or a commit, a failure and a rollback also put back what its statements set before the
    /// transaction itself opened.
    pub fn begin_unit(&mut self) {
        if !self.txn.is_open() { self.unit.get_or_insert_with(|| Arc::clone(&self.settings)); }
    }
    /// Ends the implicit transaction and keeps what stands. One that is still open keeps its own way back.
    pub fn end_unit(&mut self) { self.unit = None; }
    /// Ends the open transaction without its commit, and puts back the settings of before it. The await floor stays: it
    /// only asks later reads to be as new as something that was committed.
    /// It raises no error of its own, so after a failed commit the caller tells the error of that commit. A cancelled
    /// session refuses [`Self::rollback_tx`], and that refusal says nothing about a write that may be held.
    pub fn abandon(&mut self) {
        self.settings = stand_after(self.scope().before, Arc::clone(&self.settings), Ended::RolledBack);
        self.end_unit();
        self.txn = TxnState::Idle;
    }
    /// The settings of now, as a front end tells them to its client.
    pub fn told(&self) -> ToldSettings { ToldSettings(Arc::clone(&self.settings)) }
    /// Sets what a transaction of the same client set, which ran in another native session, from `since` to `now`, and has
    /// committed.
    pub fn take_changes(&mut self, since: &ToldSettings, now: &ToldSettings) -> Result<()> {
        let next = self.settings().clone().with_changes(&since.0.settings, &now.0.settings);
        self.replace_settings(next)
    }
    /// The settings that differ from those the client was `told`.
    pub fn untold(&self, told: &ToldSettings) -> Vec<(String, String)> {
        if Arc::ptr_eq(&told.0, &self.settings) { return Vec::new(); }
        self.settings().changed_from(&told.0.settings)
    }
    fn ensure_open(&self) -> Result<()> {
        if self.cancellation.is_cancelled() { return Err(Anomaly::from_code(crate::errors::CONNECTION_CANCELLED, "Connection was cancelled")); }
        self.service.check_open()
    }
    /// Refreshes shared credentials on the caller's task before a protocol command.
    pub async fn revalidate(&self) -> Result<()> {
        self.ensure_open()?;
        self.cancellation.run_until_cancelled(self.service.revalidate()).await
            .ok_or_else(|| Anomaly::from_code(crate::errors::CONNECTION_CANCELLED, "Connection was cancelled"))?
    }
    /// The session's transaction.
    pub fn txn(&self) -> &TxnState { &self.txn }
    fn require_usable_transaction(&self) -> Result<()> {
        self.ensure_open()?;
        self.require_accepted(Asks::Work)
    }
    /// Refuses what a failed transaction does not accept.
    pub(crate) fn require_accepted(&self, asks: Asks) -> Result<()> {
        match hears(self.txn.failed_by(), asks) {
            Heard::Accepted => Ok(()),
            Heard::Overtaken => Err(crate::restart::superseded().with_key(self.key_unasked())),
            Heard::Failed => Err(Anomaly::from_code(crate::errors::TX_FAILED, "current transaction is aborted, commands ignored until ROLLBACK is received")
                .with_key(self.key_unasked())),
        }
    }
    /// Whether the end of the open transaction is answered as a mere rollback: it has failed and its client was told. Under a
    /// client key it is an error that leaves open whether an earlier transaction of that key was applied.
    pub fn failure_is_told(&self) -> bool {
        ends_as_rollback(self.txn.failed_by() == Some(FailedBy::Statement), self.key_open())
    }
    fn key_open(&self) -> bool { self.txn.scope().is_some_and(|scope| scope.key_open) }
    /// What is known of the key of the open transaction, whose commit was not sent.
    fn key_unasked(&self) -> Key { unasked(self.key_open()) }
    pub fn database(&self) -> &str { self.settings().database() }
    pub fn set_database(&mut self, database: impl rtdb_value::error::Wording) -> Result<()> {
        let next = self.settings().clone().with_database(database);
        self.replace_settings(next)
    }
    /// The name the session's statements are observed under: its application name, `XTDB` when it set none.
    pub fn application_name(&self) -> &str { self.settings().application_name().unwrap_or("XTDB") }
    pub fn set_application_name(&mut self, name: impl rtdb_value::error::Wording) -> Result<()> {
        let next = self.settings().clone().with_application_name(Some(name.worded()));
        self.replace_settings(next)
    }
    pub fn user(&self) -> Option<&str> { self.service.user() }
    /// Whom a statement that begins now runs for, and where it looks its names up.
    pub(crate) fn asker(&self) -> rtdb_lang::Asker { rtdb_lang::Asker::new(self.user(), self.settings().search_path()) }
    /// Whether a setting asks for the rights that the session has.
    fn names_own_user(&self, name: &str, value: &str) -> bool { is_identity(name) && self.user() == Some(value) }
    pub fn auto_commit(&self) -> bool { self.auto_commit }
    pub fn effective_timezone(&self) -> &str { self.txn.scope().and_then(|scope| scope.timezone.as_ref()).map_or(self.settings().timezone(), |timezone| timezone) }
    pub fn session_timezone(&self) -> &str { self.settings().timezone() }
    pub fn effective_read_floor(&self) -> Option<&ReadFloor> {
        self.txn.await_floor().or(self.read_floor.as_ref()).map(|floor| &floor.value)
    }
    pub fn effective_await_token(&self) -> Result<Option<String>> {
        self.service.require_progress_authority()?;
        self.effective_read_floor().map_or(Ok(None), |floor| self.service.encode_await_token(floor))
    }
    /// The floor that another session of the same client starts from.
    pub async fn handed_read_floor(&mut self) -> Result<Option<ReadFloor>> {
        let Some(floor) = self.effective_read_floor().cloned() else { return Ok(None) };
        let kept = self.service.check_floor_kept(&floor, &self.work).await;
        self.told_undone_floor(kept)?;
        Ok(Some(floor))
    }
    /// Admits a query of the session at `basis`, against `database` or else the session's own.
    pub(crate) async fn query_admission(
        &mut self, database: Option<&str>, basis: &QueryBasis<QueryCapture<Database>>, selector: Option<ReadSelector>,
        cancellation: &CancellationToken,
    ) -> Result<QueryAdmission> {
        let database = database.unwrap_or_else(|| self.database());
        let admission = self.service.query_admission_at_cut(database, basis, selector, self.application_name(), cancellation).await;
        self.told_undone_floor(admission)
    }
    /// Lets go of the session's floor in its database once `read` was refused because a restore undid it. The client is told
    /// of the restore once, and its next read sees the restored history.
    fn told_undone_floor<T>(&mut self, read: Result<T>) -> Result<T> {
        let Err(refusal) = &read else { return read };
        let Some(held) = &self.read_floor else { return read };
        // A floor that cannot be placed stays: the client then hears of the restore again, and loses no floor by it.
        let Ok(Some(floor)) = self.service.placed_floor(&held.value) else { return read };
        if !names_undone(refusal, floor) { return read; }
        let mut kept = held.value.clone();
        kept.forget(&floor.database_id());
        self.read_floor = (!kept.is_empty()).then(|| HeldReadFloor::charge(kept, self.service.memory())).transpose()?;
        read
    }
    /// What the writer decided of the last transaction that this session sent. None if its outcome is not known.
    pub fn last_submitted(&self) -> Option<&TransactionResult> { self.last_submitted.as_ref() }
    pub fn cancellation(&self) -> &CancellationToken { &self.cancellation }
    /// What a statement of the session runs under.
    pub fn work(&self) -> &CancellationToken { &self.work }
    /// Lets the session go on after the time of a statement has run out.
    pub fn renew_work(&mut self) {
        if self.work.is_cancelled() { self.work = self.cancellation.child_token(); }
        self.watch.runs(self.work.clone());
    }
    /// Starts a statement under the `statement_timeout` that is set now.
    pub fn begin_statement(&mut self) -> StatementTime {
        self.renew_work();
        let monotonic = self.service.monotonic();
        StatementTime::start(self.settings().statement_timeout(), monotonic.now(), monotonic, self.work.clone())
    }
    pub fn status(&self) -> TransactionStatus { self.txn.status() }
    pub fn is_read_only(&self) -> bool { self.txn.is_read_only() }
    pub fn is_read_write(&self) -> bool { self.txn.is_read_write() }
    pub fn set_await_token(&mut self, token: Option<String>) -> Result<()> {
        self.service.require_progress_authority()?;
        let floor = token.as_deref().map(|token| self.service.decode_await_token(token)).transpose()?;
        self.set_read_floor(floor)
    }
    pub fn set_read_floor(&mut self, floor: Option<ReadFloor>) -> Result<()> {
        self.ensure_open()?;
        if floor.is_some() {
            self.service.require_progress_authority()?;
        }
        self.read_floor = floor.map(|floor| HeldReadFloor::charge(floor, self.service.memory())).transpose()?;
        Ok(())
    }
    pub fn set_session_characteristics(&mut self, access: Option<AccessMode>) -> Result<()> {
        let next = self.settings().clone().with_default_access(access);
        self.replace_settings(next)
    }
    pub fn set_clock(&mut self, clock: SessionClock) -> Result<()> {
        self.ensure_open()?;
        if self.txn.is_open() {
            return Err(Anomaly::from_code(crate::errors::CLOCK_TIME_IN_TRANSACTION, "SET CLOCK_TIME requires an idle session"));
        }
        let next = self.settings().clone().with_clock(clock);
        self.replace_settings(next)
    }

    pub fn set_clock_time(&mut self, instant: Option<Instant>) -> Result<()> {
        self.set_clock(SessionClock::from_option(instant))
    }

    pub fn clock(&self) -> SessionClock {
        self.settings().clock()
    }

    pub fn clock_time(&self) -> Option<Instant> {
        self.clock().fixed()
    }

    /// `SET name = value`, or `RESET name` with `None` ([`SessionSettings::set`]). A transaction may refuse the time zone
    /// ([`Self::set_timezone`]).
    pub fn set_parameter(&mut self, name: &str, value: Option<String>) -> Result<()> {
        if name.eq_ignore_ascii_case("timezone") {
            let timezone = value.unwrap_or_else(|| self.initial.settings.timezone().to_owned());
            return self.set_timezone(timezone);
        }
        let value = value.filter(|value| !self.names_own_user(name, value));
        let next = self.settings().clone().set(name, value.as_deref(), &self.initial.settings)?;
        self.replace_settings(next)
    }
    /// Keeps what the server says of itself or of the connection ([`SessionSettings::is_fact`]).
    pub fn set_fact(&mut self, name: &str, value: &str) -> Result<()> {
        let next = self.settings().clone().with_fact(name, value);
        self.replace_settings(next)
    }
    /// Applies a typed `rtdb.session.v1.Settings` message whole, or refuses it and changes nothing; `database` is the
    /// catalog its database resolved to.
    pub fn apply_wire_settings(&mut self, mut wire: rtdb_wire::session::v1::Settings, database: Option<String>) -> Result<()> {
        self.require_usable_transaction()?;
        let named_zone = wire.timezone.is_some();
        wire.user_gucs.retain(|name, value| !self.names_own_user(name, value));
        let next = self.settings().applying_wire(wire, database)?;
        self.replace_all(next, named_zone)
    }
    /// `RESET ALL`: every setting but the database returns to its value of when the session opened. The await token is no
    /// setting and stays.
    pub fn reset_settings(&mut self) -> Result<()> {
        self.ensure_open()?;
        let next = self.initial.settings.clone().with_database(self.database());
        let moves_zone = next.timezone() != self.effective_timezone();
        self.replace_all(next, moves_zone)
    }
    /// Takes the settings of now as those that the session opened with: a front end calls it once it has applied what its
    /// client opened the connection with.
    pub fn finish_opening(&mut self) { self.initial = Arc::clone(&self.settings); }
    /// Replaces every setting at once. A transaction may refuse another clock, and another zone where `named_zone`.
    fn replace_all(&mut self, next: SessionSettings, named_zone: bool) -> Result<()> {
        if next.clock() != self.clock() && self.txn.is_open() {
            return Err(Anomaly::from_code(crate::errors::CLOCK_TIME_IN_TRANSACTION, "SET CLOCK_TIME requires an idle session"));
        }
        if named_zone { self.replace_zoned(next) } else { self.replace_settings(next) }
    }
    /// Replaces the settings by some that name their time zone, which an open transaction then follows.
    fn replace_zoned(&mut self, next: SessionSettings) -> Result<()> {
        match moves_zone(self.txn.stands()) {
            Zone::Fixed => return Err(fixed_timezone()),
            Zone::Session | Zone::Transaction => self.replace_settings(next)?,
        }
        self.txn.follow_session_zone();
        Ok(())
    }
    pub fn install_sql_preparation(&mut self, name: String, source: String, body: SqlPreparedBody) -> Result<()> {
        self.require_usable_transaction()?;
        let image = SqlPreparationImage {
            source,
            search_path: self.settings().search_path().to_vec(),
            timezone: self.effective_timezone().to_owned(),
        };
        let preparation = SqlPreparation::charge(&name, image, Some(body), self.service.memory())?;
        self.sql_preparations.insert(name, preparation);
        Ok(())
    }

    pub fn sql_preparation(&self, name: &str) -> Option<Arc<SqlPreparation>> {
        self.sql_preparations.get(name).cloned()
    }

    /// Only an idle session has a portable image (Pass N §3.4).
    pub fn image(&self) -> Result<SessionImage> {
        self.ensure_open()?;
        if self.txn.is_open() {
            return Err(Anomaly::from_code(IMAGE_REQUIRES_IDLE, "A session image can only be taken of an idle session"));
        }
        let prepared = self.sql_preparations.iter().map(|(name, statement)| {
            (name.clone(), statement.image().clone())
        }).collect();
        Ok(SessionImage {
            settings: self.settings().clone(),
            read_floor: if self.service.require_progress_authority().is_ok() {
                self.read_floor.as_ref().map_or_else(ReadFloor::default, |floor| floor.value.clone())
            } else {
                ReadFloor::default()
            },
            prepared,
        })
    }
    /// What another session of the same client starts from, so that it runs its statements as this one would: every setting,
    /// with the zone that stands now, the read floor and the SQL definitions. [`Self::restore`] takes it.
    pub async fn handed_context(&mut self) -> Result<SessionImage> {
        let read_floor = self.handed_read_floor().await?.unwrap_or_default();
        Ok(SessionImage {
            settings: self.settings().clone().with_timezone(self.effective_timezone())?,
            read_floor,
            prepared: self.sql_preparations.iter().map(|(name, statement)| (name.clone(), statement.image().clone())).collect(),
        })
    }
    /// Restores the settings and SQL definitions into this idle session and merges its read floor by database identity.
    /// Restored settings stay bound to the session's own database.
    pub fn restore(&mut self, image: SessionImage) -> Result<()> {
        self.ensure_open()?;
        if self.txn.is_open() {
            return Err(Anomaly::from_code(IMAGE_REQUIRES_IDLE, "A session image can only be restored into an idle session"));
        }
        let SessionImage { settings, mut read_floor, prepared } = image;
        if !read_floor.is_empty() {
            self.service.require_progress_authority()?;
        }
        let timezone = settings.timezone().to_owned();
        let settings = settings.with_database(self.settings().database()).with_timezone(&timezone)?;
        if let Some(current) = &self.read_floor { read_floor.merge(&current.value); }
        let read_floor = (!read_floor.is_empty()).then(|| HeldReadFloor::charge(read_floor, self.service.memory())).transpose()?;
        let preparations = prepared.into_iter().map(|(name, image)| {
            let preparation = SqlPreparation::charge(&name, image, None, self.service.memory())?;
            Ok((name, preparation))
        }).collect::<Result<_>>()?;
        self.replace_settings(settings)?;
        self.read_floor = read_floor;
        self.sql_preparations = preparations;
        Ok(())
    }
    pub fn begin(&mut self) -> Result<()> {
        self.begin_lone(Lone::Unknown)
    }
    /// Begins a transaction that the client did not ask for, for `work`. It has the access that the session set for its
    /// transactions, so a front end cannot declare another one.
    pub fn begin_lone(&mut self, work: Lone) -> Result<()> {
        self.check_begin()?;
        let access = self.lone_access(work)?;
        self.txn = TxnState::opened(Scope { access, ..self.scope() });
        Ok(())
    }
    /// Whether the session set the access of its transactions to read-only, or to read-write.
    fn set_read_only(&self) -> Option<bool> { self.settings().default_access().map(|access| access == AccessMode::ReadOnly) }
    fn lone_access(&self, work: Lone) -> Result<Opens> {
        lone_opens(work, self.clock().is_fixed(), self.set_read_only()).ok_or_else(|| match self.require_live_clock() {
            Err(pinned) => pinned,
            Ok(()) => Anomaly::from_code(crate::errors::READ_ONLY_TX, "Cannot write: the transactions of this session are set to READ ONLY"),
        })
    }
    /// Refuses a write under a pinned clock, in a read-only transaction, and outside a transaction where the session set its
    /// transactions to read-only.
    pub fn require_write(&self) -> Result<()> {
        if !self.txn.is_open() { return self.lone_access(Lone::Writes).map(drop); }
        self.require_live_clock()?;
        require_access(&self.scope())
    }
    /// Whether the open transaction is read-only, or else one that begins now: `SHOW transaction_read_only`.
    pub(crate) fn shows_read_only(&self) -> bool {
        if self.txn.is_open() { self.txn.is_read_only() } else { opens(self.clock().is_fixed(), self.set_read_only()) == Opens::ReadOnly }
    }
    pub fn check_begin(&self) -> Result<()> {
        self.require_usable_transaction()?;
        if self.txn.is_open() { return Err(Anomaly::from_code(crate::errors::TX_ALREADY_OPEN, "transaction already started")); }
        Ok(())
    }
    pub fn begin_with(&mut self, settings: TransactionSettings) -> Result<()> {
        let left = self.key_left_by(&settings);
        self.begin().map_err(|error| error.with_key(left))?;
        if let Err(error) = self.set_transaction(settings) { self.abandon(); return Err(error); }
        Ok(())
    }
    pub fn set_transaction(&mut self, settings: TransactionSettings) -> Result<()> {
        let left = self.key_left_by(&settings);
        self.set_characteristics(settings).map_err(|error| error.with_key(left))
    }
    /// What a refusal of `settings` says of the key that they name, or else of the open transaction's.
    fn key_left_by(&self, settings: &TransactionSettings) -> Key {
        let names = matches!(&settings.access, Some(AccessSettings::ReadWrite(settings)) if settings.key.is_some());
        unasked(names || self.key_open())
    }
    fn set_characteristics(&mut self, settings: TransactionSettings) -> Result<()> {
        self.ensure_open()?;
        if matches!(&settings.access, Some(AccessSettings::ReadWrite(_))) { self.require_live_clock()?; }
        if settings.access.is_none() && settings.timezone.is_unchanged() { return Ok(()); }
        let to = match &settings.access {
            None => Declares::Zone,
            Some(AccessSettings::ReadOnly(_)) => Declares::ReadOnly,
            Some(AccessSettings::ReadWrite(settings)) => Declares::ReadWrite { keyed: settings.key.is_some() },
        };
        let refused = match shape(self.txn.stands(), self.auto_commit, to) {
            Shape::Takes => None,
            Shape::Outside => Some((crate::errors::SET_TRANSACTION_OUTSIDE_TX, "SET TRANSACTION can only be used in a transaction")),
            Shape::Fixed => Some((CHARACTERISTICS_FIXED, "SET TRANSACTION must be called before any query or write")),
            Shape::LateKey => Some((LATE_KEY, "SET TRANSACTION must be called before any query or write")),
            Shape::DropsKey => Some((KEYED_READ_ONLY, "A transaction declared with a retry key cannot be made READ ONLY")),
        };
        if let Some((code, message)) = refused { return Err(Anomaly::from_code(code, message)); }
        let memory = Arc::clone(self.service.memory());
        let mut scope = self.scope();
        match &settings.access {
            None => {}
            Some(AccessSettings::ReadOnly(_)) => scope.access = Opens::ReadOnly,
            Some(AccessSettings::ReadWrite(settings)) => { scope.access = Opens::ReadWrite; scope.key_open |= settings.key.is_some(); }
        }
        match &settings.timezone {
            OptionUpdate::Unchanged => {}
            OptionUpdate::Clear => scope.timezone = None,
            OptionUpdate::Set(timezone) => scope.timezone = Some(RetainedText::new(rtdb_lang::normalize_timezone(timezone)?, &memory)?),
        }
        let next = match &settings.access {
            None => None,
            Some(AccessSettings::ReadOnly(settings)) => {
                let old = match &self.txn { TxnState::Reading(ReadTxn { pin: ReadPin::Declared(options), .. }) => options.clone(), _ => ReadOptions::default() };
                let await_floor = match &settings.await_token {
                    OptionUpdate::Unchanged => old.await_floor,
                    OptionUpdate::Clear => None,
                    OptionUpdate::Set(token) => Some(HeldReadFloor::charge(self.service.decode_await_token(token)?, &memory)?),
                };
                let options = ReadOptions { snapshot_token: update_text(&settings.snapshot_token, &old.snapshot_token, &memory)?, snapshot_time: settings.snapshot_time.apply(&old.snapshot_time),
                    clock_time: settings.clock_time.apply(&old.clock_time), await_floor };
                Some(TxnState::reading(ReadPin::Declared(options), scope.clone()))
            }
            Some(AccessSettings::ReadWrite(settings)) => {
                let (old, key) = match &self.txn { TxnState::Writing(tx) => (tx.options.clone(), tx.key.clone()), _ => (WriteOptions::default(), None) };
                Some(TxnState::Writing(WriteTxn { key: settings.key.clone().or(key), buffer: DmlBuffer::default(), options: WriteOptions {
                    system_time: settings.system_time.apply(&old.system_time), user_metadata: settings.user_metadata.apply(&old.user_metadata),
                    asynchronous: settings.asynchronous.apply(&Some(old.asynchronous)).unwrap_or(false),
                }, open: None, scope: scope.clone() }))
            }
        };
        match next {
            Some(next) => self.txn = next,
            None => match self.txn.scope_mut() {
                Some(current) => *current = scope,
                None => self.txn = TxnState::opened(scope),
            },
        }
        Ok(())
    }
    /// `SET TIME ZONE`, which also ends a zone of its own that the open transaction had. Refused once the transaction has
    /// staged writes, which were resolved in the zone that stands.
    pub fn set_timezone(&mut self, timezone: impl Into<String>) -> Result<()> {
        self.ensure_open()?;
        let next = self.settings().clone().with_timezone(&timezone.into())?;
        self.replace_zoned(next)
    }
    /// Fails the open transaction after an error that its client is told, releasing its reads and buffered writes; it refuses work until it is rolled back. An
    /// implicit one that has not opened has nothing to refuse, and ends here with its settings put back.
    pub fn fail_transaction(&mut self) {
        if self.txn.is_open() { self.txn.fail(FailedBy::Statement); } else { self.abandon(); }
    }
    /// Fails the open transaction by `error` of a write, which the client is told as this returns it. A client that repeats a
    /// transaction whose write always fails would never come to the commit that asks for its key, so the key is looked up here.
    async fn failed_by(&mut self, error: Anomaly) -> Anomaly {
        let told = self.watch.of_transaction(error);
        let key = match &self.txn { TxnState::Writing(tx) => tx.key.clone(), _ => None };
        self.txn.fail(FailedBy::Statement);
        let Some(key) = key else { return told };
        let looked = self.service.look_key_up(self.database(), key, &self.work).await;
        let (found, recorded) = match looked {
            Ok(None) => (Found::Nothing, None),
            Ok(Some(result)) => (Found::Decided { committed: result.committed() }, Some(result.tx_key())),
            Err(end) if end.effect() == OutcomeEffect::NotApplied => (Found::Nothing, None),
            Err(_) => (Found::Unread, None),
        };
        if let Some(scope) = self.txn.scope_mut() { scope.key_open = stays_open(found); }
        let told = told.with_key(self.key_unasked());
        match recorded {
            // The transaction that was committed under the key. It ends the client's question where this write can never be staged again.
            Some(at) if self.key_open() => told.with_context("recorded-tx-id", at.tx_id.0.into()),
            _ => told,
        }
    }
    fn held_read(&self) -> Option<&Arc<HeldTransactionRead<Database>>> {
        match &self.txn {
            TxnState::Reading(ReadTxn { pin: ReadPin::Pinned { basis, .. }, .. }) => basis.held.as_ref(),
            TxnState::Writing(WriteTxn { open: Some(open), .. }) => Some(open.held_read()),
            _ => None,
        }
    }
    /// When the read the open transaction keeps between statements must be judged again ([`Self::judge_held_read`]).
    pub fn held_read_judged_until(&self) -> Option<logkeeper_contract::effects::Tick> {
        self.held_read().map(|held| held.judged_until())
    }
    /// What judges that read while a statement runs and this state is lent to it.
    pub fn held_watch(&self) -> HeldWatch { self.watch.clone() }
    /// What another attempt of a statement would read from.
    pub fn snapshot(&self) -> crate::restart::Snapshot { self.watch.snapshot() }
    /// `error` of a statement as its client is told it ([`HeldWatch::of_transaction`]), also a read. It is asked before the
    /// transaction fails. While the transaction has an open key, no error in it denies an earlier one of that key.
    pub fn of_transaction(&self, error: Anomaly) -> Anomaly { self.watch.of_transaction(error).with_key(self.key_unasked()) }
    fn watch_transaction(&self) { if let Some(held) = self.held_read() { self.watch.keeps(held); } }
    /// Judges the read the open transaction keeps against the erases that followed it, and fails the transaction, with
    /// its snapshot and its writes, once an erase it misses has run out or no judgement answers.
    pub async fn judge_held_read(&mut self) {
        let refused = match self.held_read() {
            Some(held) => held.judge(&self.cancellation).await.is_err(),
            None => false,
        };
        if refused { self.txn.fail(FailedBy::Snapshot); }
    }
    pub fn rollback_tx(&mut self) -> Result<()> { self.ensure_open()?; self.abandon(); Ok(()) }
    pub fn rollback(&mut self) -> Result<()> {
        if self.auto_commit { return Err(Anomaly::from_code(crate::errors::ROLLBACK_IN_AUTOCOMMIT, "Cannot rollback when autoCommit is enabled")); }
        self.rollback_tx()
    }
    pub fn reset(&mut self) -> Result<()> {
        self.ensure_open()?;
        if self.txn.is_open() { return Err(Anomaly::from_code(crate::errors::DISCARD_IN_TX, "DISCARD ALL cannot run inside a transaction block")); }
        let next = self.settings().discarded(&self.initial.settings);
        self.replace_settings(next)?;
        self.end_unit();
        self.read_floor = None;
        self.sql_preparations.clear();
        self.last_submitted = None;
        Ok(())
    }
    pub async fn set_auto_commit(&mut self, enabled: bool) -> Result<()> {
        self.ensure_open()?;
        if enabled == self.auto_commit { return Ok(()); }
        if enabled { self.commit_tx(None).await?.applied()?; }
        self.auto_commit = enabled;
        Ok(())
    }
    pub(crate) async fn check_usable(&self) -> Result<()> {
        self.revalidate().await?;
        self.require_usable_transaction()
    }

    async fn pin(&self, options: &ReadOptions) -> Result<QueryBasis<QueryCapture<Database>>> {
        self.pin_mode(options, false).await
    }

    async fn pin_mode(&self, options: &ReadOptions, prepare_only: bool) -> Result<QueryBasis<QueryCapture<Database>>> {
        let floor = options.await_floor.as_ref().or(self.read_floor.as_ref()).map(|floor| &floor.value);
        let session_clock = self.clock_time();
        let await_floor = floor.map(|floor| self.service.placed_floor(floor)).transpose()?.flatten();
        let explicit_clock = session_clock.or(options.clock_time);
        let current_time = match explicit_clock {
            Some(time) => time,
            None => self.work.run_until_cancelled(self.service.fresh_query_instant()).await
                .ok_or_else(|| Anomaly::from_code(rtdb_lang::errors::CANCELLED, "Snapshot admission was cancelled"))??,
        };
        let (snapshot, capture) = match rows(options.snapshot_token.is_some(), options.snapshot_time.is_some(), explicit_clock.is_some()) {
            Rows::Token => (TimeBasis::default(), None),
            from @ (Rows::AsOf | Rows::Newest) => {
                let default_sql_clock = (from == Rows::Newest).then_some(current_time);
                if prepare_only {
                    self.service.fresh_prepare_basis(default_sql_clock, await_floor, &self.work).await?
                } else {
                    self.service.fresh_snapshot_basis(default_sql_clock, &self.work).await?
                }
            }
        };
        if let (Some(capture), Some(floor)) = (&capture, await_floor)
            && let FloorHeld::Undone(undone) = capture.floor_held(floor)
        {
            return Err(undone);
        }
        let resume_token = options.snapshot_token.as_ref().map(|token| token.to_string());
        let current_time = match explicit_clock {
            Some(pinned) => rtdb_lang::StatementInstant::pinned(pinned).as_instant(),
            None => {
                let cut_floor = capture
                    .as_ref()
                    .and_then(QueryCapture::clock_floor)
                    .and_then(|floor| floor.as_micros().ok());
                rtdb_lang::StatementInstant::observed_instant(current_time, cut_floor).as_instant()
            }
        };
        Ok(QueryBasis { snapshot, capture, resume_token, await_floor, snapshot_time: options.snapshot_time, current_time, timezone: self.effective_timezone().to_owned(), search_path: self.settings().search_path().to_vec() })
    }
    /// The snapshot that a read-only transaction keeps, for a statement that must see the floor the session has now.
    fn at_pinned(&self, basis: &QueryBasis<QueryCapture<Database>>, timezone: String) -> Result<QueryBasis<QueryCapture<Database>>> {
        let await_floor = self.effective_read_floor().map(|floor| self.service.placed_floor(floor)).transpose()?.flatten();
        require_seen(QueryBasis { await_floor, timezone, search_path: self.settings().search_path().to_vec(), ..basis.clone() })
    }
    pub async fn read_basis(&mut self) -> Result<QueryBasis<QueryCapture<Database>>> {
        let basis = self.opened_read_basis().await;
        self.told_undone_floor(basis)
    }
    async fn opened_read_basis(&mut self) -> Result<QueryBasis<QueryCapture<Database>>> {
        self.revalidate().await?;
        self.require_usable_transaction()?;
        if read_begins(self.txn.is_open(), self.auto_commit, self.scope().access) { self.txn = TxnState::opened(self.scope()); }
        let at = read_at(self.txn.stands(), self.auto_commit);
        if at == ReadAt::Staged { return self.read_in_transaction().await; }
        if let TxnState::Reading(ReadTxn { pin: ReadPin::Pinned { basis, .. }, .. }) = &self.txn {
            return self.at_pinned(&basis.basis, self.effective_timezone().to_owned());
        }
        let options = match &self.txn { TxnState::Reading(ReadTxn { pin: ReadPin::Declared(options), .. }) => options.clone(), _ => ReadOptions::default() };
        let judgement = HeldJudgement::new(self.service.monotonic());
        let basis = self.pin(&options).await?;
        if at == ReadAt::Fixed {
            let retained = RetainedBasis::copy(&basis, judgement, self.service.memory())?;
            if !self.txn.is_open() {
                self.txn = TxnState::reading(ReadPin::Pinned { basis: retained, await_floor: None }, self.scope());
            } else if let TxnState::Reading(tx) = &mut self.txn {
                tx.pin = ReadPin::Pinned { basis: retained, await_floor: options.await_floor };
            }
            self.watch_transaction();
        }
        Ok(basis)
    }
    pub async fn prepare_basis(&mut self) -> Result<QueryBasis<QueryCapture<Database>>> {
        let basis = self.opened_prepare_basis().await;
        self.told_undone_floor(basis)
    }
    async fn opened_prepare_basis(&self) -> Result<QueryBasis<QueryCapture<Database>>> {
        self.revalidate().await?;
        self.require_usable_transaction()?;
        let options = match &self.txn {
            TxnState::Reading(ReadTxn { pin: ReadPin::Declared(options), .. }) => options.clone(),
            TxnState::Writing(WriteTxn { open: Some(open), .. }) => return require_seen(open.prepare_basis(self.effective_timezone().to_owned(), self.settings().search_path().to_vec(), self.effective_read_floor())?),
            TxnState::Reading(ReadTxn { pin: ReadPin::Pinned { basis, .. }, .. }) => {
                return self.at_pinned(&basis.basis, self.effective_timezone().to_owned());
            }
            _ => ReadOptions::default(),
        };
        self.pin_mode(&options, true).await
    }
    pub async fn unchecked_read_basis(&mut self) -> Result<QueryBasis<QueryCapture<Database>>> {
        let basis = self.opened_unchecked_basis().await;
        self.told_undone_floor(basis)
    }
    async fn opened_unchecked_basis(&mut self) -> Result<QueryBasis<QueryCapture<Database>>> {
        if self.txn.is_read_only() {
            self.read_basis().await
        } else {
            self.revalidate().await?;
            self.require_usable_transaction()?;
            if matches!(self.txn.stands(), Stands::Staged { .. }) {
                self.confirm_writing().await?;
                if let TxnState::Writing(WriteTxn { open: Some(open), .. }) = &self.txn {
                    return require_seen(open.prepare_basis(self.effective_timezone().to_owned(), self.settings().search_path().to_vec(), self.effective_read_floor())?);
                }
            }
            self.pin(&ReadOptions::default()).await
        }
    }
    /// Captures SHOW's basis without awaiting writes or resolving a pending transaction.
    /// Callers revalidate the session before executing the inspection; failed transactions remain inspectable.
    pub fn inspection_basis(&self) -> Result<QueryBasis<QueryCapture<Database>>> {
        self.ensure_open()?;
        if let TxnState::Reading(ReadTxn { pin: ReadPin::Pinned { basis, .. }, .. }) = &self.txn {
            let mut basis = basis.basis.clone();
            basis.timezone = self.effective_timezone().to_owned();
            basis.search_path = self.settings().search_path().to_vec();
            return Ok(basis);
        }
        let current_time = self.clock_time()
            .unwrap_or_else(|| self.service.query_instant());
        Ok(QueryBasis { snapshot: self.service.snapshot_basis()?, capture: None, resume_token: None, await_floor: None, snapshot_time: None, current_time, timezone: self.effective_timezone().to_owned(), search_path: self.settings().search_path().to_vec() })
    }
    pub fn require_live_clock(&self) -> Result<()> {
        if self.clock().is_fixed() {
            return Err(Anomaly::from_code(crate::errors::READ_ONLY_TX, "Cannot write with a pinned CLOCK_TIME"));
        }
        Ok(())
    }
    pub async fn execute_bound_dml(
        &mut self, statement: &crate::PreparedSql, arguments: Option<crate::BoundSqlArguments>, reuse_plan: bool,
    ) -> Result<Option<TransactionResult>> {
        self.schedule_sql_dml(statement, arguments.map(crate::BoundSqlArguments::into_arguments), reuse_plan)?.await
    }

    /// Validates the statement kind before handing the execution future to the caller's cancellation scope.
    pub fn schedule_uploaded_dml<'state>(
        &'state mut self, statement: &crate::PreparedSql, arguments: Option<crate::UploadedSqlArguments>, reuse_plan: bool,
    ) -> Result<impl Future<Output = Result<Option<TransactionResult>>> + use<'state>> {
        self.schedule_sql_dml(statement, arguments.map(crate::UploadedSqlArguments::into_arguments), reuse_plan)
    }

    fn schedule_sql_dml<'state>(
        &'state mut self, statement: &crate::PreparedSql, arguments: Option<SqlArguments>, _reuse_plan: bool,
    ) -> Result<impl Future<Output = Result<Option<TransactionResult>>> + use<'state>> {
        let operation = statement.scheduled_dml(arguments, self.effective_timezone()).map_err(|error| error.with_key(self.key_unasked()))?;
        Ok(self.execute_session_operation(operation))
    }

    pub async fn put_documents(&mut self, write: crate::PutDocuments) -> Result<Option<TransactionResult>> {
        self.execute_operation(write.into()).await
    }

    pub async fn execute_operation(&mut self, operation: TxOp) -> Result<Option<TransactionResult>> {
        self.execute_scheduled_operation(operation).await
    }
    pub async fn execute_scheduled_operation(&mut self, operation: TxOp) -> Result<Option<TransactionResult>> {
        let binding = self.sql_binding(self.effective_timezone());
        self.execute_session_operation(SessionWrites::from(operation).bound_by(&binding)).await
    }

    /// What a SQL statement that no preparation bound means in this session.
    fn sql_binding(&self, timezone: &str) -> Arc<SqlBinding> {
        Arc::new(SqlBinding { search_path: self.settings().search_path().to_vec(), timezone: timezone.to_owned(), tables: Vec::new() })
    }

    /// Every refusal of the write leaves here, and says what is known of the transaction's key. A commit without a transaction
    /// has no key of its client, and its own end says what became of it.
    async fn execute_session_operation(&mut self, operation: SessionWrites<TxOp>) -> Result<Option<TransactionResult>> {
        let ended = self.write_session_operation(operation).await;
        ended.map_err(|error| error.with_key(self.key_unasked()))
    }

    async fn write_session_operation(&mut self, operation: SessionWrites<TxOp>) -> Result<Option<TransactionResult>> {
        self.revalidate().await?;
        self.service.require_writable()?;
        self.require_usable_transaction()?;
        self.require_write()?;
        if self.auto_commit && !self.txn.is_open() {
            let options = SubmitOptions { default_tz: self.settings().timezone().to_owned(), ..SubmitOptions::default() };
            let result = self.submit_to(self.database().to_owned(), operation.single(), options, CommitMode::Sync, None, self.commit_key(None)).await
                .map_err(WriteEnd::into_anomaly)?.applied()?;
            let CommitResult::Executed(result) = result else { return Err(Anomaly::from_code(crate::errors::COMMIT_MODE, "Synchronous submission returned no transaction result")); };
            return Ok(Some(result));
        }
        self.stage_operation(operation, false).await?;
        Ok(None)
    }

    pub(crate) async fn stage_bound_returning(
        &mut self, statement: &crate::PreparedSql, arguments: Option<crate::BoundSqlArguments>,
    ) -> Result<rtdb_tx::resolution::ReturnedRows> {
        let staged = self.stage_returning(statement, arguments).await;
        staged.map_err(|error| error.with_key(self.key_unasked()))
    }

    async fn stage_returning(
        &mut self, statement: &crate::PreparedSql, arguments: Option<crate::BoundSqlArguments>,
    ) -> Result<rtdb_tx::resolution::ReturnedRows> {
        if statement.prepared_schema().is_none() {
            return Err(Anomaly::from_code(crate::errors::STATEMENT_KIND, "Prepared statement has no RETURNING result"));
        }
        let operation = statement.scheduled_dml(arguments.map(crate::BoundSqlArguments::into_arguments), self.effective_timezone())?;
        self.revalidate().await?;
        self.service.require_writable()?;
        self.require_usable_transaction()?;
        self.require_write()?;
        if matches!(&self.txn, TxnState::Writing(tx) if tx.key().is_some()) {
            return Err(Anomaly::from_code(crate::errors::STATEMENT_KIND, "RETURNING requires a transaction without a client retry key"));
        }
        self.stage_operation(operation, true).await?.ok_or_else(|| {
            Anomaly::from_code(crate::errors::TRANSACTION_STATE, "The write did not produce its RETURNING result")
        })
    }

    /// Stages `operation` in the open transaction. A write that fails or is stopped half way fails the transaction, the first
    /// one too: no later commit may answer for a write that is missing from it.
    async fn stage_operation(
        &mut self, operation: SessionWrites<TxOp>, returning: bool,
    ) -> Result<Option<rtdb_tx::resolution::ReturnedRows>> {
        let scope = self.scope();
        require_access(&scope)?;
        match stage(self.txn.stands()) {
            Stage::Begins => self.txn = TxnState::writing(scope),
            Stage::Continues => {}
            Stage::ReadOnly => return Err(read_only()),
        }
        let mut staging = Staging { state: self, under_way: true };
        let staged = staging.state.stage_whole(operation, returning).await;
        let told = match staged {
            Ok(rows) => Ok(rows),
            Err(error) => Err(staging.state.failed_by(error).await),
        };
        staging.under_way = false;
        told
    }

    async fn stage_whole(
        &mut self, operation: SessionWrites<TxOp>, returning: bool,
    ) -> Result<Option<rtdb_tx::resolution::ReturnedRows>> {
        self.service.admit_staged_erasure(self.database(), &operation, &self.work).await?;
        let memory = Arc::clone(self.service.memory());
        let confirmed_first = opens_confirmed(returning, may_draw(operation.operation()));
        if confirmed_first {
            self.confirm_writing().await?;
        } else {
            self.open_writing(WriteReadMode::Optimistic).await?;
        }
        let mut applied = {
            let TxnState::Writing(tx) = &mut self.txn else {
                return Err(Anomaly::from_code(crate::errors::TRANSACTION_STATE, "A write transaction stopped writing"));
            };
            match &mut tx.open {
                Some(open) if returning => open.apply_returning(operation.operation()).await.map(Some),
                Some(open) => open.apply(operation.operation().clone()).await.map(|()| None),
                None if returning => Err(Anomaly::from_code(crate::errors::TRANSACTION_STATE, "RETURNING requires a staged write")),
                None => Ok(None),
            }
        };
        let needs_linearizable_retry = !confirmed_first
            && applied.is_err()
            && !self.work.is_cancelled()
            && confirm(self.txn.stands()) == Confirm::Reopen;
        if needs_linearizable_retry {
            applied = match self.reopen_writing_linearizable().await {
                Ok(()) => match &mut self.txn {
                    TxnState::Writing(WriteTxn { open: Some(open), .. }) => {
                        open.apply(operation.operation().clone()).await.map(|()| None)
                    }
                    _ => Err(Anomaly::from_code(crate::errors::TRANSACTION_STATE, "A write transaction stopped writing")),
                },
                Err(error) => Err(error),
            };
        }
        applied.and_then(|rows| {
            let TxnState::Writing(tx) = &mut self.txn else {
                return Err(Anomaly::from_code(crate::errors::TRANSACTION_STATE, "A write transaction stopped writing"));
            };
            tx.buffer.append(operation, &memory).map(|()| rows)
        })
    }
    /// Opens a read-write transaction's snapshot at its first statement, where the service resolves statements as they
    /// run.
    async fn open_writing(&mut self, mode: WriteReadMode) -> Result<()> {
        let options = match &self.txn {
            TxnState::Writing(WriteTxn { buffer, options, open: None, .. }) if buffer.is_empty() => SubmitOptions {
                default_tz: self.effective_timezone().to_owned(), system_time: options.system_time, user: self.service.user().map(str::to_owned), user_metadata: None,
            },
            _ => return Ok(()),
        };
        self.require_live_clock()?;
        self.service.check_submission_basis(self.database(), self.effective_read_floor())?;
        let opened = self.service.open_transaction(self.database(), options, mode, &self.work).await?;
        if let TxnState::Writing(tx) = &mut self.txn { tx.open = Some(opened); }
        self.watch_transaction();
        Ok(())
    }
    /// Puts a read-write transaction at a confirmed basis before it exposes rows or returns a resolution error.
    async fn confirm_writing(&mut self) -> Result<()> {
        match confirm(self.txn.stands()) {
            Confirm::Open => self.open_writing(WriteReadMode::Linearizable).await,
            Confirm::Reopen => self.reopen_writing_linearizable().await,
            Confirm::Stands => Ok(()),
        }
    }
    async fn reopen_writing_linearizable(&mut self) -> Result<()> {
        let (options, ops) = match &self.txn {
            TxnState::Writing(WriteTxn { buffer, options, .. }) => {
                let submit_options = SubmitOptions {
                    default_tz: self.effective_timezone().to_owned(),
                    system_time: options.system_time,
                    user: self.service.user().map(str::to_owned),
                    user_metadata: None,
                };
                let ops: Vec<TxOp> = buffer.operations.iter().map(|entry| entry.operation.operation().clone()).collect();
                (submit_options, ops)
            }
            _ => return Ok(()),
        };
        self.require_live_clock()?;
        self.service.check_submission_basis(self.database(), self.effective_read_floor())?;
        let mut reopened = self.service.open_transaction(self.database(), options, WriteReadMode::Linearizable, &self.work).await?;
        for op in ops {
            reopened.apply(op).await?;
        }
        if let TxnState::Writing(tx) = &mut self.txn {
            tx.open = Some(reopened);
        }
        self.watch_transaction();
        Ok(())
    }
    /// A read inside a read-write transaction, at the snapshot its first statement read with its writes so far.
    async fn read_in_transaction(&mut self) -> Result<QueryBasis<QueryCapture<Database>>> {
        self.confirm_writing().await?;
        let (timezone, search_path) = (self.effective_timezone().to_owned(), self.settings().search_path().to_vec());
        let TxnState::Writing(tx) = &mut self.txn else {
            return Err(Anomaly::from_code(crate::errors::TRANSACTION_STATE, "A transaction read has no open transaction"));
        };
        let Some(open) = &mut tx.open else {
            return Err(Anomaly::from_code(crate::errors::QUERIES_IN_READ_WRITE_TX, "This read cannot be captured in a write transaction"));
        };
        require_seen(open.read_basis(timezone, search_path, self.read_floor.as_deref().map(|floor| &floor.value))?)
    }
    /// What a commit is sent under: the transaction's client `key`, or a key minted for the call, and the
    /// `statement_timeout` that is set now.
    fn commit_key(&self, key: Option<ClientKey>) -> CommitKey { CommitKey { key, statement_timeout: self.settings().statement_timeout() } }
    /// Refuses a submission that this session may not make, and else gives the room for the read floor that it leaves.
    async fn admit_submission(&self, database: &str) -> Result<HeldReadFloor> {
        self.revalidate().await?;
        self.ensure_open()?;
        self.require_live_clock()?;
        self.service.check_submission_basis(database, self.effective_read_floor())?;
        let current = self.read_floor.as_ref().map_or_else(ReadFloor::default, |floor| floor.value.clone());
        HeldReadFloor::reserve(current, 1, self.service.memory())
    }
    /// Submits `operations` to `database`'s writer.
    async fn submit_to(&mut self, database: String, operations: SessionWrites<Vec<TxOp>>, mut options: SubmitOptions, mode: CommitMode, open: Option<OpenWrite>, commit: CommitKey) -> std::result::Result<CommitResult, WriteEnd> {
        let observer = self.service.execution_observer();
        let _sample = rtdb_observe::ExecutionSample::new(observer.clone(), match mode { CommitMode::Async => rtdb_observe::ExecutionTimer::TxSubmit, CommitMode::Sync => rtdb_observe::ExecutionTimer::TxExecute });
        let next_floor = self.admit_submission(&database).await.map_err(|error| WriteEnd::before(error, unasked(commit.key.is_some())))?;
        self.watch.submits();
        options.user = self.service.user().map(str::to_owned);
        if options.default_tz.is_empty() { options.default_tz = self.settings().timezone().to_owned(); }
        // Until the reply is here the outcome is not known, also if this call is stopped while it waits.
        let earlier = self.last_submitted.take();
        let submitted = match open {
            Some(open) => self.service.commit_transaction(&database, open, operations, options, commit, &self.work).await,
            None => self.service.submit_scheduled(&database, operations, options, commit, &self.work).await,
        };
        let (decided, heard) = match &submitted {
            Ok(submitted) => (Some(submitted.result.clone()), Reply::Decided),
            Err(error) if error.effect() == OutcomeEffect::NotApplied => (None, Reply::NotApplied),
            Err(_) => (None, Reply::Unknown),
        };
        self.last_submitted = last_decision(earlier, decided, heard);
        let submitted = submitted.inspect_err(|_| {
            if let Some(observer) = &observer { observer.record_error(rtdb_observe::ExecutionError::Transaction); }
        })?;
        Ok(self.finish_submission(submitted, mode, observer, next_floor)?)
    }
    /// The transaction and the read floor that the session keeps once its writer has decided a commit. A submission that
    /// failed ends before this step and leaves both, and the floor only rises.
    fn finish_submission(
        &mut self, submitted: SubmittedTx, mode: CommitMode, observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
        mut floor: HeldReadFloor,
    ) -> AfterApply<CommitResult> {
        if !submitted.result.committed() && let Some(observer) = &observer {
            observer.record_error(rtdb_observe::ExecutionError::Transaction);
        }
        let position = u64::try_from(submitted.tx_id().0).map_err(|_| {
            Anomaly::from_code(crate::errors::INVALID_READ_FLOOR, "A submitted transaction names a position before the log")
        })?;
        floor.value.advance(Cut::new(submitted.database.0, position));
        self.read_floor = Some(Arc::new(floor));
        Ok(match mode {
            CommitMode::Async => CommitResult::Submitted(submitted),
            CommitMode::Sync => CommitResult::Executed(submitted.result),
        })
    }
    async fn autonomous(&mut self, mut operations: Vec<TxOp>, options: AutonomousTxOptions, mode: CommitMode) -> Result<CommitResult> {
        self.ensure_open()?;
        if self.txn.is_open() { return Err(Anomaly::from_code(crate::errors::TX_ALREADY_IN_PROGRESS, "Cannot submit a transaction while another is in progress on this connection - commit or roll back first")); }
        self.require_write()?;
        let timezone = rtdb_lang::normalize_timezone(options.default_timezone.as_deref().unwrap_or(self.settings().timezone()))?;
        let binding = self.sql_binding(&timezone);
        operations.iter_mut().for_each(|operation| operation.bind_sql(&binding));
        let database = options.database.unwrap_or_else(|| self.database().to_owned());
        let commit = self.commit_key(None);
        rtdb_budget::future::boxed_with(self, |this| this.submit_to(database, operations.into(),
            SubmitOptions { default_tz: timezone, system_time: options.system_time, user: None, user_metadata: options.user_metadata }, mode, None, commit)).await.map_err(WriteEnd::into_anomaly)
    }
    pub async fn submit_tx(&mut self, operations: Vec<TxOp>, options: AutonomousTxOptions) -> Result<SubmittedTx> {
        match self.autonomous(operations, options, CommitMode::Async).await? {
            CommitResult::Submitted(result) => Ok(result),
            _ => Err(Anomaly::from_code(crate::errors::SUBMIT_RESULT, "Asynchronous submission returned no source position")),
        }
    }
    pub async fn execute_tx(&mut self, operations: Vec<TxOp>, options: AutonomousTxOptions) -> Result<TransactionResult> {
        match rtdb_budget::future::boxed_with(&mut *self, |this| this.autonomous(operations, options, CommitMode::Sync)).await? {
            CommitResult::Executed(result) => Ok(result),
            _ => Err(Anomaly::from_code(crate::errors::EXECUTE_RESULT, "Synchronous execution returned no transaction result")),
        }
    }

    /// Ends the transaction. A failed one is rolled back, and the caller is told that nothing was committed. The settings that
    /// the transaction made stay only if its writer says that it committed.
    pub async fn commit_tx(&mut self, mode: Option<CommitMode>) -> Result<CommitResult> {
        self.end_by_commit(mode).await.map_err(WriteEnd::into_anomaly)
    }

    async fn end_by_commit(&mut self, mode: Option<CommitMode>) -> std::result::Result<CommitResult, WriteEnd> {
        let left = self.key_unasked();
        self.revalidate().await.map_err(|error| WriteEnd::before(error, left))?;
        let timezone = self.effective_timezone().to_owned();
        self.end_unit();
        let kept = hears(self.txn.failed_by(), Asks::Commit);
        let WriteTxn { key, buffer, options, open, scope } = match std::mem::take(&mut self.txn) {
            TxnState::Idle => return Ok(CommitResult::NoTransaction),
            TxnState::Reading(ReadTxn { scope, .. }) => {
                self.settings = stand_after(scope.before, Arc::clone(&self.settings), Ended::Read);
                return Ok(CommitResult::NoTransaction);
            }
            TxnState::Failed(FailedTxn { scope, .. }) => {
                self.settings = stand_after(scope.before, Arc::clone(&self.settings), Ended::RolledBack);
                if kept == Heard::Overtaken { return Err(WriteEnd::before(crate::restart::superseded(), left)); }
                return Err(WriteEnd::before(Anomaly::from_code(crate::errors::TX_FAILED, "The transaction had failed, so COMMIT rolled it back"), left));
            }
            TxnState::Writing(tx) => tx,
        };
        if let Err(refused) = require_access(&scope) {
            self.settings = stand_after(scope.before, Arc::clone(&self.settings), Ended::RolledBack);
            return Err(WriteEnd::before(refused, left));
        }
        let commit = self.commit_key(key);
        // A commit that is stopped while it waits for its writer keeps nothing either.
        let (before, now) = (scope.before, Arc::clone(&self.settings));
        self.settings = stand_after(Arc::clone(&before), Arc::clone(&now), Ended::Undecided);
        let mode = mode.unwrap_or(if options.asynchronous { CommitMode::Async } else { CommitMode::Sync });
        let (operations, reservations): (SessionWrites<Vec<TxOp>>, Vec<_>) = buffer.operations.into_iter().map(|entry| (entry.operation, entry._reservation)).unzip();
        let result = self.submit_to(self.database().to_owned(), operations, SubmitOptions {
            default_tz: timezone, system_time: options.system_time,
            user: None, user_metadata: options.user_metadata,
        }, mode, open, commit).await;
        drop(reservations);
        if let Ok(decided) = &result { self.settings = stand_after(before, now, Ended::Decided { committed: decided.committed() }); }
        result
    }
    pub async fn commit(&mut self) -> Result<CommitResult> {
        if self.auto_commit { return Err(Anomaly::from_code(crate::errors::COMMIT_IN_AUTOCOMMIT, "Cannot commit when autoCommit is enabled")); }
        self.commit_tx(None).await?.applied()
    }
    /// Ends the session: cancels its token, so work started under it stops, and releases its transaction and
    /// settings. A closed session is gone, so no verb can run on it.
    pub fn close(self) { self.cancellation.cancel(); }
}

/// A write on its way into the open transaction.
struct Staging<'a> {
    state: &'a mut SessionState,
    under_way: bool,
}

impl Drop for Staging<'_> {
    fn drop(&mut self) { if self.under_way { self.state.fail_transaction(); } }
}

impl Drop for SessionState { fn drop(&mut self) { self.cancellation.cancel(); } }

fn update_text(update: &OptionUpdate<String>, old: &Option<RetainedText>, memory: &Arc<MemoryBudget>) -> Result<Option<RetainedText>> {
    match update {
        OptionUpdate::Unchanged => Ok(old.clone()), OptionUpdate::Clear => Ok(None),
        OptionUpdate::Set(value) => { let reservation = memory.reserve(value.len().checked_add(128).ok_or_else(allocation_overflow)?)?; Ok(Some(RetainedText { value: Arc::new(value.clone()), _reservation: reservation })) }
    }
}
fn fixed_timezone() -> Anomaly {
    Anomaly::from_code(crate::errors::SET_TZ_IN_WRITE_TX, "Cannot SET TIME ZONE in a read-write transaction with buffered writes")
}
fn allocation_overflow() -> Anomaly { Anomaly::from_code(crate::errors::SESSION_ALLOCATION, "Session allocation size exceeds usize") }

/// The requested system time is after the latest completed transaction. The text names neither: the requested time
/// and the latest transaction's id and system time are the `system-time` and `latest-completed-tx` context fields
/// callers read.
fn unindexed_tx(requested: Instant, latest: Option<TransactionKey>) -> Anomaly {
    let error = Anomaly::from_code(crate::errors::UNINDEXED_TX, "The requested system time is after the latest completed transaction");
    let context = || -> Result<Anomaly> {
        let latest = match latest {
            None => serde_json::Value::Null,
            Some(key) => serde_json::json!({
                "tx-id": key.tx_id.0,
                "system-time": Instant::from(key.system_time).to_iso_string()?,
            }),
        };
        Ok(error
            .clone()
            .with_context("latest-completed-tx", latest)
            .with_context("system-time", serde_json::Value::String(requested.to_iso_string()?)))
    };
    context().unwrap_or(error)
}

#[cfg(test)]
mod tests {
    use rtdb_value::position::TxId;

    use super::*;

    #[test]
    fn an_unindexed_read_names_no_position_in_its_text() {
        let requested = Instant::from(Timestamp(1_609_459_200_000_000));
        let latest = TransactionKey { tx_id: TxId(4_242), system_time: Timestamp(1_577_836_800_000_000) };
        let error = unindexed_tx(requested, Some(latest));
        let rendered = error.to_string();
        assert!(!error.message.as_deref().unwrap_or_default().chars().any(|c| c.is_ascii_digit()), "{rendered}");
        assert!(!rendered.contains("4242"), "{rendered}");
        assert_eq!(error.context["latest-completed-tx"]["tx-id"], 4_242);
        assert_eq!(error.context["system-time"], "2021-01-01T00:00:00Z");
    }
}
