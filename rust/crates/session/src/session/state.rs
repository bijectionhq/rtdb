use rtdb_value::error::public;
use std::{collections::BTreeMap, future::Future};
use std::sync::Arc;
use std::time::Duration;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_schema_vocab::control_modes::{AccessMode, CommitMode};
use rtdb_storage_encoding::coord::Cut;
use rtdb_storage_encoding::instant_text::Instant;
use rtdb_tx_contract::{scheduled_operation::ScheduledWrite, values::{SqlArguments, SqlBinding, TxOp}};
use rtdb_tx_contract::transaction_api::submission::{SubmitOptions, UserMetadata};
use rtdb_tx_contract::transaction_result::{SubmittedTx, TransactionResult};
use rtdb_storage_encoding::position::{TimeBasis, TransactionKey};
use {rtdb_value::{error::{AfterApply, Anomaly, ConflictKind, Kind, Result, WriteEnd}, timestamp::Timestamp}, rtdb_storage_encoding::value::Value};
use rtdb_value::error::Key;
use crate::statement::SessionWrites;
use crate::txn::{CHARACTERISTICS_FIXED, ClientKey, KEYED_READ_ONLY, LATE_KEY, Lone, unasked_step::{Found, unasked}, access_step::{Opens, has_access, read_begins}, basis::{Asks, Confirm, Declares, Stage, confirm, opens_confirmed}};
use crate::portable::{ReadFloor, SessionImage};
use crate::settings::{is_identity, HeldSettings, SessionClock, SessionSettings, SessionSettingsHandle, ToldSettings};
use crate::statement_time::StatementTime;
use crate::sql_preparation::{SqlPreparation, SqlPreparationImage, SqlPreparedBody};
use rtdb_database::read_progress::InflightBasis;
use rtdb_history::attachment::read_selector::ReadSelector;
use rtdb_query::{HeldJudgement, QueryAdmission};
use crate::{QueryCapture, capture::{HeldTransactionRead, HeldWatch}, node_runtime::Database, placement::{CommitKey, SessionPlacement}, query_basis::QueryBasis, session_write::{OpenWrite, WriteReadMode, may_draw}, session::{AccessSettings, AutonomousTxOptions, CommitResult, OptionUpdate, TransactionSettings, TransactionStatus}};
use tokio_util::sync::CancellationToken;
use crate::portable::floor_step::lets_go;
use end_step::{Ended, stand_after};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod end_step;
mod phase;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod session_state_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transaction_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod install_step {
    #[cfg(verus_keep_ghost)]
    use vstd::prelude::*;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match charge {
            Ok(settings) => out == Ok(()) && *final(current) == settings &&
                match placement {
                    Some(next) => *final(service) == next,
                    None => *final(service) == *old(service),
                },
            Err(reason) => out == Err(reason) && *final(current) == *old(current)
                && *final(service) == *old(service),
        },
    ))]
    pub(super) fn charged_settings<S, P, E>(
        current: &mut S, service: &mut P, charge: Result<S, E>, placement: Option<P>,
    ) -> Result<(), E> {
        match charge {
            Ok(settings) => {
                if let Some(next) = placement { *service = next; }
                *current = settings;
                Ok(())
            }
            Err(reason) => Err(reason),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match charge {
            None => out == Ok(()) && *final(current) == None::<F>,
            Some(Ok(floor)) => out == Ok(()) && *final(current) == Some(floor),
            Some(Err(reason)) => out == Err(reason) && *final(current) == *old(current),
        },
    ))]
    pub(super) fn charged_floor<F, E>(current: &mut Option<F>, charge: Option<Result<F, E>>) -> Result<(), E> {
        match charge {
            None => *current = None,
            Some(Ok(floor)) => *current = Some(floor),
            Some(Err(reason)) => return Err(reason),
        }
        Ok(())
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match staged {
            Ok(rows) => out == Ok(rows),
            Err(reason) => out == Err((session, reason)),
        },
    ))]
    pub(super) fn staged_result<R, E, S>(staged: Result<Option<R>, E>, session: S) -> Result<Option<R>, (S, E)> {
        match staged {
            Ok(rows) => Ok(rows),
            Err(reason) => Err((session, reason)),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.1 == 1,
            match current {
                Some(floor) => out.0 == floor,
                None => out.0 == empty,
            },
    ))]
    pub(super) fn submission_floor<F>(current: Option<F>, empty: F) -> (F, usize) {
        let floor = match current {
            Some(floor) => floor,
            None => empty,
        };
        (floor, 1)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match reply {
            Ok(submitted) => out == Ok(submitted),
            Err(reason) => out == Err((reason, observer)),
        },
    ))]
    pub(super) fn submission_report<T, E, O>(reply: Result<T, E>, observer: Option<O>) -> Result<T, (E, Option<O>)> {
        match reply {
            Ok(submitted) => Ok(submitted),
            Err(reason) => Err((reason, observer)),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match declared {
            Some(options) => out == options,
            None => out == defaults,
        },
    ))]
    pub(super) fn read_options<T>(declared: Option<T>, defaults: T) -> T {
        match declared {
            Some(options) => options,
            None => defaults,
        }
    }
}

use phase::ReadPin;
use transaction_step::{Opening, PinInstall, ReadSource, Retention};
use session_state_step::{
    CharacteristicsTarget, SettingsPlan,
    PinFetchAction, ReadBasisDispatch,
    characteristics_is_noop,
    characteristics_needs_live_clock, characteristics_target,
    effective_async_flag,
    executes_as_autocommit,
    submit_needs_default_tz,
};
pub use crate::txn::basis::FailedBy;
pub use phase::{FailedTxn, ReadTxn, TxnState, WriteTxn};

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
        let reservation = memory.reserve(session_state_step::retained_bytes(value.capacity()).ok_or_else(allocation_overflow)?)?;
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
        let entry_bytes = std::mem::size_of::<([u8; 16], rtdb_storage_encoding::coord::Version)>() + 64;
        let bytes = session_state_step::floor_bytes(value.len(), additional, entry_bytes).ok_or_else(allocation_overflow)?;
        Ok(Self { value, _reservation: memory.reserve(bytes)? })
    }
}

impl SessionSettingsHandle {
    /// Whether `session`'s settings are still the ones this handle was taken from.
    pub fn matches(&self, session: &SessionState) -> bool {
        transaction_step::settings_match(self.0.upgrade().map(|settings| Arc::ptr_eq(&settings, &session.settings)))
    }
}

const IMAGE_REQUIRES_IDLE: rtdb_value::error::Code = public::TRANSACTION_CHARACTERISTICS_FIXED.named("rtdb.session/image-requires-idle");
struct BufferedOperation<O> { operation: O, _reservation: Arc<MemoryReservation> }
struct DmlBuffer<O> { operations: Vec<BufferedOperation<O>> }
type WriteBuffer = DmlBuffer<SessionWrites<TxOp>>;
impl<O> Default for DmlBuffer<O> {
    fn default() -> Self { Self { operations: Vec::new() } }
}
impl<O: ScheduledWrite> DmlBuffer<O> {
    fn append(&mut self, operation: O, memory: &Arc<MemoryBudget>) -> Result<()> {
        let payload = operation.operation().retained_bytes(allocation_overflow)?;
        let bytes = session_state_step::buffered_bytes(payload, std::mem::size_of::<BufferedOperation<O>>()).ok_or_else(allocation_overflow)?;
        let reservation = memory.reserve(bytes)?;
        let operation = transaction_step::append_operation(self.operations.last_mut(), operation, |entry, next| {
            entry.operation.append_sql(next)
        })?;
        if let Some((operation, reservation)) = transaction_step::buffer_entry(operation, reservation) {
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
        match transaction_step::opening_phase(scope.access) {
            Opening::DeclareRead => Self::reading(ReadPin::Declared(ReadOptions::default()), scope),
            Opening::BeginWrite => Self::writing(scope),
            Opening::AwaitStatement => Self::reading(ReadPin::Undeclared, scope),
        }
    }
    fn reading(pin: ReadPin, scope: Scope) -> Self { Self::Reading(ReadTxn { pin, scope }) }
    fn read_source(&self) -> ReadSource<&ReadOptions, &RetainedBasis, &OpenWrite> {
        match self {
            Self::Reading(ReadTxn { pin: ReadPin::Declared(options), .. }) => ReadSource::Declared(options),
            Self::Reading(ReadTxn { pin: ReadPin::Pinned { basis, .. }, .. }) => ReadSource::Pinned(basis),
            Self::Writing(WriteTxn { open: Some(open), .. }) => ReadSource::Staged(open),
            Self::Idle | Self::Failed(_) | Self::Reading(ReadTxn { pin: ReadPin::Undeclared, .. })
                | Self::Writing(WriteTxn { open: None, .. }) => ReadSource::Fresh,
        }
    }
    fn take_for_commit(&mut self) -> transaction_step::Taken<ReadTxn, Scope, WriteTxn> {
        use transaction_step::Taken;
        match std::mem::take(self) {
            Self::Idle => Taken::Idle,
            Self::Reading(tx) => Taken::Read(tx),
            Self::Failed(tx) => Taken::Failed(tx.scope),
            Self::Writing(tx) => Taken::Write(tx),
        }
    }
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
        let mut bytes = session_state_step::basis_bytes(
            basis.timezone.capacity(), basis.resume_token.as_ref().map_or(0, String::capacity),
        ).and_then(|bytes| basis.search_path.iter().try_fold(bytes, |bytes, schema| {
            session_state_step::schema_bytes(bytes, schema.capacity(), std::mem::size_of::<String>())
        })).ok_or_else(allocation_overflow)?;
        for (name, values) in &basis.snapshot.databases {
            bytes = session_state_step::snapshot_bytes(
                bytes, name.capacity(), values.capacity(), std::mem::size_of::<Option<Instant>>(),
            ).ok_or_else(allocation_overflow)?;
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

fn write_refusal(reason: transaction_step::WriteRefusal) -> Anomaly {
    let message = transaction_step::refusal_message(
        reason,
        "Cannot write with a pinned CLOCK_TIME",
        "Cannot write: the transactions of this session are set to READ ONLY",
        "Cannot write in a read-only transaction",
    );
    Anomaly::from_code(crate::errors::READ_ONLY_TX, message)
}

fn read_only() -> Anomaly { write_refusal(transaction_step::WriteRefusal::TransactionReadOnly) }

/// Refuses what a transaction of this access would write.
fn require_access(scope: &Scope) -> Result<()> {
    transaction_step::write_access(scope.access).map_err(|()| read_only())
}

fn declaration(access: &Option<AccessSettings>) -> Declares {
    match access {
        None => Declares::Zone,
        Some(AccessSettings::ReadOnly(_)) => Declares::ReadOnly,
        Some(AccessSettings::ReadWrite(settings)) => Declares::ReadWrite { keyed: settings.key.is_some() },
    }
}

/// Refuses a statement whose session asks for more than the snapshot of its open transaction holds. The snapshot stays as
/// it is, so only a new transaction can answer, as after a serialization failure.
fn require_seen(basis: QueryBasis<QueryCapture<Database>>) -> Result<QueryBasis<QueryCapture<Database>>> {
    let Some((capture, floor)) = session_state_step::capture_check(basis.capture.as_ref(), basis.await_floor) else { return Ok(basis) };
    transaction_step::snapshot_access(capture.floor_held(floor), || {
        Anomaly::from_code(crate::errors::SERIALIZATION_FAILURE,
            "The snapshot of this transaction is older than the await token of the session. Roll the transaction back and start it again")
    })?;
    Ok(basis)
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
        let plan = session_state_step::settings_plan(
            next == self.settings.settings, next.database() == self.database(), self.txn.is_open(), self.unit.is_some(),
        ).map_err(|()| Anomaly::from_code(crate::errors::INVALID_TRANSACTION_OPTION,
            "The session database can change only while its transaction is idle"))?;
        let placement = match plan {
            SettingsPlan::Keep => return Ok(()),
            SettingsPlan::Replace => None,
            SettingsPlan::Rebind => Some(self.service.rebind(next.database())?),
        };
        let charge = HeldSettings::charge(next, self.service.memory());
        install_step::charged_settings(&mut self.settings, &mut self.service, charge, placement)
    }
    /// What the open transaction holds of the settings and its access, or what one that begins now takes.
    fn scope(&self) -> Scope {
        let open = self.txn.scope();
        let access = has_access(open.map(|scope| scope.access), self.clock().is_fixed(), self.set_read_only());
        match open {
            Some(scope) => Scope { access, ..scope.clone() },
            None => {
                let before = session_state_step::rollback_baseline(self.unit.as_ref(), &self.settings);
                Scope { before: Arc::clone(before), timezone: None, access, key_open: false }
            }
        }
    }
    /// Starts an implicit transaction with the statement that runs next, unless one or an explicit one is under way. Until
    /// [`Self::end_unit`] or a commit, a failure and a rollback also put back what its statements set before the
    /// transaction itself opened.
    pub fn begin_unit(&mut self) {
        if session_state_step::start_unit(self.txn.is_open(), self.unit.is_some()) {
            self.unit = Some(Arc::clone(&self.settings));
        }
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
        transaction_step::settings_delta(Arc::ptr_eq(&told.0, &self.settings), || {
            self.settings().changed_from(&told.0.settings)
        })
    }
    fn ensure_open(&self) -> Result<()> {
        session_state_step::connection_gate(self.cancellation.is_cancelled())
            .map_err(|()| Anomaly::from_code(crate::errors::CONNECTION_CANCELLED, "Connection was cancelled"))?;
        self.service.check_open()
    }
    /// Refreshes shared credentials on the caller's task before a protocol command.
    pub async fn revalidate(&self) -> Result<()> {
        self.ensure_open()?;
        let refresh = self.cancellation.run_until_cancelled(self.service.revalidate()).await;
        transaction_step::refresh_reply(refresh, || {
            Anomaly::from_code(crate::errors::CONNECTION_CANCELLED, "Connection was cancelled")
        })
    }
    /// The session's transaction.
    pub fn txn(&self) -> &TxnState { &self.txn }
    fn require_usable_transaction(&self) -> Result<()> {
        self.ensure_open()?;
        self.require_accepted(Asks::Work)
    }
    /// Refuses what a failed transaction does not accept.
    pub(crate) fn require_accepted(&self, asks: Asks) -> Result<()> {
        transaction_step::request_access(self.txn.failed_by(), asks, self.key_open()).map_err(|(cause, key)| {
            let error = transaction_step::failure_reason(cause, crate::restart::superseded, || {
                Anomaly::from_code(crate::errors::TX_FAILED, "current transaction is aborted, commands ignored until ROLLBACK is received")
            });
            error.with_key(key)
        })
    }
    /// Whether the end of the open transaction is answered as a mere rollback: it has failed and its client was told. Under a
    /// client key it is an error that leaves open whether an earlier transaction of that key was applied.
    pub fn failure_is_told(&self) -> bool {
        transaction_step::told_failure(self.txn.failed_by(), self.key_open())
    }
    fn key_open(&self) -> bool { session_state_step::unresolved_key(self.txn.scope().map(|scope| scope.key_open)) }
    /// What is known of the key of the open transaction, whose commit was not sent.
    fn key_unasked(&self) -> Key {
        transaction_step::scope_key(self.txn.scope().map(|scope| scope.key_open))
    }
    pub fn database(&self) -> &str { self.settings().database() }
    pub fn set_database(&mut self, database: impl rtdb_value::error::Wording) -> Result<()> {
        let next = self.settings().clone().with_database(database);
        self.replace_settings(next)
    }
    /// The name the session's statements are observed under: its application name, `XTDB` when it set none.
    pub fn application_name(&self) -> &str { transaction_step::application_name(self.settings().application_name()) }
    pub fn set_application_name(&mut self, name: impl rtdb_value::error::Wording) -> Result<()> {
        let next = self.settings().clone().with_application_name(Some(name.worded()));
        self.replace_settings(next)
    }
    pub fn user(&self) -> Option<&str> { self.service.user() }
    /// Whom a statement that begins now runs for, and where it looks its names up.
    pub(crate) fn asker(&self) -> rtdb_lang::Asker { rtdb_lang::Asker::new(self.user(), self.settings().search_path()) }
    /// Whether a setting asks for the rights that the session has.
    fn names_own_user(&self, name: &str, value: &str) -> bool {
        session_state_step::own_identity(is_identity(name), self.user() == Some(value))
    }
    pub fn auto_commit(&self) -> bool { self.auto_commit }
    pub fn effective_timezone(&self) -> &str {
        let zone = self.txn.scope().map(|scope| scope.timezone.as_deref());
        transaction_step::effective_zone(zone, self.settings().timezone())
    }
    pub fn session_timezone(&self) -> &str { self.settings().timezone() }
    pub fn effective_read_floor(&self) -> Option<&ReadFloor> {
        session_state_step::read_floor(self.txn.await_floor(), self.read_floor.as_ref()).map(|floor| &floor.value)
    }
    pub fn effective_await_token(&self) -> Result<Option<String>> {
        self.service.require_progress_authority()?;
        transaction_step::encoded_floor(self.effective_read_floor(), |floor| self.service.encode_await_token(floor))
    }
    /// The floor that another session of the same client starts from.
    pub async fn handed_read_floor(&mut self) -> Result<Option<ReadFloor>> {
        let Some(floor) = self.effective_read_floor().cloned() else { return Ok(None) };
        let kept = self.service.check_floor_kept(&floor, &self.work).await;
        transaction_step::handed_floor(floor, self.told_undone_floor(kept))
    }
    /// Admits a query of the session at `basis`, against `database` or else the session's own.
    pub(crate) async fn query_admission(
        &mut self, database: Option<&str>, basis: &QueryBasis<QueryCapture<Database>>, selector: Option<ReadSelector>,
        cancellation: &CancellationToken,
    ) -> Result<QueryAdmission> {
        let database = transaction_step::session_default(database, || self.database());
        let admission = self.service.query_admission_at_cut(database, basis, selector, self.application_name(), cancellation).await;
        let read = self.told_undone_floor(admission)?;
        Ok(read.with_traffic_lane(self.settings().traffic_lane()?))
    }
    /// Lets go of the session's floor in its database once `read` was refused because a restore undid it. The client is told
    /// of the restore once, and its next read sees the restored history.
    fn told_undone_floor<T>(&mut self, read: Result<T>) -> Result<T> {
        let Some((refusal, held)) = session_state_step::undo_candidate(read.as_ref(), self.read_floor.as_ref()) else {
            return read;
        };
        // A floor that cannot be placed stays: the client then hears of the restore again, and loses no floor by it.
        let placement = self.service.placed_floor(&held.value);
        let Some(floor) = transaction_step::released_cut(placement, |cut| names_undone(refusal, cut)) else { return read };
        let mut kept = held.value.clone();
        kept.forget(&floor.database_id());
        self.read_floor = transaction_step::charge_floor(kept.is_empty(), kept, |floor| {
            HeldReadFloor::charge(floor, self.service.memory())
        })?;
        read
    }
    /// What the writer decided of the last transaction that this session sent. None if its outcome is not known.
    pub fn last_submitted(&self) -> Option<&TransactionResult> { self.last_submitted.as_ref() }
    pub fn cancellation(&self) -> &CancellationToken { &self.cancellation }
    /// What a statement of the session runs under.
    pub fn work(&self) -> &CancellationToken { &self.work }
    /// Lets the session go on after the time of a statement has run out.
    pub fn renew_work(&mut self) {
        if let Some(child) = transaction_step::renewed_work(self.work.is_cancelled(), || self.cancellation.child_token()) {
            self.work = child;
        }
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
        let floor = transaction_step::decoded_floor(token.as_deref().map(|token| self.service.decode_await_token(token)))?;
        self.set_read_floor(floor)
    }
    pub fn set_read_floor(&mut self, floor: Option<ReadFloor>) -> Result<()> {
        self.ensure_open()?;
        let floor = session_state_step::floor_update(floor.map(|floor| (floor, self.service.require_progress_authority())))?;
        let charge = floor.map(|floor| HeldReadFloor::charge(floor, self.service.memory()));
        install_step::charged_floor(&mut self.read_floor, charge)
    }
    pub fn set_session_characteristics(&mut self, access: Option<AccessMode>) -> Result<()> {
        let next = self.settings().clone().with_default_access(access);
        self.replace_settings(next)
    }
    pub fn set_clock(&mut self, clock: SessionClock) -> Result<()> {
        transaction_step::idle_result(self.ensure_open(), self.txn.is_open(), || {
            Anomaly::from_code(crate::errors::CLOCK_TIME_IN_TRANSACTION, "SET CLOCK_TIME requires an idle session")
        })?;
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
        let value = match transaction_step::parameter_target(name.eq_ignore_ascii_case("timezone"), value, || {
            self.initial.settings.timezone().to_owned()
        }) {
            transaction_step::Parameter::Zone(zone) => return self.set_timezone(zone),
            transaction_step::Parameter::Setting(value) => value,
        };
        let value = session_state_step::parameter_override(value.map(|value| {
            let own = self.names_own_user(name, &value);
            (value, own)
        }));
        let next = self.settings().clone().set(name, value.as_deref(), &self.initial.settings)?;
        self.replace_settings(next)
    }
    /// Keeps what the server says of itself or of the connection ([`SessionSettings::is_fact`]).
    pub fn set_fact(&mut self, name: &str, value: &str) -> Result<()> {
        let next = self.settings().clone().with_fact(name, value);
        self.replace_settings(next)
    }
    /// Applies what one message of the client states whole, or refuses it and changes nothing; `database` is the
    /// catalog its database resolved to.
    pub fn apply_settings(&mut self, mut update: crate::settings::SettingsUpdate, database: Option<String>) -> Result<()> {
        self.require_usable_transaction()?;
        let named_zone = update.timezone.is_some();
        update.user_gucs.retain(|name, value| !self.names_own_user(name, value));
        let next = self.settings().applying(update, database)?;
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
        use session_state_step::SettingsChange;
        match session_state_step::settings_change(next.clock() != self.clock(), self.txn.is_open(), named_zone) {
            SettingsChange::RefuseClock => Err(Anomaly::from_code(crate::errors::CLOCK_TIME_IN_TRANSACTION, "SET CLOCK_TIME requires an idle session")),
            SettingsChange::CheckZone => self.replace_zoned(next),
            SettingsChange::Apply => self.replace_settings(next),
        }
    }
    /// Replaces the settings by some that name their time zone, which an open transaction then follows.
    fn replace_zoned(&mut self, next: SessionSettings) -> Result<()> {
        transaction_step::zone_change(self.txn.stands()).map_err(|()| fixed_timezone())?;
        self.replace_settings(next)?;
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
        session_state_step::image_gate(self.txn.is_open()).map_err(|()| {
            Anomaly::from_code(IMAGE_REQUIRES_IDLE, "A session image can only be taken of an idle session")
        })?;
        let prepared = self.sql_preparations.iter().map(|(name, statement)| {
            (name.clone(), statement.image().clone())
        }).collect();
        Ok(SessionImage {
            settings: self.settings().clone(),
            read_floor: session_state_step::portable_floor(self.service.require_progress_authority().is_ok(), self.read_floor.as_ref())
                .map_or_else(ReadFloor::default, |floor| floor.value.clone()),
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
        session_state_step::image_gate(self.txn.is_open()).map_err(|()| {
            Anomaly::from_code(IMAGE_REQUIRES_IDLE, "A session image can only be restored into an idle session")
        })?;
        let SessionImage { settings, mut read_floor, prepared } = image;
        transaction_step::restore_progress(read_floor.is_empty(), || self.service.require_progress_authority())?;
        let timezone = settings.timezone().to_owned();
        let settings = settings.with_database(self.settings().database()).with_timezone(&timezone)?;
        if let Some(current) = &self.read_floor { read_floor.merge(&current.value); }
        let read_floor = transaction_step::charge_floor(read_floor.is_empty(), read_floor, |floor| {
            HeldReadFloor::charge(floor, self.service.memory())
        })?;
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
    fn set_read_only(&self) -> Option<bool> { transaction_step::default_read_only(self.settings().default_access()) }
    fn lone_access(&self, work: Lone) -> Result<Opens> {
        transaction_step::lone_permission(work, self.clock().is_fixed(), self.set_read_only()).map_err(write_refusal)
    }
    /// Refuses a write under a pinned clock, in a read-only transaction, and outside a transaction where the session set its
    /// transactions to read-only.
    pub fn require_write(&self) -> Result<()> {
        let current = self.txn.scope().map(|scope| scope.access);
        transaction_step::write_permission(current, self.clock().is_fixed(), self.set_read_only()).map_err(write_refusal)
    }
    /// Whether the open transaction is read-only, or else one that begins now: `SHOW transaction_read_only`.
    pub(crate) fn shows_read_only(&self) -> bool {
        transaction_step::visible_read_only(self.txn.is_open(), self.txn.is_read_only(), self.clock().is_fixed(), self.set_read_only())
    }
    pub fn check_begin(&self) -> Result<()> {
        transaction_step::idle_result(self.require_usable_transaction(), self.txn.is_open(), || {
            Anomaly::from_code(crate::errors::TX_ALREADY_OPEN, "transaction already started")
        })
    }
    pub fn begin_with(&mut self, settings: TransactionSettings) -> Result<()> {
        let left = self.key_left_by(&settings);
        self.begin().map_err(|error| error.with_key(left))?;
        transaction_step::begin_result(self.set_transaction(settings), self).map_err(|(session, error)| {
            session.abandon();
            error
        })
    }
    pub fn set_transaction(&mut self, settings: TransactionSettings) -> Result<()> {
        let left = self.key_left_by(&settings);
        self.set_characteristics(settings).map_err(|error| error.with_key(left))
    }
    /// What a refusal of `settings` says of the key that they name, or else of the open transaction's.
    fn key_left_by(&self, settings: &TransactionSettings) -> Key {
        transaction_step::refusal_key(declaration(&settings.access), self.key_open())
    }
    fn check_characteristics_shape(&self, access: &Option<AccessSettings>) -> Result<()> {
        let to = declaration(access);
        let fixed = "SET TRANSACTION must be called before any query or write";
        transaction_step::characteristic_access(self.txn.stands(), self.auto_commit, to, (
            (crate::errors::SET_TRANSACTION_OUTSIDE_TX, "SET TRANSACTION can only be used in a transaction"),
            (CHARACTERISTICS_FIXED, fixed),
            (LATE_KEY, fixed),
            (KEYED_READ_ONLY, "A transaction declared with a retry key cannot be made READ ONLY"),
        )).map_err(|(code, message)| Anomaly::from_code(code, message))
    }
    fn updated_scope_for_characteristics(&self, settings: &TransactionSettings, memory: &Arc<MemoryBudget>) -> Result<Scope> {
        let mut scope = self.scope();
        (scope.access, scope.key_open) = transaction_step::scope_access(scope.access, scope.key_open, declaration(&settings.access));
        let zone = transaction_step::retention(&settings.timezone, scope.timezone);
        scope.timezone = transaction_step::retain_with(zone, |timezone| {
            RetainedText::new(rtdb_lang::normalize_timezone(timezone)?, memory)
        })?;
        Ok(scope)
    }
    fn build_read_only_txn(&self, settings: &crate::session::ReadOnlySettings, scope: Scope, memory: &Arc<MemoryBudget>) -> Result<TxnState> {
        let declared = transaction_step::declared_options(self.txn.read_source());
        let old = install_step::read_options(declared.cloned(), ReadOptions::default());
        let floor = transaction_step::retention(&settings.await_token, old.await_floor);
        let await_floor = transaction_step::retain_with(floor, |token| {
            HeldReadFloor::charge(self.service.decode_await_token(token)?, memory)
        })?;
        let options = ReadOptions {
            snapshot_token: update_text(&settings.snapshot_token, &old.snapshot_token, memory)?,
            snapshot_time: settings.snapshot_time.apply(&old.snapshot_time),
            clock_time: settings.clock_time.apply(&old.clock_time),
            await_floor,
        };
        Ok(TxnState::reading(ReadPin::Declared(options), scope))
    }
    fn build_read_write_txn(&self, settings: &crate::session::ReadWriteSettings, scope: Scope) -> TxnState {
        let writing = match &self.txn {
            TxnState::Writing(tx) => Some((tx.options.clone(), tx.key.clone())),
            _ => None,
        };
        let (old, key) = transaction_step::write_settings(writing, WriteOptions::default(), settings.key.clone());
        let asynchronous = effective_async_flag(settings.asynchronous.apply(&Some(old.asynchronous)));
        TxnState::Writing(WriteTxn {
            key,
            buffer: DmlBuffer::default(),
            options: WriteOptions {
                system_time: settings.system_time.apply(&old.system_time),
                user_metadata: settings.user_metadata.apply(&old.user_metadata),
                asynchronous,
            },
            open: None,
            scope,
        })
    }
    fn apply_characteristics_txn(&mut self, settings: &TransactionSettings, scope: Scope, memory: &Arc<MemoryBudget>) -> Result<()> {
        let next = match &settings.access {
            None => None,
            Some(AccessSettings::ReadOnly(ro)) => Some(self.build_read_only_txn(ro, scope.clone(), memory)?),
            Some(AccessSettings::ReadWrite(rw)) => Some(self.build_read_write_txn(rw, scope.clone())),
        };
        match characteristics_target(next.is_some(), self.txn.scope().is_some()) {
            CharacteristicsTarget::ReplaceTxn => if let Some(next) = next { self.txn = next; },
            CharacteristicsTarget::UpdateScope => if let Some(current) = self.txn.scope_mut() { *current = scope; },
            CharacteristicsTarget::OpenFromScope => self.txn = TxnState::opened(scope),
        }
        Ok(())
    }
    fn set_characteristics(&mut self, settings: TransactionSettings) -> Result<()> {
        self.ensure_open()?;
        if characteristics_needs_live_clock(matches!(&settings.access, Some(AccessSettings::ReadWrite(_)))) {
            self.require_live_clock()?;
        }
        if characteristics_is_noop(settings.access.is_some(), settings.timezone.is_unchanged()) { return Ok(()); }
        self.check_characteristics_shape(&settings.access)?;
        let memory = Arc::clone(self.service.memory());
        let scope = self.updated_scope_for_characteristics(&settings, &memory)?;
        self.apply_characteristics_txn(&settings, scope, &memory)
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
        match session_state_step::statement_failure(self.txn.is_open()) {
            session_state_step::StatementFailure::FailTransaction => self.txn.fail(FailedBy::Statement),
            session_state_step::StatementFailure::AbandonUnit => self.abandon(),
        }
    }
    /// Fails the open transaction by `error` of a write, which the client is told as this returns it. A client that repeats a
    /// transaction whose write always fails would never come to the commit that asks for its key, so the key is looked up here.
    async fn failed_by(&mut self, error: Anomaly) -> Anomaly {
        let told = self.watch.of_transaction(error);
        let writer = match &self.txn { TxnState::Writing(tx) => Some(tx.key()), _ => None };
        let key = transaction_step::writer_key(writer).cloned();
        self.txn.fail(FailedBy::Statement);
        let Some(key) = key else { return told };
        let looked = self.service.look_key_up(self.database(), key, &self.work).await;
        let (found, recorded) = classify_looked_up_key(looked);
        let scope = self.txn.scope_mut();
        let (unresolved, key, report) = transaction_step::failed_key(scope.is_some(), found, recorded);
        if let Some(scope) = scope { scope.key_open = unresolved; }
        let told = told.with_key(key);
        transaction_step::recorded_error(told, report, |error, at| {
            error.with_context("recorded-tx-id", at.tx_id.0.into())
        })
    }
    fn held_read(&self) -> Option<&Arc<HeldTransactionRead<Database>>> {
        use transaction_step::HeldSource;
        match transaction_step::held_source(self.txn.read_source())? {
            HeldSource::Pinned(basis) => basis.held.as_ref(),
            HeldSource::Staged(open) => Some(open.held_read()),
        }
    }
    /// When the read the open transaction keeps between statements must be judged again ([`Self::judge_held_read`]).
    pub fn held_read_judged_until(&self) -> Option<bijection_effects::Tick> {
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
        let judgement = match self.held_read() {
            Some(held) => Some(held.judge(&self.cancellation).await),
            None => None,
        };
        if let Some(cause) = transaction_step::snapshot_failure(judgement) { self.txn.fail(cause); }
    }
    pub fn rollback_tx(&mut self) -> Result<()> { self.ensure_open()?; self.abandon(); Ok(()) }
    pub fn rollback(&mut self) -> Result<()> {
        session_state_step::manual_end(self.auto_commit)
            .map_err(|()| Anomaly::from_code(crate::errors::ROLLBACK_IN_AUTOCOMMIT, "Cannot rollback when autoCommit is enabled"))?;
        self.rollback_tx()
    }
    pub fn reset(&mut self) -> Result<()> {
        transaction_step::idle_result(self.ensure_open(), self.txn.is_open(), || {
            Anomaly::from_code(crate::errors::DISCARD_IN_TX, "DISCARD ALL cannot run inside a transaction block")
        })?;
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
        if session_state_step::commit_before_switch(self.auto_commit, enabled) {
            self.commit_tx(None).await?.applied()?;
        }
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

    async fn resolve_pin_clock(&self, options: &ReadOptions) -> Result<(Option<Instant>, Instant)> {
        if let Some(times) = session_state_step::pinned_times(self.clock_time(), options.clock_time) {
            return Ok(times);
        }
        let sampled = self.work.run_until_cancelled(self.service.fresh_query_instant()).await;
        transaction_step::clock_reply(sampled, || {
            Anomaly::from_code(rtdb_lang::errors::CANCELLED, "Snapshot admission was cancelled")
        })
    }

    async fn fetch_pin_snapshot(
        &self, options: &ReadOptions, explicit_clock: bool, current_time: Instant, await_floor: Option<Cut>, prepare_only: bool,
    ) -> Result<(TimeBasis, Option<QueryCapture<Database>>)> {
        match transaction_step::snapshot_fetch(options.snapshot_token.is_some(), options.snapshot_time.is_some(), explicit_clock, prepare_only) {
            PinFetchAction::TokenOnly => Ok((TimeBasis::default(), None)),
            PinFetchAction::FreshPrepare { default_sql_clock } => {
                self.service.fresh_prepare_basis(session_state_step::default_sql_instant(default_sql_clock, current_time), await_floor, &self.work).await
            }
            PinFetchAction::FreshSnapshot { default_sql_clock } => {
                self.service.fresh_snapshot_basis(session_state_step::default_sql_instant(default_sql_clock, current_time), &self.work).await
            }
        }
    }

    async fn pin_mode(&self, options: &ReadOptions, prepare_only: bool) -> Result<QueryBasis<QueryCapture<Database>>> {
        let floor = session_state_step::read_floor(options.await_floor.as_ref(), self.read_floor.as_ref()).map(|floor| &floor.value);
        let await_floor = session_state_step::pin_floor(floor.map(|floor| self.service.placed_floor(floor)))?;
        let (explicit_clock, current_time) = self.resolve_pin_clock(options).await?;
        let (snapshot, capture) = self.fetch_pin_snapshot(options, explicit_clock.is_some(), current_time, await_floor, prepare_only).await?;
        check_capture_not_undone(&capture, await_floor)?;
        let resume_token = options.snapshot_token.as_ref().map(|token| token.to_string());
        let current_time = statement_clock_instant(explicit_clock, current_time, &capture);
        Ok(QueryBasis { snapshot, capture, resume_token, await_floor, snapshot_time: options.snapshot_time, current_time, timezone: self.effective_timezone().to_owned(), search_path: self.settings().search_path().to_vec() })
    }
    /// The snapshot that a read-only transaction keeps, for a statement that must see the floor the session has now.
    fn at_pinned(&self, basis: &QueryBasis<QueryCapture<Database>>, timezone: String) -> Result<QueryBasis<QueryCapture<Database>>> {
        let await_floor = session_state_step::pin_floor(self.effective_read_floor().map(|floor| self.service.placed_floor(floor)))?;
        require_seen(QueryBasis { await_floor, timezone, search_path: self.settings().search_path().to_vec(), ..basis.clone() })
    }
    pub async fn read_basis(&mut self) -> Result<QueryBasis<QueryCapture<Database>>> {
        let basis = self.opened_read_basis().await;
        self.told_undone_floor(basis)
    }
    fn retain_fixed_pin(&mut self, basis: &QueryBasis<QueryCapture<Database>>, judgement: HeldJudgement, options: ReadOptions, is_fixed: bool) -> Result<()> {
        let Some(target) = transaction_step::pin_install(is_fixed, self.txn.is_open(), options.await_floor) else { return Ok(()) };
        let retained = RetainedBasis::copy(basis, judgement, self.service.memory())?;
        match target {
            PinInstall::Open => self.txn = TxnState::reading(ReadPin::Pinned { basis: retained, await_floor: None }, self.scope()),
            PinInstall::Update(await_floor) => if let TxnState::Reading(tx) = &mut self.txn { tx.pin = ReadPin::Pinned { basis: retained, await_floor }; },
        }
        self.watch_transaction();
        Ok(())
    }
    async fn opened_read_basis(&mut self) -> Result<QueryBasis<QueryCapture<Database>>> {
        self.revalidate().await?;
        self.require_usable_transaction()?;
        if read_begins(self.txn.is_open(), self.auto_commit, self.scope().access) { self.txn = TxnState::opened(self.scope()); }
        let (dispatch, fixed) = transaction_step::read_plan(self.txn.stands(), self.auto_commit);
        match dispatch {
            ReadBasisDispatch::ReadStaged => self.read_in_transaction().await,
            ReadBasisDispatch::ReusePinned => {
                let retained = transaction_step::require_pin(self.txn.read_source(), allocation_overflow)?;
                self.at_pinned(&retained.basis, self.effective_timezone().to_owned())
            }
            ReadBasisDispatch::PinFresh => {
                let declared = transaction_step::declared_options(self.txn.read_source());
                let options = install_step::read_options(declared.cloned(), ReadOptions::default());
                let judgement = HeldJudgement::new(self.service.monotonic());
                let basis = self.pin(&options).await?;
                self.retain_fixed_pin(&basis, judgement, options, fixed)?;
                Ok(basis)
            }
        }
    }
    pub async fn prepare_basis(&mut self) -> Result<QueryBasis<QueryCapture<Database>>> {
        let basis = self.opened_prepare_basis().await;
        self.told_undone_floor(basis)
    }
    async fn opened_prepare_basis(&self) -> Result<QueryBasis<QueryCapture<Database>>> {
        self.revalidate().await?;
        self.require_usable_transaction()?;
        use transaction_step::Preparation;
        match transaction_step::preparation(self.txn.read_source()) {
            Preparation::Fetch(options) => self.pin_mode(&install_step::read_options(options.cloned(), ReadOptions::default()), true).await,
            Preparation::PrepareStaged(open) => require_seen(open.prepare_basis(self.effective_timezone().to_owned(), self.settings().search_path().to_vec(), self.effective_read_floor())?),
            Preparation::Reuse(basis) => self.at_pinned(&basis.basis, self.effective_timezone().to_owned()),
        }
    }
    pub async fn unchecked_read_basis(&mut self) -> Result<QueryBasis<QueryCapture<Database>>> {
        let basis = self.opened_unchecked_basis().await;
        self.told_undone_floor(basis)
    }
    async fn opened_unchecked_basis(&mut self) -> Result<QueryBasis<QueryCapture<Database>>> {
        use transaction_step::UncheckedRead;
        let plan = transaction_step::unchecked_read(self.txn.stands());
        if matches!(plan, UncheckedRead::ReadOnly) {
            self.read_basis().await
        } else {
            self.revalidate().await?;
            self.require_usable_transaction()?;
            if matches!(plan, UncheckedRead::ConfirmStaged) {
                self.confirm_writing().await?;
                if let Some(open) = transaction_step::staged_writer(self.txn.read_source()) {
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
        if let Some(basis) = transaction_step::pinned_basis(self.txn.read_source()) {
            let mut basis = basis.basis.clone();
            basis.timezone = self.effective_timezone().to_owned();
            basis.search_path = self.settings().search_path().to_vec();
            return Ok(basis);
        }
        let current_time = transaction_step::session_default(self.clock_time(), || self.service.query_instant());
        Ok(QueryBasis { snapshot: self.service.snapshot_basis()?, capture: None, resume_token: None, await_floor: None, snapshot_time: None, current_time, timezone: self.effective_timezone().to_owned(), search_path: self.settings().search_path().to_vec() })
    }
    pub fn require_live_clock(&self) -> Result<()> {
        session_state_step::live_write_clock(self.clock().is_fixed())
            .map_err(|()| write_refusal(transaction_step::WriteRefusal::Pinned))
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
        if executes_as_autocommit(self.auto_commit, self.txn.is_open()) {
            let options = SubmitOptions { default_tz: self.settings().timezone().to_owned(), ..SubmitOptions::default() };
            let result = self.submit_to(self.database().to_owned(), operation.single(), options, CommitMode::Sync, None, self.commit_key(None)).await
                .map_err(WriteEnd::into_anomaly)?.applied()?;
            return transaction_step::autocommit_result(result, || {
                Anomaly::from_code(crate::errors::COMMIT_MODE, "Synchronous submission returned no transaction result")
            });
        }
        self.stage_operation(operation, false).await?;
        Ok(None)
    }

    pub(crate) async fn stage_bound_returning(
        &mut self, statement: &crate::PreparedSql, arguments: Option<crate::BoundSqlArguments>,
    ) -> Result<rtdb_tx_contract::returned_rows::ReturnedRows> {
        let staged = self.stage_returning(statement, arguments).await;
        staged.map_err(|error| error.with_key(self.key_unasked()))
    }

    async fn stage_returning(
        &mut self, statement: &crate::PreparedSql, arguments: Option<crate::BoundSqlArguments>,
    ) -> Result<rtdb_tx_contract::returned_rows::ReturnedRows> {
        let has_schema = statement.prepared_schema().is_some();
        let check = |key| transaction_step::returning_permission(
            has_schema, key, "Prepared statement has no RETURNING result",
            "RETURNING requires a transaction without a client retry key",
        ).map_err(|message| Anomaly::from_code(crate::errors::STATEMENT_KIND, message));
        check(None)?;
        let operation = statement.scheduled_dml(arguments.map(crate::BoundSqlArguments::into_arguments), self.effective_timezone())?;
        self.revalidate().await?;
        self.service.require_writable()?;
        self.require_usable_transaction()?;
        self.require_write()?;
        let writer = match &self.txn {
            TxnState::Writing(tx) => Some(tx.key()),
            TxnState::Idle | TxnState::Reading(_) | TxnState::Failed(_) => None,
        };
        check(transaction_step::writer_key(writer))?;
        let rows = self.stage_operation(operation, true).await?;
        transaction_step::returning_rows(rows, "The write did not produce its RETURNING result")
            .map_err(|message| Anomaly::from_code(crate::errors::TRANSACTION_STATE, message))
    }

    /// Stages `operation` in the open transaction. A write that fails or is stopped half way fails the transaction, the first
    /// one too: no later commit may answer for a write that is missing from it.
    async fn stage_operation(
        &mut self, operation: SessionWrites<TxOp>, returning: bool,
    ) -> Result<Option<rtdb_tx_contract::returned_rows::ReturnedRows>> {
        let scope = self.scope();
        match transaction_step::stage_access(scope.access, self.txn.stands()) {
            Stage::Begins => self.txn = TxnState::writing(scope),
            Stage::Continues => {}
            Stage::ReadOnly => return Err(read_only()),
        }
        let mut staging = Staging { state: self, under_way: true };
        let staged = staging.state.stage_whole(operation, returning).await;
        let told = match install_step::staged_result(staged, &mut *staging.state) {
            Ok(rows) => Ok(rows),
            Err((session, error)) => Err(session.failed_by(error).await),
        };
        staging.under_way = false;
        told
    }

    async fn apply_staged_once(
        &mut self, operation: &TxOp, returning: bool,
    ) -> Result<Option<rtdb_tx_contract::returned_rows::ReturnedRows>> {
        use transaction_step::Application;
        let action = transaction_step::staged_application(self.txn.stands(), returning);
        let writer = match &mut self.txn {
            TxnState::Writing(tx) => tx.open.as_mut(),
            TxnState::Idle | TxnState::Reading(_) | TxnState::Failed(_) => None,
        };
        match transaction_step::application(action, writer) {
            Application::Stopped => Err(Anomaly::from_code(crate::errors::TRANSACTION_STATE, "A write transaction stopped writing")),
            Application::MissingWriter => Err(Anomaly::from_code(crate::errors::TRANSACTION_STATE, "RETURNING requires a staged write")),
            Application::Buffered => Ok(None),
            Application::Returning(open) => open.apply_returning(operation).await.map(Some),
            Application::Plain(open) => open.apply(operation.clone()).await.map(|()| None),
        }
    }

    async fn retry_staged_linearizable(&mut self, operation: &TxOp) -> Result<Option<rtdb_tx_contract::returned_rows::ReturnedRows>> {
        self.reopen_writing_linearizable().await?;
        self.apply_staged_once(operation, false).await
    }

    async fn stage_whole(
        &mut self, operation: SessionWrites<TxOp>, returning: bool,
    ) -> Result<Option<rtdb_tx_contract::returned_rows::ReturnedRows>> {
        self.service.admit_staged_erasure(self.database(), &operation, &self.work).await?;
        let memory = Arc::clone(self.service.memory());
        let confirmed_first = opens_confirmed(returning, may_draw(operation.operation()));
        if confirmed_first {
            self.confirm_writing().await?;
        } else {
            self.open_writing(WriteReadMode::Optimistic).await?;
        }
        let mut applied = self.apply_staged_once(operation.operation(), returning).await;
        if transaction_step::retry_staged(self.txn.stands(), confirmed_first, applied.is_err(), self.work.is_cancelled()) {
            applied = self.retry_staged_linearizable(operation.operation()).await;
        }
        let buffer = match &mut self.txn {
            TxnState::Writing(tx) => Some(&mut tx.buffer),
            TxnState::Idle | TxnState::Reading(_) | TxnState::Failed(_) => None,
        };
        let (buffer, rows) = transaction_step::buffer_after_apply(applied, buffer, || {
            Anomaly::from_code(crate::errors::TRANSACTION_STATE, "A write transaction stopped writing")
        })?;
        buffer.append(operation, &memory)?;
        Ok(rows)
    }
    /// Opens a read-write transaction's snapshot at its first statement, where the service resolves statements as they
    /// run.
    async fn open_writing(&mut self, mode: WriteReadMode) -> Result<()> {
        let unopened = match &self.txn {
            TxnState::Writing(WriteTxn { buffer, options, open: None, .. }) => Some((options, buffer.is_empty())),
            _ => None,
        };
        let Some(options) = session_state_step::first_write(unopened) else { return Ok(()) };
        let options = SubmitOptions {
            default_tz: self.effective_timezone().to_owned(), system_time: options.system_time,
            user: self.service.user().map(str::to_owned), user_metadata: None,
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
        let writing = match &mut self.txn {
            TxnState::Writing(tx) => Some(tx.open.as_mut()),
            _ => None,
        };
        let open = transaction_step::read_access(
            writing,
            (crate::errors::TRANSACTION_STATE, "A transaction read has no open transaction"),
            (crate::errors::QUERIES_IN_READ_WRITE_TX, "This read cannot be captured in a write transaction"),
        ).map_err(|(code, message)| Anomaly::from_code(code, message))?;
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
        let current = self.read_floor.as_ref().map(|floor| floor.value.clone());
        let (floor, additional) = install_step::submission_floor(current, ReadFloor::default());
        HeldReadFloor::reserve(floor, additional, self.service.memory())
    }
    /// Submits `operations` to `database`'s writer.
    async fn submit_to(&mut self, database: String, operations: SessionWrites<Vec<TxOp>>, mut options: SubmitOptions, mode: CommitMode, open: Option<OpenWrite>, commit: CommitKey) -> std::result::Result<CommitResult, WriteEnd> {
        let observer = self.service.execution_observer();
        use rtdb_observe::ExecutionTimer;
        let timer = transaction_step::commit_timer(mode, ExecutionTimer::TxSubmit, ExecutionTimer::TxExecute);
        let _sample = rtdb_observe::ExecutionSample::new(observer.clone(), timer);
        let next_floor = self.admit_submission(&database).await.map_err(|error| WriteEnd::before(error, unasked(commit.key.is_some())))?;
        self.watch.submits();
        options.user = self.service.user().map(str::to_owned);
        if submit_needs_default_tz(options.default_tz.is_empty()) { options.default_tz = self.settings().timezone().to_owned(); }
        // Until the reply is here the outcome is not known, also if this call is stopped while it waits.
        let earlier = self.last_submitted.take();
        let submitted = self.send_submission(&database, operations, options, open, commit).await;
        self.last_submitted = record_submit_decision(earlier, &submitted);
        let submitted = install_step::submission_report(submitted, observer.as_ref()).map_err(|(error, observer)| {
            record_tx_error(observer);
            error
        })?;
        Ok(self.finish_submission(submitted, mode, observer, next_floor)?)
    }
    async fn send_submission(&self, database: &str, operations: SessionWrites<Vec<TxOp>>, options: SubmitOptions, open: Option<OpenWrite>, commit: CommitKey) -> std::result::Result<SubmittedTx, WriteEnd> {
        match transaction_step::submission_route(open) {
            transaction_step::Submission::Commit(open) => self.service.commit_transaction(database, open, operations, options, commit, &self.work).await,
            transaction_step::Submission::Schedule => self.service.submit_scheduled(database, operations, options, commit, &self.work).await,
        }
    }
    /// The transaction and the read floor that the session keeps once its writer has decided a commit. A submission that
    /// failed ends before this step and leaves both, and the floor only rises.
    fn finish_submission(
        &mut self, submitted: SubmittedTx, mode: CommitMode, observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
        mut floor: HeldReadFloor,
    ) -> AfterApply<CommitResult> {
        if let Some(observer) = session_state_step::failure_observer(submitted.result.committed(), observer.as_ref()) {
            observer.record_error(rtdb_observe::ExecutionError::Transaction);
        }
        let position = session_state_step::submitted_position(submitted.tx_id().0).ok_or_else(|| {
            Anomaly::from_code(crate::errors::INVALID_READ_FLOOR, "A submitted transaction names a position before the log")
        })?;
        floor.value.advance(Cut::new(submitted.database.0, position));
        self.read_floor = Some(Arc::new(floor));
        Ok(transaction_step::commit_reply(mode, submitted))
    }
    async fn autonomous(&mut self, mut operations: Vec<TxOp>, options: AutonomousTxOptions, mode: CommitMode) -> Result<CommitResult> {
        transaction_step::idle_result(self.ensure_open(), self.txn.is_open(), || {
            Anomaly::from_code(crate::errors::TX_ALREADY_IN_PROGRESS, "Cannot submit a transaction while another is in progress on this connection - commit or roll back first")
        })?;
        self.require_write()?;
        let timezone = rtdb_lang::normalize_timezone(session_state_step::setting_or(options.default_timezone.as_deref(), self.settings().timezone()))?;
        let binding = self.sql_binding(&timezone);
        operations.iter_mut().for_each(|operation| operation.bind_sql(&binding));
        let database = transaction_step::session_default(options.database, || self.database().to_owned());
        let commit = self.commit_key(None);
        rtdb_budget::future::boxed_with(self, |this| this.submit_to(database, operations.into(),
            SubmitOptions { default_tz: timezone, system_time: options.system_time, user: None, user_metadata: options.user_metadata }, mode, None, commit)).await.map_err(WriteEnd::into_anomaly)
    }
    pub async fn submit_tx(&mut self, operations: Vec<TxOp>, options: AutonomousTxOptions) -> Result<SubmittedTx> {
        let reply = self.autonomous(operations, options, CommitMode::Async).await?;
        transaction_step::require_submission(reply, || {
            Anomaly::from_code(crate::errors::SUBMIT_RESULT, "Asynchronous submission returned no source position")
        })
    }
    pub async fn execute_tx(&mut self, operations: Vec<TxOp>, options: AutonomousTxOptions) -> Result<TransactionResult> {
        let reply = rtdb_budget::future::boxed_with(&mut *self, |this| this.autonomous(operations, options, CommitMode::Sync)).await?;
        transaction_step::require_execution(reply, || {
            Anomaly::from_code(crate::errors::EXECUTE_RESULT, "Synchronous execution returned no transaction result")
        })
    }

    /// Ends the transaction. A failed one is rolled back, and the caller is told that nothing was committed. The settings that
    /// the transaction made stay only if its writer says that it committed.
    pub async fn commit_tx(&mut self, mode: Option<CommitMode>) -> Result<CommitResult> {
        self.end_by_commit(mode).await.map_err(WriteEnd::into_anomaly)
    }

    async fn commit_write_txn(&mut self, tx: WriteTxn, mode: Option<CommitMode>, timezone: String, left: Key) -> std::result::Result<CommitResult, WriteEnd> {
        let WriteTxn { key, buffer, options, open, scope } = tx;
        let (before, now) = transaction_step::commit_access(require_access(&scope), scope.before, Arc::clone(&self.settings))
            .map_err(|(restore, refused)| {
                self.settings = restore;
                WriteEnd::before(refused, left)
            })?;
        let commit = self.commit_key(key);
        // A commit that is stopped while it waits for its writer keeps nothing either.
        self.settings = stand_after(Arc::clone(&before), Arc::clone(&now), Ended::Undecided);
        let resolved_mode = transaction_step::resolved_mode(mode, options.asynchronous);
        let (operations, reservations): (SessionWrites<Vec<TxOp>>, Vec<_>) = buffer.operations.into_iter().map(|entry| (entry.operation, entry._reservation)).unzip();
        let result = self.submit_to(self.database().to_owned(), operations, SubmitOptions {
            default_tz: timezone, system_time: options.system_time, user: None, user_metadata: options.user_metadata,
        }, resolved_mode, open, commit).await;
        drop(reservations);
        let committed = result.as_ref().ok().map(|decided| decided.committed());
        if let Some(settings) = transaction_step::decided_settings(before, now, committed) { self.settings = settings; }
        result
    }

    async fn end_by_commit(&mut self, mode: Option<CommitMode>) -> std::result::Result<CommitResult, WriteEnd> {
        let left = self.key_unasked();
        self.revalidate().await.map_err(|error| WriteEnd::before(error, left))?;
        let timezone = self.effective_timezone().to_owned();
        self.end_unit();
        let plan = transaction_step::commit_plan(self.txn.stands(), self.txn.failed_by());
        use transaction_step::CommitTarget;
        match transaction_step::commit_target(plan, self.txn.take_for_commit()) {
            CommitTarget::Empty => Ok(CommitResult::NoTransaction),
            CommitTarget::Finish(ReadTxn { scope, .. }) => {
                self.settings = stand_after(scope.before, Arc::clone(&self.settings), Ended::Read);
                Ok(CommitResult::NoTransaction)
            }
            CommitTarget::Overtaken(scope) => {
                self.settings = stand_after(scope.before, Arc::clone(&self.settings), Ended::RolledBack);
                Err(WriteEnd::before(crate::restart::superseded(), left))
            }
            CommitTarget::Aborted(scope) => {
                self.settings = stand_after(scope.before, Arc::clone(&self.settings), Ended::RolledBack);
                Err(WriteEnd::before(Anomaly::from_code(crate::errors::TX_FAILED, "The transaction had failed, so COMMIT rolled it back"), left))
            }
            CommitTarget::Submit(tx) => self.commit_write_txn(tx, mode, timezone, left).await,
            CommitTarget::Changed => Err(WriteEnd::before(Anomaly::from_code(crate::errors::TRANSACTION_STATE, "Transaction phase changed during commit"), left)),
        }
    }
    pub async fn commit(&mut self) -> Result<CommitResult> {
        session_state_step::manual_end(self.auto_commit)
            .map_err(|()| Anomaly::from_code(crate::errors::COMMIT_IN_AUTOCOMMIT, "Cannot commit when autoCommit is enabled"))?;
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
    fn drop(&mut self) {
        if let Some(state) = transaction_step::interrupted_stage(self.under_way, &mut *self.state) {
            state.fail_transaction();
        }
    }
}

impl Drop for SessionState { fn drop(&mut self) { self.cancellation.cancel(); } }

fn classify_looked_up_key(looked: std::result::Result<Option<TransactionResult>, WriteEnd>) -> (Found, Option<TransactionKey>) {
    transaction_step::lookup_result(looked
        .map(|result| result.map(|tx| (tx.committed(), tx.tx_key())))
        .map_err(|end| end.effect()))
}

fn check_capture_not_undone(capture: &Option<QueryCapture<Database>>, await_floor: Option<Cut>) -> Result<()> {
    if let Some((capture, floor)) = session_state_step::capture_check(capture.as_ref(), await_floor) {
        transaction_step::floor_survived(capture.floor_held(floor))?;
    }
    Ok(())
}

fn statement_clock_instant(explicit_clock: Option<Instant>, current_time: Instant, capture: &Option<QueryCapture<Database>>) -> Instant {
    use session_state_step::StatementClock;
    match session_state_step::statement_clock(explicit_clock, current_time) {
        StatementClock::Pinned(pinned) => rtdb_lang::StatementInstant::pinned(pinned).as_instant(),
        StatementClock::Observed(current_time) => {
            let converted = capture.as_ref().and_then(QueryCapture::clock_floor).map(|floor| floor.as_micros());
            let cut_floor = transaction_step::observed_floor(converted);
            rtdb_lang::StatementInstant::observed_instant(current_time, cut_floor).as_instant()
        }
    }
}

fn record_tx_error(observer: Option<&Arc<dyn rtdb_observe::ExecutionObserver>>) {
    if let Some(observer) = observer { observer.record_error(rtdb_observe::ExecutionError::Transaction); }
}

fn record_submit_decision(earlier: Option<TransactionResult>, submitted: &std::result::Result<SubmittedTx, WriteEnd>) -> Option<TransactionResult> {
    let reply = submitted.as_ref().map(|sent| sent.result.clone()).map_err(|error| error.effect());
    transaction_step::submission_decision(earlier, reply)
}

fn update_text(update: &OptionUpdate<String>, old: &Option<RetainedText>, memory: &Arc<MemoryBudget>) -> Result<Option<RetainedText>> {
    match transaction_step::retention(update, old.as_ref()) {
        Retention::Ready(value) => Ok(value.cloned()),
        Retention::Acquire(value) => {
            let reservation = memory.reserve(session_state_step::retained_bytes(value.len()).ok_or_else(allocation_overflow)?)?;
            Ok(Some(RetainedText { value: Arc::new(value.clone()), _reservation: reservation }))
        }
    }
}
fn fixed_timezone() -> Anomaly {
    Anomaly::from_code(crate::errors::SET_TZ_IN_WRITE_TX, "Cannot SET TIME ZONE in a read-write transaction with buffered writes")
}
fn allocation_overflow() -> Anomaly { Anomaly::from_code(crate::errors::SESSION_ALLOCATION, "Session allocation size exceeds usize") }
