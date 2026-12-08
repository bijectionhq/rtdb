use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::basis::{decode_tx_basis, encode_tx_basis};
use rtdb_plan::AccessMode;
use rtdb_value::instant_text::Instant;
use rtdb_tx::{scheduled_operation::ScheduledWrite, values::{SqlArguments, TxOp}};
use rtdb_tx::transaction_api::submission::{SubmitOptions, UserMetadata};
use rtdb_tx::transaction_result::{SubmittedTx, TransactionResult};
use rtdb_value::{error::{Anomaly, Result}, position::{TimeBasis, TransactionKey, TxBasis, TxId}, timestamp::Timestamp, value::Value};
use crate::{connection::{AccessSettings, AutonomousTxOptions, CommitMode, CommitResult, LastSubmittedTx, OptionUpdate, TransactionSettings, TransactionStatus}};
use tokio_util::sync::CancellationToken;

/// Supplies the clock floor and any active transaction claim recorder of a held read.
pub trait SessionCapture: Clone + Send + Sync + 'static {
    fn clock_floor(&self) -> Option<Instant>;
    fn claim_reads(&self) -> Option<&Arc<rtdb_keys::claim_reads::ClaimReads>> { None }
}

/// An open transaction held by the session until it commits or rolls back.
#[async_trait]
pub trait TransactionWrite<C: SessionCapture>: Send + Sync + 'static {
    type Operation: ScheduledWrite;

    async fn apply(&mut self, operation: Self::Operation) -> Result<()>;
    fn read_basis(&mut self, timezone: String) -> Result<QueryBasis<C>>;
    fn prepare_basis(&self, timezone: String) -> Result<QueryBasis<C>>;
}

#[async_trait]
pub trait SessionService<C: SessionCapture, W: TransactionWrite<C>>: Send + Sync {
    fn memory(&self) -> &Arc<MemoryBudget>;
    fn execution_observer(&self) -> Option<Arc<dyn rtdb_observe::ExecutionObserver>> { None }
    fn entropy(&self) -> Option<Arc<dyn rtdb_effects::Entropy>> { None }
    fn monotonic(&self) -> Option<Arc<dyn rtdb_effects::Monotonic>> { None }
    fn user(&self) -> Option<&str>;
    fn check_open(&self) -> Result<()>;
    async fn revalidate(&self) -> Result<()>;
    fn now(&self) -> Timestamp;
    /// Supplies the query clock; implementations with finer precision override the microsecond clock lift.
    fn query_instant(&self) -> Instant { self.now().into() }
    async fn fresh_query_instant(&self) -> Result<Instant> { Ok(self.query_instant()) }
    fn snapshot_basis(&self) -> Result<TimeBasis>;
    async fn fresh_snapshot_basis(&self, _default_sql_clock: Option<Instant>, _cancellation: &CancellationToken) -> Result<(TimeBasis, Option<C>)> {
        Ok((self.snapshot_basis()?, None))
    }
    async fn await_basis(&self, basis: Option<TxBasis>, timeout: Duration, cancellation: &CancellationToken) -> Result<()>;
    async fn await_client_token(&self, token: Option<&str>, timeout: Duration, cancellation: &CancellationToken) -> Result<Option<String>> {
        self.await_basis(token.map(decode_tx_basis).transpose()?, timeout, cancellation).await?;
        Ok(None)
    }
    async fn check_submission_basis(&self, _database: &str, _token: Option<&str>, _cancellation: &CancellationToken) -> Result<()> { Ok(()) }
    async fn submit(&self, database: &str, operations: Vec<TxOp>, options: SubmitOptions, cancellation: &CancellationToken) -> Result<SubmittedTx>;
    /// Opens a read-write transaction whose statements resolve as they run, against the snapshot its first statement
    /// reads; `None` where its writes resolve only when it commits, and nothing can be read inside it.
    async fn open_transaction(&self, _database: &str, _options: SubmitOptions, _cancellation: &CancellationToken) -> Result<Option<W>> {
        Ok(None)
    }
    /// Commits a transaction [`Self::open_transaction`] opened, whose statements were `operations`.
    async fn commit_transaction(&self, _database: &str, _open: W, _operations: Vec<W::Operation>, _options: SubmitOptions, _cancellation: &CancellationToken) -> Result<SubmittedTx> {
        Err(Anomaly::fault("rtdb.node/open-transaction", "This session service opens no transaction"))
    }
    async fn submit_scheduled(&self, database: &str, operations: Vec<W::Operation>, options: SubmitOptions, cancellation: &CancellationToken) -> Result<SubmittedTx> {
        let operations = operations.into_iter().map(ScheduledWrite::into_operation).collect();
        self.submit(database, operations, options, cancellation).await
    }
    async fn submit_scheduled_async(&self, database: &str, operations: Vec<W::Operation>, options: SubmitOptions, cancellation: &CancellationToken) -> Result<SubmittedTx> {
        self.submit_scheduled(database, operations, options, cancellation).await
    }
    async fn await_transaction(&self, database: &str, tx_id: TxId, cancellation: &CancellationToken) -> Result<TransactionResult>;
    async fn await_submission(&self, database: &str, submitted: &SubmittedTx, cancellation: &CancellationToken) -> Result<(TransactionResult, Option<String>)> {
        if let Some(result) = &submitted.settled { return Ok((result.clone(), None)); }
        Ok((self.await_transaction(database, submitted.tx_id, cancellation).await?, None))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryBasis<C> {
    pub snapshot: TimeBasis,
    pub capture: Option<C>,
    pub resume_token: Option<String>,
    pub has_await_floor: bool,
    pub snapshot_time: Option<Timestamp>,
    pub current_time: Instant,
    pub timezone: String,
}

impl<C> QueryBasis<C> {
    /// What a statement at this basis reads under: its clock (observed), time zone and `SNAPSHOT_TIME` cap, unrestricted,
    /// its answer's delivery checked against `delivery_guard`.
    pub fn read_settings(&self, delivery_guard: Option<Arc<dyn rtdb_query::QueryDeliveryGuard>>) -> rtdb_query::ReadSettings {
        rtdb_query::ReadSettings {
            system_time_cap: self.snapshot_time, delivery_guard,
            ..rtdb_query::ReadSettings::at(self.current_time, self.timezone.clone())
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


enum Submission {
    Ordinary,
    PresentReservation,
}

#[derive(Clone, Debug, Default)]
struct ReadOptions {
    snapshot_token: Option<RetainedText>,
    snapshot_time: Option<Timestamp>,
    clock_time: Option<Instant>,
    await_token: Option<RetainedText>,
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

#[derive(Clone)]
struct Parameter { value: Option<RetainedText>, _entry: Arc<MemoryReservation> }

/// Weak identity of a session's parameter map; stops matching as soon as any parameter is mutated.
#[derive(Clone)]
pub struct SessionParametersHandle(std::sync::Weak<BTreeMap<String, Parameter>>);

impl SessionParametersHandle {
    pub fn matches<C: SessionCapture, W: TransactionWrite<C>>(&self, session: &Session<C, W>) -> bool {
        self.0.upgrade().is_some_and(|parameters| Arc::ptr_eq(&parameters, &session.parameters))
    }
}
struct BufferedOperation<O> { operation: O, _reservation: Arc<MemoryReservation> }
struct DmlBuffer<O> { operations: Vec<BufferedOperation<O>> }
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

enum Phase<C: SessionCapture, W: TransactionWrite<C>> {
    Pending(Option<ReadOptions>),
    Reading { basis: RetainedBasis<C>, await_token: Option<RetainedText> },
    /// `open` holds the statements' resolution where the service resolves them as they run.
    Writing { buffer: DmlBuffer<W::Operation>, options: WriteOptions, open: Option<W> },
}

struct Transaction<C: SessionCapture, W: TransactionWrite<C>> {
    phase: Phase<C, W>,
    failed: bool,
    timezone: RetainedText,
    session_timezone: RetainedText,
}
impl<C: SessionCapture, W: TransactionWrite<C>> Transaction<C, W> {
    fn new(phase: Phase<C, W>, timezone: &RetainedText) -> Self { Self { phase, failed: false, timezone: timezone.clone(), session_timezone: timezone.clone() } }
    fn await_token(&self) -> Option<&str> {
        match &self.phase {
            Phase::Pending(Some(options)) => options.await_token.as_deref(),
            Phase::Reading { await_token, .. } => await_token.as_deref(),
            _ => None,
        }
    }
    fn can_shape(&self) -> bool {
        matches!(&self.phase, Phase::Pending(_)) || matches!(&self.phase, Phase::Writing { buffer, open: None, .. } if buffer.is_empty())
    }
}

enum Lifecycle<C: SessionCapture, W: TransactionWrite<C>> { Open(Option<Transaction<C, W>>), Closed }

struct RetainedBasis<C> { basis: QueryBasis<C>, _reservation: Arc<MemoryReservation> }
impl<C: Clone> RetainedBasis<C> {
    fn copy(basis: &QueryBasis<C>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let mut bytes = basis.timezone.capacity().checked_add(256)
            .and_then(|bytes| bytes.checked_add(basis.resume_token.as_ref().map_or(0, String::capacity)))
            .ok_or_else(allocation_overflow)?;
        for (name, values) in &basis.snapshot.databases {
            bytes = bytes.checked_add(name.capacity()).and_then(|bytes| bytes.checked_add(values.capacity().checked_mul(std::mem::size_of::<Option<rtdb_value::instant_text::Instant>>())?)).and_then(|bytes| bytes.checked_add(256)).ok_or_else(allocation_overflow)?;
        }
        let reservation = memory.reserve(bytes)?;
        Ok(Self { basis: basis.clone(), _reservation: reservation })
    }
}

/// The connection's query clock: live, or fixed at an instant that restricts the session to read-only work (Pass A §2).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum SessionClock {
    #[default]
    Live,
    Fixed(Instant),
}

impl SessionClock {
    pub fn from_option(instant: Option<Instant>) -> Self {
        instant.map_or(Self::Live, Self::Fixed)
    }

    pub fn fixed(self) -> Option<Instant> {
        match self {
            Self::Live => None,
            Self::Fixed(instant) => Some(instant),
        }
    }

    pub fn is_fixed(self) -> bool {
        matches!(self, Self::Fixed(_))
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct GatewaySettings {
    parameters: BTreeMap<String, Option<String>>,
    timezone: String,
    access_mode: Option<AccessMode>,
    #[serde(default)]
    clock: SessionClock,
}

fn portable_parameter(name: &str) -> bool {
    !["user", "database", "options", "rtdb.read", "rtdb.capability", "rtdb.delegable",
        "rtdb.gateway_await_token", "rtdb.gateway_settings", IDEMPOTENCY_KEY_PARAMETER]
        .iter().any(|reserved| name.eq_ignore_ascii_case(reserved))
}

pub struct Session<C: SessionCapture, W: TransactionWrite<C>> {
    service: Arc<dyn SessionService<C, W>>,
    database: RetainedText,
    lifecycle: Lifecycle<C, W>,
    auto_commit: bool,
    default_access_mode: Option<AccessMode>,
    timezone: RetainedText,
    initial_timezone: RetainedText,
    clock: SessionClock,
    await_token: Option<RetainedText>,
    await_token_revision: u64,
    settings_revision: u64,
    last_submitted: Option<LastSubmittedTx>,
    parameters: Arc<BTreeMap<String, Parameter>>,
    /// The session key its transactions were last keyed under, and the sequence number of the next.
    idempotency_sequence: Option<(String, u64)>,
    cancellation: CancellationToken,
}

impl<C: SessionCapture, W: TransactionWrite<C>> Session<C, W> {
    pub fn new(service: Arc<dyn SessionService<C, W>>, database: impl Into<String>, timezone: impl Into<String>, parent: &CancellationToken) -> Result<Self> {
        let timezone = rtdb_lang::normalize_timezone(&timezone.into())?;
        service.check_open()?;
        let database = RetainedText::new(database.into(), service.memory())?;
        let timezone = RetainedText::new(timezone, service.memory())?;
        Ok(Self { service, database, lifecycle: Lifecycle::Open(None), auto_commit: true, default_access_mode: None,
            initial_timezone: timezone.clone(), timezone, clock: SessionClock::Live, await_token: None, await_token_revision: 0, settings_revision: 0, last_submitted: None, parameters: Arc::new(BTreeMap::new()), idempotency_sequence: None, cancellation: parent.child_token() })
    }
    fn ensure_open(&self) -> Result<()> {
        if matches!(self.lifecycle, Lifecycle::Closed) { return Err(Anomaly::incorrect("rtdb.session/connection-closed", "Connection is closed")); }
        if self.cancellation.is_cancelled() { return Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Interrupted, "rtdb.session/connection-cancelled", "Connection was cancelled")); }
        self.service.check_open()
    }
    /// Refreshes shared credentials on the caller's task before a protocol command.
    pub async fn revalidate(&self) -> Result<()> {
        self.ensure_open()?;
        self.cancellation.run_until_cancelled(self.service.revalidate()).await
            .ok_or_else(|| Anomaly::new(rtdb_value::error::AnomalyCategory::Interrupted, "rtdb.session/connection-cancelled", "Connection was cancelled"))?
    }
    fn transaction(&self) -> Option<&Transaction<C, W>> { match &self.lifecycle { Lifecycle::Open(tx) => tx.as_ref(), Lifecycle::Closed => None } }
    fn transaction_mut(&mut self) -> Option<&mut Transaction<C, W>> { match &mut self.lifecycle { Lifecycle::Open(tx) => tx.as_mut(), Lifecycle::Closed => None } }
    fn require_usable_transaction(&self) -> Result<()> {
        self.ensure_open()?;
        if self.transaction().is_some_and(|tx| tx.failed) { return Err(Anomaly::incorrect("rtdb.session/tx-failed", "current transaction is aborted, commands ignored until ROLLBACK is received")); }
        Ok(())
    }
    pub fn database(&self) -> &str { &self.database }
    pub fn set_database(&mut self, database: impl Into<String>) -> Result<()> {
        self.ensure_open()?;
        self.database = RetainedText::new(database.into(), self.service.memory())?;
        Ok(())
    }
    pub fn application_name(&self) -> &str { self.parameter("application_name").unwrap_or("XTDB") }
    pub fn set_application_name(&mut self, name: impl Into<String>) -> Result<()> { self.set_parameter("application_name", Some(name.into())) }
    pub fn user(&self) -> Option<&str> { self.service.user() }
    pub fn auto_commit(&self) -> bool { self.auto_commit }
    pub fn effective_timezone(&self) -> &str { self.transaction().map_or(&self.timezone, |tx| &tx.timezone) }
    pub fn session_timezone(&self) -> &str { self.transaction().map_or(&self.timezone, |tx| &tx.session_timezone) }
    pub fn effective_await_token(&self) -> Option<&str> { self.transaction().and_then(Transaction::await_token).or(self.await_token.as_deref()) }
    pub fn connection_await_token(&self) -> (u64, Option<&str>) { (self.await_token_revision, self.await_token.as_deref()) }
    pub fn last_submitted(&self) -> Option<&LastSubmittedTx> { self.last_submitted.as_ref() }
    pub fn last_submitted_await_token(&self) -> Option<&str> {
        if let Some(LastSubmittedTx::Submitted(tx)) = self.last_submitted()
            && let Some(receipt) = &tx.placed_receipt
        {
            return Some(receipt);
        }
        self.effective_await_token()
    }
    pub fn cancellation(&self) -> &CancellationToken { &self.cancellation }
    pub fn status(&self) -> TransactionStatus {
        match &self.lifecycle {
            Lifecycle::Closed => TransactionStatus::Closed,
            Lifecycle::Open(None) => TransactionStatus::Idle,
            Lifecycle::Open(Some(tx)) if tx.failed => TransactionStatus::Failed,
            Lifecycle::Open(Some(tx)) => match &tx.phase { Phase::Pending(_) => TransactionStatus::Pending, Phase::Reading { .. } => TransactionStatus::Reading, Phase::Writing { .. } => TransactionStatus::Writing },
        }
    }
    pub fn is_read_only(&self) -> bool { matches!(self.transaction().map(|tx| &tx.phase), Some(Phase::Reading { .. } | Phase::Pending(Some(_)))) }
    pub fn is_read_write(&self) -> bool { matches!(self.transaction().map(|tx| &tx.phase), Some(Phase::Writing { .. })) }
    pub fn set_await_token(&mut self, token: Option<String>) -> Result<()> {
        self.ensure_open()?;
        let token = token.map(|token| RetainedText::new(token, self.service.memory())).transpose()?;
        self.replace_await_token(token);
        Ok(())
    }
    fn replace_await_token(&mut self, token: Option<RetainedText>) {
        if self.await_token.as_deref() != token.as_deref() {
            self.await_token = token;
            self.await_token_revision = self.await_token_revision.wrapping_add(1);
        }
    }
    pub fn set_session_characteristics(&mut self, access: Option<AccessMode>) -> Result<()> {
        self.ensure_open()?;
        if self.default_access_mode != access {
            self.default_access_mode = access;
            self.settings_revision = self.settings_revision.wrapping_add(1);
        }
        Ok(())
    }
    pub fn set_clock(&mut self, clock: SessionClock) -> Result<()> {
        self.ensure_open()?;
        if self.transaction().is_some() {
            return Err(Anomaly::incorrect(
                "rtdb/clock-time-in-transaction",
                "SET CLOCK_TIME requires an idle session",
            ));
        }
        if self.clock != clock {
            self.clock = clock;
            self.settings_revision = self.settings_revision.wrapping_add(1);
        }
        Ok(())
    }

    pub fn set_clock_time(&mut self, instant: Option<Instant>) -> Result<()> {
        self.set_clock(SessionClock::from_option(instant))
    }

    pub fn clock(&self) -> SessionClock {
        self.clock
    }

    pub fn clock_time(&self) -> Option<Instant> {
        self.clock.fixed()
    }

    pub fn set_parameter(&mut self, name: impl Into<String>, value: Option<String>) -> Result<()> {
        self.ensure_open()?;
        let name = name.into();
        let value = value.map(|value| RetainedText::new(value, self.service.memory())).transpose()?;
        let entry = self.service.memory().reserve(name.capacity().checked_add(256).ok_or_else(allocation_overflow)?)?;
        if portable_parameter(&name) {
            self.settings_revision = self.settings_revision.wrapping_add(1);
        }
        Arc::make_mut(&mut self.parameters).insert(name, Parameter { value, _entry: entry });
        Ok(())
    }
    pub fn settings_revision(&self) -> u64 { self.settings_revision }
    /// Weak identity of the current parameter map; invalidated automatically on every mutation.
    pub fn parameters_handle(&self) -> SessionParametersHandle { SessionParametersHandle(Arc::downgrade(&self.parameters)) }

    /// Encodes the mutable settings of the idle session for restoration after a gateway reconnect.
    pub fn encode_gateway_settings(&self) -> Result<(Vec<u8>, Arc<MemoryReservation>)> {
        let entries = self.parameter_entries().filter(|(name, _)| portable_parameter(name));
        let bound = entries.clone().try_fold(1024 + 8 * self.timezone.len(), |size, (name, value)| {
            let bytes = name.len().checked_add(value.map_or(0, str::len))?.checked_mul(8)?;
            size.checked_add(bytes)?.checked_add(256)
        }).ok_or_else(allocation_overflow)?;
        let reservation = self.service.memory().reserve(bound)?;
        let settings = GatewaySettings {
            parameters: entries.map(|(name, value)| (name.to_owned(), value.map(str::to_owned))).collect(),
            timezone: self.timezone.to_string(),
            access_mode: self.default_access_mode,
            clock: self.clock,
        };
        let encoded = serde_json::to_vec(&settings).map_err(|error| Anomaly::fault("rtdb.node/gateway-settings", error.to_string()))?;
        Ok((encoded, reservation))
    }

    pub fn restore_gateway_settings(&mut self, encoded: &[u8]) -> Result<()> {
        self.ensure_open()?;
        if self.status() != TransactionStatus::Idle {
            return Err(Anomaly::incorrect("rtdb.node/gateway-settings", "Gateway settings require an idle session"));
        }
        let memory = self.service.memory();
        let _scratch = memory.reserve(encoded.len().checked_mul(4).and_then(|bytes| bytes.checked_add(2048)).ok_or_else(allocation_overflow)?)?;
        let settings: GatewaySettings = serde_json::from_slice(encoded)
            .map_err(|error| Anomaly::incorrect("rtdb.node/gateway-settings", error.to_string()))?;
        let timezone = RetainedText::new(rtdb_lang::normalize_timezone(&settings.timezone)?, memory)?;
        let mut restored = BTreeMap::new();
        for (name, value) in settings.parameters {
            if !portable_parameter(&name) {
                return Err(Anomaly::incorrect("rtdb.node/gateway-settings", "Gateway settings contain a reserved parameter"));
            }
            let value = value.map(|value| RetainedText::new(value, memory)).transpose()?;
            let entry = memory.reserve(name.capacity().checked_add(256).ok_or_else(allocation_overflow)?)?;
            restored.insert(name, Parameter { value, _entry: entry });
        }
        let parameters = Arc::make_mut(&mut self.parameters);
        parameters.retain(|name, _| !portable_parameter(name));
        parameters.append(&mut restored);
        self.timezone = timezone;
        self.default_access_mode = settings.access_mode;
        self.clock = settings.clock;
        self.settings_revision = self.settings_revision.wrapping_add(1);
        Ok(())
    }

    pub fn parameter(&self, name: &str) -> Option<&str> { self.parameters.get(name).and_then(|entry| entry.value.as_deref()) }
    pub fn parameter_entries(&self) -> impl Iterator<Item = (&str, Option<&str>)> + Clone { self.parameters.iter().map(|(name, entry)| (name.as_str(), entry.value.as_deref())) }
    pub fn parameters(&self) -> BTreeMap<String, Option<String>> {
        let mut parameters: BTreeMap<_, _> = self.parameter_entries().map(|(name, value)| (name.to_owned(), value.map(str::to_owned))).collect();
        parameters.insert("timezone".into(), Some(self.effective_timezone().into()));
        parameters
    }
    pub fn begin(&mut self) -> Result<()> {
        self.check_begin()?;
        let phase = match (self.clock, self.default_access_mode) {
            (SessionClock::Fixed(_), _) | (SessionClock::Live, Some(AccessMode::ReadOnly)) => Phase::Pending(Some(ReadOptions::default())),
            (SessionClock::Live, Some(AccessMode::ReadWrite)) => Phase::Writing { buffer: DmlBuffer::default(), options: WriteOptions::default(), open: None },
            (SessionClock::Live, None) => Phase::Pending(None),
        };
        self.lifecycle = Lifecycle::Open(Some(Transaction::new(phase, &self.timezone)));
        Ok(())
    }
    pub fn check_begin(&self) -> Result<()> {
        self.ensure_open()?;
        if self.transaction().is_some() { return Err(Anomaly::incorrect("rtdb.session/tx-already-open", "transaction already started")); }
        Ok(())
    }
    pub fn begin_with(&mut self, settings: TransactionSettings) -> Result<()> {
        self.begin()?;
        if let Err(error) = self.set_transaction(settings) { self.lifecycle = Lifecycle::Open(None); return Err(error); }
        Ok(())
    }
    pub fn set_transaction(&mut self, settings: TransactionSettings) -> Result<()> {
        self.ensure_open()?;
        if matches!(&settings.access, Some(AccessSettings::ReadWrite(_))) { self.require_live_clock()?; }
        if settings.access.is_none() && settings.timezone.is_unchanged() { return Ok(()); }
        if self.transaction().is_none() && self.auto_commit { return Err(Anomaly::incorrect("rtdb.session/set-transaction-outside-tx", "SET TRANSACTION can only be used in a transaction")); }
        if self.transaction().is_some_and(|tx| !tx.can_shape()) { return Err(Anomaly::incorrect("rtdb.session/set-transaction-after-first-statement", "SET TRANSACTION must be called before any query or write")); }
        let memory = Arc::clone(self.service.memory());
        let mut created = Transaction::new(Phase::Pending(None), &self.timezone);
        let tx = self.transaction_mut().unwrap_or(&mut created);
        let timezone = rtdb_lang::normalize_timezone(&settings.timezone.apply(&Some(tx.timezone.to_string())).unwrap_or_else(|| tx.session_timezone.to_string()))?;
        let timezone = RetainedText::new(timezone, &memory)?;
        let next = match &settings.access {
            None => None,
            Some(AccessSettings::ReadOnly(settings)) => {
                let old = match &tx.phase { Phase::Pending(Some(options)) => options.clone(), _ => ReadOptions::default() };
                let options = ReadOptions { snapshot_token: update_text(&settings.snapshot_token, &old.snapshot_token, &memory)?, snapshot_time: settings.snapshot_time.apply(&old.snapshot_time),
                    clock_time: settings.clock_time.apply(&old.clock_time), await_token: update_text(&settings.await_token, &old.await_token, &memory)? };
                if let Some(token) = &options.await_token { decode_tx_basis(token)?; }
                Some(Phase::Pending(Some(options)))
            }
            Some(AccessSettings::ReadWrite(settings)) => {
                let old = match &tx.phase { Phase::Writing { options, .. } => options.clone(), _ => WriteOptions::default() };
                Some(Phase::Writing { buffer: DmlBuffer::default(), options: WriteOptions {
                    system_time: settings.system_time.apply(&old.system_time), user_metadata: settings.user_metadata.apply(&old.user_metadata),
                    asynchronous: settings.asynchronous.apply(&Some(old.asynchronous)).unwrap_or(false),
                }, open: None })
            }
        };
        if let Some(phase) = next { tx.phase = phase; }
        tx.timezone = timezone;
        if self.transaction().is_none() { self.lifecycle = Lifecycle::Open(Some(created)); }
        Ok(())
    }
    pub fn set_timezone(&mut self, timezone: impl Into<String>) -> Result<()> {
        self.ensure_open()?;
        let timezone = rtdb_lang::normalize_timezone(&timezone.into())?;
        let timezone = RetainedText::new(timezone, self.service.memory())?;
        if let Some(tx) = self.transaction_mut() {
            if matches!(&tx.phase, Phase::Writing { buffer, open, .. } if !buffer.is_empty() || open.is_some()) {
                return Err(Anomaly::incorrect("rtdb.session/set-tz-in-write-tx", "Cannot SET TIME ZONE in a read-write transaction with buffered writes"));
            }
            tx.timezone = timezone.clone(); tx.session_timezone = timezone;
        } else { self.replace_timezone(timezone); }
        Ok(())
    }
    fn replace_timezone(&mut self, timezone: RetainedText) {
        if &*self.timezone != &*timezone {
            self.timezone = timezone;
            self.settings_revision = self.settings_revision.wrapping_add(1);
        }
    }
    pub fn fail_transaction(&mut self) {
        if let Some(tx) = self.transaction_mut() {
            tx.failed = true;
        }
    }
    pub fn rollback_tx(&mut self) -> Result<()> { self.ensure_open()?; self.lifecycle = Lifecycle::Open(None); Ok(()) }
    pub fn rollback(&mut self) -> Result<()> {
        if self.auto_commit { return Err(Anomaly::incorrect("rtdb.session/rollback-in-autocommit", "Cannot rollback when autoCommit is enabled")); }
        self.rollback_tx()
    }
    pub fn reset(&mut self) -> Result<()> {
        self.ensure_open()?;
        if self.transaction().is_some() { return Err(Anomaly::incorrect("rtdb.session/discard-in-tx", "DISCARD ALL cannot run inside a transaction block")); }
        Arc::make_mut(&mut self.parameters).retain(|name, _| name == "application_name");
        self.timezone = self.initial_timezone.clone();
        self.clock = SessionClock::Live;
        self.replace_await_token(None);
        self.last_submitted = None;
        self.default_access_mode = None;
        self.settings_revision = self.settings_revision.wrapping_add(1);
        Ok(())
    }
    pub async fn set_auto_commit(&mut self, enabled: bool) -> Result<()> {
        self.ensure_open()?;
        if enabled == self.auto_commit { return Ok(()); }
        if enabled { self.commit_tx(None).await?; }
        self.auto_commit = enabled;
        Ok(())
    }
    async fn pin(&self, options: &ReadOptions) -> Result<(QueryBasis<C>, Option<String>)> {
        let token = options.await_token.as_deref().or(self.await_token.as_deref());
        let session_clock = self.clock.fixed();
        let has_await_floor = token.is_some();
        let applied = self.service.await_client_token(token, Duration::from_secs(60), &self.cancellation).await?;
        let explicit_clock = session_clock.or(options.clock_time);
        let current_time = match explicit_clock {
            Some(time) => time,
            None => self.cancellation.run_until_cancelled(self.service.fresh_query_instant()).await
                .ok_or_else(|| Anomaly::new(rtdb_value::error::AnomalyCategory::Interrupted, "rtdb/cancelled", "Snapshot admission was cancelled"))??,
        };
        let (snapshot, capture, resume_token) = match &options.snapshot_token {
            Some(snapshot_token) => (TimeBasis::default(), None, Some(snapshot_token.to_string())),
            None => {
                let default_sql_clock = (explicit_clock.is_none() && options.snapshot_time.is_none()).then_some(current_time);
                let (basis, capture) = self.service.fresh_snapshot_basis(default_sql_clock, &self.cancellation).await?;
                (basis, capture, None)
            }
        };
        let current_time = match explicit_clock {
            Some(pinned) => rtdb_lang::StatementInstant::pinned(pinned).as_instant(),
            None => {
                let cut_floor = capture
                    .as_ref()
                    .and_then(SessionCapture::clock_floor)
                    .and_then(|floor| floor.as_micros().ok());
                rtdb_lang::StatementInstant::observed_instant(current_time, cut_floor).as_instant()
            }
        };
        Ok((QueryBasis { snapshot, capture, resume_token, has_await_floor, snapshot_time: options.snapshot_time, current_time, timezone: self.effective_timezone().to_owned() }, applied))
    }
    pub async fn read_basis(&mut self) -> Result<QueryBasis<C>> {
        self.revalidate().await?;
        self.require_usable_transaction()?;
        if self.is_read_write() { return self.read_in_transaction().await; }
        if let Some(tx) = self.transaction() {
            match &tx.phase {
                Phase::Writing { .. } | Phase::Pending(_) => (),
                Phase::Reading { basis, .. } => { let mut basis = basis.basis.clone(); basis.timezone = tx.timezone.to_string(); return Ok(basis); }
            }
        }
        let options = match self.transaction().map(|tx| &tx.phase) { Some(Phase::Pending(Some(options))) => options.clone(), _ => ReadOptions::default() };
        let (basis, applied) = self.pin(&options).await?;
        let mut local_token = options.await_token;
        if let Some(token) = applied {
            if local_token.is_some() { local_token = Some(RetainedText::new(token, self.service.memory())?); }
            else { self.set_await_token(Some(token))?; }
        }
        if self.transaction().is_some() || !self.auto_commit {
            let retained = RetainedBasis::copy(&basis, self.service.memory())?;
            if let Some(tx) = self.transaction_mut() { tx.phase = Phase::Reading { basis: retained, await_token: local_token }; }
            else { self.lifecycle = Lifecycle::Open(Some(Transaction::new(Phase::Reading { basis: retained, await_token: None }, &self.timezone))); }
        }
        Ok(basis)
    }
    pub async fn prepare_basis(&self) -> Result<QueryBasis<C>> {
        self.revalidate().await?;
        self.require_usable_transaction()?;
        let options = match self.transaction().map(|tx| &tx.phase) {
            Some(Phase::Pending(Some(options))) => options.clone(),
            Some(Phase::Writing { open: Some(open), .. }) => return open.prepare_basis(self.effective_timezone().to_owned()),
            Some(Phase::Reading { basis, await_token }) => {
                self.service.await_client_token(await_token.as_deref().or(self.await_token.as_deref()), Duration::from_secs(60), &self.cancellation).await?;
                let mut basis = basis.basis.clone();
                basis.timezone = self.effective_timezone().to_owned();
                return Ok(basis);
            }
            _ => ReadOptions::default(),
        };
        self.pin(&options).await.map(|(basis, _)| basis)
    }
    pub async fn unchecked_read_basis(&mut self) -> Result<QueryBasis<C>> {
        if matches!(self.transaction().map(|tx| &tx.phase), Some(Phase::Pending(Some(_)) | Phase::Reading { .. })) {
            self.read_basis().await
        } else {
            self.prepare_basis().await
        }
    }
    /// Captures SHOW's basis without awaiting writes or resolving a pending transaction.
    /// Callers revalidate the session before executing the inspection; failed transactions remain inspectable.
    pub fn inspection_basis(&self) -> Result<QueryBasis<C>> {
        self.ensure_open()?;
        if let Some(Transaction { phase: Phase::Reading { basis, .. }, .. }) = self.transaction() {
            let mut basis = basis.basis.clone();
            basis.timezone = self.effective_timezone().to_owned();
            return Ok(basis);
        }
        let current_time = self.clock.fixed()
            .unwrap_or_else(|| self.service.query_instant());
        Ok(QueryBasis { snapshot: self.service.snapshot_basis()?, capture: None, resume_token: None, has_await_floor: false, snapshot_time: None, current_time, timezone: self.effective_timezone().to_owned() })
    }
    pub fn require_live_clock(&self) -> Result<()> {
        if self.clock.is_fixed() {
            return Err(Anomaly::incorrect("rtdb.session/read-only-tx", "Cannot write with a pinned CLOCK_TIME"));
        }
        Ok(())
    }
    pub async fn execute_bound_dml(
        &mut self, statement: &crate::PreparedSql, arguments: Option<crate::BoundSqlArguments>, reuse_plan: bool,
    ) -> Result<Option<TransactionResult>>
    where
        W: TransactionWrite<C, Operation = rtdb_tx::scheduled_operation::ScheduledOperation<rtdb_sql::PreparedDml>>,
    {
        self.execute_sql_dml(statement, arguments.map(crate::BoundSqlArguments::into_arguments), reuse_plan).await
    }

    pub async fn execute_uploaded_dml(
        &mut self, statement: &crate::PreparedSql, arguments: Option<crate::UploadedSqlArguments>, reuse_plan: bool,
    ) -> Result<Option<TransactionResult>>
    where
        W: TransactionWrite<C, Operation = rtdb_tx::scheduled_operation::ScheduledOperation<rtdb_sql::PreparedDml>>,
    {
        self.execute_sql_dml(statement, arguments.map(crate::UploadedSqlArguments::into_arguments), reuse_plan).await
    }

    async fn execute_sql_dml(
        &mut self, statement: &crate::PreparedSql, arguments: Option<SqlArguments>, reuse_plan: bool,
    ) -> Result<Option<TransactionResult>>
    where
        W: TransactionWrite<C, Operation = rtdb_tx::scheduled_operation::ScheduledOperation<rtdb_sql::PreparedDml>>,
    {
        let operation = if reuse_plan {
            statement.schedule_dml(arguments)?
        } else {
            statement.dml_operation(arguments)?.into()
        };
        self.execute_scheduled_operation(operation).await
    }

    pub async fn put_documents(&mut self, write: crate::PutDocuments) -> Result<Option<TransactionResult>> {
        self.execute_operation(write.into()).await
    }

    pub async fn execute_operation(&mut self, operation: TxOp) -> Result<Option<TransactionResult>> {
        self.execute_scheduled_operation(operation.into()).await
    }
    pub async fn execute_scheduled_operation(&mut self, operation: W::Operation) -> Result<Option<TransactionResult>> {
        self.revalidate().await?;
        self.require_usable_transaction()?;
        self.require_live_clock()?;
        if self.auto_commit && self.transaction().is_none() {
            let options = SubmitOptions { default_tz: self.timezone.to_string(), ..SubmitOptions::default() };
            let result = self.submit_to(self.database.to_string(), vec![operation], options, CommitMode::Sync, Submission::Ordinary, None).await?;
            let CommitResult::Executed(result) = result else { return Err(Anomaly::fault("rtdb.node/commit-mode", "Synchronous submission returned no transaction result")); };
            if let Some(error) = result.error() { return Err(error.clone()); }
            return Ok(Some(result));
        }
        if self.transaction().is_none() { self.lifecycle = Lifecycle::Open(Some(Transaction::new(Phase::Pending(None), &self.timezone))); }
        let memory = Arc::clone(self.service.memory());
        let tx = self.transaction_mut().ok_or_else(|| Anomaly::fault("rtdb.node/transaction-state", "Buffered operation has no open transaction"))?;
        if matches!(&tx.phase, Phase::Pending(None)) { tx.phase = Phase::Writing { buffer: DmlBuffer::default(), options: WriteOptions::default(), open: None }; }
        if !matches!(&tx.phase, Phase::Writing { .. }) {
            return Err(Anomaly::incorrect("rtdb.session/read-only-tx", "Cannot write in a read-only transaction"));
        }
        self.open_writing().await?;
        let tx = self.transaction_mut().ok_or_else(|| Anomaly::fault("rtdb.node/transaction-state", "Buffered operation has no open transaction"))?;
        let Phase::Writing { buffer, open, .. } = &mut tx.phase else {
            return Err(Anomaly::fault("rtdb.node/transaction-state", "A write transaction stopped writing"));
        };
        if let Some(open) = open
            && let Err(error) = open.apply(W::Operation::from(operation.operation().clone())).await
        {
            tx.failed = true;
            return Err(error);
        }
        buffer.append(operation, &memory)?;
        Ok(None)
    }
    /// Opens a read-write transaction's snapshot at its first statement, where the service resolves statements as they
    /// run.
    async fn open_writing(&mut self) -> Result<()> {
        let options = match self.transaction() {
            Some(Transaction { phase: Phase::Writing { buffer, options, open: None }, timezone, .. }) if buffer.is_empty() => SubmitOptions {
                default_tz: timezone.to_string(), system_time: options.system_time, user: self.service.user().map(str::to_owned), user_metadata: None,
            },
            _ => return Ok(()),
        };
        self.require_live_clock()?;
        self.service.check_submission_basis(&self.database, self.await_token.as_deref(), &self.cancellation).await?;
        let opened = self.service.open_transaction(&self.database, options, &self.cancellation).await?;
        if let Some(Transaction { phase: Phase::Writing { open, .. }, .. }) = self.transaction_mut() { *open = opened; }
        Ok(())
    }
    /// A read inside a read-write transaction, at the snapshot its first statement read with its writes so far.
    async fn read_in_transaction(&mut self) -> Result<QueryBasis<C>> {
        self.open_writing().await?;
        let tx = self.transaction_mut().ok_or_else(|| Anomaly::fault("rtdb.node/transaction-state", "A transaction read has no open transaction"))?;
        let timezone = tx.timezone.to_string();
        let Phase::Writing { open: Some(open), .. } = &mut tx.phase else {
            return Err(Anomaly::incorrect("rtdb.session/queries-in-read-write-tx", "This read cannot be captured in a write transaction"));
        };
        open.read_basis(timezone)
    }
    async fn submit_to(&mut self, database: String, operations: Vec<W::Operation>, mut options: SubmitOptions, mode: CommitMode, submission: Submission, open: Option<W>) -> Result<CommitResult> {
        let observer = self.service.execution_observer();
        let _sample = rtdb_observe::ExecutionSample::new(observer.clone(), match mode { CommitMode::Async => rtdb_observe::ExecutionTimer::TxSubmit, CommitMode::Sync => rtdb_observe::ExecutionTimer::TxExecute });
        self.revalidate().await?;
        self.ensure_open()?;
        self.require_live_clock()?;
        self.service.check_submission_basis(&database, self.await_token.as_deref(), &self.cancellation).await?;
        options.user = self.service.user().map(str::to_owned);
        if options.default_tz.is_empty() { options.default_tz = self.timezone.to_string(); }
        let ordinary = matches!(&submission, Submission::Ordinary);
        if ordinary && let Some(key) = self.parameter(IDEMPOTENCY_KEY_PARAMETER).filter(|key| !key.is_empty()).map(str::to_owned) {
            let sequence = match &mut self.idempotency_sequence { Some((current, next)) if *current == key => { *next += 1; *next - 1 } sequence => { *sequence = Some((key.clone(), 1)); 0 } };
            options.user_metadata = Some(with_idempotency_key(options.user_metadata.take(), &format!("{key}/{sequence}"), self.service.memory())?);
        }
        let submitted = match (open, mode) {
            (Some(open), _) => self.service.commit_transaction(&database, open, operations, options, &self.cancellation).await,
            (None, CommitMode::Async) => self.service.submit_scheduled_async(&database, operations, options, &self.cancellation).await,
            (None, CommitMode::Sync) => self.service.submit_scheduled(&database, operations, options, &self.cancellation).await,
        }.inspect_err(|_| {
            if let Some(observer) = &observer { observer.record_error(rtdb_observe::ExecutionError::Transaction); }
        })?;
        self.finish_submission(database, submitted, mode, observer).await
    }
    async fn finish_submission(
        &mut self, database: String, submitted: SubmittedTx, mode: CommitMode,
        observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
    ) -> Result<CommitResult> {
        let token = if let Some(receipt) = &submitted.placed_receipt {
            receipt.clone()
        } else {
            let next = TxBasis { databases: BTreeMap::from([(database.clone(), vec![submitted.tx_id])]) };
            let token = match &self.await_token { Some(token) => decode_tx_basis(token)?.merge(&next)?, None => next };
            encode_tx_basis(&token)
        };
        match mode {
            CommitMode::Async => {
                self.set_await_token(Some(token))?;
                self.last_submitted = Some(LastSubmittedTx::Submitted(submitted.clone()));
                Ok(CommitResult::Submitted(submitted))
            }
            CommitMode::Sync => {
                let (result, applied) = match submitted.settled.clone() {
                    Some(result) => (result, None),
                    None => {
                        let _await = rtdb_observe::ExecutionSample::new(observer.clone(), rtdb_observe::ExecutionTimer::TxAwait);
                        self.service.await_submission(&database, &submitted, &self.cancellation).await?
                    }
                };
                if matches!(result, TransactionResult::Aborted { .. }) { if let Some(observer) = &observer { observer.record_error(rtdb_observe::ExecutionError::Transaction); } }
                self.set_await_token(Some(applied.unwrap_or(token)))?;
                self.last_submitted = Some(LastSubmittedTx::Executed(result.clone()));
                Ok(CommitResult::Executed(result))
            }
        }
    }
    async fn autonomous(&mut self, operations: Vec<TxOp>, options: AutonomousTxOptions, mode: CommitMode) -> Result<CommitResult> {
        self.ensure_open()?;
        if self.transaction().is_some() { return Err(Anomaly::incorrect("rtdb.session/tx-already-in-progress", "Cannot submit a transaction while another is in progress on this connection - commit or roll back first")); }
        let timezone = rtdb_lang::normalize_timezone(options.default_timezone.as_deref().unwrap_or(&self.timezone))?;
        let database = options.database.unwrap_or_else(|| self.database.to_string());
        let operations = operations.into_iter().map(W::Operation::from).collect();
        rtdb_budget::future::boxed_with(self, |this| this.submit_to(database, operations,
            SubmitOptions { default_tz: timezone, system_time: options.system_time, user: None, user_metadata: options.user_metadata }, mode, Submission::Ordinary, None)).await
    }
    pub async fn submit_tx(&mut self, operations: Vec<TxOp>, options: AutonomousTxOptions) -> Result<SubmittedTx> {
        match self.autonomous(operations, options, CommitMode::Async).await? {
            CommitResult::Submitted(result) => Ok(result),
            _ => Err(Anomaly::fault("rtdb.node/submit-result", "Asynchronous submission returned no source position")),
        }
    }
    pub async fn execute_tx(&mut self, operations: Vec<TxOp>, options: AutonomousTxOptions) -> Result<TransactionResult> {
        match rtdb_budget::future::boxed_with(&mut *self, |this| this.autonomous(operations, options, CommitMode::Sync)).await? {
            CommitResult::Executed(result) => Ok(result),
            _ => Err(Anomaly::fault("rtdb.node/execute-result", "Synchronous execution returned no transaction result")),
        }
    }
    pub async fn reserve_ordered_present(&mut self) -> Result<TransactionKey> {
        self.ensure_open()?;
        if self.default_access_mode == Some(AccessMode::ReadOnly) || self.is_read_only() {
            return Err(Anomaly::incorrect("rtdb.session/read-only-tx", "Cannot reserve an ordered present in a read-only session or transaction"));
        }
        if !self.auto_commit || self.transaction().is_some() {
            return Err(Anomaly::incorrect("rtdb.session/tx-already-in-progress", "Ordered present reservation requires an idle session in autocommit mode"));
        }
        let metadata = UserMetadata::new(
            Value::Struct(rtdb_value::ordered::StructFields::from([("rtdb_present_reservation".into(), Value::Bool(true))])),
            self.service.memory(),
        )?;
        let options = SubmitOptions { user_metadata: Some(metadata), default_tz: self.timezone.to_string(), ..SubmitOptions::default() };
        let result = self.submit_to(
            self.database.to_string(), Vec::new(), options, CommitMode::Sync, Submission::PresentReservation, None,
        ).await?;
        match result {
            CommitResult::Executed(TransactionResult::Committed { tx_key }) => Ok(tx_key),
            CommitResult::Executed(TransactionResult::Aborted { error: Some(error), .. }) => Err((*error).clone()),
            _ => Err(Anomaly::fault("rtdb.node/present-reservation", "The ordered present transaction did not commit")),
        }
    }

    pub async fn commit_tx(&mut self, mode: Option<CommitMode>) -> Result<CommitResult> {
        self.revalidate().await?;
        self.require_usable_transaction()?;
        let Lifecycle::Open(tx) = &mut self.lifecycle else { return Err(Anomaly::incorrect("rtdb.session/connection-closed", "Connection is closed")); };
        let Some(tx) = tx.take() else { return Ok(CommitResult::NoTransaction); };
        self.replace_timezone(tx.session_timezone);
        let Phase::Writing { buffer, options, open } = tx.phase else { return Ok(CommitResult::NoTransaction); };
        let mode = mode.unwrap_or(if options.asynchronous { CommitMode::Async } else { CommitMode::Sync });
        let (operations, reservations): (Vec<_>, Vec<_>) = buffer.operations.into_iter().map(|entry| (entry.operation, entry._reservation)).unzip();
        let result = self.submit_to(self.database.to_string(), operations, SubmitOptions {
            default_tz: tx.timezone.to_string(), system_time: options.system_time,
            user: None, user_metadata: options.user_metadata,
        }, mode, Submission::Ordinary, open).await;
        drop(reservations);
        result
    }
    pub async fn commit(&mut self) -> Result<CommitResult> {
        if self.auto_commit { return Err(Anomaly::incorrect("rtdb.session/commit-in-autocommit", "Cannot commit when autoCommit is enabled")); }
        let result = self.commit_tx(None).await?;
        if let CommitResult::Executed(tx) = &result { if let Some(error) = tx.error() { return Err(error.clone()); } }
        Ok(result)
    }
    pub fn close(&mut self) { self.cancellation.cancel(); self.lifecycle = Lifecycle::Closed; self.parameters = Arc::new(BTreeMap::new()); self.await_token = None; self.last_submitted = None; }
}

impl<C: SessionCapture, W: TransactionWrite<C>> Drop for Session<C, W> { fn drop(&mut self) { self.cancellation.cancel(); } }

fn update_text(update: &OptionUpdate<String>, old: &Option<RetainedText>, memory: &Arc<MemoryBudget>) -> Result<Option<RetainedText>> {
    match update {
        OptionUpdate::Unchanged => Ok(old.clone()), OptionUpdate::Clear => Ok(None),
        OptionUpdate::Set(value) => { let reservation = memory.reserve(value.len().checked_add(128).ok_or_else(allocation_overflow)?)?; Ok(Some(RetainedText { value: Arc::new(value.clone()), _reservation: reservation })) }
    }
}
fn allocation_overflow() -> Anomaly { Anomaly::incorrect("rtdb.node/session-allocation", "Session allocation size exceeds usize") }

fn idempotency_key(metadata: &Value) -> Option<&str> {
    let Value::Struct(fields) = metadata else { return None };
    let Value::Utf8(key) = fields.get("idempotency_key")? else { return None };
    Some(key)
}

/// The legacy SQL parameter for keying each transaction by its position within a command.
pub const IDEMPOTENCY_KEY_PARAMETER: &str = "rtdb_idempotency_key";

fn with_idempotency_key(metadata: Option<rtdb_tx::transaction_api::submission::UserMetadata>, key: &str, memory: &Arc<MemoryBudget>) -> Result<rtdb_tx::transaction_api::submission::UserMetadata> {
    let mut fields = match metadata.as_ref().map(|metadata| metadata.value()) {
        Some(value) if idempotency_key(value).is_some()
            || matches!(value, Value::Struct(fields) if fields.contains_key(rtdb_tx::transaction_api::submission::BOUNDED_RETRY_METADATA_KEY)) => return Ok(metadata.expect("present")),
        Some(Value::Struct(fields)) => fields.clone(),
        _ => rtdb_value::ordered::StructFields::new(),
    };
    fields.insert("idempotency_key".into(), Value::Utf8(key.to_owned()));
    rtdb_tx::transaction_api::submission::UserMetadata::new(Value::Struct(fields), memory)
}

fn head_covers(head: Option<TransactionKey>, requested: Instant) -> bool {
    requested <= Timestamp::MIN.into() || head.is_some_and(|head| requested <= head.system_time.into())
}

fn unindexed_tx(requested: Instant, latest: Option<TransactionKey>) -> Anomaly {
    let instant = |time: Instant| time.to_iso_string().unwrap_or_else(|_| format!("{time:?}"));
    let latest_text = latest.map_or_else(
        || "nil".to_owned(),
        |key| format!("#xt/tx-key {{:tx-id {}, :system-time #xt/instant \"{}\"}}", key.tx_id.0, instant(key.system_time.into())),
    );
    let error = Anomaly::incorrect(
        "rtdb.session/unindexed-tx",
        format!("system-time ({}) is after the latest completed tx ({latest_text})", instant(requested)),
    );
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
mod clock_tests {
    use super::*;

    #[test]
    fn session_clock_distinguishes_live_and_fixed_instants() {
        assert_eq!(SessionClock::default(), SessionClock::Live);
        assert!(!SessionClock::Live.is_fixed());
        assert_eq!(SessionClock::Live.fixed(), None);
        let at = Instant::from(Timestamp(1_700_000_000_000_000));
        let fixed = SessionClock::from_option(Some(at));
        assert_eq!(fixed, SessionClock::Fixed(at));
        assert!(fixed.is_fixed());
        assert_eq!(fixed.fixed(), Some(at));
        assert_eq!(SessionClock::from_option(None), SessionClock::Live);
    }
}
