use std::{borrow::Cow, collections::BTreeMap};
use std::sync::{Arc, Weak};
use arrow_schema::SchemaRef;
use rtdb_columnar::FundedBatch;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_session::host::SessionHost;
use rtdb_session::{connection::{ControlExecutionOptions, ControlResult}, session::Session, HeldWatch, PreparedSql, ResultCursor, StatementAdmission, StatementBinding, StatementRead};
use rtdb_session::session::TransactionStatus;
use rtdb_session::settings::ToldSettings;
use rtdb_session::txn::Lone;
use rtdb_session::restart::{judged_loss, on_newest_root};
mod row_codec;
use row_codec::{DataRow, ResultColumn, decode_transit_argument};

use crate::codec::{CellEncoder, CellScratch, Format, SessionEnvironment};
use rtdb_storage_encoding::pg_type::PgType;
use rtdb_session::session_control::{ControlKind, SessionControl};
use rtdb_session::connection::ControlArguments;
use rtdb_session::BoundSqlArguments;
use rtdb_session::StatementOptions;
use rtdb_session::StatementTime;
use rtdb_session::sql_preparation::{PreparedSessionControl as PreparedControl, SqlPreparedBody};
use rtdb_session::statement_batch::{BatchCommand, BatchExecution, BatchStatement, ExtendedParse, ExtendedStatement, PrepareChild, StatementBatch, StatementToPrepare};
use {rtdb_value::{ending::WriteState, error::{Anomaly, Result}}, rtdb_storage_encoding::{logical::LogicalType, value::Value}};
use tokio::io::AsyncWrite;
use tokio_util::sync::CancellationToken;
use crate::{
    ServerConfig,
    compat::{SimpleQueryMarker, normalized_simple_text, simple_query_marker},
    startup::{Startup, apply_startup, display_parameter, wire_value},
    error::{Failure, Step, cancelled, protocol, write_unsettled},
    cancellation::CancellationSlot,
    wire::{Column, Frame, Input, Writer},
};

fn bind_control_arguments(arguments: Option<&BoundSqlArguments>, memory: &Arc<MemoryBudget>) -> Result<Option<ControlArguments>> {
    arguments.map(|args| {
        let batch = args.page();
        ControlArguments::from_arrow(batch, args.execution_types(), memory)
    }).transpose()
}

enum PreparedKind { Empty, Query(PreparedSql), CopyOut(PreparedSql), Dml(PreparedSql), Control(PreparedControl) }

impl PreparedKind {
    fn retained_source(&self) -> Option<&str> {
        match self {
            Self::Query(sql) | Self::Dml(sql) => Some(sql.source()),
            _ => None,
        }
    }
}

/// How a portal's query cursor is opened: rows for the extended and simple protocols, Arrow columns for COPY TO.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Opened { Rows, CopyOut }
struct PreparedShape {
    kind: PreparedKind,
    columns: Option<Arc<[Column]>>,
    parameter_count: usize,
}
enum PreparedBody {
    /// `command` is the upper-cased first word of `source`, which its command tags start with.
    Ordinary { source: Option<String>, command: String, kind: PreparedKind },
    SqlPrepare(Arc<StatementToPrepare>),
}
struct Prepared { body: PreparedBody, oids: Vec<i32>, columns: Option<Arc<[Column]>>, _reservation: Arc<MemoryReservation> }
impl Prepared {
    fn ordinary_kind(&self) -> Option<&PreparedKind> {
        match &self.body {
            PreparedBody::Ordinary { kind, .. } => Some(kind),
            PreparedBody::SqlPrepare(_) => None,
        }
    }
    fn control(&self) -> Option<SessionControl<'_>> {
        match self.ordinary_kind() {
            Some(PreparedKind::Control(control)) => Some(control.statement()),
            _ => None,
        }
    }

    fn source(&self) -> Result<&str> {
        match &self.body {
            PreparedBody::Ordinary { source, kind, .. } => source.as_deref().or_else(|| kind.retained_source())
                .ok_or_else(|| protocol("A prepared statement has no SQL")),
            PreparedBody::SqlPrepare(syntax) => Ok(syntax.source()),
        }
    }

    fn sql_body(&self) -> Result<SqlPreparedBody> {
        match &self.body {
            PreparedBody::SqlPrepare(syntax) => Ok(SqlPreparedBody::Prepare(Arc::clone(syntax))),
            PreparedBody::Ordinary { kind, .. } => match kind {
                PreparedKind::Query(prepared) | PreparedKind::Dml(prepared) => Ok(SqlPreparedBody::Sql(prepared.clone())),
                PreparedKind::Control(control) => Ok(SqlPreparedBody::Control(control.clone())),
                PreparedKind::CopyOut(prepared) => Ok(SqlPreparedBody::CopyOut(prepared.clone())),
                PreparedKind::Empty => Err(protocol("PREPARE requires a statement")),
            },
        }
    }

    fn describes_parameters(&self) -> bool {
        match self.ordinary_kind() {
            Some(PreparedKind::Query(_) | PreparedKind::Dml(_) | PreparedKind::CopyOut(..)) => true,
            Some(PreparedKind::Control(control)) => matches!(
                control.statement().kind(),
                ControlKind::Begin | ControlKind::SetTransaction | ControlKind::Execute(_) | ControlKind::CopyIn
            ) || control.statement().is_show(),
            _ => false,
        }
    }
}
struct RegisteredStatement { prepared: Arc<Prepared>, _reservation: Arc<MemoryReservation> }
struct QueryPortal {
    cursor: ResultCursor,
    page: PortalPage,
    layout: Option<ResultLayout>,
    sent: u64,
}

enum PortalPage {
    Pending,
    Rows { batch: FundedBatch, row: usize },
    Exhausted,
}

impl PortalPage {
    fn received(next: Option<FundedBatch>, layout: &mut Option<ResultLayout>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        match next {
            Some(batch) if batch.is_empty() => Ok(Self::Pending),
            Some(batch) => {
                ResultLayout::refresh(layout, batch.schema(), memory)?;
                Ok(Self::Rows { batch, row: 0 })
            }
            None => {
                *layout = None;
                Ok(Self::Exhausted)
            }
        }
    }

    /// A suspended portal only needs a page when it has rows left to deliver.
    fn delivered(&mut self, count: usize) {
        if let Self::Rows { batch, row } = self {
            *row += count;
            if *row == batch.num_rows() {
                *self = Self::Pending;
            }
        }
    }
}

impl QueryPortal {
    fn new(cursor: ResultCursor) -> Self {
        Self { cursor, page: PortalPage::Pending, layout: None, sent: 0 }
    }

    async fn advance(&mut self, memory: &Arc<MemoryBudget>) -> Result<()> {
        while matches!(self.page, PortalPage::Pending) {
            self.page = PortalPage::received(self.cursor.next_batch().await?, &mut self.layout, memory)?;
        }
        Ok(())
    }
}

struct ResultLayout {
    schema: SchemaRef,
    types: Vec<LogicalType>,
    _reservation: Arc<MemoryReservation>,
}

impl ResultLayout {
    fn refresh(cache: &mut Option<Self>, schema: &SchemaRef, memory: &Arc<MemoryBudget>) -> Result<()> {
        if cache.as_ref().is_some_and(|layout| {
            Arc::ptr_eq(&layout.schema, schema) || layout.schema.as_ref() == schema.as_ref()
        }) {
            return Ok(());
        }
        *cache = None;
        *cache = Some(Self::new(schema, memory)?);
        Ok(())
    }

    fn new(schema: &SchemaRef, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let overflow = || protocol("Query result layout is too large");
        let schema_bytes = rtdb_ipc::admission::retained_stream_schema_bound(schema)?;
        let mut reservation = memory.reserve(schema_bytes.checked_mul(16).ok_or_else(overflow)?)?;
        let mut types = Vec::with_capacity(schema.fields().len());
        for field in schema.fields() {
            types.push(rtdb_columnar::from_field(field)?);
        }
        let base = (types.capacity() - types.len()).checked_mul(std::mem::size_of::<LogicalType>())
            .and_then(|slots| schema_bytes.checked_add(slots)).ok_or_else(overflow)?;
        let retained = types.iter().try_fold(base, |bytes, ty| {
            bytes.checked_add(ty.retained_bytes()?).ok_or_else(overflow)
        })?;
        Arc::get_mut(&mut reservation).ok_or_else(|| protocol("A result layout's charge is shared"))?.settle_to(retained)?;
        Ok(Self { schema: Arc::clone(schema), types, _reservation: reservation })
    }
}

struct ReturningPortal {
    rows: rtdb_tx_contract::returned_rows::ReturnedRows,
    read: StatementRead,
    layout: Option<ResultLayout>,
    batch: usize,
    row: usize,
    sent: u64,
}

enum PortalState {
    Query(QueryPortal),
    Returning(ReturningPortal),
    ReturningDone(u64),
    Ready,
}
struct PortalBinding {
    statement: Weak<Prepared>,
    _storage: Arc<MemoryReservation>,
}

struct Portal {
    prepared: Arc<Prepared>,
    arguments: Option<BoundSqlArguments>,
    columns: Option<Arc<[Column]>>,
    state: PortalState,
    cancellation: CancellationToken,
    _charges: Vec<Arc<MemoryReservation>>,
    binding: Option<PortalBinding>,
    reuse_dml_plan: bool,
}

impl Portal {
    /// When the read under the portal must be judged again.
    fn judged_until(&self) -> Option<tokio::time::Instant> {
        match &self.state {
            PortalState::Query(query) => query.cursor.judged_until(),
            PortalState::Returning(returning) => returning.read.judged_until(),
            PortalState::Ready | PortalState::ReturningDone(_) => None,
        }.map(instant)
    }

    fn held_read(&self) -> Option<StatementRead> {
        match &self.state {
            PortalState::Query(query) => Some(query.cursor.statement_read()),
            PortalState::Returning(returning) => Some(returning.read.clone()),
            PortalState::Ready | PortalState::ReturningDone(_) => None,
        }
    }
}

fn instant(tick: bijection_effects::Tick) -> tokio::time::Instant { tokio::time::Instant::from_std(tick.into_std()) }

#[derive(Clone, Copy)]
struct PreparationSettings<'a> { search_path: &'a [String], timezone: &'a str }

fn parse_frontend_definition(bytes: &[u8]) -> Result<(&str, &str, Vec<i32>)> {
    let mut input = Input::new(bytes);
    let name = input.string()?;
    let sql = input.string()?;
    let count = usize::from(input.short()?);
    let oids = (0..count).map(|_| input.integer()).collect::<Result<_>>()?;
    input.end()?;
    Ok((name, sql, oids))
}

enum CopyMode {
    Idle,
    Streaming(crate::copy::CopyInput),
    Discarding,
}

impl CopyMode {
    fn is_streaming(&self) -> bool {
        matches!(self, Self::Streaming(_))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct OrdinaryNonControl {
    start: usize,
    end: usize,
}

/// Bounded per-connection LRU cache of syntactic extended-parse + non-control classifications.
/// Keyed by exact SQL text (up to `MAX_SQL_BYTES`); zero cross-connection lock contention.
struct ParsedSqlCache {
    /// Each classification with the clock of its last use.
    entries: BTreeMap<Arc<str>, (OrdinaryNonControl, u64)>,
    /// The key last used at each clock value, oldest first.
    order: BTreeMap<u64, Arc<str>>,
    clock: u64,
    capacity: usize,
}

impl ParsedSqlCache {
    const DEFAULT_CAPACITY: usize = 64;
    const MAX_SQL_BYTES: usize = 4096;

    fn new(capacity: usize) -> Self {
        Self { entries: BTreeMap::new(), order: BTreeMap::new(), clock: 0, capacity }
    }

    fn get(&mut self, sql: &str) -> Option<OrdinaryNonControl> {
        if sql.len() > Self::MAX_SQL_BYTES { return None; }
        self.touch(sql).copied()
    }

    fn insert(&mut self, sql: &str, value: OrdinaryNonControl) {
        if self.capacity == 0 || sql.len() > Self::MAX_SQL_BYTES { return; }
        if let Some(held) = self.touch(sql) {
            *held = value;
            return;
        }
        if self.entries.len() >= self.capacity && let Some((_, oldest)) = self.order.pop_first() {
            self.entries.remove(&oldest);
        }
        let key: Arc<str> = Arc::from(sql);
        self.clock += 1;
        self.order.insert(self.clock, Arc::clone(&key));
        self.entries.insert(key, (value, self.clock));
    }

    /// The classification of `sql`, now the last used.
    fn touch(&mut self, sql: &str) -> Option<&mut OrdinaryNonControl> {
        let (value, used) = self.entries.get_mut(sql)?;
        let key = self.order.remove(&*used)?;
        self.clock += 1;
        *used = self.clock;
        self.order.insert(self.clock, key);
        Some(value)
    }
}

pub(crate) struct ProtocolSession {
    session: Session,
    host: SessionHost,
    config: Arc<ServerConfig>,
    startup: Startup,
    cancellations: Arc<CancellationSlot>,
    extended: bool,
    skip_until_sync: bool,
    implicit: bool,
    transaction_generation: u64,
    statements: BTreeMap<String, RegisteredStatement>,
    portals: BTreeMap<String, Portal>,
    /// Portals a finished transaction closed, dropped once the message that closed them has been answered.
    retired: BTreeMap<String, Portal>,
    copy: CopyMode,
    /// The encoding environment last built, with the identity of the session settings it copied.
    environment_cache: Option<(rtdb_session::settings::SessionSettingsHandle, Arc<SessionEnvironment>)>,
    parsed_sql: ParsedSqlCache,
    /// The time of the statement under way. In the extended protocol it starts with the first message of the statement and
    /// ends with its Execute, and a COPY keeps it until its last row.
    time: Option<StatementTime>,
    /// The settings that the client knows. A setting also changes without a `SET`: the end of a transaction puts back the
    /// ones it began with.
    told: ToldSettings,
}
impl ProtocolSession {
    pub fn new(session: Session, host: SessionHost, config: Arc<ServerConfig>, startup: Startup, cancellations: Arc<CancellationSlot>) -> Self {
        let told = session.state().told();
        Self { session, told, host, config, startup, cancellations, extended: false, skip_until_sync: false, implicit: false, transaction_generation: 0,
            statements: BTreeMap::new(), portals: BTreeMap::new(), retired: BTreeMap::new(), copy: CopyMode::Idle, environment_cache: None,
            parsed_sql: ParsedSqlCache::new(ParsedSqlCache::DEFAULT_CAPACITY), time: None }
    }
    pub fn extended(&self) -> bool { self.extended }
    /// When something this session holds for a client that asks for nothing must be released or judged again
    /// ([`Self::release_held`]).
    pub fn held_until(&self) -> Option<tokio::time::Instant> {
        self.portals.values()
            .map(Portal::judged_until)
            .chain([self.session.state().held_read_judged_until().map(instant)])
            .flatten().min()
    }
    /// What this session holds while a message runs, which borrows the session.
    pub fn held_meanwhile(&self) -> (HeldWatch, Vec<StatementRead>) {
        (self.session.state().held_watch(), self.portals.values().filter_map(Portal::held_read).collect())
    }
    /// Drops each portal whose read misses an erase that has run out, and fails the open transaction whose read does.
    pub async fn release_held(&mut self, now: tokio::time::Instant) {
        let due: Vec<(String, StatementRead)> = self.portals.iter()
            .filter(|(_, portal)| portal.judged_until().is_some_and(|due| due <= now))
            .filter_map(|(name, portal)| Some((name.clone(), portal.held_read()?))).collect();
        for (name, read) in due {
            if read.judge_held().await.is_err() { self.portals.remove(&name); }
        }
        if self.session.state().held_read_judged_until().is_some_and(|due| instant(due) <= now) {
            self.session.state_mut().judge_held_read().await;
        }
    }
    pub fn close(self) { self.session.close(); }
    fn environment(&mut self) -> Result<Arc<SessionEnvironment>> {
        let state = self.session.state();
        let timezone = state.effective_timezone();
        if let Some((cached, environment)) = &self.environment_cache
            && cached.matches(state) && environment.parameter("timezone") == Some(timezone) {
            return Ok(Arc::clone(environment));
        }
        let handle = state.settings_handle();
        self.environment_cache = None;
        let gucs = state.settings().user_gucs().map(|(name, value)| (name, Some(value)));
        let environment = Arc::new(SessionEnvironment::new(gucs, timezone, self.host.memory())?);
        self.environment_cache = Some((handle, Arc::clone(&environment)));
        Ok(environment)
    }
    fn fallback(&self) -> PgType { SessionEnvironment::fallback_for(self.session.state().settings().user_guc("fallback_output_format")) }
    fn token(&self) -> CancellationToken { self.session.state().work().child_token() }
    fn register_statement(&mut self, name: Cow<'_, str>, prepared: Arc<Prepared>) -> Result<()> {
        let capacity = match &name { Cow::Borrowed(name) => name.len(), Cow::Owned(name) => name.capacity() };
        let reservation = self.host.memory().reserve(capacity.checked_add(512).ok_or_else(|| protocol("Statement name is too large"))?)?;
        self.statements.insert(name.into_owned(), RegisteredStatement { prepared, _reservation: reservation });
        Ok(())
    }
    fn ready(&self) -> u8 { match self.session.state().status() { TransactionStatus::Idle => b'I', TransactionStatus::Failed => b'E', _ => b'T' } }
    async fn report_ready<W: AsyncWrite + Unpin>(&mut self, writer: &mut Writer<W>) -> Step<()> {
        self.tell_settings(None, writer).await?;
        writer.ready(self.ready()).await
    }
    /// Tells the client each setting that is no longer the one it knows, but `answered`, which its own statement answers.
    async fn tell_settings<W: AsyncWrite + Unpin>(&mut self, answered: Option<&str>, writer: &mut Writer<W>) -> Step<()> {
        for (name, value) in self.session.state().untold(&self.told) {
            if answered != Some(name.as_str()) { writer.parameter(display_parameter(&name), wire_value(&name, &value)).await?; }
        }
        self.told = self.session.state().told();
        Ok(())
    }
    fn options(&self) -> StatementOptions { StatementOptions::with_search_path(self.session.state().settings().search_path().to_vec()) }
    fn begin_implicit(&mut self, work: Lone) -> Result<()> {
        if self.session.state().status() != TransactionStatus::Idle { return Ok(()); }
        self.session.state_mut().begin_lone(work)?;
        self.implicit = true;
        if matches!(work, Lone::Writes) { self.drop_earlier_reads(); }
        Ok(())
    }
    fn end_transaction(&mut self) { self.retired.append(&mut self.portals); self.implicit = false; self.transaction_generation = self.transaction_generation.wrapping_add(1); }
    /// Drops the portals that hold rows from before the transaction that begins. Another snapshot gave those rows, and a
    /// commit does not judge them. A portal that has read nothing stays.
    fn drop_earlier_reads(&mut self) {
        let (mut reads, kept): (BTreeMap<_, _>, BTreeMap<_, _>) = std::mem::take(&mut self.portals).into_iter()
            .partition(|(_, portal)| matches!(portal.state, PortalState::Query(_)));
        self.portals = kept;
        self.retired.append(&mut reads);
    }
    async fn commit(&mut self) -> Result<()> {
        let _sample = rtdb_observe::ExecutionSample::new(self.host.execution_observer(), rtdb_observe::ExecutionTimer::PgwireTransaction);
        let state = self.session.state_mut();
        let result = state.commit_tx(None).await;
        // A commit that was refused before it began left its transaction open, and the client knows of none.
        if result.is_err() { state.abandon(); }
        self.end_transaction();
        result?.applied().map(drop)
    }
    fn rollback(&mut self) -> Result<()> { self.session.state_mut().rollback_tx()?; self.end_transaction(); Ok(()) }

    pub async fn handle<W: AsyncWrite + Unpin>(&mut self, frame: Frame, writer: &mut Writer<W>) -> Step<()> {
        let result = self.dispatch(frame, writer).await;
        self.retired.clear();
        result
    }

    async fn dispatch<W: AsyncWrite + Unpin>(&mut self, frame: Frame, writer: &mut Writer<W>) -> Step<()> {
        if rtdb_buggify::buggify!("pgwire.protocol.yield_before_dispatch", 100_000) {
            rtdb_effects::yield_now().await;
        }
        self.session.reopen_settled().await;
        if self.skip_until_sync && frame.tag != b'S' { return Ok(()); }
        if matches!(self.copy, CopyMode::Discarding) {
            match frame.tag {
                b'd' | b'c' | b'f' => return Ok(()),
                b'S' | b'H' => (),
                _ => self.copy = CopyMode::Idle,
            }
        }
        let copying = self.copy.is_streaming();
        if copying && matches!(frame.tag, b'S' | b'H') { return Ok(()); }
        let result: Step<()> = if frame.tag == b'd' {
            match &mut self.copy {
                CopyMode::Streaming(copy) => self.time.as_ref().map_or(Ok(()), StatementTime::check)
                    .and_then(|()| copy.append(frame)).map_err(Failure::from),
                _ => Err(protocol("COPY IN not in progress, cannot write data").into()),
            }
        } else if copying && !matches!(frame.tag, b'c' | b'f') {
            Err(protocol("Unexpected message during COPY IN").into())
        } else {
            let time = self.time_of(frame.tag);
            let result = {
                let message = std::pin::pin!(self.message(&frame, writer));
                match time {
                    Some(time) => time.run_retold_with(retold_failure, message).await,
                    None => message.await,
                }
            };
            if matches!(frame.tag, b'Q' | b'E' | b'S') && !self.copy.is_streaming() || matches!(frame.tag, b'c' | b'f') { self.time = None; }
            result
        };
        match result {
            Ok(()) => Ok(()),
            Err(Failure::Delivery(failure)) => Err(failure.into()),
            Err(Failure::Refused(error)) => {
                if self.extended { self.skip_until_sync = true; }
                let error = self.session.state().of_transaction(error);
                self.session.state_mut().fail_transaction();
                if copying {
                    self.copy = CopyMode::Discarding;
                    self.time = None;
                }
                writer.error(&error, self.fallback(), false).await?;
                if copying {
                    if self.extended { writer.flush().await?; }
                    else { self.report_ready(writer).await?; }
                }
                Ok(())
            }
        }
    }

    /// The time that a message runs under. The statements of a simple Query each start their own, and Sync commits under the
    /// commit's own limit.
    fn time_of(&mut self, tag: u8) -> Option<StatementTime> {
        match tag {
            b'P' | b'B' | b'D' | b'E' => {
                let session = &mut self.session;
                Some(self.time.get_or_insert_with(|| session.state_mut().begin_statement()).clone())
            }
            b'c' => self.time.clone(),
            _ => None,
        }
    }

    /// Starts the time of one statement of a simple Query.
    fn begin_statement(&mut self) -> StatementTime {
        let time = self.session.state_mut().begin_statement();
        self.time = Some(time.clone());
        time
    }

    async fn message<W: AsyncWrite + Unpin>(&mut self, frame: &Frame, writer: &mut Writer<W>) -> Step<()> {
        let mut input = Input::new(&frame.body);
        match frame.tag {
            b'Q' => { let sql = input.string()?; input.end()?; self.simple(sql, writer).await?; }
            b'P' => {
                self.extended = true;
                let (name, sql, oids) = parse_frontend_definition(&frame.body)?;
                let prepared = self.prepare_client(sql, oids, None).await.inspect_err(|_| { if self.session.state().is_read_write() { self.record_transaction_error(); } })?;
                Self::planning_warnings(&prepared, writer).await?;
                self.register_statement(Cow::Borrowed(name), prepared)?;
                writer.empty(b'1').await?;
            }
            b'B' => {
                self.extended = true;
                let name = input.string()?; let statement = input.string()?;
                let prepared = self.statement_for_protocol(statement).await?.ok_or_else(|| protocol("no prepared statement"))?;
                let count = usize::from(input.short()?); let formats = (0..count).map(|_| Format::from_code(input.short()? as i16)).collect::<Result<Vec<_>>>()?;
                let count = usize::from(input.short()?);
                if matches!(prepared.ordinary_kind(), Some(PreparedKind::Dml(_))) && count != prepared.oids.len() { self.record_transaction_error(); return Err(Anomaly::from_code(crate::errors::MISSING_ARG_TYPES, "Missing types for args - client must specify types for all non-null params in DML statements").into()); }
                let charge_slots = count + 2;
                let slot_bytes = std::mem::size_of::<arrow_schema::Field>() + std::mem::size_of::<arrow_array::ArrayRef>() + 32;
                let bytes = count.checked_mul(slot_bytes)
                    .and_then(|bytes| bytes.checked_add(charge_slots.checked_mul(std::mem::size_of::<Arc<MemoryReservation>>())?))
                    .and_then(|bytes| bytes.checked_add(name.len()))
                    .and_then(|bytes| bytes.checked_add(512)).ok_or_else(|| protocol("Portal argument slots are too large"))?;
                let storage = self.host.memory().reserve(bytes)?;
                let mut fields = Vec::<arrow_schema::Field>::new();
                let mut columns = Vec::<arrow_array::ArrayRef>::new();
                let mut charges = Vec::new();
                for reserve in [fields.try_reserve_exact(count), columns.try_reserve_exact(count), charges.try_reserve_exact(charge_slots)] {
                    reserve.map_err(|cause| Anomaly::from_code(rtdb_value::errors::ALLOCATION_FAILED, cause.to_string()))?;
                }
                for index in 0..count {
                    let length = input.integer()?;
                    let name = format!("?_{index}");
                    if length == -1 {
                        let ty = prepared.oids.get(index).and_then(|oid| PgType::from_oid(*oid))
                            .filter(|ty| matches!(ty, PgType::Float4s | PgType::Float8s))
                            .and_then(PgType::logical_type).map(rtdb_storage_encoding::logical::LogicalType::maybe).unwrap_or(rtdb_storage_encoding::logical::LogicalType::Null);
                        let field = rtdb_columnar::to_field(&name, &ty)?;
                        columns.push(arrow_array::new_null_array(field.data_type(), 1));
                        fields.push(field);
                        continue;
                    }
                    let bytes = input.take(usize::try_from(length).map_err(|_| protocol("Negative argument length"))?)?;
                    let oid = *prepared.oids.get(index).ok_or_else(|| {
                        if matches!(prepared.control().map(SessionControl::kind), Some(
                            ControlKind::Begin | ControlKind::SetTransaction | ControlKind::SetTimeZone | ControlKind::SetClockTime | ControlKind::SetAwaitToken
                        )) {
                            Anomaly { message: None, ..Anomaly::from_code(crate::errors::UNKNOWN, "") }
                        } else {
                            protocol("Argument count differs from parameter OIDs")
                        }
                    })?;
                    if oid == 0 && matches!(prepared.ordinary_kind(), Some(PreparedKind::Dml(_))) { self.record_transaction_error(); return Err(Anomaly::from_code(crate::errors::MISSING_ARG_TYPES, "Missing types for args - client must specify types for all non-null params in DML statements").into()); }
                    let ty = PgType::from_oid(oid).ok_or_else(|| Anomaly::from_code(crate::errors::UNSUPPORTED_PARAM_TYPE, format!("Unsupported param type OID {oid}")))?;
                    let format = item_format(&formats, count, index)?;
                    let (field, column, charge) = if ty == PgType::Transit {
                        decode_transit_argument(&name, bytes, self.host.memory())
                            .map_err(|error| invalid_argument(error, index, format))?
                    } else {
                        crate::codec::decode_argument(&name, ty, format, bytes, self.host.memory())
                            .map_err(|error| invalid_argument(error, index, format))?
                    };
                    fields.push(field);
                    columns.push(column);
                    charges.push(charge);
                }
                let requires_exact_arity = matches!(prepared.ordinary_kind(), Some(PreparedKind::Query(_) | PreparedKind::CopyOut(..)))
                    || matches!(prepared.control().map(SessionControl::kind), Some(ControlKind::Execute(_)));
                if requires_exact_arity && count != prepared.oids.len() { return Err(protocol("Argument count differs from prepared statement").into()); }
                let count = usize::from(input.short()?); let result_formats = (0..count).map(|_| Format::from_code(input.short()? as i16)).collect::<Result<Vec<_>>>()?; input.end()?;
                if name.is_empty() { self.portals.remove(name); } else if self.portals.contains_key(name) { return Err(protocol("Named portals must be explicit closed before they can be redefined").into()); }
                let arguments = if columns.is_empty() { None } else {
                    let batch = arrow_array::RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns)
                        .map_err(|error| protocol(error.to_string()))?;
                    Some(FundedBatch::admit_raw(batch, self.host.memory())?)
                };
                drop(charges);
                let arguments = arguments.map(|batch| BoundSqlArguments::from_canonical_row(batch, self.host.memory())).transpose()?;
                let statement = Arc::downgrade(&prepared);
                let mut portal = Box::pin(self.bind(prepared, arguments, Vec::new(), &result_formats, None)).await?;
                portal.binding = Some(PortalBinding { statement, _storage: storage });
                portal.reuse_dml_plan = true;
                self.portals.insert(name.to_owned(), portal); writer.empty(b'2').await?;
            }
            b'D' => {
                let kind = input.byte()?; let name = input.string()?; input.end()?;
                match kind {
                    b'S' => {
                        if let Some(statement) = self.statement_for_protocol(name).await? {
                            if statement.describes_parameters() {
                                writer.parameters(&statement.oids).await?;
                            }
                            let columns = match statement.control().map(SessionControl::kind) {
                                Some(ControlKind::Execute(name)) => self.statement_for_sql(name).await?.and_then(|inner| inner.columns.clone()),
                                _ => statement.columns.clone(),
                            };
                            Self::description(columns.as_deref(), self.fallback(), writer).await?;
                        } else {
                            writer.empty(b'n').await?;
                        }
                    },
                    b'P' => Self::description(self.portals.get(name).and_then(|portal| portal.columns.as_deref()), self.fallback(), writer).await?,
                    _ => return Err(protocol("Invalid describe target").into()),
                }
            }
            b'E' => {
                let name = input.string()?.to_owned(); let limit = input.integer()?; input.end()?; if limit < 0 { return Err(protocol("Execute row limit cannot be negative").into()); }
                let generation = self.transaction_generation;
                let mut portal = self.portals.remove(&name).ok_or_else(|| protocol("no such portal"))?;
                let result = Box::pin(self.execute(&mut portal, limit as usize, false, writer)).await;
                if generation == self.transaction_generation { self.portals.insert(name, portal); }
                result?;
            }
            b'C' => {
                let kind = input.byte()?;
                let name = input.string()?;
                input.end()?;
                match kind {
                    b'P' => { self.portals.remove(name); }
                    b'S' => if let Some(statement) = self.statements.remove(name) {
                        let statement = Arc::downgrade(&statement.prepared);
                        self.portals.retain(|_, portal| {
                            portal.binding.as_ref().is_none_or(|binding| !binding.statement.ptr_eq(&statement))
                        });
                    },
                    _ => return Err(protocol("Invalid close target").into()),
                }
                writer.empty(b'3').await?;
            }
            b'S' => { input.end()?; if self.implicit { let result = if self.session.state().failure_is_told() { self.rollback() } else { self.session.state_mut().renew_work(); Box::pin(self.commit()).await }; if let Err(error) = result { writer.error(&error, self.fallback(), false).await?; } } self.session.state_mut().end_unit(); self.skip_until_sync = false; self.extended = false; self.report_ready(writer).await?; }
            b'H' => { input.end()?; writer.flush().await?; }
            b'c' => {
                input.end()?;
                let CopyMode::Streaming(copy) = std::mem::replace(&mut self.copy, CopyMode::Idle) else {
                    return Err(protocol("COPY IN not in progress").into());
                };
                let token = self.token();
                let result = Box::pin(copy.finish(&mut self.session, &self.host, &token)).await;
                if self.session.state().status() == TransactionStatus::Idle { self.end_transaction(); }
                writer.string(b'C', &format!("COPY {}", result?)).await?;
                if self.extended { writer.flush().await?; }
                else { self.report_ready(writer).await?; }
            }
            b'f' => {
                if !self.copy.is_streaming() {
                    return Err(protocol("COPY IN not in progress").into());
                }
                input.string()?;
                input.end()?;
                return Err(cancelled().into());
            }
            b'p' => (),
            _ => return Err(Anomaly::from_code(crate::errors::UNKNOWN_CLIENT_MSG, format!("unknown client message: {}", frame.tag)).into()),
        }
        Ok(())
    }

    /// Prepares `original`, again on the newest root while a catalog page its planning reads has gone.
    async fn prepare_client(&mut self, original: &str, oids: Vec<i32>, settings: Option<PreparationSettings<'_>>) -> Result<Arc<Prepared>> {
        let oids = &oids;
        on_newest_root(self, |connection| connection.session.state().snapshot(), |connection| async move {
            let prepared = Box::pin(connection.prepare_client_once(original, oids.clone(), settings)).await;
            (connection, prepared)
        }).await
    }

    async fn prepare_client_once(&mut self, original: &str, oids: Vec<i32>, settings: Option<PreparationSettings<'_>>) -> Result<Arc<Prepared>> {
        let mut options = self.options();
        if let Some(settings) = settings { options = StatementOptions::with_search_path(settings.search_path.to_vec()); }
        let lexical_bytes = original.len().saturating_mul(4).saturating_add(256);
        if let Some(cached) = self.session.shared_plans().and_then(|plans| plans.peek_cached_read(original)) {
            let _admit = self.host.memory().reserve(lexical_bytes)?;
            let context = self.session.prepare_statement_read(settings.map(|settings| settings.timezone), &self.token()).await?;
            let (hints, dynamic_pg) = pg_parameter_hints(&oids);
            let prepared = context.binding().prepare_cached_read(&cached, options.into_search_path(), &hints, !dynamic_pg, self.session.shared_plans())?;
            let shape = sql_shape(prepared.with_runtime_decimal_layout(), oids.len(), dynamic_pg)?;
            return self.retain_prepared(original, oids, shape);
        }
        if let Some(ordinary) = self.parsed_sql.get(original)
            && let Some(source) = original.get(ordinary.start..ordinary.end)
        {
            let _admit = self.host.memory().reserve(lexical_bytes)?;
            let context = self.session.prepare_statement_read(settings.map(|settings| settings.timezone), &self.token()).await?;
            let (hints, dynamic_pg) = pg_parameter_hints(&oids);
            let prepared = context.binding().prepare_typed(source, options.into_search_path(), &hints, !dynamic_pg, self.session.shared_plans())?;
            let shape = sql_shape(prepared.with_runtime_decimal_layout(), oids.len(), dynamic_pg)?;
            return self.retain_prepared(source, oids, shape);
        }
        let mut input = ExtendedParse::parse(original, self.host.memory())?;
        let source = match input.take_statement() {
            ExtendedStatement::Empty => "",
            ExtendedStatement::Multiple => {
                drop(input);
                StatementBatch::parse(original, self.host.memory())?;
                return Err(protocol("A prepared statement must contain exactly one statement"));
            }
            ExtendedStatement::Ordinary(source) => source,
            ExtendedStatement::Prepare(syntax) => return self.retain_sql_prepare(Arc::new(syntax), oids),
        };
        let shape = if source.is_empty() {
            PreparedShape { kind: PreparedKind::Empty, columns: None, parameter_count: 0 }
        } else if let Some(control) = options.parse_control(source, self.host.memory())? {
            match control.statement().kind() {
                ControlKind::CopyOut { query } => self.prepare_copy_out(query, options, &oids, settings).await?,
                _ => control_shape(PreparedControl::Extended(Arc::new(control)), oids.len())?,
            }
        } else {
            if let Some(start) = source.as_ptr().addr().checked_sub(original.as_ptr().addr())
                && start + source.len() <= original.len()
            {
                self.parsed_sql.insert(original, OrdinaryNonControl { start, end: start + source.len() });
            }
            let context = self.session.prepare_statement_read(settings.map(|settings| settings.timezone), &self.token()).await?;
            let (hints, dynamic_pg) = pg_parameter_hints(&oids);
            let prepared = context.binding().prepare_typed(source, options.into_search_path(), &hints, !dynamic_pg, self.session.shared_plans())?;
            sql_shape(prepared.with_runtime_decimal_layout(), oids.len(), dynamic_pg)?
        };
        self.retain_prepared(source, oids, shape)
    }

    /// Prepares one command of a batch, again on the newest root while a file its planning reads has gone.
    /// The batch's syntax is spent then, so the command is prepared again from its text. It has no effect before it runs.
    async fn prepare_batch_command(&mut self, command: BatchCommand<'_>,
        settings: Option<PreparationSettings<'_>>, executing: bool,
    ) -> Result<(Arc<Prepared>, Option<(StatementAdmission, CancellationToken)>)> {
        let source = command.source();
        on_newest_root((self, Some(command)), |(connection, _)| connection.session.state().snapshot(), |(connection, command)| async move {
            let prepared = match command {
                Some(command) => Box::pin(connection.prepare_batch_command_once(command, settings, executing)).await,
                None => Box::pin(connection.prepare_client_once(source, Vec::new(), settings)).await.map(|prepared| (prepared, None)),
            };
            ((connection, None), prepared)
        }).await
    }

    async fn prepare_batch_command_once(&mut self, command: BatchCommand<'_>,
        settings: Option<PreparationSettings<'_>>, executing: bool,
    ) -> Result<(Arc<Prepared>, Option<(StatementAdmission, CancellationToken)>)> {
        let source = command.source();
        let mut options = self.options();
        if let Some(settings) = settings { options = StatementOptions::with_search_path(settings.search_path.to_vec()); }
        let mut read = None;
        let query = command.is_query();
        let (statement, allocation) = command.bind(&options)?;
        let shape = match statement {
            BatchStatement::Control(control) => match control.statement().kind() {
                ControlKind::CopyOut { query } if executing => {
                    if self.session.state().is_read_write() { return Err(protocol("COPY TO requires a read transaction")); }
                    let token = self.token();
                    let _active = self.cancellations.enter(&token);
                    let context = self.session.admit_statement_read(&token).await?;
                    let shape = Self::copy_out_shape(query, options, &[], context.binding(), self.session.shared_plans())?;
                    read = Some((context, token));
                    shape
                }
                ControlKind::CopyOut { query } => self.prepare_copy_out(query, options, &[], settings).await?,
                _ => control_shape(PreparedControl::Batch(Arc::new(control)), 0)?,
            },
            BatchStatement::Sql(syntax) => {
                let token = self.token();
                let admitting = executing && query && !self.session.state().is_read_write();
                let _active = admitting.then(|| self.cancellations.enter(&token));
                let prepared = if admitting {
                    let context = self.session.admit_statement_read(&token).await?;
                    let prepared = syntax.prepare(context.binding(), options, self.session.shared_plans())?;
                    read = Some((context, token));
                    prepared
                } else {
                    let context = self.session.prepare_statement_read(settings.map(|settings| settings.timezone), &token).await?;
                    syntax.prepare(context.binding(), options, self.session.shared_plans())?
                };
                let shape = sql_shape(prepared, 0, false)?;
                shape
            }
        };
        drop(allocation);
        Ok((self.retain_prepared(source, Vec::new(), shape)?, read))
    }

    async fn prepare_copy_out(
        &mut self, query: &str, options: StatementOptions, oids: &[i32], settings: Option<PreparationSettings<'_>>,
    ) -> Result<PreparedShape> {
        let context = self.session.prepare_statement_read(settings.map(|settings| settings.timezone), &self.token()).await?;
        Self::copy_out_shape(query, options, oids, context.binding(), self.session.shared_plans())
    }

    fn copy_out_shape(
        query: &str, options: StatementOptions, oids: &[i32],
        binding: StatementBinding<'_>, plans: Option<&Arc<rtdb_session::SharedPlans>>,
    ) -> Result<PreparedShape> {
        let hints: Vec<Option<LogicalType>> = oids.iter().map(|&oid| PgType::from_oid(oid).and_then(PgType::logical_type)).collect();
        let query = binding.prepare_copy_query(query, options, &hints, plans)?.with_runtime_decimal_layout();
        let parameter_count = query.parameter_count();
        Ok(PreparedShape { kind: PreparedKind::CopyOut(query), columns: None, parameter_count })
    }

    fn retain_prepared(&self, source: &str, mut oids: Vec<i32>, shape: PreparedShape) -> Result<Arc<Prepared>> {
        let PreparedShape { kind, columns, parameter_count } = shape;
        let command = head(source);
        let extra_source = (kind.retained_source() != Some(source)).then_some(source);
        let oid_capacity = oids.capacity().max(parameter_count);
        let reservation = self.host.memory().reserve(retained_prepared_bytes(extra_source.unwrap_or_default(), &command, oid_capacity, columns.as_deref())?)?;
        oids.try_reserve_exact(parameter_count.saturating_sub(oids.len()))
            .map_err(|cause| Anomaly::from_code(rtdb_value::errors::ALLOCATION_FAILED, cause.to_string()))?;
        oids.resize(parameter_count, 0);
        Ok(Arc::new(Prepared { body: PreparedBody::Ordinary { source: extra_source.map(str::to_owned), command, kind }, oids, columns, _reservation: reservation }))
    }

    fn retain_sql_prepare(&self, syntax: Arc<StatementToPrepare>, oids: Vec<i32>) -> Result<Arc<Prepared>> {
        let bound = oids.capacity().checked_mul(std::mem::size_of::<i32>())
            .and_then(|bytes| bytes.checked_add(8192)).ok_or_else(|| protocol("Prepared statement is too large"))?;
        let reservation = self.host.memory().reserve(bound)?;
        Ok(Arc::new(Prepared { body: PreparedBody::SqlPrepare(syntax), oids, columns: None, _reservation: reservation }))
    }

    async fn statement_for_sql(&mut self, name: &str) -> Result<Option<Arc<Prepared>>> {
        let Some(definition) = self.session.state().sql_preparation(name) else { return Ok(None) };
        let image = definition.image();
        let Some(body) = definition.body() else {
            let settings = PreparationSettings { search_path: &image.search_path, timezone: &image.timezone };
            let prepared = self.prepare_client(&image.source, Vec::new(), Some(settings)).await?;
            definition.remember_body(prepared.sql_body()?);
            return Ok(Some(prepared));
        };
        let shape = match body {
            SqlPreparedBody::Sql(prepared) => sql_shape(prepared.clone(), 0, false)?,
            SqlPreparedBody::Control(control) => control_shape(control.clone(), 0)?,
            SqlPreparedBody::CopyOut(prepared) => PreparedShape {
                kind: PreparedKind::CopyOut(prepared.clone()), columns: None, parameter_count: prepared.parameter_count(),
            },
            SqlPreparedBody::Prepare(syntax) => return self.retain_sql_prepare(Arc::clone(syntax), Vec::new()).map(Some),
        };
        self.retain_prepared(&image.source, Vec::new(), shape).map(Some)
    }

    async fn statement_for_protocol(&mut self, name: &str) -> Result<Option<Arc<Prepared>>> {
        match self.statements.get(name) {
            Some(statement) => Ok(Some(Arc::clone(&statement.prepared))),
            None => self.statement_for_sql(name).await,
        }
    }

    async fn install_sql_prepare<W: AsyncWrite + Unpin>(
        &mut self, name: String, prepared: Arc<Prepared>, complete_implicit: bool, writer: &mut Writer<W>,
    ) -> Step<()> {
        Self::planning_warnings(&prepared, writer).await?;
        self.session.state_mut().install_sql_preparation(name, prepared.source()?.to_owned(), prepared.sql_body()?)?;
        if complete_implicit {
            self.settle_simple_transaction().await?;
        }
        writer.string(b'C', "PREPARE").await
    }

    async fn planning_warnings<W: AsyncWrite + Unpin>(prepared: &Prepared, writer: &mut Writer<W>) -> Step<()> {
        if let Some(PreparedKind::Query(statement) | PreparedKind::CopyOut(statement) | PreparedKind::Dml(statement)) = prepared.ordinary_kind() {
            for notice in statement.notices() { writer.planning_warning(&notice.message).await?; }
        }
        Ok(())
    }

    async fn bind(&mut self, prepared: Arc<Prepared>, arguments: Option<BoundSqlArguments>, mut charges: Vec<Arc<MemoryReservation>>,
        formats: &[Format], read: Option<(StatementAdmission, CancellationToken)>,
    ) -> Result<Portal> {
        let (read, token) = match read {
            Some((context, token)) => (Some(context), token),
            None => (None, self.token()),
        };
        charges.push(self.host.memory().reserve(std::mem::size_of::<Portal>())?);
        let columns = match &prepared.columns {
            Some(columns) => {
                let (columns, charge) = bind_portal_columns(columns, formats, self.host.memory())?;
                if let Some(charge) = charge { charges.push(charge); }
                Some(columns)
            }
            None => None,
        };
        let mut portal = Portal { prepared: Arc::clone(&prepared), arguments, columns, state: PortalState::Ready, cancellation: token.clone(), _charges: charges, binding: None, reuse_dml_plan: false };
        let control_options = self.control_options();
        let cursor = match (prepared.ordinary_kind(), prepared.control()) {
            (Some(PreparedKind::CopyOut(query)), _) => {
                if self.session.state().is_read_write() { return Err(protocol("COPY TO requires a read transaction")); }
                portal.state = PortalState::Query(self.open_primed(&mut portal, query, Opened::CopyOut, read).await?);
                None
            },
            (Some(PreparedKind::Query(query)), _) => {
                portal.state = PortalState::Query(self.open_primed(&mut portal, query, Opened::Rows, read).await?);
                None
            },
            (_, Some(statement)) if statement.is_show() => {
                let args = bind_control_arguments(portal.arguments.as_ref(), self.host.memory())?;
                match Box::pin(self.session.execute_session_control(statement, args.as_ref(), &token, control_options)).await? {
                    ControlResult::Rows(cursor) => Some(ResultCursor::from(cursor)),
                    _ => return Err(protocol("SHOW did not produce rows")),
                }
            },
            (_, Some(statement)) if matches!(statement.kind(), ControlKind::Execute(_)) => {
                let args = bind_control_arguments(portal.arguments.as_ref(), self.host.memory())?;
                let ControlResult::ExecuteArrow { name, arguments, allocation: _allocation } =
                    Box::pin(self.session.execute_session_control(statement, args.as_ref(), &token, control_options)).await?
                else { return Err(protocol("EXECUTE did not produce arguments")); };
                let inner = self.statement_for_sql(&name).await?.ok_or_else(|| protocol("no prepared statement"))?;
                if !matches!(inner.ordinary_kind(), Some(PreparedKind::Query(_) | PreparedKind::Dml(_))) { return Err(Anomaly::from_code(crate::errors::UNSUPPORTED_EXECUTE, "EXECUTE only supports a prepared query or DML statement")); }
                if matches!(inner.ordinary_kind(), Some(PreparedKind::Query(_))) && arguments.as_record_batch().num_columns() != inner.oids.len() { return Err(protocol("EXECUTE argument count differs from prepared statement")); }
                let arguments = if arguments.as_record_batch().num_columns() == 0 { None } else {
                    Some(BoundSqlArguments::from_canonical_row(arguments, self.host.memory())?)
                };
                let mut inner = Box::pin(self.bind(inner, arguments, Vec::new(), formats, None)).await?;
                inner.reuse_dml_plan = true;
                return Ok(inner);
            }
            _ => None,
        };
        if let Some(cursor) = cursor {
            if let (Some(PreparedKind::Control(_)), Some(columns)) = (prepared.ordinary_kind(), &portal.columns) {
                let expected: Vec<PgType> = columns.iter().map(|column| column.ty).collect();
                crate::signature::PgSignature::admits_logical(&expected, cursor.runtime_schema())?;
            }
            portal.state = PortalState::Query(QueryPortal::new(cursor));
        }
        Ok(portal)
    }
    /// Opens the portal's query and pulls its first batch, opening it again on the newest root while a file it reads
    /// has gone. Nothing reaches the client before the first batch, so a restart never shows part of an answer.
    /// `read` is the context the statement was prepared on, if it is to run there; a restart takes a fresh one.
    async fn open_primed(&mut self, portal: &mut Portal, query: &PreparedSql, opened: Opened, read: Option<StatementAdmission>) -> Result<QueryPortal> {
        let token = &portal.cancellation.clone();
        let memory = &Arc::clone(self.host.memory());
        let arguments = portal.arguments.as_ref();
        let expected_types = portal.columns.as_ref().map(|columns| columns.iter().map(|column| column.ty).collect::<Vec<_>>());
        let expected_types = expected_types.as_deref();
        on_newest_root((self, read), |(connection, _)| connection.session.state().snapshot(), |(connection, read)| async move {
            let primed = connection.prime_once(read, query, opened, arguments, expected_types, token, memory).await;
            // A cancelled call is told so, whatever its read met, and no attempt follows a cancellation.
            let primed = if token.is_cancelled() { primed.map_err(|_| cancelled()) } else { primed };
            ((connection, None), primed)
        }).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn prime_once(
        &mut self, read: Option<StatementAdmission>, query: &PreparedSql, opened: Opened, arguments: Option<&BoundSqlArguments>,
        expected_types: Option<&[PgType]>, token: &CancellationToken, memory: &Arc<MemoryBudget>,
    ) -> Result<QueryPortal> {
        let _active = self.cancellations.enter(token);
        let context = match read {
            Some(context) => context,
            None => self.session.admit_statement_read(token).await?,
        };
        token.run_until_cancelled(std::pin::pin!(async {
            let cursor = match opened {
                Opened::CopyOut => context.execute_columns(query, arguments).await?,
                Opened::Rows => context.execute_rows(query, arguments).await?,
            };
            if let Some(expected) = expected_types {
                crate::signature::PgSignature::admits_logical(expected, cursor.runtime_schema())?;
            }
            let mut primed = QueryPortal::new(cursor);
            if let Err(lost) = primed.advance(memory).await {
                return Err(judged_loss(lost, &primed.cursor.statement_read()).await);
            }
            Ok(primed)
        })).await.ok_or_else(cancelled)?
    }

    fn control_options(&self) -> ControlExecutionOptions { ControlExecutionOptions { allow_failed_inspection: false } }
    fn record_transaction_error(&self) { if let Some(observer) = self.host.execution_observer() { observer.record_error(rtdb_observe::ExecutionError::Transaction); } }
    async fn description<W: AsyncWrite + Unpin>(columns: Option<&[Column]>, fallback: PgType, writer: &mut Writer<W>) -> Step<()> { match columns { Some(columns) => writer.columns(columns, fallback).await, None => writer.empty(b'n').await } }

    async fn execute<W: AsyncWrite + Unpin>(&mut self, portal: &mut Portal, limit: usize, commit_dml_before_reply: bool, writer: &mut Writer<W>) -> Step<()> {
        let prepared = Arc::clone(&portal.prepared);
        let control = prepared.control();
        self.session.require_accepted(control, self.control_options())?;
        self.session.state_mut().begin_unit();
        let (kind, command) = match &prepared.body {
            PreparedBody::Ordinary { kind, command, .. } => (kind, command.as_str()),
            PreparedBody::SqlPrepare(syntax) => return Box::pin(self.execute_sql_prepare(syntax, portal, writer)).await,
        };
        match (kind, control.map(SessionControl::kind)) {
            (PreparedKind::Empty, _) => writer.empty(b'I').await,
            (PreparedKind::Query(_), _) | (PreparedKind::Control(_), Some(
                ControlKind::Show(_) | ControlKind::ShowTransactionIsolationLevel | ControlKind::ShowSessionParameter,
            )) => {
                if let PreparedKind::Query(_) = kind {
                    self.begin_implicit(Lone::Reads)?;
                } else if control.is_some_and(SessionControl::requires_read_transaction) {
                    self.begin_implicit(Lone::Reads)?;
                }
                let token = portal.cancellation.clone(); let _active = self.cancellations.enter(&token);
                self.stream(portal, command, limit, writer).await
                    .map_err(|failure| cancellation_wins(&token, failure))
            }
            (PreparedKind::CopyOut(_), _) => {
                if limit != 0 { return Err(protocol("COPY TO cannot suspend a portal").into()); }
                self.begin_implicit(Lone::Reads)?;
                let PortalState::Query(query) = std::mem::replace(&mut portal.state, PortalState::Ready) else {
                    return Err(protocol("COPY TO portal has no cursor").into());
                };
                let memory = self.host.node().query_memory();
                let token = portal.cancellation.clone();
                let _active = self.cancellations.enter(&token);
                let first = match query.page {
                    PortalPage::Rows { batch, .. } => Some(batch),
                    PortalPage::Exhausted => None,
                    PortalPage::Pending => return Err(protocol("COPY TO portal has not been primed").into()),
                };
                drop(query.layout);
                Box::pin(crate::copy::write_arrow(query.cursor, first, &memory, &self.session, &token, writer)).await
                    .map_err(|failure| cancellation_wins(&token, failure))
            }
            (PreparedKind::Dml(statement), _) => {
                if self.session.state().is_read_only() { return Err(Anomaly::from_code(crate::errors::DML_IN_READ_ONLY_TX, "DML is not allowed in a READ ONLY transaction").with_context("query", prepared.source()?.into()).into()); }
                self.begin_implicit(Lone::Writes)?;
                if statement.prepared_schema().is_some() {
                    let token = portal.cancellation.clone();
                    let _active = self.cancellations.enter(&token);
                    if matches!(portal.state, PortalState::Ready) {
                        let (rows, read) = self.session.execute_bound_returning(statement, portal.arguments.clone(), &token).await?;
                        if commit_dml_before_reply { self.commit().await?; }
                        portal.state = PortalState::Returning(ReturningPortal { rows, read, layout: None, batch: 0, row: 0, sent: 0 });
                    }
                    return self.stream_returning(portal, command, limit, writer).await
                        .map_err(|failure| cancellation_wins(&token, failure))
                        .map_err(|failure| failure.with_write(if commit_dml_before_reply { WriteState::Committed } else { WriteState::NotSent }));
                }
                self.session.state_mut().execute_bound_dml(statement, portal.arguments.clone(), portal.reuse_dml_plan).await?;
                if commit_dml_before_reply { self.commit().await?; }
                match statement.ordered_index_command_tag() {
                    Some(tag) => writer.string(b'C', tag).await,
                    None => writer.string(b'C', dml_tag(command)).await,
                }
            }
            (PreparedKind::Control(control), _) => {
                let statement = control.statement();
                let _sample = matches!(statement.kind(), ControlKind::Commit).then(|| rtdb_observe::ExecutionSample::new(self.host.execution_observer(), rtdb_observe::ExecutionTimer::PgwireTransaction));
                let options = self.control_options();
                let args = bind_control_arguments(portal.arguments.as_ref(), self.host.memory())?;
                let result = Box::pin(self.session.execute_session_control(statement, args.as_ref(), &portal.cancellation, options)).await;
                if matches!(statement.kind(), ControlKind::Commit | ControlKind::Rollback) && self.session.state().status() == TransactionStatus::Idle { self.end_transaction(); }
                match result? {
                    ControlResult::Command { tag, parameter_status, allocation: _allocation, .. } => {
                        if matches!(statement.kind(), ControlKind::Begin) {
                            self.implicit = false;
                            self.drop_earlier_reads();
                        }
                        if matches!(statement.kind(), ControlKind::CloseAll) { self.retired.append(&mut self.portals); }
                        if let Some((name, value)) = parameter_status {
                            self.tell_settings(Some(&name.to_ascii_lowercase()), writer).await?;
                            writer.parameter(display_parameter(&name), wire_value(&name, &value)).await?;
                        }
                        if matches!(statement.kind(), ControlKind::DiscardAll) {
                            self.end_transaction();
                            self.statements.clear();
                            apply_startup(&mut self.session, &self.startup.parameters, writer).await?;
                            self.told = self.session.state().told();
                        }
                        writer.string(b'C', &tag).await
                    }
                    ControlResult::CopyIn { target, format, allocation: _allocation } => {
                        self.session.authorize_write()?;
                        self.session.state().require_write()?;
                        let autocommit = self.session.state().status() == TransactionStatus::Idle;
                        let (table, format) = target.resolve(format, self.session.state().settings().search_path())?;
                        let copy = crate::copy::CopyInput::new(
                            Arc::clone(self.host.entropy()), &self.config.scratch_parent, table, format, self.host.memory(), self.config.maximum_copy_bytes, autocommit,
                        )?;
                        let format = copy.wire_format().code() as u8;
                        self.copy = CopyMode::Streaming(copy);
                        writer.send(b'G', &[format, 0, 1, 0, format]).await?;
                        writer.flush().await
                    }
                    _ => Err(protocol("Unexpected control execution result").into()),
                }
            }
        }
    }

    async fn execute_sql_prepare<W: AsyncWrite + Unpin>(
        &mut self, syntax: &StatementToPrepare, portal: &mut Portal, writer: &mut Writer<W>,
    ) -> Step<()> {
        let args = bind_control_arguments(portal.arguments.as_ref(), self.host.memory())?;
        let _allocation = self.session.admit_frontend_prepare_arrow(args.as_ref(), &portal.cancellation).await?;
        let memory = Arc::clone(self.host.memory());
        let prepared = self.prepare_sql_child(syntax.child(&memory)?, None).await?;
        self.install_sql_prepare(syntax.name().to_owned(), prepared, false, writer).await
    }

    async fn prepare_sql_child(&mut self, child: PrepareChild<'_>, settings: Option<PreparationSettings<'_>>) -> Result<Arc<Prepared>> {
        match child {
            PrepareChild::Prepare(child) => self.retain_sql_prepare(Arc::new(child), Vec::new()),
            PrepareChild::Command(command) => self.prepare_batch_command(command, settings, false).await.map(|(prepared, _)| prepared),
        }
    }

    async fn stream_returning<W: AsyncWrite + Unpin>(
        &mut self, portal: &mut Portal, command: &str, limit: usize, writer: &mut Writer<W>,
    ) -> Step<()> {
        let command = if command == "INSERT" { "INSERT 0" } else { command };
        let returning = match &mut portal.state {
            PortalState::ReturningDone(sent) => return writer.command_rows(command, *sent).await,
            PortalState::Returning(returning) => returning,
            _ => return Err(protocol("RETURNING portal has no staged rows").into()),
        };
        let columns = portal.columns.as_deref().ok_or_else(|| protocol("RETURNING portal has no column descriptors"))?;
        let token = &portal.cancellation;
        let environment = self.environment()?;
        let memory = self.host.node().query_memory();
        let mut emitted = 0;
        while let Some(batch) = returning.rows.batches().get(returning.batch) {
            if limit != 0 && emitted == limit {
                break;
            }
            ResultLayout::refresh(&mut returning.layout, batch.as_record_batch().schema_ref(), &memory)?;
            let layout = returning.layout.as_ref().ok_or_else(|| protocol("RETURNING portal has no result layout"))?;
            let rows = batch.num_rows() - returning.row;
            let rows = if limit == 0 { rows } else { rows.min(limit - emitted) };
            returning.read.check_delivery().await?;
            self.session.check_read_access(token).await?;
            let rows = crate::wire::while_sending(token, async {
                let result = write_result_rows(batch, columns, layout, &environment, &memory, returning.row..returning.row + rows, writer).await;
                if !matches!(result, Err(Failure::Delivery(_))) { writer.flush().await?; }
                result
            }).await?;
            returning.row += rows;
            returning.sent = returning.sent.checked_add(rows as u64).ok_or_else(|| protocol("Result row count overflow"))?;
            emitted += rows;
            if returning.row == batch.num_rows() {
                returning.batch += 1;
                returning.row = 0;
            }
        }
        if returning.batch < returning.rows.batches().len() {
            writer.empty(b's').await?;
            return writer.flush().await;
        }
        let sent = returning.sent;
        portal.state = PortalState::ReturningDone(sent);
        writer.command_rows(command, sent).await
    }

    async fn stream<W: AsyncWrite + Unpin>(&mut self, portal: &mut Portal, command: &str, limit: usize, writer: &mut Writer<W>) -> Step<()> {
        let columns = portal.columns.as_deref().ok_or_else(|| protocol("Query portal has no column descriptors"))?;
        let token = &portal.cancellation;
        let PortalState::Query(query) = &mut portal.state else { return Err(protocol("Query portal has no cursor").into()); };
        let environment = self.environment()?; let mut emitted = 0;
        let memory = self.host.node().query_memory();
        let suspended = loop {
            let at_limit = limit != 0 && emitted == limit;
            if !at_limit && matches!(query.page, PortalPage::Pending) {
                if let Err(lost) = query.advance(self.host.memory()).await {
                    return Err(judged_loss(lost, &query.cursor.statement_read()).await.into());
                }
                // This call already required the cursor's own guard before sending
                // rows. The EOF pull just checked it again after their last flush.
                // An empty or resumed portal still needs its first delivery check.
                if emitted != 0 && matches!(query.page, PortalPage::Exhausted) { break false; }
            }
            query.cursor.check_delivery().await?;
            if at_limit { break true; }
            let PortalPage::Rows { batch, row } = &query.page else { break false; };
            let row = *row;
            let layout = query.layout.as_ref().ok_or_else(|| protocol("Query portal has no result layout"))?;
            let rows = batch.num_rows() - row;
            let rows = if limit == 0 { rows } else { rows.min(limit - emitted) };
            let consumption: Step<usize> = async {
                self.session.check_read_access(token).await?;
                crate::wire::while_sending(token, async {
                    let result = write_result_rows(batch, columns, layout, &environment, &memory, row..row + rows, writer).await;
                    if !matches!(result, Err(Failure::Delivery(_))) {
                        writer.flush().await?;
                    }
                    result
                }).await
            }.await;
            let rows = consumption.inspect_err(|_| query.cursor.record_consumer_error())?;
            query.page.delivered(rows);
            query.sent = query.sent.checked_add(rows as u64).ok_or_else(|| protocol("Result row count overflow"))?;
            emitted += rows;
        };
        self.session.check_read_access(token).await?;
        crate::wire::while_sending(token, async {
            if suspended {
                writer.empty(b's').await?;
                writer.flush().await
            } else {
                writer.command_rows(command, query.sent).await?;
                writer.flush().await?;
                Ok(())
            }
        }).await?;
        Ok(())
    }

    async fn simple<W: AsyncWrite + Unpin>(&mut self, source: &str, writer: &mut Writer<W>) -> Step<()> {
        self.extended = false; self.portals.remove("");
        match Box::pin(self.simple_statements(source, writer)).await {
            Ok(()) => (),
            Err(Failure::Delivery(failure)) => return Err(failure.into()),
            Err(Failure::Refused(error)) => writer.error(&error, self.fallback(), false).await?,
        }
        if !self.copy.is_streaming() { self.report_ready(writer).await?; }
        Ok(())
    }
    // Reuse the simple query's frame for binding, execution and settlement in turn.
    // Extended messages box each of these operations at dispatch.
    async fn simple_statements<W: AsyncWrite + Unpin>(
        &mut self, original: &str, writer: &mut Writer<W>,
    ) -> Step<()> {
        let normalized = normalized_simple_text(original);
        if let Some(marker) = simple_query_marker(normalized) {
            self.begin_implicit(Lone::Unknown)?;
            let result: Step<()> = async {
                self.session.require_told()?;
                match marker {
                    SimpleQueryMarker::Empty => writer.empty(b'I').await,
                    SimpleQueryMarker::Semicolon => {
                        writer.empty(b'n').await?;
                        writer.string(b'C', " 0").await
                    }
                }
            }.await;
            self.simple_statement_result(result, writer).await?;
            return self.settle_simple_transaction().await.map_err(Into::into);
        }

        let memory = Arc::clone(self.host.memory());
        let (source, _normalized_allocation) = if normalized.1.is_empty() {
            (Cow::Borrowed(normalized.0), None)
        } else {
            let allocation = memory.reserve(normalized.0.len() + normalized.1.len())?;
            (Cow::Owned([normalized.0, normalized.1].concat()), Some(allocation))
        };
        if let Some(cached) = self.session.shared_plans().and_then(|plans| plans.peek_cached_read(&source)) {
            let _admit = memory.reserve(source.len().saturating_mul(4).saturating_add(256))?;
            let single_autocommit = self.session.state().status() == TransactionStatus::Idle;
            self.begin_implicit(Lone::Unknown)?;
            let time = self.begin_statement();
            let result = time.run_retold_with(retold_failure, std::pin::pin!(self.run_cached_simple_read(&cached, single_autocommit, writer))).await;
            self.simple_statement_result(result, writer).await?;
            self.retired.clear();
            return self.settle_simple_transaction().await.map_err(Into::into);
        }
        let mut batch = StatementBatch::parse(&source, &memory)?;
        let single_autocommit = batch.is_single() && self.session.state().status() == TransactionStatus::Idle;
        while let Some(statement) = batch.next_for_execution() {
            let start_transaction = match &statement {
                BatchExecution::Prepare(_) => true,
                BatchExecution::Command(command) => command.starts_implicit_transaction(),
            };
            if start_transaction { self.begin_implicit(Lone::Unknown)?; }
            let time = self.begin_statement();
            let result = time.run_retold_with(retold_failure, std::pin::pin!(self.run_simple_statement(statement, single_autocommit, writer))).await;
            self.simple_statement_result(result, writer).await?;
            self.retired.clear();
        }
        drop(batch);
        self.settle_simple_transaction().await.map_err(Into::into)
    }

    async fn run_cached_simple_read<W: AsyncWrite + Unpin>(
        &mut self, cached: &rtdb_session::CachedSqlRead, commit_dml_before_reply: bool, writer: &mut Writer<W>,
    ) -> Step<()> {
        let source = cached.source();
        let options = self.options();
        let token = self.token();
        let admitting = !self.session.state().is_read_write();
        let _active = admitting.then(|| self.cancellations.enter(&token));
        let first = Some((options, token));
        let (prepared, read) = on_newest_root((&mut *self, first), |(connection, _)| connection.session.state().snapshot(), |(connection, first)| async move {
            let prepared = match first {
                Some((options, token)) => connection.prepare_cached_once(cached, options, token, admitting).await,
                None => Box::pin(connection.prepare_client_once(source, Vec::new(), None)).await.map(|prepared| (prepared, None)),
            };
            ((connection, None), prepared)
        }).await?;
        Self::planning_warnings(&prepared, writer).await?;
        if !prepared.oids.is_empty() { return Err(protocol("Parameters not allowed in simple queries").into()); }
        let mut portal = self.bind(prepared, None, Vec::new(), &[], read).await?;
        if portal.columns.is_some() { Self::description(portal.columns.as_deref(), self.fallback(), writer).await?; }
        self.execute(&mut portal, 0, commit_dml_before_reply, writer).await
    }

    /// Prepares the cached read from its plan. `admitting` hands on the read that the plan was bound to, for its execution.
    async fn prepare_cached_once(
        &mut self, cached: &rtdb_session::CachedSqlRead, options: StatementOptions, token: CancellationToken, admitting: bool,
    ) -> Result<(Arc<Prepared>, Option<(StatementAdmission, CancellationToken)>)> {
        let mut read = None;
        let prepared = if admitting {
            let context = self.session.admit_statement_read(&token).await?;
            let prepared = context.binding().prepare_cached_read(cached, options.into_search_path(), &[], true, self.session.shared_plans())?;
            read = Some((context, token));
            prepared
        } else {
            let context = self.session.prepare_statement_read(None, &token).await?;
            context.binding().prepare_cached_read(cached, options.into_search_path(), &[], true, self.session.shared_plans())?
        };
        let shape = sql_shape(prepared, 0, false)?;
        Ok((self.retain_prepared(cached.source(), Vec::new(), shape)?, read))
    }

    async fn run_simple_statement<W: AsyncWrite + Unpin>(&mut self, statement: BatchExecution<'_, '_>, commit_dml_before_reply: bool, writer: &mut Writer<W>) -> Step<()> {
        let command = match statement {
            BatchExecution::Command(command) => command,
            BatchExecution::Prepare(statement) => {
                let token = self.token();
                let _allocation = self.session.admit_frontend_prepare(&[], &token).await?;
                let (name, child) = statement.into_child()?;
                let prepared = Box::pin(self.prepare_sql_child(child, None)).await?;
                return self.install_sql_prepare(name, prepared, commit_dml_before_reply, writer).await;
            }
        };
        let (prepared, read) = Box::pin(self.prepare_batch_command(command, None, true)).await?;
        Self::planning_warnings(&prepared, writer).await?;
        if !prepared.oids.is_empty() { return Err(protocol("Parameters not allowed in simple queries").into()); }
        let mut portal = self.bind(prepared, None, Vec::new(), &[], read).await?;
        if portal.columns.is_some() { Self::description(portal.columns.as_deref(), self.fallback(), writer).await?; }
        self.execute(&mut portal, 0, commit_dml_before_reply, writer).await
    }

    async fn simple_statement_result<W: AsyncWrite + Unpin>(&mut self, result: Step<()>, writer: &mut Writer<W>) -> Step<()> {
        match result {
            Ok(()) => Ok(()),
            Err(Failure::Delivery(failure)) => Err(failure.into()),
            Err(Failure::Refused(error)) => {
                let error = self.session.state().of_transaction(error);
                if self.implicit {
                    self.session.state_mut().abandon();
                    self.end_transaction();
                } else {
                    self.session.state_mut().fail_transaction();
                }
                writer.error(&error, self.fallback(), false).await
            }
        }
    }

    async fn settle_simple_transaction(&mut self) -> Result<()> {
        if self.implicit {
            if self.session.state().failure_is_told() {
                self.rollback()?;
            } else {
                self.session.state_mut().renew_work();
                self.commit().await?;
            }
        }
        self.session.state_mut().end_unit();
        Ok(())
    }
}

fn control_shape(control: PreparedControl, declared_parameters: usize) -> Result<PreparedShape> {
    let statement = control.statement();
    let parameter_count = match statement.kind() {
        ControlKind::Execute(_) => statement.parameter_count(),
        ControlKind::CopyIn => 0,
        _ if statement.is_show() => 0,
        _ => declared_parameters,
    };
    let columns = statement.schema()?.map(|schema| schema.fields().iter().map(|field| {
        Ok(Column { name: field.name.clone(), ty: PgType::from_logical(&field.data_type)?, format: Format::Text })
    }).collect::<Result<_>>()).transpose()?;
    Ok(PreparedShape { kind: PreparedKind::Control(control), columns, parameter_count })
}

fn pg_parameter_hints(oids: &[i32]) -> (Vec<Option<LogicalType>>, bool) {
    let mut dynamic_pg = false;
    let hints = oids
        .iter()
        .map(|&oid| {
            if oid == 0 {
                None
            } else {
                match PgType::from_oid(oid).and_then(PgType::logical_type) {
                    Some(ty) => Some(ty),
                    None => {
                        dynamic_pg = true;
                        None
                    }
                }
            }
        })
        .collect();
    (hints, dynamic_pg)
}

fn sql_shape(prepared: PreparedSql, declared_parameters: usize, dynamic_pg: bool) -> Result<PreparedShape> {
    let columns = prepared.prepared_schema().map(|schema| {
        schema
            .fields()
            .iter()
            .map(|field| {
                let ty = if dynamic_pg { PgType::Default } else { PgType::from_logical(&field.data_type)? };
                Ok(Column { name: field.name.clone(), ty, format: Format::Text })
            })
            .collect::<Result<Arc<[Column]>>>()
    }).transpose()?;
    let parameter_count = if prepared.is_dml() && columns.is_none() { declared_parameters } else { prepared.parameter_count() };
    let kind = if prepared.is_dml() { PreparedKind::Dml(prepared) } else { PreparedKind::Query(prepared) };
    Ok(PreparedShape { kind, columns, parameter_count })
}

/// Offer one guarded chunk and report only complete rows. The caller flushes
/// and rechecks both guards before sending any further rows in the range.
async fn write_result_rows<W: AsyncWrite + Unpin>(
    batch: &FundedBatch, columns: &[Column], layout: &ResultLayout, environment: &SessionEnvironment,
    memory: &Arc<MemoryBudget>, rows: std::ops::Range<usize>, writer: &mut Writer<W>,
) -> Step<usize> {
    let count = u16::try_from(columns.len()).map_err(|_| protocol("Too many columns"))?;
    let batch = batch.as_record_batch();
    if columns.len() != batch.num_columns() || columns.len() != layout.types.len() {
        return Err(protocol("Result batch differs from the prepared column descriptors").into());
    }
    let schema = batch.schema_ref();
    let scratch = columns.len().checked_mul(std::mem::size_of::<ResultColumn<'_>>())
        .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(|| protocol("Result encoders are too large"))?;
    let _scratch = memory.reserve(scratch)?;
    let encoders: Vec<_> = columns.iter().zip(&layout.types).enumerate()
        .map(|(index, (column, ty))| {
            let encoder = CellEncoder::new(column.ty, column.format, ty, environment);
            ResultColumn::bind(encoder, schema.field(index), batch.column(index).as_ref())
        })
        .collect();
    // For narrow primitive rows, use more of the 64 KiB output buffer
    // without retaining a second copy. Check the byte target on whole
    // frames once the first 128 rows have been offered.
    const DEFAULT_ROWS: usize = 128;
    const MAX_PRIMITIVE_ROWS: usize = 1024;
    const BYTE_TARGET: usize = 48 * 1024;
    let max_rows = if rows.len() > DEFAULT_ROWS && encoders.iter().all(|column| matches!(column, ResultColumn::Primitive(_))) {
        MAX_PRIMITIVE_ROWS
    } else {
        DEFAULT_ROWS
    };
    let mut body = DataRow::new(memory)?;
    let mut cells = CellScratch::new(memory);
    let mut sent = 0;
    let mut bytes = 0usize;
    for row in rows.take(max_rows) {
        body.begin(count)?;
        for encoder in &encoders {
            encoder.write(row, &mut cells, &mut body)?;
        }
        let frame = body.frame()?;
        writer.finish_frame(frame).await?;
        sent += 1;
        bytes = bytes.saturating_add(frame.len());
        // Extend only if another equally sized group of rows would stay below the target.
        if sent == DEFAULT_ROWS && bytes >= BYTE_TARGET / 2 { break; }
        if sent > DEFAULT_ROWS && bytes >= BYTE_TARGET { break; }
    }
    Ok(sent)
}

fn retold_failure(failure: Failure) -> Failure {
    match failure {
        Failure::Refused(error) => StatementTime::retold(error).into(),
        other => other,
    }
}

/// A failure after the portal was cancelled reports the cancellation, unless the answer could not be delivered or the
/// refusal says that a write may have applied.
fn cancellation_wins(token: &CancellationToken, failure: Failure) -> Failure {
    match failure {
        Failure::Refused(error) if token.is_cancelled() && !write_unsettled(&error) => cancelled().into(),
        failure => failure,
    }
}

fn invalid_argument(error: Anomaly, index: usize, format: Format) -> Anomaly {
    if error.is_memory_exhausted() { return error; }
    let (code, format) = match format {
        Format::Text => (crate::errors::INVALID_ARG_TEXT, "text"),
        Format::Binary => (crate::errors::INVALID_ARG_BINARY, "binary"),
    };
    Anomaly { message: error.message, ..Anomaly::from_code(code, "") }
        .with_context("arg-idx", index.into()).with_context("arg-format", format.into())
}
fn item_format(formats: &[Format], count: usize, index: usize) -> Result<Format> {
    match formats {
        [] => Ok(Format::Text),
        [only] => Ok(*only),
        _ => formats.get(index).filter(|_| formats.len() == count).copied()
            .ok_or_else(|| protocol("Invalid format code count")),
    }
}
/// What an ordinary prepared statement retains beyond its `PreparedKind`, which
/// charges its own plan or control statement.
fn retained_prepared_bytes(source: &str, command: &str, oid_capacity: usize, columns: Option<&[Column]>) -> Result<usize> {
    let too_large = || protocol("Prepared statement is too large");
    let columns = columns.unwrap_or_default().iter().try_fold(0usize, |bytes, column| {
        bytes.checked_add(std::mem::size_of::<Column>()).and_then(|bytes| bytes.checked_add(column.name.capacity()))
    }).ok_or_else(too_large)?;
    [std::mem::size_of::<Prepared>(), source.len(), command.len(), columns]
        .into_iter()
        .try_fold(oid_capacity.checked_mul(std::mem::size_of::<i32>()).ok_or_else(too_large)?, |bytes, part| bytes.checked_add(part))
        .ok_or_else(too_large)
}
fn head(source: &str) -> String { source.split_whitespace().next().unwrap_or_default().to_ascii_uppercase() }
fn dml_tag(command: &str) -> &str { match command { "INSERT" => "INSERT 0 0", "UPDATE" => "UPDATE 0", "DELETE" => "DELETE 0", "PATCH" => "PATCH 0", "ERASE" => "ERASE 0", "CREATE" => "CREATE TABLE", command => command } }
fn portal_descriptor_bytes(columns: &[Column]) -> Result<usize> {
    columns.iter().try_fold(0usize, |bytes, column| {
        bytes.checked_add(std::mem::size_of::<Column>())
            .and_then(|bytes| bytes.checked_add(column.name.len()))
            .ok_or_else(|| protocol("Portal descriptors are too large"))
    })
}
/// A portal's descriptors in its result formats, shared with the statement's when the formats leave them unchanged.
/// Only allocates and charges descriptor memory when the portal must build its own copy.
fn bind_portal_columns(columns: &Arc<[Column]>, formats: &[Format], memory: &Arc<MemoryBudget>) -> Result<(Arc<[Column]>, Option<Arc<MemoryReservation>>)> {
    if formats.len() > 1 && formats.len() != columns.len() {
        let names = formats.iter().map(|format| match format {
            Format::Text => serde_json::Value::from("text"),
            Format::Binary => serde_json::Value::from("binary"),
        }).collect();
        return Err(Anomaly::from_code(crate::errors::INVALID_RESULT_FORMAT, "invalid result-format for query")
            .with_context("result-format", serde_json::Value::Array(names))
            .with_context("type-count", columns.len().into()));
    }
    let mut unchanged = true;
    for (index, column) in columns.iter().enumerate() { unchanged &= item_format(formats, columns.len(), index)? == column.format; }
    if unchanged { return Ok((Arc::clone(columns), None)); }
    let reservation = memory.reserve(portal_descriptor_bytes(columns)?)?;
    let bound: Arc<[Column]> = columns.iter().enumerate()
        .map(|(index, column)| Ok(Column { name: column.name.clone(), ty: column.ty, format: item_format(formats, columns.len(), index)? }))
        .collect::<Result<_>>()?;
    Ok((bound, Some(reservation)))
}

#[cfg(test)]
mod tests {
    use rtdb_columnar::ArrowCell;
    use super::row_codec::write_cell;
    use super::*;

    #[test]
    fn a_suspended_portal_keeps_only_unfinished_pages_and_reuses_the_layout() {
        use arrow_array::{ArrayRef, Int64Array, RecordBatch};

        let memory = MemoryBudget::new(1 << 20);
        let make_page = |values: Vec<i64>| {
            let column: ArrayRef = Arc::new(Int64Array::from(values));
            let batch = RecordBatch::try_from_iter([("n", column)]).unwrap();
            let batch = FundedBatch::admit_raw(batch, &memory).unwrap();
            let held = Arc::downgrade(batch.as_record_batch().column(0));
            (batch, held)
        };
        let mut layout = None;
        let (batch, held) = make_page(vec![1, 2, 3]);
        let mut page = PortalPage::received(Some(batch), &mut layout, &memory).unwrap();
        let charge = Arc::downgrade(&layout.as_ref().unwrap()._reservation);
        page.delivered(2);
        assert!(matches!(page, PortalPage::Rows { row: 2, .. }));
        assert!(held.upgrade().is_some());
        page.delivered(1);
        assert!(matches!(page, PortalPage::Pending));
        assert!(held.upgrade().is_none());
        assert_eq!(memory.used_bytes(), charge.upgrade().unwrap().bytes());

        let (empty, held) = make_page(Vec::new());
        page = PortalPage::received(Some(empty), &mut layout, &memory).unwrap();
        assert!(matches!(page, PortalPage::Pending));
        assert!(held.upgrade().is_none());
        let (next, held) = make_page(vec![4]);
        page = PortalPage::received(Some(next), &mut layout, &memory).unwrap();
        assert!(matches!(page, PortalPage::Rows { row: 0, .. }));
        assert!(charge.upgrade().is_some());
        page.delivered(1);
        assert!(held.upgrade().is_none());
        page = PortalPage::received(None, &mut layout, &memory).unwrap();
        assert!(matches!(page, PortalPage::Exhausted));
        assert!(layout.is_none());
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn result_chunks_count_only_complete_frames_up_to_the_portal_limit() {
        use arrow_array::{ArrayRef, RecordBatch, StringArray};

        let memory = MemoryBudget::new(1 << 22);
        let columns = [Column { name: "s".into(), ty: PgType::Text, format: Format::Text }];
        // One text column costs eleven bytes of framing in addition to its payload.
        for (width, available, expected) in [
            (4, 17, 17), (4, 1300, 1024), (117, 500, 384), (118, 500, 382),
            (180, 500, 258), (181, 500, 128), (400, 300, 128),
        ] {
            let item = "v".repeat(width);
            let text: ArrayRef = Arc::new(StringArray::from(vec![item.as_str(); 1320]));
            let batch = RecordBatch::try_from_iter([("s", text)]).unwrap();
            let layout = ResultLayout::new(batch.schema_ref(), &memory).unwrap();
            let batch = FundedBatch::admit_raw(batch, &memory).unwrap();
            let mut writer = Writer::new(Vec::new(), Arc::clone(&memory));
            let held = memory.used_bytes();
            let count = write_result_rows(&batch, &columns, &layout, &SessionEnvironment::default(), &memory, 9..9 + available, &mut writer).await.unwrap();
            assert_eq!(count, expected, "payload width {width}, {available} rows available");
            assert_eq!(memory.used_bytes(), held);
            let output = writer.into_inner();
            assert_eq!(output.len(), count * (width + 11));
            for frame in output.chunks_exact(width + 11) {
                assert_eq!(frame[0], b'D');
                assert_eq!(&frame[11..], item.as_bytes());
            }
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn result_rows_offer_each_complete_frame_once_and_no_prefix_of_a_refused_row() {
        use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
        use std::{io, pin::Pin, task::{Context, Poll}};

        #[derive(Default)]
        struct Writes(Vec<Vec<u8>>);
        impl AsyncWrite for Writes {
            fn poll_write(mut self: Pin<&mut Self>, _: &mut Context<'_>, bytes: &[u8]) -> Poll<io::Result<usize>> {
                self.0.push(bytes.to_vec());
                Poll::Ready(Ok(bytes.len()))
            }
            fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> { Poll::Ready(Ok(())) }
            fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> { Poll::Ready(Ok(())) }
        }

        let memory = MemoryBudget::new(1 << 20);
        let numbers: ArrayRef = Arc::new(Int64Array::from(vec![Some(42), None, Some(i64::MAX)]));
        let text: ArrayRef = Arc::new(StringArray::from(vec!["z", "", "withheld"]));
        let batch = RecordBatch::try_from_iter([("n", numbers), ("s", text)]).unwrap();
        let layout = ResultLayout::new(batch.schema_ref(), &memory).unwrap();
        let batch = FundedBatch::admit_raw(batch, &memory).unwrap();
        let columns = [
            Column { name: "n".into(), ty: PgType::Int4, format: Format::Binary },
            Column { name: "s".into(), ty: PgType::Text, format: Format::Text },
        ];
        let mut writer = Writer::new(Writes::default(), Arc::clone(&memory));
        let held = memory.used_bytes();
        writer.parameters(&[0; 16]).await.unwrap();
        writer.columns(&columns, PgType::Text).await.unwrap();
        let result = write_result_rows(&batch, &columns, &layout, &SessionEnvironment::default(), &memory, 0..3, &mut writer).await;
        let Err(Failure::Refused(error)) = result else { panic!("the third integer exceeds int4") };
        assert_eq!(crate::error::state(&error), "22003");
        assert_eq!(memory.used_bytes(), held);
        writer.send(b'Z', b"I").await.unwrap();
        let mut parameters = b"t\0\0\0\x46\0\x10".to_vec();
        for _ in 0..16 { parameters.extend_from_slice(&25i32.to_be_bytes()); }
        let mut description = b"T\0\0\0\x2e\0\x02".to_vec();
        description.extend_from_slice(b"n\0\0\0\0\0\0\0\0\0\0\x17\0\x04\xff\xff\xff\xff\0\x01");
        description.extend_from_slice(b"s\0\0\0\0\0\0\0\0\0\0\x19\xff\xff\xff\xff\xff\xff\0\0");
        assert_eq!(writer.into_inner().0, [
            parameters,
            description,
            b"D\0\0\0\x13\0\x02\0\0\0\x04\0\0\0\x2a\0\0\0\x01z".to_vec(),
            b"D\0\0\0\x0e\0\x02\xff\xff\xff\xff\0\0\0\0".to_vec(),
            b"Z\0\0\0\x05I".to_vec(),
        ]);
    }

    #[test]
    fn a_cancelled_portal_reports_its_cancellation_unless_delivery_failed() {
        let token = CancellationToken::new();
        let refusal = || Failure::from(Anomaly::from_code(crate::errors::POOL_CAPACITY, "pool full"));
        let Failure::Refused(error) = cancellation_wins(&token, refusal()) else { panic!("a live portal keeps its refusal") };
        assert_eq!(error.code, crate::errors::POOL_CAPACITY);
        token.cancel();
        let Failure::Refused(error) = cancellation_wins(&token, refusal()) else { panic!("a cancelled portal is refused") };
        assert_eq!(error.kind, cancelled().kind);
        let unsettled = Failure::from(Anomaly::from_code(crate::errors::POOL_CAPACITY, "pool full")).with_write(WriteState::MaybeHeld);
        let Failure::Refused(error) = cancellation_wins(&token, unsettled) else { panic!("the refusal stays one") };
        assert_eq!(crate::error::state(&error), "40003", "a cancellation never hides that a write may have applied");
        assert!(matches!(cancellation_wins(&token, crate::error::delivery("broken pipe")), Failure::Delivery(_)));
    }

    #[test]
    fn a_refusal_after_the_commit_of_a_write_leaves_its_completion_unknown() {
        let Failure::Refused(error) = Failure::from(cancelled()).with_write(WriteState::Committed) else { panic!("the refusal stays one") };
        assert_eq!(crate::error::state(&error), "40003");
        assert!(matches!(crate::error::delivery("broken pipe").with_write(WriteState::Committed), Failure::Delivery(_)));
    }

    #[test]
    fn result_layout_reuses_equal_schemas_under_a_full_budget() {
        use arrow_schema::{DataType, Field, Schema};
        use rtdb_storage_encoding::logical::ScalarType;

        let schema = Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, false),
            Field::new("s", DataType::Utf8, true),
        ]));
        let equal = Arc::new(schema.as_ref().clone());
        let memory = MemoryBudget::new(1 << 20);
        let mut cache = None;
        ResultLayout::refresh(&mut cache, &schema, &memory).unwrap();
        let charged = memory.used_bytes();
        assert!(charged > 0);
        let rest = memory.reserve(memory.available_bytes()).unwrap();

        ResultLayout::refresh(&mut cache, &equal, &memory).unwrap();
        let layout = cache.as_ref().unwrap();
        assert!(Arc::ptr_eq(&layout.schema, &schema));
        assert_eq!(layout.types.as_slice(), &[
            LogicalType::Scalar(ScalarType::I64),
            LogicalType::Scalar(ScalarType::Utf8).maybe(),
        ]);
        drop(rest);
        assert_eq!(memory.used_bytes(), charged);
        drop(cache);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn result_layout_replaces_changed_metadata_and_validates_new_fields() {
        use arrow_schema::Schema;
        use rtdb_storage_encoding::logical::ScalarType;

        let decimal = |scale| LogicalType::Scalar(ScalarType::Decimal { precision: 12, scale, bit_width: 128 });
        let field = |scale| rtdb_columnar::to_field("n", &decimal(scale)).unwrap();
        let first = Arc::new(Schema::new(vec![field(129)]));
        let second = Arc::new(Schema::new(vec![field(-130)]));
        assert_eq!(first.field(0).data_type(), second.field(0).data_type());

        let memory = MemoryBudget::new(1 << 20);
        let mut cache = None;
        ResultLayout::refresh(&mut cache, &first, &memory).unwrap();
        ResultLayout::refresh(&mut cache, &second, &memory).unwrap();
        assert_eq!(cache.as_ref().unwrap().types, [decimal(-130)]);

        let marked = Arc::new(Schema::new_with_metadata(second.fields().clone(), [("revision", "2")]));
        ResultLayout::refresh(&mut cache, &marked, &memory).unwrap();
        let layout = cache.as_ref().unwrap();
        assert!(Arc::ptr_eq(&layout.schema, &marked));
        assert_eq!(memory.used_bytes(), layout._reservation.bytes());

        let invalid = Arc::new(Schema::new(vec![field(-130).with_metadata([
            (rtdb_columnar::EXTENSION_NAME_KEY, "unknown-layout"),
        ])]));
        let error = ResultLayout::refresh(&mut cache, &invalid, &memory).unwrap_err();
        assert_eq!(error.code.name, "rtdb/unknown-arrow-extension");
        assert!(cache.is_none());
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn postgres_arrow_cells_match_the_value_codec_in_both_formats() {
        use rtdb_storage_encoding::logical::{LogicalType, ScalarType, TimeUnit};

        let environment = SessionEnvironment::default();
        let memory = MemoryBudget::new(1 << 20);
        let instant = Value::instant(-1001, TimeUnit::Nanosecond, "UTC");
        let cases = [
            (PgType::Date, Value::DateDay(-7)),
            (PgType::Date, Value::DateMilli(-1)),
            (PgType::Time, Value::Time { value: 1234567, unit: TimeUnit::Nanosecond, bit_width: 64 }),
            (PgType::Time, Value::Time { value: 1234, unit: TimeUnit::Millisecond, bit_width: 32 }),
            (PgType::Interval, Value::IntervalYearMonth(-13)),
            (PgType::Interval, Value::IntervalDayTime { days: 1, milliseconds: -1001 }),
            (PgType::Interval, Value::IntervalMonthDayMicro { months: 13, days: -2, nanoseconds: 456_000 }),
            (PgType::Interval, Value::IntervalMonthDayNano { months: -13, days: 2, nanoseconds: -456_789 }),
            (PgType::Duration, Value::Duration { value: -123456789, unit: TimeUnit::Nanosecond }),
            (PgType::TsTzRange, Value::TimestampTzRange(rtdb_storage_encoding::period_relation::Period::new(None, Some(-1001)).unwrap())),
            (PgType::TsTzRange, Value::TimestampTzRange(rtdb_storage_encoding::period_relation::Period::new(Some(1234567), None).unwrap())),
            (PgType::Oid, Value::Oid(-1)),
            (PgType::RegClass, Value::RegClass(-2)),
            (PgType::RegProc, Value::RegProc(3)),
            (PgType::Oid, Value::I32(-4)),
            (PgType::Bytes, Value::Binary(vec![0, 9, 127, 255])),
            (PgType::Bytes, Value::FixedSizeBinary(vec![1, 2, 3])),
            (PgType::Uuid, Value::Uuid([3; 16])),
            (PgType::Float4, Value::F32(-0.0)),
            (PgType::Float8, Value::F32(1.0 / 3.0)),
            (PgType::Timestamp, instant.clone()),
            (PgType::TimestampTz, instant),
        ];
        for (ty, value) in cases {
            let logical = value.logical_type().maybe();
            let field = rtdb_columnar::to_field("result", &logical).unwrap();
            let array = rtdb_columnar::copy_array(&logical, &[Value::Null, value.clone()]).unwrap();
            for format in [Format::Text, Format::Binary] {
                let encoder = CellEncoder::new(ty, format, &logical, &environment);
                let mut actual = DataRow::new(&memory).unwrap();
                write_cell(&encoder, ArrowCell { field: &field, array: array.as_ref(), row: 0 }, &mut CellScratch::new(&memory), &mut actual).unwrap();
                assert_eq!(actual.bytes.as_ref(), &(-1i32).to_be_bytes());
                actual.bytes.clear();
                let direct = write_cell(&encoder, ArrowCell { field: &field, array: array.as_ref(), row: 1 }, &mut CellScratch::new(&memory), &mut actual);
                match crate::codec::encode_value(ty, format, &value, &environment) {
                    Ok(payload) => {
                        direct.unwrap();
                        assert_eq!(&actual.bytes[..4], &(payload.len() as i32).to_be_bytes());
                        assert_eq!(&actual.bytes[4..], payload.as_slice());
                    }
                    Err(error) => {
                        assert_eq!(direct.unwrap_err(), error);
                        assert!(actual.bytes.is_empty());
                    }
                }
            }
        }
        let logical = LogicalType::Scalar(ScalarType::I64).join(&LogicalType::Scalar(ScalarType::I32));
        let field = rtdb_columnar::to_field("result", &logical).unwrap();
        let array = rtdb_columnar::copy_array(&logical, &[Value::I64(7), Value::I32(-5)]).unwrap();
        let mut output = DataRow::new(&memory).unwrap();
        let encoder = CellEncoder::new(PgType::Int8, Format::Text, &logical, &environment);
        for row in 0..array.len() {
            write_cell(&encoder, ArrowCell { field: &field, array: array.as_ref(), row }, &mut CellScratch::new(&memory), &mut output).unwrap();
        }
        assert_eq!(output.bytes.as_ref(), b"\0\0\0\x017\0\0\0\x02-5");
    }

    #[test]
    fn integer_cells_outside_the_declared_width_are_refused_not_wrapped() {
        use rtdb_storage_encoding::logical::{LogicalType, ScalarType};

        let environment = SessionEnvironment::default();
        let memory = MemoryBudget::new(1 << 20);
        let logical = LogicalType::Scalar(ScalarType::I64);
        let field = rtdb_columnar::to_field("result", &logical).unwrap();
        let cases = [
            (PgType::Int2, i64::from(i16::MIN), true), (PgType::Int2, i64::from(i16::MAX), true),
            (PgType::Int2, i64::from(i16::MIN) - 1, false), (PgType::Int2, i64::from(i16::MAX) + 1, false),
            (PgType::Int4, i64::from(i32::MIN), true), (PgType::Int4, i64::from(i32::MAX), true),
            (PgType::Int4, i64::from(i32::MIN) - 1, false), (PgType::Int4, i64::from(i32::MAX) + 1, false),
            (PgType::Int8, i64::MIN, true), (PgType::Int8, i64::MAX, true),
        ];
        for (ty, integer, fits) in cases {
            let value = Value::I64(integer);
            let array = rtdb_columnar::copy_array(&logical, std::slice::from_ref(&value)).unwrap();
            for format in [Format::Text, Format::Binary] {
                let encoder = CellEncoder::new(ty, format, &logical, &environment);
                let mut actual = DataRow::new(&memory).unwrap();
                let direct = write_cell(&encoder, ArrowCell { field: &field, array: array.as_ref(), row: 0 }, &mut CellScratch::new(&memory), &mut actual);
                let codec = crate::codec::encode_value(ty, format, &value, &environment);
                if fits {
                    let payload = codec.unwrap();
                    direct.unwrap();
                    assert_eq!(&actual.bytes[4..], payload.as_slice());
                    let decoded = match format {
                        Format::Text => std::str::from_utf8(&payload).unwrap().parse::<i64>().unwrap(),
                        Format::Binary => match payload.len() {
                            2 => i64::from(i16::from_be_bytes(payload.try_into().unwrap())),
                            4 => i64::from(i32::from_be_bytes(payload.try_into().unwrap())),
                            _ => i64::from_be_bytes(payload.try_into().unwrap()),
                        },
                    };
                    assert_eq!(decoded, integer, "{ty:?} {format:?}");
                } else {
                    let error = direct.unwrap_err();
                    assert_eq!(error.code.name, "rtdb.pg-codec/integer-out-of-range");
                    assert_eq!(crate::error::state(&error), "22003");
                    assert_eq!(codec.unwrap_err(), error);
                }
            }
        }
    }

    #[test]
    fn postgres_numeric_arrow_cells_write_length_prefixed_wire_bytes() {
        let cases: [(u16, i128, i32, &str, &[i16], usize); 7] = [
            (32, 0, 0, "0", &[0, -1, 0x4000, 0], 0),
            (64, -12345, 2, "-123.45", &[2, 0, 0x4000, 2, 123, 4500], 0),
            (64, 0, -5, "0E+5", &[0, -1, 0x4000, 0], 0),
            (128, 12345, 4, "1.2345", &[2, 0, 0, 4, 1, 2345], 0),
            (128, 0, 3, "0.000", &[1, -1, 0x4000, 3, 0], 0),
            (256, 3, -4101, "3E+4101", &[1026, 1025, 0, 0, 30], 1025),
            (256, -123, 129, "-1.23E-127", &[2, -32, 0x4000, 129, 12, 3000], 0),
        ];
        let environment = SessionEnvironment::default();
        let memory = MemoryBudget::new(1 << 20);
        for (width, coefficient, scale, text, header_and_digits, zero_groups) in cases {
            let bytes = coefficient.to_be_bytes();
            let unscaled = if width == 256 {
                let mut wide = vec![if coefficient < 0 { 0xff } else { 0 }; 32];
                wide[16..].copy_from_slice(&bytes);
                wide
            } else {
                bytes[bytes.len() - usize::from(width / 8)..].to_vec()
            };
            let value = Value::Decimal(rtdb_storage_encoding::decimal_text::DecimalValue::new(unscaled, 8, scale, width).unwrap());
            let logical = value.logical_type().maybe();
            let field = rtdb_columnar::to_field("numeric", &logical).unwrap();
            let array = rtdb_columnar::copy_array(&logical, &[value.clone(), Value::Null]).unwrap();
            let mut binary = header_and_digits.iter().flat_map(|word| word.to_be_bytes()).collect::<Vec<_>>();
            binary.resize(binary.len() + zero_groups * 2, 0);
            for (format, payload) in [(Format::Binary, binary.as_slice()), (Format::Text, text.as_bytes())] {
                let encoder = CellEncoder::new(PgType::Numeric, format, &logical, &environment);
                let mut output = DataRow::new(&memory).unwrap();
                output.cell(b"previous").unwrap();
                let start = output.bytes.len();
                for row in 0..2 {
                    let cell = ArrowCell { field: &field, array: array.as_ref(), row };
                    write_cell(&encoder, cell, &mut CellScratch::new(&memory), &mut output).unwrap();
                }
                let end = start + 4 + payload.len();
                assert_eq!(&output.bytes[start..start + 4], &(payload.len() as i32).to_be_bytes());
                assert_eq!(&output.bytes[start + 4..end], payload);
                assert_eq!(&output.bytes[end..], &(-1i32).to_be_bytes());
                let owned = crate::codec::encode_value(PgType::Numeric, format, &value, &environment).unwrap();
                assert_eq!(owned.as_slice(), payload);
                assert_eq!(memory.used_bytes(), output.bytes.capacity() + 256);
            }
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn postgres_numeric_arrow_cells_preserve_scale_and_admission_errors() {
        let environment = SessionEnvironment::default();
        for (scale, limit, code) in [
            (i32::MIN, 256, "rtdb.pg-codec/invalid-value"),
            (i32::MAX, 16_384, "rtdb.pg-codec/numeric-overflow"),
            (-4101, 256, "rtdb/memory-budget-exceeded"),
            (-4101, 8192 + 256, "rtdb/memory-budget-exceeded"),
        ] {
            let value = Value::Decimal(rtdb_storage_encoding::decimal_text::DecimalValue::new(3i128.to_be_bytes().to_vec(), 8, scale, 128).unwrap());
            let logical = value.logical_type();
            let field = rtdb_columnar::to_field("numeric", &logical).unwrap();
            let array = rtdb_columnar::copy_array(&logical, std::slice::from_ref(&value)).unwrap();
            let cell = ArrowCell { field: &field, array: array.as_ref(), row: 0 };
            let memory = MemoryBudget::new(limit);
            let mut output = DataRow::new(&memory).unwrap();
            let encoder = CellEncoder::new(PgType::Numeric, Format::Binary, &logical, &environment);
            let error = write_cell(&encoder, cell, &mut CellScratch::new(&memory), &mut output).unwrap_err();
            assert_eq!(error.code.name, code);
            if matches!(scale, i32::MIN | i32::MAX) {
                assert_eq!(error, crate::codec::encode_value(PgType::Numeric, Format::Binary, &value, &environment).unwrap_err());
            }
            assert!(output.bytes.is_empty());
            assert_eq!(memory.used_bytes(), 256);
        }
    }

    #[test]
    fn postgres_json_arrow_cells_write_into_the_reserved_row() {
        let text = "\"\n\0\\é".repeat(4_000);
        let value = Value::Struct(rtdb_storage_encoding::ordered::StructFields::from([
            ("typed".into(), Value::list(vec![
                Value::Bool(true),
                Value::U64(u64::MAX),
                Value::F32(-0.0),
                Value::F64(5e-9),
                Value::Keyword(rtdb_storage_encoding::id::Keyword::from_name("x/y")),
                Value::Time { value: 123, unit: rtdb_storage_encoding::logical::TimeUnit::Nanosecond, bit_width: 64 },
                Value::instant(-1001, rtdb_storage_encoding::logical::TimeUnit::Nanosecond, "Europe/London"),
                Value::Uuid([3; 16]),
                Value::Null,
            ])),
            ("omitted".into(), Value::Null),
            ("escaped\"key".into(), Value::Utf8(text)),
            ("map".into(), Value::Map { sorted: false, entries: vec![(Value::I64(-1), Value::Null)] }),
        ]));
        let logical = value.logical_type();
        let field = rtdb_columnar::to_field("value", &logical).unwrap();
        let array = rtdb_columnar::copy_array(&logical, std::slice::from_ref(&value)).unwrap();
        let cell = ArrowCell { field: &field, array: array.as_ref(), row: 0 };
        let environment = SessionEnvironment::default();
        let memory = MemoryBudget::new(256 << 10);
        for ty in [PgType::Json, PgType::JsonLd, PgType::Default] {
            for format in [Format::Text, Format::Binary] {
                let expected = crate::codec::encode_value(ty, format, &value, &environment).unwrap();
                let encoder = CellEncoder::new(ty, format, &logical, &environment);
                let mut actual = DataRow::new(&memory).unwrap();
                actual.cell(b"previous").unwrap();
                let start = actual.bytes.len();
                write_cell(&encoder, cell, &mut CellScratch::new(&memory), &mut actual).unwrap();
                assert_eq!(&actual.bytes[start..start + 4], &(expected.len() as i32).to_be_bytes());
                assert_eq!(&actual.bytes[start + 4..], &expected);
                assert_eq!(memory.used_bytes(), actual.bytes.capacity() + 256);
            }
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn postgres_json_arrow_cells_report_encoding_errors_before_row_growth_errors() {
        let environment = SessionEnvironment::default();
        let memory = MemoryBudget::new(1024);
        for last in [Value::F64(f64::INFINITY), Value::F64(1.0)] {
            let value = Value::list(vec![Value::Utf8("x".repeat(1000)), last.clone()]);
            let logical = value.logical_type();
            let field = rtdb_columnar::to_field("value", &logical).unwrap();
            let array = rtdb_columnar::copy_array(&logical, &[value.clone()]).unwrap();
            let mut output = DataRow::new(&memory).unwrap();
            let cell = ArrowCell { field: &field, array: array.as_ref(), row: 0 };
            let encoder = CellEncoder::new(PgType::Json, Format::Text, &logical, &environment);
            let actual = write_cell(&encoder, cell, &mut CellScratch::new(&memory), &mut output).unwrap_err();
            if let Err(expected) = crate::codec::encode_value(PgType::Json, Format::Text, &value, &environment) {
                assert_eq!(actual, expected);
            } else {
                assert_eq!(actual.code, memory.reserve(1024).unwrap_err().code);
            }
        }
    }

    #[test]
    fn postgres_text_bytea_charges_its_wire_allocation_until_drop() {
        let memory = MemoryBudget::new(1 << 20);
        let input = vec![0xc0; 20 * 1024];
        let values = arrow_array::BinaryArray::from(vec![input.as_slice()]);
        let field = arrow_schema::Field::new("b", arrow_schema::DataType::Binary, false);
        let mut output = DataRow::new(&memory).unwrap();
        let logical = LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Binary);
        let env = SessionEnvironment::default();
        let encoder = CellEncoder::new(PgType::Bytes, Format::Text, &logical, &env);
        write_cell(&encoder, ArrowCell { field: &field, array: &values, row: 0 }, &mut CellScratch::new(&memory), &mut output).unwrap();
        assert_eq!(output.bytes.len(), 6 + input.len() * 2);
        assert!(memory.used_bytes() >= output.bytes.capacity());
        drop(output);
        assert_eq!(memory.used_bytes(), 0);
    }

    fn simple_query_marker(source: &str) -> Option<SimpleQueryMarker> {
        super::simple_query_marker(normalized_simple_text(source))
    }

    #[test]
    fn whole_simple_markers_use_java_blankness_comments_and_regex_end_anchors() {
        for source in [
            "", ";", ";\r\n", ";\u{b}\u{2028}", ";\u{2029}", "-- end;\u{85}",
            "\u{2003}-- first\r -- second\r\n\t-- last", "\u{1c}\u{3000}",
        ] {
            assert_eq!(simple_query_marker(source), Some(SimpleQueryMarker::Empty), "{source:?}");
        }
        for source in [
            ";;", ";\u{2028}\n", "\u{1c}\t\u{2003};; ", ";\u{a0}", ";-- comment", ";;\u{85}",
        ] {
            assert_eq!(simple_query_marker(source), Some(SimpleQueryMarker::Semicolon), "{source:?}");
        }
        for source in [
            ";\u{85}", "\u{85};@", "\u{a0};@", "/* only a block comment */", "-- a\n/* block */", "SELECT 1;",
        ] {
            assert_eq!(simple_query_marker(source), None, "{source:?}");
        }
    }

    #[test]
    fn argument_reclassification_preserves_nullable_messages_and_parameter_location() {
        for message in [None, Some(String::new()), Some("invalid input".into())] {
            for (format, code, name) in [
                (Format::Text, crate::errors::INVALID_ARG_TEXT, "text"),
                (Format::Binary, crate::errors::INVALID_ARG_BINARY, "binary"),
            ] {
                let error = invalid_argument(Anomaly { message: message.clone(), ..Anomaly::from_code(rtdb_value::error::Code::new("test/decode", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "") }, 2, format);
                assert_eq!(error.message, message);
                assert_eq!(error.category(), rtdb_value::error::AnomalyCategory::Incorrect);
                assert_eq!(error.code, code);
                assert_eq!(error.context["arg-idx"], 2);
                assert_eq!(error.context["arg-format"], name);
            }
        }
    }

    #[test]
    fn portals_share_statement_descriptors_only_when_their_result_formats_match() {
        let columns: Arc<[Column]> = Arc::from([
            Column { name: "a".into(), ty: PgType::Int8, format: Format::Text },
            Column { name: "b".into(), ty: PgType::Text, format: Format::Text },
        ]);
        let memory = MemoryBudget::new(1 << 16);
        for formats in [&[][..], &[Format::Text], &[Format::Text, Format::Text]] {
            let (bound, charge) = bind_portal_columns(&columns, formats, &memory).unwrap();
            assert!(Arc::ptr_eq(&bound, &columns), "{formats:?}");
            assert!(charge.is_none());
            assert_eq!(memory.used_bytes(), 0);
        }
        for (formats, expected) in [(&[Format::Binary][..], [Format::Binary, Format::Binary]), (&[Format::Text, Format::Binary][..], [Format::Text, Format::Binary])] {
            let (bound, charge) = bind_portal_columns(&columns, formats, &memory).unwrap();
            assert!(!Arc::ptr_eq(&bound, &columns));
            assert_eq!(bound.iter().map(|column| column.format).collect::<Vec<_>>(), expected);
            assert!(bound.iter().zip(columns.iter()).all(|(bound, column)| bound.name == column.name && bound.ty == column.ty));
            assert!(charge.is_some());
            assert_eq!(memory.used_bytes(), portal_descriptor_bytes(&columns).unwrap());
        }
    }

    #[test]
    fn idle_connections_and_frontend_messages_keep_statement_buffers_out_of_their_frames() {
        fn check<A, F: Future>(name: &str, limit: usize, _build: impl FnOnce(A) -> F) {
            let bytes = std::mem::size_of::<F>();
            assert!(bytes <= limit, "{name} holds {bytes} bytes, limit {limit}");
        }
        type Protocol = &'static mut ProtocolSession;
        type Output = &'static mut Writer<tokio::io::Sink>;
        check("connection", 24 * 1024, crate::connection::ConnectionDriver::run);
        check("message", 8 * 1024, |(session, frame, output): (Protocol, Frame, Output)| {
            session.handle(frame, output)
        });
        check("simple query", 24 * 1024, |(session, output): (Protocol, Output)| {
            session.simple_statements("SELECT 1", output)
        });
    }

    #[test]
    fn command_tags_come_from_the_upper_cased_first_word() {
        assert_eq!(head("  select\n1"), "SELECT");
        for (command, tag) in [("INSERT", "INSERT 0 0"), ("UPDATE", "UPDATE 0"), ("DELETE", "DELETE 0"), ("PATCH", "PATCH 0"), ("ERASE", "ERASE 0"), ("CREATE", "CREATE TABLE"), ("MERGE", "MERGE"), ("", "")] {
            assert_eq!(dml_tag(command), tag);
        }
    }

    #[test]
    fn parsed_sql_lru_cache_promotes_hits_evicts_oldest_and_skips_oversized_sql() {
        let mut cache = ParsedSqlCache::new(2);
        let a = OrdinaryNonControl { start: 0, end: 10 };
        let b = OrdinaryNonControl { start: 1, end: 11 };
        let c = OrdinaryNonControl { start: 0, end: 12 };
        cache.insert("SELECT 1", a);
        cache.insert("INSERT INTO t VALUES ($1)", b);
        // Promote "SELECT 1" so the INSERT becomes LRU.
        assert_eq!(cache.get("SELECT 1"), Some(a));
        cache.insert("UPDATE t SET v = $1", c);
        assert_eq!(cache.get("INSERT INTO t VALUES ($1)"), None);
        assert_eq!(cache.get("SELECT 1"), Some(a));
        assert_eq!(cache.get("UPDATE t SET v = $1"), Some(c));

        let huge = "x".repeat(ParsedSqlCache::MAX_SQL_BYTES + 1);
        cache.insert(&huge, a);
        assert_eq!(cache.get(&huge), None);
    }
}
