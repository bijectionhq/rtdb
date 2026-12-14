use std::{borrow::Cow, collections::BTreeMap};
use std::sync::{Arc, Weak};
use arrow_schema::SchemaRef;
use rtdb_columnar::FundedBatch;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_session::host::SessionHost;
use rtdb_session::{connection::{ControlExecutionOptions, ControlResult}, session::Session, PreparedSql, ResultCursor, StatementAdmission, StatementBinding, StatementRead};
use rtdb_session::session::{CommitResult, TransactionStatus};
use rtdb_session::restart::{Restarts, after_delivery, restarts};
mod row_codec;
use row_codec::{DataRow, decode_transit_argument, write_cell};

use rtdb_pg_codec::{CellEncoder, Format, PgType, SessionEnvironment};
use rtdb_session::{connection::{ControlKind, SessionControl}};
use rtdb_session::connection::ControlArguments;
use rtdb_session::BoundSqlArguments;
use rtdb_session::StatementOptions;
use rtdb_session::sql_preparation::{PreparedSessionControl as PreparedControl, SqlPreparedBody};
use rtdb_session::statement_batch::{BatchCommand, BatchExecution, BatchStatement, ExtendedParse, ExtendedStatement, PrepareChild, StatementBatch, StatementToPrepare};
use rtdb_value::{error::{Anomaly, Result}, logical::LogicalType, value::Value};
use tokio::io::AsyncWrite;
use tokio_util::sync::CancellationToken;
use crate::{
    GATEWAY_SESSION_STATE_TAG, ServerConfig,
    compat::{SimpleQueryMarker, normalized_simple_text, simple_query_marker},
    connection::{Startup, apply_startup, display_parameter},
    error::{Failure, Step, cancelled, protocol},
    handoff::{PgHandoff, PreparedPgStatement, decode_gateway_restore, open_handoff, seal_handoff},
    server::CancellationSlot,
    wire::{Column, Frame, Input, Writer},
};

fn bind_control_arguments(arguments: Option<&BoundSqlArguments>, memory: &Arc<MemoryBudget>) -> Result<Option<ControlArguments>> {
    arguments.map(|args| {
        let batch = args.page();
        ControlArguments::from_arrow(batch, args.execution_types(), memory)
    }).transpose()
}

enum PreparedKind { Empty, Query(PreparedSql), CopyOut(PreparedSql), Dml(PreparedSql), Control(PreparedControl) }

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
    Ordinary { source: String, command: String, kind: PreparedKind },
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

    fn source(&self) -> &str {
        match &self.body {
            PreparedBody::Ordinary { source, .. } => source,
            PreparedBody::SqlPrepare(syntax) => syntax.source(),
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
    batch: Option<FundedBatch>,
    layout: Option<ResultLayout>,
    row: usize,
    sent: u64,
    /// The cursor has answered its last batch, which may have been the first, pulled before the portal ran.
    exhausted: bool,
}

impl QueryPortal {
    fn new(cursor: ResultCursor) -> Self {
        Self { cursor, batch: None, layout: None, row: 0, sent: 0, exhausted: false }
    }

    async fn advance(&mut self, memory: &Arc<MemoryBudget>) -> Result<()> {
        if self.exhausted {
            self.batch = None;
            self.layout = None;
            return Ok(());
        }
        loop {
            self.batch = self.cursor.next_batch().await?;
            self.row = 0;
            if self.batch.as_ref().is_none_or(|batch| batch.num_rows() != 0) {
                break;
            }
        }
        if let Some(batch) = self.batch.take() {
            ResultLayout::refresh(&mut self.layout, batch.as_record_batch().schema_ref(), memory)?;
            self.batch = Some(batch);
        } else {
            self.layout = None;
            self.exhausted = true;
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
        let metadata = schema.metadata();
        let base = metadata.capacity().checked_mul(64).and_then(|slots| slots.checked_add(256)).ok_or_else(overflow)?;
        let schema_bytes = metadata.iter().try_fold(base, |bytes, (key, value)| {
            bytes.checked_add(key.capacity()).and_then(|bytes| bytes.checked_add(value.capacity())).ok_or_else(overflow)
        })?;
        let schema_bytes = schema.fields().iter().try_fold(schema_bytes, |bytes, field| {
            bytes.checked_add(field.size()).and_then(|bytes| bytes.checked_add(64)).ok_or_else(overflow)
        })?;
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
        Arc::get_mut(&mut reservation).expect("Result layout owns its reservation").shrink_to(retained)?;
        Ok(Self { schema: Arc::clone(schema), types, _reservation: reservation })
    }
}

struct ReturningPortal {
    rows: rtdb_session::ReturnedRows,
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
    fn retention_deadline(&self) -> Option<tokio::time::Instant> {
        match &self.state {
            PortalState::Query(query) => query.cursor.retention_deadline().map(rtdb_effects::Tick::into_tokio),
            PortalState::Returning(returning) => returning.read.retention_deadline().map(rtdb_effects::Tick::into_tokio),
            PortalState::Ready | PortalState::ReturningDone(_) => None,
        }
    }
}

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

pub(crate) struct ProtocolSession {
    session: Session,
    host: SessionHost,
    config: Arc<ServerConfig>,
    startup: Startup,
    cancellations: Arc<CancellationSlot>,
    extended: bool,
    skip_until_sync: bool,
    implicit: bool,
    first_message_received: bool,
    /// Whether a named statement changed since the last `State` frame; the session's image is compared by digest.
    handoff_dirty: bool,
    /// Whether the peer declared itself a gateway with its first message (a restore frame, empty for a fresh session):
    /// only such a connection is sent `State` frames, so a client on a gateway listener never sees the reserved tag.
    gateway_attached: bool,
    transaction_generation: u64,
    /// The digest of the session image the last `State` frame carried.
    reported_image: Option<[u8; 32]>,
    statements: BTreeMap<String, RegisteredStatement>,
    portals: BTreeMap<String, Portal>,
    /// Portals a finished transaction closed, dropped once the message that closed them has been answered.
    retired: BTreeMap<String, Portal>,
    copy: CopyMode,
    /// The encoding environment last built, with the identity of the session settings it copied.
    environment_cache: Option<(rtdb_session::settings::SessionSettingsHandle, Arc<SessionEnvironment>)>,
}
impl ProtocolSession {
    pub fn new(session: Session, host: SessionHost, config: Arc<ServerConfig>, startup: Startup, cancellations: Arc<CancellationSlot>) -> Self {
        Self { session, host, config, startup, cancellations, extended: false, skip_until_sync: false, implicit: false, first_message_received: false, handoff_dirty: false, gateway_attached: false, transaction_generation: 0,
            reported_image: None, statements: BTreeMap::new(), portals: BTreeMap::new(), retired: BTreeMap::new(), copy: CopyMode::Idle, environment_cache: None }
    }
    pub fn extended(&self) -> bool { self.extended }
    pub fn portal_deadline(&self) -> Option<tokio::time::Instant> {
        self.portals.values().filter_map(Portal::retention_deadline).min()
    }
    pub fn expire_portals(&mut self, now: tokio::time::Instant) {
        self.portals.retain(|_, portal| portal.retention_deadline().is_none_or(|deadline| deadline > now));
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
    fn token(&self) -> CancellationToken { self.session.state().cancellation().child_token() }
    fn register_statement(&mut self, name: Cow<'_, str>, prepared: Arc<Prepared>) -> Result<()> {
        let capacity = match &name { Cow::Borrowed(name) => name.len(), Cow::Owned(name) => name.capacity() };
        let reservation = self.host.memory().reserve(capacity.checked_add(512).ok_or_else(|| protocol("Statement name is too large"))?)?;
        self.statements.insert(name.into_owned(), RegisteredStatement { prepared, _reservation: reservation });
        Ok(())
    }
    fn ready(&self) -> u8 { match self.session.state().status() { TransactionStatus::Idle => b'I', TransactionStatus::Failed => b'E', _ => b'T' } }
    async fn report_ready<W: AsyncWrite + Unpin>(&mut self, writer: &mut Writer<W>) -> Step<()> {
        self.report_idle_state(writer).await?;
        writer.ready(self.ready()).await
    }

    async fn report_idle_state<W: AsyncWrite + Unpin>(&mut self, writer: &mut Writer<W>) -> Step<()> {
        if self.ready() == b'I' && self.gateway_attached {
            let image = self.session.state().image()?;
            let digest = image.digest()?;
            if self.handoff_dirty || self.reported_image != Some(digest) {
                let handoff = self.capture_handoff(image);
                let sealed = seal_handoff(&handoff, self.host.keyring(), None)?;
                writer.gateway_state(&sealed).await?;
                self.reported_image = Some(digest);
                self.handoff_dirty = false;
            }
        }
        Ok(())
    }

    /// The connection's handoff includes the session image and named protocol Parse registrations.
    fn capture_handoff(&self, image: rtdb_session::portable::SessionImage) -> PgHandoff {
        let state = self.session.state();
        let statements = self
            .statements
            .iter()
            .filter(|(name, _)| !name.is_empty())
            .filter_map(|(name, registered)| {
                let text = registered.prepared.source().to_owned();
                let result_types = registered
                    .prepared
                    .columns
                    .as_ref()
                    .map(|cols| cols.iter().map(|c| c.ty).collect())
                    .unwrap_or_default();
                Some(PreparedPgStatement {
                    name: name.clone(),
                    text,
                    declared_oids: registered.prepared.oids.clone(),
                    result_types,
                })
            })
            .collect();
        PgHandoff {
            database_id: self.startup.database_id,
            principal: state.user().unwrap_or_default().to_owned(),
            image,
            statements,
        }
    }
    fn options(&self) -> StatementOptions { StatementOptions::with_search_path(self.session.state().settings().search_path().to_vec()) }
    fn begin_implicit(&mut self, read_only: Option<bool>) -> Result<()> { if self.session.state().status() != TransactionStatus::Idle { return Ok(()); } let mut settings = rtdb_session::session::TransactionSettings::default(); settings.access = read_only.map(|read_only| if read_only { rtdb_session::session::AccessSettings::ReadOnly(Default::default()) } else { rtdb_session::session::AccessSettings::ReadWrite(Default::default()) }); self.session.state_mut().begin_with(settings)?; self.implicit = true; Ok(()) }
    fn end_transaction(&mut self) { self.retired.append(&mut self.portals); self.implicit = false; self.transaction_generation = self.transaction_generation.wrapping_add(1); }
    async fn commit(&mut self) -> Result<()> {
        let _sample = rtdb_observe::ExecutionSample::new(self.host.execution_observer(), rtdb_observe::ExecutionTimer::PgwireTransaction);
        let state = self.session.state_mut();
        let result = state.commit_tx(None).await;
        self.end_transaction();
        if let CommitResult::Executed(tx) = result? && let Some(error) = tx.error() { return Err(error.clone()); }
        Ok(())
    }
    fn rollback(&mut self) -> Result<()> { self.session.state_mut().rollback_tx()?; self.end_transaction(); Ok(()) }

    pub async fn handle<W: AsyncWrite + Unpin>(&mut self, frame: Frame, writer: &mut Writer<W>) -> Step<()> {
        let result = Box::pin(self.dispatch(frame, writer)).await;
        self.retired.clear();
        result
    }

    async fn dispatch<W: AsyncWrite + Unpin>(&mut self, frame: Frame, writer: &mut Writer<W>) -> Step<()> {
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
                CopyMode::Streaming(copy) => copy.append(frame).map_err(Failure::from),
                _ => Err(protocol("COPY IN not in progress, cannot write data").into()),
            }
        } else if copying && !matches!(frame.tag, b'c' | b'f') {
            Err(protocol("Unexpected message during COPY IN").into())
        } else {
            Box::pin(self.message(&frame, writer)).await
        };
        match result {
            Ok(()) => Ok(()),
            Err(Failure::Delivery(failure)) => Err(failure.into()),
            Err(Failure::Refused(error)) => {
                if self.extended { self.skip_until_sync = true; }
                self.session.state_mut().fail_transaction();
                if copying {
                    self.copy = CopyMode::Discarding;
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

    async fn message<W: AsyncWrite + Unpin>(&mut self, frame: &Frame, writer: &mut Writer<W>) -> Step<()> {
        let was_first = !self.first_message_received;
        self.first_message_received = true;
        let mut input = Input::new(&frame.body);
        match frame.tag {
            b'Q' => { let sql = input.string()?; input.end()?; Box::pin(self.simple(sql, writer)).await?; }
            b'P' => {
                self.extended = true;
                let (name, sql, oids) = parse_frontend_definition(&frame.body)?;
                let prepared = Box::pin(self.prepare_client(sql, oids, None)).await.inspect_err(|_| { if self.session.state().is_read_write() { self.record_transaction_error(); } })?;
                Self::planning_warnings(&prepared, writer).await?;
                self.register_statement(Cow::Borrowed(name), prepared)?;
                writer.empty(b'1').await?;
                if self.startup.gateway_listener && !name.is_empty() {
                    self.handoff_dirty = true;
                }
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
                    reserve.map_err(|cause| Anomaly::from_code(rtdb_format::errors::ALLOCATION_FAILED, cause.to_string()))?;
                }
                for index in 0..count {
                    let length = input.integer()?;
                    let name = format!("?_{index}");
                    if length == -1 {
                        let ty = prepared.oids.get(index).and_then(|oid| PgType::from_oid(*oid))
                            .filter(|ty| matches!(ty, PgType::Float4s | PgType::Float8s))
                            .and_then(PgType::logical_type).map(rtdb_value::logical::LogicalType::maybe).unwrap_or(rtdb_value::logical::LogicalType::Null);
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
                        rtdb_pg_codec::decode_argument(&name, ty, format, bytes, self.host.memory())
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
            b'S' => { input.end()?; if self.implicit { let result = if self.session.state().status() == TransactionStatus::Failed { self.rollback() } else { Box::pin(self.commit()).await }; if let Err(error) = result { writer.error(&error, self.fallback(), false).await?; } } self.skip_until_sync = false; self.extended = false; self.report_ready(writer).await?; }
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
                self.copy = CopyMode::Idle;
                if self.extended { return Err(protocol("COPY input was cancelled").into()); }
                self.report_ready(writer).await?;
            }
            GATEWAY_SESSION_STATE_TAG => {
                if !self.startup.gateway_listener {
                    return Err(protocol("Gateway frames are only accepted on a gateway listener").into());
                }
                if !was_first || self.copy.is_streaming() || self.ready() != b'I' {
                    return Err(protocol("Gateway restore is only admitted as the first post-authentication message on an idle session").into());
                }
                self.gateway_attached = true;
                let Some(sealed) = decode_gateway_restore(&frame.body)? else {
                    return Ok(());
                };
                let keyring = self.host.keyring();
                let expected_principal = self.session.state().user().unwrap_or_default().to_owned();
                let handoff = open_handoff(&sealed, keyring, self.startup.database_id, &expected_principal)?;
                self.session.state_mut().restore(handoff.image)?;
                for statement in handoff.statements {
                    let prepared = Box::pin(self.prepare_client(&statement.text, statement.declared_oids, None)).await?;
                    self.register_statement(Cow::Owned(statement.name), prepared)?;
                }
                self.reported_image = Some(self.session.state().image()?.digest()?);
                self.handoff_dirty = false;
            }
            b'p' => (),
            _ => return Err(Anomaly::from_code(crate::errors::UNKNOWN_CLIENT_MSG, format!("unknown client message: {}", frame.tag)).into()),
        }
        Ok(())
    }

    /// Prepares `original`, again on the newest root while a catalog page its planning reads has gone.
    async fn prepare_client(&mut self, original: &str, oids: Vec<i32>, settings: Option<PreparationSettings<'_>>) -> Result<Arc<Prepared>> {
        let mut restarts = Restarts::default();
        loop {
            match Box::pin(self.prepare_client_once(original, oids.clone(), settings)).await {
                Err(error) => restarts.retry(error)?,
                prepared => return prepared,
            }
        }
    }

    async fn prepare_client_once(&mut self, original: &str, oids: Vec<i32>, settings: Option<PreparationSettings<'_>>) -> Result<Arc<Prepared>> {
        Box::pin(async move {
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
        let mut options = self.options();
        if let Some(settings) = settings { options = StatementOptions::with_search_path(settings.search_path.to_vec()); }
        let shape = if source.is_empty() {
            PreparedShape { kind: PreparedKind::Empty, columns: None, parameter_count: 0 }
        } else if let Some(control) = options.parse_control(source, self.host.memory())? {
            match control.statement().kind() {
                ControlKind::CopyOut { query } => self.prepare_copy_out(query, options, &oids, settings).await?,
                _ => control_shape(PreparedControl::Extended(Arc::new(control)), oids.len())?,
            }
        } else {
            let context = self.session.prepare_statement_read(settings.map(|settings| settings.timezone), &self.token()).await?;
            let (hints, dynamic_pg) = pg_parameter_hints(&oids);
            let prepared = context.binding().prepare_typed(source, options.into_search_path(), &hints, !dynamic_pg, self.session.shared_plans())?;
            sql_shape(prepared, oids.len(), dynamic_pg)?
        };
        self.retain_prepared(source, oids, shape)
        }).await
    }

    async fn prepare_batch_command(&mut self, command: BatchCommand<'_>,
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
        let query = binding.prepare_copy_query(query, options, &hints, plans)?;
        let parameter_count = query.parameter_count();
        Ok(PreparedShape { kind: PreparedKind::CopyOut(query), columns: None, parameter_count })
    }

    fn retain_prepared(&self, source: &str, mut oids: Vec<i32>, shape: PreparedShape) -> Result<Arc<Prepared>> {
        let PreparedShape { kind, columns, parameter_count } = shape;
        let command = head(source);
        let oid_capacity = oids.capacity().max(parameter_count);
        let reservation = self.host.memory().reserve(retained_prepared_bytes(source, &command, oid_capacity, columns.as_deref())?)?;
        oids.try_reserve_exact(parameter_count.saturating_sub(oids.len()))
            .map_err(|cause| Anomaly::from_code(rtdb_format::errors::ALLOCATION_FAILED, cause.to_string()))?;
        oids.resize(parameter_count, 0);
        Ok(Arc::new(Prepared { body: PreparedBody::Ordinary { source: source.into(), command, kind }, oids, columns, _reservation: reservation }))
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
        self.session.state_mut().install_sql_preparation(name, prepared.source().to_owned(), prepared.sql_body()?)?;
        if complete_implicit {
            self.settle_simple_transaction().await?;
        }
        self.report_idle_state(writer).await?;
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
        Box::pin(async move {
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
        }).await
    }
    /// Opens the portal's query and pulls its first batch, opening it again on the newest root while a file it reads
    /// has gone. Nothing reaches the client before the first batch, so a restart never shows part of an answer.
    /// `read` is the context the statement was prepared on, if it is to run there; a restart takes a fresh one.
    async fn open_primed(&mut self, portal: &mut Portal, query: &PreparedSql, opened: Opened, mut read: Option<StatementAdmission>) -> Result<QueryPortal> {
        let token = portal.cancellation.clone();
        let memory = Arc::clone(self.host.memory());
        let mut restarts = Restarts::default();
        loop {
            let attempt = async {
                let _active = self.cancellations.enter(&token);
                let context = match read.take() {
                    Some(context) => context,
                    None => self.session.admit_statement_read(&token).await?,
                };
                let arguments = portal.arguments.as_ref();
                let expected_types = portal.columns.as_ref().map(|columns| columns.iter().map(|column| column.ty).collect::<Vec<_>>());
                token.run_until_cancelled(Box::pin(async {
                    let cursor = match opened {
                        Opened::CopyOut => context.execute_columns(query, arguments).await?,
                        Opened::Rows => context.execute_rows(query, arguments).await?,
                    };
                    if let Some(expected) = expected_types.as_deref() {
                        crate::signature::PgSignature::admits_logical(expected, cursor.runtime_schema())?;
                    }
                    let mut primed = QueryPortal::new(cursor);
                    primed.advance(&memory).await?;
                    Ok(primed)
                })).await.ok_or_else(cancelled)?
            }.await;
            match attempt {
                Err(_) if token.is_cancelled() => return Err(cancelled()),
                Err(error) => restarts.retry(error)?,
                primed => return primed,
            }
        }
    }

    fn control_options(&self) -> ControlExecutionOptions { ControlExecutionOptions { allow_failed_inspection: false } }
    fn record_transaction_error(&self) { if let Some(observer) = self.host.execution_observer() { observer.record_error(rtdb_observe::ExecutionError::Transaction); } }
    async fn description<W: AsyncWrite + Unpin>(columns: Option<&[Column]>, fallback: PgType, writer: &mut Writer<W>) -> Step<()> { match columns { Some(columns) => writer.columns(columns, fallback).await, None => writer.empty(b'n').await } }

    async fn execute<W: AsyncWrite + Unpin>(&mut self, portal: &mut Portal, limit: usize, commit_dml_before_reply: bool, writer: &mut Writer<W>) -> Step<()> {
        Box::pin(async move {
        let prepared = Arc::clone(&portal.prepared);
        let failed = self.session.state().status() == TransactionStatus::Failed;
        let control = prepared.control();
        if failed && !matches!(control.map(SessionControl::kind), Some(ControlKind::Rollback)) { return Err(protocol("current transaction is aborted, commands ignored until ROLLBACK is received").into()); }
        let (kind, source, command) = match &prepared.body {
            PreparedBody::Ordinary { kind, source, command } => (kind, source.as_str(), command.as_str()),
            PreparedBody::SqlPrepare(syntax) => return Box::pin(self.execute_sql_prepare(syntax, portal, writer)).await,
        };
        match (kind, control.map(SessionControl::kind)) {
            (PreparedKind::Empty, _) => writer.empty(b'I').await,
            (PreparedKind::Query(_), _) | (PreparedKind::Control(_), Some(
                ControlKind::Show(_) | ControlKind::ShowTransactionIsolationLevel | ControlKind::ShowSessionParameter,
            )) => {
                if let PreparedKind::Query(_) = kind {
                    self.begin_implicit(Some(true))?;
                } else if control.is_some_and(SessionControl::requires_read_transaction) {
                    self.begin_implicit(Some(true))?;
                }
                let token = portal.cancellation.clone(); let _active = self.cancellations.enter(&token);
                Box::pin(self.stream(portal, command, limit, writer)).await
                    .map_err(|failure| cancellation_wins(&token, failure))
            }
            (PreparedKind::CopyOut(_), _) => {
                if limit != 0 { return Err(protocol("COPY TO cannot suspend a portal").into()); }
                self.begin_implicit(Some(true))?;
                let PortalState::Query(query) = std::mem::replace(&mut portal.state, PortalState::Ready) else {
                    return Err(protocol("COPY TO portal has no cursor").into());
                };
                let memory = self.host.node().query_memory();
                let token = portal.cancellation.clone();
                let _active = self.cancellations.enter(&token);
                Box::pin(crate::copy::write_arrow(query.cursor, query.batch, &memory, &token, writer)).await
                    .map_err(|failure| cancellation_wins(&token, failure))
            }
            (PreparedKind::Dml(statement), _) => {
                if self.config.read_only { return Err(Anomaly::from_code(crate::errors::DML_IN_READ_ONLY_SERVER, "DML is not allowed on the READ ONLY server").into()); }
                if self.session.state().is_read_only() { return Err(Anomaly::from_code(crate::errors::DML_IN_READ_ONLY_TX, "DML is not allowed in a READ ONLY transaction").with_context("query", source.into()).into()); }
                self.begin_implicit(Some(false))?;
                if statement.prepared_schema().is_some() {
                    let token = portal.cancellation.clone();
                    let _active = self.cancellations.enter(&token);
                    if matches!(portal.state, PortalState::Ready) {
                        let (rows, read) = self.session.execute_bound_returning(statement, portal.arguments.clone(), &token).await?;
                        if commit_dml_before_reply { Box::pin(self.commit()).await?; }
                        portal.state = PortalState::Returning(ReturningPortal { rows, read, layout: None, batch: 0, row: 0, sent: 0 });
                    }
                    return Box::pin(self.stream_returning(portal, command, limit, writer)).await
                        .map_err(|failure| cancellation_wins(&token, failure));
                }
                self.session.state_mut().execute_bound_dml(statement, portal.arguments.clone(), portal.reuse_dml_plan).await?;
                if commit_dml_before_reply { Box::pin(self.commit()).await?; }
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
                        if matches!(statement.kind(), ControlKind::Begin) { self.implicit = false; }
                        if let Some((name, value)) = parameter_status { writer.parameter(display_parameter(&name), if name == "standard_conforming_strings" { "on" } else { &value }).await?; }
                        if matches!(statement.kind(), ControlKind::DiscardAll) {
                            self.end_transaction();
                            self.handoff_dirty |= self.statements.keys().any(|name| !name.is_empty());
                            self.statements.clear();
                            apply_startup(&mut self.session, &self.startup.parameters, writer).await?;
                        }
                        if matches!(statement.kind(), ControlKind::SetRole) { return Ok(()); }
                        writer.string(b'C', &tag).await
                    }
                    ControlResult::CopyIn { target, format, allocation: _allocation } => {
                        if self.config.read_only { return Err(Anomaly::from_code(crate::errors::DML_IN_READ_ONLY_SERVER, "COPY is not allowed on the READ ONLY server").into()); }
                        let autocommit = self.session.state().status() == TransactionStatus::Idle;
                        let (table, format) = target.resolve(format)?;
                        let copy = crate::copy::CopyInput::new(
                            table, format, self.host.memory(), self.config.maximum_copy_bytes, autocommit,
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
        }).await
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
            let layout = returning.layout.as_ref().expect("a returned batch has an admitted layout");
            let rows = (batch.num_rows() - returning.row).min(128);
            let rows = if limit == 0 { rows } else { rows.min(limit - emitted) };
            let grant = returning.read.delivery_grant().await?;
            let handoff = writer.handoff().clone();
            crate::wire::deliver(&grant, &handoff, token, async {
                let result = write_result_rows(batch, columns, layout, &environment, &memory, returning.row..returning.row + rows, writer).await;
                if grant.is_bounded() && !matches!(result, Err(Failure::Delivery(_))) { writer.flush().await?; }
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
        while limit == 0 || emitted < limit {
            if query.batch.as_ref().is_none_or(|batch| query.row == batch.num_rows()) {
                query.advance(self.host.memory()).await.map_err(after_delivery)?;
            }
            let Some(batch) = &query.batch else { break; };
            let layout = query.layout.as_ref().expect("A result batch has an admitted layout");
            let rows = (batch.num_rows() - query.row).min(128);
            let rows = if limit == 0 { rows } else { rows.min(limit - emitted) };
            let grant = query.cursor.delivery_grant().await?;
            let consumption: Step<()> = async {
                let handoff = writer.handoff().clone();
                crate::wire::deliver(&grant, &handoff, token, async {
                    let result = write_result_rows(batch, columns, layout, &environment, &memory, query.row..query.row + rows, writer).await;
                    if grant.is_bounded() && !matches!(result, Err(Failure::Delivery(_))) {
                        writer.flush().await?;
                    }
                    result
                }).await
            }.await;
            if let Err(failure) = consumption { query.cursor.record_consumer_error(); return Err(failure); }
            query.row += rows;
            query.sent = query.sent.checked_add(rows as u64).ok_or_else(|| protocol("Result row count overflow"))?;
            emitted += rows;
        }
        let grant = query.cursor.delivery_grant().await?;
        let handoff = writer.handoff().clone();
        crate::wire::deliver(&grant, &handoff, token, async {
            if limit != 0 && emitted == limit {
                writer.empty(b's').await?;
                writer.flush().await
            } else {
                writer.command_rows(command, query.sent).await?;
                if grant.is_bounded() { writer.flush().await?; }
                Ok(())
            }
        }).await?;
        grant.observe_answer();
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
    async fn simple_statements<W: AsyncWrite + Unpin>(
        &mut self, original: &str, writer: &mut Writer<W>,
    ) -> Step<()> {
        let normalized = normalized_simple_text(original);
        if let Some(marker) = simple_query_marker(normalized) {
            self.begin_implicit(None)?;
            let result: Step<()> = async {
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
        let mut batch = StatementBatch::parse(&source, &memory)?;
        let single_autocommit = batch.is_single() && self.session.state().status() == TransactionStatus::Idle;
        while let Some(statement) = batch.next_for_execution() {
            let start_transaction = match &statement {
                BatchExecution::Prepare(_) => true,
                BatchExecution::Command(command) => command.starts_implicit_transaction(),
            };
            if start_transaction { self.begin_implicit(None)?; }
            let result = Box::pin(self.run_simple_statement(statement, single_autocommit, writer)).await;
            self.simple_statement_result(result, writer).await?;
            self.retired.clear();
        }
        drop(batch);
        self.settle_simple_transaction().await.map_err(Into::into)
    }

    async fn run_simple_statement<W: AsyncWrite + Unpin>(&mut self, statement: BatchExecution<'_, '_>, commit_dml_before_reply: bool, writer: &mut Writer<W>) -> Step<()> {
        let command = match statement {
            BatchExecution::Command(command) => command,
            BatchExecution::Prepare(statement) => {
                if self.session.state().status() == TransactionStatus::Failed {
                    return Err(protocol("current transaction is aborted, commands ignored until ROLLBACK is received").into());
                }
                let token = self.token();
                let _allocation = self.session.admit_frontend_prepare(&[], &token).await?;
                let (name, child) = statement.into_child()?;
                let prepared = Box::pin(self.prepare_sql_child(child, None)).await?;
                return self.install_sql_prepare(name, prepared, commit_dml_before_reply, writer).await;
            }
        };
        let source = command.source();
        let query = command.is_query();
        let (prepared, read) = match Box::pin(self.prepare_batch_command(command, None, true)).await {
            // The batch's syntax is spent, so the query is prepared again from its text, on the newest root.
            Err(error) if query && restarts(&error) => (Box::pin(self.prepare_client(source, Vec::new(), None)).await?, None),
            prepared => prepared?,
        };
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
                if self.implicit {
                    self.rollback()?;
                } else {
                    self.session.state_mut().fail_transaction();
                }
                writer.error(&error, self.fallback(), false).await
            }
        }
    }

    async fn settle_simple_transaction(&mut self) -> Result<()> {
        if self.implicit {
            if self.session.state().status() == TransactionStatus::Failed {
                self.rollback()?;
            } else {
                self.commit().await?;
            }
        }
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

async fn write_result_rows<W: AsyncWrite + Unpin>(
    batch: &FundedBatch, columns: &[Column], layout: &ResultLayout, environment: &SessionEnvironment,
    memory: &Arc<MemoryBudget>, rows: std::ops::Range<usize>, writer: &mut Writer<W>,
) -> Step<()> {
    let _scratch = memory.reserve(4096)?;
    let count = u16::try_from(columns.len()).map_err(|_| protocol("Too many columns"))?;
    let batch = batch.as_record_batch();
    if columns.len() != batch.num_columns() {
        return Err(protocol("Result batch differs from the prepared column descriptors").into());
    }
    let schema = batch.schema_ref();
    let encoders: Vec<_> = columns.iter().enumerate()
        .map(|(index, column)| CellEncoder::new(column.ty, column.format, &layout.types[index], environment))
        .collect();
    for row in rows {
        let mut body = DataRow::new(memory)?;
        body.reserve(2)?;
        body.bytes.extend_from_slice(&count.to_be_bytes());
        for (index, encoder) in encoders.iter().enumerate() {
            let array = batch.column(index).as_ref();
            let cell = rtdb_columnar::ArrowCell { field: schema.field(index), array, row };
            write_cell(encoder, cell, memory, &mut body)?;
        }
        writer.row_body(&body.bytes).await?;
    }
    Ok(())
}

/// A failure after the portal was cancelled reports the cancellation, unless the answer could not be delivered.
fn cancellation_wins(token: &CancellationToken, failure: Failure) -> Failure {
    match failure {
        Failure::Refused(_) if token.is_cancelled() => cancelled().into(),
        failure => failure,
    }
}

fn invalid_argument(error: Anomaly, index: usize, format: Format) -> Anomaly {
    if error.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)) { return error; }
    let (code, format) = match format {
        Format::Text => (crate::errors::INVALID_ARG_TEXT, "text"),
        Format::Binary => (crate::errors::INVALID_ARG_BINARY, "binary"),
    };
    Anomaly { message: error.message, ..Anomaly::from_code(code, "") }
        .with_context("arg-idx", index.into()).with_context("arg-format", format.into())
}
fn item_format(formats: &[Format], count: usize, index: usize) -> Result<Format> { match formats.len() { 0 => Ok(Format::Text), 1 => Ok(formats[0]), length if length == count => Ok(formats[index]), _ => Err(protocol("Invalid format code count")) } }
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
    use rtdb_sql::{BatchStatement, ExecutableSyntax};
    use super::*;

    fn refused(step: Step<()>) -> Anomaly {
        match step {
            Err(Failure::Refused(error)) => error,
            other => panic!("expected a refusal: {other:?}"),
        }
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
        assert!(matches!(cancellation_wins(&token, crate::error::delivery("broken pipe")), Failure::Delivery(_)));
    }

    #[test]
    fn result_layout_reuses_equal_schemas_under_a_full_budget() {
        use arrow_schema::{DataType, Field, Schema};
        use rtdb_value::logical::ScalarType;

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
        use rtdb_value::logical::ScalarType;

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

        let marked = Arc::new(Schema::new_with_metadata(second.fields().clone(), [("revision".into(), "2".into())].into()));
        ResultLayout::refresh(&mut cache, &marked, &memory).unwrap();
        let layout = cache.as_ref().unwrap();
        assert!(Arc::ptr_eq(&layout.schema, &marked));
        assert_eq!(memory.used_bytes(), layout._reservation.bytes());

        let invalid = Arc::new(Schema::new(vec![field(-130).with_metadata([
            (rtdb_columnar::EXTENSION_NAME_KEY.into(), "unknown-layout".into()),
        ].into())]));
        let error = ResultLayout::refresh(&mut cache, &invalid, &memory).unwrap_err();
        assert_eq!(error.code.name, "rtdb/unknown-arrow-extension");
        assert!(cache.is_none());
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn postgres_arrow_cells_match_the_value_codec_in_both_formats() {
        use rtdb_value::logical::{LogicalType, ScalarType, TimeUnit};

        let environment = SessionEnvironment::default();
        let memory = MemoryBudget::new(1 << 20);
        let instant = Value::Timestamp {
            value: -1001, unit: TimeUnit::Nanosecond, timezone: Some("UTC".into()),
        };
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
            (PgType::TsTzRange, Value::TimestampTzRange { lower: i64::MIN, upper: -1001 }),
            (PgType::TsTzRange, Value::TimestampTzRange { lower: 1234567, upper: i64::MAX }),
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
                write_cell(&encoder, ArrowCell { field: &field, array: array.as_ref(), row: 0 }, &memory, &mut actual).unwrap();
                assert_eq!(actual.bytes, (-1i32).to_be_bytes());
                actual.bytes.clear();
                let direct = write_cell(&encoder, ArrowCell { field: &field, array: array.as_ref(), row: 1 }, &memory, &mut actual);
                match rtdb_pg_codec::encode_value(ty, format, &value, &environment) {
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
            write_cell(&encoder, ArrowCell { field: &field, array: array.as_ref(), row }, &memory, &mut output).unwrap();
        }
        assert_eq!(&output.bytes, b"\0\0\0\x017\0\0\0\x02-5");
    }

    #[test]
    fn integer_cells_outside_the_declared_width_are_refused_not_wrapped() {
        use rtdb_value::logical::{LogicalType, ScalarType};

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
                let direct = write_cell(&encoder, ArrowCell { field: &field, array: array.as_ref(), row: 0 }, &memory, &mut actual);
                let codec = rtdb_pg_codec::encode_value(ty, format, &value, &environment);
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
            let value = Value::Decimal(rtdb_value::decimal_text::DecimalValue::new(unscaled, 8, scale, width).unwrap());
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
                    write_cell(&encoder, cell, &memory, &mut output).unwrap();
                }
                let end = start + 4 + payload.len();
                assert_eq!(&output.bytes[start..start + 4], &(payload.len() as i32).to_be_bytes());
                assert_eq!(&output.bytes[start + 4..end], payload);
                assert_eq!(&output.bytes[end..], &(-1i32).to_be_bytes());
                let owned = rtdb_pg_codec::encode_value(PgType::Numeric, format, &value, &environment).unwrap();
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
            let value = Value::Decimal(rtdb_value::decimal_text::DecimalValue::new(3i128.to_be_bytes().to_vec(), 8, scale, 128).unwrap());
            let logical = value.logical_type();
            let field = rtdb_columnar::to_field("numeric", &logical).unwrap();
            let array = rtdb_columnar::copy_array(&logical, std::slice::from_ref(&value)).unwrap();
            let cell = ArrowCell { field: &field, array: array.as_ref(), row: 0 };
            let memory = MemoryBudget::new(limit);
            let mut output = DataRow::new(&memory).unwrap();
            let encoder = CellEncoder::new(PgType::Numeric, Format::Binary, &logical, &environment);
            let error = write_cell(&encoder, cell, &memory, &mut output).unwrap_err();
            assert_eq!(error.code.name, code);
            if matches!(scale, i32::MIN | i32::MAX) {
                assert_eq!(error, rtdb_pg_codec::encode_value(PgType::Numeric, Format::Binary, &value, &environment).unwrap_err());
            }
            assert!(output.bytes.is_empty());
            assert_eq!(memory.used_bytes(), 256);
        }
    }

    #[test]
    fn postgres_json_arrow_cells_write_into_the_reserved_row() {
        let text = "\"\n\0\\é".repeat(4_000);
        let value = Value::Struct(rtdb_value::ordered::StructFields::from([
            ("typed".into(), Value::list(vec![
                Value::Bool(true),
                Value::U64(u64::MAX),
                Value::F32(-0.0),
                Value::F64(5e-9),
                Value::Keyword(rtdb_value::id::Keyword::from_name("x/y")),
                Value::Time { value: 123, unit: rtdb_value::logical::TimeUnit::Nanosecond, bit_width: 64 },
                Value::Timestamp { value: -1001, unit: rtdb_value::logical::TimeUnit::Nanosecond, timezone: Some("Europe/London".into()) },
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
                let expected = rtdb_pg_codec::encode_value(ty, format, &value, &environment).unwrap();
                let encoder = CellEncoder::new(ty, format, &logical, &environment);
                let mut actual = DataRow::new(&memory).unwrap();
                actual.cell(b"previous").unwrap();
                let start = actual.bytes.len();
                write_cell(&encoder, cell, &memory, &mut actual).unwrap();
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
            let actual = write_cell(&encoder, cell, &memory, &mut output).unwrap_err();
            if let Err(expected) = rtdb_pg_codec::encode_value(PgType::Json, Format::Text, &value, &environment) {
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
        let logical = LogicalType::Scalar(rtdb_value::logical::ScalarType::Binary);
        let env = SessionEnvironment::default();
        let encoder = CellEncoder::new(PgType::Bytes, Format::Text, &logical, &env);
        write_cell(&encoder, ArrowCell { field: &field, array: &values, row: 0 }, &memory, &mut output).unwrap();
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

    struct LocalTestCell {
        _lease: Arc<rtdb_keys::memory::ManualLeaseClock>,
        _world: Arc<std::sync::Mutex<logkeeper_testkit::MemoryLogWorld>>,
    }

    struct TestNode {
        node: rtdb_session::node_runtime::Node,
        task: Option<tokio::task::JoinHandle<Result<()>>>,
    }

    impl TestNode {
        async fn close(mut self) {
            self.node.shutdown();
            self.task.take().unwrap().await.unwrap().unwrap();
        }
    }

    impl Drop for TestNode {
        fn drop(&mut self) { self.node.shutdown(); }
    }

    /// A session on `rtdb`, a Multi writer on an in-memory test cell.
    async fn test_frontend() -> (ProtocolSession, TestNode, LocalTestCell) {
        use rtdb_budget::memory::MemoryBudget;
        use std::time::Duration;

        struct Services;
        impl rtdb_observe::CatalogMetrics for Services {
            fn metrics(&self) -> Result<rtdb_observe::CatalogRows<rtdb_observe::CatalogMetric>> {
                Ok(rtdb_observe::CatalogRows::new(Vec::new(), Arc::new(())))
            }
        }

        struct NoneFollowed;
        impl rtdb_fold_persisted::catalog::roots::FollowedSuccessors for NoneFollowed {
            fn of(&self, _: &rtdb_fold_persisted::history::DbHead) -> Arc<dyn rtdb_fold_persisted::catalog::Successors> {
                Arc::new(rtdb_fold_persisted::catalog::NoSuccessors)
            }
        }

        struct NoopCollection;
        #[async_trait::async_trait]
        impl rtdb_writer::reclaim::DomainReclaim for NoopCollection {
            async fn collect(
                &self, _: &rtdb_writer::DatabaseOpener, _: &rtdb_log::DatabaseLog,
                _: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
            ) -> Result<()> { Ok(()) }
            async fn run_erasures(&self, _: &rtdb_writer::DatabaseOpener, _: &rtdb_log::KeeperTime, _: uuid::Uuid) -> Result<()> { Ok(()) }
        }
        impl rtdb_maintenance::jobs::SuccessorSource for NoopCollection {
            fn followed_successors(
                &self, _: Arc<rtdb_unit_store::unit_store::UnitStore>, _: rtdb_unit_store::unit_store::UnitStore, _: uuid::Uuid,
            ) -> Arc<dyn rtdb_fold_persisted::catalog::roots::FollowedSuccessors> {
                Arc::new(NoneFollowed)
            }
            fn successors_through(
                &self, _: Arc<rtdb_unit_store::unit_store::UnitStore>, _: rtdb_unit_store::unit_store::UnitStore, _: uuid::Uuid, _: &[uuid::Uuid],
            ) -> Arc<dyn rtdb_fold_persisted::catalog::Successors> {
                Arc::new(rtdb_fold_persisted::catalog::NoSuccessors)
            }
        }

        let fixtures = Arc::new(Services);
        let test_time = 1_000_000;
        let wall = rtdb_effects::manual::FixedWall::at_micros(test_time);
        let auth = rtdb_auth::Authenticator::open(
            rtdb_auth::AuthConfig::InsecureLocalRoot,
            MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
        ).await.unwrap();
        let identity = auth.authenticate_trusted("rtdb").unwrap();
        let services = rtdb_session::node_runtime::NodeServices {
            cpu: None,
            entropy: Some(rtdb_effects::system::entropy()),
            monotonic: rtdb_effects::system::monotonic(),
            clock: Arc::clone(&wall),
            transaction_authorization: Arc::new(rtdb_session::AuthenticatorRoleAuthorization(auth.clone())),
            catalog_users: auth,
            catalog_metrics: fixtures,
            execution_observer: None,
            tracer: None,
            scan_fragmenter: None,
            side_indexes: Arc::new(rtdb_query::SideIndexes::default()),
        };
        let node_options = rtdb_session::node_runtime::NodeOptions::default();
        let node_memory = MemoryBudget::new(node_options.execution_memory_bytes);
        let assembly = rtdb_session::node_runtime::RuntimeAssembly {
            write_resolver: |input| Arc::new(rtdb_resolve::SqlResolve::new(rtdb_resolve::ResolveContext {
                database: input.database,
                storage: Arc::clone(input.files.engine_files()),
                memory: input.memory,
                query_options: input.query_options,
                side_indexes: input.side_indexes,
                cancellation: input.cancellation,
                default_tz: input.default_timezone,
                authorization: input.authorization,
                execution_observer: input.execution_observer,
                tracer: input.tracer,
            })),
        };
        let (node, driver) = rtdb_session::node_runtime::Node::open_with_memory(node_options, services, node_memory, assembly).await.unwrap();

        let cell_memory = MemoryBudget::new(64 << 20);
        let settings = rtdb_writer::DatabaseSettings {
            monotonic: rtdb_effects::system::monotonic(),
            wall,
            limits: rtdb_fold_persisted::catalog::Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 },
            fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits::default(),
            flush_max_age: Duration::from_secs(60),
            cache_bytes: 1 << 20,
            memory: Arc::clone(&cell_memory),
            buffer_bytes: 1 << 20,
            lineage_secrets: Arc::new(rtdb_keys::memory::FixedLineageSecret),
            erase_backlog: rtdb_writer::DEFAULT_ERASE_BACKLOG,
            erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
            adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            legal_erasure_bound: rtdb_writer::DEFAULT_LEGAL_ERASURE_BOUND,
            erase_inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
            hold_lease: rtdb_unit_store::crypt::lineage::hold_fence::HOLD_LEASE,
        };
        let lease = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
        let keyrings = rtdb_keys::memory::memory_keyrings(lease.clone()).await.expect("a key home in memory opens");
        let (opened, _retirement) = rtdb_blob::memory::MemoryBlobStore::new("test")
            .open_with_retirement(&rtdb_blob::StorageRoot::root())
            .expect("a memory leaf opens at its root");
        let (units, _spaces) = rtdb_unit_store::unit_store::UnitStore::open_provider(
            opened, keyrings, rtdb_unit_store::unit_store::PlaintextTier::Off,
        ).expect("a unit store opens over the leaf");
        let domain = rtdb_keys::StorageDomain::new("test").unwrap();
        let masking_marks = rtdb_fold_persisted::ledger::erase_ledger::MaskingMarks::new(
            rtdb_log::terminal_register::Registers::in_memory(),
            domain.as_str().to_owned(), Arc::clone(units.keys().clock()),
        );
        let storage = rtdb_writer::DatabaseOpener::new(rtdb_writer::OpenerParts {
            interpreters: rtdb_writer::OpenerInterpreters::aligned(),
            domain,
            units,
            keys: Arc::new(rtdb_keys::memory::LocalKeyService::default()),
            settings,
            parent_roots: Arc::new(rtdb_fold_persisted::durable_roots::ParentRoots::cached()),
            incidents: Arc::new(rtdb_observe::recording::IncidentRecorder::default()),
            reclaim: Arc::new(NoopCollection),
            ports: rtdb_writer::PoolPorts { masking_marks: Some(masking_marks), ..Default::default() },
        });
        let store = Arc::clone(storage.store());
        let world = logkeeper_testkit::MemoryLog::world(Duration::from_millis(100));
        {
            let mut guard = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.set_time(test_time);
            guard.skew(logkeeper_contract::KeeperId(1), 0);
            guard.skew(logkeeper_contract::KeeperId(2), 1);
            guard.skew(logkeeper_contract::KeeperId(3), 0);
        }
        let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
        let scope = logkeeper_contract::Scope {
            cell: logkeeper_contract::CellId::new("cell").expect("cell"),
            pool: logkeeper_testkit::test_pool("pool"),
        };
        let limits = rtdb_log::CellLimits::from_quiet_ms(100, 64 << 20, 1 << 20);
        let database = uuid::Uuid::from_u128(0x5047_5749_5245);
        let handle = Arc::new(logkeeper_testkit::MemoryLog::handle(
            &world, [1; 32], logkeeper_contract::NodeId(1), scope.cell.clone(), scope.pool.clone(), storage.parent_roots(),
        ));
        let log = rtdb_log::DatabaseLog::over(handle, world.lock().unwrap().segment_keys(), verifier, limits, &scope, database);
        let cold = rtdb_fold_persisted::durable_roots::ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).unwrap();
        rtdb_fold_persisted::durable_roots::put_birth_root(store.as_ref(), database, &cold, None).await.unwrap();
        let created = log.create(cold.root.clone()).await.unwrap();
        let logkeeper_contract::Sealed::Hot { head, writer } = log.heads
            .seal(logkeeper_contract::SealEnvelope::new(&log.db, created.version, logkeeper_contract::Next::Hot { checkpoint: None, last_allowed: None })).await.unwrap()
        else { panic!("expected Hot seal") };
        let won = rtdb_fold_persisted::durable_roots::recovery::Won { log, writer, version: head.version, root: cold, tail: Vec::new() };
        let writer_handle = storage.writer_database(database).await.unwrap();
        writer_handle.open_writer(won).await.unwrap();

        let multi = Arc::new(rtdb_session::serving::Attachment::new(rtdb_database::serving::HostedDatabase::new(rtdb_database::DatabaseHandle::open(std::sync::Arc::new(writer_handle)), cell_memory).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)));
        let permit = node.try_reserve_attachment_open().unwrap().expect("a fresh placed node has an open slot");
        let placement = rtdb_database::attached::AttachmentAt { database, version: 1, segment: 0 };
        let driver = TestNode { node: node.clone(), task: Some(tokio::spawn(driver.run())) };
        node.attach_hosted("rtdb".to_owned(), multi, placement, permit).await.unwrap();
        let session = node.session("rtdb", identity).unwrap();
        let keyring = Arc::new(rtdb_session::portable::SessionStateKeyring::new(rtdb_session::portable::SessionStateKey::new(1, [0x47; 32])));
        let host = SessionHost::new(node, keyring);
        let startup = Startup { parameters: BTreeMap::new(), gateway_listener: false, database_id: *database.as_bytes(), _reservation: host.memory().reserve(0).unwrap() };
        let frontend = ProtocolSession::new(session, host, Arc::new(ServerConfig::default()), startup, Arc::new(CancellationSlot::default()));
        (frontend, driver, LocalTestCell { _lease: lease, _world: world })
    }

    #[tokio::test]
    async fn a_single_autocommit_write_reports_success_only_after_commit() {
        let (mut frontend, driver, _cell) = test_frontend().await;
        let host = frontend.host.clone();
        let memory = Arc::clone(host.memory());
        for (sql, expected) in [
            ("INSERT INTO docs (_id, value) VALUES (NULL, 'invalid')", b'E'),
            ("INSERT INTO docs (_id, value) VALUES (1, 'valid')", b'C'),
        ] {
            let mut writer = Writer::new(Vec::new(), Arc::clone(&memory));
            frontend.simple(sql, &mut writer).await.unwrap();
            let bytes = writer.into_inner();
            let mut reader = crate::wire::Reader::new(bytes.as_slice(), Arc::clone(&memory));
            let reply = reader.read(1 << 20).await.unwrap().unwrap();
            assert_eq!(reply.tag, expected, "{sql}: {}", String::from_utf8_lossy(&reply.body));
            assert_eq!(reader.read(1 << 20).await.unwrap().unwrap().tag, b'Z');
            assert!(reader.read(1 << 20).await.unwrap().is_none());
        }
        drop(frontend);
        driver.close().await;
    }

    async fn gateway_frames_after(declare: bool) -> Vec<u8> {
        let (mut frontend, driver, _cell) = test_frontend().await;
        frontend.startup.gateway_listener = true;
        let host = frontend.host.clone();
        let memory = Arc::clone(host.memory());
        let mut writer = Writer::new(Vec::new(), Arc::clone(&memory));
        if declare {
            let restore = Frame { tag: GATEWAY_SESSION_STATE_TAG, body: crate::handoff::encode_gateway_restore(None), charge: memory.reserve(0).unwrap() };
            frontend.message(&restore, &mut writer).await.unwrap();
        }
        let mut query = b"SET TIME ZONE 'Europe/Paris'".to_vec();
        query.push(0);
        let set = Frame { tag: b'Q', body: query, charge: memory.reserve(0).unwrap() };
        frontend.message(&set, &mut writer).await.unwrap();
        let bytes = writer.into_inner();
        let mut reader = crate::wire::Reader::new(bytes.as_slice(), Arc::clone(&memory));
        let mut tags = Vec::new();
        while let Some(frame) = reader.read(1 << 20).await.unwrap() { tags.push(frame.tag); }
        drop(frontend);
        driver.close().await;
        tags
    }

    #[tokio::test]
    async fn only_a_connection_that_declared_itself_a_gateway_is_sent_session_state() {
        assert!(!gateway_frames_after(false).await.contains(&GATEWAY_SESSION_STATE_TAG));
        assert!(gateway_frames_after(true).await.contains(&GATEWAY_SESSION_STATE_TAG));
    }

    #[tokio::test]
    async fn initial_simple_query_error_is_written_once_on_partial_connection_failure() {
        use std::{io, pin::Pin, task::{Context, Poll}};

        #[derive(Default)]
        struct PartialWriteFailure {
            writes: usize,
            bytes: Vec<u8>,
        }

        impl AsyncWrite for PartialWriteFailure {
            fn poll_write(mut self: Pin<&mut Self>, _: &mut Context<'_>, bytes: &[u8]) -> Poll<io::Result<usize>> {
                self.writes += 1;
                if self.writes == 2 { return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into())); }
                self.bytes.extend_from_slice(bytes);
                Poll::Ready(Ok(bytes.len()))
            }

            fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> { Poll::Ready(Ok(())) }
            fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> { Poll::Ready(Ok(())) }
        }

        let (mut frontend, driver, _cell) = test_frontend().await;
        let memory = Arc::clone(frontend.host.memory());
        let baseline = memory.used_bytes();
        let input = b"Q\0\0\0\x0cSELEC 1\0";
        let mut reader = crate::wire::Reader::new(input.as_slice(), Arc::clone(&memory));
        let frame = reader.read(1024).await.unwrap().unwrap();
        let mut writer = Writer::new(PartialWriteFailure::default(), Arc::clone(&memory));
        let failure = frontend.handle(frame, &mut writer).await.unwrap_err();
        assert!(matches!(failure, Failure::Delivery(_)), "{failure:?}");
        let output = writer.into_inner();
        assert_eq!(output.writes, 2);
        assert_eq!(output.bytes, b"E");
        assert_eq!(memory.used_bytes(), baseline);
        drop(frontend);
        driver.close().await;
    }

    #[tokio::test]
    async fn a_refusal_sharing_the_delivery_kind_is_reported_and_a_delivery_failure_ends_the_connection() {
        let (mut frontend, driver, _cell) = test_frontend().await;
        let memory = Arc::clone(frontend.host.memory());
        let refusal = Anomaly::from_code(crate::errors::POOL_CAPACITY, "pool full");
        assert_eq!(refusal.kind, crate::error::CONNECTION_ERROR.kind);
        let mut writer = Writer::new(Vec::new(), Arc::clone(&memory));
        frontend.simple_statement_result(Err(refusal.into()), &mut writer).await.unwrap();
        assert_eq!(writer.into_inner().first(), Some(&b'E'));
        let mut writer = Writer::new(Vec::new(), Arc::clone(&memory));
        let failure = frontend.simple_statement_result(Err(crate::error::delivery("broken pipe")), &mut writer).await.unwrap_err();
        assert!(matches!(failure, Failure::Delivery(_)), "{failure:?}");
        assert!(writer.into_inner().is_empty());
        drop(frontend);
        driver.close().await;
    }

    #[tokio::test]
    async fn a_handoff_separates_sql_preparations_and_named_parse_registrations() {
        let (mut frontend, driver, _cell) = test_frontend().await;
        frontend.session.state_mut().set_parameter("statement_timeout", Some("5s".into())).unwrap();
        frontend.session.state_mut().set_parameter("datestyle", Some("ISO".into())).unwrap();
        let prepared = frontend.prepare_client("SET TIME ZONE 'UTC'", Vec::new(), None).await.unwrap();
        frontend.register_statement(Cow::Borrowed("zone"), Arc::clone(&prepared)).unwrap();
        frontend.session.state_mut().install_sql_preparation("zone".into(), prepared.source().into(), prepared.sql_body().unwrap()).unwrap();
        frontend.register_statement(Cow::Borrowed(""), prepared).unwrap();
        let image = frontend.session.state().image().unwrap();
        let handoff = frontend.capture_handoff(image.clone());
        assert_eq!(handoff.image, image);
        assert_eq!(&handoff.image.settings, frontend.session.state().settings());
        assert_eq!(handoff.image.settings.statement_timeout(), Some(std::time::Duration::from_secs(5)));
        assert_eq!(handoff.image.prepared["zone"].source, "SET TIME ZONE 'UTC'");
        assert_eq!(handoff.statements.iter().map(|statement| statement.name.as_str()).collect::<Vec<_>>(), ["zone"]);
        let unchanged = frontend.session.state().image().unwrap().digest().unwrap();
        assert_eq!(unchanged, image.digest().unwrap(), "an unchanged session reports no new state");
        frontend.session.state_mut().set_parameter("datestyle", None).unwrap();
        assert_ne!(frontend.session.state().image().unwrap().digest().unwrap(), unchanged);
        frontend.close();
        driver.close().await;
    }

    #[tokio::test]
    async fn a_lost_prepare_reply_restores_the_sql_definition_and_describes_execute() {
        use prost::Message;
        use rtdb_session::portable::Sealed;
        use rtdb_wire::gateway::v1::{NodeFrame, node_frame};

        let (mut original, original_driver, _original_cell) = test_frontend().await;
        original.startup.gateway_listener = true;
        let memory = Arc::clone(original.host.memory());
        let mut writer = Writer::new(Vec::new(), Arc::clone(&memory));
        original.message(&Frame {
            tag: GATEWAY_SESSION_STATE_TAG, body: crate::handoff::encode_gateway_restore(None),
            charge: memory.reserve(0).unwrap(),
        }, &mut writer).await.unwrap();
        original.simple("PREPARE named AS SELECT 7 AS n", &mut writer).await.unwrap();
        let bytes = writer.into_inner();
        let mut reader = crate::wire::Reader::new(bytes.as_slice(), memory);
        let state = reader.read(1 << 20).await.unwrap().unwrap();
        assert_eq!(state.tag, GATEWAY_SESSION_STATE_TAG);
        let Some(node_frame::Frame::State(sealed)) = NodeFrame::decode(state.body.as_slice()).unwrap().frame else {
            panic!("expected gateway handoff");
        };
        assert_eq!(reader.read(1 << 20).await.unwrap().unwrap().tag, b'C');
        original.close();
        original_driver.close().await;

        let (mut replacement, driver, _replacement_cell) = test_frontend().await;
        replacement.startup.gateway_listener = true;
        let memory = Arc::clone(replacement.host.memory());
        let mut writer = Writer::new(Vec::new(), Arc::clone(&memory));
        let sealed = Sealed::from_bytes(sealed);
        replacement.message(&Frame {
            tag: GATEWAY_SESSION_STATE_TAG, body: crate::handoff::encode_gateway_restore(Some(&sealed)),
            charge: memory.reserve(0).unwrap(),
        }, &mut writer).await.unwrap();
        assert!(replacement.statements.is_empty());
        let execute = replacement.prepare_client("EXECUTE named", Vec::new(), None).await.unwrap();
        replacement.register_statement(Cow::Borrowed("run"), execute).unwrap();
        let mut body = vec![b'S'];
        crate::wire::cstring(&mut body, "run").unwrap();
        let charge = memory.reserve(body.len()).unwrap();
        replacement.message(&Frame { tag: b'D', body, charge }, &mut writer).await.unwrap();
        let description = writer.into_inner();
        let mut reader = crate::wire::Reader::new(description.as_slice(), Arc::clone(&memory));
        let parameters = reader.read(1 << 20).await.unwrap().unwrap();
        assert_eq!(parameters.tag, b't');
        assert_eq!(parameters.body, b"\0\0");
        let columns = reader.read(1 << 20).await.unwrap().unwrap();
        assert_eq!(columns.tag, b'T');
        assert_eq!(&columns.body[..4], b"\0\x01n\0");

        let mut writer = Writer::new(Vec::new(), Arc::clone(&memory));
        replacement.simple("EXECUTE named", &mut writer).await.unwrap();
        let bytes = writer.into_inner();
        let mut reader = crate::wire::Reader::new(bytes.as_slice(), memory);
        assert_eq!(reader.read(1 << 20).await.unwrap().unwrap().tag, b'T');
        let row = reader.read(1 << 20).await.unwrap().unwrap();
        assert_eq!(row.tag, b'D');
        assert_eq!(row.body, b"\0\x01\0\0\0\x017");
        replacement.close();
        driver.close().await;
    }

    #[tokio::test]
    async fn scalar_membership_handoff_preserves_null_oid_and_saved_signature() {
        use crate::signature::{PREPARED_QUERY_OUT_OF_DATE, PgSignature};

        let (mut frontend, driver, _cell) = test_frontend().await;
        frontend.startup.gateway_listener = true;
        let host = frontend.host.clone();
        let memory = Arc::clone(host.memory());
        let handoff = PgHandoff {
            database_id: frontend.startup.database_id,
            principal: frontend.session.state().user().unwrap_or_default().to_owned(),
            image: frontend.session.state().image().unwrap(),
            statements: vec![PreparedPgStatement {
                name: "old_null_in".into(),
                text: "SELECT NULL IN (1) AS m".into(),
                declared_oids: vec![],
                result_types: vec![PgType::Null],
            }],
        };
        let sealed = seal_handoff(&handoff, host.keyring(), None).unwrap();
        let saved = open_handoff(&sealed, host.keyring(), handoff.database_id, &handoff.principal).unwrap();
        let [saved] = saved.statements.as_slice() else { panic!("one saved registration") };
        assert_eq!(saved.result_types, [PgType::Null]);

        let mut writer = Writer::new(Vec::new(), Arc::clone(&memory));
        for (tag, body) in [
            (GATEWAY_SESSION_STATE_TAG, crate::handoff::encode_gateway_restore(Some(&sealed))),
            (b'D', b"Sold_null_in\0".to_vec()),
            (b'B', b"p\0old_null_in\0\0\0\0\0\0\0".to_vec()),
            (b'E', b"p\0\0\0\0\0".to_vec()),
        ] {
            let charge = memory.reserve(body.len()).unwrap();
            frontend.message(&Frame { tag, body, charge }, &mut writer).await.unwrap();
        }
        let frames = writer.into_inner();
        let mut reader = crate::wire::Reader::new(frames.as_slice(), Arc::clone(&memory));
        let parameters = reader.read(1 << 20).await.unwrap().unwrap();
        assert_eq!((parameters.tag, parameters.body.as_slice()), (b't', b"\0\0".as_slice()));
        let description = reader.read(1 << 20).await.unwrap().unwrap();
        assert_eq!(description.tag, b'T');
        let mut fields = Input::new(&description.body);
        assert_eq!(fields.short().unwrap(), 1);
        assert_eq!(fields.string().unwrap(), "m");
        fields.take(6).unwrap();
        assert_eq!(fields.integer().unwrap(), 25);
        assert_eq!(reader.read(1 << 20).await.unwrap().unwrap().tag, b'2');
        let row = reader.read(1 << 20).await.unwrap().unwrap();
        assert_eq!((row.tag, row.body.as_slice()), (b'D', b"\0\x01\xff\xff\xff\xff".as_slice()));
        assert_eq!(reader.read(1 << 20).await.unwrap().unwrap().tag, b'C');
        assert!(reader.read(1 << 20).await.unwrap().is_none());

        frontend.message(&Frame { tag: b'S', body: vec![], charge: memory.reserve(0).unwrap() },
            &mut Writer::new(tokio::io::sink(), Arc::clone(&memory))).await.unwrap();
        for (source, error) in [
            ("SELECT NULL IN (1) AS m", None),
            ("SELECT 1 IN (1, NULL) AS m", Some(PREPARED_QUERY_OUT_OF_DATE)),
        ] {
            let prepared = frontend.prepare_client(source, vec![], None).await.unwrap();
            let Some(PreparedKind::Query(query)) = prepared.ordinary_kind() else { panic!("query") };
            let admission = frontend.session.admit_statement_read(&CancellationToken::new()).await.unwrap();
            let cursor = admission.execute_rows(query, None).await.unwrap();
            let outcome = PgSignature::admits_logical(&saved.result_types, cursor.runtime_schema()).err();
            assert_eq!(outcome.as_ref().map(|error| &error.code), error.as_ref(), "{source}");
            if let Some(error) = outcome {
                assert_eq!(crate::sqlstate::sqlstate(&error.kind).as_str(), "0A000");
            }
        }
        frontend.close();
        driver.close().await;
    }

    #[tokio::test]
    async fn bind_argument_slots_are_admitted_before_publishing_a_portal() {
        let (mut frontend, driver, _cell) = test_frontend().await;
        let memory = Arc::clone(frontend.host.memory());
        let prepared = frontend.prepare_client("SET TIME ZONE 'UTC'", Vec::new(), None).await.unwrap();
        frontend.register_statement(Cow::Borrowed("zone"), prepared).unwrap();

        let count = 1024u16;
        let mut body = Vec::new();
        crate::wire::cstring(&mut body, "candidate").unwrap();
        crate::wire::cstring(&mut body, "zone").unwrap();
        body.extend_from_slice(&0u16.to_be_bytes());
        body.extend_from_slice(&count.to_be_bytes());
        for _ in 0..count { body.extend_from_slice(&(-1i32).to_be_bytes()); }
        body.extend_from_slice(&0u16.to_be_bytes());
        let charge = memory.reserve(body.len()).unwrap();
        let frame = Frame { tag: b'B', body, charge };
        let before = memory.used_bytes();
        let blocked = memory.reserve(memory.limit_bytes() - before - 1).unwrap();
        let mut writer = Writer::new(tokio::io::sink(), Arc::clone(&memory));
        let error = refused(frontend.message(&frame, &mut writer).await);
        assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
        assert!(!frontend.portals.contains_key("candidate"));
        assert!(frontend.statements.contains_key("zone"));
        assert_eq!(memory.used_bytes(), before + blocked.bytes());
        drop(blocked);

        frontend.message(&frame, &mut writer).await.unwrap();
        let portal = frontend.portals.get("candidate").unwrap();
        let arguments = portal.arguments.as_ref().unwrap().page().as_record_batch();
        assert_eq!(arguments.num_columns(), usize::from(count));
        assert!(arguments.columns().iter().all(|argument| argument.data_type() == &arrow_schema::DataType::Null));
        assert!(memory.used_bytes() >= before + usize::from(count) * std::mem::size_of::<Value>());
        frontend.portals.clear();
        assert_eq!(memory.used_bytes(), before);
        drop((frame, writer, frontend));
        driver.close().await;
    }

    #[tokio::test]
    async fn bind_distinguishes_argument_memory_exhaustion_from_malformed_input() {
        let (mut frontend, driver, _cell) = test_frontend().await;
        let memory = Arc::clone(frontend.host.memory());
        let prepared = frontend.prepare_client("SELECT $1 AS v", vec![23], None).await.unwrap();
        frontend.register_statement(Cow::Borrowed("p"), prepared).unwrap();
        let mut writer = Writer::new(tokio::io::sink(), Arc::clone(&memory));

        let bind_frame = |format: Format, argument: &[u8]| {
            let mut body = b"candidate\0p\0".to_vec();
            body.extend_from_slice(&1u16.to_be_bytes());
            body.extend_from_slice(&format.code().to_be_bytes());
            body.extend_from_slice(&1u16.to_be_bytes());
            body.extend_from_slice(&i32::try_from(argument.len()).unwrap().to_be_bytes());
            body.extend_from_slice(argument);
            body.extend_from_slice(&0u16.to_be_bytes());
            let charge = memory.reserve(body.len()).unwrap();
            Frame { tag: b'B', body, charge }
        };
        let binary = 42i32.to_be_bytes();
        for (format, valid, malformed, sqlstate, code) in [
            (Format::Text, b"42".as_slice(), b"x".as_slice(), "22P02", crate::errors::INVALID_ARG_TEXT),
            (Format::Binary, binary.as_slice(), b"\x2a".as_slice(), "22P03", crate::errors::INVALID_ARG_BINARY),
        ] {
            let valid = bind_frame(format, valid);
            let blocked = memory.reserve(memory.limit_bytes() - memory.used_bytes() - 4096).unwrap();
            let error = refused(frontend.message(&valid, &mut writer).await);
            assert!(error.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)));
            assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
            assert_eq!(crate::error::state(&error), "53000");
            assert!(!frontend.portals.contains_key("candidate"));
            drop(blocked);

            let malformed = bind_frame(format, malformed);
            let error = refused(frontend.message(&malformed, &mut writer).await);
            assert_eq!(error.code, code);
            assert_eq!(error.context["arg-idx"], 0);
            assert_eq!(crate::error::state(&error), sqlstate);
            assert!(!frontend.portals.contains_key("candidate"));

            frontend.message(&valid, &mut writer).await.unwrap();
            assert!(frontend.portals.remove("candidate").is_some());
        }
        drop(frontend);
        driver.close().await;
    }

    #[tokio::test]
    async fn simple_control_reaches_execution_at_a_budget_for_one_lowered_command() {
        use rtdb_budget::memory::MemoryBudget;

        let sql = format!("SET TIME ZONE /*{}*/ COALESCE($1, REGEXP_REPLACE('UTC', 'U', 'U'))", "x".repeat(512));
        let source = format!("-- début\r\n{sql} /* ignored */;  ");
        let parse_probe = MemoryBudget::new(1 << 20);
        let mut batch = rtdb_sql::parse_statement_batch(normalized_simple_text(&source).0, &parse_probe).unwrap();
        let BatchStatement { command, allocation, preparations } = batch.next().unwrap();
        assert!(batch.next().is_none());
        assert!(preparations.is_empty());
        assert_eq!(command.source(), sql);
        let syntax_bytes = parse_probe.used_bytes();
        let batch_bytes = syntax_bytes - allocation.bytes();
        let ExecutableSyntax::Control(syntax) = command else { panic!("control syntax"); };
        let control = syntax.bind(&Default::default()).unwrap();
        assert!(matches!(control, rtdb_plan::ControlStatement::SetTimeZone(_)));
        assert_eq!(control.parameter_count(), 1);
        assert_eq!(parse_probe.used_bytes(), syntax_bytes, "binding uses the admitted command allocation");
        drop(control);
        drop(allocation);
        drop(batch);
        assert_eq!(parse_probe.used_bytes(), 0);

        let missing = Anomaly::from_code(rtdb_value::error::Code::new("rtdb.plan/missing-parameter", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "Control statement has fewer parameters than its expressions");
        let writer_probe = MemoryBudget::new(1 << 20);
        let environment = SessionEnvironment::new(std::iter::empty(), "UTC", &writer_probe).unwrap();
        let environment_bytes = writer_probe.used_bytes();
        let mut expected = Writer::new(Vec::new(), Arc::clone(&writer_probe));
        expected.error(&missing, environment.fallback(), false).await.unwrap();
        expected.ready(b'I').await.unwrap();
        drop(environment);
        assert_eq!(writer_probe.used_bytes(), 0);

        let statement_bytes = retained_prepared_bytes(&sql, &head(&sql), 1, None).unwrap();
        let portal_peak = syntax_bytes + statement_bytes + 8192;
        let writer_bytes = writer_probe.peak_bytes() - environment_bytes;
        let execution_peak = parse_probe.peak_bytes().max(portal_peak).max(batch_bytes + writer_bytes);

        let (mut frontend, driver, _cell) = test_frontend().await;
        let memory = Arc::clone(frontend.host.memory());

        let initial_timezone = frontend.session.state().effective_timezone().to_owned();
        let frame_bytes = source.len() + 1;
        let baseline = memory.used_bytes();
        let held = memory.reserve(memory.limit_bytes() - baseline - frame_bytes - execution_peak).unwrap();
        let mut input = vec![b'Q'];
        input.extend_from_slice(&i32::try_from(source.len() + 5).unwrap().to_be_bytes());
        input.extend_from_slice(source.as_bytes());
        input.push(0);
        let mut reader = crate::wire::Reader::new(input.as_slice(), Arc::clone(&memory));
        let frame = reader.read(source.len() + 1).await.unwrap().unwrap();
        assert_eq!(frame.charge.bytes(), frame_bytes);
        let mut writer = Writer::new(Vec::new(), Arc::clone(&memory));
        frontend.handle(frame, &mut writer).await.unwrap();
        assert_eq!(writer.into_inner(), expected.into_inner());
        assert_eq!(frontend.session.state().status(), TransactionStatus::Idle);
        assert_eq!(frontend.session.state().effective_timezone(), initial_timezone);
        assert_eq!(memory.peak_bytes(), memory.limit_bytes());
        assert_eq!(memory.used_bytes(), baseline + held.bytes());
        drop(held);
        assert_eq!(memory.used_bytes(), baseline);
        drop(frontend);
        driver.close().await;
    }

    #[tokio::test]
    async fn extended_control_parse_refusal_preserves_the_registration_and_releases_the_probe() {
        use rtdb_budget::memory::MemoryBudget;

        let replacement = "SET TIME ZONE 'UTC'";
        let calibration = MemoryBudget::new(1 << 20);
        let classified = rtdb_sql::parse_extended_statement(replacement, &calibration).unwrap();
        assert!(matches!(&classified.statement, rtdb_sql::ExtendedStatement::Ordinary(source) if *source == replacement));
        let classification_bytes = calibration.used_bytes();
        drop(classified);
        assert_eq!(calibration.used_bytes(), 0);

        let control_budget = MemoryBudget::new(1 << 20);
        let control = rtdb_sql::parse_admitted_control_in(replacement, &Default::default(), &control_budget).unwrap().unwrap();
        let control_bytes = control_budget.used_bytes();
        assert!(control_bytes > 0);
        let short_bytes = control_budget.peak_bytes() - 1;
        drop(control);
        assert_eq!(control_budget.used_bytes(), 0);
        let short = MemoryBudget::new(short_bytes);
        let expected = rtdb_sql::parse_admitted_control_in(replacement, &Default::default(), &short).unwrap_err();
        assert_eq!(expected.code.name, "rtdb/memory-budget-exceeded");
        let (requested, _) = expected.message.as_deref().unwrap().split_once(" from budget ").unwrap();
        assert_eq!(short.used_bytes(), 0);

        let (mut frontend, driver, _cell) = test_frontend().await;
        let memory = Arc::clone(frontend.host.memory());
        let baseline = memory.used_bytes();
        let old = frontend.prepare_client("SET TIME ZONE 'Europe/Paris'", Vec::new(), None).await.unwrap();
        let old_statement = Arc::downgrade(&old);
        frontend.register_statement(Cow::Borrowed("zone"), Arc::clone(&old)).unwrap();
        let portal = frontend.bind(old, None, Vec::new(), &[], None).await.unwrap();
        let old_name_bytes = frontend.statements["zone"]._reservation.bytes();
        let retained = memory.used_bytes();

        let parse_frame = || {
            let mut body = Vec::new();
            crate::wire::cstring(&mut body, "zone").unwrap();
            crate::wire::cstring(&mut body, replacement).unwrap();
            body.extend_from_slice(&0u16.to_be_bytes());
            let charge = memory.reserve(body.len()).unwrap();
            Frame { tag: b'P', body, charge }
        };
        let frame = parse_frame();
        let held = memory.reserve(memory.limit_bytes() - memory.used_bytes() - classification_bytes - short_bytes).unwrap();
        let mut writer = Writer::new(Vec::new(), Arc::clone(&memory));
        let error = refused(frontend.message(&frame, &mut writer).await);
        assert_eq!(error.code, expected.code);
        assert_eq!(error.message.as_deref().unwrap().split_once(" from budget ").unwrap().0, requested);
        assert!(writer.into_inner().is_empty());
        assert_eq!(Arc::as_ptr(&frontend.statements["zone"].prepared), old_statement.as_ptr());
        drop(frame);
        assert_eq!(memory.used_bytes(), retained + held.bytes());
        drop(held);
        assert_eq!(memory.used_bytes(), retained);

        let frame = parse_frame();
        let frame_charge = Arc::downgrade(&frame.charge);
        let mut writer = Writer::new(Vec::new(), Arc::clone(&memory));
        frontend.handle(frame, &mut writer).await.unwrap();
        assert_eq!(writer.into_inner(), b"1\0\0\0\x04");
        assert!(frame_charge.upgrade().is_none());
        let installed = &frontend.statements["zone"];
        assert_ne!(Arc::as_ptr(&installed.prepared), old_statement.as_ptr());
        assert_eq!(Arc::as_ptr(&portal.prepared), old_statement.as_ptr());
        assert_eq!(memory.used_bytes(), retained - old_name_bytes + installed._reservation.bytes() + installed.prepared._reservation.bytes() + control_bytes);
        drop(portal);
        assert!(old_statement.upgrade().is_none());
        assert!(memory.used_bytes() > baseline);
        frontend.close();
        assert_eq!(memory.used_bytes(), 0);
        driver.close().await;
    }

    #[tokio::test]
    async fn retained_prepare_outlives_parse_frame_and_retries_after_leaf_admission_failure() {
        let (mut frontend, driver, _cell) = test_frontend().await;
        let memory = Arc::clone(frontend.host.memory());
        let leaf = "SET TIME ZONE 'UTC'";
        let old = frontend.prepare_client("SET TIME ZONE 'Europe/Paris'", Vec::new(), None).await.unwrap();
        frontend.session.state_mut().install_sql_preparation("target".into(), old.source().into(), old.sql_body().unwrap()).unwrap();
        drop(old);
        let old_statement = Arc::downgrade(&frontend.session.state().sql_preparation("target").unwrap());

        let mut body = Vec::new();
        crate::wire::cstring(&mut body, "wire").unwrap();
        crate::wire::cstring(&mut body, &format!("PREPARE target AS {leaf}")).unwrap();
        body.extend_from_slice(&0u16.to_be_bytes());
        let charge = memory.reserve(body.len()).unwrap();
        let frame_charge = Arc::downgrade(&charge);
        let mut writer = Writer::new(Vec::new(), Arc::clone(&memory));
        frontend.handle(Frame { tag: b'P', body, charge }, &mut writer).await.unwrap();
        assert_eq!(writer.into_inner(), b"1\0\0\0\x04");
        assert!(frame_charge.upgrade().is_none());

        let wrapper = Arc::downgrade(&frontend.statements["wire"].prepared);
        let mut body = Vec::new();
        crate::wire::cstring(&mut body, "portal").unwrap();
        crate::wire::cstring(&mut body, "wire").unwrap();
        body.extend_from_slice(&[0; 6]); // No argument formats, arguments, or result formats.
        let charge = memory.reserve(body.len()).unwrap();
        let mut writer = Writer::new(Vec::new(), Arc::clone(&memory));
        frontend.handle(Frame { tag: b'B', body, charge }, &mut writer).await.unwrap();
        assert_eq!(writer.into_inner(), b"2\0\0\0\x04");
        let mut portal = frontend.portals.remove("portal").unwrap();
        let retained = memory.used_bytes();
        let argument_scope = frontend.session.admit_frontend_prepare(&[], &portal.cancellation).await.unwrap();
        let arguments = memory.used_bytes() - retained;
        drop(argument_scope);
        assert_eq!(memory.used_bytes(), retained);

        let held = memory.reserve(memory.limit_bytes() - retained - arguments).unwrap();
        let mut writer = Writer::new(Vec::new(), Arc::clone(&memory));
        let error = refused(frontend.execute(&mut portal, 0, false, &mut writer).await);
        assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
        assert_eq!(Arc::as_ptr(&frontend.session.state().sql_preparation("target").unwrap()), old_statement.as_ptr());
        drop(held);
        assert_eq!(memory.used_bytes(), retained);

        frontend.execute(&mut portal, 0, false, &mut writer).await.unwrap();
        assert!(old_statement.upgrade().is_none());
        assert_eq!(frontend.session.state().sql_preparation("target").unwrap().image().source, leaf);
        frontend.portals.insert("portal".into(), portal);
        let mut body = vec![b'S'];
        crate::wire::cstring(&mut body, "wire").unwrap();
        let charge = memory.reserve(body.len()).unwrap();
        frontend.handle(Frame { tag: b'C', body, charge }, &mut writer).await.unwrap();
        assert!(!frontend.portals.contains_key("portal"));
        assert!(!frontend.statements.contains_key("wire"));
        assert!(wrapper.upgrade().is_none());
        assert_eq!(writer.into_inner(), b"C\0\0\0\x0cPREPARE\0\x33\0\0\0\x04");
        frontend.close();
        assert_eq!(memory.used_bytes(), 0);
        driver.close().await;
    }

    #[tokio::test]
    async fn a_large_bind_holds_its_arguments_and_not_its_frame() {
        let (mut frontend, driver, _cell) = test_frontend().await;
        let memory = Arc::clone(frontend.host.memory());
        let prepared = frontend.prepare_client("SELECT $1 AS v", vec![25], None).await.unwrap();
        frontend.register_statement(Cow::Borrowed("large"), prepared).unwrap();
        let statement = memory.used_bytes();

        let argument = vec![b'x'; 4 << 20];
        let mut body = Vec::new();
        crate::wire::cstring(&mut body, "").unwrap();
        crate::wire::cstring(&mut body, "large").unwrap();
        body.extend_from_slice(&0u16.to_be_bytes());
        body.extend_from_slice(&1u16.to_be_bytes());
        body.extend_from_slice(&i32::try_from(argument.len()).unwrap().to_be_bytes());
        body.extend_from_slice(&argument);
        body.extend_from_slice(&0u16.to_be_bytes());
        let mut input = vec![b'B'];
        input.extend_from_slice(&i32::try_from(body.len() + 4).unwrap().to_be_bytes());
        input.extend_from_slice(&body);
        let mut reader = crate::wire::Reader::new(input.as_slice(), Arc::clone(&memory));
        let frame = reader.read(body.len()).await.unwrap().unwrap();
        assert_eq!(frame.charge.bytes(), body.len(), "a frame charges its body, not a multiple of it");
        let frame_charge = Arc::downgrade(&frame.charge);
        let mut writer = Writer::new(Vec::new(), Arc::clone(&memory));
        frontend.handle(frame, &mut writer).await.unwrap();
        assert_eq!(writer.into_inner(), b"2\0\0\0\x04");
        assert!(frame_charge.upgrade().is_none(), "the portal keeps its decoded arguments, not the Bind frame");
        let portal = memory.used_bytes() - statement;
        assert!(portal >= argument.len() && portal < 4 * argument.len(), "the portal charges about its argument: {portal}");
        // Closing the session releases the portal and registered statement; the node's shared plan
        // cache keeps the compiled query until the node itself drops.
        frontend.close();
        assert!(memory.used_bytes() < argument.len(), "closing releases the bound arguments: {}", memory.used_bytes());
        driver.close().await;
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn a_prepared_statement_charges_its_retained_text_not_a_multiple_of_it() {
        let (mut frontend, driver, _cell) = test_frontend().await;
        let memory = Arc::clone(frontend.host.memory());
        let baseline = memory.used_bytes();
        let sql = format!("SELECT /*{}*/ 1 AS v", "x".repeat(1 << 20));
        let prepared = frontend.prepare_client(&sql, Vec::new(), None).await.unwrap();
        let retained = prepared._reservation.bytes();
        assert!(retained >= sql.len() && retained < sql.len() + sql.len() / 2 + 4096, "{retained} for {} bytes of SQL", sql.len());
        drop(prepared);
        let cached = memory.used_bytes() - baseline;
        assert!(cached < sql.len() + sql.len() / 2 + 4096, "{cached} retained for the shared plan");
        frontend.close();
        driver.close().await;
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn the_encoding_environment_follows_parameters_and_the_effective_timezone() {
        let (mut frontend, driver, _cell) = test_frontend().await;
        let memory = Arc::clone(frontend.host.memory());
        let baseline = memory.used_bytes();
        let first = frontend.environment().unwrap();
        assert!(Arc::ptr_eq(&first, &frontend.environment().unwrap()));
        assert_eq!(first.parameter("datestyle"), None);

        frontend.session.state_mut().set_parameter("datestyle", Some("iso8601".into())).unwrap();
        let styled = frontend.environment().unwrap();
        assert_eq!(styled.parameter("datestyle"), Some("iso8601"));
        assert_eq!(first.parameter("datestyle"), None);

        frontend.session.state_mut().set_timezone("Europe/Paris").unwrap();
        let zoned = frontend.environment().unwrap();
        assert_eq!(zoned.parameter("timezone"), Some("Europe/Paris"));
        assert_eq!(zoned.parameter("datestyle"), Some("iso8601"));

        frontend.session.state_mut().reset().unwrap();
        let reset = frontend.environment().unwrap();
        assert_eq!(reset.parameter("datestyle"), None);
        assert_eq!(reset.parameter("timezone"), Some(frontend.session.state().effective_timezone()));

        for setting in [None, Some("json-ld"), Some("JSON_LD"), Some("transit"), Some("Transit"), Some("edn")] {
            frontend.session.state_mut().set_parameter("fallback_output_format", setting.map(str::to_owned)).unwrap();
            assert_eq!(frontend.fallback(), frontend.environment().unwrap().fallback(), "{setting:?}");
        }

        drop((first, styled, zoned, reset));
        assert!(memory.used_bytes() > baseline);
        frontend.close();
        assert_eq!(memory.used_bytes(), 0);
        driver.close().await;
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
    fn command_tags_come_from_the_upper_cased_first_word() {
        assert_eq!(head("  select\n1"), "SELECT");
        for (command, tag) in [("INSERT", "INSERT 0 0"), ("UPDATE", "UPDATE 0"), ("DELETE", "DELETE 0"), ("PATCH", "PATCH 0"), ("ERASE", "ERASE 0"), ("CREATE", "CREATE TABLE"), ("MERGE", "MERGE"), ("", "")] {
            assert_eq!(dml_tag(command), tag);
        }
    }

    #[tokio::test]
    async fn sync_answers_before_the_finished_transaction_releases_its_portals() {
        use std::{io, pin::Pin, sync::{Mutex, Weak}, task::{Context, Poll}};

        #[derive(Default)]
        struct Log { bytes: Vec<u8>, watched: Option<Weak<MemoryReservation>>, flushes: Vec<bool> }
        struct Probe(Arc<Mutex<Log>>);
        impl AsyncWrite for Probe {
            fn poll_write(self: Pin<&mut Self>, _: &mut Context<'_>, bytes: &[u8]) -> Poll<io::Result<usize>> {
                self.0.lock().unwrap().bytes.extend_from_slice(bytes);
                Poll::Ready(Ok(bytes.len()))
            }
            fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                let mut log = self.0.lock().unwrap();
                let alive = log.watched.as_ref().is_some_and(|charge| charge.upgrade().is_some());
                log.flushes.push(alive);
                Poll::Ready(Ok(()))
            }
            fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> { Poll::Ready(Ok(())) }
        }

        let (mut frontend, driver, _cell) = test_frontend().await;
        let host = frontend.host.clone();
        let memory = Arc::clone(host.memory());
        let log = Arc::new(Mutex::new(Log::default()));
        let mut writer = Writer::new(Probe(Arc::clone(&log)), Arc::clone(&memory));
        let frame = |tag: u8, body: Vec<u8>| { let charge = memory.reserve(body.len()).unwrap(); Frame { tag, body, charge } };
        let mut parse = Vec::new();
        crate::wire::cstring(&mut parse, "one").unwrap();
        crate::wire::cstring(&mut parse, "SELECT 1 AS n").unwrap();
        parse.extend_from_slice(&0u16.to_be_bytes());
        let mut bind = Vec::new();
        crate::wire::cstring(&mut bind, "").unwrap();
        crate::wire::cstring(&mut bind, "one").unwrap();
        bind.extend_from_slice(&[0, 0, 0, 0, 0, 0]);
        let mut execute = Vec::new();
        crate::wire::cstring(&mut execute, "").unwrap();
        execute.extend_from_slice(&0i32.to_be_bytes());

        for round in 0..2 {
            if round == 0 { frontend.handle(frame(b'P', parse.clone()), &mut writer).await.unwrap(); }
            let bind = frame(b'B', bind.clone());
            frontend.handle(bind, &mut writer).await.unwrap();
            log.lock().unwrap().watched = Some(Arc::downgrade(&frontend.portals[""].binding.as_ref().unwrap()._storage));
            frontend.handle(frame(b'E', execute.clone()), &mut writer).await.unwrap();
            assert!(frontend.portals.contains_key(""));
            frontend.handle(frame(b'S', Vec::new()), &mut writer).await.unwrap();
            assert!(frontend.portals.is_empty() && frontend.retired.is_empty());
            let log = log.lock().unwrap();
            assert!(log.watched.as_ref().unwrap().upgrade().is_none());
            assert_eq!(log.flushes.last(), Some(&true));
            assert_eq!(log.bytes.rchunks(6).next(), Some(&b"Z\0\0\0\x05I"[..]));
        }
        let bytes = std::mem::take(&mut log.lock().unwrap().bytes);
        let mut reader = crate::wire::Reader::new(bytes.as_slice(), Arc::clone(&memory));
        let mut tags = Vec::new();
        while let Some(frame) = reader.read(1 << 20).await.unwrap() {
            assert_ne!(frame.tag, b'E', "{}", String::from_utf8_lossy(&frame.body));
            tags.push(frame.tag);
        }
        assert_eq!(tags, b"12DCZ2DCZ");
        drop((writer, frontend));
        driver.close().await;
    }
}

#[cfg(test)]
mod argument_tests {
    use std::sync::Arc;
    use rtdb_columnar::FundedBatch;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_pg_codec::Format;
    use rtdb_tx::{resolution::WriteIntent, SqlArguments, TxOp};
    use rtdb_tx::transaction_api::submission::SubmitOptions;
    use rtdb_pg_codec::PgType;

    #[test]
    fn canonical_pgwire_arguments_fingerprint_as_their_rows() {
        let memory = MemoryBudget::new(16 << 20);
        let nan = 0x7fa0_0001u32.to_be_bytes();
        let binary_array = [1i32, 0, 23, 1, 1, 4, -9].into_iter().flat_map(i32::to_be_bytes).collect::<Vec<_>>();
        let binary_numeric = [2i16, 0, 0x4000, 3, 42, 1250].into_iter().flat_map(i16::to_be_bytes).collect::<Vec<_>>();
        let inputs = [
            (PgType::Int8, Format::Text, b"42".as_slice()),
            (PgType::Float4, Format::Binary, nan.as_slice()),
            (PgType::Int4s, Format::Text, b"{4,NULL,8}".as_slice()),
            (PgType::Numeric, Format::Text, b"1.25".as_slice()),
            (PgType::Json, Format::Text, br#"{"value":[1.5,null,2.5]}"#.as_slice()),
            (PgType::Int8s, Format::Text, b"{NULL,-32,NULL,7}".as_slice()),
            (PgType::Int4s, Format::Text, b"{NULL,NULL}".as_slice()),
            (PgType::Int8s, Format::Text, b"{}".as_slice()),
            (PgType::Int8s, Format::Binary, binary_array.as_slice()),
            (PgType::Texts, Format::Text, br#"{NULL,"x,y",""}"#.as_slice()),
            (PgType::Numeric, Format::Binary, binary_numeric.as_slice()),
            (PgType::Numeric, Format::Text, b"-123456789012345678901234567890123e-200".as_slice()),
        ];
        let mut values = Vec::new();
        let mut fields = Vec::new();
        let mut arrays = Vec::new();
        for (index, (ty, format, payload)) in inputs.into_iter().enumerate() {
            let decoded = rtdb_pg_codec::decode(ty, format, payload, &memory).unwrap();
            values.push(decoded.into_parts().0);
            let (field, array, _) = rtdb_pg_codec::decode_argument(&format!("?_{index}"), ty, format, payload, &memory).unwrap();
            fields.push(field);
            arrays.push(array);
        }
        let batch = arrow_array::RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), arrays).unwrap();
        let page = FundedBatch::admit_raw(batch, &memory).unwrap();
        let bound = super::BoundSqlArguments::from_canonical_row(page, &memory).unwrap();
        let typed = SqlArguments::from_canonical_arrow_row(bound.page().clone(), &memory).unwrap();
        assert_eq!(bound.types(), typed.types());
        let rows = SqlArguments::from_rows(vec![values], &memory).unwrap();
        let fingerprint = |sql: &str, args| {
            WriteIntent::new(vec![TxOp::Sql { sql: sql.into(), args: Some(args) }], SubmitOptions::default())
                .fingerprint(&memory).unwrap()
        };
        let sql = "UPDATE docs SET v = $2 WHERE _id = $1";
        assert_eq!(fingerprint(sql, typed.clone()), fingerprint(sql, rows.clone()));
        let (mut typed_pair, mut row_pair) = (typed.clone(), rows.clone());
        typed_pair.append(typed.clone()).unwrap();
        row_pair.append(rows.clone()).unwrap();
        assert_eq!(fingerprint(sql, typed_pair), fingerprint(sql, row_pair));
    }
}
