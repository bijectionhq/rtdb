use rtdb_session::{AnalyticalStatementSettings, IidRange, PartitionSliceSpec, StatementOptions};
use std::{borrow::Cow, ops::ControlFlow, sync::Arc};
use arrow_flight::{self as flight, FlightData};
use arrow_schema::Schema;
use bytes::Bytes;
use futures::TryStreamExt as _;
use rtdb_budget::memory::MemoryBudget;
use rtdb_session::{connection::{ControlExecutionOptions, ControlResult}, session::Session, session_control::{ControlKind, SessionControl}, PreparedSql};
use rtdb_session::{HeldWatch, ResultCursor, StatementAdmission, StatementRead, StatementTime};
use rtdb_session::UploadedSqlArguments;
use rtdb_session::restart::{Snapshot, judged_loss, on_newest_root};
use rtdb_columnar::FundedBatch;
use rtdb_storage_encoding::coord::{Cut as LogCut, DatabaseId};
use {rtdb_value::{error::Anomaly, time::Interval, timestamp::Timestamp}, rtdb_storage_encoding::{instant_text::Instant, logical::LogicalType}};
use sha2::{Digest, Sha256};
use tokio_util::sync::{CancellationToken, DropGuard};
use tonic::{Response, Status};
use rtdb_grpc::{attempt::AttemptError, status::{cancelled, invalid, page_status}};
use rtdb_wire::grpc::anomaly as status;
use rtdb_grpc::flight::arrow as wire;
use crate::{flight_step::{self, TicketStatement}, service::{Answer, Call, Output, Service}, state::{ConnectionResource, placement_changed}, ticket::{Cut, FlightReadHints, Inspection, PartitionSlice, QueryRun, SealedTicket, Ticket, TicketBasis, TransactionQuery, invalid_ticket}};
#[path = "execute_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod execute_step;
#[path = "execute_w46_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod execute_w46_step;
use execute_step::{self as step, Retelling};

pub(crate) struct Shape { pub schema: Option<wire::OwnedSchema>, pub parameters: usize, pub plan: Option<PreparedSql> }

enum RedemptionAuth {
    Catalog(Arc<ConnectionResource>),
    Stateless {
        database: String,
        database_id: DatabaseId,
        expected_scope_digest: Option<[u8; 32]>,
    },
}

struct Redemption {
    auth: RedemptionAuth,
    _cancel: DropGuard,
    context: StatementRead,
    /// The database and the slice of a parallel read.
    partition: Option<(String, PartitionSliceSpec)>,
    analytical_memory: Option<Arc<MemoryBudget>>,
    /// A stateless read's cut-view permit, held with the stream until its last batch (`CutView` CV4).
    _view: Option<Box<dyn Send + Sync>>,
    /// Per-statement timeout bound to this stream's cancellation token.
    time: StatementTime,
}

/// The status of a step that ended after its statement's time had run out: a cancellation is told as the timeout, and an
/// unsettled write as it is.
pub(crate) fn retold_status(error: Status) -> Status {
    let cancelled = error.code() == tonic::Code::Cancelled;
    match step::retelling(rtdb_wire::grpc::decode_status_anomaly(&error), cancelled) {
        Retelling::Typed(anomaly) => status(StatementTime::retold(anomaly)),
        Retelling::Cancelled => status(StatementTime::retold(Anomaly::from_code(
            rtdb_session::errors::CONNECTION_CANCELLED,
            error.message(),
        ))),
        Retelling::Kept => error,
    }
}

fn retold_attempt(error: AttemptError) -> AttemptError {
    match error {
        AttemptError::Anomaly(error) => AttemptError::Anomaly(StatementTime::retold(error)),
        AttemptError::Status(error) => AttemptError::Status(retold_status(error)),
    }
}

/// The names and types of an answer's columns, nullability included, as its schema message tells them.
fn announced_fields(schema: &Schema) -> impl Iterator<Item = Result<(&str, LogicalType), Status>> {
    schema.fields().iter().map(|field| {
        let ty = rtdb_columnar::from_field(field).map_err(status)?;
        Ok((field.name().as_str(), ty))
    })
}

fn announced_digest(schema: &Schema) -> Result<[u8; 32], Status> {
    use std::io::Write;
    let mut digest = Sha256::new();
    for field in announced_fields(schema) {
        let (name, ty) = field?;
        write!(&mut digest, "{name:?}: {ty:?};").map_err(rtdb_grpc::flight::arrow_error)?;
    }
    Ok(digest.finalize().into())
}

/// The schema of an answer that is about to start, which is the one its ticket was announced with. A ticket's cut fixes the
/// rows, and not every column: a table without a definition shows those of every write that the node has applied.
fn announced_schema(ticket: &Ticket, cursor: &ResultCursor, memory: &Arc<MemoryBudget>) -> Result<wire::OwnedSchema, Status> {
    let columns = cursor.schema().fields().iter().map(|field| (field.name.as_str(), &field.data_type));
    let schema = wire::OwnedSchema::of_fields(columns, memory)?;
    match ticket.announced() {
        Some(announced) if announced != announced_digest(&schema)? => Err(status(Anomaly::from_code(crate::errors::COLUMNS_CHANGED,
            "A write changed a column of this answer after its ticket was issued; ask for the query again"))),
        _ => Ok(schema),
    }
}

/// The identities that the scan of `slice` reads. `None` is every row, for a slice that is the whole answer.
fn slice_range(confinable: bool, slice: &PartitionSlice) -> Result<Option<IidRange>, Status> {
    match step::slice_scan(confinable, slice.iid_range.is_some(), slice.count) {
        Some(true) => Ok(slice.iid_range),
        Some(false) => Ok(None),
        None => Err(invalid_ticket()),
    }
}

/// Consume the router's string on its last assignment, including the usual one URI per slice.
fn slice_locations(slice: PartitionSlice, uris: &mut [String]) -> Vec<flight::Location> {
    let index = slice.index as usize;
    let slot = step::location_slot(index, uris.len());
    let reused = step::location_reused(index, slice.count as usize, uris.len());
    uris.get_mut(slot).map(|uri| flight::Location {
        uri: if reused { uri.clone() } else { std::mem::take(uri) },
    }).into_iter().collect()
}

fn ticket_endpoint(
    sealed: SealedTicket, location: Vec<flight::Location>, request_bytes: usize,
) -> Result<flight::FlightEndpoint, Status> {
    let ticket = sealed.into_query_ticket()?;
    // DoGet sends the handle inside `flight::Ticket`, whose field tag and length add at most 16 bytes.
    if !step::ticket_fits(wire::add(ticket.len(), 16)?, request_bytes) {
        return Err(Status::resource_exhausted("The query ticket exceeds the largest request this server decodes"));
    }
    Ok(flight::FlightEndpoint { ticket: Some(flight::Ticket { ticket }), location, ..Default::default() })
}

/// The arguments that a ticket carries, decoded within `memory`.
fn ticket_parameters(bytes: Option<&Bytes>, memory: &Arc<MemoryBudget>) -> Result<Option<Arc<wire::BoundParameters>>, Status> {
    bytes.map(|bytes| wire::BoundParameters::new(wire::parameter_batch(bytes, memory)?, memory)).transpose()
}

/// An answer that is ready to be sent. No restart comes after the client has its schema.
struct FirstBatch { cursor: ResultCursor, read: Redemption, schema: wire::OwnedSchema, first: Option<FundedBatch> }

impl Redemption {
    /// The budget that the answer is charged to: its own where the read is isolated, and else the `shared` one.
    fn answer_memory<'a>(&'a self, shared: &'a Arc<MemoryBudget>) -> &'a Arc<MemoryBudget> {
        step::answer_memory(self.analytical_memory.as_ref(), shared)
    }

    /// `error` of the answer as its client is told it.
    fn told(&self, error: Anomaly) -> Status {
        status(match &self.auth {
            RedemptionAuth::Catalog(connection) => connection.watch().of_transaction(error),
            RedemptionAuth::Stateless { .. } => error,
        })
    }

    /// Recheck the caller and the erasure mask of the retained statement.
    async fn admit(&self, service: &Service, call: &Call) -> Result<(), AttemptError> {
        self.context.check_cancelled()?;
        self.check_erasure()?;
        match &self.auth {
            RedemptionAuth::Catalog(_) => service.0.node.admit_retained_statement(
                &self.context, call.session.caller.principal.as_ref(), &call.cancellation,
            ).await.map_err(AttemptError::from),
            RedemptionAuth::Stateless { database, database_id, expected_scope_digest } =>
                Self::admit_placed(service, call, database, database_id, expected_scope_digest).await,
        }
    }

    async fn admit_placed(
        service: &Service, call: &Call, database: &str, database_id: &DatabaseId,
        expected_scope_digest: &Option<[u8; 32]>,
    ) -> Result<(), AttemptError> {
        let port = service.0.node.stateless_analytical().ok_or_else(placement_changed)?;
        let grant = port
            .admit_database(database, &call.session.caller.principal, &call.cancellation)
            .await?;
        if grant.database_id != *database_id {
            return Err(placement_changed().into());
        }
        if !step::scope_allowed(expected_scope_digest.map(|expected| grant.reader_scope.read_fingerprint() == expected))
        {
            return Err(Status::permission_denied(
                "Caller reader scope does not match the query ticket",
            ).into());
        }
        Ok(())
    }

    /// Re-checks the pinned erasure mask digest on parallel partition streams before releasing any batch.
    fn check_erasure(&self) -> Result<(), AttemptError> {
        if let Some((database, slice)) = &self.partition {
            self.context
                .require_erasure_digest(database, slice.erase_mask_digest)?;
        }
        Ok(())
    }
}

/// Runs `read`, again on the newest root while a file it needs has gone. The caller has none of the answer yet.
/// `watch` tells whether the session of the read keeps a snapshot, and no attempt starts again on that one.
async fn before_an_answer<T, Attempt>(watch: Option<&HeldWatch>, mut read: impl FnMut() -> Attempt) -> Result<T, Status>
where
    Attempt: Future<Output = Result<T, AttemptError>>,
{
    on_newest_root((), |()| watch.map_or(Snapshot::Renewed, HeldWatch::snapshot), |()| {
        let attempt = read();
        async move { ((), AttemptError::judged(attempt.await)) }
    }).await.map_err(|error| status(match watch {
        Some(watch) => watch.of_transaction(error),
        None => error,
    }))?
}

async fn open_query(prepared: &PreparedSql, context: StatementAdmission, params: Option<&wire::BoundParameters>, memory: &Arc<MemoryBudget>) -> Result<ResultCursor, AttemptError> {
    let params = match params {
        Some(params) => Some((params.funded_batch(), params.query_types(memory).await?)),
        None => None,
    };
    context.execute_uploaded_query(prepared, params, memory).await.map_err(AttemptError::from)
}

fn prepare_read(
    previous: Option<&PreparedSql>, options: &StatementOptions, source: &str,
    binding: rtdb_session::StatementBinding<'_>, plans: Option<&Arc<rtdb_session::SharedPlans>>,
) -> Result<PreparedSql, Anomaly> {
    match previous.filter(|plan| plan.search_path() == options.search_path()) {
        Some(plan) => Ok(plan.clone()),
        None => binding.prepare(options.clone(), source, plans),
    }
}

fn validate_read_cut(exact_cut: Option<LogCut>, expected: Option<DatabaseId>) -> Result<(), Status> {
    if !step::read_cut_matches(
        exact_cut.map(|cut| u128::from_be_bytes(cut.database_id())),
        expected.map(|id| u128::from_be_bytes(id.0)),
    ) {
        return Err(status(Anomaly::from_code(
            crate::errors::INVALID_CUT_HEADER,
            "x-rtdb-cut database id does not match the session database",
        )));
    }
    Ok(())
}

type CapturedRead = (PreparedSql, rtdb_session::query_basis::QueryBasis<rtdb_session::QueryCapture<rtdb_session::node_runtime::Database>>, StatementRead);
type Endpoints = (wire::OwnedSchema, Vec<flight::FlightEndpoint>);
/// The slice of a parallel read under the name of its database, and the budget that its answer is charged to.
type IsolatedSlice = ((String, PartitionSliceSpec), Arc<MemoryBudget>);

/// Refuses a control statement that is prepared as a query with read hints, and one that the transaction API replaces.
fn check_control(control: SessionControl<'_>, hints: &FlightReadHints) -> Result<(), AttemptError> {
    hints.reject_for_control()?;
    if matches!(control.kind(), ControlKind::Begin | ControlKind::Commit | ControlKind::Rollback) {
        return Err(Anomaly::from_code(rtdb_session::errors::TX_CONTROL_AS_SQL, "BEGIN, START TRANSACTION, COMMIT and ROLLBACK aren't available as SQL here: use the transaction API (ADBC's autocommit, commit and rollback; Flight SQL's BeginTransaction and EndTransaction; Xtdb.Connection's begin, commitSync, commitAsync and rollbackTx), and SET TRANSACTION for a transaction's characteristics").into());
    }
    Ok(())
}

impl Service {
    pub async fn prepare_shape(&self, connection: Arc<ConnectionResource>, source: &str, hints: &FlightReadHints) -> Result<Shape, Status> {
        let time = connection.begin_statement().await?;
        let connection = &connection;
        let time = &time;
        before_an_answer(Some(connection.watch()), || Box::pin(async move {
            time.check()?;
            time.run_retold_with(retold_attempt, self.prepare_shape_once(connection, source, hints, time)).await
        })).await
    }

    async fn prepare_shape_once(
        &self, connection: &Arc<ConnectionResource>, source: &str, hints: &FlightReadHints, time: &StatementTime,
    ) -> Result<Shape, AttemptError> {
        let mut native = connection.borrow().await?;
        let token = time.child_token(); let _cancel = token.clone().drop_guard();
        let options = options(&native);
        if let Some(control) = options.parse_control(source, self.memory())? {
            check_control(control.statement(), hints)?;
            native.state().revalidate().await?;
            return self.control_shape(control.statement());
        }
        let context = native
            .prepare_statement_read(None, &token)
            .await?;
        let prepared = context.binding().prepare(options, source, native.shared_plans())?;
        if prepared.is_dml() {
            hints.reject_for_dml()?;
        }
        let schema = if prepared.is_dml() { None } else {
            Some(self.parameterized_schema(&prepared, context.binding(), prepared.parameter_types())?)
        };
        Ok(Shape { schema, parameters: prepared.parameter_count(), plan: Some(prepared) })
    }
    /// What a control statement answers, which takes no parameters and has no plan.
    fn control_shape(&self, control: SessionControl<'_>) -> Result<Shape, AttemptError> {
        let schema = control.schema()?.as_ref()
            .map(|schema| wire::OwnedSchema::of_fields(schema.fields().iter().map(|field| (field.name.as_str(), &field.data_type)), self.memory()))
            .transpose()?;
        Ok(Shape { schema, parameters: 0, plan: None })
    }

    /// A control statement without an answer changes the session, which a stateless placement refuses.
    fn stateless_control_shape(&self, control: SessionControl<'_>, hints: &FlightReadHints) -> Result<Shape, AttemptError> {
        check_control(control, hints)?;
        if control.schema()?.is_none() { self.require_writable()?; }
        self.control_shape(control)
    }

    /// Admits a stateless read at the cut and the valid time of the hints, now and in the time zone of the node.
    async fn admit_hinted_read(
        &self, call: &Call, options: &StatementOptions, hints: &FlightReadHints, token: &CancellationToken,
    ) -> Result<StatementAdmission, AttemptError> {
        let node = &self.0.node;
        Ok(self.admit_stateless_read(
            call, &call.database, hints.exact_cut, node.query_instant(), node.default_timezone().to_owned(),
            options.search_path().to_vec(), None, hints.valid_at, hints.valid_range, token,
        ).await?.0)
    }

    fn parameterized_schema(
        &self, prepared: &PreparedSql, binding: rtdb_session::StatementBinding<'_>, types: &[LogicalType],
    ) -> Result<wire::OwnedSchema, AttemptError> {
        let schema = self.planned_schema(prepared, binding, types)?;
        // A description still validates every announced type. Only a ticket needs the digest.
        announced_fields(&schema).try_for_each(|field| field.map(drop))?;
        Ok(schema)
    }

    fn planned_schema(
        &self, prepared: &PreparedSql, binding: rtdb_session::StatementBinding<'_>, types: &[LogicalType],
    ) -> Result<wire::OwnedSchema, AttemptError> {
        let result = binding.result_schema(prepared, types)?;
        let columns = result.schema().fields().iter().map(|field| (field.name.as_str(), &field.data_type));
        Ok(wire::OwnedSchema::of_fields(columns, self.memory())?)
    }

    pub async fn describe(&self, connection: Arc<ConnectionResource>, source: &str, hints: &FlightReadHints) -> Result<(wire::OwnedSchema, usize), Status> {
        let shape = self.prepare_shape(connection, source, hints).await?;
        Ok((shape.schema.ok_or_else(|| invalid("executeSchema only supports queries (DML and SET return no result set)"))?, shape.parameters))
    }
    pub async fn describe_prepared(&self, connection: Arc<ConnectionResource>, source: &str, hints: &FlightReadHints) -> Result<wire::OwnedSchema, Status> {
        let shape = self.prepare_shape(connection, source, hints).await?;
        match shape.schema {
            Some(schema) => Ok(schema),
            None => wire::OwnedSchema::empty(self.memory()),
        }
    }

    pub async fn prepare_stateless_shape(&self, call: &Call, source: &str, hints: &FlightReadHints) -> Result<Shape, Status> {
        let time = self.0.node.begin_stateless_statement(call.cancellation.child_token());
        let time = &time;
        before_an_answer(None, || Box::pin(async move {
            time.check()?;
            time.run_retold_with(retold_attempt, self.prepare_stateless_shape_once(call, source, hints, time)).await
        })).await
    }

    async fn prepare_stateless_shape_once(
        &self, call: &Call, source: &str, hints: &FlightReadHints, time: &StatementTime,
    ) -> Result<Shape, AttemptError> {
        let token = time.child_token();
        let _cancel = token.clone().drop_guard();
        let options = StatementOptions::with_search_path(vec!["public".into()]);
        if let Some(control) = options.parse_control(source, self.memory())? {
            return self.stateless_control_shape(control.statement(), hints);
        }
        let admission = self.admit_hinted_read(call, &options, hints, &token).await?;
        let prepared = admission.binding().prepare(options, source, Some(self.0.node.shared_plans()))?;
        if prepared.is_dml() {
            hints.reject_for_dml()?;
            self.require_writable()?;
        }
        let schema = Some(self.parameterized_schema(&prepared, admission.binding(), prepared.parameter_types())?);
        Ok(Shape { schema, parameters: prepared.parameter_count(), plan: Some(prepared) })
    }

    pub async fn describe_stateless(&self, call: &Call, source: &str, hints: &FlightReadHints) -> Result<(wire::OwnedSchema, usize), Status> {
        let shape = self.prepare_stateless_shape(call, source, hints).await?;
        Ok((shape.schema.ok_or_else(|| invalid("executeSchema only supports queries (DML and SET return no result set)"))?, shape.parameters))
    }

    pub async fn describe_prepared_stateless(&self, call: &Call, source: &str, hints: &FlightReadHints) -> Result<wire::OwnedSchema, Status> {
        let shape = self.prepare_stateless_shape(call, source, hints).await?;
        match shape.schema {
            Some(schema) => Ok(schema),
            None => wire::OwnedSchema::empty(self.memory()),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn admit_stateless_read(
        &self,
        call: &Call,
        database: &str,
        exact_cut: Option<LogCut>,
        current_time: Instant,
        timezone: String,
        search_path: Vec<String>,
        snapshot_time: Option<Timestamp>,
        valid_at: Option<Timestamp>,
        valid_range: Option<Interval>,
        cancellation: &CancellationToken,
    ) -> Result<(StatementAdmission, rtdb_session::OpenedStatelessRead), AttemptError> {
        validate_read_cut(exact_cut, call.session.stateless_database_id())?;
        let port = self.0.node.stateless_analytical().ok_or_else(placement_changed)?;
        let opened = port
            .open_read(database, &call.session.caller.principal, exact_cut, cancellation)
            .await?;
        if !step::database_matches(call.session.stateless_database_id().map(|id| u128::from_be_bytes(id.0)),
            u128::from_be_bytes(opened.grant.database_id.0))
        {
            return Err(placement_changed().into());
        }
        let settings = AnalyticalStatementSettings {
            current_time,
            timezone,
            search_path,
            snapshot_time,
            default_valid_time: valid_at,
            default_valid_time_range: valid_range,
            scan_iid_range: None,
        };
        let admission = self
            .0
            .node
            .admit_analytical_statement(
                database,
                &opened.reader,
                opened.read.clone(),
                Arc::clone(&opened.delivery),
                settings,
                &call.session.caller.principal,
                None,
                cancellation,
            )
            .await?
            .with_traffic_lane(call.lane)
            .under_trace_parent(call.trace_parent);
        Ok((admission, opened))
    }
    pub async fn execute_update(&self, connection: &Arc<ConnectionResource>, source: &str, arguments: Option<UploadedSqlArguments>) -> Result<(), Status> {
        self.require_writable()?;
        let mut native = connection.borrow().await?;
        let time = native.state_mut().begin_statement();
        time.run_retold_with(retold_status, self.execute_update_in(&mut native, source, arguments, &time)).await
    }

    pub(crate) async fn execute_prepared_upload(
        &self, connection: &Arc<ConnectionResource>, source: &str, plan: Option<&PreparedSql>, arguments: Option<UploadedSqlArguments>,
    ) -> Result<(), Status> {
        self.require_writable()?;
        let Some(plan) = plan.filter(|plan| plan.is_dml()) else {
            return Box::pin(self.execute_update(connection, source, arguments)).await;
        };
        let mut native = connection.borrow().await?;
        let time = native.state_mut().begin_statement();
        let token = time.child_token();
        let _cancel = token.clone().drop_guard();
        time.run_retold_with(retold_status, async {
            native.prepare_statement_read(None, &token).await.map_err(status)?.binding().check_cancelled().map_err(status)?;
            execute_prepared_update(&mut native, plan, arguments, true).await
        }).await
    }
    async fn execute_update_in(
        &self, native: &mut Session, source: &str, arguments: Option<UploadedSqlArguments>, time: &StatementTime,
    ) -> Result<(), Status> {
        self.require_writable()?;
        let token = time.child_token(); let _cancel = token.clone().drop_guard();
        let options = options(native);
        if let Some(control) = options.parse_control(source, self.memory()).map_err(status)? {
            if control.statement().is_show() { return Err(not_an_update()); }
            return execute_control_update(native, control.statement(), arguments.as_ref(), &token, self.memory()).await;
        }
        let context = native.prepare_statement_read(None, &token).await.map_err(status)?;
        let prepared = context.binding().prepare(options, source, native.shared_plans())
            .map_err(status)?;
        execute_prepared_update(native, &prepared, arguments, false).await
    }

    fn empty_update_endpoints(&self) -> Result<(wire::OwnedSchema, Vec<flight::FlightEndpoint>), Status> {
        let ticket = Ticket::empty(self.0.auth.keyring.keyring(), self.memory())?.into_query_ticket()?;
        Ok((wire::OwnedSchema::empty(self.memory())?, vec![flight::FlightEndpoint { ticket: Some(flight::Ticket { ticket }), ..Default::default() }]))
    }

    fn encode_endpoint(&self, call: &Call, ticket: Ticket) -> Result<flight::FlightEndpoint, Status> {
        let fields = self.memory().reserve(ticket.fields_bound()?).map_err(status)?;
        let sealed = ticket.seal(&self.ticket_binding(call), self.memory())?;
        drop(ticket);
        drop(fields);
        ticket_endpoint(sealed, Vec::new(), self.request_bytes())
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_read_endpoints(
        &self,
        call: &Call,
        database: String,
        sql: String,
        search_path: Vec<String>,
        current_time: Instant,
        timezone: String,
        snapshot_time: Option<Timestamp>,
        valid_at: Option<Timestamp>,
        valid_range: Option<Interval>,
        resume_token: Option<String>,
        requested: Option<LogCut>,
        prepared: &PreparedSql,
        exact_cut: LogCut,
        erase_mask_digest: [u8; 32],
        reader_scope_digest: [u8; 32],
        params: Option<Bytes>,
        (schema, columns): (wire::OwnedSchema, [u8; 32]),
    ) -> Result<(wire::OwnedSchema, Vec<flight::FlightEndpoint>), Status> {
        if !step::cut_compatible(requested.map(|cut| cut == exact_cut), resume_token.is_some()) { return Err(invalid_ticket()); }
        let slice_count = step::slice_count(prepared.supports_iid_scan_confinement(), self.parallel_slice_count());
        let mut run = QueryRun {
            database, sql, search_path, params, columns,
            basis: TicketBasis {
                current_time, timezone, snapshot_time, valid_at, valid_range, cut: Cut::Exact(exact_cut), partition: None,
                reader_scope_digest: Some(reader_scope_digest),
            },
        };
        // An explicit cut must retain the erasure and principal bindings
        // even on a single reader, including schema-only results.
        if step::partition_answer(requested.is_some(), slice_count, resume_token.is_some()) {
            return Ok((schema, self.partition_endpoints(call, run, exact_cut, slice_count, erase_mask_digest)?));
        }
        if let Some(token) = resume_token { run.basis.cut = Cut::Snapshot(token); }
        Ok((schema, vec![self.encode_endpoint(call, Ticket::Run(run))?]))
    }

    /// One endpoint for each slice of `run`, at the reader that the router assigns to the slice.
    fn partition_endpoints(
        &self, call: &Call, run: QueryRun, exact_cut: LogCut, slice_count: u32, erase_mask_digest: [u8; 32],
    ) -> Result<Vec<flight::FlightEndpoint>, Status> {
        let slices = PartitionSlice::disjoint_slices(slice_count, erase_mask_digest)?;
        let mut uris = self.assign_slice_uris(DatabaseId(exact_cut.database_id()), slice_count);
        let tickets = run.partition_tickets(slices, &self.ticket_binding(call), self.memory())?;
        let mut endpoints = Vec::with_capacity(tickets.len());
        for ticket in tickets {
            let (slice, sealed) = ticket?;
            endpoints.push(ticket_endpoint(sealed, slice_locations(slice, &mut uris), self.request_bytes())?);
        }
        Ok(endpoints)
    }

    pub async fn stateless_query_endpoints(
        &self,
        call: &Call,
        source: &str,
        previous: Option<&PreparedSql>,
        params: Option<Arc<wire::BoundParameters>>,
        hints: &FlightReadHints,
    ) -> Result<(wire::OwnedSchema, Vec<flight::FlightEndpoint>), Status> {
        let time = self.0.node.begin_stateless_statement(call.cancellation.child_token());
        let params = &params;
        let time = &time;
        before_an_answer(None, || Box::pin(async move {
            time.check()?;
            time.run_retold_with(retold_attempt, self.stateless_query_endpoints_once(call, source, previous, params.clone(), hints, time)).await
        })).await
    }

    async fn stateless_query_endpoints_once(
        &self,
        call: &Call,
        source: &str,
        previous: Option<&PreparedSql>,
        params: Option<Arc<wire::BoundParameters>>,
        hints: &FlightReadHints,
        time: &StatementTime,
    ) -> Result<(wire::OwnedSchema, Vec<flight::FlightEndpoint>), AttemptError> {
        let token = time.child_token();
        let _cancel = token.clone().drop_guard();
        let database = call.database.clone();
        let options = StatementOptions::with_search_path(vec!["public".into()]);
        self.reject_stateless_control(&options, source, hints)?;
        let current_time = self.0.node.query_instant();
        let timezone = self.0.node.default_timezone().to_owned();
        let (admission, opened) = self
            .admit_stateless_read(
                call,
                &database,
                hints.exact_cut,
                current_time,
                timezone.clone(),
                options.search_path().to_vec(),
                None,
                hints.valid_at,
                hints.valid_range,
                &token,
            )
            .await?;
        let prepared = self.stateless_plan(previous, &options, source, admission.binding(), hints)?;
        let schema = self.endpoint_columns(&prepared, admission.binding(), params.as_deref()).await?;
        let exact_cut = admission.visible_cut(&database)?.ok_or_else(invalid_ticket)?;
        let erase_mask_digest = opened.reader.erase_mask_digest();
        let reader_scope_digest = opened.reader.reader_scope_digest();
        let read = admission.open_read()?;
        read.check_reading().await?;
        let params = self.endpoint_parameters(params)?;
        Ok(self.emit_read_endpoints(
            call,
            database,
            source.to_owned(),
            options.into_search_path(),
            current_time,
            timezone,
            None,
            hints.valid_at,
            hints.valid_range,
            None,
            hints.exact_cut,
            &prepared,
            exact_cut,
            erase_mask_digest,
            reader_scope_digest,
            params,
            schema,
        )?)
    }

    fn reject_stateless_control(&self, options: &StatementOptions, source: &str, hints: &FlightReadHints) -> Result<(), Status> {
        if let Some(control) = options.parse_control(source, self.memory()).map_err(status)? {
            hints.reject_for_control()?;
            if control.statement().schema().map_err(status)?.is_none() {
                self.require_writable()?;
            }
            return Err(status(Anomaly::from_code(
                rtdb_session::errors::READ_ONLY_TX,
                "Control inspection is not supported on stateless analytical reader sessions",
            )));
        }
        Ok(())
    }

    fn stateless_plan(
        &self, previous: Option<&PreparedSql>, options: &StatementOptions, source: &str,
        binding: rtdb_session::StatementBinding<'_>, hints: &FlightReadHints,
    ) -> Result<PreparedSql, AttemptError> {
        let prepared = prepare_read(previous, options, source, binding, Some(self.0.node.shared_plans()))?;
        if prepared.is_dml() {
            hints.reject_for_dml()?;
            self.require_writable()?;
            return Err(Anomaly::from_code(
                rtdb_session::errors::READ_ONLY_TX,
                "Stateless analytical reader holds no writer tenure and refuses write statements",
            ).into());
        }
        Ok(prepared)
    }

    async fn endpoint_columns(
        &self, prepared: &PreparedSql, binding: rtdb_session::StatementBinding<'_>, params: Option<&wire::BoundParameters>,
    ) -> Result<(wire::OwnedSchema, [u8; 32]), AttemptError> {
        let types = match params {
            Some(params) => params.query_types(self.memory()).await?,
            None => prepared.parameter_types(),
        };
        let schema = self.planned_schema(prepared, binding, types)?;
        let digest = announced_digest(&schema)?;
        Ok((schema, digest))
    }

    fn endpoint_parameters(&self, params: Option<Arc<wire::BoundParameters>>) -> Result<Option<Bytes>, Status> {
        Ok(params
            .filter(|params| step::has_arguments(params.batch().num_columns()))
            .map(|params| wire::parameter_ipc(params.batch(), self.memory()))
            .transpose()?
            .flatten())
    }

    #[allow(clippy::too_many_arguments)]
    async fn control_endpoints(
        &self, call: &Call, native: &mut Session, control: rtdb_session::AdmittedSqlControl, params: Option<&wire::BoundParameters>,
        token: &CancellationToken, database: String, transaction: Option<&Bytes>, source: &str, options: StatementOptions,
    ) -> Result<Endpoints, Status> {
        let Some(schema) = control.statement().schema().map_err(status)? else {
            let arguments = params.map(|params| params.admit_arguments(self.memory(), UploadedSqlArguments::from_arrow, UploadedSqlArguments::types)).transpose()?;
            execute_control_update(native, control.statement(), arguments.as_ref(), token, self.memory()).await?;
            drop(control);
            return self.empty_update_endpoints();
        };
        let schema = wire::OwnedSchema::of_fields(schema.fields().iter().map(|field| (field.name.as_str(), &field.data_type)), self.memory())?;
        let ticket = Ticket::Inspect(Inspection { database, transaction: transaction.cloned(), sql: source.to_owned(), search_path: options.into_search_path() });
        Ok((schema, vec![self.encode_endpoint(call, ticket)?]))
    }

    async fn plan_at_cut(
        native: &mut Session, requested_cut: LogCut, hints: &FlightReadHints, token: &CancellationToken,
        previous: Option<&PreparedSql>, options: &StatementOptions, source: &str,
    ) -> Result<CapturedRead, Status> {
        validate_read_cut(Some(requested_cut), Some(DatabaseId(native.database_id().map_err(status)?)))?;
        let (prepared, basis, context) = on_newest_root(&mut *native, |native| native.state().snapshot(), |native| async move {
            let planned = async {
                let (basis, context) = Box::pin(native.capture_statement_read_at(
                    Some(requested_cut), hints.valid_at, hints.valid_range, token,
                )).await?;
                let prepared = prepare_read(previous, options, source, context.binding(), native.shared_plans())?;
                Ok::<_, Anomaly>((prepared, basis, context))
            }.await;
            (native, planned)
        }).await.map_err(|error| status(native.state().of_transaction(error)))?;
        if prepared.is_dml() {
            hints.reject_for_dml()?;
        }
        Ok((prepared, basis, context))
    }

    async fn plan_current(
        native: &mut Session, hints: &FlightReadHints, token: &CancellationToken,
        previous: Option<&PreparedSql>, options: &StatementOptions, source: &str,
    ) -> Result<PreparedSql, Status> {
        // Only the planning starts again: a write below runs once.
        on_newest_root(&mut *native, |native| native.state().snapshot(), |native| async move {
            let planned = async {
                let context = native.prepare_statement_read(None, token).await?;
                prepare_read(previous, options, source, context.binding(), native.shared_plans())
            }.await;
            (native, planned)
        }).await.map_err(|error| status(native.state().of_transaction(error)))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn query_endpoints(
        &self, call: &Call, connection: Arc<ConnectionResource>, transaction: Option<&Bytes>, source: &str, previous: Option<&PreparedSql>,
        params: Option<Arc<wire::BoundParameters>>, hints: &FlightReadHints,
    ) -> Result<(wire::OwnedSchema, Vec<flight::FlightEndpoint>), Status> {
        if transaction.is_some() {
            hints.reject_for_transaction()?;
        }
        let mut native = connection.borrow().await?;
        let time = native.state_mut().begin_statement();
        let token = time.child_token(); let _cancel = token.clone().drop_guard();
        time.run_retold_with(retold_status, self.statement_endpoints_in(call, native, transaction, source, previous, params, hints, &token)).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn statement_endpoints_in(
        &self, call: &Call, mut native: tokio::sync::MappedMutexGuard<'_, Session>, transaction: Option<&Bytes>, source: &str,
        previous: Option<&PreparedSql>, params: Option<Arc<wire::BoundParameters>>, hints: &FlightReadHints, token: &CancellationToken,
    ) -> Result<Endpoints, Status> {
        let options = options(&native);
        let database = native.state().database().to_owned();
        if let Some(control) = options.parse_control(source, self.memory()).map_err(status)? {
            hints.reject_for_control()?;
            return self.control_endpoints(call, &mut native, control, params.as_deref(), token,
                database, transaction, source, options).await;
        }
        let (prepared, basis, context) = match self.capture_or_write(&mut native, params.as_deref(), hints, token, previous, &options, source).await? {
            ControlFlow::Continue(captured) => captured,
            ControlFlow::Break(written) => return Ok(written),
        };
        let schema = self.endpoint_columns(&prepared, context.binding(), params.as_deref()).await?;
        drop(native);
        context.check_reading().await.map_err(status)?;
        let params = self.endpoint_parameters(params)?;
        self.captured_endpoints(call, database, transaction, source, options, hints, (prepared, basis, context), params, schema)
    }

    /// Plans the statement and captures its read, at the cut of the hints or now. A write runs here, once, and breaks off with
    /// the endpoints of its empty answer.
    #[allow(clippy::too_many_arguments)]
    async fn capture_or_write(
        &self, native: &mut Session, params: Option<&wire::BoundParameters>, hints: &FlightReadHints, token: &CancellationToken,
        previous: Option<&PreparedSql>, options: &StatementOptions, source: &str,
    ) -> Result<ControlFlow<Endpoints, CapturedRead>, Status> {
        if let Some(requested_cut) = hints.exact_cut {
            return Self::plan_at_cut(native, requested_cut, hints, token, previous, options, source).await.map(ControlFlow::Continue);
        }
        let prepared = Self::plan_current(native, hints, token, previous, options, source).await?;
        if prepared.is_dml() {
            hints.reject_for_dml()?;
            return self.write_endpoints(native, &prepared, params, token, previous.is_some()).await.map(ControlFlow::Break);
        }
        let (basis, context) = Box::pin(native.capture_statement_read_at(
            None, hints.valid_at, hints.valid_range, token,
        )).await.map_err(status)?;
        Ok(ControlFlow::Continue((prepared, basis, context)))
    }

    async fn write_endpoints(
        &self, native: &mut Session, prepared: &PreparedSql, params: Option<&wire::BoundParameters>, token: &CancellationToken, reuse_plan: bool,
    ) -> Result<Endpoints, Status> {
        self.require_writable()?;
        let arguments = params.map(|params| params.admit_arguments(self.memory(), UploadedSqlArguments::from_arrow, UploadedSqlArguments::types)).transpose()?;
        native.prepare_statement_read(None, token).await.map_err(status)?;
        execute_prepared_update(native, prepared, arguments, reuse_plan).await?;
        self.empty_update_endpoints()
    }

    #[allow(clippy::too_many_arguments)]
    fn captured_endpoints(
        &self, call: &Call, database: String, transaction: Option<&Bytes>, source: &str, options: StatementOptions,
        hints: &FlightReadHints, (prepared, basis, context): CapturedRead, params: Option<Bytes>,
        schema: (wire::OwnedSchema, [u8; 32]),
    ) -> Result<Endpoints, Status> {
        let search_path = options.into_search_path();
        let sql = source.to_owned();

        if let Some(transaction) = transaction {
            let ticket = Ticket::Transaction(TransactionQuery {
                transaction: transaction.clone(),
                sql,
                search_path,
                params,
                columns: schema.1,
                valid_at: hints.valid_at,
            });
            return Ok((schema.0, vec![self.encode_endpoint(call, ticket)?]));
        }

        let exact_cut = context.visible_cut(&database).map_err(status)?.ok_or_else(invalid_ticket)?;
        let erase_mask_digest = context.erasure_fingerprint(&database).map_err(status)?.ok_or_else(invalid_ticket)?;
        let reader_scope_digest = context.reader_scope_fingerprint();
        self.emit_read_endpoints(
            call,
            database,
            sql,
            search_path,
            basis.current_time,
            basis.timezone,
            basis.snapshot_time,
            hints.valid_at,
            hints.valid_range,
            basis.resume_token,
            hints.exact_cut,
            &prepared,
            exact_cut,
            erase_mask_digest,
            reader_scope_digest,
            params,
            schema,
        )
    }

    async fn redeem_stateless(
        &self, call: &Call, run: &QueryRun, partition: Option<PartitionSlice>, time: &StatementTime,
    ) -> Result<(ResultCursor, Redemption), AttemptError> {
        let exact_cut = stateless_ticket_cut(call, run, partition.is_some())?;
        let token = time.child_token();
        let stream_time = time.for_child(token.clone());
        let cancel = token.clone().drop_guard();
        let (admission, opened, prepared) = self.plan_stateless(call, run, partition, exact_cut, &token).await?;
        let (admission, partition_meta) = confine_read(admission, &prepared, run, partition)?;
        let isolated = Arc::clone(opened.reader.memory());
        let params = ticket_parameters(run.params.as_ref(), &isolated)?;
        let cursor = Box::pin(open_query(&prepared, admission, params.as_deref(), &isolated)).await?;
        let context = cursor.statement_read();
        if let Some((database, slice)) = &partition_meta {
            context.require_erasure_digest(database, slice.erase_mask_digest)?;
        }
        Ok((cursor, Redemption {
            auth: RedemptionAuth::Stateless {
                database: run.database.clone(),
                database_id: opened.grant.database_id,
                expected_scope_digest: run.basis.reader_scope_digest,
            },
            _cancel: cancel,
            context,
            partition: partition_meta,
            analytical_memory: Some(isolated),
            _view: Some(opened.view),
            time: stream_time,
        }))
    }

    /// Opens the reader of a stateless ticket, checks it against the ticket and plans the query, which must be a read.
    async fn plan_stateless(
        &self, call: &Call, run: &QueryRun, partition: Option<PartitionSlice>, exact_cut: Option<LogCut>, token: &CancellationToken,
    ) -> Result<(StatementAdmission, rtdb_session::OpenedStatelessRead, PreparedSql), AttemptError> {
        let options = StatementOptions::with_search_path(run.search_path.clone());
        if options.parse_control(&run.sql, self.memory())?.is_some() { return Err(invalid_ticket().into()); }
        let basis = &run.basis;
        let (admission, opened) = self.admit_stateless_read(
            call, &run.database, exact_cut, basis.current_time, basis.timezone.clone(), run.search_path.clone(),
            basis.snapshot_time, basis.valid_at, basis.valid_range, token,
        ).await?;
        validate_stateless_reader(&opened, run, partition)?;
        let prepared = admission.binding().prepare(options, &run.sql, Some(self.0.node.shared_plans()))?;
        if prepared.is_dml() { return Err(invalid_ticket().into()); }
        Ok((admission, opened, prepared))
    }

    fn route_stateless(&self, call: &Call, run: &QueryRun) -> bool {
        if call.session.is_stateless_placement() { return true; }
        let analytical = self.is_stateless_analytical();
        let absent = analytical && self.0.node.catalog().database(&run.database).is_err();
        step::stateless_fallback(analytical, absent, absent && self.0.node.stateless_analytical().is_some())
    }

    fn is_stateless_ticket(&self, call: &Call, ticket: &Ticket) -> bool {
        matches!(ticket, Ticket::Run(run) | Ticket::PartitionRun(run) if self.route_stateless(call, run))
    }

    async fn ticket_connection<'t>(&self, call: &Call, ticket: &'t Ticket) -> Result<(&'t str, &'t [String], Arc<ConnectionResource>), Status> {
        let (sql, path, connection) = match ticket {
            Ticket::Empty => return Err(invalid_ticket()),
            Ticket::Run(run) | Ticket::PartitionRun(run) => (&run.sql, &run.search_path, self.connection(call, &run.database).await?),
            Ticket::Inspect(inspection) => (&inspection.sql, &inspection.search_path, self.inspection_connection(call, inspection).await?),
            Ticket::Transaction(query) => (&query.sql, &query.search_path, Arc::clone(&self.transaction(call, &query.transaction)?.connection)),
        };
        Ok((sql, path, connection))
    }

    async fn inspection_connection(&self, call: &Call, inspection: &Inspection) -> Result<Arc<ConnectionResource>, Status> {
        match &inspection.transaction {
            Some(handle) => Ok(Arc::clone(&self.transaction(call, handle)?.connection)),
            None => self.connection(call, &inspection.database).await,
        }
    }

    async fn redeem(&self, call: &Call, ticket: &Ticket, time: &StatementTime) -> Result<Option<(ResultCursor, Redemption)>, AttemptError> {
        match flight_step::ticket_statement(ticket.kind(), self.is_stateless_ticket(call, ticket)) {
            TicketStatement::Nothing => Ok(None),
            TicketStatement::Reader => {
                let (run, slice) = reader_run(ticket)?;
                self.redeem_stateless(call, run, slice, time).await.map(Some)
            }
            TicketStatement::Session | TicketStatement::Transaction => {
                let (sql, search_path, connection) = self.ticket_connection(call, ticket).await?;
                self.redeem_catalog(call, ticket, sql, search_path, connection, time).await.map(Some)
            }
        }
    }

    async fn redeem_catalog(
        &self, call: &Call, ticket: &Ticket, sql: &str, search_path: &[String], connection: Arc<ConnectionResource>, time: &StatementTime,
    ) -> Result<(ResultCursor, Redemption), AttemptError> {
        let mut native = connection.borrow().await?;
        let token = time.child_token();
        let stream_time = time.for_child(token.clone());
        let cancel = token.clone().drop_guard();
        let options = StatementOptions::with_search_path(search_path.to_vec());
        let control = options.parse_control(sql, self.memory())?;
        let (cursor, slice) = match control.as_ref().map(rtdb_session::AdmittedSqlControl::statement) {
            Some(statement) if inline_show(ticket, statement) => {
                let cursor = execute_inspection(&mut native, statement, &token).await?;
                drop(native);
                (cursor, None)
            }
            statement => self.ticket_cursor(native, ticket, statement, options, call, &token).await?,
        };
        let (partition, analytical_memory) = slice.unzip();
        let context = cursor.statement_read();
        let read = Redemption {
            auth: RedemptionAuth::Catalog(connection), _cancel: cancel, context,
            partition, analytical_memory, _view: None, time: stream_time,
        };
        Ok((cursor, read))
    }

    /// Opens the cursor that the kind of the ticket asks for. Only a run may readmit a control statement.
    async fn ticket_cursor(
        &self, native: tokio::sync::MappedMutexGuard<'_, Session>, ticket: &Ticket, statement: Option<SessionControl<'_>>,
        options: StatementOptions, call: &Call, token: &CancellationToken,
    ) -> Result<(ResultCursor, Option<IsolatedSlice>), AttemptError> {
        match (ticket, statement) {
            (Ticket::Transaction(query), None) => {
                self.transaction(call, &query.transaction)?;
                Ok((self.transaction_cursor(native, query, options, call, token).await?, None))
            }
            (Ticket::PartitionRun(run), None) => {
                let (cursor, slice, isolated) = self.partition_cursor(native, run, options, call, token).await?;
                Ok((cursor, Some(((run.database.clone(), slice.into_spec()), isolated))))
            }
            (Ticket::Run(run), statement) => Ok((self.run_cursor(native, run, statement, options, call, token).await?, None)),
            _ => Err(invalid_ticket().into()),
        }
    }

    /// Admits the read of `run` again at `cut`, on the basis that its ticket names.
    async fn readmit_run(
        &self, native: &mut Session, run: &QueryRun, cut: Option<LogCut>, call: &Call, token: &CancellationToken,
    ) -> Result<StatementAdmission, AttemptError> {
        let databases = self.0.node.catalog().database_names();
        Ok(Box::pin(native.readmission_for_statement(
            &run.basis.query_basis(databases, run.search_path.clone()), cut, token,
        )).await?
            .with_default_valid_time(run.basis.valid_at)?
            .with_default_valid_time_range(run.basis.valid_range)?
            .with_traffic_lane(call.lane)
            .under_trace_parent(call.trace_parent))
    }

    async fn transaction_cursor(
        &self, mut native: tokio::sync::MappedMutexGuard<'_, Session>, query: &TransactionQuery,
        options: StatementOptions, call: &Call, token: &CancellationToken,
    ) -> Result<ResultCursor, AttemptError> {
        let context = Box::pin(native.admit_statement_read(token)).await?
            .with_search_path(&query.search_path)
            .with_default_valid_time(query.valid_at)?
            .with_traffic_lane(call.lane)
            .under_trace_parent(call.trace_parent);
        self.query_cursor(native, context, options, &query.sql, query.params.as_ref()).await
    }

    /// Plans the query of a ticket under its admission and opens the cursor. No ticket carries a write.
    async fn query_cursor(
        &self, native: tokio::sync::MappedMutexGuard<'_, Session>, context: StatementAdmission, options: StatementOptions, sql: &str,
        params: Option<&Bytes>,
    ) -> Result<ResultCursor, AttemptError> {
        let plans = native.shared_plans().cloned();
        drop(native);
        let prepared = context.binding().prepare(options, sql, plans.as_ref())?;
        if prepared.is_dml() { return Err(invalid_ticket().into()); }
        let params = ticket_parameters(params, self.memory())?;
        Box::pin(open_query(&prepared, context, params.as_deref(), self.memory())).await
    }

    async fn partition_cursor(
        &self, mut native: tokio::sync::MappedMutexGuard<'_, Session>, run: &QueryRun,
        options: StatementOptions, call: &Call, token: &CancellationToken,
    ) -> Result<(ResultCursor, PartitionSlice, Arc<MemoryBudget>), AttemptError> {
        let slice = run.basis.partition.ok_or_else(invalid_ticket)?;
        slice.validate()?;
        let exact_cut = run.basis.exact_cut().ok_or_else(invalid_ticket)?;
        let context = self.readmit_run(&mut native, run, Some(exact_cut), call, token).await?;
        let plans = native.shared_plans().cloned();
        drop(native);
        partition_scope(run, context.reader_scope_fingerprint())?;
        // Enforce live erasure mask digest before opening or scanning any data.
        context.require_erasure_digest(&run.database, slice.erase_mask_digest)?;
        let prepared = context.binding().prepare(options, &run.sql, plans.as_ref())?;
        if prepared.is_dml() { return Err(invalid_ticket().into()); }
        let range = slice_range(prepared.supports_iid_scan_confinement(), &slice)?;
        let context = context.with_scan_iid_range(range)?;
        let isolated = self.analytical_memory();
        let params = ticket_parameters(run.params.as_ref(), &isolated)?;
        let cursor = Box::pin(open_query(&prepared, context, params.as_deref(), &isolated)).await?;
        let read_ctx = cursor.statement_read();
        partition_scope(run, read_ctx.reader_scope_fingerprint())?;
        read_ctx.require_erasure_digest(&run.database, slice.erase_mask_digest)?;
        Ok((cursor, slice, isolated))
    }

    async fn run_cursor(
        &self, mut native: tokio::sync::MappedMutexGuard<'_, Session>, run: &QueryRun,
        statement: Option<SessionControl<'_>>, options: StatementOptions, call: &Call, token: &CancellationToken,
    ) -> Result<ResultCursor, AttemptError> {
        let inspects = statement.map(|control| (control.is_show(), control.requires_read_transaction()));
        if !execute_w46_step::run_admitted(run.params.is_some(), inspects) { return Err(invalid_ticket().into()); }
        let context = self.readmit_run(&mut native, run, run.basis.exact_cut(), call, token).await?;
        if !step::scope_allowed(run.basis.reader_scope_digest.map(|expected| context.reader_scope_fingerprint() == expected)) {
            return Err(Status::permission_denied("Caller reader scope does not match the query ticket").into());
        }
        if let Some(control) = statement {
            return native.inspect_admitted(control, context).map_err(AttemptError::from);
        }
        self.query_cursor(native, context, options, &run.sql, run.params.as_ref()).await
    }

    /// Redeems `ticket` and pulls its first batch. The caller gets the answer's schema only after that, so a restart
    /// never shows it part of an answer.
    async fn redeem_first_batch(&self, call: &Call, ticket: &Ticket) -> Result<Option<FirstBatch>, Status> {
        let Some((transaction, time)) = self.begin_ticket_statement(call, ticket).await? else { return Ok(None) };
        let time = &time;
        before_an_answer(transaction.as_ref().map(|connection| connection.watch()), || Box::pin(async move {
            time.check()?;
            time.run_retold_with(retold_attempt, self.first_batch(call, ticket, time)).await
        })).await
    }

    /// Starts the statement that redeems `ticket`, with the connection of the transaction whose kept read it uses. An empty
    /// ticket needs none.
    async fn begin_ticket_statement(
        &self, call: &Call, ticket: &Ticket,
    ) -> Result<Option<(Option<Arc<ConnectionResource>>, StatementTime)>, Status> {
        match flight_step::ticket_statement(ticket.kind(), self.is_stateless_ticket(call, ticket)) {
            TicketStatement::Nothing => Ok(None),
            TicketStatement::Reader => Ok(Some((None, self.0.node.begin_stateless_statement(call.cancellation.child_token())))),
            TicketStatement::Session => {
                let (_, _, connection) = self.ticket_connection(call, ticket).await?;
                Ok(Some((None, connection.begin_statement().await?)))
            }
            TicketStatement::Transaction => {
                let (_, _, connection) = self.ticket_connection(call, ticket).await?;
                let time = connection.begin_statement().await?;
                Ok(Some((Some(connection), time)))
            }
        }
    }

    /// One attempt to redeem `ticket` and to pull its first batch.
    async fn first_batch(&self, call: &Call, ticket: &Ticket, time: &StatementTime) -> Result<Option<FirstBatch>, AttemptError> {
        let Some((mut cursor, read)) = Box::pin(self.redeem(call, ticket, time)).await? else { return Ok(None) };
        read.admit(self, call).await?;
        let schema = announced_schema(ticket, &cursor, read.answer_memory(self.memory()))?;
        let first = match cursor.next_batch().await {
            Ok(first) => first,
            Err(lost) => return Err(AttemptError::from(judged_loss(lost, &cursor.statement_read()).await)),
        };
        Ok(Some(FirstBatch { cursor, read, schema, first }))
    }

    pub async fn query_stream(&self, call: Call, encoded: Bytes) -> Result<Response<Answer>, Status> {
        let decoded = self.memory().reserve(wire::add(wire::mul(encoded.len(), 2)?, 1024)?).map_err(status)?;
        let ticket = Ticket::decode(&encoded, &self.ticket_binding(&call)).map_err(|error| call.error(error))?;
        // The ticket of a query names the cut and the erase state that it was described at.
        let continues = matches!(ticket, Ticket::Run(_) | Ticket::PartitionRun(_));
        let redeemed = self.start_redemption(&call, &ticket, decoded, continues).await?;
        let Some(first_answer) = redeemed else {
            let schema = wire::schema_data(&Schema::empty(), self.memory())?;
            let response = crate::service::result_stream(call, std::iter::once(Ok(schema)))?;
            return Ok(response.map(|stream| Answer::new(stream, Arc::clone(self.memory()))));
        };
        self.answer_stream(call, first_answer, continues).await
    }

    async fn start_redemption(
        &self, call: &Call, ticket: &Ticket, decoded: Arc<rtdb_budget::memory::MemoryReservation>, continues: bool,
    ) -> Result<Option<FirstBatch>, Status> {
        let work = async {
            let _decoded = decoded;
            if rtdb_buggify::buggify!("flight_sql::delay_ticket_redemption") {
                rtdb_effects::yield_now().await;
            }
            let redeemed = self.redeem_first_batch(call, ticket).await?;
            if let Some(FirstBatch { read, .. }) = &redeemed { read.admit(self, call).await?; }
            Ok::<_, Status>(redeemed)
        };
        call.cancellation.run_until_cancelled(work).await.ok_or_else(cancelled).and_then(|result| result)
            .map_err(|error| call.error(page_status(continues, error, rtdb_database::read_progress::page_refusal)))
    }

    async fn answer_stream(&self, call: Call, answer: FirstBatch, continues: bool) -> Result<Response<Answer>, Status> {
        let FirstBatch { mut cursor, read, schema, first } = answer;
        let answer_memory = Arc::clone(read.answer_memory(self.memory()));
        let stream_memory = Arc::clone(&answer_memory);
        cursor.check_delivery().await.map_err(|error| page_status(continues, read.told(error), rtdb_database::read_progress::page_refusal))?;
        let headers = call.delivery_headers().await?;
        let service = self.clone();
        let stream = async_stream::try_stream! {
            let _call = call;
            let schema_data = wire::schema_data(&schema, &stream_memory)?;
            // The client may poll the stream long after the call was answered, so the caller is admitted here.
            cursor.check_delivery().await.map_err(|error| read.told(error))?;
            read.admit(&service, &_call).await?;
            yield schema_data;
            let mut encoder = wire::AnswerEncoder::new(schema, stream_memory).inspect_err(|_| cursor.record_consumer_error())?;
            let mut first = Some(first);
            loop {
                let Some(encoded) = next_data(&service, &_call, &read, &mut cursor, &mut encoder, &mut first).await? else { break; };
                for data in encoded {
                    check_frame(&service, &_call, &read, &mut cursor).await?;
                    yield data;
                }
            }
            finish_answer(&service, &_call, &read).await?;
        };
        let stream: Output<FlightData> = Box::pin(stream.map_err(move |error: Status| page_status(continues, error, rtdb_database::read_progress::page_refusal)));
        let mut response = Response::new(Answer::new(stream, answer_memory)); *response.metadata_mut() = headers; Ok(response)
    }
}

/// The run that a stateless reader redeems, and the slice of a parallel one.
fn reader_run(ticket: &Ticket) -> Result<(&QueryRun, Option<PartitionSlice>), Status> {
    match ticket {
        Ticket::Run(run) => Ok((run, None)),
        Ticket::PartitionRun(run) => Ok((run, Some(run.basis.partition.ok_or_else(invalid_ticket)?))),
        Ticket::Inspect(_) | Ticket::Transaction(_) | Ticket::Empty => Err(invalid_ticket()),
    }
}

fn stateless_ticket_cut(call: &Call, run: &QueryRun, partition: bool) -> Result<Option<LogCut>, Status> {
    if run.database != call.session.placed_database() {
        return Err(Status::permission_denied(
            "This Flight SQL session belongs to another deployment",
        ));
    }
    let exact_cut = run.basis.exact_cut();
    if !step::stateless_basis(matches!(run.basis.cut, Cut::Snapshot(_)), partition, exact_cut.is_some()) {
        return Err(invalid_ticket());
    }
    Ok(exact_cut)
}

fn validate_stateless_reader(
    opened: &rtdb_session::OpenedStatelessRead, run: &QueryRun, partition: Option<PartitionSlice>,
) -> Result<(), AttemptError> {
    if !step::scope_allowed(run.basis.reader_scope_digest.map(|expected| opened.reader.reader_scope_digest() == expected))
    {
        return Err(Status::permission_denied(
            "Caller reader scope does not match the query ticket",
        ).into());
    }
    if let Some(slice) = partition {
        slice.validate()?;
        opened.reader.require_erasure_digest(slice.erase_mask_digest)?;
    }
    Ok(())
}

fn confine_read(
    admission: StatementAdmission, prepared: &PreparedSql, run: &QueryRun, partition: Option<PartitionSlice>,
) -> Result<(StatementAdmission, Option<(String, PartitionSliceSpec)>), AttemptError> {
    Ok(if let Some(slice) = partition {
        let range = slice_range(prepared.supports_iid_scan_confinement(), &slice)?;
        (admission.with_scan_iid_range(range)?, Some((run.database.clone(), slice.into_spec())))
    } else {
        (admission, None)
    })
}

fn partition_scope(run: &QueryRun, actual: [u8; 32]) -> Result<(), Status> {
    if !step::scope_allowed(run.basis.reader_scope_digest.map(|expected| actual == expected)) {
        return Err(Status::permission_denied("Caller reader scope does not match the partition ticket"));
    }
    Ok(())
}

fn inline_show(ticket: &Ticket, statement: SessionControl<'_>) -> bool {
    let run = match ticket {
        Ticket::Inspect(_) => return statement.is_show(),
        Ticket::Run(run) => run,
        Ticket::Transaction(_) | Ticket::PartitionRun(_) | Ticket::Empty => return false,
    };
    step::inline_inspection(run.params.is_some(), statement.is_show(), statement.requires_read_transaction(),
        matches!(statement.kind(), ControlKind::Show(name) if name.starts_with("rtdb_")))
}

async fn next_data(
    service: &Service, call: &Call, read: &Redemption, cursor: &mut ResultCursor, encoder: &mut wire::AnswerEncoder,
    first: &mut Option<Option<FundedBatch>>,
) -> Result<Option<wire::AnswerFrames>, Status> {
    check_fetch(service, call, read).await?;
    let encoded = match first.take() {
        Some(batch) => {
            let encoded = batch.map(|batch| encoder.encode(Cow::Owned(batch)));
            cursor.check_delivery().await.map_err(|error| read.told(error))?;
            encoded
        }
        None => call.cancellation.run_until_cancelled(read.time.run_retold_with(retold_status, async {
            match encode_result_batch(cursor, encoder).await {
                Ok(encoded) => Ok(encoded),
                Err(lost) => Err(read.told(judged_loss(lost, &cursor.statement_read()).await)),
            }
        })).await.ok_or_else(cancelled)??,
    };
    encoded.transpose().inspect_err(|_| cursor.record_consumer_error())
}

/// Pull an owned page since a contiguous Flight body can outlive the encoding call.
/// Keep encoding on the query CPU account and check the same context after the pull, including at EOF.
async fn encode_result_batch(
    cursor: &mut ResultCursor, encoder: &mut wire::AnswerEncoder,
) -> Result<Option<Result<wire::AnswerFrames, Status>>, Anomaly> {
    let encoded = cursor.next_batch().await?.map(|page| {
        cursor.encode(&page, |batch| encoder.encode(Cow::Borrowed(batch)))
    });
    cursor.check_context().await?;
    Ok(encoded)
}

async fn check_fetch(service: &Service, call: &Call, read: &Redemption) -> Result<(), Status> {
    if rtdb_buggify::buggify!("flight_sql::pause_batch_fetch") {
        rtdb_effects::yield_now().await;
    }
    read.time.check().map_err(status)?;
    read.admit(service, call).await?;
    Ok(())
}

async fn check_frame(
    service: &Service, call: &Call, read: &Redemption, cursor: &mut ResultCursor,
) -> Result<(), Status> {
    if rtdb_buggify::buggify!("flight_sql::frame_backpressure") {
        rtdb_effects::yield_now().await;
    }
    read.time.check().map_err(status)?;
    cursor.check_delivery().await.map_err(|error| read.told(error))?;
    // Asked for last, so that no wait lies between the rights of the caller and the frame.
    read.admit(service, call).await?;
    Ok(())
}

async fn finish_answer(service: &Service, call: &Call, read: &Redemption) -> Result<(), Status> {
    // An empty final fetch can also race revocation.
    if rtdb_buggify::buggify!("flight_sql::delay_final_admission") {
        rtdb_effects::yield_now().await;
    }
    read.time.check().map_err(status)?;
    read.admit(service, call).await?;
    read.context.check_delivery().await.map_err(|error| read.told(error))?;
    Ok(())
}

async fn execute_inspection(native: &mut Session, statement: SessionControl<'_>, token: &CancellationToken) -> Result<ResultCursor, AttemptError> {
    let output = Box::pin(native.inspect_session_control(statement, token, ControlExecutionOptions {
        allow_failed_inspection: true,
    })).await?;
    let ControlResult::Rows(cursor) = output else { return Err(invalid_ticket().into()); };
    Ok(ResultCursor::from(cursor))
}

async fn execute_control_update(native: &mut Session, control: SessionControl<'_>, arguments: Option<&UploadedSqlArguments>, token: &CancellationToken, memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<(), Status> {
    if matches!(control.kind(), ControlKind::Begin | ControlKind::Commit | ControlKind::Rollback) {
        return Err(status(Anomaly::from_code(rtdb_session::errors::TX_CONTROL_AS_SQL, "BEGIN, START TRANSACTION, COMMIT and ROLLBACK aren't available as SQL on Flight SQL: use BeginTransaction and EndTransaction")));
    }
    let options = ControlExecutionOptions { allow_failed_inspection: true };
    let result = native.execute_session_control_upload(control, arguments, memory, token, options).await;
    match result.map_err(status)? {
        ControlResult::Command { .. } => Ok(()),
        _ => Err(invalid("Statement is not supported by Flight SQL executeUpdate")),
    }
}

async fn execute_prepared_update(native: &mut Session, prepared: &PreparedSql, arguments: Option<UploadedSqlArguments>, reuse_plan: bool) -> Result<(), Status> {
    if !prepared.is_dml() { return Err(not_an_update()); }
    let write = native.state_mut().schedule_uploaded_dml(prepared, arguments, reuse_plan).map_err(status)?;
    let written = Box::pin(write).await;
    if let Some(result) = written.map_err(|error| status(native.state().of_transaction(error)))? {
        if let Some(error) = result.error() { return Err(status(error.clone())); }
    }
    Ok(())
}

fn not_an_update() -> Status { status(Anomaly::from_code(rtdb_session::errors::NOT_AN_UPDATE, "not an update")) }

fn options(native: &Session) -> StatementOptions {
    StatementOptions::with_search_path(native.state().settings().search_path().to_vec())
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::public;
    use super::*;
    use super::step::slice_count;
    use crate::ticket::Binding;
    use rtdb_session::caller::CallerOwner;
    use rtdb_session::portable::{SessionStateKey, SessionStateKeyring};
    use uuid::Uuid;

    #[test]
    fn streamed_announcement_matches_the_ticket_text_including_escapes_and_nullability() {
        use arrow_schema::{DataType, Field};
        let schema = Schema::new(vec![
            Field::new("x\"\\\né", DataType::Int64, true),
            Field::new("x\"\\\né", DataType::Int64, false),
            Field::new("ts", DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())), true),
        ]);
        let mut expected = Sha256::new();
        for field in schema.fields() {
            let ty = rtdb_columnar::from_field(field).unwrap();
            expected.update(format!("{:?}: {ty:?};", field.name()));
        }
        let expected: [u8; 32] = expected.finalize().into();
        assert_eq!(announced_digest(&schema).unwrap(), expected);
        assert_ne!(announced_digest(&schema.project(&[1, 0, 2]).unwrap()).unwrap(), expected);

        let invalid = Schema::new(vec![Field::new("bad", DataType::Utf8, false).with_metadata([
            (rtdb_storage_encoding::extension::EXTENSION_NAME_KEY, "unknown"),
        ])]);
        let field = announced_fields(&invalid).next().unwrap().unwrap_err();
        let ticket = announced_digest(&invalid).unwrap_err();
        assert_eq!((field.code(), field.message()), (ticket.code(), ticket.message()));
    }

    #[tokio::test]
    async fn an_isolated_answer_charges_its_grpc_prefix_to_the_reader() {
        use tonic::codegen::Body as _;

        let shared = MemoryBudget::new(1);
        let isolated = MemoryBudget::new(1024);
        let budget = step::answer_memory(Some(&isolated), &shared);
        let data = FlightData { data_header: Bytes::from_static(b"schema"), ..Default::default() };
        let answer = Answer::new(Box::pin(futures::stream::iter([Ok(data)])), Arc::clone(budget));
        let mut body = rtdb_grpc::flight::flight_response(Response::new(answer), 1024).into_body();
        let prefix = std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx)).await.unwrap().unwrap();
        assert!(prefix.is_data());
        assert!(isolated.used_bytes() > 0);
        assert_eq!(shared.peak_bytes(), 0);
        drop((prefix, body));
        assert_eq!(isolated.used_bytes(), 0);
    }

    #[tokio::test]
    async fn a_lost_file_starts_the_read_again_and_any_other_failure_is_told_at_once() {
        use rtdb_value::error::{Code, IncorrectKind, Kind};

        let missing = || Anomaly::from_code(public::MISSING_OBJECT.named("test/missing"), "gone");
        let attempts = std::sync::atomic::AtomicU32::new(0);
        let attempt = || attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let answer = before_an_answer(None, || async { if attempt() == 0 { Err(missing().into()) } else { Ok("whole") } }).await.unwrap();
        assert_eq!((answer, attempt()), ("whole", 2));
        let erased = before_an_answer(None, || async {
            if attempt() == 3 { Err(Anomaly::from_code(rtdb_database::read_progress::ERASED_SINCE_BASIS, "erased").into()) } else { Ok("whole") }
        }).await.unwrap();
        assert_eq!((erased, attempt()), ("whole", 5));
        let refused = before_an_answer(None, || async {
            attempt();
            Err::<(), AttemptError>(Anomaly::from_code(Code::new("test/other", Kind::Incorrect(IncorrectKind::Invalid)), "other").into())
        }).await.unwrap_err();
        assert_eq!((refused.code(), attempt()), (tonic::Code::InvalidArgument, 7));
        let ended = before_an_answer(None, || async { attempt(); Err::<(), AttemptError>(status(missing()).into()) }).await.unwrap_err();
        assert_eq!((ended.code(), attempt()), (tonic::Code::NotFound, 9), "no attempt follows an answer of the protocol");
    }

    #[test]
    fn only_a_confined_plan_is_read_in_several_slices() {
        let digest = [7; 32];
        let partitions = PartitionSlice::disjoint_slices(slice_count(false, 8), digest).unwrap();
        assert_eq!(partitions.len(), 1);
        assert_eq!(partitions[0].erase_mask_digest, digest);
        assert_eq!(partitions[0].count, 1);
        assert_eq!(slice_range(false, &partitions[0]).unwrap(), None);
        assert_eq!(slice_count(true, 8), 8);
        assert_eq!(slice_count(true, 1), 1);
        for slice in PartitionSlice::disjoint_slices(8, digest).unwrap() {
            assert_eq!(slice_range(true, &slice).unwrap(), slice.iid_range);
            assert_eq!(slice_range(false, &slice).unwrap_err().code(), invalid_ticket().code());
            assert!(slice_range(true, &PartitionSlice { iid_range: None, ..slice }).is_err());
        }
    }

    #[test]
    fn a_rejected_endpoint_releases_the_sealed_body_and_envelope() {
        let memory = MemoryBudget::new(1 << 20);
        let ring = SessionStateKeyring::new(SessionStateKey::new(1, [0x53; 32]));
        let sealed = Ticket::empty(&ring, &memory).unwrap();
        let error = ticket_endpoint(sealed, Vec::new(), 16).unwrap_err();
        assert_eq!(error.code(), tonic::Code::ResourceExhausted);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_short_router_list_moves_each_uri_only_on_its_last_visit() {
        let mut uris = ["a".to_owned(), "b".to_owned()];
        let starts = uris.each_ref().map(|uri| uri.as_ptr());
        let slices = PartitionSlice::disjoint_slices(5, [0; 32]).unwrap();
        let mut locations = Vec::new();
        for slice in slices {
            assert!(slice_locations(slice, &mut []).is_empty());
            locations.extend(slice_locations(slice, &mut uris));
        }
        assert_eq!(locations.iter().map(|location| location.uri.as_str()).collect::<Vec<_>>(), ["a", "b", "a", "b", "a"]);
        assert_eq!(locations[3].uri.as_ptr(), starts[1]);
        assert_eq!(locations[4].uri.as_ptr(), starts[0]);
        assert!(uris.iter().all(String::is_empty));
    }

    #[test]
    fn parallel_flight_endpoints_partition_identities_disjointly_and_enforce_erasure_digest() {
        let memory = MemoryBudget::new(4 << 20);
        let ring = SessionStateKeyring::new(SessionStateKey::new(1, [0x77; 32]));
        let principal_ns = [0xab; 32];
        let binding = Binding {
            keyring: &ring,
            session: "coord-1",
            owner: CallerOwner::Authenticated(Uuid::from_bytes([3; 16])),
            principal_namespace: principal_ns,
        };
        let reader_binding = Binding {
            keyring: &ring,
            session: "reader-2",
            owner: CallerOwner::Authenticated(Uuid::from_bytes([4; 16])),
            principal_namespace: principal_ns,
        };

        let cut = LogCut::new([0x10; 16], 77);
        let erase_digest = [0x33; 32];
        let scope_digest = [0x55; 32];
        let pool_uris = [
            "grpc+tls://reader-a.pool.internal:50051".to_owned(),
            "grpc+tls://reader-b.pool.internal:50051".to_owned(),
            "grpc+tls://reader-c.pool.internal:50051".to_owned(),
        ];

        let slices = PartitionSlice::disjoint_slices(3, erase_digest).unwrap();
        let run = QueryRun {
            database: "analytics".into(),
            sql: "SELECT id FROM events".into(),
            search_path: vec!["public".into()],
            basis: TicketBasis {
                current_time: Instant::new(1000, 0).unwrap(),
                timezone: "UTC".into(),
                snapshot_time: None,
                valid_at: Some(Timestamp(1_700_000_000_000_000)),
                valid_range: None,
                cut: Cut::Exact(cut),
                partition: None,
                reader_scope_digest: Some(scope_digest),
            },
            params: Some(Bytes::from_static(b"parameters")),
            columns: [0xcc; 32],
        };
        let mut uris = pool_uris.clone();
        let starts = uris.each_ref().map(|uri| uri.as_ptr());
        let tickets = run.partition_tickets(slices, &binding, &memory).unwrap();
        let mut endpoints = Vec::with_capacity(tickets.len());
        for ticket in tickets {
            let (slice, sealed) = ticket.unwrap();
            endpoints.push(ticket_endpoint(sealed, slice_locations(slice, &mut uris), 1 << 20).unwrap());
        }

        let mut ranges = Vec::new();
        for (idx, endpoint) in endpoints.iter().enumerate() {
            assert_eq!(endpoint.location[0].uri, pool_uris[idx]);
            assert_eq!(endpoint.location[0].uri.as_ptr(), starts[idx]);
            let cmd = crate::service::command(endpoint.ticket.as_ref().unwrap().ticket.clone()).unwrap();
            let arrow_flight::sql::Command::TicketStatementQuery(stmt_ticket) = cmd else {
                panic!("expected TicketStatementQuery");
            };
            let Ok(Ticket::PartitionRun(decoded)) = Ticket::decode(&stmt_ticket.statement_handle, &reader_binding) else {
                panic!("expected PartitionRun");
            };
            let slice = decoded.basis.partition.unwrap();
            assert_eq!(slice.index, idx as u32);
            assert_eq!(slice.count, 3);
            assert_eq!(decoded.basis.exact_cut(), Some(cut));
            assert_eq!(decoded.basis.valid_at, Some(Timestamp(1_700_000_000_000_000)));
            assert_eq!(decoded.basis.reader_scope_digest, Some(scope_digest));
            assert_eq!(decoded.params.as_deref(), Some(b"parameters".as_slice()));
            assert_eq!(decoded.columns, [0xcc; 32]);
            assert_eq!(decoded.sql, "SELECT id FROM events");

            // Matching erasure digest passes; mutated erasure digest refuses ERASED_SINCE_BASIS.
            rtdb_adapter_feeds::read_capture::require_erasure_digest(Some(erase_digest), slice.erase_mask_digest).unwrap();
            let stale = rtdb_adapter_feeds::read_capture::require_erasure_digest(Some([0x99; 32]), slice.erase_mask_digest).unwrap_err();
            assert_eq!(stale.code.name, "rtdb/erased-since-basis");
            ranges.push(slice_range(true, &slice).unwrap().unwrap());
        }
        assert_eq!(ranges, IidRange::partition_uniform(3).unwrap());
        drop(endpoints);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn flight_statement_time_enforces_lower_higher_and_disabled_session_statement_timeout() {
        use std::time::Duration;
        use rtdb_session::settings::SessionSettings;

        let clock = rtdb_effects::system::monotonic();
        let default = SessionSettings::new("rtdb", "UTC", Some(Duration::from_secs(2))).unwrap();

        // Lower per-session timeout (500ms < 2s node default) cuts off work at 500ms with STATEMENT_TIMEOUT.
        let lower = default.clone().set("statement_timeout", Some("500ms"), &default).unwrap();
        let work = CancellationToken::new();
        let started = clock.now();
        let time = StatementTime::start(lower.statement_timeout(), started, Arc::clone(&clock), work.clone());
        let err = time.run_retold_with(retold_status, async {
            work.cancelled().await;
            Err::<(), Status>(status(Anomaly::from_code(rtdb_session::errors::CONNECTION_CANCELLED, "cancelled")))
        }).await.unwrap_err();
        assert_eq!(clock.now().saturating_duration_since(started), Duration::from_millis(500));
        assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
        assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&err).unwrap().code, rtdb_session::errors::STATEMENT_TIMEOUT);

        // Higher per-session timeout (5s > 2s node default) lets a 3s statement complete without router cut-off.
        let higher = default.clone().set("statement_timeout", Some("5s"), &default).unwrap();
        let work = CancellationToken::new();
        let time = StatementTime::start(higher.statement_timeout(), clock.now(), Arc::clone(&clock), work.clone());
        let ok = time.run_retold_with(retold_status, async {
            clock.sleep_until(clock.now().saturating_add(Duration::from_secs(3))).await;
            Ok::<_, Status>(42)
        }).await.unwrap();
        assert_eq!(ok, 42);

        // Disabled per-session timeout (0) lets long work run past the node default without timing out.
        let disabled = default.clone().set("statement_timeout", Some("0"), &default).unwrap();
        assert_eq!(disabled.statement_timeout(), None);
        let work = CancellationToken::new();
        let time = StatementTime::start(disabled.statement_timeout(), clock.now(), Arc::clone(&clock), work.clone());
        let ok = time.run_retold_with(retold_status, async {
            clock.sleep_until(clock.now().saturating_add(Duration::from_secs(10))).await;
            Ok::<_, Status>(99)
        }).await.unwrap();
        assert_eq!(ok, 99);

        // Unsettled write errors survive timeout retelling unchanged.
        let unsettled = status(Anomaly::from_code(rtdb_session::errors::CONNECTION_CANCELLED, "cancelled").with_prior_use_unknown());
        let kept = retold_status(unsettled);
        assert!(rtdb_wire::grpc::decode_status_anomaly(&kept).unwrap().prior_use_unknown());
    }

}
