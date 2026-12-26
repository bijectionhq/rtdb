use rtdb_auth::AnswerRelease;
use rtdb_session::{AnalyticalStatementSettings, IidRange, PartitionSliceSpec, StatementOptions};
use std::collections::BTreeSet;
use std::sync::Arc;
use arrow_flight::{self as flight, FlightData};
use arrow_schema::Schema;
use bytes::Bytes;
use futures::TryStreamExt as _;
use rtdb_budget::memory::MemoryBudget;
use rtdb_session::{connection::{ControlExecutionOptions, ControlKind, ControlResult, SessionControl}, session::Session, PreparedSql};
use rtdb_session::{HeldWatch, ResultCursor, StatementAdmission, StatementRead};
use rtdb_session::UploadedSqlArguments;
use rtdb_session::restart::{ReadRestarts, Snapshot, judged_loss};
use rtdb_columnar::FundedBatch;
use rtdb_value::{coord::{Cut as LogCut, DatabaseId}, error::Anomaly, instant_text::Instant, logical::LogicalType, time::Interval, timestamp::Timestamp};
use sha2::{Digest, Sha256};
use tokio_util::sync::{CancellationToken, DropGuard};
use tonic::{Response, Status};
use rtdb_grpc::status::{cancelled, invalid, page_status};
use rtdb_wire::grpc::anomaly as status;
use rtdb_grpc::arrow as wire;
use crate::{service::{Call, Output, Service, query_ticket}, state::{ConnectionResource, placement_changed}, ticket::{Cut, FlightReadHints, Inspection, PartitionSlice, QueryRun, Ticket, TicketBasis, TransactionQuery, invalid_ticket}};
#[path = "execute_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod execute_step;
use execute_step as step;

pub(crate) struct Shape { pub schema: Option<wire::OwnedSchema>, pub parameters: usize, pub plan: Option<PreparedSql> }

enum RedemptionAuth {
    Catalog(Arc<ConnectionResource>),
    Stateless {
        database: String,
        database_id: DatabaseId,
        member_scope: Option<BTreeSet<Vec<u8>>>,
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
}

/// The names and types of an answer's columns, nullability included, as its schema message tells them.
fn announced_digest(schema: &Schema) -> Result<[u8; 32], Status> {
    let mut digest = Sha256::new();
    for field in schema.fields() {
        let ty = rtdb_columnar::from_field(field).map_err(status)?;
        digest.update(format!("{:?}: {ty:?};", field.name()));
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

/// An answer that is ready to be sent. No restart comes after the client has its schema.
struct FirstBatch { cursor: ResultCursor, read: Redemption, schema: wire::OwnedSchema, first: Option<FundedBatch> }

impl Redemption {
    /// `error` of the answer as its client is told it.
    fn told(&self, error: Anomaly) -> Status {
        status(match &self.auth {
            RedemptionAuth::Catalog(connection) => connection.watch().of_transaction(error),
            RedemptionAuth::Stateless { .. } => error,
        })
    }

    /// Re-admits the retained statement for the caller, into the release of one page of its answer.
    async fn admit(&self, service: &Service, call: &Call) -> Result<AnswerRelease, Status> {
        self.context.check_cancelled().map_err(status)?;
        self.check_erasure()?;
        match &self.auth {
            RedemptionAuth::Catalog(_) => service.0.node.admit_retained_statement(
                &self.context, call.session.caller.principal.as_ref(), &call.cancellation,
            ).await.map_err(status),
            RedemptionAuth::Stateless { database, database_id, member_scope, expected_scope_digest } =>
                Self::admit_placed(service, call, database, database_id, member_scope, expected_scope_digest).await,
        }
    }

    async fn admit_placed(
        service: &Service, call: &Call, database: &str, database_id: &DatabaseId,
        member_scope: &Option<BTreeSet<Vec<u8>>>, expected_scope_digest: &Option<[u8; 32]>,
    ) -> Result<AnswerRelease, Status> {
        let port = service.0.node.stateless_analytical().ok_or_else(placement_changed)?;
        let grant = port
            .admit_database(database, &call.session.caller.principal, &call.cancellation)
            .await
            .map_err(status)?;
        if grant.database_id != *database_id {
            return Err(placement_changed());
        }
        let effective_scope = match member_scope {
            Some(requested) => grant.reader_scope.narrow_to_read_labels(requested).map_err(status)?,
            None => grant.reader_scope,
        };
        if !step::scope_allowed(expected_scope_digest.map(|expected| effective_scope.read_fingerprint() == expected))
        {
            return Err(Status::permission_denied(
                "Caller reader scope does not match the query ticket",
            ));
        }
        Ok(grant.release)
    }

    /// Re-checks the pinned erasure mask digest on parallel partition streams before releasing any batch.
    fn check_erasure(&self) -> Result<(), Status> {
        if let Some((database, slice)) = &self.partition {
            self.context
                .require_erasure_digest(database, slice.erase_mask_digest)
                .map_err(status)?;
        }
        Ok(())
    }
}

/// Runs `read` again, on the newest root, while a file it needs has gone. The caller has none of the answer yet.
/// `watch` tells whether the session of the read keeps a snapshot, and no attempt starts again on that one.
async fn on_newest_root<T, Attempt>(watch: Option<&HeldWatch>, mut read: impl FnMut() -> Attempt) -> Result<T, Status>
where
    Attempt: std::future::Future<Output = Result<T, Status>>,
{
    let mut restarts = ReadRestarts::default();
    loop {
        match read().await {
            Err(failed) => retry_read(&mut restarts, watch, failed)?,
            answered => return answered,
        }
    }
}

fn retry_read(restarts: &mut ReadRestarts, watch: Option<&HeldWatch>, failed: Status) -> Result<(), Status> {
    let Some(lost) = rtdb_wire::grpc::decode_status_anomaly(&failed) else { return Err(failed); };
    let snapshot = watch.map_or(Snapshot::Renewed, HeldWatch::snapshot);
    restarts.retry(lost, snapshot).map_err(|error| status(match watch {
        Some(watch) => watch.of_transaction(error),
        None => error,
    }))?;
    Ok(())
}

async fn open_query(prepared: &PreparedSql, context: StatementAdmission, params: Option<&wire::BoundParameters>, memory: &Arc<MemoryBudget>) -> Result<ResultCursor, Status> {
    let params = match params {
        Some(params) => Some((params.funded_batch(), params.query_types(memory).await?)),
        None => None,
    };
    context.execute_uploaded_query(prepared, params, memory).await.map_err(status)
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
    if let (Some(cut), Some(expected_id)) = (exact_cut, expected)
        && cut.database_id() != expected_id.0
    {
        return Err(status(Anomaly::from_code(
            crate::errors::INVALID_CUT_HEADER,
            "x-rtdb-cut database id does not match the session database",
        )));
    }
    Ok(())
}

type CapturedRead = (PreparedSql, rtdb_session::session::QueryBasis<rtdb_session::QueryCapture<rtdb_session::node_runtime::Database>>, StatementRead);
type Endpoints = (wire::OwnedSchema, Vec<flight::FlightEndpoint>);

impl Service {
    pub async fn prepare_shape(&self, connection: Arc<ConnectionResource>, source: &str, hints: &FlightReadHints) -> Result<Shape, Status> {
        let connection = &connection;
        on_newest_root(Some(connection.watch()), || Box::pin(async move { self.prepare_shape_once(connection, source, hints).await })).await
    }

    async fn prepare_shape_once(&self, connection: &Arc<ConnectionResource>, source: &str, hints: &FlightReadHints) -> Result<Shape, Status> {
        let mut native = connection.borrow().await?;
        let token = native.state().cancellation().child_token(); let _cancel = token.clone().drop_guard();
        let options = options(&native);
        if let Some(control) = options.parse_control(source, self.memory()).map_err(status)? {
            hints.reject_for_control()?;
            if matches!(control.statement().kind(), ControlKind::Begin | ControlKind::Commit | ControlKind::Rollback) {
                return Err(status(Anomaly::from_code(crate::errors::TX_CONTROL_AS_SQL, "BEGIN, START TRANSACTION, COMMIT and ROLLBACK aren't available as SQL here: use the transaction API (ADBC's autocommit, commit and rollback; Flight SQL's BeginTransaction and EndTransaction; Xtdb.Connection's begin, commitSync, commitAsync and rollbackTx), and SET TRANSACTION for a transaction's characteristics")));
            }
            native.state().revalidate().await.map_err(status)?;
            return Ok(Shape { schema: control.statement().schema().map_err(status)?.as_ref().map(|schema| wire::OwnedSchema::of_fields(schema.fields().iter().map(|field| (field.name.as_str(), &field.data_type)), self.memory())).transpose()?, parameters: 0, plan: None });
        }
        let context = native
            .prepare_statement_read(None, &token)
            .await
            .map_err(status)?
            .with_narrowed_reader_scope(hints.member_scope.as_ref())
            .map_err(status)?;
        let prepared = context.binding().prepare(options, source, native.shared_plans())
            .map_err(status)?;
        if prepared.is_dml() {
            hints.reject_for_dml()?;
        }
        let schema = if prepared.is_dml() { None } else {
            Some(self.parameterized_schema(&prepared, context.binding(), prepared.parameter_types())?)
        };
        Ok(Shape { schema, parameters: prepared.parameter_count(), plan: Some(prepared) })
    }
    fn parameterized_schema(
        &self, prepared: &PreparedSql, binding: rtdb_session::StatementBinding<'_>, types: &[LogicalType],
    ) -> Result<wire::OwnedSchema, Status> {
        self.announced_columns(prepared, binding, types).map(|(schema, _)| schema)
    }

    /// The schema of the answer, and the digest of its columns that every ticket of the query carries.
    fn announced_columns(
        &self, prepared: &PreparedSql, binding: rtdb_session::StatementBinding<'_>, types: &[LogicalType],
    ) -> Result<(wire::OwnedSchema, [u8; 32]), Status> {
        let result = binding.result_schema(prepared, types).map_err(status)?;
        let columns = result.schema().fields().iter().map(|field| (field.name.as_str(), &field.data_type));
        let schema = wire::OwnedSchema::of_fields(columns, self.memory())?;
        let digest = announced_digest(&schema)?;
        Ok((schema, digest))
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
        on_newest_root(None, || Box::pin(async move { self.prepare_stateless_shape_once(call, source, hints).await })).await
    }

    async fn prepare_stateless_shape_once(&self, call: &Call, source: &str, hints: &FlightReadHints) -> Result<Shape, Status> {
        let options = StatementOptions::with_search_path(vec!["public".into()]);
        if let Some(control) = options.parse_control(source, self.memory()).map_err(status)? {
            hints.reject_for_control()?;
            if matches!(control.statement().kind(), ControlKind::Begin | ControlKind::Commit | ControlKind::Rollback) {
                return Err(status(Anomaly::from_code(crate::errors::TX_CONTROL_AS_SQL, "BEGIN, START TRANSACTION, COMMIT and ROLLBACK aren't available as SQL here: use the transaction API (ADBC's autocommit, commit and rollback; Flight SQL's BeginTransaction and EndTransaction; Xtdb.Connection's begin, commitSync, commitAsync and rollbackTx), and SET TRANSACTION for a transaction's characteristics")));
            }
            if control.statement().schema().map_err(status)?.is_none() {
                self.require_writable()?;
            }
            return Ok(Shape {
                schema: control.statement().schema().map_err(status)?.as_ref().map(|schema| wire::OwnedSchema::of_fields(schema.fields().iter().map(|field| (field.name.as_str(), &field.data_type)), self.memory())).transpose()?,
                parameters: 0,
                plan: None,
            });
        }
        let admission = self
            .admit_stateless_read(
                call,
                &call.database,
                hints.exact_cut,
                self.0.node.query_instant(),
                self.0.node.default_timezone().to_owned(),
                options.search_path().to_vec(),
                None,
                hints.valid_at,
                hints.valid_range,
                hints.member_scope.as_ref(),
                &call.cancellation,
            )
            .await?
            .0;
        let prepared = admission.binding().prepare(options, source, Some(self.0.node.shared_plans())).map_err(status)?;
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
        member_scope: Option<&BTreeSet<Vec<u8>>>,
        cancellation: &CancellationToken,
    ) -> Result<(StatementAdmission, rtdb_session::OpenedStatelessRead), Status> {
        validate_read_cut(exact_cut, call.session.stateless_database_id())?;
        let port = self.0.node.stateless_analytical().ok_or_else(placement_changed)?;
        let mut opened = port
            .open_read(database, &call.session.caller.principal, exact_cut, member_scope, cancellation)
            .await
            .map_err(status)?;
        if !step::database_matches(call.session.stateless_database_id().map(|id| u128::from_be_bytes(id.0)),
            u128::from_be_bytes(opened.grant.database_id.0))
        {
            return Err(placement_changed());
        }
        // Defense in depth: guarantee the opened storage reader's IFC scope is strictly narrowed
        // even if a custom StatelessAnalyticalPort did not pre-narrow before open_at_cut.
        if let Some(requested) = member_scope {
            opened.reader = opened.reader.with_narrowed_reader_scope(requested).map_err(status)?;
            opened.grant.reader_scope = opened.reader.reader_scope().clone();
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
            .await
            .map_err(status)?
            .under_trace_parent(call.trace_parent);
        Ok((admission, opened))
    }
    pub async fn execute_update(&self, connection: &Arc<ConnectionResource>, source: &str, arguments: Option<UploadedSqlArguments>) -> Result<(), Status> {
        self.require_writable()?;
        let mut native = connection.borrow().await?;
        self.execute_update_in(&mut native, source, arguments).await
    }

    pub(crate) async fn execute_prepared_upload(
        &self, connection: &Arc<ConnectionResource>, source: &str, plan: Option<&PreparedSql>, arguments: Option<UploadedSqlArguments>,
    ) -> Result<(), Status> {
        self.require_writable()?;
        let Some(plan) = plan.filter(|plan| plan.is_dml()) else {
            return Box::pin(self.execute_update(connection, source, arguments)).await;
        };
        let mut native = connection.borrow().await?;
        let token = native.state().cancellation().child_token();
        let _cancel = token.clone().drop_guard();
        native.prepare_statement_read(None, &token).await.map_err(status)?.binding().check_cancelled().map_err(status)?;
        execute_prepared_update(&mut native, plan, arguments, true).await
    }
    async fn execute_update_in(&self, native: &mut Session, source: &str, arguments: Option<UploadedSqlArguments>) -> Result<(), Status> {
        self.require_writable()?;
        let token = native.state().cancellation().child_token(); let _cancel = token.clone().drop_guard();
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
        let ticket = query_ticket(Ticket::empty(self.0.auth.keyring.keyring(), self.memory())?, self.memory())?;
        Ok((wire::OwnedSchema::empty(self.memory())?, vec![flight::FlightEndpoint { ticket: Some(flight::Ticket { ticket }), ..Default::default() }]))
    }

    fn encode_endpoint(&self, call: &Call, ticket: Ticket, location: Vec<flight::Location>) -> Result<flight::FlightEndpoint, Status> {
        let fields = self.memory().reserve(ticket.fields_bound()?).map_err(status)?;
        let encoded = ticket.encode(&self.ticket_binding(call), self.memory())?;
        drop(ticket);
        drop(fields);
        let ticket = query_ticket(encoded, self.memory())?;
        // DoGet sends the handle inside `flight::Ticket`, whose field tag and length add at most 16 bytes.
        if !step::ticket_fits(wire::add(ticket.len(), 16)?, self.request_bytes()) {
            return Err(Status::resource_exhausted("The query ticket exceeds the largest request this server decodes"));
        }
        Ok(flight::FlightEndpoint { ticket: Some(flight::Ticket { ticket }), location, ..Default::default() })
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
        member_scope: Option<BTreeSet<Vec<u8>>>,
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
        // An explicit cut must retain the erasure and principal bindings
        // even on a single reader, including schema-only results.
        if step::partition_answer(requested.is_some(), slice_count, resume_token.is_some()) {
            let slices = PartitionSlice::disjoint_slices(slice_count, erase_mask_digest)?;
            let slice_uris = self.assign_slice_uris(DatabaseId(exact_cut.database_id()), slice_count);
            let mut endpoints = Vec::with_capacity(slices.len());
            for slice in slices {
                let location = slice_uris.get(step::location_slot(slice.index as usize, slice_uris.len()))
                    .map(|uri| flight::Location { uri: uri.clone() })
                    .into_iter()
                    .collect();
                let run = QueryRun {
                    database: database.clone(), sql: sql.clone(), search_path: search_path.clone(),
                    basis: TicketBasis {
                        current_time, timezone: timezone.clone(), snapshot_time, valid_at, valid_range,
                        cut: Cut::Exact(exact_cut), partition: Some(slice), member_scope: member_scope.clone(),
                        reader_scope_digest: Some(reader_scope_digest),
                    },
                    params: params.clone(), columns,
                };
                endpoints.push(self.encode_endpoint(call, Ticket::PartitionRun(run), location)?);
            }
            return Ok((schema, endpoints));
        }

        let cut = match resume_token { Some(token) => Cut::Snapshot(token), None => Cut::Exact(exact_cut) };
        let committed_scope_digest = member_scope.as_ref().map(|_| reader_scope_digest);
        let basis = TicketBasis {
            current_time, timezone, snapshot_time, valid_at, valid_range, cut, partition: None,
            member_scope, reader_scope_digest: committed_scope_digest,
        };
        let ticket = Ticket::Run(QueryRun { database, sql, search_path, basis, params, columns });
        Ok((schema, vec![self.encode_endpoint(call, ticket, Vec::new())?]))
    }

    pub async fn stateless_query_endpoints(
        &self,
        call: &Call,
        source: &str,
        previous: Option<&PreparedSql>,
        params: Option<Arc<wire::BoundParameters>>,
        hints: &FlightReadHints,
    ) -> Result<(wire::OwnedSchema, Vec<flight::FlightEndpoint>), Status> {
        let params = &params;
        on_newest_root(None, || Box::pin(async move { self.stateless_query_endpoints_once(call, source, previous, params.clone(), hints).await })).await
    }

    async fn stateless_query_endpoints_once(
        &self,
        call: &Call,
        source: &str,
        previous: Option<&PreparedSql>,
        params: Option<Arc<wire::BoundParameters>>,
        hints: &FlightReadHints,
    ) -> Result<(wire::OwnedSchema, Vec<flight::FlightEndpoint>), Status> {
        let token = call.cancellation.child_token();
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
                hints.member_scope.as_ref(),
                &token,
            )
            .await?;
        let prepared = self.stateless_plan(previous, &options, source, admission.binding(), hints)?;
        let schema = self.endpoint_columns(&prepared, admission.binding(), params.as_deref()).await?;
        let exact_cut = admission.visible_cut(&database).map_err(status)?.ok_or_else(invalid_ticket)?;
        let erase_mask_digest = opened.reader.erase_mask_digest();
        let reader_scope_digest = opened.reader.reader_scope_digest();
        let read = admission.open_read().map_err(status)?;
        read.check_reading().await.map_err(status)?;
        let params = self.endpoint_parameters(params)?;
        self.emit_read_endpoints(
            call,
            database,
            source.to_owned(),
            options.into_search_path(),
            current_time,
            timezone,
            None,
            hints.valid_at,
            hints.valid_range,
            hints.member_scope.clone(),
            None,
            hints.exact_cut,
            &prepared,
            exact_cut,
            erase_mask_digest,
            reader_scope_digest,
            params,
            schema,
        )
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
    ) -> Result<PreparedSql, Status> {
        let prepared = prepare_read(previous, options, source, binding, Some(self.0.node.shared_plans())).map_err(status)?;
        if prepared.is_dml() {
            hints.reject_for_dml()?;
            self.require_writable()?;
            return Err(status(Anomaly::from_code(
                rtdb_session::errors::READ_ONLY_TX,
                "Stateless analytical reader holds no writer tenure and refuses write statements",
            )));
        }
        Ok(prepared)
    }

    async fn endpoint_columns(
        &self, prepared: &PreparedSql, binding: rtdb_session::StatementBinding<'_>, params: Option<&wire::BoundParameters>,
    ) -> Result<(wire::OwnedSchema, [u8; 32]), Status> {
        let types = match params {
            Some(params) => params.query_types(self.memory()).await?,
            None => prepared.parameter_types(),
        };
        self.announced_columns(prepared, binding, types)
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
        Ok((schema, vec![self.encode_endpoint(call, ticket, Vec::new())?]))
    }

    async fn plan_at_cut(
        native: &mut Session, requested_cut: LogCut, hints: &FlightReadHints, token: &CancellationToken,
        previous: Option<&PreparedSql>, options: &StatementOptions, source: &str,
    ) -> Result<CapturedRead, Status> {
        validate_read_cut(Some(requested_cut), Some(DatabaseId(native.database_id().map_err(status)?)))?;
        let mut restarts = ReadRestarts::default();
        let (prepared, basis, context) = loop {
            let planned = async {
                let (basis, context) = Box::pin(native.capture_statement_read_at(
                    Some(requested_cut), hints.valid_at, hints.valid_range, hints.member_scope.as_ref(), token,
                )).await?;
                let prepared = prepare_read(previous, options, source, context.binding(), native.shared_plans())?;
                Ok::<_, Anomaly>((prepared, basis, context))
            }.await;
            match planned {
                Err(error) => restarts.retry(error, native.state().snapshot()).map_err(|error| status(native.state().of_transaction(error)))?,
                Ok(planned) => break planned,
            }
        };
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
        let mut restarts = ReadRestarts::default();
        let prepared = loop {
            let planned = async {
                let context = native.prepare_statement_read(None, token).await?
                    .with_narrowed_reader_scope(hints.member_scope.as_ref())?;
                prepare_read(previous, options, source, context.binding(), native.shared_plans())
            }.await;
            match planned {
                Err(error) => restarts.retry(error, native.state().snapshot()).map_err(|error| status(native.state().of_transaction(error)))?,
                Ok(prepared) => break prepared,
            }
        };
        Ok(prepared)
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
        let token = native.state().cancellation().child_token(); let _cancel = token.clone().drop_guard();
        let options = options(&native);
        let database = native.state().database().to_owned();
        if let Some(control) = options.parse_control(source, self.memory()).map_err(status)? {
            hints.reject_for_control()?;
            return self.control_endpoints(call, &mut native, control, params.as_deref(), &token,
                database, transaction, source, options).await;
        }

        let (prepared, basis, context) = if let Some(requested_cut) = hints.exact_cut {
            Self::plan_at_cut(&mut native, requested_cut, hints, &token, previous, &options, source).await?
        } else {
            let prepared = Self::plan_current(&mut native, hints, &token, previous, &options, source).await?;
            if prepared.is_dml() {
                hints.reject_for_dml()?;
                self.require_writable()?;
                let arguments = params.as_ref().map(|params| params.admit_arguments(self.memory(), UploadedSqlArguments::from_arrow, UploadedSqlArguments::types)).transpose()?;
                native.prepare_statement_read(None, &token).await.map_err(status)?;
                execute_prepared_update(&mut native, &prepared, arguments, previous.is_some()).await?;
                return self.empty_update_endpoints();
            }
            let (basis, context) = Box::pin(native.capture_statement_read_at(
                None, hints.valid_at, hints.valid_range, hints.member_scope.as_ref(), &token,
            )).await.map_err(status)?;
            (prepared, basis, context)
        };
        let schema = self.endpoint_columns(&prepared, context.binding(), params.as_deref()).await?;
        drop(native);
        context.check_reading().await.map_err(status)?;
        let params = self.endpoint_parameters(params)?;
        self.captured_endpoints(call, database, transaction, source, options, hints, (prepared, basis, context), params, schema)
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
                member_scope: hints.member_scope.clone(),
            });
            return Ok((schema.0, vec![self.encode_endpoint(call, ticket, Vec::new())?]));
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
            hints.member_scope.clone(),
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

    async fn redeem_stateless(&self, call: &Call, run: &QueryRun, partition: Option<PartitionSlice>) -> Result<(ResultCursor, Redemption), Status> {
        let exact_cut = stateless_ticket_cut(call, run, partition.is_some())?;
        let token = call.cancellation.child_token();
        let cancel = token.clone().drop_guard();
        let options = StatementOptions::with_search_path(run.search_path.clone());
        if options.parse_control(&run.sql, self.memory()).map_err(status)?.is_some() {
            return Err(invalid_ticket());
        }
        let (admission, opened) = self
            .admit_stateless_read(
                call,
                &run.database,
                exact_cut,
                run.basis.current_time,
                run.basis.timezone.clone(),
                run.search_path.clone(),
                run.basis.snapshot_time,
                run.basis.valid_at,
                run.basis.valid_range,
                run.basis.member_scope.as_ref(),
                &token,
            )
            .await?;
        validate_stateless_reader(&opened, run, partition)?;
        let prepared = admission
            .binding()
            .prepare(options, &run.sql, Some(self.0.node.shared_plans()))
            .map_err(status)?;
        if prepared.is_dml() {
            return Err(invalid_ticket());
        }
        let (admission, partition_meta) = confine_read(admission, &prepared, run, partition)?;
        let isolated = Arc::clone(opened.reader.memory());
        let params = run
            .params
            .as_ref()
            .map(|bytes| wire::BoundParameters::new(wire::parameter_batch(bytes, &isolated)?, &isolated))
            .transpose()?;
        let cursor = Box::pin(open_query(&prepared, admission, params.as_deref(), &isolated)).await?;
        let context = cursor.statement_read();
        if let Some((database, slice)) = &partition_meta {
            context.require_erasure_digest(database, slice.erase_mask_digest).map_err(status)?;
        }
        Ok((cursor, Redemption {
            auth: RedemptionAuth::Stateless {
                database: run.database.clone(),
                database_id: opened.grant.database_id,
                member_scope: run.basis.member_scope.clone(),
                expected_scope_digest: run.basis.reader_scope_digest,
            },
            _cancel: cancel,
            context,
            partition: partition_meta,
            analytical_memory: Some(isolated),
            _view: Some(opened.view),
        }))
    }

    fn route_stateless(&self, call: &Call, run: &QueryRun) -> bool {
        if call.session.is_stateless_placement() { return true; }
        let analytical = self.is_stateless_analytical();
        let absent = analytical && self.0.node.catalog().database(&run.database).is_err();
        step::stateless_fallback(analytical, absent, absent && self.0.node.stateless_analytical().is_some())
    }

    async fn ticket_connection<'t>(&self, call: &Call, ticket: &'t Ticket) -> Result<(&'t str, &'t [String], Arc<ConnectionResource>), Status> {
        let (sql, path, connection) = match ticket {
            Ticket::Empty => return Err(invalid_ticket()),
            Ticket::Run(run) | Ticket::PartitionRun(run) => (&run.sql, &run.search_path, self.connection(call, &run.database).await?),
            Ticket::Inspect(inspection) => (&inspection.sql, &inspection.search_path, match &inspection.transaction {
                Some(handle) => Arc::clone(&self.transaction(call, handle)?.connection),
                None => self.connection(call, &inspection.database).await?,
            }),
            Ticket::Transaction(query) => (&query.sql, &query.search_path, Arc::clone(&self.transaction(call, &query.transaction)?.connection)),
        };
        Ok((sql, path, connection))
    }

    async fn redeem(&self, call: &Call, ticket: &Ticket) -> Result<Option<(ResultCursor, Redemption)>, Status> {
        match ticket {
            Ticket::Empty => return Ok(None),
            Ticket::PartitionRun(run)
                if self.route_stateless(call, run) => {
                let slice = run.basis.partition.ok_or_else(invalid_ticket)?;
                return self.redeem_stateless(call, run, Some(slice)).await.map(Some);
            }
            Ticket::Run(run)
                if self.route_stateless(call, run) => {
                return self.redeem_stateless(call, run, None).await.map(Some);
            }
            _ => {}
        }
        let (sql, search_path, connection) = self.ticket_connection(call, ticket).await?;
        self.redeem_catalog(call, ticket, sql, search_path, connection).await.map(Some)
    }

    async fn redeem_catalog(
        &self, call: &Call, ticket: &Ticket, sql: &str, search_path: &[String], connection: Arc<ConnectionResource>,
    ) -> Result<(ResultCursor, Redemption), Status> {
        let mut native = connection.borrow().await?;
        let token = native.state().cancellation().child_token();
        let cancel = token.clone().drop_guard();
        let options = StatementOptions::with_search_path(search_path.to_vec());
        let control = options.parse_control(sql, self.memory()).map_err(status)?;
        let mut partition = None;
        let mut analytical_memory = None;
        let statement = control.as_ref().map(rtdb_session::AdmittedSqlControl::statement);
        let cursor = match (ticket, statement) {
            (_, Some(statement)) if inline_show(ticket, statement) => {
                let cursor = execute_inspection(&mut native, statement, &token).await?;
                drop(native);
                cursor
            }
            (Ticket::Transaction(query), None) => {
                self.transaction(call, &query.transaction)?;
                self.transaction_cursor(native, query, options, call, &token).await?
            }
            (Ticket::PartitionRun(run), None) => {
                let (cursor, slice, isolated) = self.partition_cursor(native, run, options, call, &token).await?;
                partition = Some((run.database.clone(), slice.into_spec()));
                analytical_memory = Some(isolated);
                cursor
            }
            (Ticket::Run(run), statement) => self.run_cursor(native, run, statement, options, call, &token).await?,
            _ => return Err(invalid_ticket()),
        };
        let context = cursor.statement_read();
        let read = Redemption {
            auth: RedemptionAuth::Catalog(connection), _cancel: cancel, context,
            partition, analytical_memory, _view: None,
        };
        Ok((cursor, read))
    }

    async fn transaction_cursor(
        &self, mut native: tokio::sync::MappedMutexGuard<'_, Session>, query: &TransactionQuery,
        options: StatementOptions, call: &Call, token: &CancellationToken,
    ) -> Result<ResultCursor, Status> {
        let context = Box::pin(native.admit_statement_read(token)).await.map_err(status)?
            .with_search_path(&query.search_path)
            .with_default_valid_time(query.valid_at).map_err(status)?
            .with_narrowed_reader_scope(query.member_scope.as_ref()).map_err(status)?
            .under_trace_parent(call.trace_parent);
        let plans = native.shared_plans().cloned();
        drop(native);
        let prepared = context.binding().prepare(options, &query.sql, plans.as_ref()).map_err(status)?;
        if prepared.is_dml() { return Err(invalid_ticket()); }
        let params = query.params.as_ref()
            .map(|bytes| wire::BoundParameters::new(wire::parameter_batch(bytes, self.memory())?, self.memory())).transpose()?;
        Box::pin(open_query(&prepared, context, params.as_deref(), self.memory())).await
    }

    async fn partition_cursor(
        &self, mut native: tokio::sync::MappedMutexGuard<'_, Session>, run: &QueryRun,
        options: StatementOptions, call: &Call, token: &CancellationToken,
    ) -> Result<(ResultCursor, PartitionSlice, Arc<MemoryBudget>), Status> {
        let slice = run.basis.partition.ok_or_else(invalid_ticket)?;
        slice.validate()?;
        let exact_cut = run.basis.exact_cut().ok_or_else(invalid_ticket)?;
        let databases = self.0.node.catalog().database_names();
        let context = Box::pin(native.readmission_for_statement(
            &run.basis.query_basis(databases, run.search_path.clone()), Some(exact_cut), token,
        )).await.map_err(status)?
            .with_default_valid_time(run.basis.valid_at).map_err(status)?
            .with_default_valid_time_range(run.basis.valid_range).map_err(status)?
            .with_narrowed_reader_scope(run.basis.member_scope.as_ref()).map_err(status)?
            .under_trace_parent(call.trace_parent);
        let plans = native.shared_plans().cloned();
        drop(native);
        partition_scope(run, context.reader_scope_fingerprint())?;
        // Enforce live erasure mask digest before opening or scanning any data.
        context.require_erasure_digest(&run.database, slice.erase_mask_digest).map_err(status)?;
        let prepared = context.binding().prepare(options, &run.sql, plans.as_ref()).map_err(status)?;
        if prepared.is_dml() { return Err(invalid_ticket()); }
        let range = slice_range(prepared.supports_iid_scan_confinement(), &slice)?;
        let context = context.with_scan_iid_range(range).map_err(status)?;
        let isolated = self.analytical_memory();
        let params = run.params.as_ref()
            .map(|bytes| wire::BoundParameters::new(wire::parameter_batch(bytes, &isolated)?, &isolated)).transpose()?;
        let cursor = Box::pin(open_query(&prepared, context, params.as_deref(), &isolated)).await?;
        let read_ctx = cursor.statement_read();
        partition_scope(run, read_ctx.reader_scope_fingerprint())?;
        read_ctx.require_erasure_digest(&run.database, slice.erase_mask_digest).map_err(status)?;
        Ok((cursor, slice, isolated))
    }

    async fn run_cursor(
        &self, mut native: tokio::sync::MappedMutexGuard<'_, Session>, run: &QueryRun,
        statement: Option<SessionControl<'_>>, options: StatementOptions, call: &Call, token: &CancellationToken,
    ) -> Result<ResultCursor, Status> {
        let source = run_source(run, statement)?;
        let databases = self.0.node.catalog().database_names();
        let context = Box::pin(native.readmission_for_statement(
            &run.basis.query_basis(databases, run.search_path.clone()), run.basis.exact_cut(), token,
        )).await.map_err(status)?
            .with_default_valid_time(run.basis.valid_at).map_err(status)?
            .with_default_valid_time_range(run.basis.valid_range).map_err(status)?
            .with_narrowed_reader_scope(run.basis.member_scope.as_ref()).map_err(status)?
            .under_trace_parent(call.trace_parent);
        let plans = native.shared_plans().cloned();
        drop(native);
        if !step::scope_allowed(run.basis.reader_scope_digest.map(|expected| context.reader_scope_fingerprint() == expected)) {
            return Err(Status::permission_denied("Caller reader scope does not match the query ticket"));
        }
        if let Some(source) = source {
            let prepared = context.binding().prepare(options, source, plans.as_ref()).map_err(status)?;
            if prepared.is_dml() { return Err(invalid_ticket()); }
            let params = run.params.as_ref()
                .map(|bytes| wire::BoundParameters::new(wire::parameter_batch(bytes, self.memory())?, self.memory())).transpose()?;
            Box::pin(open_query(&prepared, context, params.as_deref(), self.memory())).await
        } else {
            context.clock_result().map_err(status)
        }
    }

    /// Redeems `ticket` and pulls its first batch. The caller gets the answer's schema only after that, so a restart
    /// never shows it part of an answer.
    async fn redeem_first_batch(&self, call: &Call, ticket: &Ticket) -> Result<Option<FirstBatch>, Status> {
        let transaction = match ticket {
            Ticket::Transaction(query) => Some(Arc::clone(&self.transaction(call, &query.transaction)?.connection)),
            _ => None,
        };
        on_newest_root(transaction.as_ref().map(|connection| connection.watch()), || Box::pin(async move {
            let Some((mut cursor, read)) = Box::pin(self.redeem(call, ticket)).await? else { return Ok(None) };
            drop(read.admit(self, call).await?);
            let schema = announced_schema(ticket, &cursor, read.analytical_memory.as_ref().unwrap_or_else(|| self.memory()))?;
            let first = match cursor.next_batch().await {
                Ok(first) => first,
                Err(lost) => return Err(status(judged_loss(lost, &cursor.statement_read()).await)),
            };
            Ok(Some(FirstBatch { cursor, read, schema, first }))
        })).await
    }

    pub async fn query_stream(&self, call: Call, encoded: Bytes) -> Result<Response<Output<FlightData>>, Status> {
        let decoded = self.memory().reserve(wire::add(wire::mul(encoded.len(), 2)?, 1024)?).map_err(status)?;
        let ticket = Ticket::decode(&encoded, &self.ticket_binding(&call)).map_err(|error| call.error(error))?;
        // The ticket of a query names the cut and the erase state that it was described at.
        let continues = matches!(ticket, Ticket::Run(_) | Ticket::PartitionRun(_));
        let redeemed = self.start_redemption(&call, &ticket, decoded, continues).await?;
        let Some(first_answer) = redeemed else {
            return crate::service::result_stream(call, vec![Ok(wire::schema_data(&Schema::empty(), self.memory())?)]);
        };
        self.answer_stream(call, first_answer, continues).await
    }

    async fn start_redemption(
        &self, call: &Call, ticket: &Ticket, decoded: Arc<rtdb_budget::memory::MemoryReservation>, continues: bool,
    ) -> Result<Option<FirstBatch>, Status> {
        let work = async {
            let _decoded = decoded;
            if rtdb_effects::buggify!("flight_sql::delay_ticket_redemption") {
                rtdb_effects::yield_now().await;
            }
            let redeemed = self.redeem_first_batch(call, ticket).await?;
            if let Some(FirstBatch { read, .. }) = &redeemed { drop(read.admit(self, call).await?); }
            Ok::<_, Status>(redeemed)
        };
        call.cancellation.run_until_cancelled(work).await.ok_or_else(cancelled).and_then(|result| result)
            .map_err(|error| call.error(page_status(continues, error)))
    }

    async fn answer_stream(&self, call: Call, answer: FirstBatch, continues: bool) -> Result<Response<Output<FlightData>>, Status> {
        let FirstBatch { mut cursor, read, schema, first } = answer;
        let stream_memory = read.analytical_memory.clone().unwrap_or_else(|| Arc::clone(self.memory()));
        let initial = cursor.delivery_grant().await.map_err(|error| page_status(continues, read.told(error)))?;
        let (headers, cutoff) = call.delivery_headers(&initial, true).await?;
        let service = self.clone();
        let stream: Output<FlightData> = Box::pin(async_stream::try_stream! {
            let _call = call;
            let schema_data = wire::schema_data(&schema, &stream_memory)?;
            // The client may poll the stream long after the call was answered, so the caller is admitted here.
            let release = read.admit(&service, &_call).await?;
            _call.handoff(initial, release, cutoff.clone())?;
            yield schema_data;
            let mut encoder = wire::Encoder::new(&schema, &stream_memory).inspect_err(|_| cursor.record_consumer_error())?;
            let mut first = Some(first);
            loop {
                let Some(encoded) = next_data(&service, &_call, &read, &mut cursor, &mut encoder, &schema, &stream_memory, &mut first).await? else { break; };
                for data in encoded {
                    handoff_frame(&service, &_call, &read, &mut cursor, cutoff.as_ref()).await?;
                    yield data;
                }
            }
            finish_answer(&service, &_call, &read).await?;
        });
        let stream: Output<FlightData> = Box::pin(stream.map_err(move |error| page_status(continues, error)));
        let mut response = Response::new(stream); *response.metadata_mut() = headers; Ok(response)
    }
}

fn stateless_ticket_cut(call: &Call, run: &QueryRun, partition: bool) -> Result<Option<LogCut>, Status> {
    if run.database != call.session.placed_database() {
        return Err(Status::permission_denied(
            "This Flight SQL session belongs to another deployment",
        ));
    }
    let exact_cut = match run.basis.cut {
        Cut::Exact(cut) => Some(cut),
        Cut::Visible(_) => None,
        Cut::Snapshot(_) => return Err(invalid_ticket()),
    };
    if !step::stateless_cut(partition, exact_cut.is_some()) {
        return Err(invalid_ticket());
    }
    Ok(exact_cut)
}

fn validate_stateless_reader(
    opened: &rtdb_session::OpenedStatelessRead, run: &QueryRun, partition: Option<PartitionSlice>,
) -> Result<(), Status> {
    if !step::scope_allowed(run.basis.reader_scope_digest.map(|expected| opened.reader.reader_scope_digest() == expected))
    {
        return Err(Status::permission_denied(
            "Caller reader scope does not match the query ticket",
        ));
    }
    if let Some(slice) = partition {
        slice.validate()?;
        opened.reader.require_erasure_digest(slice.erase_mask_digest).map_err(status)?;
    }
    Ok(())
}

fn confine_read(
    admission: StatementAdmission, prepared: &PreparedSql, run: &QueryRun, partition: Option<PartitionSlice>,
) -> Result<(StatementAdmission, Option<(String, PartitionSliceSpec)>), Status> {
    Ok(if let Some(slice) = partition {
        let range = slice_range(prepared.supports_iid_scan_confinement(), &slice)?;
        (admission.with_scan_iid_range(range).map_err(status)?, Some((run.database.clone(), slice.into_spec())))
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

fn run_source<'a>(run: &'a QueryRun, statement: Option<SessionControl<'_>>) -> Result<Option<&'a str>, Status> {
    let Some(statement) = statement else { return Ok(Some(&run.sql)); };
    if run.params.is_some() { return Err(invalid_ticket()); }
    match statement.kind() {
        ControlKind::Show(name) => show_source(name),
        ControlKind::ShowTransactionIsolationLevel => Ok(Some("SELECT 'read committed' AS transaction_isolation")),
        _ => Err(invalid_ticket()),
    }
}

fn show_source(name: &str) -> Result<Option<&'static str>, Status> {
    match name {
        "clock_time" => Ok(None),
        "snapshot_token" => Ok(Some("SELECT SNAPSHOT_TOKEN AS snapshot_token")),
        "timezone" => Ok(Some("SELECT current_timezone() AS timezone")),
        _ => Err(invalid_ticket()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn next_data(
    service: &Service, call: &Call, read: &Redemption, cursor: &mut ResultCursor, encoder: &mut wire::Encoder,
    schema: &wire::OwnedSchema, stream_memory: &Arc<MemoryBudget>, first: &mut Option<Option<FundedBatch>>,
) -> Result<Option<Vec<FlightData>>, Status> {
    if rtdb_effects::buggify!("flight_sql::pause_batch_fetch") {
        rtdb_effects::yield_now().await;
    }
    drop(read.admit(service, call).await?);
    let encode = |batch: &FundedBatch| -> Result<_, Status> {
        let batch = rtdb_columnar::conform_batch(batch.clone(), schema, stream_memory).map_err(status)?;
        encoder.declared_batch(&batch, stream_memory)
    };
    let encoded = match first.take() {
        Some(batch) => {
            let encoded = batch.as_ref().map(encode);
            drop(cursor.delivery_grant().await.map_err(|error| read.told(error))?);
            encoded
        }
        None => call.cancellation.run_until_cancelled(async {
            match cursor.encode_next_batch(encode).await {
                Ok(encoded) => Ok(encoded),
                Err(lost) => Err(read.told(judged_loss(lost, &cursor.statement_read()).await)),
            }
        }).await.ok_or_else(cancelled)??,
    };
    encoded.transpose().inspect_err(|_| cursor.record_consumer_error())
}

async fn handoff_frame(
    service: &Service, call: &Call, read: &Redemption, cursor: &mut ResultCursor, cutoff: Option<&rtdb_database::delivery::DeliveryCutoff>,
) -> Result<(), Status> {
    if rtdb_effects::buggify!("flight_sql::frame_backpressure") {
        rtdb_effects::yield_now().await;
    }
    let grant = cursor.delivery_grant().await.map_err(|error| read.told(error))?;
    // Asked for last, so that no wait lies between the rights of the caller and the frame.
    let release = read.admit(service, call).await?;
    call.handoff(grant, release, cutoff.cloned())?;
    Ok(())
}

async fn finish_answer(service: &Service, call: &Call, read: &Redemption) -> Result<(), Status> {
    // An empty final fetch can also race revocation.
    if rtdb_effects::buggify!("flight_sql::delay_final_admission") {
        rtdb_effects::yield_now().await;
    }
    drop(read.admit(service, call).await?);
    drop(read.context.delivery_grant().await.map_err(|error| read.told(error))?);
    Ok(())
}

async fn execute_inspection(native: &mut Session, statement: SessionControl<'_>, token: &CancellationToken) -> Result<ResultCursor, Status> {
    let output = Box::pin(native.inspect_session_control(statement, token, ControlExecutionOptions {
        allow_failed_inspection: true,
    })).await.map_err(status)?;
    let ControlResult::Rows(cursor) = output else { return Err(invalid_ticket()); };
    Ok(ResultCursor::from(cursor))
}

async fn execute_control_update(native: &mut Session, control: SessionControl<'_>, arguments: Option<&UploadedSqlArguments>, token: &CancellationToken, memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<(), Status> {
    if matches!(control.kind(), ControlKind::Begin | ControlKind::Commit | ControlKind::Rollback) {
        return Err(status(Anomaly::from_code(crate::errors::FLIGHT_SQL_TX_CONTROL_AS_SQL, "BEGIN, START TRANSACTION, COMMIT and ROLLBACK aren't available as SQL on Flight SQL: use BeginTransaction and EndTransaction")));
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

fn not_an_update() -> Status { status(Anomaly::from_code(crate::errors::NOT_AN_UPDATE, "not an update")) }

fn options(native: &Session) -> StatementOptions {
    StatementOptions::with_search_path(native.state().settings().search_path().to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::step::slice_count;
    use crate::ticket::Binding;
    use rtdb_session::connection::CallerOwner;
    use rtdb_session::portable::{SessionStateKey, SessionStateKeyring};
    use uuid::Uuid;

    #[tokio::test]
    async fn a_lost_file_starts_the_read_again_and_any_other_failure_is_told_at_once() {
        use rtdb_value::error::{Code, IncorrectKind, Kind, NotFoundKind};

        let missing = || Anomaly::from_code(Code::new("test/missing", Kind::NotFound(NotFoundKind::MissingObject)), "gone");
        let attempts = std::sync::atomic::AtomicU32::new(0);
        let attempt = || attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let answer = on_newest_root(None, || async { if attempt() == 0 { Err(status(missing())) } else { Ok("whole") } }).await.unwrap();
        assert_eq!((answer, attempt()), ("whole", 2));
        let erased = on_newest_root(None, || async {
            if attempt() == 3 { Err(status(Anomaly::from_code(rtdb_database::read_progress::ERASED_SINCE_BASIS, "erased"))) } else { Ok("whole") }
        }).await.unwrap();
        assert_eq!((erased, attempt()), ("whole", 5), "the error of a status keeps its code");
        let refused = on_newest_root(None, || async {
            attempt();
            Err::<(), _>(status(Anomaly::from_code(Code::new("test/other", Kind::Incorrect(IncorrectKind::Invalid)), "other")))
        }).await.unwrap_err();
        assert_eq!((refused.code(), attempt()), (tonic::Code::InvalidArgument, 7));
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
        let mut endpoints = Vec::with_capacity(slices.len());
        for slice in slices {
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
                    partition: Some(slice),
                    member_scope: None,
                    reader_scope_digest: Some(scope_digest),
                },
                params: None,
                columns: [0xcc; 32],
            };
            let encoded = Ticket::PartitionRun(run).encode(&binding, &memory).unwrap();
            let ticket = query_ticket(encoded, &memory).unwrap();
            endpoints.push(flight::FlightEndpoint {
                ticket: Some(flight::Ticket { ticket }),
                location: vec![flight::Location {
                    uri: pool_uris[(slice.index as usize) % pool_uris.len()].clone(),
                }],
                ..Default::default()
            });
        }

        let mut ranges = Vec::new();
        for (idx, endpoint) in endpoints.iter().enumerate() {
            assert_eq!(endpoint.location[0].uri, pool_uris[idx]);
            let cmd = crate::service::command(&endpoint.ticket.as_ref().unwrap().ticket).unwrap();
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

            // Matching erasure digest passes; mutated erasure digest refuses ERASED_SINCE_BASIS.
            rtdb_database::read_capture::require_erasure_digest(Some(erase_digest), slice.erase_mask_digest).unwrap();
            let stale = rtdb_database::read_capture::require_erasure_digest(Some([0x99; 32]), slice.erase_mask_digest).unwrap_err();
            assert_eq!(stale.code.name, "rtdb/erased-since-basis");
            ranges.push(slice_range(true, &slice).unwrap().unwrap());
        }
        assert_eq!(ranges, IidRange::partition_uniform(3).unwrap());
    }

    #[test]
    fn scoped_parallel_tickets_preserve_exact_cut_valid_at_and_scope_digest() {
        let memory = MemoryBudget::new(4 << 20);
        let ring = SessionStateKeyring::new(SessionStateKey::new(1, [0x61; 32]));
        let principal_ns = [0xbc; 32];
        let binding = Binding {
            keyring: &ring,
            session: "scoped-session",
            owner: CallerOwner::Authenticated(Uuid::from_bytes([9; 16])),
            principal_namespace: principal_ns,
        };
        let cut = crate::parse_cut_header("0123456789abcdef0123456789abcdef:99").unwrap();
        let valid_at = crate::parse_valid_at_header("1700000000123456").unwrap();
        let scoped_digest = rtdb_value::labels::ReaderScope::PublicOnly.read_fingerprint();
        let unrestricted_digest = rtdb_value::labels::ReaderScope::Unrestricted.read_fingerprint();
        assert_ne!(scoped_digest, unrestricted_digest);

        let slices = PartitionSlice::disjoint_slices(2, [0x22; 32]).unwrap();
        for slice in slices {
            let run = QueryRun {
                database: "analytics".into(),
                sql: "SELECT amount FROM ledger".into(),
                search_path: vec!["public".into()],
                basis: TicketBasis {
                    current_time: Instant::new(2000, 0).unwrap(),
                    timezone: "UTC".into(),
                    snapshot_time: None,
                    valid_at: Some(valid_at),
                    valid_range: None,
                    cut: Cut::Exact(cut),
                    partition: Some(slice),
                    member_scope: None,
                    reader_scope_digest: Some(scoped_digest),
                },
                params: None,
                columns: [0xcc; 32],
            };
            let encoded = Ticket::PartitionRun(run).encode(&binding, &memory).unwrap();
            let Ok(Ticket::PartitionRun(decoded)) = Ticket::decode(&encoded, &binding) else {
                panic!("expected PartitionRun");
            };
            assert_eq!(decoded.basis.exact_cut(), Some(cut));
            assert_eq!(decoded.basis.valid_at, Some(valid_at));
            assert_eq!(decoded.basis.reader_scope_digest, Some(scoped_digest));
        }
    }

    #[test]
    fn member_scope_narrowing_commits_effective_digest_and_refuses_widening_fail_closed() {
        use rtdb_value::labels::{LabelScope, ReaderScope};

        let memory = MemoryBudget::new(4 << 20);
        let ring = SessionStateKeyring::new(SessionStateKey::new(1, [0x82; 32]));
        let principal_ns = [0xcd; 32];
        let binding = Binding {
            keyring: &ring,
            session: "narrow-session",
            owner: CallerOwner::Authenticated(Uuid::from_bytes([11; 16])),
            principal_namespace: principal_ns,
        };

        // 1. Unrestricted principal narrowed by x-rtdb-member-scope.
        let requested_a = crate::parse_member_scope_header("74656e616e743a61").unwrap();
        let effective_from_unrestricted = ReaderScope::Unrestricted
            .narrow_to_read_labels(&requested_a)
            .unwrap();
        assert_eq!(
            effective_from_unrestricted,
            ReaderScope::scoped(LabelScope {
                read: requested_a.clone(),
                write: BTreeSet::new(),
            }),
        );
        assert_ne!(
            effective_from_unrestricted.read_fingerprint(),
            ReaderScope::Unrestricted.read_fingerprint(),
        );

        // 2. Broader Scoped principal narrowed to a strict subset.
        let broader = ReaderScope::scoped(LabelScope {
            read: BTreeSet::from([b"tenant:a".to_vec(), b"tenant:b".to_vec()]),
            write: BTreeSet::from([b"tenant:a".to_vec()]),
        });
        let effective_from_broader = broader.narrow_to_read_labels(&requested_a).unwrap();
        assert_eq!(effective_from_broader, effective_from_unrestricted);

        // 3. Widening beyond admitted Scoped labels or from PublicOnly fails closed with PermissionDenied.
        let requested_widened = crate::parse_member_scope_header("74656e616e743a61,74656e616e743a63").unwrap();
        let widened_err = status(broader.narrow_to_read_labels(&requested_widened).unwrap_err());
        assert_eq!(widened_err.code(), tonic::Code::PermissionDenied);

        let public_err = status(ReaderScope::PublicOnly.narrow_to_read_labels(&requested_a).unwrap_err());
        assert_eq!(public_err.code(), tonic::Code::PermissionDenied);

        // 4. Narrowed effective scope digest + bitemporal valid_range round-trip in Ticket::PartitionRun.
        let cut = crate::parse_cut_header("0123456789abcdef0123456789abcdef:120").unwrap();
        let valid_from = crate::parse_valid_from_header("-1577836800000000").unwrap();
        let valid_to = crate::parse_valid_to_header("1700000000000000").unwrap();
        let valid_range = Interval::new(valid_from, valid_to).unwrap();
        let effective_digest = effective_from_broader.read_fingerprint();
        let slice = PartitionSlice::disjoint_slices(2, [0x44; 32]).unwrap()[0];

        let run = QueryRun {
            database: "analytics".into(),
            sql: "SELECT _id, amount FROM ledger".into(),
            search_path: vec!["public".into()],
            basis: TicketBasis {
                current_time: Instant::new(2000, 0).unwrap(),
                timezone: "UTC".into(),
                snapshot_time: None,
                valid_at: None,
                valid_range: Some(valid_range),
                cut: Cut::Exact(cut),
                partition: Some(slice),
                member_scope: Some(requested_a.clone()),
                reader_scope_digest: Some(effective_digest),
            },
            params: None,
            columns: [0xcc; 32],
        };
        let encoded = Ticket::PartitionRun(run).encode(&binding, &memory).unwrap();
        let Ok(Ticket::PartitionRun(decoded)) = Ticket::decode(&encoded, &binding) else {
            panic!("expected PartitionRun");
        };
        assert_eq!(decoded.basis.valid_at, None);
        assert_eq!(decoded.basis.valid_range, Some(valid_range));
        assert_eq!(decoded.basis.member_scope, Some(requested_a.clone()));
        assert_eq!(decoded.basis.reader_scope_digest, Some(effective_digest));

        // 5. Re-narrowing under a revoked or narrower principal on DoGet fails closed with PermissionDenied.
        let narrowed_principal = ReaderScope::scoped(LabelScope {
            read: BTreeSet::from([b"tenant:b".to_vec()]),
            write: BTreeSet::new(),
        });
        let revoked_err = status(
            narrowed_principal
                .narrow_to_read_labels(decoded.basis.member_scope.as_ref().unwrap())
                .unwrap_err(),
        );
        assert_eq!(revoked_err.code(), tonic::Code::PermissionDenied);
    }
}
