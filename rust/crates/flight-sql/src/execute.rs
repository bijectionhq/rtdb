use rtdb_auth::AnswerRelease;
use rtdb_session::{PartitionSliceSpec, StatementOptions};
use std::sync::Arc;
use arrow_flight::{self as flight, FlightData};
use arrow_schema::Schema;
use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use rtdb_session::{connection::{ControlExecutionOptions, ControlKind, ControlResult, SessionControl}, session::Session, PreparedSql};
use rtdb_session::{ResultCursor, StatementAdmission, StatementRead};
use rtdb_session::UploadedSqlArguments;
use rtdb_value::{error::Anomaly, logical::LogicalType};
use tokio_util::sync::{CancellationToken, DropGuard};
use tonic::{Response, Status};
use rtdb_grpc::status::{cancelled, invalid};
use rtdb_wire::grpc::anomaly as status;
use rtdb_grpc::arrow as wire;
use crate::{service::{Call, Output, Service, query_ticket}, state::ConnectionResource, ticket::{Cut, Inspection, PartitionSlice, QueryRun, Ticket, TicketBasis, TransactionQuery, invalid_ticket}};

pub(crate) struct Shape { pub schema: Option<wire::OwnedSchema>, pub parameters: usize, pub plan: Option<PreparedSql> }

struct Redemption {
    _connection: Arc<ConnectionResource>,
    _cancel: DropGuard,
    context: StatementRead,
    deadline: Option<tokio::time::Instant>,
    partition: Option<(String, PartitionSliceSpec)>,
    analytical_memory: Option<Arc<MemoryBudget>>,
}

impl Redemption {
    /// Re-admits the retained statement for the caller, into the release of one page of its answer.
    async fn admit(&self, service: &Service, call: &Call) -> Result<AnswerRelease, Status> {
        if self.deadline.is_some_and(|deadline| service.0.node.runtime_now() >= deadline) {
            return Err(Status::not_found("query catalog lease expired"));
        }
        self.context.check_cancelled().map_err(status)?;
        self.check_erasure()?;
        service.0.node.admit_retained_statement(
            &self.context, call.session.caller.principal.as_ref(), &call.cancellation,
        ).await.map_err(status)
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

async fn within<T>(deadline: Option<tokio::time::Instant>, work: impl std::future::Future<Output = Result<T, Status>>) -> Result<T, Status> {
    match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, work).await.map_err(|_| Status::not_found("query catalog lease expired"))?,
        None => work.await,
    }
}

async fn open_query(prepared: &PreparedSql, context: StatementAdmission, params: Option<&wire::BoundParameters>, memory: &Arc<MemoryBudget>) -> Result<ResultCursor, Status> {
    let params = match params {
        Some(params) => Some((params.funded_batch(), params.query_types(memory).await?)),
        None => None,
    };
    context.execute_uploaded_query(prepared, params, memory).await.map_err(status)
}

/// Each database's last visible system time in a captured catalog, by name, so that a later read, after a restart too, can be capped to the same cut.
impl Service {
    pub async fn prepare_shape(&self, connection: Arc<ConnectionResource>, source: &str) -> Result<Shape, Status> {
        let mut native = connection.borrow().await?;
        let token = native.state().cancellation().child_token(); let _cancel = token.clone().drop_guard();
        let options = options(&native);
        if let Some(control) = options.parse_control(source, self.memory()).map_err(status)? {
            if matches!(control.statement().kind(), ControlKind::Begin | ControlKind::Commit | ControlKind::Rollback) {
                return Err(status(Anomaly::from_code(crate::errors::TX_CONTROL_AS_SQL, "BEGIN, START TRANSACTION, COMMIT and ROLLBACK aren't available as SQL here: use the transaction API (ADBC's autocommit, commit and rollback; Flight SQL's BeginTransaction and EndTransaction; Xtdb.Connection's begin, commitSync, commitAsync and rollbackTx), and SET TRANSACTION for a transaction's characteristics")));
            }
            native.state().revalidate().await.map_err(status)?;
            return Ok(Shape { schema: control.statement().schema().map_err(status)?.as_ref().map(|schema| wire::OwnedSchema::of_fields(schema.fields().iter().map(|field| (field.name.as_str(), &field.data_type)), self.memory())).transpose()?, parameters: 0, plan: None });
        }
        let context = native.prepare_statement_read(None, &token).await.map_err(status)?;
        let prepared = context.binding().prepare(options, source, native.shared_plans())
            .map_err(status)?;
        let schema = if prepared.is_dml() { None } else {
            Some(self.parameterized_schema(&prepared, context.binding(), prepared.parameter_types())?)
        };
        Ok(Shape { schema, parameters: prepared.parameter_count(), plan: Some(prepared) })
    }
    fn parameterized_schema(
        &self, prepared: &PreparedSql, binding: rtdb_session::StatementBinding<'_>, types: &[LogicalType],
    ) -> Result<wire::OwnedSchema, Status> {
        let schema = binding.result_schema(prepared, types).map_err(status)?;
        wire::OwnedSchema::of_fields(schema.schema().fields().iter().map(|field| (field.name.as_str(), &field.data_type)), self.memory())
    }

    pub async fn describe(&self, connection: Arc<ConnectionResource>, source: &str) -> Result<(wire::OwnedSchema, usize), Status> {
        let shape = self.prepare_shape(connection, source).await?;
        Ok((shape.schema.ok_or_else(|| invalid("executeSchema only supports queries (DML and SET return no result set)"))?, shape.parameters))
    }
    pub async fn describe_prepared(&self, connection: Arc<ConnectionResource>, source: &str) -> Result<wire::OwnedSchema, Status> {
        let shape = self.prepare_shape(connection, source).await?;
        match shape.schema {
            Some(schema) => Ok(schema),
            None => wire::OwnedSchema::empty(self.memory()),
        }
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
        if wire::add(ticket.len(), 16)? > self.request_bytes() {
            return Err(Status::resource_exhausted("The query ticket exceeds the largest request this server decodes"));
        }
        Ok(flight::FlightEndpoint { ticket: Some(flight::Ticket { ticket }), location, ..Default::default() })
    }

    pub async fn query_endpoints(
        &self, call: &Call, connection: Arc<ConnectionResource>, transaction: Option<&Bytes>, source: &str, previous: Option<&PreparedSql>,
        params: Option<Arc<wire::BoundParameters>>,
    ) -> Result<(wire::OwnedSchema, Vec<flight::FlightEndpoint>), Status> {
        let mut native = connection.borrow().await?;
        let token = native.state().cancellation().child_token(); let _cancel = token.clone().drop_guard();
        let options = options(&native);
        let database = native.state().database().to_owned();
        if let Some(control) = options.parse_control(source, self.memory()).map_err(status)? {
            let Some(schema) = control.statement().schema().map_err(status)? else {
                let arguments = params.as_ref().map(|params| params.admit_arguments(self.memory(), UploadedSqlArguments::from_arrow, UploadedSqlArguments::types)).transpose()?;
                execute_control_update(&mut native, control.statement(), arguments.as_ref(), &token, self.memory()).await?;
                drop(control);
                return self.empty_update_endpoints();
            };
            let schema = wire::OwnedSchema::of_fields(schema.fields().iter().map(|field| (field.name.as_str(), &field.data_type)), self.memory())?;
            let ticket = Ticket::Inspect(Inspection { database, transaction: transaction.cloned(), sql: source.to_owned(), search_path: options.into_search_path() });
            return Ok((schema, vec![self.encode_endpoint(call, ticket, Vec::new())?]));
        }

        let prepared = {
            let context = native.prepare_statement_read(None, &token).await.map_err(status)?;
            match previous.filter(|plan| plan.search_path() == options.search_path()) {
                Some(plan) => plan.clone(),
                None => context.binding().prepare(options.clone(), source, native.shared_plans()).map_err(status)?,
            }
        };
        if prepared.is_dml() {
            self.require_writable()?;
            let arguments = params.as_ref().map(|params| params.admit_arguments(self.memory(), UploadedSqlArguments::from_arrow, UploadedSqlArguments::types)).transpose()?;
            native.prepare_statement_read(None, &token).await.map_err(status)?;
            execute_prepared_update(&mut native, &prepared, arguments, previous.is_some()).await?;
            return self.empty_update_endpoints();
        }
        let (basis, context) = Box::pin(native.capture_statement_read(&token)).await.map_err(status)?;
        let types = match &params {
            Some(params) => params.query_types(self.memory()).await?,
            None => prepared.parameter_types(),
        };
        let schema = self.parameterized_schema(&prepared, context.binding(), types)?;
        drop(native);
        context.check_reading().await.map_err(status)?;
        let params = params.filter(|params| params.batch().num_columns() != 0)
            .map(|params| wire::parameter_ipc(params.batch(), self.memory())).transpose()?.flatten();
        let search_path = options.into_search_path();
        let sql = source.to_owned();

        if let Some(transaction) = transaction {
            let ticket = Ticket::Transaction(TransactionQuery { transaction: transaction.clone(), sql, search_path, params });
            return Ok((schema, vec![self.encode_endpoint(call, ticket, Vec::new())?]));
        }

        let slice_count = self.parallel_slice_count();
        if slice_count > 1 && basis.resume_token.is_none() {
            let exact_cut = context.visible_cut(&database).map_err(status)?.ok_or_else(invalid_ticket)?;
            let erase_mask_digest = context.erasure_fingerprint(&database).map_err(status)?.ok_or_else(invalid_ticket)?;
            let reader_scope_digest = context.reader_scope_fingerprint();
            let slices = PartitionSlice::disjoint_slices(slice_count, erase_mask_digest)?;
            let configured_endpoints = self.analytical_endpoints();
            let mut endpoints = Vec::with_capacity(slices.len());
            for slice in slices {
                let location = if configured_endpoints.is_empty() {
                    Vec::new()
                } else {
                    vec![flight::Location {
                        uri: configured_endpoints[(slice.index as usize) % configured_endpoints.len()].clone(),
                    }]
                };
                let run = QueryRun {
                    database: database.clone(),
                    sql: sql.clone(),
                    search_path: search_path.clone(),
                    basis: TicketBasis {
                        current_time: basis.current_time,
                        timezone: basis.timezone.clone(),
                        snapshot_time: basis.snapshot_time,
                        cut: Cut::Exact(exact_cut),
                        partition: Some(slice),
                        reader_scope_digest: Some(reader_scope_digest),
                    },
                    params: params.clone(),
                };
                endpoints.push(self.encode_endpoint(call, Ticket::PartitionRun(run), location)?);
            }
            return Ok((schema, endpoints));
        }

        let cut = match basis.resume_token {
            Some(token) => Cut::Snapshot(token),
            None => Cut::Exact(context.visible_cut(&database).map_err(status)?.ok_or_else(invalid_ticket)?),
        };
        let basis = TicketBasis {
            current_time: basis.current_time,
            timezone: basis.timezone,
            snapshot_time: basis.snapshot_time,
            cut,
            partition: None,
            reader_scope_digest: None,
        };
        let ticket = Ticket::Run(QueryRun { database, sql, search_path, basis, params });
        Ok((schema, vec![self.encode_endpoint(call, ticket, Vec::new())?]))
    }

    async fn redeem(&self, call: &Call, ticket: Ticket) -> Result<Option<(ResultCursor, Redemption)>, Status> {
        let (sql, search_path, connection) = match &ticket {
            Ticket::Empty => return Ok(None),
            Ticket::Run(run) | Ticket::PartitionRun(run) => (&run.sql, &run.search_path, self.connection(call, &run.database).await?),
            Ticket::Inspect(inspection) => (&inspection.sql, &inspection.search_path, match &inspection.transaction {
                Some(handle) => Arc::clone(&self.transaction(call, handle)?.connection),
                None => self.connection(call, &inspection.database).await?,
            }),
            Ticket::Transaction(query) => (&query.sql, &query.search_path, Arc::clone(&self.transaction(call, &query.transaction)?.connection)),
        };
        let mut native = connection.borrow().await?;
        let token = native.state().cancellation().child_token();
        let cancel = token.clone().drop_guard();
        let options = StatementOptions::with_search_path(search_path.clone());
        let control = options.parse_control(sql, self.memory()).map_err(status)?;
        let mut partition_meta: Option<(String, PartitionSliceSpec)> = None;
        let mut analytical_memory: Option<Arc<MemoryBudget>> = None;
        let cursor = match (&ticket, control.as_ref().map(|control| control.statement())) {
            (Ticket::Inspect(_), Some(statement)) if statement.is_show() => {
                let cursor = execute_inspection(&mut native, statement, &token).await?;
                drop(native);
                cursor
            }
            (Ticket::Run(run), Some(statement))
                if run.params.is_none() && statement.is_show() && !statement.requires_read_transaction()
                    && !matches!(statement.kind(), ControlKind::Show(name) if name.starts_with("rtdb_")) => {
                let cursor = execute_inspection(&mut native, statement, &token).await?;
                drop(native);
                cursor
            }
            (Ticket::Transaction(query), None) => {
                self.transaction(call, &query.transaction)?;
                let context = Box::pin(native.admit_statement_read(&token)).await.map_err(status)?
                    .under_trace_parent(call.trace_parent);
                let plans = native.shared_plans().cloned();
                drop(native);
                let prepared = context.binding().prepare(options, sql, plans.as_ref()).map_err(status)?;
                if prepared.is_dml() { return Err(invalid_ticket()); }
                let params = query.params.as_ref()
                    .map(|bytes| wire::BoundParameters::new(wire::parameter_batch(bytes, self.memory())?, self.memory())).transpose()?;
                let deadline = context.retention_deadline().map(rtdb_effects::Tick::into_tokio);
                within(deadline, Box::pin(open_query(&prepared, context, params.as_deref(), self.memory()))).await?
            }
            (Ticket::PartitionRun(run), None) => {
                let slice = run.basis.partition.ok_or_else(invalid_ticket)?;
                slice.validate()?;
                let exact_cut = run.basis.exact_cut().ok_or_else(invalid_ticket)?;
                let databases = self.0.node.catalog().database_names();
                let context = Box::pin(native.readmission_for_statement(
                    &run.basis.query_basis(databases), Some(exact_cut), &token,
                )).await.map_err(status)?
                    .under_trace_parent(call.trace_parent);
                let plans = native.shared_plans().cloned();
                drop(native);
                // Enforce live erasure mask digest before opening or scanning any data.
                context.require_erasure_digest(&run.database, slice.erase_mask_digest).map_err(status)?;
                let prepared = context.binding().prepare(options, sql, plans.as_ref()).map_err(status)?;
                if prepared.is_dml() { return Err(invalid_ticket()); }
                let isolated = self.analytical_memory();
                let params = run.params.as_ref()
                    .map(|bytes| wire::BoundParameters::new(wire::parameter_batch(bytes, &isolated)?, &isolated)).transpose()?;
                let deadline = context.retention_deadline().map(rtdb_effects::Tick::into_tokio);
                let cursor = within(deadline, Box::pin(open_query(&prepared, context, params.as_deref(), &isolated))).await?;
                let read_ctx = cursor.statement_read();
                if let Some(expected_scope) = run.basis.reader_scope_digest
                    && read_ctx.reader_scope_fingerprint() != expected_scope
                {
                    return Err(Status::permission_denied("Caller reader scope does not match the partition ticket"));
                }
                read_ctx.require_erasure_digest(&run.database, slice.erase_mask_digest).map_err(status)?;
                partition_meta = Some((run.database.clone(), slice.into_spec()));
                analytical_memory = Some(isolated);
                cursor
            }
            (Ticket::Run(run), statement) => {
                let source = match statement.map(SessionControl::kind) {
                    None => Some(sql.as_str()),
                    Some(ControlKind::Show(name)) if name == "clock_time" && run.params.is_none() => None,
                    Some(ControlKind::Show(name)) if name == "snapshot_token" && run.params.is_none() => Some("SELECT SNAPSHOT_TOKEN AS snapshot_token"),
                    Some(ControlKind::Show(name)) if name == "timezone" && run.params.is_none() => Some("SELECT current_timezone() AS timezone"),
                    Some(ControlKind::ShowTransactionIsolationLevel) if run.params.is_none() => Some("SELECT 'read committed' AS transaction_isolation"),
                    _ => return Err(invalid_ticket()),
                };
                let databases = self.0.node.catalog().database_names();
                let context = Box::pin(native.readmission_for_statement(
                    &run.basis.query_basis(databases), run.basis.exact_cut(), &token,
                )).await.map_err(status)?
                    .under_trace_parent(call.trace_parent);
                let plans = native.shared_plans().cloned();
                drop(native);
                if let Some(source) = source {
                    let prepared = context.binding().prepare(options, source, plans.as_ref()).map_err(status)?;
                    if prepared.is_dml() { return Err(invalid_ticket()); }
                    let params = run.params.as_ref()
                        .map(|bytes| wire::BoundParameters::new(wire::parameter_batch(bytes, self.memory())?, self.memory())).transpose()?;
                    let deadline = context.retention_deadline().map(rtdb_effects::Tick::into_tokio);
                    within(deadline, Box::pin(open_query(&prepared, context, params.as_deref(), self.memory()))).await?
                } else {
                    context.clock_result().map_err(status)?
                }
            }
            _ => return Err(invalid_ticket()),
        };
        let context = cursor.statement_read();
        let deadline = context.retention_deadline().map(rtdb_effects::Tick::into_tokio);
        Ok(Some((cursor, Redemption {
            _connection: connection,
            _cancel: cancel,
            context,
            deadline,
            partition: partition_meta,
            analytical_memory,
        })))
    }

    pub async fn query_stream(&self, call: Call, encoded: Bytes) -> Result<Response<Output<FlightData>>, Status> {
        let decoded = self.memory().reserve(wire::add(wire::mul(encoded.len(), 2)?, 1024)?).map_err(status)?;
        let ticket = Ticket::decode(&encoded, &self.ticket_binding(&call)).map_err(|error| call.error(error))?;
        let work = async {
            let _decoded = decoded;
            let redeemed = Box::pin(self.redeem(&call, ticket)).await?;
            let release = match &redeemed { Some((_, read)) => Some(read.admit(self, &call).await?), None => None };
            Ok::<_, Status>((redeemed, release))
        };
        let (redeemed, release) = call.cancellation.run_until_cancelled(work).await.ok_or_else(cancelled).and_then(|result| result).map_err(|error| call.error(error))?;
        let (Some((mut cursor, read)), Some(release)) = (redeemed, release) else {
            return crate::service::result_stream(call, vec![Ok(wire::schema_data(&Schema::empty(), self.memory())?)]);
        };
        let stream_memory = read.analytical_memory.clone().unwrap_or_else(|| Arc::clone(self.memory()));
        let schema = wire::OwnedSchema::of_fields(cursor.schema().fields().iter().map(|field| (field.name.as_str(), &field.data_type)), &stream_memory).map_err(|error| call.error(error))?;
        let initial = cursor.delivery_grant().await.map_err(status)?;
        let (headers, cutoff) = call.delivery_headers(&initial, true)?;
        let service = self.clone();
        let stream: Output<FlightData> = Box::pin(async_stream::try_stream! {
            let _call = call;
            let schema_data = wire::schema_data(&schema, &stream_memory)?;
            _call.handoff(initial, release, cutoff.clone())?;
            yield schema_data;
            let mut encoder = match wire::Encoder::new(&schema, &stream_memory) { Ok(encoder) => encoder, Err(error) => { cursor.record_consumer_error(); Err(error)?; unreachable!() } };
            let mut row_offset: usize = 0;
            loop {
                drop(read.admit(&service, &_call).await?);
                let encoded = if let Some((_, slice)) = &read.partition {
                    let next = _call.cancellation.run_until_cancelled(within(read.deadline, async {
                        cursor.next_batch().await.map_err(status)
                    })).await.ok_or_else(cancelled)??;
                    let Some(batch) = next else { break };
                    let batch_rows = batch.num_rows();
                    let filtered = slice.filter_batch(&batch, row_offset, &stream_memory).map_err(status)?;
                    row_offset = row_offset.saturating_add(batch_rows);
                    if filtered.num_rows() == 0 {
                        continue;
                    }
                    let conformed = rtdb_columnar::conform_batch(filtered, &schema, &stream_memory).map_err(status)?;
                    match encoder.declared_batch(&conformed, &stream_memory) {
                        Ok(encoded) => encoded,
                        Err(error) => { cursor.record_consumer_error(); Err(error)?; unreachable!() }
                    }
                } else {
                    let batch = cursor.encode_next_batch(|batch| {
                        let batch = rtdb_columnar::conform_batch(batch.clone(), &schema, &stream_memory).map_err(status)?;
                        encoder.declared_batch(&batch, &stream_memory)
                    });
                    let encoded = _call.cancellation.run_until_cancelled(within(read.deadline, async { batch.await.map_err(status) }))
                        .await.ok_or_else(cancelled)??;
                    match encoded.transpose() {
                        Ok(Some(encoded)) => encoded,
                        Ok(None) => break,
                        Err(error) => { cursor.record_consumer_error(); Err(error)?; unreachable!() },
                    }
                };
                for data in encoded {
                    {
                        let release = read.admit(&service, &_call).await?;
                        let grant = cursor.delivery_grant().await.map_err(status)?;
                        _call.handoff(grant, release, cutoff.clone())?;
                    }
                    yield data;
                }
            }
        });
        let mut response = Response::new(stream); *response.metadata_mut() = headers; Ok(response)
    }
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
    if let Some(result) = Box::pin(write).await.map_err(status)? {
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
    use crate::ticket::Binding;
    use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch};
    use rtdb_columnar::FundedBatch;
    use rtdb_session::connection::CallerOwner;
    use rtdb_session::portable::{SessionStateKey, SessionStateKeyring};
    use rtdb_value::{coord::Cut as LogCut, instant_text::Instant};
    use uuid::Uuid;

    #[test]
    fn parallel_flight_endpoints_partition_rows_disjointly_and_enforce_erasure_digest() {
        let memory = MemoryBudget::new(4 << 20);
        let analytical_memory = MemoryBudget::new(2 << 20);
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
                    cut: Cut::Exact(cut),
                    partition: Some(slice),
                    reader_scope_digest: Some(scope_digest),
                },
                params: None,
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

        // Full result batch of 15 rows; redeeming all 3 endpoints on stateless reader nodes yields exact union.
        let expected: Vec<i64> = (0..15).collect();
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from(expected.clone())) as ArrayRef,
        )])
        .unwrap();
        let funded = FundedBatch::admit_raw(batch, &analytical_memory).unwrap();

        let mut union_rows = Vec::new();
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
            assert_eq!(decoded.basis.reader_scope_digest, Some(scope_digest));

            // Matching erasure digest passes; mutated erasure digest refuses ERASED_SINCE_BASIS.
            rtdb_database::read_capture::require_erasure_digest(Some(erase_digest), slice.erase_mask_digest).unwrap();
            let stale = rtdb_database::read_capture::require_erasure_digest(Some([0x99; 32]), slice.erase_mask_digest).unwrap_err();
            assert_eq!(stale.code.name, "rtdb/erased-since-basis");

            let part = slice.into_spec().filter_batch(&funded, 0, &analytical_memory).unwrap();
            let col = part.as_record_batch().column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for row in 0..col.len() {
                union_rows.push(col.value(row));
            }
        }
        union_rows.sort_unstable();
        assert_eq!(union_rows, expected);
    }
}
