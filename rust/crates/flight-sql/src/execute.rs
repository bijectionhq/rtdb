use rtdb_cell::delivery::DeliveryGrant;
use std::{collections::BTreeMap, sync::Arc};
use arrow_flight::FlightData;
use arrow_schema::Schema;
use bytes::Bytes;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_session::node_runtime::Node;
use rtdb_session::NativeSessionService;
use rtdb_session::{ControlExecutionOptions, ControlFrontend, ControlResult, NativeSession, PreparedSql, ResultSignaturePolicy, control_schema};
use rtdb_plan::{Binder, ControlStatement};
use rtdb_query::{QueryContext, QueryCursor};
use rtdb_session::ControlArguments;
use rtdb_tx::SqlArguments;
use rtdb_types::{Anomaly, LogicalType, ScalarType, TimeUnit, Value};
use rtdb_types::Instant;
use tokio_util::sync::{CancellationToken, DropGuard};
use tonic::{Response, Status};
use rtdb_native_api::flight::error::{cancelled, invalid, status};
use rtdb_native_api::flight::wire;
use crate::{service::{Call, Output, Service, query_ticket}, state::ConnectionResource, ticket::{Cut, Inspection, QueryRun, Ticket, TicketBasis, invalid_ticket}};

pub(crate) struct Shape { pub schema: Option<wire::OwnedSchema>, pub parameters: usize, pub plan: Option<PreparedSql> }

struct Redemption {
    _connection: Arc<ConnectionResource>,
    _cancel: DropGuard,
    context: Arc<QueryContext>,
    deadline: Option<tokio::time::Instant>,
}

impl Redemption {
    async fn admit(&self, service: &Service, call: &Call) -> Result<(), Status> {
        if self.deadline.is_some_and(|deadline| service.0.node.runtime_now() >= deadline) {
            return Err(Status::not_found("query catalog lease expired"));
        }
        self.context.check_cancelled().map_err(status)?;
        service.0.node.admit_retained_catalog(
            &self.context.catalog, call.session.caller.principal.as_ref(), &call.cancellation,
        ).await.map_err(status)
    }

}

async fn within<T>(deadline: Option<tokio::time::Instant>, work: impl std::future::Future<Output = Result<T, Status>>) -> Result<T, Status> {
    match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, work).await.map_err(|_| Status::not_found("query catalog lease expired"))?,
        None => work.await,
    }
}

async fn open_query(prepared: &PreparedSql, context: Arc<QueryContext>, params: Option<&wire::BoundParameters>, memory: &Arc<MemoryBudget>) -> Result<QueryCursor, Status> {
    if let Some(params) = params {
        let types = params.validated_query_types(memory).await?;
        if let Some(cursor) = prepared.try_open_query_arrow(Arc::clone(&context), params.owned_batch(), types).await.map_err(status)? {
            return Ok(cursor);
        }
        let (row, _values) = params.first_query_row(types, memory)?;
        return prepared.open_query_columns_typed(context, row, types).await.map_err(status);
    }
    let _values = memory.reserve(1024).map_err(status)?;
    prepared.open_query_columns_typed(context, Vec::new(), &[]).await.map_err(status)
}

/// Each database's last visible system time in a captured catalog, by name, so that a later read, after a restart too, can be capped to the same cut.
fn visible_cut(context: &QueryContext, memory: &Arc<MemoryBudget>) -> Result<(BTreeMap<String, Option<Instant>>, Arc<MemoryReservation>), Status> {
    let bytes = context.catalog.database_names().try_fold(256usize, |bytes, name| wire::add(bytes, wire::add(name.len(), 96)?))?;
    let charge = memory.reserve(bytes).map_err(status)?;
    let cut = context.catalog.database_names().map(|name| {
        let database = context.catalog.database(name).map_err(status)?;
        let through = database.partitions().first().and_then(|snapshot| snapshot.tx_basis().map(|head| {
            snapshot.system_time_cap().map_or(head.system_time, |cap| cap.min(head.system_time))
        }));
        Ok((name.to_owned(), through.map(Instant::from)))
    }).collect::<Result<_, Status>>()?;
    Ok((cut, charge))
}

impl Service {
    pub async fn prepare_shape(&self, connection: Arc<ConnectionResource>, source: &str) -> Result<Shape, Status> {
        let mut native = connection.borrow().await?;
        let token = native.state().cancellation().child_token(); let _cancel = token.clone().drop_guard();
        let options = options(&native);
        if let Some(control) = rtdb_sql::parse_admitted_control_in(source, &options, self.memory()).map_err(status)? {
            if matches!(control.statement(), ControlStatement::Begin(_) | ControlStatement::Commit(_) | ControlStatement::Rollback) {
                return Err(status(Anomaly::incorrect(
                    "xtdb.adbc/tx-control-as-sql",
                    "BEGIN, START TRANSACTION, COMMIT and ROLLBACK aren't available as SQL here: use the transaction API (ADBC's autocommit, commit and rollback; Flight SQL's BeginTransaction and EndTransaction; Xtdb.Connection's begin, commitSync, commitAsync and rollbackTx), and SET TRANSACTION for a transaction's characteristics",
                )));
            }
            native.state().revalidate().await.map_err(status)?;
            return Ok(Shape { schema: control_schema(control.statement()).map_err(status)?.as_ref().map(|schema| wire::plan_schema(schema, self.memory())).transpose()?, parameters: 0, plan: None });
        }
        let context = native.prepare_context(&token).await.map_err(status)?;
        let prepared = PreparedSql::prepare_with_cache(source, &context, options, ResultSignaturePolicy::Dynamic, native.shared_plans())
            .map_err(status)?;
        let schema = if prepared.is_dml() { None } else {
            Some(self.parameterized_schema(&prepared, &context, prepared.parameter_types())?)
        };
        Ok(Shape { schema, parameters: prepared.parameter_count(), plan: Some(prepared) })
    }
    fn parameterized_schema(
        &self, prepared: &PreparedSql, context: &Arc<QueryContext>, types: &[LogicalType],
    ) -> Result<wire::OwnedSchema, Status> {
        let schema = prepared.result_schema(context, types).map_err(status)?;
        wire::plan_schema(schema.schema(), self.memory())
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
    pub async fn execute_update(&self, connection: &Arc<ConnectionResource>, source: &str, arguments: Option<SqlArguments>) -> Result<(), Status> {
        let mut native = connection.borrow().await?;
        self.execute_update_in(&mut native, source, arguments).await
    }

    pub(crate) async fn execute_prepared_upload(
        &self, connection: &Arc<ConnectionResource>, source: &str, plan: Option<&PreparedSql>, arguments: Option<SqlArguments>,
    ) -> Result<(), Status> {
        let Some(plan) = plan.filter(|plan| plan.is_dml()) else {
            return Box::pin(self.execute_update(connection, source, arguments)).await;
        };
        let mut native = connection.borrow().await?;
        let token = native.state().cancellation().child_token();
        let _cancel = token.clone().drop_guard();
        native.prepare_context(&token).await.map_err(status)?.check_cancelled().map_err(status)?;
        execute_prepared_update(&mut native, plan, arguments, true).await
    }
    async fn execute_update_in(&self, native: &mut NativeSession<NativeSessionService<Node>>, source: &str, arguments: Option<SqlArguments>) -> Result<(), Status> {
        let token = native.state().cancellation().child_token(); let _cancel = token.clone().drop_guard();
        let options = options(native);
        if let Some(control) = rtdb_sql::parse_admitted_control_in(source, &options, self.memory()).map_err(status)? {
            if control.statement().is_show() { return Err(not_an_update()); }
            return execute_control_update(native, control.statement(), arguments.as_ref(), &token, self.memory()).await;
        }
        let context = native.prepare_context(&token).await.map_err(status)?;
        let prepared = PreparedSql::prepare_with_cache(source, &context, options, ResultSignaturePolicy::Dynamic, native.shared_plans())
            .map_err(status)?;
        execute_prepared_update(native, &prepared, arguments, false).await
    }

    fn empty_update_info(&self) -> Result<(wire::OwnedSchema, Bytes), Status> {
        Ok((wire::OwnedSchema::empty(self.memory())?, query_ticket(Ticket::empty(self.memory())?, self.memory())?))
    }

    pub async fn query_info(
        &self, call: &Call, connection: Arc<ConnectionResource>, transaction: Option<&Bytes>, source: &str, previous: Option<&PreparedSql>,
        params: Option<Arc<wire::BoundParameters>>,
    ) -> Result<(wire::OwnedSchema, Bytes), Status> {
        let mut native = connection.borrow().await?;
        let token = native.state().cancellation().child_token(); let _cancel = token.clone().drop_guard();
        let options = options(&native);
        let database = native.state().database().to_owned();
        let mut cut_charge = None;
        let (schema, ticket) = if let Some(control) = rtdb_sql::parse_admitted_control_in(source, &options, self.memory()).map_err(status)? {
            let Some(schema) = control_schema(control.statement()).map_err(status)? else {
                let arguments = params.as_ref().map(|params| params.arguments(self.memory())).transpose()?;
                execute_control_update(&mut native, control.statement(), arguments.as_ref(), &token, self.memory()).await?;
                drop(control);
                return self.empty_update_info();
            };
            (wire::plan_schema(&schema, self.memory())?, Ticket::Inspect(Inspection { database, transaction: transaction.cloned(), sql: source.to_owned(), search_path: options.search_path }))
        } else {
            let prepared = {
                let context = native.prepare_context(&token).await.map_err(status)?;
                match previous.filter(|plan| plan.search_path() == options.search_path.as_slice()) {
                    Some(plan) => plan.clone(),
                    None => PreparedSql::prepare_with_cache(source, &context, options.clone(), ResultSignaturePolicy::Dynamic, native.shared_plans()).map_err(status)?,
                }
            };
            if prepared.is_dml() {
                let arguments = params.as_ref().map(|params| params.arguments(self.memory())).transpose()?;
                native.prepare_context(&token).await.map_err(status)?;
                execute_prepared_update(&mut native, &prepared, arguments, previous.is_some()).await?;
                return self.empty_update_info();
            }
            let (basis, context) = Box::pin(native.read_context(&token)).await.map_err(status)?;
            let types = match &params {
                Some(params) => params.query_types(self.memory()).await?,
                None => prepared.parameter_types(),
            };
            let schema = self.parameterized_schema(&prepared, &context, types)?;
            drop(native);
            context.reading(async { Ok(()) }).await.map_err(status)?;
            let cut = match &basis.resume_token {
                Some(token) => Cut::Snapshot(token.clone()),
                None => { let (cut, charge) = visible_cut(&context, self.memory())?; cut_charge = Some(charge); Cut::Visible(cut) }
            };
            let params = params.filter(|params| params.batch().num_columns() != 0)
                .map(|params| wire::parameter_ipc(params.batch(), self.memory())).transpose()?.flatten();
            let basis = TicketBasis {
                current_time: basis.current_time, timezone: basis.timezone, snapshot_time: basis.snapshot_time,
                cut,
            };
            (schema, Ticket::Run(QueryRun { database, sql: source.to_owned(), search_path: options.search_path, basis, params }))
        };
        let fields = self.memory().reserve(ticket.fields_bound()?).map_err(status)?;
        let encoded = ticket.encode(&self.ticket_binding(call), self.memory())?;
        drop(ticket);
        drop((fields, cut_charge));
        let ticket = query_ticket(encoded, self.memory())?;
        // DoGet sends the handle inside `flight::Ticket`, whose field tag and length add at most 16 bytes.
        if wire::add(ticket.len(), 16)? > self.request_bytes() {
            return Err(Status::resource_exhausted("The query ticket exceeds the largest request this server decodes"));
        }
        Ok((schema, ticket))
    }

    async fn redeem(&self, call: &Call, ticket: Ticket) -> Result<Option<(QueryCursor, Redemption)>, Status> {
        let (sql, search_path, connection) = match &ticket {
            Ticket::Empty => return Ok(None),
            Ticket::Run(run) => (&run.sql, &run.search_path, self.connection(call, &run.database).await?),
            Ticket::Inspect(inspection) => (&inspection.sql, &inspection.search_path, match &inspection.transaction {
                Some(handle) => Arc::clone(&self.transaction(call, handle)?.connection),
                None => self.connection(call, &inspection.database).await?,
            }),
        };
        let mut native = connection.borrow().await?;
        let token = native.state().cancellation().child_token();
        let cancel = token.clone().drop_guard();
        let options = rtdb_sql::PrepareOptions { search_path: search_path.clone(), ..Default::default() };
        let control = rtdb_sql::parse_admitted_control_in(sql, &options, self.memory()).map_err(status)?;
        let cursor = match (&ticket, control.as_ref().map(|control| control.statement())) {
            (Ticket::Inspect(_), Some(statement)) if statement.is_show() => {
                let cursor = execute_inspection(&mut native, statement, &token).await?;
                drop(native);
                cursor
            }
            (Ticket::Run(run), Some(statement))
                if run.params.is_none() && statement.is_show() && !statement.requires_read_transaction()
                    && !matches!(statement, ControlStatement::Show { name } if name.starts_with("rtdb_")) => {
                let cursor = execute_inspection(&mut native, statement, &token).await?;
                drop(native);
                cursor
            }
            (Ticket::Run(run), statement) => {
                let source = match statement {
                    None => Some(sql.as_str()),
                    Some(ControlStatement::Show { name }) if name == "clock_time" && run.params.is_none() => None,
                    Some(ControlStatement::Show { name }) if name == "snapshot_token" && run.params.is_none() => Some("SELECT SNAPSHOT_TOKEN AS snapshot_token"),
                    Some(ControlStatement::Show { name }) if name == "timezone" && run.params.is_none() => Some("SELECT current_timezone() AS timezone"),
                    Some(ControlStatement::ShowTransactionIsolationLevel) if run.params.is_none() => Some("SELECT 'read committed' AS transaction_isolation"),
                    _ => return Err(invalid_ticket()),
                };
                let databases = self.0.node.catalog().database_names();
                let context = Box::pin(native.query_context_at(&run.basis.query_basis(databases), &token)).await.map_err(status)?;
                let plans = native.shared_plans().cloned();
                drop(native);
                if let Some(source) = source {
                    let prepared = PreparedSql::prepare_with_cache(source, &context, options, ResultSignaturePolicy::Dynamic, plans.as_ref()).map_err(status)?;
                    if prepared.is_dml() { return Err(invalid_ticket()); }
                    let params = run.params.as_ref()
                        .map(|bytes| wire::BoundParameters::new(wire::parameter_batch(bytes, self.memory())?, self.memory())).transpose()?;
                    let deadline = context.retention_deadline().map(tokio::time::Instant::from_std);
                    within(deadline, Box::pin(open_query(&prepared, context, params.as_deref(), self.memory()))).await?
                } else {
                    clock_cursor(context)?
                }
            }
            _ => return Err(invalid_ticket()),
        };
        let context = Arc::clone(cursor.context());
        let deadline = context.retention_deadline().map(tokio::time::Instant::from_std);
        Ok(Some((cursor, Redemption { _connection: connection, _cancel: cancel, context, deadline })))
    }

    pub async fn query_stream(&self, call: Call, encoded: Bytes) -> Result<Response<Output<FlightData>>, Status> {
        let decoded = self.memory().reserve(wire::add(wire::mul(encoded.len(), 2)?, 1024)?).map_err(status)?;
        let ticket = Ticket::decode(&encoded, &self.ticket_binding(&call)).map_err(|error| call.error(error))?;
        let work = async {
            let _decoded = decoded;
            let redeemed = Box::pin(self.redeem(&call, ticket)).await?;
            if let Some((_, read)) = &redeemed { read.admit(self, &call).await?; }
            Ok::<_, Status>(redeemed)
        };
        let redeemed = call.cancellation.run_until_cancelled(work).await.ok_or_else(cancelled).and_then(|result| result).map_err(|error| call.error(error))?;
        let Some((mut cursor, read)) = redeemed else {
            return crate::service::result_stream(call, vec![Ok(wire::schema_data(&Schema::empty(), self.memory())?)]);
        };
        let schema = wire::plan_schema(cursor.schema(), self.memory()).map_err(|error| call.error(error))?;
        let initial = cursor.delivery_grant().await.map(DeliveryGrant::from).map_err(status)?;
        let (headers, cutoff) = call.delivery_headers(&initial, true)?;
        let service = self.clone();
        let stream: Output<FlightData> = Box::pin(async_stream::try_stream! {
            let _call = call;
            let schema_data = wire::schema_data(&schema, service.memory())?;
            _call.handoff(initial, cutoff)?;
            yield schema_data;
            let mut encoder = match wire::Encoder::new(&schema, service.memory()) { Ok(encoder) => encoder, Err(error) => { cursor.record_consumer_error(); Err(error)?; unreachable!() } };
            loop {
                read.admit(&service, &_call).await?;
                let batch = cursor.encode_next_batch(|batch| {
                    let batch = rtdb_columnar::conform_batch(batch.clone(), &schema, service.memory()).map_err(status)?;
                    encoder.declared_batch(&batch, service.memory())
                });
                let encoded = _call.cancellation.run_until_cancelled(within(read.deadline, async { batch.await.map_err(status) }))
                    .await.ok_or_else(cancelled)??;
                let encoded = match encoded.transpose() {
                    Ok(Some(encoded)) => encoded,
                    Ok(None) => break,
                    Err(error) => { cursor.record_consumer_error(); Err(error)?; unreachable!() },
                };
                read.admit(&service, &_call).await?;
                for data in encoded {
                    {
                        let grant = cursor.delivery_grant().await.map(DeliveryGrant::from).map_err(status)?;
                        _call.handoff(grant, cutoff)?;
                    }
                    yield data;
                }
            }
        });
        let mut response = Response::new(stream); *response.metadata_mut() = headers; Ok(response)
    }
}

async fn execute_inspection(native: &mut NativeSession<NativeSessionService<Node>>, statement: &ControlStatement, token: &CancellationToken) -> Result<QueryCursor, Status> {
    let output = Box::pin(native.execute_control_with(statement, &[], token, ControlExecutionOptions {
        frontend: ControlFrontend::FlightSql, implicit_transaction: false,
    })).await.map_err(status)?;
    let ControlResult::Rows(cursor) = output else { return Err(invalid_ticket()); };
    Ok(cursor)
}

fn clock_cursor(context: Arc<QueryContext>) -> Result<QueryCursor, Status> {
    let reservation = context.memory.reserve(8192).map_err(status)?;
    let timezone = Some(context.timezone.clone());
    let unit = TimeUnit::Microsecond;
    let ty = LogicalType::Scalar(ScalarType::Timestamp { unit, timezone: timezone.clone() });
    let field = Binder::default().field("clock_time", None, ty).map_err(status)?;
    let schema = rtdb_plan::Schema::new(vec![field]).map_err(status)?;
    let value = Value::Timestamp { value: context.current_time.as_micros().map_err(status)?.0, unit, timezone };
    QueryCursor::from_rows(schema, vec![vec![value]], context, reservation).map_err(status)
}

async fn execute_control_update(native: &mut NativeSession<NativeSessionService<Node>>, control: &ControlStatement, arguments: Option<&SqlArguments>, token: &CancellationToken, memory: &Arc<rtdb_columnar::MemoryBudget>) -> Result<(), Status> {
    let options = ControlExecutionOptions { frontend: ControlFrontend::FlightSql, implicit_transaction: false };
    let result = if let Some(arguments) = arguments && let Some(page) = arguments.first_arrow_page() {
        let params = ControlArguments::from_arrow(page, arguments.execution_types(), memory).map_err(status)?;
        Box::pin(native.execute_control_arrow_with(control, Some(&params), token, options)).await
    } else {
        let params = arguments.and_then(|arguments| arguments.rows().next()).transpose().map_err(status)?;
        Box::pin(native.execute_control_with(control, params.as_deref().unwrap_or_default(), token, options)).await
    };
    match result.map_err(status)? {
        ControlResult::Command { .. } => Ok(()),
        _ => Err(invalid("Statement is not supported by Flight SQL executeUpdate")),
    }
}

async fn execute_prepared_update(native: &mut NativeSession<NativeSessionService<Node>>, prepared: &PreparedSql, arguments: Option<SqlArguments>, reuse_plan: bool) -> Result<(), Status> {
    if !prepared.is_dml() { return Err(not_an_update()); }
    let operation = if reuse_plan {
        prepared.schedule_dml(arguments)
    } else {
        prepared.dml_operation(arguments).map(Into::into)
    }.map_err(status)?;
    if let Some(result) = Box::pin(native.state_mut().execute_scheduled_operation(operation)).await.map_err(status)? {
        if let Some(error) = result.error() { return Err(status(error.clone())); }
    }
    Ok(())
}

fn not_an_update() -> Status { status(Anomaly::incorrect("xtdb.adbc/not-an-update", "not an update")) }

pub(crate) fn options(native: &NativeSession<NativeSessionService<Node>>) -> rtdb_sql::PrepareOptions { rtdb_sql::PrepareOptions { search_path: native.state().parameter("search_path").unwrap_or("public").split(',').map(|name| name.trim().trim_matches('"').to_owned()).collect(), ..Default::default() } }
