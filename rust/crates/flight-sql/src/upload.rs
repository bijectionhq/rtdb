use std::sync::Arc;
use arrow_flight::{FlightData, PutResult, sql::{Command, CommandStatementIngest, CommandStatementUpdate, DoPutUpdateResult}};
use prost::Message;
use rtdb_columnar::{FundedBatch, arguments::{ARGUMENT_ROWS, require_one_row}};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_session::{IngestDocuments, PreparedSql, PutDocuments, UploadedSqlArguments};
use rtdb_value::{ending::WriteState, error::Anomaly, id::TableRef};
use tonic::{Response, Status, Streaming};
use rtdb_grpc::status::{after_committed_rows, cancelled, invalid, flight_unsupported as unsupported, with_write};
use rtdb_wire::grpc::anomaly as status;
use rtdb_grpc::arrow as wire;
use crate::{service::{Call, Output, Service, command, result_stream}, ticket::FlightReadHints};

struct UploadFrame {
    data: FlightData,
    _transport: Arc<MemoryReservation>,
}

impl UploadFrame {
    fn admit(data: FlightData, memory: &Arc<MemoryBudget>) -> Result<Self, Status> {
        let transport = memory.reserve(wire::add(data.encoded_len(), 8192)?).map_err(status)?;
        Ok(Self { data, _transport: transport })
    }

    fn command_bytes(&self) -> Result<&[u8], Status> {
        let descriptor = self.data.flight_descriptor.as_ref().ok_or_else(|| invalid("Flight upload has no descriptor"))?;
        Ok(&descriptor.cmd)
    }
}

fn decode_upload_command(bytes: &[u8], memory: &Arc<MemoryBudget>) -> Result<(Arc<MemoryReservation>, Command), Status> {
    let charge = memory.reserve(wire::add(wire::mul(bytes.len(), 32)?, 8192)?).map_err(status)?;
    Ok((charge, command(bytes)?))
}

fn owned(grant: &mut Arc<MemoryReservation>) -> Result<&mut MemoryReservation, Status> {
    Arc::get_mut(grant).ok_or_else(|| Status::internal("An upload command's memory grant is shared"))
}

struct Upload { input: Streaming<FlightData>, first: Option<UploadFrame>, decoder: wire::Decoder, service: Service }
impl Upload {
    async fn next(&mut self) -> Result<Option<FundedBatch>, Status> {
        loop {
            let UploadFrame { data, _transport } = match self.first.take() {
                Some(frame) => frame,
                None => {
                    if rtdb_effects::buggify!("flight_sql::upload_backpressure") {
                        rtdb_effects::yield_now().await;
                    }
                    let Some(data) = self.input.message().await? else { return Ok(None); };
                    UploadFrame::admit(data, self.service.memory())?
                }
            };
            if let Some(batch) = self.decoder.decode(data)? { return Ok(Some(batch)); }
        }
    }
    async fn all_arguments(&mut self) -> Result<Option<UploadedSqlArguments>, Status> {
        let mut arguments: Option<UploadedSqlArguments> = None;
        while let Some(batch) = self.next().await? {
            if batch.as_record_batch().num_columns() == 0 { return Ok(None); }
            let next = UploadedSqlArguments::from_arrow(batch, self.service.memory()).map_err(status)?;
            match &mut arguments { Some(arguments) => arguments.append(next).map_err(status)?, None => arguments = Some(next) }
        }
        if arguments.is_none() {
            if let Some(batch) = self.decoder.empty_batch() {
                arguments = Some(UploadedSqlArguments::from_arrow(batch, self.service.memory()).map_err(status)?);
            }
        }
        Ok(arguments)
    }
    /// The arguments that a prepared query keeps until `GetFlightInfo` runs it.
    /// They are one batch, and one row unless the statement `writes`: what is not kept would be lost in silence.
    async fn query_arguments(&mut self, writes: bool) -> Result<Option<FundedBatch>, Status> {
        let mut kept: Option<FundedBatch> = None;
        while let Some(batch) = self.next().await? {
            if batch.num_columns() == 0 { return Ok(None); }
            let held = kept.as_ref().map_or(0, FundedBatch::num_rows);
            if writes && held != 0 && batch.num_rows() != 0 {
                return Err(status(Anomaly::from_code(
                    ARGUMENT_ROWS,
                    "A prepared statement that GetFlightInfo runs takes its arguments in one Arrow batch; DoPut with CommandPreparedStatementUpdate takes several",
                )));
            }
            if !writes && batch.num_rows() != 0 { require_one_row(held.saturating_add(batch.num_rows())).map_err(status)?; }
            if held == 0 { kept = Some(batch); }
        }
        Ok(kept.or_else(|| self.decoder.empty_batch()))
    }
}
impl Service {
    pub(crate) async fn upload(&self, call: Call, hints: FlightReadHints, mut input: Streaming<FlightData>) -> Result<Response<Output<PutResult>>, Status> {
        // The rows of the batches that a bulk load outside a transaction has committed.
        let mut committed = None;
        let work = async {
            let first = input.message().await?.ok_or_else(|| invalid("Flight upload has no command"))?;
            let first = UploadFrame::admit(first, self.memory())?;
            let bytes = first.command_bytes()?;
            let command_bytes = bytes.len();
            let (mut charge, command) = decode_upload_command(bytes, call.memory())?;
            // The hints of a query have no effect on a write. A query that only uploads its arguments may carry them.
            if !matches!(command, Command::CommandPreparedStatementQuery(_)) { hints.reject_for_dml()?; }
            let mut upload = Upload { input, first: Some(first), decoder: wire::Decoder::new(Arc::clone(self.memory())), service: self.clone() };
            match command {
                Command::CommandStatementUpdate(CommandStatementUpdate { query, transaction_id }) => {
                    self.require_writable()?;
                    drop(upload.first.take());
                    let retained = wire::add(128, query.capacity())?;
                    let grant = owned(&mut charge)?;
                    // A decoded transaction ID can share the protobuf Any payload's backing.
                    grant.settle_to(wire::add(retained, transaction_id.as_ref().map_or(0, |_| command_bytes))?).map_err(status)?;
                    let connection = self.tx_or_session(&call, transaction_id.as_ref()).await?;
                    drop(transaction_id);
                    grant.settle_to(retained).map_err(status)?;
                    Box::pin(self.execute_update(&connection, &query, None)).await?; Ok(update_ack(-1))
                }
                Command::CommandPreparedStatementQuery(command) => {
                    let prepared = self.prepared(&call, &command.prepared_statement_handle)?;
                    drop(command);
                    drop(charge);
                    let params = upload.query_arguments(prepared.plan.as_ref().is_some_and(PreparedSql::is_dml)).await?
                        .map(|batch| wire::BoundParameters::new(batch, self.memory())).transpose()?;
                    *prepared.params() = params; Ok(Vec::new())
                }
                Command::CommandPreparedStatementUpdate(command) => {
                    self.require_writable()?;
                    let prepared = self.prepared(&call, &command.prepared_statement_handle)?;
                    drop(command);
                    drop(charge);
                    let arguments = upload.all_arguments().await?;
                    let connection = self.scoped(&call, &prepared.scope).await?;
                    Box::pin(self.execute_prepared_upload(&connection, &prepared.sql, prepared.plan.as_ref(), arguments)).await?;
                    Ok(update_ack(-1))
                }
                Command::CommandStatementIngest(mut command) => {
                    self.require_writable()?;
                    validate_ingest(&command, &call.database)?;
                    let (schema, table) = (command.schema.take(), std::mem::take(&mut command.table));
                    let transaction_id = command.transaction_id.take();
                    drop(command);
                    let retained = wire::add(128, wire::mul(wire::add(schema.as_ref().map_or(0, String::capacity), table.capacity())?, 2)?)?;
                    let grant = owned(&mut charge)?;
                    grant.settle_to(wire::add(retained, transaction_id.as_ref().map_or(0, |_| command_bytes))?).map_err(status)?;
                    let connection = self.tx_or_session(&call, transaction_id.as_ref()).await?;
                    drop(transaction_id);
                    grant.settle_to(retained).map_err(status)?;
                    let mut native = connection.borrow().await?;
                    let schema = schema.unwrap_or_else(|| rtdb_session::written_schema(native.state().settings().search_path()).to_owned());
                    grant.settle_to(wire::add(128, wire::mul(wire::add(schema.capacity(), table.capacity())?, 2)?)?).map_err(status)?;
                    let table = TableRef::new(schema, table);
                    // Outside a transaction every batch commits by itself.
                    let mut rows = 0u64;
                    while let Some(batch) = upload.next().await? {
                        rows = rows.checked_add(batch.as_record_batch().num_rows() as u64).ok_or_else(|| invalid("Flight upload has too many rows"))?;
                        let documents = IngestDocuments::from_flight(&batch, self.memory()).map_err(status)?;
                        let operation = PutDocuments::arrow(table.clone(), documents);
                        if rtdb_effects::buggify!("flight_sql::delay_ingest_batch") {
                            rtdb_effects::yield_now().await;
                        }
                        if let Some(result) = Box::pin(native.state_mut().put_documents(operation)).await.map_err(status)? {
                            if let Some(error) = result.error() { return Err(status(error.clone())); }
                            committed = Some(rows);
                        }
                    }
                    Ok(update_ack(i64::try_from(rows).unwrap_or(-1)))
                }
                _ => Err(unsupported()),
            }
        };
        let result = call.cancellation.run_until_cancelled(work).await.ok_or_else(|| with_write(cancelled(), WriteState::MaybeHeld)).and_then(|result| result);
        let result = result.map_err(|error| call.error(match committed { Some(rows) => after_committed_rows(error, rows), None => error }))?;
        result_stream(call, result)
    }
}

#[test]
fn a_large_upload_header_uses_transport_bytes_without_inflating_the_command_grant() {
    use arrow_flight::{FlightDescriptor, sql::{CommandPreparedStatementQuery, ProstMessageExt}};
    use bytes::Bytes;

    let handle = Bytes::from_static(b"prepared");
    let bytes = CommandPreparedStatementQuery { prepared_statement_handle: handle.clone() }.as_any().encode_to_vec();
    let command_bound = 8192 + 32 * bytes.len();
    let data = FlightData {
        flight_descriptor: Some(FlightDescriptor::new_cmd(bytes)),
        data_header: vec![0; 256 << 10].into(),
        ..Default::default()
    };
    let frame_bound = 8192 + data.encoded_len();
    let memory = MemoryBudget::new(frame_bound + command_bound);
    let frame = UploadFrame::admit(data, &memory).unwrap();
    let (charge, command) = decode_upload_command(frame.command_bytes().unwrap(), &memory).unwrap();
    let Command::CommandPreparedStatementQuery(command) = command else { panic!("expected prepared query") };
    assert_eq!(command.prepared_statement_handle, handle);
    assert_eq!(memory.used_bytes(), frame_bound + command_bound);

    drop(command);
    drop(charge);
    assert_eq!(memory.used_bytes(), frame_bound);
    drop(frame);
    assert_eq!(memory.used_bytes(), 0);
}

/// -1 is a count that is not known. A SQL write does not tell the rows that it touched.
fn update_ack(record_count: i64) -> Vec<Result<PutResult, Status>> { vec![Ok(PutResult { app_metadata: DoPutUpdateResult { record_count }.encode_to_vec().into() })] }
fn validate_ingest(command: &CommandStatementIngest, database: &str) -> Result<crate::ingest::IngestMode, Status> {
    let mode = crate::ingest::IngestMode::from_options(command.table_definition_options)?;
    if let Some(catalog) = command.catalog.as_deref().filter(|catalog| !catalog.is_empty() && *catalog != database) {
        return Err(invalid(format!("Bulk ingest catalog must match the connection catalog (got '{catalog}', connection '{database}')")));
    }
    if command.table.contains('.') {
        return Err(invalid(format!("Bulk ingest table name must not contain '.'; use the schema field for schema-qualified targets (got '{}')", command.table)));
    }
    Ok(mode)
}

#[test]
fn bulk_ingest_decodes_ingest_mode_and_refuses_unsupported_options() {
    use arrow_flight::sql::{TableDefinitionOptions, TableExistsOption, TableNotExistOption};

    let valid = CommandStatementIngest {
        table_definition_options: Some(TableDefinitionOptions {
            if_exists: TableExistsOption::Append as i32,
            if_not_exist: TableNotExistOption::Create as i32,
        }),
        table: "docs".into(),
        catalog: Some("rtdb".into()),
        ..Default::default()
    };
    assert_eq!(validate_ingest(&valid, "rtdb").unwrap(), crate::ingest::IngestMode::AppendOrCreate);
    assert_eq!(
        validate_ingest(&CommandStatementIngest { table: "docs".into(), catalog: Some(String::new()), ..Default::default() }, "rtdb").unwrap(),
        crate::ingest::IngestMode::AppendOrCreate
    );

    let replace_err = validate_ingest(&CommandStatementIngest {
        table_definition_options: Some(TableDefinitionOptions { if_exists: TableExistsOption::Replace as i32, ..Default::default() }),
        table: "docs".into(),
        ..Default::default()
    }, "rtdb").unwrap_err();
    assert_eq!(replace_err.code(), tonic::Code::Unimplemented);

    let fail_err = validate_ingest(&CommandStatementIngest {
        table_definition_options: Some(TableDefinitionOptions { if_not_exist: TableNotExistOption::Fail as i32, ..Default::default() }),
        table: "docs".into(),
        ..Default::default()
    }, "rtdb").unwrap_err();
    assert_eq!(fail_err.code(), tonic::Code::Unimplemented);

    for (command, expected) in [
        (
            CommandStatementIngest { table: "docs".into(), catalog: Some("other".into()), ..Default::default() },
            "Bulk ingest catalog must match the connection catalog (got 'other', connection 'rtdb')",
        ),
        (
            CommandStatementIngest { table: "public.docs".into(), ..Default::default() },
            "Bulk ingest table name must not contain '.'; use the schema field for schema-qualified targets (got 'public.docs')",
        ),
    ] {
        let error = validate_ingest(&command, "rtdb").unwrap_err();
        assert_eq!((error.code(), error.message()), (tonic::Code::InvalidArgument, expected));
    }
}
