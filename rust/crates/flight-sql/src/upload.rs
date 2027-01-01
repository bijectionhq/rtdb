use std::sync::Arc;
use arrow_flight::{FlightData, PutResult, sql::{Command, CommandPreparedStatementQuery, CommandPreparedStatementUpdate, CommandStatementIngest, CommandStatementUpdate, DoPutUpdateResult}};
use bytes::Bytes;
use prost::Message;
use rtdb_columnar::{FundedBatch, arguments::{ARGUMENT_ROWS, require_one_row}};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_session::{IngestDocuments, PreparedSql, PutDocuments, StatementTime, UploadedSqlArguments, session::Session};
use {rtdb_value::{ending::WriteState, error::Anomaly}, rtdb_storage_encoding::id::TableRef};
use tonic::{Response, Status, Streaming};
use rtdb_grpc::flight::unsupported;
use rtdb_grpc::status::{after_committed_rows, cancelled, invalid, with_write};
use rtdb_wire::grpc::anomaly as status;
use rtdb_grpc::flight::arrow as wire;
use crate::{service::{Call, Output, Service, command, result_stream}, ticket::FlightReadHints};

#[path = "upload_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod upload_step;

use upload_step::{acknowledged, binds_nothing, command_charge, is_foreign_catalog, loses_arguments, names_charge, query_charge, replaces_kept, rows_to_admit, shared_charge, total_rows, transport_charge};

/// A size that `upload_step` answers, refused where no length holds it.
fn allocation(bytes: Option<usize>) -> Result<usize, Status> {
    bytes.ok_or_else(|| invalid("Flight allocation size overflow"))
}

struct UploadFrame {
    data: FlightData,
    transport: Arc<MemoryReservation>,
}

impl UploadFrame {
    fn admit(data: FlightData, memory: &Arc<MemoryBudget>) -> Result<Self, Status> {
        let transport = memory.reserve(allocation(transport_charge(data.encoded_len()))?).map_err(status)?;
        Ok(Self { data, transport })
    }

    fn take_command(&mut self) -> Result<Bytes, Status> {
        let descriptor = self.data.flight_descriptor.take().ok_or_else(|| invalid("Flight upload has no descriptor"))?;
        // A transaction ID can outlive the rest of the first frame and still point into its allocation.
        Ok(wire::retain(descriptor.cmd, Arc::clone(&self.transport)))
    }
}

fn decode_upload_command(bytes: Bytes, memory: &Arc<MemoryBudget>) -> Result<(Arc<MemoryReservation>, Command), Status> {
    let charge = memory.reserve(allocation(command_charge(bytes.len()))?).map_err(status)?;
    Ok((charge, command(bytes)?))
}

fn owned(grant: &mut Arc<MemoryReservation>) -> Result<&mut MemoryReservation, Status> {
    Arc::get_mut(grant).ok_or_else(|| Status::internal("An upload command's memory grant is shared"))
}

struct Upload<'a> {
    input: &'a mut Streaming<FlightData>,
    first: Option<UploadFrame>,
    decoder: wire::Decoder,
    memory: &'a Arc<MemoryBudget>,
}

impl<'a> Upload<'a> {
    fn new(input: &'a mut Streaming<FlightData>, first: UploadFrame, memory: &'a Arc<MemoryBudget>) -> Self {
        Self { input, first: Some(first), decoder: wire::Decoder::new(Arc::clone(memory)), memory }
    }

    async fn next(&mut self) -> Result<Option<FundedBatch>, Status> {
        while let Some(UploadFrame { data, transport: _transport }) = self.next_frame().await? {
            if let Some(batch) = self.decoder.decode(data)? { return Ok(Some(batch)); }
        }
        Ok(None)
    }
    /// The frame that came with the command, and then each one that the stream brings.
    async fn next_frame(&mut self) -> Result<Option<UploadFrame>, Status> {
        if let Some(frame) = self.first.take() { return Ok(Some(frame)); }
        if rtdb_buggify::buggify!("flight_sql::upload_backpressure") {
            rtdb_effects::yield_now().await;
        }
        let Some(data) = self.input.message().await? else { return Ok(None); };
        UploadFrame::admit(data, self.memory).map(Some)
    }
    /// Only the admitted arguments follow the write into the session queue.
    async fn all_arguments(mut self) -> Result<Option<UploadedSqlArguments>, Status> {
        let mut arguments: Option<UploadedSqlArguments> = None;
        while let Some(batch) = self.next().await? {
            if binds_nothing(batch.as_record_batch().num_columns()) { return Ok(None); }
            let next = UploadedSqlArguments::from_arrow(batch, self.memory).map_err(status)?;
            arguments = Some(joined_arguments(arguments, next)?);
        }
        match arguments {
            Some(arguments) => Ok(Some(arguments)),
            None => self.described_arguments(),
        }
    }
    /// The arguments of an upload that has a schema and no batch.
    fn described_arguments(&self) -> Result<Option<UploadedSqlArguments>, Status> {
        self.decoder.empty_batch()
            .map(|batch| UploadedSqlArguments::from_arrow(batch, self.memory)).transpose().map_err(status)
    }
    /// The arguments that a prepared query keeps until `GetFlightInfo` runs it.
    /// They are one batch, and one row unless the statement `writes`: what is not kept would be lost in silence.
    async fn query_arguments(mut self, writes: bool) -> Result<Option<FundedBatch>, Status> {
        let mut kept: Option<FundedBatch> = None;
        while let Some(batch) = self.next().await? {
            if binds_nothing(batch.num_columns()) { return Ok(None); }
            let held = kept.as_ref().map_or(0, FundedBatch::num_rows);
            check_kept_rows(writes, held, batch.num_rows())?;
            if replaces_kept(held) { kept = Some(batch); }
        }
        Ok(kept.or_else(|| self.decoder.empty_batch()))
    }
}

/// Refuses a batch of `more` rows that `held` rows leave no place for.
fn check_kept_rows(writes: bool, held: usize, more: usize) -> Result<(), Status> {
    if loses_arguments(writes, held, more) {
        return Err(status(Anomaly::from_code(
            ARGUMENT_ROWS,
            "A prepared statement that GetFlightInfo runs takes its arguments in one Arrow batch; DoPut with CommandPreparedStatementUpdate takes several",
        )));
    }
    if let Some(rows) = rows_to_admit(writes, held, more) { require_one_row(rows).map_err(status)?; }
    Ok(())
}

fn joined_arguments(held: Option<UploadedSqlArguments>, next: UploadedSqlArguments) -> Result<UploadedSqlArguments, Status> {
    let Some(mut held) = held else { return Ok(next); };
    held.append(next).map_err(status)?;
    Ok(held)
}

/// Documents own their normalized columns. Release the input descriptors and any replaced buffers before submission.
fn ingest_operation(table: &TableRef, batch: FundedBatch, memory: &Arc<MemoryBudget>) -> Result<PutDocuments, Status> {
    let documents = IngestDocuments::from_flight(&batch, memory).map_err(status)?;
    Ok(PutDocuments::arrow(table.clone(), documents))
}

/// Writes one batch of a bulk load, and tells whether it has committed by itself.
async fn put_batch(native: &mut Session, operation: PutDocuments) -> Result<bool, Status> {
    let Some(result) = Box::pin(native.state_mut().put_documents(operation)).await.map_err(status)? else { return Ok(false); };
    if let Some(error) = result.error() { return Err(status(error.clone())); }
    Ok(true)
}

/// The schema that a bulk load names, or the one that the session writes to.
fn target_schema(named: Option<String>, native: &Session) -> String {
    named.unwrap_or_else(|| rtdb_session::written_schema(native.state().settings().search_path()).to_owned())
}

impl Service {
    pub(crate) async fn upload(&self, call: Call, hints: FlightReadHints, input: Streaming<FlightData>) -> Result<Response<Output<PutResult>>, Status> {
        // The rows of the batches that a bulk load outside a transaction has committed.
        let mut committed = None;
        let work = self.run_upload(&call, hints, input, &mut committed);
        let result = call.cancellation.run_until_cancelled(work).await.ok_or_else(|| with_write(cancelled(), WriteState::MaybeHeld)).and_then(|result| result);
        let result = result.map_err(|error| call.error(match committed { Some(rows) => after_committed_rows(error, rows), None => error }))?;
        result_stream(call, result.into_iter().map(Ok))
    }

    async fn run_upload(
        &self, call: &Call, hints: FlightReadHints, mut input: Streaming<FlightData>, committed: &mut Option<u64>,
    ) -> Result<Option<PutResult>, Status> {
        let first = input.message().await?.ok_or_else(|| invalid("Flight upload has no command"))?;
        let mut first = UploadFrame::admit(first, self.memory())?;
        let bytes = first.take_command()?;
        let command_bytes = bytes.len();
        let (charge, command) = decode_upload_command(bytes, call.memory())?;
        // The hints of a query have no effect on a write. A query that only uploads its arguments may carry them.
        if !matches!(command, Command::CommandPreparedStatementQuery(_)) { hints.reject_for_dml()?; }
        let upload = Upload::new(&mut input, first, self.memory());
        self.run_command(call, upload, charge, command_bytes, command, committed).await
    }

    async fn run_command(
        &self, call: &Call, upload: Upload<'_>, charge: Arc<MemoryReservation>, command_bytes: usize, command: Command, committed: &mut Option<u64>,
    ) -> Result<Option<PutResult>, Status> {
        match command {
            Command::CommandStatementUpdate(command) => self.upload_statement(call, upload, charge, command_bytes, command).await,
            Command::CommandPreparedStatementQuery(command) => self.upload_query_arguments(call, upload, charge, command).await,
            Command::CommandPreparedStatementUpdate(command) => self.upload_prepared_update(call, upload, charge, command).await,
            Command::CommandStatementIngest(command) => self.upload_ingest(call, upload, charge, command_bytes, command, committed).await,
            _ => Err(unsupported()),
        }
    }

    async fn upload_statement(
        &self, call: &Call, upload: Upload<'_>, mut charge: Arc<MemoryReservation>, command_bytes: usize, command: CommandStatementUpdate,
    ) -> Result<Option<PutResult>, Status> {
        let CommandStatementUpdate { query, transaction_id } = command;
        self.require_writable()?;
        drop(upload);
        let retained = allocation(query_charge(query.capacity()))?;
        let grant = owned(&mut charge)?;
        // A decoded transaction ID can share the protobuf Any payload's backing.
        grant.settle_to(allocation(shared_charge(retained, transaction_id.is_some(), command_bytes))?).map_err(status)?;
        let connection = self.tx_or_session(call, transaction_id.as_ref()).await?;
        drop(transaction_id);
        grant.settle_to(retained).map_err(status)?;
        Box::pin(self.execute_update(&connection, &query, None)).await?;
        Ok(Some(update_ack(-1)))
    }

    async fn upload_query_arguments(
        &self, call: &Call, upload: Upload<'_>, charge: Arc<MemoryReservation>, command: CommandPreparedStatementQuery,
    ) -> Result<Option<PutResult>, Status> {
        let prepared = self.prepared(call, &command.prepared_statement_handle)?;
        drop(command);
        drop(charge);
        let params = upload.query_arguments(prepared.plan.as_ref().is_some_and(PreparedSql::is_dml)).await?
            .map(|batch| wire::BoundParameters::new(batch, self.memory())).transpose()?;
        *prepared.params() = params;
        Ok(None)
    }

    async fn upload_prepared_update(
        &self, call: &Call, upload: Upload<'_>, charge: Arc<MemoryReservation>, command: CommandPreparedStatementUpdate,
    ) -> Result<Option<PutResult>, Status> {
        self.require_writable()?;
        let prepared = self.prepared(call, &command.prepared_statement_handle)?;
        drop(command);
        drop(charge);
        let arguments = upload.all_arguments().await?;
        let connection = self.scoped(call, &prepared.scope).await?;
        Box::pin(self.execute_prepared_upload(&connection, &prepared.sql, prepared.plan.as_ref(), arguments)).await?;
        Ok(Some(update_ack(-1)))
    }

    async fn upload_ingest(
        &self, call: &Call, mut upload: Upload<'_>, mut charge: Arc<MemoryReservation>, command_bytes: usize,
        mut command: CommandStatementIngest, committed: &mut Option<u64>,
    ) -> Result<Option<PutResult>, Status> {
        self.require_writable()?;
        validate_ingest(&command, &call.database)?;
        let (schema, table) = (command.schema.take(), std::mem::take(&mut command.table));
        let transaction_id = command.transaction_id.take();
        drop(command);
        let retained = allocation(names_charge(schema.as_ref().map_or(0, String::capacity), table.capacity()))?;
        let grant = owned(&mut charge)?;
        grant.settle_to(allocation(shared_charge(retained, transaction_id.is_some(), command_bytes))?).map_err(status)?;
        let connection = self.tx_or_session(call, transaction_id.as_ref()).await?;
        drop(transaction_id);
        grant.settle_to(retained).map_err(status)?;
        let mut native = connection.borrow().await?;
        let time = native.state_mut().begin_statement();
        let schema = target_schema(schema, &native);
        grant.settle_to(allocation(names_charge(schema.capacity(), table.capacity()))?).map_err(status)?;
        let rows = time.run_retold_with(
            crate::execute::retold_status,
            self.ingest_batches(&mut native, &mut upload, &TableRef::new(schema, table), committed, &time),
        ).await?;
        Ok(Some(update_ack(acknowledged(rows))))
    }

    /// Writes each batch of a bulk load and answers the rows of all. Outside a transaction every batch commits by itself.
    async fn ingest_batches(
        &self, native: &mut Session, upload: &mut Upload<'_>, table: &TableRef, committed: &mut Option<u64>, time: &StatementTime,
    ) -> Result<u64, Status> {
        let mut rows = 0u64;
        let work = time.child_token();
        while let Some(batch) = work.run_until_cancelled(upload.next()).await.ok_or_else(cancelled)?? {
            time.check().map_err(status)?;
            rows = total_rows(rows, batch.as_record_batch().num_rows() as u64).ok_or_else(|| invalid("Flight upload has too many rows"))?;
            let operation = ingest_operation(table, batch, self.memory())?;
            if rtdb_buggify::buggify!("flight_sql::delay_ingest_batch") {
                rtdb_effects::yield_now().await;
            }
            if put_batch(native, operation).await? { *committed = Some(rows); }
        }
        Ok(rows)
    }
}

#[cfg(test)]
#[tokio::test]
async fn described_arguments_release_the_frame_and_decoder_before_binding() {
    use arrow_schema::{DataType, Field, Schema};

    let schema = Schema::new(vec![Field::new("x", DataType::Int64, true)]);
    let memory = MemoryBudget::new(1 << 20);
    let first = UploadFrame::admit(wire::schema_data(&schema, &memory).unwrap(), &memory).unwrap();
    let codec = tonic_prost::ProstDecoder::<FlightData>::new(Default::default());
    let mut input = Streaming::new_request(codec, tonic::body::Body::empty(), None, None);
    let upload = Upload::new(&mut input, first, &memory);
    let kept = upload.query_arguments(false).await.unwrap().unwrap();
    assert_eq!(kept.num_rows(), 0);
    assert_eq!(kept.as_record_batch().schema_ref().as_ref(), &schema);
    assert_eq!(memory.used_bytes(), kept.schema_reservation().unwrap().bytes());
    drop(kept);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn ingest_keeps_the_id_column_but_releases_the_replaced_all_null_array_before_submission() {
    use arrow_schema::{DataType, Field, Schema};
    use rtdb_budget::credit::Credit;
    use rtdb_columnar::{FundedColumnBuilder, FundedInt64Builder};

    let memory = MemoryBudget::new(1 << 20);
    let schema = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Int64, false),
        Field::new("empty", DataType::Int64, true),
    ]));
    let credit = Credit::with_chunk(&memory, 0);
    let mut ids = FundedInt64Builder::new(&credit);
    let mut empty = FundedInt64Builder::new(&credit);
    ids.append_slice(&[1, 2, 3]).unwrap();
    empty.append_nulls(3).unwrap();
    let batch = FundedBatch::from_columns(schema, vec![ids.finish().unwrap(), empty.finish().unwrap()], 3).unwrap()
        .with_schema_reservation(memory.reserve(1024).unwrap());
    drop(credit);
    let id = Arc::downgrade(batch.as_record_batch().column(0));
    let replaced = Arc::downgrade(batch.as_record_batch().column(1));
    let descriptors = Arc::downgrade(batch.schema_reservation().unwrap());
    let operation = ingest_operation(&TableRef::new("public", "docs"), batch, &memory).unwrap();
    assert!(id.upgrade().is_some());
    assert!(replaced.upgrade().is_none());
    assert!(descriptors.upgrade().is_none());
    assert!(memory.used_bytes() > 0);
    drop(operation);
    assert!(id.upgrade().is_none());
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn an_upload_transaction_holds_the_shared_frame_until_its_last_slice_drops() {
    use arrow_flight::{FlightDescriptor, sql::ProstMessageExt};

    let update = CommandStatementUpdate { query: "delete from docs".into(), transaction_id: Some(Bytes::from_static(b"transaction")) };
    let data = FlightData {
        flight_descriptor: Some(FlightDescriptor::new_cmd(update.as_any().encode_to_vec())),
        data_body: vec![0; 128 << 10].into(),
        ..Default::default()
    };
    let input = Bytes::from(data.encode_to_vec());
    let range = input.as_ptr_range();
    let held = input.len() + 8192;
    let memory = MemoryBudget::new(1 << 20);
    let mut frame = UploadFrame::admit(FlightData::decode(input).unwrap(), &memory).unwrap();
    let (charge, command) = decode_upload_command(frame.take_command().unwrap(), &memory).unwrap();
    assert!(frame.take_command().is_err());
    let Command::CommandStatementUpdate(command) = command else { panic!("expected update") };
    let transaction = command.transaction_id.unwrap();
    assert!(range.contains(&transaction.as_ptr()));
    drop((command.query, charge, frame));
    assert_eq!(memory.used_bytes(), held);
    drop(transaction);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn a_large_upload_header_uses_transport_bytes_without_inflating_the_command_grant() {
    use arrow_flight::{FlightDescriptor, sql::ProstMessageExt};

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
    let mut frame = UploadFrame::admit(data, &memory).unwrap();
    let (charge, command) = decode_upload_command(frame.take_command().unwrap(), &memory).unwrap();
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
fn update_ack(record_count: i64) -> PutResult {
    PutResult { app_metadata: DoPutUpdateResult { record_count }.encode_to_vec().into() }
}

#[test]
fn an_update_acknowledges_the_count_even_when_unknown_or_zero() {
    for record_count in [-1, 0, 1, i64::MAX] {
        let reply = update_ack(record_count);
        assert_eq!(DoPutUpdateResult::decode(reply.app_metadata).unwrap().record_count, record_count);
    }
}

fn validate_ingest(command: &CommandStatementIngest, database: &str) -> Result<crate::ingest::IngestMode, Status> {
    let mode = crate::ingest::IngestMode::from_options(command.table_definition_options)?;
    if let Some(catalog) = command.catalog.as_deref().filter(|catalog| is_foreign_catalog(catalog.is_empty(), *catalog == database)) {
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
