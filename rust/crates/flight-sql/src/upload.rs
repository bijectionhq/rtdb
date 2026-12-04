use std::sync::Arc;
use arrow_flight::{FlightData, PutResult, sql::{Command, CommandStatementIngest, CommandStatementUpdate, DoPutUpdateResult, TableExistsOption, TableNotExistOption}};
use prost::Message;
use rtdb_columnar::{MemoryBudget, MemoryReservation, OwnedBatch};
use rtdb_tx::{ArrowDocuments, SqlArguments, TxOp};
use rtdb_types::TableRef;
use tonic::{Response, Status, Streaming};
use rtdb_native_api::flight::error::{cancelled, invalid, status, unsupported};
use rtdb_native_api::flight::wire;
use crate::{service::{Call, Output, Service, command, result_stream}};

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

struct Upload { input: Streaming<FlightData>, first: Option<UploadFrame>, decoder: wire::Decoder, service: Service }
impl Upload {
    async fn next(&mut self) -> Result<Option<OwnedBatch>, Status> {
        loop {
            let UploadFrame { data, _transport } = match self.first.take() {
                Some(frame) => frame,
                None => {
                    let Some(data) = self.input.message().await? else { return Ok(None); };
                    UploadFrame::admit(data, self.service.memory())?
                }
            };
            if let Some(batch) = self.decoder.decode(data)? { return Ok(Some(batch)); }
        }
    }
    async fn all_arguments(&mut self) -> Result<Option<SqlArguments>, Status> {
        let mut arguments: Option<SqlArguments> = None;
        while let Some(batch) = self.next().await? {
            if batch.batch().num_columns() == 0 { return Ok(None); }
            let next = SqlArguments::from_arrow(batch, self.service.memory()).map_err(status)?;
            match &mut arguments { Some(arguments) => arguments.append(next).map_err(status)?, None => arguments = Some(next) }
        }
        if arguments.is_none() {
            if let Some(batch) = self.decoder.empty_batch()? {
                arguments = Some(SqlArguments::from_arrow(batch, self.service.memory()).map_err(status)?);
            }
        }
        Ok(arguments)
    }
}
impl Service {
    pub async fn upload(&self, call: Call, mut input: Streaming<FlightData>) -> Result<Response<Output<PutResult>>, Status> {
        let work = async {
            let first = input.message().await?.ok_or_else(|| invalid("Flight upload has no command"))?;
            let first = UploadFrame::admit(first, self.memory())?;
            let bytes = first.command_bytes()?;
            let command_bytes = bytes.len();
            let (mut charge, command) = decode_upload_command(bytes, call.memory())?;
            let mut upload = Upload { input, first: Some(first), decoder: wire::Decoder::new(Arc::clone(self.memory())), service: self.clone() };
            match command {
                Command::CommandStatementUpdate(CommandStatementUpdate { query, transaction_id }) => {
                    drop(upload.first.take());
                    let retained = wire::add(128, query.capacity())?;
                    let grant = Arc::get_mut(&mut charge).expect("upload command owns its grant");
                    // A decoded transaction ID can share the protobuf Any payload's backing.
                    grant.shrink_to(wire::add(retained, transaction_id.as_ref().map_or(0, |_| command_bytes))?).map_err(status)?;
                    let connection = self.tx_or_session(&call, transaction_id.as_ref()).await?;
                    drop(transaction_id);
                    grant.shrink_to(retained).map_err(status)?;
                    Box::pin(self.execute_update(&connection, &query, None)).await?; Ok(update_ack())
                }
                Command::CommandPreparedStatementQuery(command) => {
                    let prepared = self.prepared(&call, &command.prepared_statement_handle)?;
                    drop(command);
                    drop(charge);
                    let params = match upload.next().await? {
                        Some(batch) if batch.batch().num_columns() != 0 => Some(wire::BoundParameters::new(batch, self.memory())?),
                        Some(_) => None,
                        None => upload.decoder.empty_batch()?
                            .map(|batch| wire::BoundParameters::new(batch, self.memory())).transpose()?,
                    };
                    *prepared.params.lock().expect("prepared parameters lock") = params; Ok(Vec::new())
                }
                Command::CommandPreparedStatementUpdate(command) => {
                    let prepared = self.prepared(&call, &command.prepared_statement_handle)?;
                    drop(command);
                    drop(charge);
                    let arguments = upload.all_arguments().await?;
                    let connection = self.scoped(&call, &prepared.scope).await?;
                    Box::pin(self.execute_prepared_upload(&connection, &prepared.sql, prepared.plan.as_ref(), arguments)).await?;
                    Ok(update_ack())
                }
                Command::CommandStatementIngest(mut command) => {
                    validate_ingest(&command, &call.database)?;
                    let table = TableRef::new(command.schema.take().unwrap_or_else(|| "public".to_owned()), std::mem::take(&mut command.table));
                    let transaction_id = command.transaction_id.take();
                    drop(command);
                    let retained = wire::add(128, wire::mul(wire::add(table.schema.capacity(), table.table.capacity())?, 2)?)?;
                    let grant = Arc::get_mut(&mut charge).expect("upload command owns its grant");
                    grant.shrink_to(wire::add(retained, transaction_id.as_ref().map_or(0, |_| command_bytes))?).map_err(status)?;
                    let connection = self.tx_or_session(&call, transaction_id.as_ref()).await?;
                    drop(transaction_id);
                    grant.shrink_to(retained).map_err(status)?;
                    let mut native = connection.borrow().await?;
                    while let Some(batch) = upload.next().await? {
                        let documents = match ArrowDocuments::from_batch(&batch, self.memory()).map_err(status)? {
                            Some(documents) => documents,
                            None => {
                                let Some(documents) = ArrowDocuments::from_ingest_batch(&batch, self.memory()).map_err(status)? else { continue; };
                                documents
                            }
                        };
                        let operation = TxOp::PutArrowDocs { table: table.clone(), documents };
                        if let Some(result) = Box::pin(native.state_mut().execute_operation(operation)).await.map_err(status)? { if let Some(error) = result.error() { return Err(status(error.clone())); } }
                    }
                    Ok(update_ack())
                }
                _ => Err(unsupported()),
            }
        };
        let result = call.cancellation.run_until_cancelled(work).await.ok_or_else(cancelled).and_then(|result| result).map_err(|error| call.error(error))?;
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

fn update_ack() -> Vec<Result<PutResult, Status>> { vec![Ok(PutResult { app_metadata: DoPutUpdateResult { record_count: -1 }.encode_to_vec().into() })] }
fn validate_ingest(command: &CommandStatementIngest, database: &str) -> Result<(), Status> {
    if let Some(options) = command.table_definition_options {
        if options.if_exists != TableExistsOption::Unspecified as i32 && options.if_exists != TableExistsOption::Append as i32 {
            let got = TableExistsOption::try_from(options.if_exists)
                .map(|option| std::borrow::Cow::Borrowed(option.as_str_name()))
                .unwrap_or_else(|_| std::borrow::Cow::Owned(options.if_exists.to_string()));
            return Err(invalid(format!("Bulk ingest only supports append-on-exists for now (got {got})")));
        }
        if options.if_not_exist != TableNotExistOption::Unspecified as i32 && options.if_not_exist != TableNotExistOption::Create as i32 {
            let got = TableNotExistOption::try_from(options.if_not_exist)
                .map(|option| std::borrow::Cow::Borrowed(option.as_str_name()))
                .unwrap_or_else(|_| std::borrow::Cow::Owned(options.if_not_exist.to_string()));
            return Err(invalid(format!("Bulk ingest cannot honour fail-if-not-exist: XTDB auto-creates tables on insert (got {got})")));
        }
    }
    if let Some(catalog) = command.catalog.as_deref().filter(|catalog| !catalog.is_empty() && *catalog != database) {
        return Err(invalid(format!("Bulk ingest catalog must match the connection catalog (got '{catalog}', connection '{database}')")));
    }
    if command.table.contains('.') {
        return Err(invalid(format!("Bulk ingest table name must not contain '.'; use the schema field for schema-qualified targets (got '{}')", command.table)));
    }
    Ok(())
}

#[test]
fn bulk_ingest_validation_messages_match_xtdb() {
    use arrow_flight::sql::TableDefinitionOptions;

    let valid = CommandStatementIngest {
        table_definition_options: Some(TableDefinitionOptions {
            if_exists: TableExistsOption::Append as i32,
            if_not_exist: TableNotExistOption::Create as i32,
        }),
        table: "docs".into(),
        catalog: Some("xtdb".into()),
        ..Default::default()
    };
    validate_ingest(&valid, "xtdb").unwrap();
    validate_ingest(&CommandStatementIngest { table: "docs".into(), catalog: Some(String::new()), ..Default::default() }, "xtdb").unwrap();

    for (command, expected) in [
        (
            CommandStatementIngest {
                table_definition_options: Some(TableDefinitionOptions { if_exists: TableExistsOption::Replace as i32, ..Default::default() }),
                table: "docs".into(),
                ..Default::default()
            },
            "Bulk ingest only supports append-on-exists for now (got TABLE_EXISTS_OPTION_REPLACE)",
        ),
        (
            CommandStatementIngest {
                table_definition_options: Some(TableDefinitionOptions { if_not_exist: TableNotExistOption::Fail as i32, ..Default::default() }),
                table: "docs".into(),
                ..Default::default()
            },
            "Bulk ingest cannot honour fail-if-not-exist: XTDB auto-creates tables on insert (got TABLE_NOT_EXIST_OPTION_FAIL)",
        ),
        (
            CommandStatementIngest { table: "docs".into(), catalog: Some("other".into()), ..Default::default() },
            "Bulk ingest catalog must match the connection catalog (got 'other', connection 'xtdb')",
        ),
        (
            CommandStatementIngest { table: "public.docs".into(), ..Default::default() },
            "Bulk ingest table name must not contain '.'; use the schema field for schema-qualified targets (got 'public.docs')",
        ),
    ] {
        let error = validate_ingest(&command, "xtdb").unwrap_err();
        assert_eq!((error.code(), error.message()), (tonic::Code::InvalidArgument, expected));
    }
}
