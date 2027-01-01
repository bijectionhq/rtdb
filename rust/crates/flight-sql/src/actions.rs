use rtdb_session::{node_runtime::registry::{Leased, Lookup}, settings::ToldSettings};
use std::{collections::BTreeMap, sync::Arc};
use arrow_flight::{Action, Result as ActionResult, sql::{Any, ActionBeginTransactionRequest, ActionBeginTransactionResult, ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest, ActionEndTransactionRequest, ProstMessageExt}};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use prost::Message;
use rtdb_budget::memory::MemoryBudget;
use tonic::{Response, Status};
use rtdb_grpc::flight::{arrow_error as arrow, unsupported};
use rtdb_grpc::status::{cancelled, invalid, with_write};
use rtdb_wire::grpc::anomaly as status;
use rtdb_value::ending::WriteState;
use rtdb_grpc::flight::arrow as wire;
use crate::{execute::Shape, flight_step::{self, EndTxAction, SessionOptionKind}, protocol, service::{CLOSE_SESSION, Call, Output, Service, found, result_stream}, state::{ConnectionResource, Prepared, PreparedScope, Transaction}};

#[path = "action_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod action_step;

impl Service {
    pub async fn action(&self, call: Call, action: Action) -> Result<Response<Output<ActionResult>>, Status> {
        let work = Box::pin(self.answer(&call, &action));
        let reply = call.cancellation.run_until_cancelled(work).await
            .ok_or_else(|| with_write(cancelled(), WriteState::MaybeHeld)).and_then(|result| result).map_err(|error| call.error(error))?;
        self.publish();
        result_stream(call, reply.into_iter().map(Ok))
    }

    async fn answer(&self, call: &Call, action: &Action) -> Result<Option<ActionResult>, Status> {
        let body = &action.body;
        match action.r#type.as_str() {
            "BeginTransaction" => self.begin_transaction(call, body).await,
            "EndTransaction" => self.end_transaction(call, body).await,
            "CreatePreparedStatement" => self.create_prepared(call, body).await,
            "ClosePreparedStatement" => self.close_prepared(call, body),
            name => self.answer_session(call, name, body).await,
        }
    }

    /// The actions on the session itself, which hold no handle.
    async fn answer_session(&self, call: &Call, name: &str, body: &[u8]) -> Result<Option<ActionResult>, Status> {
        match name {
            "GetSessionOptions" => self.get_options(call, body).await,
            "SetSessionOptions" => self.set_options(call, body).await,
            CLOSE_SESSION => end_session(call, body).await,
            _ => Err(unsupported()),
        }
    }

    async fn begin_transaction(&self, call: &Call, body: &Bytes) -> Result<Option<ActionResult>, Status> {
        self.require_writable()?;
        let _: ActionBeginTransactionRequest = unpack(body)?;
        let place = self.lease_place(&call.session.caller.principal)?;
        let shared = rtdb_budget::future::boxed(|| self.connection(call, &call.database)).await?;
        let mut shared = shared.borrow().await?;
        let context = shared.state_mut().handed_context().await.map_err(status)?;
        let mut native = call.session.open_native(&call.database, &self.0.node)?;
        native.state_mut().restore(context).map_err(status)?;
        native.state_mut().set_auto_commit(false).await.map_err(status)?;
        let handle = Bytes::copy_from_slice(self.0.auth.unguessable()?.as_bytes());
        let since = native.state().told();
        let tx = Arc::new(Transaction::new(call.session.owner(), ConnectionResource::new(native), since, place, self.memory().reserve(512).map_err(status)?));
        self.0.transactions.insert(handle.clone(), tx, self.0.transport.transaction_idle_timeout, self.0.transport.transaction_idle_timeout, false, 16).map_err(status)?;
        pack_as(ActionBeginTransactionResult::type_url(), &ActionBeginTransactionResult { transaction_id: handle }, self.memory()).map(Some)
    }

    async fn end_transaction(&self, call: &Call, body: &Bytes) -> Result<Option<ActionResult>, Status> {
        let request: ActionEndTransactionRequest = unpack(body)?;
        let end = flight_step::end_transaction_action(request.action)
            .ok_or_else(|| invalid("EndTransaction requires Commit or Rollback"))?;
        let tx = self.claim_transaction(call, &request.transaction_id)?;
        let result = self.finish_transaction(call, &tx, end).await;
        tx.close();
        result?;
        Ok(None)
    }

    async fn finish_transaction(&self, call: &Call, tx: &Transaction, end: EndTxAction) -> Result<(), Status> {
        let mut native = tx.connection.borrow().await?;
        match end {
            EndTxAction::Commit => {
                let time = native.state_mut().begin_statement();
                time.run_retold_with(crate::execute::retold_status, async {
                    native.state_mut().commit().await.map(drop).map_err(status)
                }).await?;
                let now = native.state().told();
                drop(native);
                self.keep_settings(call, &tx.since, &now).await
            }
            EndTxAction::Rollback => native.state_mut().rollback().map_err(status),
        }
    }

    async fn create_prepared(&self, call: &Call, body: &Bytes) -> Result<Option<ActionResult>, Status> {
        let request: ActionCreatePreparedStatementRequest = unpack(body)?;
        let shape = self.statement_shape(call, &request).await?;
        let charge = self.memory().reserve(allocation(action_step::prepared_charge(request.query.capacity(), call.database.len()))?).map_err(status)?;
        let scope = prepared_scope(&call.database, request.transaction_id);
        let prepared = Arc::new(Prepared::new(call.session.owner(), request.query, shape.plan, scope, self.lease_place(&call.session.caller.principal)?, charge));
        let handle = Bytes::copy_from_slice(self.0.auth.unguessable()?.as_bytes());
        let reply = self.prepared_reply(&handle, shape.schema.as_ref(), shape.parameters)?;
        self.0.prepared.insert(handle, prepared, self.0.transport.prepared_statement_idle_timeout, self.0.transport.prepared_statement_idle_timeout, false, 16).map_err(status)?;
        Ok(Some(reply))
    }

    async fn statement_shape(&self, call: &Call, request: &ActionCreatePreparedStatementRequest) -> Result<Shape, Status> {
        let hints = crate::ticket::FlightReadHints::default();
        let stateless = call.session.is_stateless_placement();
        if action_step::needs_writer(stateless, request.transaction_id.is_some()) { self.require_writable()?; }
        if stateless {
            return rtdb_budget::future::boxed(|| self.prepare_stateless_shape(call, &request.query, &hints)).await;
        }
        let connection = rtdb_budget::future::boxed(|| self.tx_or_session(call, request.transaction_id.as_ref())).await?;
        rtdb_budget::future::boxed(|| self.prepare_shape(connection, &request.query, &hints)).await
    }

    fn prepared_reply(&self, handle: &Bytes, schema: Option<&wire::OwnedSchema>, count: usize) -> Result<ActionResult, Status> {
        let _parameters = self.memory().reserve(allocation(action_step::parameters_charge(count))?).map_err(status)?;
        let parameters = parameter_schema(count);
        let result = protocol::PreparedResult {
            prepared_statement_handle: handle.clone(),
            dataset_schema: schema.map(|schema| wire::schema_message(schema, self.memory())).transpose()?.unwrap_or_default(),
            parameter_schema: wire::schema_message(&parameters, self.memory())?,
            is_update: action_step::is_update(schema.is_some()),
        };
        pack_as(PREPARED_RESULT, &result, self.memory())
    }

    fn close_prepared(&self, call: &Call, body: &Bytes) -> Result<Option<ActionResult>, Status> {
        let request: ActionClosePreparedStatementRequest = unpack(body)?;
        let handle = &request.prepared_statement_handle;
        let owned = match self.0.prepared.lookup(handle, false) {
            Lookup::Found(prepared) => Some(call.session.owns(&prepared.owner)),
            Lookup::Expired(_) | Lookup::Unknown => None,
        };
        if action_step::may_close(owned) {
            if let Lookup::Found(prepared) = self.0.prepared.take(handle) { prepared.close(); }
        }
        Ok(None)
    }

    async fn get_options(&self, call: &Call, body: &[u8]) -> Result<Option<ActionResult>, Status> {
        protocol::Empty::decode(body).map_err(arrow)?;
        let schema = self.schema(call).await?;
        let values = [("catalog".into(), call.database.clone()), ("schema".into(), schema)].into_iter().map(|(key, value)| (key, protocol::SessionOption { value: Some(protocol::OptionValue::String(value)) })).collect();
        raw(&protocol::SessionOptions { session_options: values }, self).map(Some)
    }

    async fn set_options(&self, call: &Call, body: &[u8]) -> Result<Option<ActionResult>, Status> {
        let request = protocol::SessionOptions::decode(body).map_err(arrow)?;
        let schema = if request.session_options.contains_key("schema") { self.schema(call).await? } else { String::new() };
        let mut errors = BTreeMap::new();
        for (name, value) in request.session_options {
            if let Some(value) = option_error(&name, &value, &call.database, &schema) {
                errors.insert(name, protocol::OptionError { value });
            }
        }
        raw(&protocol::SetOptionsResult { errors }, self).map(Some)
    }

    /// The schema in which a write of the session makes its table where it names none.
    async fn schema(&self, call: &Call) -> Result<String, Status> {
        if call.session.is_stateless_placement() { return Ok("public".into()); }
        let connection = self.connection(call, &call.database).await?;
        let native = connection.borrow().await?;
        Ok(rtdb_session::written_schema(native.state().settings().search_path()).to_owned())
    }

    /// Gives the client's session what its committed transaction set. The transaction stands, so a session that cannot take
    /// the change ends: it would go on with settings that its client has replaced.
    async fn keep_settings(&self, call: &Call, since: &ToldSettings, now: &ToldSettings) -> Result<(), Status> {
        if since.is(now) { return Ok(()); }
        let connection = self.connection(call, &call.database).await.map_err(|error| with_write(error, WriteState::Committed))?;
        let taken = match connection.borrow().await {
            Ok(mut native) => native.state_mut().take_changes(since, now).map_err(status),
            Err(error) => Err(error),
        };
        taken.map_err(|error| { connection.close(); with_write(error, WriteState::Committed) })
    }

    fn claim_transaction(&self, call: &Call, handle: &Bytes) -> Result<Arc<Transaction>, Status> {
        self.transaction(call, handle)?; found(self.0.transactions.take(handle), "transaction")
    }
}
async fn end_session(call: &Call, body: &[u8]) -> Result<Option<ActionResult>, Status> {
    protocol::Empty::decode(body).map_err(arrow)?;
    call.close_session().await;
    if call.minted { return Err(Status::not_found("No session to close")); }
    let result = protocol::CloseResult { status: 1 };
    let charge = call.reserve(allocation(action_step::reply_charge(result.encoded_len()))?)?;
    Ok(Some(ActionResult { body: wire::retain(result.encode_to_vec(), charge) }))
}

/// Why the session refuses an option, by the number of the protocol. `None` where it already has the value.
fn option_error(name: &str, value: &protocol::SessionOption, database: &str, schema: &str) -> Option<i32> {
    let (kind, expected) = match name {
        "catalog" => (SessionOptionKind::Catalog, database),
        "schema" => (SessionOptionKind::Schema, schema),
        _ => (SessionOptionKind::Unknown, ""),
    };
    let text = if let Some(protocol::OptionValue::String(text)) = &value.value { Some((text.as_str() == expected, text.is_empty())) } else { None };
    let (is_string, held, empty) = action_step::option_facts(text);
    flight_step::set_session_option_error(kind, is_string, held, empty)
}

fn allocation(bytes: Option<usize>) -> Result<usize, Status> { bytes.ok_or_else(|| invalid("Flight allocation size overflow")) }

fn unpack<M: ProstMessageExt>(bytes: &Bytes) -> Result<M, Status> {
    let envelope = Any::decode(bytes.clone()).map_err(arrow)?;
    if !envelope.is::<M>() { return Err(invalid("Action body has the wrong protobuf type")); }
    crate::service::decode_value(envelope.value)
}

/// A prepared statement outlives the request, so detach the validated handle from the SQL text and its transport grant.
fn prepared_scope(database: &str, transaction: Option<Bytes>) -> PreparedScope {
    match transaction {
        Some(handle) => PreparedScope::Transaction(Bytes::copy_from_slice(&handle)),
        None => PreparedScope::Session(database.to_owned()),
    }
}

#[test]
fn an_action_shares_its_input_only_until_the_prepared_scope_takes_its_handle() {
    let transaction = Bytes::from_static(b"0123456789abcdef");
    let request = ActionCreatePreparedStatementRequest { query: "x".repeat(4096), transaction_id: Some(transaction.clone()) };
    let bytes = Bytes::from(request.as_any().encode_to_vec());
    let decoded: ActionCreatePreparedStatementRequest = unpack(&bytes).unwrap();
    assert_eq!(decoded, request);
    let handle = decoded.transaction_id.unwrap();
    assert!(bytes.as_ptr_range().contains(&handle.as_ptr()));
    let PreparedScope::Transaction(kept) = prepared_scope("db", Some(handle)) else { panic!("missing transaction") };
    assert_eq!(kept, transaction);
    assert!(!bytes.as_ptr_range().contains(&kept.as_ptr()));
    assert!(unpack::<ActionClosePreparedStatementRequest>(&bytes).is_err());
}

const PREPARED_RESULT: &str = "type.googleapis.com/arrow.flight.protocol.sql.ActionCreatePreparedStatementResult";

fn parameter_schema(count: usize) -> Schema {
    if count == 0 { return Schema::empty(); }
    Schema::new(vec![Arc::new(Field::new("", DataType::Null, true)); count])
}

fn pack_as<M: Message>(type_url: &'static str, value: &M, memory: &Arc<MemoryBudget>) -> Result<ActionResult, Status> {
    let peak = allocation(action_step::envelope_charge(value.encoded_len(), type_url.len()))?;
    let body = crate::service::encode_any(type_url, value, memory, peak)?;
    Ok(ActionResult { body })
}

fn raw<M: Message>(value: &M, service: &Service) -> Result<ActionResult, Status> { let charge = service.memory().reserve(allocation(action_step::reply_charge(value.encoded_len()))?).map_err(status)?; Ok(ActionResult { body: wire::retain(value.encode_to_vec(), charge) }) }

#[test]
fn prepared_parameters_share_one_field_without_changing_the_ipc_schema() {
    let memory = MemoryBudget::new(1 << 20);
    for count in [0, 1, 24] {
        let schema = parameter_schema(count);
        let expected = Schema::new((0..count).map(|_| Field::new("", DataType::Null, true)).collect::<Vec<_>>());
        assert_eq!(schema, expected);
        assert!(schema.fields().iter().all(|field| Arc::ptr_eq(field, &schema.fields()[0])));
        assert_eq!(wire::schema_message(&schema, &memory).unwrap(), wire::schema_message(&expected, &memory).unwrap());
    }
}

#[test]
fn an_action_admits_its_peak_and_retains_only_the_canonical_envelope() {
    for len in [0, 1, 125, 126, 16_384, 65_537] {
        let result = protocol::PreparedResult {
            dataset_schema: vec![42; len].into(),
            parameter_schema: vec![19; len].into(),
            is_update: len == 1,
            ..Default::default()
        };
        let expected = Any { type_url: PREPARED_RESULT.into(), value: result.encode_to_vec().into() }.encode_to_vec();
        let peak = action_step::envelope_charge(result.encoded_len(), PREPARED_RESULT.len()).unwrap();
        let short = MemoryBudget::new(peak - 1);
        assert!(pack_as(PREPARED_RESULT, &result, &short).is_err());
        assert_eq!(short.used_bytes(), 0);
        let memory = MemoryBudget::new(peak);
        let reply = pack_as(PREPARED_RESULT, &result, &memory).unwrap();
        assert_eq!(reply.body.as_ref(), expected);
        assert_eq!(memory.used_bytes(), expected.len() + 128);
        drop(reply);
        assert_eq!(memory.used_bytes(), 0);
    }
}
