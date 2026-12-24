use rtdb_session::{node_runtime::registry::{Leased, Lookup}};
use std::{collections::BTreeMap, sync::Arc};
use arrow_flight::{Action, Result as ActionResult, sql::{Any, ActionBeginTransactionRequest, ActionBeginTransactionResult, ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest, ActionEndTransactionRequest, EndTransaction, ProstMessageExt}};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use prost::Message;
use tonic::{Response, Status};
use uuid::Uuid;
use rtdb_grpc::status::{arrow, cancelled, invalid, flight_unsupported as unsupported, with_write};
use rtdb_wire::grpc::anomaly as status;
use rtdb_value::ending::WriteState;
use rtdb_grpc::arrow as wire;
use crate::{protocol, service::{CLOSE_SESSION, Call, Output, Service, found, action_result_stream}, state::{ConnectionResource, Prepared, PreparedScope, Transaction}};

impl Service {
    pub async fn action(&self, call: Call, action: Action) -> Result<Response<Output<ActionResult>>, Status> {
        let work = Box::pin(async {
            match action.r#type.as_str() {
                "BeginTransaction" => {
                    self.require_writable()?;
                    let _: ActionBeginTransactionRequest = unpack(&action.body)?;
                    let place = self.lease_place(&call.session.caller.principal)?;
                    let shared = rtdb_budget::future::boxed(|| self.connection(&call, &call.database)).await?;
                    let mut shared = shared.borrow().await?;
                    let floor = shared.state_mut().handed_read_floor().await.map_err(status)?;
                    let mut native = call.session.open_native(&call.database, &self.0.node)?;
                    native.state_mut().set_read_floor(floor).map_err(status)?;
                    native.state_mut().set_timezone(shared.state().effective_timezone()).map_err(status)?;
                    native.state_mut().set_auto_commit(false).await.map_err(status)?;
                    let handle = Bytes::copy_from_slice(&rtdb_effects::entropy::random_uuid_bytes());
                    let tx = Arc::new(Transaction::new(call.session.owner(), ConnectionResource::new(native), place, self.memory().reserve(512).map_err(status)?));
                    self.0.transactions.insert(handle.clone(), tx, self.0.transport.transaction_idle_timeout, self.0.transport.transaction_idle_timeout, false, 16).map_err(status)?;
                    Ok(vec![Ok(packed(&ActionBeginTransactionResult { transaction_id: handle }, self)?)])
                }
                "EndTransaction" => {
                    let request: ActionEndTransactionRequest = unpack(&action.body)?;
                    let end = match EndTransaction::try_from(request.action) {
                        Ok(EndTransaction::Commit) => EndTransaction::Commit,
                        Ok(EndTransaction::Rollback) => EndTransaction::Rollback,
                        _ => return Err(invalid("EndTransaction requires Commit or Rollback")),
                    };
                    let tx = self.claim_transaction(&call, &request.transaction_id)?;
                    let result = async {
                        let mut native = tx.connection.borrow().await?;
                        if end == EndTransaction::Commit {
                            native.state_mut().commit().await.map(drop).map_err(status)
                        } else {
                            native.state_mut().rollback().map_err(status)
                        }
                    }.await;
                    tx.close();
                    result?;
                    Ok(Vec::new())
                }
                "CreatePreparedStatement" => {
                    let request: ActionCreatePreparedStatementRequest = unpack(&action.body)?;
                    let default_hints = crate::ticket::FlightReadHints::default();
                    let shape = if call.session.is_stateless_placement() {
                        if request.transaction_id.is_some() {
                            self.require_writable()?;
                        }
                        rtdb_budget::future::boxed(|| self.prepare_stateless_shape(&call, &request.query, &default_hints)).await?
                    } else {
                        let connection = rtdb_budget::future::boxed(|| self.tx_or_session(&call, request.transaction_id.as_ref())).await?;
                        rtdb_budget::future::boxed(|| self.prepare_shape(connection, &request.query, &default_hints)).await?
                    };
                    let scope = request.transaction_id.map_or_else(|| PreparedScope::Session(call.database.clone()), PreparedScope::Transaction);
                    let charge = self.memory().reserve(wire::add(request.query.capacity(), wire::add(call.database.len(), 1024)?)?).map_err(status)?;
                    let prepared = Arc::new(Prepared::new(call.session.owner(), request.query, shape.plan, scope, self.lease_place(&call.session.caller.principal)?, charge));
                    let handle = Bytes::copy_from_slice(&rtdb_effects::entropy::random_uuid_bytes());
                    let _parameters = self.memory().reserve(wire::add(wire::mul(shape.parameters, 1024)?, 4096)?).map_err(status)?;
                    let parameters = Schema::new((0..shape.parameters).map(|_| Field::new("", DataType::Null, true)).collect::<Vec<_>>());
                    let result = protocol::PreparedResult { prepared_statement_handle: handle.clone(), dataset_schema: shape.schema.as_ref().map(|schema| wire::schema_message(schema, self.memory())).transpose()?.unwrap_or_default(), parameter_schema: wire::schema_message(&parameters, self.memory())?, is_update: shape.schema.is_none() };
                    let bytes = pack_as("type.googleapis.com/arrow.flight.protocol.sql.ActionCreatePreparedStatementResult", &result, self)?;
                    self.0.prepared.insert(handle, prepared, self.0.transport.prepared_statement_idle_timeout, self.0.transport.prepared_statement_idle_timeout, false, 16).map_err(status)?;
                    Ok(vec![Ok(bytes)])
                }
                "ClosePreparedStatement" => {
                    let request: ActionClosePreparedStatementRequest = unpack(&action.body)?;
                    if let Lookup::Found(prepared) = self.0.prepared.lookup(&request.prepared_statement_handle, false) { if call.session.owns(&prepared.owner) { if let Lookup::Found(prepared) = self.0.prepared.take(&request.prepared_statement_handle) { prepared.close(); } } }
                    Ok(Vec::new())
                }
                "GetSessionOptions" => {
                    protocol::Empty::decode(action.body.as_ref()).map_err(arrow)?;
                    let values = [("catalog".into(), call.database.clone()), ("schema".into(), "public".into())].into_iter().map(|(key, value)| (key, protocol::SessionOption { value: Some(protocol::OptionValue::String(value)) })).collect();
                    Ok(vec![Ok(raw(&protocol::SessionOptions { session_options: values }, self)?)])
                }
                "SetSessionOptions" => {
                    let request = protocol::SessionOptions::decode(action.body.as_ref()).map_err(arrow)?; let mut errors = BTreeMap::new();
                    for (name, value) in request.session_options {
                        let error = match name.as_str() {
                            "catalog" if call.session.placed_database().is_some() => {
                                if matches!(value.value, Some(protocol::OptionValue::String(value)) if value.is_empty() || value == call.database) { None } else { Some(2) }
                            }
                            "catalog" => match value.value {
                                Some(protocol::OptionValue::String(value)) if value.is_empty() => { call.session.select_catalog(None)?; None }
                                Some(protocol::OptionValue::String(value)) if self.admits_catalog(&call, &value)? => {
                                    call.session.select_catalog(Some(value))?;
                                    None
                                }
                                _ => Some(2),
                            },
                            "schema" => if matches!(value.value, Some(protocol::OptionValue::String(value)) if value == "public") { None } else { Some(2) },
                            _ => Some(1),
                        };
                        if let Some(value) = error { errors.insert(name, protocol::OptionError { value }); }
                    }
                    Ok(vec![Ok(raw(&protocol::SetOptionsResult { errors }, self)?)])
                }
                CLOSE_SESSION => {
                    protocol::Empty::decode(action.body.as_ref()).map_err(arrow)?;
                    call.close_session().await;
                    if call.minted { return Err(Status::not_found("No session to close")); }
                    let result = protocol::CloseResult { status: 1 };
                    let charge = call.reserve(wire::add(result.encoded_len(), 256)?)?;
                    Ok(vec![Ok(ActionResult { body: wire::retain(result.encode_to_vec(), charge) })])
                }
                _ => Err(unsupported()),
            }
        });
        let replies = call.cancellation.run_until_cancelled(work).await
            .ok_or_else(|| with_write(cancelled(), WriteState::MaybeHeld)).and_then(|result| result).map_err(|error| call.error(error))?;
        self.publish();
        action_result_stream(call, replies)
    }

    fn claim_transaction(&self, call: &Call, handle: &Bytes) -> Result<Arc<Transaction>, Status> {
        self.transaction(call, handle)?; found(self.0.transactions.take(handle), "transaction")
    }
}
fn unpack<M: ProstMessageExt>(bytes: &[u8]) -> Result<M, Status> { Any::decode(bytes).map_err(arrow)?.unpack::<M>().map_err(arrow)?.ok_or_else(|| invalid("Action body has the wrong protobuf type")) }
fn packed<M: ProstMessageExt>(value: &M, service: &Service) -> Result<ActionResult, Status> { pack_as(M::type_url(), value, service) }
fn pack_as<M: Message>(type_url: &str, value: &M, service: &Service) -> Result<ActionResult, Status> {
    let charge = service.memory().reserve(wire::add(wire::mul(value.encoded_len(), 3)?, wire::add(type_url.len(), 1024)?)?).map_err(status)?;
    Ok(ActionResult { body: wire::retain(Any { type_url: type_url.into(), value: value.encode_to_vec().into() }.encode_to_vec(), charge) })
}
fn raw<M: Message>(value: &M, service: &Service) -> Result<ActionResult, Status> { let charge = service.memory().reserve(wire::add(value.encoded_len(), 256)?).map_err(status)?; Ok(ActionResult { body: wire::retain(value.encode_to_vec(), charge) }) }
