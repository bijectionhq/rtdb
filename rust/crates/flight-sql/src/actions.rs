use rtdb_session::{node_runtime::registry::{Leased, Lookup}};
use std::{collections::BTreeMap, sync::Arc};
use arrow_flight::{Action, Result as ActionResult, sql::{Any, ActionBeginTransactionRequest, ActionBeginTransactionResult, ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest, ActionEndTransactionRequest, EndTransaction, ProstMessageExt}};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use prost::Message;
use rtdb_session::connection::LastSubmittedTx;
use tonic::{Response, Status};
use uuid::Uuid;
use rtdb_native_api::flight::error::{arrow, cancelled, invalid, status, unsupported};
use rtdb_native_api::flight::wire;
use rtdb_format::diagnostics::JsonAnomaly;
use rtdb_value::error::Anomaly;
use crate::{protocol, service::{CLOSE_SESSION, Call, Output, Service, found, action_result_stream}, state::{ConnectionResource, Prepared, PreparedScope, Transaction}, ticket};

/// The commit outcome's `error` field: the anomaly's plain JSON projection, with no XTDB keys.
fn outcome_error(error: &Anomaly) -> Result<serde_json::Value, Status> {
    serde_json::to_value(JsonAnomaly::from(error)).map_err(|error| Status::internal(error.to_string()))
}
fn outcome_error_bound(error: &Anomaly) -> Result<usize, Status> {
    let text = wire::add(error.code.len(), error.message.as_deref().map_or(0, str::len))?;
    let mut bytes = wire::add(4096, wire::mul(text, 16)?)?;
    for (key, value) in &error.context { bytes = wire::add(bytes, wire::add(wire::mul(key.len(), 16)?, json_bound(value)?)?)?; }
    Ok(bytes)
}
fn json_bound(value: &serde_json::Value) -> Result<usize, Status> {
    match value {
        serde_json::Value::String(value) => wire::add(256, wire::mul(value.len(), 16)?),
        serde_json::Value::Array(values) => values.iter().try_fold(256, |bytes, value| wire::add(bytes, json_bound(value)?)),
        serde_json::Value::Object(values) => values.iter().try_fold(256, |bytes, (key, value)| wire::add(bytes, wire::add(wire::mul(key.len(), 16)?, json_bound(value)?)?)),
        _ => Ok(256),
    }
}

impl Service {
    pub async fn action(&self, call: Call, action: Action) -> Result<Response<Output<ActionResult>>, Status> {
        if call.session.fresh_replica && action.r#type != CLOSE_SESSION {
            return Err(call.error(Status::permission_denied("The fresh Flight route only admits reads and release of their holds")));
        }
        let work = Box::pin(async {
            match action.r#type.as_str() {
                "BeginTransaction" => {
                    let _: ActionBeginTransactionRequest = unpack(&action.body)?;
                    let shared = rtdb_budget::future::boxed(|| self.connection(&call, &call.database)).await?;
                    let shared = shared.borrow().await?;
                    let mut native = call.session.open_native(&call.database, &self.0.node)?;
                    native.state_mut().set_await_token(shared.state().effective_await_token().map(str::to_owned)).map_err(status)?;
                    native.state_mut().set_timezone(shared.state().effective_timezone()).map_err(status)?;
                    native.state_mut().set_auto_commit(false).await.map_err(status)?;
                    let handle = Bytes::copy_from_slice(Uuid::new_v4().as_bytes());
                    let tx = Arc::new(Transaction::new(call.session.owner(), ConnectionResource::new(native), self.memory().reserve(512).map_err(status)?));
                    self.0.transactions.insert(handle.clone(), tx, self.0.transport.transaction_idle_timeout, self.0.transport.transaction_idle_timeout, false, 16).map_err(status)?;
                    Ok(vec![Ok(packed(&ActionBeginTransactionResult { transaction_id: handle }, self)?)])
                }
                "EndTransaction" => {
                    let request: ActionEndTransactionRequest = unpack(&action.body)?;
                    let tx = self.claim_transaction(&call, &request.transaction_id)?;
                    let mut native = tx.connection.borrow().await?;
                    if request.action == EndTransaction::Commit as i32 { native.state_mut().commit().await.map_err(status)?; } else { native.state_mut().rollback().map_err(status)?; }
                    drop(native); tx.close(); Ok(Vec::new())
                }
                "xtdb.CommitTransaction" => {
                    let tx = self.claim_transaction(&call, &action.body)?;
                    let mut native = tx.connection.borrow().await?;
                    let committed = native.state_mut().commit().await;
                    let mut results = Vec::new();
                    if let Some(last) = native.state().last_submitted() {
                        let error_bound = match last { LastSubmittedTx::Executed(tx) => tx.error().map(outcome_error_bound).transpose()?.unwrap_or(0), _ => 0 };
                        let await_token = native.state().last_submitted_await_token();
                        let bound = wire::add(error_bound, wire::add(8192, wire::mul(await_token.map_or(0, str::len), 16)?)?)?;
                        let _scratch = self.memory().reserve(bound).map_err(status)?;
                        let (tx_id, time, committed, error) = match last {
                            LastSubmittedTx::Submitted(tx) => (tx.tx_id.0, None, None, None),
                            LastSubmittedTx::Executed(tx) => (tx.tx_key().tx_id.0, Some(ticket::timestamp(tx.tx_key().system_time)?), Some(tx.committed()), tx.error().map(outcome_error).transpose()?),
                        };
                        let value = serde_json::json!({ "txId": tx_id, "systemTime": time, "committed": committed, "error": error, "awaitToken": await_token });
                        let bytes = serde_json::to_vec(&value).map_err(arrow)?;
                        let charge = self.memory().reserve(bytes.capacity()).map_err(status)?;
                        results.push(Ok(ActionResult { body: wire::retain(bytes, charge) }));
                    }
                    if let Err(error) = committed { results.push(Err(status(error))); }
                    drop(native); tx.close(); Ok(results)
                }
                "CreatePreparedStatement" => {
                    let request: ActionCreatePreparedStatementRequest = unpack(&action.body)?;
                    let connection = rtdb_budget::future::boxed(|| self.tx_or_session(&call, request.transaction_id.as_ref())).await?;
                    let shape = rtdb_budget::future::boxed(|| self.prepare_shape(connection, &request.query)).await?;
                    let scope = request.transaction_id.map_or_else(|| PreparedScope::Session(call.database.clone()), PreparedScope::Transaction);
                    let charge = self.memory().reserve(wire::add(request.query.capacity(), wire::add(call.database.len(), 1024)?)?).map_err(status)?;
                    let prepared = Arc::new(Prepared::new(call.session.owner(), request.query, shape.plan, scope, charge));
                    let handle = Bytes::copy_from_slice(Uuid::new_v4().as_bytes());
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
                                Some(protocol::OptionValue::String(value)) => { if rtdb_budget::future::boxed(|| self.admit_database(&value)).await? { call.session.select_catalog(Some(value))?; None } else { Some(2) } }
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
        let plaintext = rtdb_cell::database_handle::delivery::AnswerRead::new(Arc::clone(call.memory()), call.monotonic(), call.wall());
        let replies = call.cancellation.run_until_cancelled(work).await
            .ok_or_else(cancelled).and_then(|result| result).map_err(|error| call.error(error))?;
        self.publish();
        action_result_stream(call, replies, plaintext).await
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
