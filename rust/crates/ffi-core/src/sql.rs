//! The SQL slots of the table: sessions, operations and statements of an ephemeral database.
//!
//! # Safety
//! The callers of these functions keep the contract that `lib.rs` states for the whole table.

mod settings;

use std::sync::Arc;
use arrow_array::ffi::FFI_ArrowArray;
use arrow_schema::ffi::FFI_ArrowSchema;
use prost::Message as _;
use rtdb_value::{ending::WriteState, error::Result};
use crate::{
    RtdbSlice, add, arrow, bytes, call, cancelled, cancelled_at, closed, fault::Fault, handles::{self, Handle, Reply}, input, invalid,
    message, output, statement, text, wire,
};

/// The most that the result of a commit takes, with the reason of an abort.
const COMMIT_RESULT_BYTES: usize = 16 << 10;

/// The result of a commit as the caller reads it.
fn commit_result(result: rtdb_session::session::CommitResult) -> wire::CommitResult {
    use rtdb_session::session::CommitResult;
    use wire::commit_result::Outcome;

    match result {
        CommitResult::NoTransaction => wire::CommitResult { outcome: Outcome::NoTransaction.into(), ..Default::default() },
        CommitResult::Submitted(tx) => {
            wire::CommitResult { outcome: Outcome::Submitted.into(), tx_id: Some(tx.tx_id().0), ..Default::default() }
        }
        CommitResult::Executed(tx) => {
            let key = tx.tx_key();
            let outcome = if tx.committed() { Outcome::Committed } else { Outcome::Aborted };
            let error = tx.error().map(|error| {
                let Fault { status, anomaly, .. } = error.clone().into();
                handles::told(status, &anomaly, Default::default())
            });
            let mut told = wire::CommitResult {
                outcome: outcome.into(), tx_id: Some(key.tx_id.0), system_time_micros: Some(key.system_time.0), error,
            };
            if told.encoded_len() > COMMIT_RESULT_BYTES { told.error = Some(handles::untold()); }
            told
        }
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn session_open(
    database: u64, name: RtdbSlice, application_name: RtdbSlice, out: *mut u64, error: *mut u64,
) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let out = output(out)?.write(0);
            let database = handles.database(database)?;
            *out = database.0.reads(|| {
                let db_name = bytes(name).and_then(text)?;
                let app_name = bytes(application_name).and_then(text)?;
                if db_name.is_empty() {
                    return Err(invalid("session_open requires a non-empty database name").into());
                }
                if app_name.is_empty() {
                    return Err(invalid("session_open requires a non-empty application_name").into());
                }
                crate::region::blocking_caller()?;
                // The process owns the database, so whoever calls is its owner.
                let principal = rtdb_trust::principal::Principal::embedded_owner(database.0.memory())?;
                let session = database.0.node().session(database.0.catalog(db_name)?, principal)?;
                let session = statement::SessionHandle::new(Arc::clone(&database.0), session, db_name, app_name)?;
                Ok(handles.insert(Handle::Session(session))?)
            })?;
            Ok(())
        })
    }
}

/// Applies typed `rtdb.session.v1.Settings` and/or `rtdb.session.v1.TxnCharacteristics` protobuf bytes.
#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn session_configure(
    session: u64, operation: u64, settings: RtdbSlice, characteristics: RtdbSlice, error: *mut u64,
) -> i32 {
    use rtdb_session::session::{
        AccessSettings, OptionUpdate, ReadOnlySettings, ReadWriteSettings, TransactionSettings, TransactionStatus,
    };
    use rtdb_session::txn::TxnCharacteristics;

    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let session = handles.session(session)?;
            session.region.reads(|| {
                let running = session.region.calls().enter(&handles.cancellation(operation, &session)?, &session, None);
                let token = running.token().clone();
                let settings_bytes = bytes(settings)?;
                let txn_bytes = bytes(characteristics)?;
                let _budget = session.region.memory().reserve(add(add(settings_bytes.len(), txn_bytes.len())?, 4096)?)?;

                let wire_settings: Option<rtdb_wire::session::v1::Settings> = if settings_bytes.is_empty() && settings.data.is_null() {
                    None
                } else {
                    Some(
                        rtdb_wire::session::v1::Settings::decode(settings_bytes)
                            .map_err(|cause| invalid(format!("Malformed rtdb.session.v1.Settings: {cause}")))?,
                    )
                };
                let txn_characteristics = if txn_bytes.is_empty() && characteristics.data.is_null() {
                    None
                } else {
                    let wire = rtdb_wire::session::v1::TxnCharacteristics::decode(txn_bytes)
                        .map_err(|cause| invalid(format!("Malformed rtdb.session.v1.TxnCharacteristics: {cause}")))?;
                    Some(settings::characteristics(wire)?)
                };

                let target_catalog = wire_settings
                    .as_ref()
                    .and_then(|s| s.database.as_deref())
                    .map(|db| session.region.catalog(db).map(str::to_owned))
                    .transpose()?;

                let update = wire_settings.map(settings::update).transpose()?;

                let session_handle = Arc::clone(&session);
                Ok(session.region.run(move || async move {
                    let mut native = session_handle.session().await?;
                    token
                        .run_until_cancelled(async {
                            native.state().revalidate().await?;
                            if let Some(update) = update {
                                // The session applies the whole message or refuses it and changes nothing.
                                native.state_mut().apply_settings(update, target_catalog)?;
                            }
                            if let Some(characteristics) = txn_characteristics {
                                // The session holds the transaction's characteristics and refuses a late change itself.
                                let access = match characteristics {
                                    TxnCharacteristics::ReadOnly => AccessSettings::ReadOnly(ReadOnlySettings::default()),
                                    TxnCharacteristics::ReadWrite { key } => {
                                        AccessSettings::ReadWrite(ReadWriteSettings { key, ..ReadWriteSettings::default() })
                                    }
                                };
                                let tx_settings = TransactionSettings { access: Some(access), timezone: OptionUpdate::Unchanged };
                                if native.state().status() == TransactionStatus::Idle {
                                    native.state_mut().begin_with(tx_settings)?;
                                } else {
                                    native.state_mut().set_transaction(tx_settings)?;
                                }
                            }
                            Ok(())
                        })
                        .await
                        .ok_or_else(cancelled)?
                })?)
            })
        })
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn session_driver_info(session: u64, out: *mut u64, error: *mut u64) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let out = output(out)?.write(0);
            let session = handles.session(session)?;
            session.region.reads(|| {
                session.ensure_open()?;
                let info = rtdb_session::metadata::DriverInfo::default();
                *out = message(handles, &wire::DriverInfo {
                    server_name: info.server_name.to_string(),
                    server_version: info.server_version.to_string(),
                    sql_version: info.sql_version.to_string(),
                    identifier_quote: info.identifier_quote.to_string(),
                    read_only: info.read_only,
                    supports_transactions: info.supports_transactions,
                    supports_ddl: info.supports_ddl,
                }, session.region.memory(), session.region.standing())?;
                Ok(())
            })
        })
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn operation_new(session: u64, out: *mut u64, error: *mut u64) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let out = output(out)?.write(0);
            let session = handles.session(session)?;
            session.region.reads(|| {
                if session.cancellation.is_cancelled() {
                    return Err(closed().into());
                }
                let reservation = session.region.memory().reserve(std::mem::size_of::<handles::OperationToken>() + 256)?;
                let token = session.cancellation.child_token();
                *out = handles.insert(Handle::Cancellation(Arc::new(handles::OperationToken {
                    token,
                    session: Arc::clone(&session),
                    _reservation: reservation,
                })))?;
                Ok(())
            })
        })
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn session_action(session: u64, operation: u64, action: u32, error: *mut u64) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let session = handles.session(session)?;
            let running = session.region.calls().enter(&handles.cancellation(operation, &session)?, &session, None);
            let token = running.token().clone();
            let commits = matches!(action, 1 | 3 | 5 | 6);
            let work = || act(&session, token, action, if commits { WriteState::MaybeHeld } else { WriteState::NotSent });
            if commits { session.region.writes(work) } else { session.region.reads(|| Ok(work()?)) }
        })
    }
}

/// Runs one action of a session. `write` is where a cancelled one leaves its write.
fn act(session: &Arc<statement::SessionHandle>, token: tokio_util::sync::CancellationToken, action: u32, write: WriteState) -> Result<()> {
    // Nothing has been sent yet.
    if token.is_cancelled() { return Err(cancelled()); }
    let session_handle = Arc::clone(session);
    session.region.run(move || async move {
        let mut state = session_handle.session().await?;
        let time = matches!(action, 1 | 3 | 5 | 6).then(|| state.state_mut().begin_statement());
        let work = async {
            token
                .run_until_cancelled(async {
                    state.state().revalidate().await?;
                    match action {
                        0 => state.state_mut().set_auto_commit(false).await?,
                        1 => state.state_mut().set_auto_commit(true).await?,
                        2 => state.state_mut().begin()?,
                        3 => {
                            state.state_mut().commit().await?;
                        }
                        4 => state.state_mut().rollback()?,
                        5 | 6 => {
                            let mode = if action == 5 {
                                rtdb_schema_vocab::control_modes::CommitMode::Sync
                            } else {
                                rtdb_schema_vocab::control_modes::CommitMode::Async
                            };
                            state.state_mut().commit_tx(Some(mode)).await?.applied()?;
                        }
                        7 => state.state_mut().rollback_tx()?,
                        _ => return Err(invalid("Unknown session action")),
                    }
                    Ok(())
                })
                .await
                .ok_or_else(|| cancelled_at(write))?
        };
        match time {
            Some(time) => statement::timed(&time, work).await,
            None => work.await,
        }
    })
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn session_commit_result(
    session: u64, operation: u64, asynchronous: u32, out: *mut u64, error: *mut u64,
) -> i32 {
    use rtdb_schema_vocab::control_modes::CommitMode;

    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let out = output(out)?.write(0);
            let mode = match asynchronous {
                0 => CommitMode::Sync,
                1 => CommitMode::Async,
                _ => return Err(invalid("Commit mode must be 0 (sync) or 1 (async)").into()),
            };
            let session = handles.session(session)?;
            let running = session.region.calls().enter(&handles.cancellation(operation, &session)?, &session, None);
            let token = running.token().clone();
            let session_handle = Arc::clone(&session);
            let reply = Reply::reserve(handles, COMMIT_RESULT_BYTES, session.region.memory(), session.region.standing())?;
            *out = session.region.writes(|| {
                if token.is_cancelled() { return Err(cancelled()); }
                let result = session.region.run(move || async move {
                    let mut state = session_handle.session().await?;
                    let time = state.state_mut().begin_statement();
                    statement::timed(&time, async {
                        token
                            .run_until_cancelled(state.state_mut().commit_tx(Some(mode)))
                            .await
                            .ok_or_else(|| cancelled_at(WriteState::MaybeHeld))?
                    }).await
                })?;
                reply.give(&commit_result(result)).map_err(|lost| lost.with_write(WriteState::MaybeHeld))
            })?;
            Ok(())
        })
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn statement_new(
    session: u64, source: RtdbSlice, bulk: u32, out: *mut u64, error: *mut u64,
) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let out = output(out)?.write(0);
            if bulk > 1 {
                return Err(invalid("Only CREATE_APPEND bulk ingest is supported").into());
            }
            let session = handles.session(session)?;
            session.region.reads(|| {
                let statement = statement::StatementHandle::new(Arc::clone(&session), bytes(source).and_then(text)?, bulk == 1)?;
                *out = handles.insert(Handle::Statement(statement))?;
                Ok(())
            })
        })
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn statement_set_sql(statement: u64, source: RtdbSlice, error: *mut u64) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let statement = handles.statement(statement)?;
            statement.session.region.reads(|| Ok(statement.replace_source(bytes(source).and_then(text)?, false)?))
        })
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn statement_prepare(statement: u64, operation: u64, error: *mut u64) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let statement = handles.statement(statement)?;
            let running = statement.enter(operation)?;
            statement.session.region.reads(|| Ok(statement.prepare(running.token())?))
        })
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn statement_bind(
    statement: u64, array: *const FFI_ArrowArray, schema: *const FFI_ArrowSchema, error: *mut u64,
) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let statement = handles.statement(statement)?;
            statement.session.region.reads(|| {
                let rows = arrow::import_arguments(input(array)?, input(schema)?, statement.session.region.memory())?;
                Ok(statement.bind(rows)?)
            })
        })
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn statement_bind_retained(
    statement: u64, array: *mut FFI_ArrowArray, schema: *mut FFI_ArrowSchema, error: *mut u64,
) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let statement = handles.statement(statement)?;
            statement.session.region.reads(|| {
                // Both are initialized inputs whose ownership the caller offers to transfer.
                let array = output(array)?.assume_init_mut();
                let schema = output(schema)?.assume_init_mut();
                let rows = arrow::import_retained_arguments(array, schema, statement.session.region.memory())?;
                Ok(statement.bind(rows)?)
            })
        })
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn statement_schema(
    statement: u64, operation: u64, parameters: u32, out: *mut FFI_ArrowSchema, error: *mut u64,
) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let out = output(out)?;
            if arrow::schema_owned(out) { return Err(invalid("Output Arrow schema is still owned").into()); }
            let statement = handles.statement(statement)?;
            let running = statement.enter(operation)?;
            statement.session.region.reads(|| {
                let schema = statement.schema(parameters != 0, running.token())?;
                out.write(arrow::export_schema(&schema.schema, statement.session.region.memory())?);
                Ok(())
            })
        })
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn statement_schema_with_parameters(
    statement: u64, operation: u64, parameters: *const FFI_ArrowSchema, out: *mut FFI_ArrowSchema, error: *mut u64,
) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            if std::ptr::eq(parameters, out) {
                return Err(invalid("Parameter and output schemas must be distinct").into());
            }
            let out = output(out)?;
            if arrow::schema_owned(out) { return Err(invalid("Output Arrow schema is still owned").into()); }
            let parameters = input(parameters)?;
            let statement = handles.statement(statement)?;
            let running = statement.enter(operation)?;
            statement.session.region.reads(|| {
                let memory = statement.session.region.memory();
                let types = arrow::read_parameter_types(parameters, memory)?;
                let schema = statement.schema_with_types(false, Some(types), running.token())?;
                out.write(arrow::export_schema(&schema.schema, memory)?);
                Ok(())
            })
        })
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn statement_query(statement: u64, operation: u64, out: *mut u64, error: *mut u64) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let out = output(out)?.write(0);
            let statement = handles.statement(statement)?;
            let running = statement.enter(operation)?;
            statement.session.region.reads(|| {
                *out = handles.insert(Handle::Cursor(statement.query(running.token())?))?;
                Ok(())
            })
        })
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn statement_update(statement: u64, operation: u64, affected: *mut i64, error: *mut u64) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let affected = output(affected)?.write(-1);
            let statement = handles.statement(statement)?;
            let running = statement.enter(operation)?;
            *affected = statement.session.region.writes(|| statement.update(running.token()))?;
            Ok(())
        })
    }
}
