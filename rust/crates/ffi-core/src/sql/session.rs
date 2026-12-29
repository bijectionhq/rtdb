//! Session operations after the ABI has borrowed the caller's inputs and initialized its outputs.
#![forbid(unsafe_code)]

use std::sync::Arc;
use prost::Message as _;
use rtdb_value::{ending::WriteState, error::Result};
use tokio_util::sync::CancellationToken;
use super::settings;
use crate::{
    add, cancelled, cancelled_at, closed, fault::{Answer, Fault}, handles::{self, Handle, Handles, Reply},
    invalid, message, region::EmbeddedRegion, statement, wire,
};

/// The most that the result of a commit takes, with the reason of an abort.
const COMMIT_RESULT_BYTES: usize = 16 << 10;

/// The result of a commit as the caller reads it.
fn commit_result(result: rtdb_session::session::CommitResult) -> wire::CommitResult {
    use rtdb_session::session::CommitResult;
    use wire::commit_result::Outcome;

    match result {
        CommitResult::NoTransaction => wire::CommitResult { outcome: Outcome::None.into(), ..Default::default() },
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

pub(super) fn open(handles: &'static Handles, region: &Arc<EmbeddedRegion>, db_name: &str, app_name: &str) -> Answer<u64> {
    if db_name.is_empty() {
        return Err(invalid("session_open requires a non-empty database name").into());
    }
    if app_name.is_empty() {
        return Err(invalid("session_open requires a non-empty application_name").into());
    }
    crate::region::blocking_caller()?;
    // The process owns the database, so whoever calls is its owner.
    let principal = rtdb_trust::principal::Principal::embedded_owner(region.memory())?;
    let session = region.node().session(region.catalog(db_name)?, principal)?;
    let session = statement::SessionHandle::new(Arc::clone(region), session, db_name, app_name)?;
    Ok(handles.insert(Handle::Session(session))?)
}

pub(super) struct Configuration<'a> {
    pub(super) settings: Option<&'a [u8]>,
    pub(super) characteristics: Option<&'a [u8]>,
}

pub(super) fn configure_request<'a>(
    handles: &'static Handles, session: u64, operation: u64,
    messages: impl FnOnce() -> Result<Configuration<'a>>,
) -> Answer<()> {
    let session = handles.session(session)?;
    session.region.reads(|| {
        let running = session.region.calls().enter(&handles.cancellation(operation, &session)?, &session, None);
        let token = running.token().clone();
        let messages = messages()?;
        configure(&session, token, messages.settings, messages.characteristics)
    })
}

fn configure(
    session: &Arc<statement::SessionHandle>, token: CancellationToken, settings_bytes: Option<&[u8]>, txn_bytes: Option<&[u8]>,
) -> Answer<()> {
    use rtdb_session::session::{
        AccessSettings, OptionUpdate, ReadOnlySettings, ReadWriteSettings, TransactionSettings, TransactionStatus,
    };
    use rtdb_session::txn::TxnCharacteristics;

    let size = add(settings_bytes.map_or(0, |bytes| bytes.len()), txn_bytes.map_or(0, |bytes| bytes.len()))?;
    let _budget = session.region.memory().reserve(add(size, 4096)?)?;
    let wire_settings = settings_bytes.map(|bytes| {
        rtdb_wire::session::v1::Settings::decode(bytes)
            .map_err(|cause| invalid(format!("Malformed rtdb.session.v1.Settings: {cause}")))
    }).transpose()?;
    let txn_characteristics = txn_bytes.map(|bytes| {
        let wire = rtdb_wire::session::v1::TxnCharacteristics::decode(bytes)
            .map_err(|cause| invalid(format!("Malformed rtdb.session.v1.TxnCharacteristics: {cause}")))?;
        settings::characteristics(wire)
    }).transpose()?;

    let target_catalog = wire_settings
        .as_ref()
        .and_then(|s| s.database.as_deref())
        .map(|db| session.region.catalog(db).map(str::to_owned))
        .transpose()?;

    let update = wire_settings.map(settings::update).transpose()?;

    let session_handle = Arc::clone(session);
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
}

pub(super) fn driver_info(handles: &'static Handles, session: u64) -> Answer<u64> {
    let session = handles.session(session)?;
    session.region.reads(|| {
        session.ensure_open()?;
        let info = rtdb_session::metadata::DriverInfo::default();
        message(handles, &wire::DriverInfo {
            server_name: info.server_name.to_string(),
            server_version: info.server_version.to_string(),
            sql_version: info.sql_version.to_string(),
            identifier_quote: info.identifier_quote.to_string(),
            read_only: info.read_only,
            supports_transactions: info.supports_transactions,
            supports_ddl: info.supports_ddl,
        }, session.region.memory(), session.region.standing())
    })
}

pub(super) fn operation(handles: &'static Handles, session: u64) -> Answer<u64> {
    let session = handles.session(session)?;
    session.region.reads(|| {
        if session.cancellation.is_cancelled() {
            return Err(closed().into());
        }
        let reservation = session.region.memory().reserve(std::mem::size_of::<handles::OperationToken>() + 256)?;
        let token = session.cancellation.child_token();
        Ok(handles.insert(Handle::Cancellation(Arc::new(handles::OperationToken {
            token,
            session: Arc::clone(&session),
            _reservation: reservation,
        })))?)
    })
}

pub(super) fn action(handles: &'static Handles, session: u64, operation: u64, action: u32) -> Answer<()> {
    let session = handles.session(session)?;
    let running = session.region.calls().enter(&handles.cancellation(operation, &session)?, &session, None);
    let token = running.token().clone();
    let commits = matches!(action, 1 | 3 | 5 | 6);
    let work = || act(&session, token, action, if commits { WriteState::MaybeHeld } else { WriteState::NotSent });
    if commits { session.region.writes(work) } else { session.region.reads(|| Ok(work()?)) }
}

/// Runs one action of a session. `write` is where a cancelled one leaves its write.
fn act(session: &Arc<statement::SessionHandle>, token: CancellationToken, action: u32, write: WriteState) -> Result<()> {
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
            Some(time) => time.run_retold(work).await,
            None => work.await,
        }
    })
}

pub(super) fn commit(handles: &'static Handles, session: u64, operation: u64, asynchronous: u32, out: &mut u64) -> Answer<()> {
    use rtdb_schema_vocab::control_modes::CommitMode;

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
            time.run_retold(async {
                token
                    .run_until_cancelled(state.state_mut().commit_tx(Some(mode)))
                    .await
                    .ok_or_else(|| cancelled_at(WriteState::MaybeHeld))?
            }).await
        })?;
        reply.give(&commit_result(result)).map_err(|lost| lost.with_write(WriteState::MaybeHeld))
    })?;
    Ok(())
}
