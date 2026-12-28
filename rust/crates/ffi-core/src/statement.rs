#![forbid(unsafe_code)]

use std::{future::Future, sync::Arc};
use tokio::sync::Mutex;
use arrow_schema::SchemaRef;
use rtdb_columnar::{DeclaredBatch, DeclaredSchema};
use rtdb_budget::memory::MemoryReservation;
use rtdb_session::{
    AdmittedSqlControl, IngestDocuments, PreparedSql, PutDocuments, ResultCursor, StatementOptions, StatementRead,
    StatementTime, connection::{ControlExecutionOptions, ControlResult},
    restart::{Snapshot, judged_loss, on_newest_root}, session::Session, session_control::ControlKind,
};
use {rtdb_value::{ending::WriteState, error::{Anomaly, Result}}, rtdb_storage_encoding::{logical::LogicalType, id::TableRef}};
use tokio_util::sync::CancellationToken;
use crate::{arrow::BoundArguments, calls::Running, fault::Answer, handles, held::{CursorCell, SessionState}, region::EmbeddedRegion};

pub(crate) struct SessionHandle {
    pub(crate) region: Arc<EmbeddedRegion>,
    state: Arc<SessionState>,
    pub(crate) cancellation: CancellationToken,
    _reservation: Arc<MemoryReservation>,
}
impl SessionHandle {
    pub(crate) fn new(
        region: Arc<EmbeddedRegion>,
        mut session: Session,
        database: &str,
        application_name: &str,
    ) -> Result<Arc<Self>> {
        if database.is_empty() {
            return Err(super::invalid("session_open requires a non-empty database name"));
        }
        if application_name.is_empty() {
            return Err(super::invalid("session_open requires a non-empty application_name"));
        }
        session.state_mut().set_application_name(application_name)?;
        session.state_mut().finish_opening();
        let reservation = region.memory().reserve(std::mem::size_of::<Self>() + 4096)?;
        let cancellation = session.state().cancellation().clone();
        let watch = session.state().held_watch();
        let state = Arc::new(Mutex::new(Some(session)));
        region.held.keep_session(&state, watch);
        Ok(Arc::new(Self {
            region,
            state,
            cancellation,
            _reservation: reservation,
        }))
    }
    /// Closes the session, by which its client gives an open transaction up.
    pub(crate) fn close(&self) {
        self.cancellation.cancel();
        if let Some(session) = self.state.blocking_lock().take() { session.close(); }
    }
    /// The open session, waiting for the call holding it; refused once the handle is closed.
    pub(crate) async fn session(&self) -> Result<tokio::sync::MappedMutexGuard<'_, Session>> {
        let mut session = tokio::sync::MutexGuard::try_map(self.state.lock().await, Option::as_mut).map_err(|_| super::closed())?;
        session.state_mut().renew_work();
        Ok(session)
    }
    /// [`Self::session`] from a thread outside the runtime.
    pub(crate) fn blocking_session(&self) -> Result<tokio::sync::MappedMutexGuard<'_, Session>> {
        tokio::sync::MutexGuard::try_map(self.state.blocking_lock(), Option::as_mut).map_err(|_| super::closed())
    }
    pub(crate) fn ensure_open(&self) -> Result<()> { if self.cancellation.is_cancelled() { Err(super::closed()) } else { Ok(()) } }
}
impl Drop for SessionHandle { fn drop(&mut self) { self.cancellation.cancel(); if let Some(session) = self.state.try_lock().ok().and_then(|mut state| state.take()) { session.close(); } } }

pub(crate) async fn timed<T>(time: &StatementTime, step: impl Future<Output = Result<T>>) -> Result<T> {
    match time.run(step).await {
        (Err(error), true) => Err(StatementTime::retold(error)),
        (result, _) => result,
    }
}

async fn under_operation<T>(
    operation: &CancellationToken,
    work: &CancellationToken,
    write: WriteState,
    step: impl Future<Output = Result<T>>,
) -> Result<T> {
    tokio::select! {
        biased;
        () = operation.cancelled() => {
            work.cancel();
            Err(super::cancelled_at(write))
        }
        result = step => result,
    }
}

const SOURCE_ALLOCATION_OVERHEAD: usize = 256;
const CONTROL_OPTIONS: ControlExecutionOptions = ControlExecutionOptions {
    allow_failed_inspection: true,
};

enum Source {
    Sql { text: String, prepared: Option<PreparedSql>, _text_reservation: Arc<MemoryReservation> },
    Set(AdmittedSqlControl),
    Show { statement: AdmittedSqlControl, prepared: bool },
    Bulk { schema: Option<String>, table: String, _name_reservation: Arc<MemoryReservation> },
}
struct StatementState { source: Source, bound: Option<BoundArguments> }
pub(crate) struct StatementHandle {
    pub session: Arc<SessionHandle>,
    creation_database: String,
    state: Mutex<Option<StatementState>>,
    _reservation: Arc<MemoryReservation>,
}
impl StatementHandle {
    pub(crate) fn new(session: Arc<SessionHandle>, source: &str, bulk: bool) -> Result<Arc<Self>> {
        session.ensure_open()?;
        let connection = session.blocking_session()?;
        let reservation = session.region.memory().reserve(super::add(std::mem::size_of::<Self>() + 1024, connection.state().database().len())?)?;
        let creation_database = connection.state().database().to_owned();
        drop(connection);
        let initial = Self::source_state(&session, source, bulk)?;
        let statement = Self { session, creation_database, state: Mutex::new(Some(initial)), _reservation: reservation };
        Ok(Arc::new(statement))
    }
    /// Begins a call on the statement under the operation of that handle.
    pub(crate) fn enter(&self, operation: u64) -> Answer<Running> {
        let token = handles::EPHEMERAL.cancellation(operation, &self.session)?;
        Ok(self.session.region.calls().enter(&token, &self.session, Some(self)))
    }
    pub(crate) fn replace_source(&self, text: &str, bulk: bool) -> Result<()> {
        self.session.ensure_open()?;
        let mut state = self.state.blocking_lock();
        if state.is_none() { return Err(super::closed()); }
        *state = Some(Self::source_state(&self.session, text, bulk)?);
        Ok(())
    }
    fn source_state(session: &Arc<SessionHandle>, text: &str, bulk: bool) -> Result<StatementState> {
        let memory = session.region.memory();
        let source = if bulk {
            let mut parts = text.rsplit('.');
            let table = parts.next().unwrap_or("");
            let schema = parts.next();
            if table.is_empty() || schema.is_some_and(str::is_empty) { return Err(super::invalid("Bulk ingest requires a table name")); }
            let bytes = super::add(super::add(schema.map_or(0, str::len), table.len())?, SOURCE_ALLOCATION_OVERHEAD)?;
            let reservation = memory.reserve(bytes)?;
            Source::Bulk { schema: schema.map(str::to_owned), table: table.into(), _name_reservation: reservation }
        } else if let Some(control) = StatementOptions::in_public().parse_control(text, memory)? {
            let statement = control.statement();
            match statement.kind() {
                ControlKind::Begin | ControlKind::Commit | ControlKind::Rollback => {
                    return Err(Anomaly::from_code(rtdb_session::errors::TX_CONTROL_AS_SQL, "BEGIN, START TRANSACTION, COMMIT and ROLLBACK aren't available as SQL here: use the transaction API (ADBC's autocommit, commit and rollback; Flight SQL's BeginTransaction and EndTransaction; Xtdb.Connection's begin, commitSync, commitAsync and rollbackTx), and SET TRANSACTION for a transaction's characteristics"));
                }
                ControlKind::SetTransaction | ControlKind::SetSessionCharacteristics | ControlKind::SetTimeZone
                | ControlKind::SetClockTime | ControlKind::SetAwaitToken | ControlKind::SetParameter | ControlKind::Reset => {
                    Source::Set(control)
                }
                _ if statement.is_show() => Source::Show { statement: control, prepared: false },
                _ => return Err(Anomaly::from_code(crate::errors::NOT_A_QUERY, "This statement is not supported through ADBC")),
            }
        } else {
            let reservation = memory.reserve(super::add(text.len(), SOURCE_ALLOCATION_OVERHEAD)?)?;
            Source::Sql { text: text.into(), prepared: None, _text_reservation: reservation }
        };
        Ok(StatementState { source, bound: None })
    }
    pub(crate) fn close(&self) { self.state.blocking_lock().take(); }
    pub(crate) fn bind(&self, values: BoundArguments) -> Result<()> {
        self.session.ensure_open()?;
        self.state.blocking_lock().as_mut().ok_or_else(super::closed)?.bound = Some(values); Ok(())
    }
    pub(crate) fn prepare(self: &Arc<Self>, token: &CancellationToken) -> Result<()> {
        if token.is_cancelled() { return Err(super::cancelled()); }
        let statement = Arc::clone(self);
        let token = token.clone();
        self.session.region.run(move || async move {
            let mut locked = statement.state.lock().await;
            let state = locked.as_mut().ok_or_else(super::closed)?;
            let mut session = statement.session.session().await?;
            let time = session.state_mut().begin_statement();
            let step_token = time.child_token();
            timed(&time, under_operation(&token, &step_token, WriteState::NotSent, async {
                match &mut state.source {
                    Source::Sql { text, prepared, .. } => {
                        if text.is_empty() { return Err(Anomaly::from_code(crate::errors::NO_SQL, "SQL query not set")); }
                        let read = session.prepare_statement_read_for(&statement.creation_database, &step_token).await?;
                        *prepared = Some(read.binding().prepare(session_options(&session), text, session.shared_plans())?);
                    }
                    Source::Show { prepared, .. } => { session.state().revalidate().await?; *prepared = true; }
                    Source::Set(_) => { session.state().revalidate().await?; }
                    Source::Bulk { .. } => return Err(Anomaly::from_code(crate::errors::BULK_INGEST_NO_PREPARE, "Bulk ingest does not support prepare")),
                }
                Ok(())
            })).await
        })
    }
    pub(crate) fn schema(self: &Arc<Self>, parameters: bool, token: &CancellationToken) -> Result<crate::arrow::OwnedSchema> {
        self.schema_with_types(parameters, None, token)
    }

    pub(crate) fn schema_with_types(self: &Arc<Self>, parameters: bool, types: Option<crate::arrow::ParameterTypes>, token: &CancellationToken) -> Result<crate::arrow::OwnedSchema> {
        self.session.ensure_open()?;
        let statement = Arc::clone(self);
        let token = token.clone();
        self.session.region.run(move || async move {
            let locked = statement.state.lock().await;
            let state = locked.as_ref().ok_or_else(super::closed)?;
            let mut session = statement.session.session().await?;
            let time = session.state_mut().begin_statement();
            let step_token = time.child_token();
            timed(&time, under_operation(&token, &step_token, WriteState::NotSent, async {
                match &state.source {
                    Source::Sql { prepared, .. } => {
                        let prepared = prepared.as_ref().ok_or_else(not_prepared)?;
                        if parameters { return crate::arrow::OwnedSchema::parameters(prepared.parameter_count(), statement.session.region.memory()); }
                        if prepared.is_dml() { return crate::arrow::OwnedSchema::empty(statement.session.region.memory()); }
                        let read = session.prepare_statement_read_for(&statement.creation_database, &step_token).await?;
                        read.binding().check_cancelled()?;
                        let result = if let Some(types) = types {
                            read.binding().result_schema(prepared, &types.types)?
                        } else {
                            let count = prepared.parameter_count();
                            let _parameter_types = read.binding().memory().reserve(super::mul(count, std::mem::size_of::<LogicalType>())?)?;
                            let types = vec![LogicalType::Null; count];
                            read.binding().result_schema(prepared, &types)?
                        };
                        crate::arrow::OwnedSchema::logical(result.schema(), statement.session.region.memory())
                    }
                    Source::Show { statement: control, prepared } => {
                        if !*prepared { return Err(not_prepared()); }
                        if parameters { crate::arrow::OwnedSchema::empty(statement.session.region.memory()) } else {
                            crate::arrow::OwnedSchema::logical(&control.statement().schema()?.unwrap_or_default(), statement.session.region.memory())
                        }
                    }
                    Source::Set(_) => crate::arrow::OwnedSchema::empty(statement.session.region.memory()),
                    Source::Bulk { .. } => Err(Anomaly::from_code(crate::errors::BULK_INGEST_NO_QUERY, "Bulk ingest does not have a query schema")),
                }
            })).await
        })
    }
    pub(crate) fn query(self: &Arc<Self>, token: &CancellationToken) -> Result<Arc<CursorHandle>> {
        let _token_storage = self.session.region.memory().reserve(4096)?;
        let result_token = token.child_token();
        let statement = Arc::clone(self);
        let token = result_token.clone();
        let (cursor, snapshot, cursor_time) = self.session.region.run(move || async move {
            let mut locked = statement.state.lock().await;
            let state = locked.as_mut().ok_or_else(super::closed)?;
            let mut session = statement.session.session().await?;
            let args = state.bound.as_ref().map(|bound| &bound.arguments);
            let time = session.state_mut().begin_statement();
            let cursor_token = time.child_token();
            let cursor_time = time.for_child(cursor_token.clone());
            // Ended also when the read of the open transaction must go while the query runs.
            let work = session.state().work().clone();
            let source = &mut state.source;
            let cursor = timed(&time, under_operation(&token, &cursor_token, WriteState::NotSent, async {
                work.run_until_cancelled(async { match source {
                    Source::Sql { text, prepared, .. } => {
                        if text.is_empty() { return Err(Anomaly::from_code(crate::errors::NO_SQL, "SQL query not set")); }
                        if prepared.is_none() && args.is_some() {
                            return Err(Anomaly::from_code(crate::errors::BIND_WITHOUT_PREPARE, "Call prepare before executing with bound arguments"));
                        }
                        // The query opens again on the newest root while a file that it needs has gone.
                        let (text, database, step_token, step_time) = (text.as_str(), &statement.creation_database, &cursor_token, &time);
                        on_newest_root((&mut *session, prepared), |(session, _)| session.state().snapshot(), |(session, prepared)| async move {
                            let opened = async {
                                step_time.check()?;
                                let read = session.admit_statement_read_for(database, step_token).await?;
                                if prepared.is_none() {
                                    *prepared = Some(read.binding().prepare(session_options(session), text, session.shared_plans())?);
                                }
                                let prepared = prepared.as_ref().ok_or_else(not_prepared)?;
                                let row = args.map(|arguments| arguments.single_row().ok_or_else(incorrect_arg_count)).transpose()?;
                                read.execute_columns(prepared, row.as_ref()).await
                            }.await;
                            ((session, prepared), opened)
                        }).await
                    }
                    Source::Show { statement: control, prepared } => {
                        if !*prepared && args.is_some() { return Err(Anomaly::from_code(crate::errors::BIND_WITHOUT_PREPARE, "Call prepare before executing with bound arguments")); }
                        *prepared = true;
                        match session.execute_session_control(control.statement(), None, &cursor_token, CONTROL_OPTIONS).await? {
                            ControlResult::Rows(cursor) => Ok(cursor.into()),
                            _ => Err(Anomaly::from_code(crate::errors::NOT_A_QUERY, "Statement does not produce rows")),
                        }
                    }
                    Source::Set(_) => Err(Anomaly::from_code(crate::errors::NOT_A_QUERY, "Statement does not produce rows")),
                    Source::Bulk { .. } => Err(Anomaly::from_code(crate::errors::BULK_INGEST_NO_QUERY, "Bulk ingest does not support queries")),
                } }).await.ok_or_else(super::cancelled)?
            })).await?;
            Ok((cursor, session.state().snapshot(), cursor_time))
        })?;
        CursorHandle::new(Arc::clone(&self.session), cursor, snapshot, result_token, cursor_time)
    }
    pub(crate) fn update(self: &Arc<Self>, token: &CancellationToken) -> Result<i64> {
        let statement = Arc::clone(self);
        let token = token.clone();
        self.session.region.run(move || async move {
            let mut locked = statement.state.lock().await;
            let state = locked.as_mut().ok_or_else(super::closed)?;
            let mut session = statement.session.session().await?;
            let time = session.state_mut().begin_statement();
            let step_token = time.child_token();
            timed(&time, async {
                session.state().revalidate().await?;
                match &mut state.source {
                    Source::Sql { text, prepared, .. } => {
                        if text.is_empty() { return Err(Anomaly::from_code(crate::errors::NO_SQL, "SQL query not set")); }
                        if prepared.is_none() {
                            let read = under_operation(
                                &token,
                                &step_token,
                                WriteState::NotSent,
                                session.prepare_statement_read_for(&statement.creation_database, &step_token),
                            ).await?;
                            *prepared = Some(read.binding().prepare(session_options(&session), text, session.shared_plans())?);
                        }
                        let prepared = prepared.as_ref().ok_or_else(not_prepared)?;
                        let arguments = state.bound.as_ref().map(|bound| bound.arguments.clone());
                        let write = session.state_mut().schedule_uploaded_dml(prepared, arguments, false)?;
                        // Nothing has been sent yet, so the write of a call that was cancelled by now is no doubt.
                        if token.is_cancelled() { return Err(super::cancelled()); }
                        time.check()?;
                        token.run_until_cancelled(write).await.ok_or_else(|| super::cancelled_at(WriteState::MaybeHeld))??;
                        Ok(-1)
                    }
                    Source::Set(control) => {
                        let args = state.bound.as_ref().map(|bound| &bound.arguments);
                        if args.is_some_and(|arguments| arguments.row_count() != 1) {
                            return Err(incorrect_arg_count());
                        }
                        let memory = statement.session.region.memory();
                        let result = under_operation(
                            &token,
                            &step_token,
                            WriteState::NotSent,
                            session.execute_session_control_upload(control.statement(), args, memory, &step_token, CONTROL_OPTIONS),
                        ).await?;
                        match result {
                            ControlResult::Command { .. } => Ok(-1), _ => Err(Anomaly::from_code(rtdb_session::errors::NOT_AN_UPDATE, "Statement is not an update")),
                        }
                    }
                    Source::Show { .. } => Err(Anomaly::from_code(rtdb_session::errors::NOT_AN_UPDATE, "Statement is not an update")),
                    Source::Bulk { schema, table, .. } => {
                        if token.is_cancelled() { return Err(super::cancelled()); }
                        time.check()?;
                        let Some(bound) = state.bound.take() else { return Ok(0); };
                        let count = i64::try_from(bound.arguments.row_count()).map_err(|_| super::invalid("Bulk row count exceeds i64"))?;
                        let page = bound.arguments.single_page()
                            .ok_or_else(|| super::invalid("A bulk ingest requires one Arrow page"))?;
                        let settings = session.state().settings();
                        let target = TableRef::new(schema.as_deref().unwrap_or_else(|| rtdb_session::written_schema(settings.search_path())), table.as_str());
                        let documents = IngestDocuments::from_arrow(page, statement.session.region.memory())?;
                        let write = PutDocuments::arrow(target, documents);
                        token.run_until_cancelled(session.state_mut().put_documents(write)).await.ok_or_else(|| super::cancelled_at(WriteState::MaybeHeld))??;
                        Ok(count)
                    }
                }
            }).await
        })
    }
}
fn incorrect_arg_count() -> Anomaly {
    Anomaly::from_code(crate::errors::INCORRECT_ARG_COUNT, "A query or SET requires one argument row")
}
/// A statement is bound by the settings that the session has when it is prepared.
fn session_options(session: &Session) -> StatementOptions {
    StatementOptions::with_search_path(session.state().settings().search_path().to_vec())
}
fn not_prepared() -> Anomaly { Anomaly::from_code(crate::errors::NOT_PREPARED, "Call prepare first") }

pub(crate) struct CursorHandle {
    pub region: Arc<EmbeddedRegion>,
    session: Arc<SessionHandle>,
    token: CancellationToken,
    time: StatementTime,
    schema: DeclaredSchema,
    pull: parking_lot::Mutex<()>,
    state: Arc<CursorCell>,
}
/// What an open cursor holds. One that has ended answers the error in its place.
pub(crate) struct CursorState {
    pub(crate) read: StatementRead,
    /// Whether an open transaction keeps what the cursor reads from.
    snapshot: Snapshot,
    positioned: Option<ResultCursor>,
}
impl CursorState {
    pub(crate) fn open(cursor: ResultCursor, snapshot: Snapshot) -> Arc<CursorCell> {
        Arc::new(parking_lot::Mutex::new(Ok(Self { read: cursor.statement_read(), snapshot, positioned: Some(cursor) })))
    }
    /// Ends the cursor of `state` for `reason`, unless it has ended. The cursor of a transaction whose snapshot is lost asks
    /// for a new transaction, as a statement of it does.
    pub(crate) fn end(state: &CursorCell, reason: Anomaly) {
        let mut state = state.lock();
        let reason = match &*state { Ok(open) => open.snapshot.told(reason), Err(_) => return };
        let ended = std::mem::replace(&mut *state, Err(reason));
        drop(state);
        if let Ok(Self { positioned: Some(mut cursor), .. }) = ended { cursor.cancel(); }
    }
}
impl CursorHandle {
    pub(crate) fn new(
        session: Arc<SessionHandle>, cursor: ResultCursor, snapshot: Snapshot, token: CancellationToken, time: StatementTime,
    ) -> Result<Arc<Self>> {
        let region = Arc::clone(&session.region);
        let mut bound = 4096;
        for field in cursor.schema().fields() { bound = super::add(bound, super::add(super::mul(field.data_type.retained_bytes()?, 8)?, super::mul(field.name.len(), 4)?)?)?; }
        let reservation = region.memory().reserve(bound)?;
        let schema = DeclaredSchema::with_reservation(crate::arrow::logical_schema(cursor.schema())?, reservation);
        let state = CursorState::open(cursor, snapshot);
        region.held.keep_cursor(&state, token.clone());
        Ok(Arc::new(Self { region, session, token, time, schema, pull: Default::default(), state }))
    }
    pub(crate) fn schema(&self) -> &SchemaRef { self.schema.schema() }

    pub(crate) fn deliver_schema<T>(self: &Arc<Self>, prepare: impl FnOnce(&SchemaRef) -> Result<T>, accept: impl FnOnce(T)) -> Result<()> {
        let _pull = self.pull.lock();
        let output = prepare(self.schema())?;
        self.claim_delivery(|_| accept(output))
    }

    pub(crate) fn deliver<T, U>(
        self: &Arc<Self>,
        prepare: impl FnOnce(DeclaredBatch) -> Result<T>,
        accept: impl FnOnce(T) -> U,
    ) -> Result<Option<U>> {
        let _pull = self.pull.lock();
        // The rows of a failed pull are lost, so the cursor ends with its error. Asked again, it answers that and not the end
        // of the rows.
        self.pull_next(prepare, accept).map_err(|error| { CursorState::end(&self.state, error); self.ended() })
    }

    fn pull_next<T, U>(
        self: &Arc<Self>,
        prepare: impl FnOnce(DeclaredBatch) -> Result<T>,
        accept: impl FnOnce(T) -> U,
    ) -> Result<Option<U>> {
        self.time.check()?;
        let positioned = {
            if self.token.is_cancelled() {
                CursorState::end(&self.state, super::cancelled());
            }
            self.state.lock().as_mut().map_err(|ended| ended.clone())?.positioned.take()
        };
        let Some(mut cursor) = positioned else { return Err(self.ended()); };
        let cursor_handle = Arc::clone(self);
        let (batch, positioned) = self.region.run(move || async move {
            let pulled = timed(&cursor_handle.time, async {
                cursor_handle.token.run_until_cancelled(async {
                    match cursor.next_batch().await {
                        Err(lost) => Err(judged_loss(lost, &cursor.statement_read()).await),
                        pulled => pulled,
                    }
                }).await.ok_or_else(|| cursor_handle.ended())?
            }).await?;
            let batch = pulled.map(|batch| cursor_handle.schema.conform(batch, cursor_handle.region.memory()))
                .transpose().inspect_err(|_| cursor.record_consumer_error())?;
            Ok((batch, cursor))
        })?;
        let Some(batch) = batch else {
            return self.claim_delivery(|state| {
                // Dropping the cursor cancels the read, including the final delivery observation.
                state.positioned = Some(positioned);
                None
            });
        };
        let output = prepare(batch).inspect_err(|_| positioned.record_consumer_error())?;
        self.claim_delivery(|state| {
            let accepted = accept(output);
            state.positioned = Some(positioned);
            Some(accepted)
        })
    }

    #[cfg(test)]
    pub(crate) fn refuse(&self, reason: Anomaly) {
        CursorState::end(&self.state, reason);
        self.token.cancel();
    }

    /// Why a cancelled cursor gives no more rows.
    fn ended(&self) -> Anomaly { self.state.lock().as_ref().err().cloned().unwrap_or_else(super::cancelled) }

    fn claim_delivery<T>(self: &Arc<Self>, accept: impl FnOnce(&mut CursorState) -> T) -> Result<T> {
        self.time.check()?;
        let read = self.state.lock().as_ref().map_err(Anomaly::clone)?.read.clone();
        let token = self.token.clone();
        let session = Arc::clone(&self.session);
        let cursor = Arc::clone(self);
        self.region.run(move || async move {
            timed(&cursor.time, async {
                token.run_until_cancelled(async {
                    session.session().await?.check_retained_delivery(&read, &token).await
                }).await.ok_or_else(|| cursor.ended())?
            }).await
        })?;
        if self.token.is_cancelled() { return Err(self.ended()); }
        let mut state = self.state.lock();
        Ok(accept(state.as_mut().map_err(|ended| ended.clone())?))
    }

    pub(crate) fn consumer_error(&self) {
        let _pull = self.pull.lock();
        if let Some(cursor) = self.state.lock().as_ref().ok().and_then(|state| state.positioned.as_ref()) { cursor.record_consumer_error(); }
    }

    pub(crate) fn close(&self) {
        self.token.cancel();
        CursorState::end(&self.state, super::cancelled());
    }
}
impl Drop for CursorHandle {
    fn drop(&mut self) {
        self.close();
    }
}
