use std::sync::Arc;

use rtdb_columnar::{FundedBatch, FundedColumn};
use rtdb_history::attachment::read_selector::ReadSelector;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use {rtdb_budget::allocation::AllocationScope as EvaluationScope, rtdb_eval::Parameters};
use rtdb_lang::{Asker, CatalogNamesAdapter, DeclaredLocale, NeverCancelled, PgCatalogLookup, ServerIdentity, SessionEnv, StatementInstant};
use rtdb_plan::{Binder, ControlAccessOptions, ControlStatement, ControlValue, Expr, Identifier, ResetTarget, Schema, TransactionOptions};
use rtdb_query::{QueryAdmission, QueryContext, QueryCursor};
use rtdb_eval::parameters::BoundParameters;
use rtdb_tx_contract::transaction_api::submission::UserMetadata;
use {rtdb_value::{ending::WriteState, error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::{logical::{LogicalType, ScalarType, TimeUnit}, value::Value}};
use {rtdb_storage_encoding::id::TableRef, rtdb_schema_vocab::copy_format::CopyFormat};
use tokio_util::sync::CancellationToken;

use crate::{QueryCapture, node_runtime::Database, query_basis::QueryBasis, session::Session};
use rtdb_schema_vocab::control_modes::{CommitMode, DiscardTarget};
use crate::session::{AccessSettings, CommitResult, OptionUpdate, ReadOnlySettings, ReadWriteSettings, TransactionSettings};
use crate::txn::basis::Asks;
use crate::session_control::{ControlKind, SessionControl, control_schema};
use control_step::{CoalesceStep, CommitControlAction, ControlAskKind, CopyTargetArity, FloatListKind, PackedListStep, SelectedListStep, StringCell};
use set::{Asked, Declared};
use show_step::{FixedCell, ProgressAsked, ReadCell, SessionCell, ShowRow, Shown, needs_progress_authority, progress_shown, row_shown, switch_word};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod control_step;
mod set;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod show_step;

#[derive(Clone, Copy, Debug, Default)]
pub struct ControlExecutionOptions {
    pub allow_failed_inspection: bool,
}

/// A budgeted Arrow parameter row ready for SQL transaction and session controls.
pub struct ControlArguments(BoundParameters);

impl ControlArguments {
    pub fn from_arrow(
        batch: &FundedBatch, types: impl Iterator<Item = LogicalType>, memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        BoundParameters::from_arrow(batch.clone(), 0, types.collect(), memory).map(Self)
    }

    fn evaluator(&self) -> Parameters<'_> {
        self.0.as_parameters()
    }
}

struct ControlEval<'a> {
    session: &'a SessionEnv,
    instant: StatementInstant,
    memory: &'a Arc<MemoryBudget>,
    allocation: &'a EvaluationScope,
    parameters: Parameters<'a>,
    entropy: Option<&'a dyn bijection_effects::Entropy>,
    catalog: Option<&'a dyn PgCatalogLookup>,
}

impl<'a> ControlEval<'a> {
    fn timezone_str(&self) -> &str { self.session.timezone_str() }
    fn allocation(&self) -> &'a EvaluationScope { self.allocation }

    fn eval(&self, expression: &Expr) -> Result<Value> {
        let names = CatalogNamesAdapter { catalog: self.catalog, scope: self.allocation };
        let ctx = self.session.eval_context(
            self.instant,
            self.memory,
            self.allocation,
            &NeverCancelled,
            &names,
            self.entropy,
        );
        rtdb_eval::evaluate(expression, &Schema::default(), &[], &self.parameters, &ctx)
    }

    fn scalar_str(&self, value: Value) -> Result<Value> {
        let names = CatalogNamesAdapter { catalog: self.catalog, scope: self.allocation };
        let ctx = self.session.eval_context(
            self.instant,
            self.memory,
            self.allocation,
            &NeverCancelled,
            &names,
            self.entropy,
        );
        rtdb_lang::str_values(&[value], &ctx)
    }

    fn selected_parameter_cell(&self, expression: &Expr) -> Result<Option<rtdb_columnar::ArrowCell<'a>>> {
        match expression {
            Expr::Parameter { index, .. } => Ok(self.parameters.arrow_cell(*index)),
            Expr::Coalesce(items) => self.selected_coalesce_cell(items),
            _ => Ok(None),
        }
    }

    fn selected_coalesce_cell(&self, items: &[Expr]) -> Result<Option<rtdb_columnar::ArrowCell<'a>>> {
        for item in items {
            let cell = self.selected_parameter_cell(item)?;
            let nulls = cell.map(|cell| Ok::<_, Anomaly>((cell.is_null()?, cell.is_undefined()?))).transpose()?;
            match control_step::coalesce_step(nulls, null_literal(item)) {
                CoalesceStep::Select => return Ok(cell),
                CoalesceStep::Pass => {}
                CoalesceStep::Evaluate => return Ok(None),
            }
        }
        Ok(None)
    }

    /// The Arrow cell of a bare parameter.
    fn parameter_cell(&self, expression: &Expr) -> Option<rtdb_columnar::ArrowCell<'a>> {
        match expression {
            Expr::Parameter { index, .. } => self.parameters.arrow_cell(*index),
            _ => None,
        }
    }
}

/// Owned control results retain their evaluation scope through transfer or protocol output.
/// When extracting a payload, retain `allocation` until that payload has another allocation owner.
pub enum ControlResult {
    Command { tag: String, transaction: Option<CommitResult>, parameter_status: Option<(String, String)>, allocation: Arc<EvaluationScope> },
    Rows(QueryCursor),
    Prepare { name: String, source: String, allocation: Arc<EvaluationScope> },
    Execute { name: String, arguments: Vec<Value>, reservation: Arc<MemoryReservation>, allocation: Arc<EvaluationScope> },
    ExecuteArrow { name: String, arguments: FundedBatch, allocation: Arc<EvaluationScope> },
    CopyIn { target: CopyTarget, format: Option<CopyFormat>, allocation: Arc<EvaluationScope> },
}

pub struct CopyTarget(Vec<Identifier>);

impl CopyTarget {
    /// The table to write. One without a schema is in the first of the search path, like the target of an `INSERT`.
    pub fn resolve(self, format: Option<CopyFormat>, search_path: &[String]) -> Result<(TableRef, CopyFormat)> {
        let format = format.ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_COPY_FORMAT, "COPY IN requires a valid format: 'arrow-file', 'arrow-stream', 'transit-json', 'transit-msgpack'").with_context("format", serde_json::Value::Null))?;
        let table = match (control_step::copy_target_arity(self.0.len()), self.0.as_slice()) {
            (CopyTargetArity::TableOnly, [table]) => TableRef::new(rtdb_sql::written_schema(search_path), table.normalized()),
            (CopyTargetArity::SchemaAndTable, [schema, table]) => TableRef::new(schema.normalized(), table.normalized()),
            _ => return Err(crate::statement_read::protocol_violation("COPY table requires a table or schema.table")),
        };
        Ok((table, format))
    }
}

impl Session {
    /// Prepares on the admitted catalogue without pinning a bare BEGIN.
    /// A gateway can supply the time zone captured before a move.
    pub(crate) async fn prepare_admission_in(
        &mut self, database: Option<&str>, timezone: Option<&str>, cancellation: &CancellationToken,
    ) -> Result<QueryAdmission> {
        cancellation.run_until_cancelled(std::pin::pin!(async {
            let mut basis = self.state.prepare_basis().await?;
            if let Some(timezone) = timezone { basis.timezone = rtdb_lang::normalize_timezone(timezone)?; }
            self.state.query_admission(database, &basis, None, cancellation).await
        })).await.ok_or_else(cancelled)?
    }

    pub(crate) async fn query_admission_at(
        &mut self, basis: &QueryBasis<QueryCapture<Database>>, selector: Option<ReadSelector>, cancellation: &CancellationToken,
    ) -> Result<QueryAdmission> {
        cancellation.run_until_cancelled(std::pin::pin!(async {
            self.state.check_usable().await?;
            self.state.query_admission(None, basis, selector, cancellation).await
        })).await.ok_or_else(cancelled)?
    }

    /// Opens a checked read like [`Self::query_context_with`] and also returns the basis it pinned, so that a caller can replay that basis later.
    /// `cancellation` must descend from `state().cancellation()`.
    pub async fn read_context(&mut self, cancellation: &CancellationToken) -> Result<(QueryBasis<QueryCapture<Database>>, Arc<QueryContext>)> {
        self.read_context_with_valid_at(None, None, cancellation).await
    }

    /// Opens a checked read with an optional statement default valid-time `AS OF` timestamp or
    /// half-open valid-time range, returning its pinned basis.
    pub(crate) async fn read_context_with_valid_at(
        &mut self,
        valid_at: Option<rtdb_value::timestamp::Timestamp>,
        valid_range: Option<rtdb_value::time::Interval>,
        cancellation: &CancellationToken,
    ) -> Result<(QueryBasis<QueryCapture<Database>>, Arc<QueryContext>)> {
        cancellation.run_until_cancelled(std::pin::pin!(async {
            let basis = self.state.read_basis().await?;
            let admission = self.state
                .query_admission(None, &basis, None, cancellation)
                .await?
                .with_default_valid_time(valid_at)?
                .with_default_valid_time_range(valid_range)?;
            let context = admission.open(Default::default())?;
            Ok((basis, context))
        })).await.ok_or_else(cancelled)?
    }

    /// `cancellation` must descend from `state().cancellation()`.
    /// Unchecked reads are for EXECUTE arguments and Flight SQL's catalogue commands, which answer names and types and no row.
    /// They have the caller's read right and reader scope like every read, and do not bind the commit of a transaction.
    pub async fn query_context_with(&mut self, cancellation: &CancellationToken, checked: bool) -> Result<Arc<QueryContext>> {
        cancellation.run_until_cancelled(std::pin::pin!(async {
            let basis = if checked { self.state.read_basis().await? } else { self.state.unchecked_read_basis().await? };
            self.state.query_admission(None, &basis, None, cancellation).await?.open(Default::default())
        })).await.ok_or_else(cancelled)?
    }

    /// `cancellation` must descend from `state().cancellation()`; the frontend owns returned PREPARE, EXECUTE, and COPY protocol state.
    pub async fn execute_control(&mut self, statement: &ControlStatement, arguments: &[Value], cancellation: &CancellationToken) -> Result<ControlResult> {
        self.execute_control_with(statement, arguments, cancellation, ControlExecutionOptions::default()).await
    }

    /// The cancellation token must descend from this session.
    pub async fn execute_control_with(&mut self, statement: &ControlStatement, arguments: &[Value], cancellation: &CancellationToken, options: ControlExecutionOptions) -> Result<ControlResult> {
        cancellation.run_until_cancelled(self.control(statement, Parameters::Values(arguments), false, cancellation, options)).await.ok_or_else(|| cancelled().with_write(stopped_write(statement)))?
    }

    pub async fn execute_control_arrow_with(&mut self, statement: &ControlStatement, arguments: Option<&ControlArguments>, cancellation: &CancellationToken, options: ControlExecutionOptions) -> Result<ControlResult> {
        let parameters = arguments.map_or(Parameters::Values(&[]), ControlArguments::evaluator);
        cancellation.run_until_cancelled(self.control(statement, parameters, true, cancellation, options)).await.ok_or_else(|| cancelled().with_write(stopped_write(statement)))?
    }

    pub async fn execute_control_upload(
        &mut self, statement: &ControlStatement, arguments: Option<&crate::UploadedSqlArguments>,
        memory: &Arc<MemoryBudget>, cancellation: &CancellationToken, options: ControlExecutionOptions,
    ) -> Result<ControlResult> {
        let arguments = arguments.map(crate::UploadedSqlArguments::arguments);
        if let Some(arguments) = arguments && let Some(page) = arguments.first_arrow_page() {
            rtdb_columnar::arguments::require_one_row(arguments.row_count())?;
            let parameters = ControlArguments::from_arrow(page, arguments.execution_types(), memory)?;
            Box::pin(self.execute_control_arrow_with(statement, Some(&parameters), cancellation, options)).await
        } else {
            Box::pin(self.execute_control_with(statement, &[], cancellation, options)).await
        }
    }

    pub async fn execute_session_control(
        &mut self, control: SessionControl<'_>, arguments: Option<&ControlArguments>,
        cancellation: &CancellationToken, options: ControlExecutionOptions,
    ) -> Result<ControlResult> {
        self.execute_control_arrow_with(control.0, arguments, cancellation, options).await
    }

    pub async fn execute_session_control_upload(
        &mut self, control: SessionControl<'_>, arguments: Option<&crate::UploadedSqlArguments>,
        memory: &Arc<MemoryBudget>, cancellation: &CancellationToken, options: ControlExecutionOptions,
    ) -> Result<ControlResult> {
        self.execute_control_upload(control.0, arguments, memory, cancellation, options).await
    }

    pub async fn inspect_session_control(
        &mut self, control: SessionControl<'_>, cancellation: &CancellationToken, options: ControlExecutionOptions,
    ) -> Result<ControlResult> {
        self.execute_control_with(control.0, &[], cancellation, options).await
    }

    /// Revalidates the session and admits the arguments for a frontend-owned SQL PREPARE.
    /// A failed transaction or an argument reservation failure rejects preparation.
    /// The cancellation token must descend from this session.
    /// Keep the returned scope through preparation of the immediate child.
    pub async fn admit_frontend_prepare(&mut self, arguments: &[Value], cancellation: &CancellationToken) -> Result<Arc<EvaluationScope>> {
        self.admit_prepare(Parameters::Values(arguments), cancellation).await
    }

    pub async fn admit_frontend_prepare_arrow(&mut self, arguments: Option<&ControlArguments>, cancellation: &CancellationToken) -> Result<Arc<EvaluationScope>> {
        self.admit_prepare(arguments.map_or(Parameters::Values(&[]), ControlArguments::evaluator), cancellation).await
    }

    /// Refuses a statement that the session's transaction does not accept. `control` is `None` for one that is no control.
    pub fn require_accepted(&self, control: Option<SessionControl<'_>>, options: ControlExecutionOptions) -> Result<()> {
        self.state.require_accepted(control.map_or(Asks::Work, |control| asks(control.0, options)))
    }

    /// Refuses until the client was told that its transaction had failed. A front end asks this before it answers a query
    /// without a statement, which a failed transaction takes.
    pub fn require_told(&self) -> Result<()> { self.state.require_accepted(Asks::Inspection) }

    async fn admit_prepare(&mut self, arguments: Parameters<'_>, cancellation: &CancellationToken) -> Result<Arc<EvaluationScope>> {
        cancellation.run_until_cancelled(async {
            self.state.revalidate().await?;
            self.state.require_accepted(Asks::Work)?;
            self.admit_control_arguments(arguments)
        }).await.ok_or_else(cancelled)?
    }

    fn admit_control_arguments(&self, arguments: Parameters<'_>) -> Result<Arc<EvaluationScope>> {
        let allocation = Arc::new(EvaluationScope::new(self.state.service.memory())?);
        allocation.reserve(control_argument_bytes(arguments, 256)?)?;
        Ok(allocation)
    }

    /// Runs one control statement: every refusal of the statement itself comes before the evaluation of an argument.
    async fn control(&mut self, statement: &ControlStatement, arguments: Parameters<'_>, arrow_execute: bool, cancellation: &CancellationToken, options: ControlExecutionOptions) -> Result<ControlResult> {
        self.state.revalidate().await?;
        self.admit_control(statement, arguments, options)?;
        let allocation = self.admit_control_arguments(arguments)?;
        let admitted = admitted_values(arguments)?;
        let arguments = admitted.as_deref().map_or(arguments, Parameters::Values);
        self.dispatch_control(statement, arguments, arrow_execute, allocation, cancellation).await
    }

    async fn dispatch_control(
        &mut self, statement: &ControlStatement, arguments: Parameters<'_>, arrow_execute: bool,
        allocation: Arc<EvaluationScope>, cancellation: &CancellationToken,
    ) -> Result<ControlResult> {
        match statement {
            ControlStatement::Begin(options) => self.declare_transaction(options, Declared::Begin, arguments, allocation, cancellation).await,
            ControlStatement::SetTransaction(options) => self.declare_transaction(options, Declared::SetTransaction, arguments, allocation, cancellation).await,
            other => self.dispatch_control_set(other, arguments, arrow_execute, allocation, cancellation).await,
        }
    }

    async fn dispatch_control_set(
        &mut self, statement: &ControlStatement, arguments: Parameters<'_>, arrow_execute: bool,
        allocation: Arc<EvaluationScope>, cancellation: &CancellationToken,
    ) -> Result<ControlResult> {
        match statement {
            ControlStatement::SetTimeZone(zone) => self.set_control(Asked::TimeZone(zone), arguments, allocation, cancellation).await,
            ControlStatement::SetClockTime(clock) => self.set_control(Asked::Clock(clock), arguments, allocation, cancellation).await,
            ControlStatement::SetAwaitToken(token) => self.set_control(Asked::AwaitToken(token), arguments, allocation, cancellation).await,
            ControlStatement::SetParameter { name, value } => self.set_control(Asked::Parameter { name, value }, arguments, allocation, cancellation).await,
            other => self.dispatch_control_session(other, arguments, arrow_execute, allocation, cancellation).await,
        }
    }

    async fn dispatch_control_session(
        &mut self, statement: &ControlStatement, arguments: Parameters<'_>, arrow_execute: bool,
        allocation: Arc<EvaluationScope>, cancellation: &CancellationToken,
    ) -> Result<ControlResult> {
        match statement {
            ControlStatement::Commit(mode) => self.commit_control(*mode, allocation).await,
            ControlStatement::Rollback => { self.state.rollback_tx()?; Ok(command("ROLLBACK", allocation)) }
            // The cursors are the front end's. One that keeps any between two statements closes them on this kind.
            ControlStatement::CloseAll => Ok(command("CLOSE CURSOR ALL", allocation)),
            // LISTEN is refused, so the session hears no channel that it could leave.
            ControlStatement::UnlistenAll => Ok(command("UNLISTEN", allocation)),
            other => self.dispatch_control_settings(other, arguments, arrow_execute, allocation, cancellation).await,
        }
    }

    async fn dispatch_control_settings(
        &mut self, statement: &ControlStatement, arguments: Parameters<'_>, arrow_execute: bool,
        allocation: Arc<EvaluationScope>, cancellation: &CancellationToken,
    ) -> Result<ControlResult> {
        match statement {
            ControlStatement::SetSessionCharacteristics(access) => { self.state.set_session_characteristics(*access)?; Ok(command("SET SESSION CHARACTERISTICS", allocation)) }
            ControlStatement::Reset(target) => { self.reset_control(target)?; Ok(command("RESET", allocation)) }
            other => self.dispatch_control_show_or_protocol(other, arguments, arrow_execute, allocation, cancellation).await,
        }
    }

    async fn dispatch_control_show_or_protocol(
        &mut self, statement: &ControlStatement, arguments: Parameters<'_>, arrow_execute: bool,
        allocation: Arc<EvaluationScope>, cancellation: &CancellationToken,
    ) -> Result<ControlResult> {
        match statement {
            ControlStatement::Discard(target) => { self.discard_control(*target)?; Ok(command(discard_tag(*target), allocation)) }
            ControlStatement::ShowTransactionIsolationLevel => self.show_transaction_isolation_level(cancellation).await.map(ControlResult::Rows),
            ControlStatement::ShowSessionParameter { name } => self.show(name, false, cancellation).await.map(ControlResult::Rows),
            ControlStatement::Show { name } => self.show(name, statement.requires_read_transaction(), cancellation).await.map(ControlResult::Rows),
            other => self.dispatch_control_protocol(other, arguments, arrow_execute, allocation, cancellation).await,
        }
    }

    async fn dispatch_control_protocol(
        &mut self, statement: &ControlStatement, arguments: Parameters<'_>, arrow_execute: bool,
        allocation: Arc<EvaluationScope>, cancellation: &CancellationToken,
    ) -> Result<ControlResult> {
        match statement {
            ControlStatement::Prepare { name, source } => prepare_control(name, source, allocation),
            ControlStatement::Execute { name, arguments: expressions } => self.execute_prepared_control(name, expressions, arguments, arrow_execute, allocation, cancellation).await,
            ControlStatement::CopyOut { .. } => Err(Anomaly::from_code(crate::errors::COPY_OUT_FRONTEND, "COPY TO STDOUT requires a streaming copy frontend")),
            ControlStatement::CopyIn { table, format } => copy_control(table, *format, allocation),
            _ => Err(invalid("Unexpected control statement variant")),
        }
    }

    /// Refuses a statement that the transaction does not accept, one that tells or sets the progress of the database for a
    /// session that may not know it, and one with too few arguments.
    fn admit_control(&self, statement: &ControlStatement, arguments: Parameters<'_>, options: ControlExecutionOptions) -> Result<()> {
        self.state.require_accepted(asks(statement, options))?;
        if needs_progress_authority(progress_asked(statement)) { self.state.service.require_progress_authority()?; }
        if arguments.width() < statement.parameter_count() {
            return Err(Anomaly::from_code(rtdb_plan::errors::MISSING_PARAMETER, "Control statement has fewer parameters than its expressions"));
        }
        Ok(())
    }

    async fn commit_control(&mut self, mode: Option<CommitMode>, allocation: Arc<EvaluationScope>) -> Result<ControlResult> {
        // As in PostgreSQL, a COMMIT after a failure that the client was told is a rollback, and its tag says so.
        if matches!(control_step::commit_control_action(self.state.failure_is_told()), CommitControlAction::RollbackToldFailure) {
            self.state.rollback_tx()?;
            return Ok(command("ROLLBACK", allocation));
        }
        let result = self.state.commit_tx(mode).await?.applied()?;
        Ok(ControlResult::Command { tag: "COMMIT".into(), transaction: Some(result), parameter_status: None, allocation })
    }

    fn reset_control(&mut self, target: &ResetTarget) -> Result<()> {
        match target {
            ResetTarget::All => self.state.reset_settings(),
            ResetTarget::Setting(name) => self.state.set_parameter(name, None),
        }
    }

    fn discard_control(&mut self, target: DiscardTarget) -> Result<()> {
        match target {
            DiscardTarget::All => self.state.reset(),
            DiscardTarget::Plans | DiscardTarget::Temporary | DiscardTarget::Sequences => Ok(()),
        }
    }

    /// Evaluates the arguments of an EXECUTE as one read. Their Arrow form keeps the buffers of the caller.
    async fn execute_prepared_control(
        &mut self, name: &str, expressions: &[Expr], arguments: Parameters<'_>, arrow: bool, allocation: Arc<EvaluationScope>,
        cancellation: &CancellationToken,
    ) -> Result<ControlResult> {
        let context = self.query_context_with(cancellation, false).await?;
        let bound = control_argument_bytes(arguments, 8192)?;
        let scratch_bytes = control_step::execute_scratch_bytes(bound, expressions.len())
            .ok_or_else(|| invalid("EXECUTE allocation size overflow"))?;
        let _scratch = context.memory.reserve(scratch_bytes)?;
        let eval = ControlEval {
            session: &context.session_env,
            instant: context.statement_instant,
            memory: &context.memory,
            allocation: &allocation,
            parameters: arguments,
            entropy: context.entropy(),
            catalog: Some(&context.catalog),
        };
        if arrow {
            let arguments = execute_arguments(expressions, &eval, &context.memory, &allocation).await?;
            allocation.reserve(name.len())?;
            return Ok(ControlResult::ExecuteArrow { name: name.to_owned(), arguments, allocation });
        }
        eval_execute_values(name, expressions, &eval, &context.memory, Arc::clone(&allocation))
    }

    fn control_context<'a>(
        &'a self,
        session_env: &'a SessionEnv,
        parameters: Parameters<'a>,
        allocation: &'a EvaluationScope,
        entropy: Option<&'a dyn bijection_effects::Entropy>,
        catalog: Option<&'a dyn PgCatalogLookup>,
    ) -> ControlEval<'a> {
        let instant = StatementInstant::observed_instant(self.state.service.query_instant(), None);
        ControlEval {
            session: session_env,
            instant,
            memory: self.state.service.memory(),
            allocation,
            parameters,
            entropy,
            catalog,
        }
    }

    async fn show_transaction_isolation_level(&mut self, cancellation: &CancellationToken) -> Result<QueryCursor> {
        let context = self.query_context_with(cancellation, true).await?;
        self.isolation_rows(context)
    }

    fn isolation_rows(&self, context: Arc<QueryContext>) -> Result<QueryCursor> {
        let isolation = if control_step::show_isolation_is_serializable(self.state.is_read_write()) { "serializable" } else { "read committed" };
        let reservation = context.memory.reserve(8192)?;
        let mut binder = Binder::default();
        let schema = Schema::new(vec![binder.field("transaction_isolation", None, LogicalType::Scalar(ScalarType::Utf8))?])?;
        QueryCursor::from_rows(schema, vec![vec![Value::Utf8(isolation.into())]], context, reservation)
    }

    async fn show_context(&mut self, checked: bool, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        if checked {
            self.query_context_with(cancellation, true).await
        } else {
            let basis = self.state.inspection_basis()?;
            self.state.service.inspection_context(self.state.database(), &basis, self.state.application_name(), cancellation).await
        }
    }

    async fn show(&mut self, name: &str, checked: bool, cancellation: &CancellationToken) -> Result<QueryCursor> {
        let context = self.show_context(checked, cancellation).await?;
        self.show_rows(name, checked, context)
    }

    /// Execute a read-dependent SHOW against the caller's already admitted statement basis.
    pub fn inspect_admitted(
        &self, control: SessionControl<'_>, admission: crate::StatementAdmission,
    ) -> Result<crate::ResultCursor> {
        self.require_accepted(Some(control), ControlExecutionOptions::default())?;
        let context = admission.open_read()?.0;
        match control.0 {
            ControlStatement::Show { name } if control.requires_read_transaction() =>
                self.show_rows(name, true, context),
            ControlStatement::ShowTransactionIsolationLevel => self.isolation_rows(context),
            _ => return Err(invalid("Expected a read-dependent SHOW")),
        }.map(crate::ResultCursor::from)
    }

    fn show_rows(&self, name: &str, checked: bool, context: Arc<QueryContext>) -> Result<QueryCursor> {
        let data = self.collect_show_data(name, checked, &context)?;
        let reservation = context.memory.reserve(data.bound)?;
        let (fields, rows) = self.build_show_rows(name, checked, &context, data)?;
        let mut binder = Binder::default();
        let schema = Schema::new(fields.into_iter().map(|(name, ty)| binder.field(name, None, ty)).collect::<Result<Vec<_>>>()?)?;
        QueryCursor::from_rows(schema, rows, context, reservation)
    }

    fn collect_show_data(&self, name: &str, checked: bool, context: &QueryContext) -> Result<ShowData<impl AsRef<[u8]>>> {
        let progress = progress_shown(shown(name), checked);
        let setting = self.state.settings().show(name);
        let await_token = if progress.await_token { self.state.effective_await_token()? } else { None };
        let snapshot_token = if progress.snapshot_token { Some(show_snapshot_token(context)?) } else { None };
        let error = match self.state.last_submitted() { Some(tx) if progress.last_error => tx.encoded_error()?, _ => None };
        let databases = self.visible_show_databases(progress.databases)?;
        let bound = compute_show_bound(setting.as_deref(), await_token.as_deref(), snapshot_token.as_deref(), error.as_ref().map(|e| e.as_ref().len()), &databases)?;
        Ok(ShowData { setting, await_token, snapshot_token, error, databases, bound })
    }

    fn visible_show_databases(&self, load: bool) -> Result<Vec<String>> {
        if !load { return Ok(Vec::new()); }
        self.state.service.admit_await_floor(self.state.effective_read_floor())?;
        Ok(self.state.service.visible_databases()?.into_keys().collect())
    }

    fn build_show_rows<'a, E: AsRef<[u8]>>(&self, name: &'a str, checked: bool, context: &QueryContext, data: ShowData<E>) -> Result<(Vec<(&'a str, LogicalType)>, Vec<Vec<Value>>)> {
        let text = LogicalType::Scalar(ScalarType::Utf8);
        let (ty, value) = match row_shown(show_row(name), checked) {
            ShowRow::Submitted => return Ok(self.show_latest_submitted_rows(data, text)),
            ShowRow::Completed => return show_latest_completed_rows(context, &data.databases, text),
            ShowRow::Read(cell) => show_read_cell(cell, checked, context, data.snapshot_token, text)?,
            ShowRow::Session(cell) => self.show_session_cell(cell, data, text),
            ShowRow::Fixed(cell) => show_fixed_cell(cell, text),
        };
        Ok((vec![(name, ty)], vec![vec![value]]))
    }

    fn show_session_cell<E: AsRef<[u8]>>(&self, cell: SessionCell, data: ShowData<E>, text: LogicalType) -> (LogicalType, Value) {
        let value = match cell {
            SessionCell::ReadOnly => Value::Utf8(switch_word(self.state.shows_read_only(), "on", "off").into()),
            SessionCell::ApplicationName => Value::Utf8(self.state.application_name().into()),
            SessionCell::AwaitToken => text_or_null(data.await_token),
            SessionCell::Setting => text_or_null(data.setting),
        };
        (text.maybe(), value)
    }

    fn show_latest_submitted_rows<E: AsRef<[u8]>>(&self, data: ShowData<E>, text: LogicalType) -> (Vec<(&'static str, LogicalType)>, Vec<Vec<Value>>) {
        let integer = LogicalType::Scalar(ScalarType::I64);
        let instant = LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) });
        let fields = vec![("tx_id", integer.maybe()), ("system_time", instant.maybe()), ("committed", LogicalType::Scalar(ScalarType::Bool).maybe()), ("error", text.clone().maybe()), ("await_token", text.maybe())];
        let rows = self.state.last_submitted().map(|tx| {
            let key = tx.tx_key();
            let err = data.error.as_ref().map_or(Value::Null, |error| Value::Utf8(String::from_utf8_lossy(error.as_ref()).into_owned()));
            vec![Value::I64(key.tx_id.0), timestamp(key.system_time), Value::Bool(tx.committed()), err, data.await_token.map_or(Value::Null, Value::Utf8)]
        }).into_iter().collect();
        (fields, rows)
    }

}

struct ShowData<E> {
    setting: Option<String>,
    await_token: Option<String>,
    snapshot_token: Option<String>,
    error: Option<E>,
    databases: Vec<String>,
    bound: usize,
}

fn eval_execute_values(
    name: &str, expressions: &[Expr], eval: &ControlEval<'_>, memory: &Arc<MemoryBudget>, allocation: Arc<EvaluationScope>,
) -> Result<ControlResult> {
    let arguments = expressions.iter().map(|expression| eval.eval(expression)).collect::<Result<Vec<_>>>()?;
    let actual = arguments.iter().try_fold(0usize, |bytes, value| size(bytes, value.retained_bytes()?))?;
    let total = control_step::execute_values_reserve_bytes(actual, name.len()).ok_or_else(oversized)?;
    let reservation = memory.reserve(total)?;
    allocation.reserve(name.len())?;
    Ok(ControlResult::Execute { name: name.to_owned(), arguments, reservation, allocation })
}

fn show_snapshot_token(context: &QueryContext) -> Result<String> {
    context.snapshot_token().map(str::to_owned).ok_or_else(|| {
        Anomaly::from_code(crate::errors::INVALID_SNAPSHOT_TOKEN, "No SQL snapshot token is present on this statement")
    })
}

/// The names whose SHOW has a row of its own. Every other name is that of a setting.
const SHOW_ROWS: [(&str, ShowRow); 10] = [
    ("snapshot_token", ShowRow::Read(ReadCell::SnapshotToken)),
    ("clock_time", ShowRow::Read(ReadCell::ClockTime)),
    ("timezone", ShowRow::Read(ReadCell::TimeZone)),
    ("transaction_read_only", ShowRow::Session(SessionCell::ReadOnly)),
    ("application_name", ShowRow::Session(SessionCell::ApplicationName)),
    ("await_token", ShowRow::Session(SessionCell::AwaitToken)),
    ("rtdb_bounded_retry", ShowRow::Fixed(FixedCell::BoundedRetry)),
    // No session has another value: `SET` refuses it (`settings/known.rs`).
    ("standard_conforming_strings", ShowRow::Fixed(FixedCell::StandardStrings)),
    ("latest_submitted_tx", ShowRow::Submitted),
    ("latest_completed_txs", ShowRow::Completed),
];

fn show_row(name: &str) -> ShowRow {
    SHOW_ROWS.iter().find(|(known, _)| *known == name).map_or(ShowRow::Session(SessionCell::Setting), |(_, row)| *row)
}

fn show_read_cell(
    cell: ReadCell, checked: bool, context: &QueryContext, snapshot_token: Option<String>, text: LogicalType,
) -> Result<(LogicalType, Value)> {
    match cell {
        ReadCell::SnapshotToken => Ok((text, Value::Utf8(snapshot_token.map_or_else(String::new, |token| token)))),
        ReadCell::ClockTime => show_clock_time(context),
        ReadCell::TimeZone => Ok((if checked { text } else { text.maybe() }, Value::Utf8(context.timezone.clone()))),
    }
}

fn show_clock_time(context: &QueryContext) -> Result<(LogicalType, Value)> {
    let zone = Some(context.timezone.clone());
    let ty = LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: zone.clone() });
    Ok((ty, Value::timestamp(context.current_time.as_micros()?.0, TimeUnit::Microsecond, zone)?))
}

fn show_fixed_cell(cell: FixedCell, text: LogicalType) -> (LogicalType, Value) {
    match cell {
        FixedCell::BoundedRetry => (text, Value::Utf8("1".into())),
        FixedCell::StandardStrings => (LogicalType::Scalar(ScalarType::Bool).maybe(), Value::Bool(true)),
    }
}

fn text_or_null(text: Option<String>) -> Value { text.map_or(Value::Null, Value::Utf8) }

fn compute_show_bound(
    setting: Option<&str>, await_token: Option<&str>, snapshot_token: Option<&str>,
    error_len: Option<usize>, databases: &[String],
) -> Result<usize> {
    let mut bound = 8192usize;
    for (len, overflow) in [
        (setting.map(str::len), "SHOW allocation size overflow"),
        (await_token.map(str::len), "SHOW token size overflow"),
        (snapshot_token.map(str::len), "SHOW token size overflow"),
        (error_len, "SHOW error size overflow"),
    ] {
        bound = control_step::show_part_bound_add(bound, len).ok_or_else(|| invalid(overflow))?;
    }
    for name in databases { bound = control_step::show_db_bound_add(bound, name.len()).ok_or_else(|| invalid("SHOW database name size overflow"))?; }
    Ok(bound)
}

fn show_latest_completed_rows(
    context: &QueryContext, databases: &[String], text: LogicalType,
) -> Result<(Vec<(&'static str, LogicalType)>, Vec<Vec<Value>>)> {
    let integer = LogicalType::Scalar(ScalarType::I64);
    let instant = LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) });
    let fields = vec![("db_name", text), ("part", LogicalType::Scalar(ScalarType::I32)), ("tx_id", integer.maybe()), ("system_time", instant.maybe())];
    let rows = databases.iter().map(|name| {
        let key = context.catalog.database(name)?.partitions().first().and_then(|partition| partition.snapshot().tx_basis());
        Ok(vec![Value::Utf8(name.clone()), Value::I32(0), key.map_or(Value::Null, |key| Value::I64(key.tx_id.0)), key.map_or(Value::Null, |key| timestamp(key.system_time))])
    }).collect::<Result<Vec<_>>>()?;
    Ok((fields, rows))
}

fn progress_asked(statement: &ControlStatement) -> ProgressAsked {
    match statement {
        ControlStatement::SetAwaitToken(_) => ProgressAsked::Sets,
        ControlStatement::Show { name } => ProgressAsked::Shows(shown(name)),
        _ => ProgressAsked::Nothing,
    }
}

/// The values of a caller as SQL reads them. Arrow arguments are read in place.
fn admitted_values(arguments: Parameters<'_>) -> Result<Option<Vec<Value>>> {
    let Parameters::Values(values) = arguments else { return Ok(None) };
    rtdb_storage_encoding::client_input::validate_client_parameters(values)?;
    values.iter().cloned().map(|mut value| {
        rtdb_columnar::admit_execution_value(&mut value)?;
        Ok(value)
    }).collect::<Result<Vec<_>>>().map(Some)
}

fn discard_tag(target: DiscardTarget) -> &'static str {
    match target {
        DiscardTarget::All => "DISCARD ALL",
        DiscardTarget::Plans => "DISCARD PLANS",
        DiscardTarget::Temporary => "DISCARD TEMP",
        DiscardTarget::Sequences => "DISCARD SEQUENCES",
    }
}

fn prepare_control(name: &str, source: &str, allocation: Arc<EvaluationScope>) -> Result<ControlResult> {
    allocation.reserve(size(name.len(), source.len())?)?;
    Ok(ControlResult::Prepare { name: name.to_owned(), source: source.to_owned(), allocation })
}

fn copy_control(table: &[Identifier], format: Option<CopyFormat>, allocation: Arc<EvaluationScope>) -> Result<ControlResult> {
    allocation.reserve(table.iter().try_fold(256usize, |bytes, identifier| size(bytes, size(identifier.text.len(), 128)?))?)?;
    Ok(ControlResult::CopyIn { target: CopyTarget(table.to_vec()), format, allocation })
}

fn shown(name: &str) -> Shown {
    match name {
        "await_token" => Shown::AwaitToken,
        "latest_submitted_tx" => Shown::LatestSubmitted,
        "latest_completed_txs" => Shown::LatestCompleted,
        "snapshot_token" => Shown::SnapshotToken,
        _ => Shown::Other,
    }
}

fn asks(statement: &ControlStatement, options: ControlExecutionOptions) -> Asks {
    let is_end = matches!(statement, ControlStatement::Commit(_) | ControlStatement::Rollback);
    match control_step::control_asks_kind(is_end, options.allow_failed_inspection, statement.is_show(), statement.requires_read_transaction()) {
        ControlAskKind::End => Asks::End,
        ControlAskKind::Inspection => Asks::Inspection,
        ControlAskKind::Work => Asks::Work,
    }
}

/// `sets_zone` says that the expressions are those of a statement that sets the time zone.
fn control_session_env(timezone: &str, sets_zone: bool, database: &str, asker: Asker) -> Result<Arc<SessionEnv>> {
    use crate::settings::zone_step::{Ground, ground};
    let own = rtdb_storage_encoding::zone::ZoneId::parse(timezone);
    let zone = match ground(own.is_ok(), sets_zone) {
        Ground::Utc => rtdb_storage_encoding::zone::ZoneId::utc(),
        Ground::Session | Ground::Refused => own?,
    };
    let session_memory = MemoryBudget::new(32 << 20);
    SessionEnv::new(
        zone,
        DeclaredLocale::root(),
        asker,
        database,
        ServerIdentity::current(),
        &session_memory,
    )
}

/// Retain `allocation` until returned settings are installed into charged session state or dropped.
/// `catalog` must be the captured basis when an expression resolves relation names.
/// Evaluation stays on the caller's future; dropping it cancels SLEEP without installing partial settings.
pub async fn transaction_settings(options: &TransactionOptions, parameters: &[Value], timezone: &str, session_timezone: &str, current_time: impl Into<rtdb_storage_encoding::instant_text::Instant>, memory: &Arc<MemoryBudget>, allocation: &EvaluationScope, catalog: Option<&dyn PgCatalogLookup>) -> Result<TransactionSettings> {
    evaluate_transaction_settings(options, Parameters::Values(parameters), timezone, session_timezone, "rtdb", Asker::in_public(None), current_time, None, memory, allocation, catalog).await
}

#[allow(clippy::too_many_arguments)]
async fn evaluate_transaction_settings(
    options: &TransactionOptions,
    parameters: Parameters<'_>,
    timezone: &str,
    session_timezone: &str,
    database: &str,
    asker: Asker,
    current_time: impl Into<rtdb_storage_encoding::instant_text::Instant>,
    entropy: Option<&dyn bijection_effects::Entropy>,
    memory: &Arc<MemoryBudget>,
    allocation: &EvaluationScope,
    catalog: Option<&dyn PgCatalogLookup>,
) -> Result<TransactionSettings> {
    let instant = StatementInstant::observed_instant(current_time.into(), None);
    let initial_session = control_session_env(timezone, options.timezone.is_some(), database, asker.clone())?;
    let initial = ControlEval {
        session: &initial_session,
        instant,
        memory,
        allocation,
        parameters,
        entropy,
        catalog,
    };
    let timezone_update = update_string(options.timezone.as_ref(), &initial, "TIMEZONE").await?;
    let timezone = updated_timezone(&timezone_update, session_timezone, timezone)?;
    let next_session = if timezone == initial_session.timezone_str() {
        initial_session
    } else {
        control_session_env(&timezone, false, database, asker)?
    };
    let eval = ControlEval {
        session: &next_session,
        instant,
        memory,
        allocation,
        parameters,
        entropy,
        catalog,
    };
    let access = eval_access_settings(options.access.as_ref(), &eval, &timezone, memory).await?;
    Ok(TransactionSettings { access, timezone: timezone_update })
}

/// The zone in which the other options are read: the one that the statement sets, or the one that it leaves.
fn updated_timezone(update: &OptionUpdate<String>, session: &str, current: &str) -> Result<String> {
    match update {
        OptionUpdate::Set(timezone) => rtdb_lang::normalize_timezone(timezone),
        OptionUpdate::Clear => Ok(session.to_owned()),
        OptionUpdate::Unchanged => Ok(current.to_owned()),
    }
}

async fn eval_access_settings(
    access: Option<&ControlAccessOptions>, eval: &ControlEval<'_>, timezone: &str, memory: &Arc<MemoryBudget>,
) -> Result<Option<AccessSettings>> {
    match access {
        None => Ok(None),
        Some(ControlAccessOptions::ReadOnly(options)) => eval_readonly_settings(options, eval, timezone).await.map(Some),
        Some(ControlAccessOptions::ReadWrite(options)) => eval_readwrite_settings(options, eval, timezone, memory).await.map(Some),
    }
}

async fn eval_readonly_settings(
    options: &rtdb_plan::ReadOnlyOptions, eval: &ControlEval<'_>, timezone: &str,
) -> Result<AccessSettings> {
    let instant = |value| eval_optional_timestamp(value, timezone);
    Ok(AccessSettings::ReadOnly(ReadOnlySettings {
        snapshot_token: update_string(options.snapshot_token.as_ref(), eval, "Transaction token").await?,
        snapshot_time: update(options.snapshot_time.as_ref(), eval, instant).await?,
        clock_time: clock_update(options.clock_time.as_ref(), eval).await?,
        await_token: update_string(options.await_token.as_ref(), eval, "Transaction token").await?,
    }))
}

async fn eval_readwrite_settings(
    options: &rtdb_plan::ReadWriteOptions, eval: &ControlEval<'_>, timezone: &str, memory: &Arc<MemoryBudget>,
) -> Result<AccessSettings> {
    let instant = |value| eval_optional_timestamp(value, timezone);
    Ok(AccessSettings::ReadWrite(ReadWriteSettings {
        key: None,
        system_time: update(options.system_time.as_ref(), eval, instant).await?,
        user_metadata: update(options.metadata.as_ref(), eval, |value| eval_optional_metadata(value, memory)).await?,
        asynchronous: update(options.asynchronous.as_ref(), eval, eval_optional_async).await?,
    }))
}

fn eval_optional_timestamp(value: Value, timezone: &str) -> Result<Option<Timestamp>> {
    if matches!(value, Value::Null | Value::Undefined) { Ok(None) } else { rtdb_lang::timestamp_micros(&value, timezone).map(Some) }
}

fn eval_optional_metadata(value: Value, memory: &Arc<MemoryBudget>) -> Result<Option<UserMetadata>> {
    match value { Value::Null | Value::Undefined => Ok(None), value => UserMetadata::new(value, memory).map(Some) }
}

fn eval_optional_async(value: Value) -> Result<Option<bool>> {
    match value { Value::Null | Value::Undefined => Ok(None), Value::Bool(value) => Ok(Some(value)), _ => Err(invalid("ASYNC requires a boolean")) }
}

async fn update<T>(option: Option<&ControlValue>, context: &ControlEval<'_>, convert: impl FnOnce(Value) -> Result<Option<T>>) -> Result<OptionUpdate<T>> {
    Ok(match option { None => OptionUpdate::Unchanged, Some(ControlValue::Default) => OptionUpdate::Clear,
        Some(ControlValue::Expression(expression)) => match convert(context.eval(expression)?)? { Some(value) => OptionUpdate::Set(value), None => OptionUpdate::Clear },
        Some(ControlValue::TimestampLiteral(_)) => return Err(invalid("An unadmitted timestamp literal requires CLOCK_TIME resolution")),
    })
}
async fn update_string(option: Option<&ControlValue>, context: &ControlEval<'_>, name: &str) -> Result<OptionUpdate<String>> {
    if let Some(ControlValue::Expression(expression)) = option {
        return Ok(control_string(expression, context, name).await?.map_or(OptionUpdate::Clear, OptionUpdate::Set));
    }
    update(option, context, |value| string(value, name)).await
}

async fn control_string(expression: &Expr, context: &ControlEval<'_>, option: &str) -> Result<Option<String>> {
    match parameter_string(expression, context)? {
        Some(told) => Ok(told),
        None => string(context.eval(expression)?, option),
    }
}

/// What an Arrow parameter gives for a string, or none where the expression has to be evaluated.
fn parameter_string(expression: &Expr, context: &ControlEval<'_>) -> Result<Option<Option<String>>> {
    let Some(cell) = context.parameter_cell(expression) else { return Ok(None) };
    match control_step::string_cell(cell.is_null()?, cell.is_undefined()?, cell.utf8()) {
        StringCell::Null => Ok(Some(None)),
        StringCell::Evaluate => Ok(None),
        StringCell::Text(text) => {
            context.allocation().reserve(size(std::mem::size_of::<Value>(), text.len())?)?;
            Ok(Some(Some(text.to_owned())))
        }
    }
}

async fn session_parameter_text(expression: &Expr, context: &ControlEval<'_>, allocation: &EvaluationScope) -> Result<Option<String>> {
    if let Some(text) = parameter_arrow_text(expression, context, allocation)? { return Ok(Some(text)); }
    let value = session_parameter_value(expression, context, allocation)?;
    allocation.reserve(value.text_allocation_bound()?)?;
    if null_value(&value) { return Ok(None); }
    let Value::Utf8(text) = context.scalar_str(value)? else { return Err(invalid("Session parameter could not be formatted")); };
    Ok(Some(text))
}

fn parameter_arrow_text(expression: &Expr, context: &ControlEval<'_>, allocation: &EvaluationScope) -> Result<Option<String>> {
    match context.selected_parameter_cell(expression)? {
        Some(cell) => rtdb_lang::arrow_text(cell, allocation),
        None => Ok(None),
    }
}

/// A duration literal keeps its own text. Every other expression is evaluated.
fn session_parameter_value(expression: &Expr, context: &ControlEval<'_>, allocation: &EvaluationScope) -> Result<Value> {
    let Expr::DurationLiteral(value) = expression else { return context.eval(expression) };
    allocation.reserve(rtdb_storage_encoding::temporal_text::DurationLiteral::MAX_TEXT_LEN)?;
    Ok(Value::Utf8(value.to_iso_string()))
}

fn null_value(value: &Value) -> bool { matches!(value, Value::Null | Value::Undefined) }

fn null_literal(expression: &Expr) -> bool { matches!(expression, Expr::Literal(Value::Null | Value::Undefined)) }

async fn clock_update(option: Option<&ControlValue>, context: &ControlEval<'_>) -> Result<OptionUpdate<rtdb_storage_encoding::instant_text::Instant>> {
    if let Some(ControlValue::TimestampLiteral(text)) = option {
        return rtdb_storage_encoding::sql_time::parse_sql_timestamp_instant(text, context.timezone_str()).map(OptionUpdate::Set);
    }
    update(option,context,|value| if matches!(value,Value::Null | Value::Undefined) { Ok(None) }
        else { rtdb_lang::query_clock_instant(&value,context.timezone_str()).map(Some) }).await
}
fn string(value: Value, option: &str) -> Result<Option<String>> {
    match value { Value::Null | Value::Undefined => Ok(None), Value::Utf8(value) => Ok(Some(value)), _ => Err(invalid(format!("{option} requires a string"))) }
}
fn value_contains_regclass(value: &Value) -> bool {
    match value {
        Value::RegClass(_) => true,
        Value::Set(values) => any_regclass(values.iter()),
        Value::Struct(fields) => any_regclass(fields.values()),
        Value::Map { entries, .. } => map_contains_regclass(entries),
        other => list_value_contains_regclass(other),
    }
}

fn any_regclass<'v>(mut values: impl Iterator<Item = &'v Value>) -> bool { values.any(value_contains_regclass) }

fn list_value_contains_regclass(value: &Value) -> bool {
    match value {
        Value::List(values) | Value::FixedSizeList(values) => list_contains_regclass(values.view()),
        _ => false,
    }
}

fn list_contains_regclass(view: rtdb_storage_encoding::list_value::ListView<'_>) -> bool {
    matches!(view, rtdb_storage_encoding::list_value::ListView::Values(values) if values.iter().any(value_contains_regclass))
}

fn map_contains_regclass(entries: &[(Value, Value)]) -> bool {
    entries.iter().any(|(key, value)| value_contains_regclass(key) || value_contains_regclass(value))
}

fn control_requires_catalog(expression: &Expr, arguments: Parameters<'_>) -> bool {
    if expression.volatility() >= rtdb_lang::Volatility::Stable { return true; }
    let mut required = false;
    expression.visit(&mut |expr| {
        if let Expr::Parameter { index, .. } = expr {
            required |= parameter_contains_regclass(arguments, *index);
        }
    });
    required
}

fn parameter_contains_regclass(arguments: Parameters<'_>, index: usize) -> bool {
    arguments.known(index).is_some_and(value_contains_regclass) || arguments.arrow_cell(index).is_some_and(arrow_contains_regclass)
}
fn arrow_contains_regclass(cell: rtdb_columnar::ArrowCell<'_>) -> bool {
    let Ok(cell) = cell.physical() else { return false; };
    let Ok(ty) = cell.logical_type() else { return false; };
    ty == LogicalType::Scalar(ScalarType::RegClass) || (regclass_type(&ty) && arrow_children_contain_regclass(cell))
}
fn arrow_children_contain_regclass(cell: rtdb_columnar::ArrowCell<'_>) -> bool {
    any_cell_regclass(cell.structure()) || any_cell_regclass(cell.sequence())
}
fn any_cell_regclass<'a>(children: Option<impl Iterator<Item = rtdb_columnar::ArrowCell<'a>>>) -> bool {
    children.is_some_and(|mut children| children.any(arrow_contains_regclass))
}
fn regclass_type(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Scalar(ScalarType::RegClass) => true,
        LogicalType::List { element, .. } | LogicalType::Maybe(element) | LogicalType::RunEndEncoded { value: element, .. } => regclass_type(element),
        LogicalType::Union(legs) => any_regclass_type(legs.iter()),
        LogicalType::Struct(fields) => any_regclass_type(fields.values()),
        _ => false,
    }
}
fn any_regclass_type<'t>(mut types: impl Iterator<Item = &'t LogicalType>) -> bool { types.any(regclass_type) }

fn control_argument_bytes(arguments: Parameters<'_>, base: usize) -> Result<usize> {
    (0..arguments.width()).try_fold(base, |bytes, index| {
        let retained = if let Some(cell) = arguments.arrow_cell(index) {
            arrow_arg_retained_bytes(cell)?
        } else {
            arguments.get(index)?.map(Value::retained_bytes).transpose()?.map_or(0, |b| b)
        };
        size(bytes, retained)
    })
}

fn arrow_arg_retained_bytes(cell: rtdb_columnar::ArrowCell<'_>) -> Result<usize> {
    let payload = if let Some((values, range)) = cell.float_list_span() {
        let kind = match values {
            rtdb_storage_encoding::list_value::ListView::F32(_) => FloatListKind::F32,
            rtdb_storage_encoding::list_value::ListView::F64(_) => FloatListKind::F64,
            _ => FloatListKind::Other,
        };
        control_step::float_list_payload_bytes(range.len(), kind)
            .ok_or_else(|| invalid("Control allocation size overflow"))?
    } else {
        cell.payload_bytes()?
    };
    size(std::mem::size_of::<Value>(), payload)
}

async fn execute_arguments(expressions: &[Expr], eval: &ControlEval<'_>, memory: &Arc<MemoryBudget>, allocation: &EvaluationScope) -> Result<FundedBatch> {
    use arrow_schema::Schema as ArrowSchema;

    let schema_bytes = control_step::execute_schema_charge_bytes(expressions.len())
        .ok_or_else(|| invalid("EXECUTE allocation size overflow"))?;
    let schema_charge = memory.reserve(schema_bytes)?;
    let mut fields = Vec::with_capacity(expressions.len());
    let mut columns = Vec::with_capacity(expressions.len());
    for (position, expression) in expressions.iter().enumerate() {
        let name = format!("?_{position}");
        let (field, column) = execute_one_argument(&name, expression, eval, memory, allocation)?;
        fields.push(field);
        columns.push(column);
    }
    Ok(FundedBatch::from_columns(Arc::new(ArrowSchema::new(fields)), columns, 1)?.with_schema_reservation(schema_charge))
}

fn execute_one_argument(
    name: &str, expression: &Expr, eval: &ControlEval<'_>, memory: &Arc<MemoryBudget>, allocation: &EvaluationScope,
) -> Result<(arrow_schema::Field, FundedColumn)> {
    if let Some(column) = execute_parameter(name, expression, eval, memory, allocation)? { return Ok(column); }
    if let Some(cell) = eval.selected_parameter_cell(expression)?
        && let Some(column) = selected_execute_list(name, cell, memory, allocation)?
    {
        return Ok(column);
    }
    execute_evaluated_argument(name, expression, eval, memory)
}

/// Forwards the cell of a bare parameter that holds a float list or a scalar.
fn execute_parameter(
    name: &str, expression: &Expr, eval: &ControlEval<'_>, memory: &Arc<MemoryBudget>, allocation: &EvaluationScope,
) -> Result<Option<(arrow_schema::Field, FundedColumn)>> {
    let Some(cell) = eval.parameter_cell(expression) else { return Ok(None) };
    match try_execute_float_list_param(name, cell, memory, allocation)? {
        Some(column) => Ok(Some(column)),
        None => execute_scalar_cell(name, cell, memory),
    }
}

fn try_execute_float_list_param(
    name: &str, cell: rtdb_columnar::ArrowCell<'_>, memory: &Arc<MemoryBudget>, allocation: &EvaluationScope,
) -> Result<Option<(arrow_schema::Field, FundedColumn)>> {
    if cell.float_list_span().is_none() { return Ok(None); }
    let cell = cell.physical()?;
    allocation.reserve(cell.observed_type_bytes()?)?;
    let source = cell.field.clone().with_name(name);
    let observed = cell.observed_type()?;
    let target = if untyped_list(&observed) { source.clone() } else { rtdb_columnar::to_field(name, &observed)? };
    let array = cell.array.slice(cell.row, 1);
    if source.data_type() == target.data_type() {
        return Ok(Some((target, bounded_column(memory, array.get_array_memory_size(), || Ok(array))?)));
    }
    try_relayout_float_list(array, &source, &target, memory)
}

/// A list of no value or only nulls tells no element type of its own.
fn untyped_list(ty: &LogicalType) -> bool {
    matches!(ty, LogicalType::List { element, .. } if matches!(element.as_ref(), LogicalType::Nothing | LogicalType::Null))
}

fn try_relayout_float_list(
    array: arrow_array::ArrayRef, source: &arrow_schema::Field, target: &arrow_schema::Field, memory: &Arc<MemoryBudget>,
) -> Result<Option<(arrow_schema::Field, FundedColumn)>> {
    let Ok(bound) = rtdb_columnar::arrow_relayout_bound(array.as_ref(), source, target) else { return Ok(None); };
    let _scratch = memory.reserve(bound)?;
    let Ok((field, array)) = rtdb_columnar::relayout_arrow_column(array, source, target) else { return Ok(None); };
    Ok(Some((field, bounded_column(memory, array.get_array_memory_size(), || Ok(array))?)))
}

fn execute_evaluated_argument(
    name: &str, expression: &Expr, eval: &ControlEval<'_>, memory: &Arc<MemoryBudget>,
) -> Result<(arrow_schema::Field, FundedColumn)> {
    let value = eval.eval(expression)?;
    let logical = value.logical_type();
    let field = rtdb_columnar::to_field(name, &logical)?;
    let values = std::slice::from_ref(&value);
    let column = match packed_execute_list(&field, &value, memory)? {
        Some(column) => column,
        None => rtdb_columnar::copy_funded_column(&logical, values, memory)?,
    };
    Ok((field, column))
}

/// Builds one EXECUTE argument column under its declared construction bound.
fn bounded_column(memory: &Arc<MemoryBudget>, bound: usize, build: impl FnOnce() -> Result<arrow_array::ArrayRef>) -> Result<FundedColumn> {
    rtdb_columnar::kernel::run_bounded_array(&[], bound, memory, build)
}

fn is_plain_execute_scalar(field: &arrow_schema::Field) -> bool {
    use arrow_schema::DataType;
    field.metadata().is_empty() && matches!(field.data_type(),
        DataType::Boolean | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        | DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::Utf8 | DataType::Binary
        | DataType::Date32 | DataType::Date64 | DataType::Time32(_) | DataType::Time64(_)
        | DataType::Timestamp(..) | DataType::Duration(_) | DataType::FixedSizeBinary(_)
    )
}

fn execute_scalar_extension(field: &arrow_schema::Field) -> Option<ScalarType> {
    use arrow_schema::DataType;
    match (field.data_type(), field.extension_type_name().and_then(rtdb_columnar::ExtensionType::from_name)) {
        (DataType::FixedSizeBinary(16), Some(rtdb_columnar::ExtensionType::Uuid)) => Some(ScalarType::Uuid),
        (DataType::Utf8, Some(rtdb_columnar::ExtensionType::Keyword)) => Some(ScalarType::Keyword),
        _ => None,
    }
}

fn execute_scalar_cell(
    name: &str, cell: rtdb_columnar::ArrowCell<'_>, memory: &Arc<MemoryBudget>,
) -> Result<Option<(arrow_schema::Field, FundedColumn)>> {
    let extension = execute_scalar_extension(cell.field);
    if !control_step::execute_scalar_eligible(is_plain_execute_scalar(cell.field), extension.is_some()) {
        return Ok(None);
    }
    if cell.is_null()? { return execute_null_column(name, memory).map(Some); }
    let arrays = [cell.array];
    let picks = [(0, cell.row)];
    let bound = rtdb_columnar::kernel::interleave_arrays_bound(&arrays, &picks)?;
    let field = execute_scalar_field(name, cell.field, extension)?;
    let array = bounded_column(memory, bound, || rtdb_columnar::copy_selected_cells(&arrays, &picks))?;
    Ok(Some((field, array)))
}

fn execute_null_column(name: &str, memory: &Arc<MemoryBudget>) -> Result<(arrow_schema::Field, FundedColumn)> {
    let field = arrow_schema::Field::new(name, arrow_schema::DataType::Null, true);
    Ok((field, bounded_column(memory, 512, || Ok(Arc::new(arrow_array::NullArray::new(1))))?))
}

fn execute_scalar_field(name: &str, source: &arrow_schema::Field, extension: Option<ScalarType>) -> Result<arrow_schema::Field> {
    match extension {
        Some(extension) => rtdb_columnar::to_field(name, &LogicalType::Scalar(extension)),
        None => Ok(arrow_schema::Field::new(name, source.data_type().clone(), false)),
    }
}

fn float_type(ty: &arrow_schema::DataType) -> bool {
    matches!(ty, arrow_schema::DataType::Float32 | arrow_schema::DataType::Float64)
}

fn selected_execute_list(
    name: &str, cell: rtdb_columnar::ArrowCell<'_>, memory: &Arc<MemoryBudget>, allocation: &EvaluationScope,
) -> Result<Option<(arrow_schema::Field, FundedColumn)>> {
    let Some((values, range)) = selected_float_range(cell) else { return Ok(None); };
    allocation.reserve(cell.observed_type_bytes()?)?;
    let field = rtdb_columnar::to_field(name, &cell.observed_type()?)?;
    let Some((item, width)) = execute_list_layout(&field) else { return Ok(None); };
    let len = range.len();
    let has_nulls = values.slice(range.start, len).null_count() != 0;
    let SelectedListStep::Admit { bound, must_compact } = control_step::selected_list_bound_step(len, values.get_array_memory_size(), has_nulls) else {
        return Err(invalid("EXECUTE allocation size overflow"));
    };
    let array = bounded_column(memory, bound, || build_selected_float_list(item, width, values, range.start, len, must_compact))?;
    Ok(Some((field, array)))
}

fn selected_float_range(cell: rtdb_columnar::ArrowCell<'_>) -> Option<(&dyn arrow_array::Array, std::ops::Range<usize>)> {
    let (source, values, range) = cell.sequence_range()?;
    control_step::selected_list_forwards(source.metadata().is_empty(), range.is_empty(), float_type(source.data_type()))
        .then_some((values, range))
}

fn build_selected_float_list(
    item: &arrow_schema::FieldRef, width: Option<i32>, values: &dyn arrow_array::Array,
    start: usize, len: usize, must_compact: bool,
) -> Result<arrow_array::ArrayRef> {
    use arrow_array::types::{Float32Type, Float64Type};
    use arrow_schema::DataType;
    let child: arrow_array::ArrayRef = match item.data_type() {
        DataType::Null => Arc::new(arrow_array::NullArray::new(len)),
        DataType::Float32 => selected_float_child::<Float32Type>(values, start, len, must_compact),
        DataType::Float64 => selected_float_child::<Float64Type>(values, start, len, must_compact),
        _ => return Err(invalid("An EXECUTE float list has elements of another type")),
    };
    wrap_execute_list(item, width, child)
}

/// A computed float list is a fresh canonical argument, including the bytes beneath invalid components.
fn selected_float_child<T: arrow_array::types::ArrowPrimitiveType>(
    values: &dyn arrow_array::Array, start: usize, len: usize, must_compact: bool,
) -> arrow_array::ArrayRef {
    use arrow_array::cast::AsArray;
    let array = values.as_primitive::<T>().slice(start, len);
    if must_compact { Arc::new(array.iter().collect::<arrow_array::PrimitiveArray<T>>()) } else { Arc::new(array) }
}

fn packed_execute_list(field: &arrow_schema::Field, value: &Value, memory: &Arc<MemoryBudget>) -> Result<Option<FundedColumn>> {
    use arrow_array::Array;

    let Some((item, width, source, child)) = packed_list(field, value) else { return Ok(None); };
    match control_step::packed_list_step(
        source.data_type() == item.data_type(), source.metadata() == item.metadata(), child.is_empty(),
        float_type(child.data_type()), child.null_count() != 0, child.get_array_memory_size(), child.len(),
    ) {
        PackedListStep::Fallback => Ok(None),
        PackedListStep::Overflow => Err(invalid("EXECUTE allocation size overflow")),
        PackedListStep::Use { bound } => bounded_column(memory, bound, || wrap_execute_list(item, width, child)).map(Some),
    }
}

/// The declared layout of a list argument, and the field and the array of its packed values.
fn packed_list<'f>(
    field: &'f arrow_schema::Field, value: &Value,
) -> Option<(&'f arrow_schema::FieldRef, Option<i32>, arrow_schema::FieldRef, arrow_array::ArrayRef)> {
    let (item, width) = execute_list_layout(field)?;
    let (Value::List(list) | Value::FixedSizeList(list)) = value else { return None; };
    let (source, child) = list.packed_column()?;
    Some((item, width, source, child))
}

fn execute_list_layout(field: &arrow_schema::Field) -> Option<(&arrow_schema::FieldRef, Option<i32>)> {
    use arrow_schema::DataType;

    match field.data_type() {
        DataType::List(item) => Some((item, None)),
        DataType::FixedSizeList(item, width) if control_step::execute_list_fixed_width_valid(*width) => Some((item, Some(*width))),
        _ => None,
    }
}

fn wrap_execute_list(item: &arrow_schema::FieldRef, width: Option<i32>, child: arrow_array::ArrayRef) -> Result<arrow_array::ArrayRef> {
    use arrow_array::{FixedSizeListArray, ListArray};
    use arrow_buffer::OffsetBuffer;

    let error = |error: arrow_schema::ArrowError| invalid(error.to_string());
    let array: arrow_array::ArrayRef = match width {
        Some(width) => Arc::new(FixedSizeListArray::try_new(Arc::clone(item), width, child, None).map_err(error)?),
        None => {
            let len = i32::try_from(child.len()).map_err(|_| Anomaly::from_code(rtdb_columnar::errors::LIST_OFFSET_OVERFLOW, "List children exceed i32 offsets"))?;
            Arc::new(ListArray::try_new(Arc::clone(item), OffsetBuffer::new(vec![0, len].into()), child, None).map_err(error)?)
        }
    };
    Ok(array)
}

fn command(tag: &str, allocation: Arc<EvaluationScope>) -> ControlResult { ControlResult::Command { tag: tag.into(), transaction: None, parameter_status: None, allocation } }
fn timestamp(value: Timestamp) -> Value { Value::instant(value.0, TimeUnit::Microsecond, "UTC") }
fn size(left: usize, right: usize) -> Result<usize> { rtdb_storage_encoding::byte_sum::ByteSum::of(left).plus(right).bytes_or(oversized) }
fn oversized() -> Anomaly { invalid("Control allocation size overflow") }
fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_TRANSACTION_OPTION, message) }
fn cancelled() -> Anomaly { Anomaly::from_code(rtdb_query::operators::errors::QUERY_CANCELLED, "Control execution was cancelled") }
/// How far the write of a control statement may be when it is stopped: only a COMMIT hands one to a writer. EXECUTE and COPY
/// answer what the frontend runs next, and that has its own end.
fn stopped_write(statement: &ControlStatement) -> WriteState {
    let is_commit = match statement {
        ControlStatement::Commit(_) => true,
        ControlStatement::Begin(_)
        | ControlStatement::SetTransaction(_)
        | ControlStatement::Rollback
        | ControlStatement::CloseAll
        | ControlStatement::UnlistenAll
        | ControlStatement::SetSessionCharacteristics(_)
        | ControlStatement::SetTimeZone(_)
        | ControlStatement::SetClockTime(_)
        | ControlStatement::SetAwaitToken(_)
        | ControlStatement::SetParameter { .. }
        | ControlStatement::Reset(_)
        | ControlStatement::Discard(_)
        | ControlStatement::Show { .. }
        | ControlStatement::ShowTransactionIsolationLevel
        | ControlStatement::Prepare { .. }
        | ControlStatement::Execute { .. }
        | ControlStatement::CopyIn { .. }
        | ControlStatement::CopyOut { .. }
        | ControlStatement::ShowSessionParameter { .. } => false,
    };
    if control_step::control_stopped_write_maybe_held(is_commit) {
        WriteState::MaybeHeld
    } else {
        WriteState::NotSent
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use arrow_array::{Array, FixedSizeListArray, Float32Array, RecordBatch, StringArray, cast::AsArray};
    use arrow_buffer::NullBuffer;
    use arrow_schema::{DataType, Field, Schema as ArrowSchema};
    use rtdb_columnar::FundedBatch;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_budget::allocation::AllocationScope as EvaluationScope;
    use rtdb_plan::Expr;
    use rtdb_eval::parameters::BoundParameters;
    use rtdb_storage_encoding::logical::LogicalType;
    use super::{ControlArguments, ControlEval, control_requires_catalog, control_session_env, control_string, execute_arguments, execute_scalar_cell, session_parameter_text};

    #[test]
    fn a_session_with_a_lost_zone_can_only_set_another_one() {
        let env = |sets_zone| control_session_env("Mars/Olympus", sets_zone, "rtdb", rtdb_lang::Asker::in_public(None));
        assert_eq!(env(true).unwrap().timezone_str(), "UTC");
        assert_eq!(env(false).err().unwrap().code, rtdb_value::errors::INVALID_TIMEZONE);
    }

    fn test_eval<'a>(session: &'a rtdb_lang::SessionEnv, memory: &'a Arc<MemoryBudget>, parameters: rtdb_eval::Parameters<'a>, allocation: &'a EvaluationScope) -> ControlEval<'a> {
        ControlEval {
            session,
            instant: rtdb_lang::StatementInstant::pinned(rtdb_storage_encoding::instant_text::Instant::default()),
            memory,
            allocation,
            parameters,
            entropy: None,
            catalog: None,
        }
    }

    #[tokio::test]
    async fn execute_forwards_the_fixed_float_parameter_buffer() {
        let memory = MemoryBudget::new(1 << 20);
        let item = Arc::new(Field::new("$data$", DataType::Float32, true));
        let components = Float32Array::from(vec![Some(f32::from_bits(0x7fa0_0001)), None, Some(-0.0)]);
        let pointer = components.values().as_ptr();
        let list = FixedSizeListArray::new(item, 3, Arc::new(components), None);
        let field = Field::new("?_0", list.data_type().clone(), false);
        let ty = rtdb_columnar::from_field(&field).unwrap();
        let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![field])), vec![Arc::new(list)]).unwrap();
        let parameters = ControlArguments::from_arrow(&FundedBatch::admit_raw(batch, &memory).unwrap(), std::iter::once(ty.clone()), &memory).unwrap();
        let allocation = EvaluationScope::new(&memory).unwrap();
        let session = control_session_env("UTC", false, "rtdb", rtdb_lang::Asker::in_public(Some("rtdb"))).unwrap();
        let eval = test_eval(&session, &memory, parameters.evaluator(), &allocation);
        let parameter = Expr::Parameter { index: 0, data_type: LogicalType::Nothing };
        assert_eq!(parameters.0.types()[0], ty);
        let arguments = execute_arguments(&[parameter], &eval, &memory, &allocation).await.unwrap();
        let returned = arguments.as_record_batch().column(0).as_fixed_size_list().values().as_primitive::<arrow_array::types::Float32Type>();
        assert_eq!(returned.values().as_ptr(), pointer);
        assert_eq!(returned.value(0).to_bits(), 0x7fa0_0001);
        assert!(returned.is_null(1));
        assert_eq!(returned.value(2).to_bits(), (-0.0f32).to_bits());
        assert!(parameters.evaluator().known(0).is_none());
    }

    #[tokio::test]
    async fn execute_forwards_selected_scalar_widths_and_nulls_without_decoding() {
        use arrow_array::Int16Array;

        let memory = MemoryBudget::new(1 << 20);
        let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![
            Field::new("text", DataType::Utf8, true),
            Field::new("small", DataType::Int16, false),
        ])), vec![
            Arc::new(StringArray::from(vec![Some("café"), None])),
            Arc::new(Int16Array::from(vec![-7, 19])),
        ]).unwrap();
        let types = batch.schema_ref().fields().iter().map(|field| rtdb_columnar::from_field(field).unwrap()).collect::<Vec<_>>();
        let batch = FundedBatch::admit_raw(batch, &memory).unwrap();
        let expressions = [
            Expr::Parameter { index: 1, data_type: LogicalType::Nothing },
            Expr::Parameter { index: 0, data_type: LogicalType::Nothing },
        ];
        for (row, (integer, text)) in [(-7, Some("café")), (19, None)].into_iter().enumerate() {
            let parameters = ControlArguments(BoundParameters::from_arrow(batch.clone(), row, types.clone(), &memory).unwrap());
            let allocation = EvaluationScope::new(&memory).unwrap();
            let session = control_session_env("UTC", false, "rtdb", rtdb_lang::Asker::in_public(Some("rtdb"))).unwrap();
            let eval = test_eval(&session, &memory, parameters.evaluator(), &allocation);
            let output = execute_arguments(&expressions, &eval, &memory, &allocation).await.unwrap();
            let output = output.as_record_batch();
            assert_eq!(output.schema_ref().field(0).name(), "?_0");
            assert_eq!(output.column(0).as_primitive::<arrow_array::types::Int16Type>().value(0), integer);
            if let Some(text) = text {
                assert_eq!(output.column(1).as_string::<i32>().value(0), text);
            } else {
                assert_eq!(output.column(1).data_type(), &DataType::Null);
            }
            assert!(parameters.evaluator().known(0).is_none());
            assert!(parameters.evaluator().known(1).is_none());
        }
    }

    #[test]
    fn execute_scalar_cell_compacts_a_sliced_text_parameter() {
        let field = Field::new("source", DataType::Utf8, false);
        let source = StringArray::from(vec!["unselected".repeat(4096), String::from("chosen"), "discarded".repeat(4096)]);
        let source = source.slice(1, 2);
        let memory = MemoryBudget::new(4096);
        let (_, selected) = execute_scalar_cell("parameter", rtdb_columnar::ArrowCell {
            field: &field, array: &source, row: 0,
        }, &memory).unwrap().unwrap();
        let selected = selected.array();
        assert_eq!(selected.as_string::<i32>().value(0), "chosen");
        assert!(memory.used_bytes() < 4096);
    }

    #[tokio::test]
    async fn execute_forwards_temporal_cells_without_decoding_and_keeps_nanoseconds() {
        use arrow_array::{Date64Array, TimestampNanosecondArray};
        use rtdb_storage_encoding::{logical::TimeUnit, value::Value};

        let memory = MemoryBudget::new(1 << 20);
        let arrays: Vec<arrow_array::ArrayRef> = vec![
            Arc::new(TimestampNanosecondArray::from(vec![Some(-1999), None]).with_timezone("Europe/Paris")),
            Arc::new(Date64Array::from(vec![-86_400_001, 0])),
        ];
        let batch = RecordBatch::try_from_iter(["ts", "date"].into_iter().zip(arrays)).unwrap();
        let types = batch.schema_ref().fields().iter().map(|field| rtdb_columnar::from_field(field).unwrap()).collect::<Vec<_>>();
        let batch = FundedBatch::admit_raw(batch, &memory).unwrap();
        let expressions = [0, 1].map(|index| Expr::Parameter { index, data_type: LogicalType::Nothing });
        for (row, expected) in [
            (0, [Value::instant(-1999, TimeUnit::Nanosecond, "Europe/Paris"), Value::DateMilli(-86_400_001)]),
            (1, [Value::Null, Value::DateMilli(0)]),
        ] {
            let parameters = ControlArguments(BoundParameters::from_arrow(batch.clone(), row, types.clone(), &memory).unwrap());
            let allocation = EvaluationScope::new(&memory).unwrap();
            let session = control_session_env("UTC", false, "rtdb", rtdb_lang::Asker::in_public(Some("rtdb"))).unwrap();
            let eval = test_eval(&session, &memory, parameters.evaluator(), &allocation);
            let output = execute_arguments(&expressions, &eval, &memory, &allocation).await.unwrap();
            let output = output.as_record_batch();
            for (index, expected) in expected.into_iter().enumerate() {
                let field = output.schema_ref().field(index);
                assert_eq!(rtdb_columnar::from_field(field).unwrap(), expected.logical_type());
                assert_eq!(rtdb_columnar::read_value(field, output.column(index).as_ref(), 0).unwrap(), expected);
                assert!(parameters.evaluator().known(index).is_none());
            }
        }
    }

    #[tokio::test]
    async fn execute_forwards_keyword_and_binary_cells_in_their_canonical_layout() {
        use rtdb_storage_encoding::{id::Keyword, logical::ScalarType, value::Value};

        let memory = MemoryBudget::new(1 << 20);
        let types = [ScalarType::Keyword, ScalarType::Binary].map(|ty| LogicalType::Scalar(ty).maybe());
        let values = [Value::Keyword(Keyword::from_name("space/symbol")), Value::Binary(vec![0, 0xfd, 0xff])];
        let fields = types.iter().enumerate().map(|(index, ty)| rtdb_columnar::to_field(&index.to_string(), ty).unwrap()).collect::<Vec<_>>();
        let columns = types.iter().zip(&values).map(|(ty, value)| rtdb_columnar::copy_array(ty, &[Value::Null, value.clone()]).unwrap()).collect();
        let batch = FundedBatch::admit_raw(RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap(), &memory).unwrap();
        let expressions = [0, 1].map(|index| Expr::Parameter { index, data_type: LogicalType::Nothing });
        for row in 0..2 {
            let parameters = ControlArguments(BoundParameters::from_arrow(batch.clone(), row, types.to_vec(), &memory).unwrap());
            let allocation = EvaluationScope::new(&memory).unwrap();
            let session = control_session_env("UTC", false, "rtdb", rtdb_lang::Asker::in_public(Some("rtdb"))).unwrap();
            let eval = test_eval(&session, &memory, parameters.evaluator(), &allocation);
            let output = execute_arguments(&expressions, &eval, &memory, &allocation).await.unwrap();
            let output = output.as_record_batch();
            for (index, value) in values.iter().enumerate() {
                let expected = if row == 0 { &Value::Null } else { value };
                let field = output.schema_ref().field(index);
                assert_eq!(*field, rtdb_columnar::to_field(&format!("?_{index}"), &expected.logical_type()).unwrap());
                assert_eq!(rtdb_columnar::read_value(field, output.column(index).as_ref(), 0).unwrap(), *expected);
                assert!(parameters.evaluator().known(index).is_none());
            }
        }
    }

    #[tokio::test]
    async fn execute_coalesce_retains_selected_components_and_canonicalizes_nulls() {
        let memory = MemoryBudget::new(1 << 20);
        let item = Arc::new(Field::new("$data$", DataType::Float32, true));
        let nan = f32::from_bits(0x7fa0_0001);
        let components = Float32Array::new(vec![nan, -0.0, 7.0, 41.0].into(), Some(NullBuffer::from(vec![true, true, true, false])));
        let pointer = components.values().as_ptr();
        let column = FixedSizeListArray::new(item, 2, Arc::new(components), None);
        let field = Field::new("?_0", column.data_type().clone(), false);
        let ty = rtdb_columnar::from_field(&field).unwrap();
        let batch = FundedBatch::admit_raw(RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![field])), vec![Arc::new(column)]).unwrap(), &memory).unwrap();
        let expression = Expr::Coalesce(vec![Expr::Literal(rtdb_storage_encoding::value::Value::Null), Expr::Parameter { index: 0, data_type: LogicalType::Nothing }]);
        for row in 0..2 {
            let parameters = ControlArguments(BoundParameters::from_arrow(batch.clone(), row, vec![ty.clone()], &memory).unwrap());
            let allocation = EvaluationScope::new(&memory).unwrap();
            let session = control_session_env("UTC", false, "rtdb", rtdb_lang::Asker::in_public(Some("rtdb"))).unwrap();
            let eval = test_eval(&session, &memory, parameters.evaluator(), &allocation);
            let args = execute_arguments(std::slice::from_ref(&expression), &eval, &memory, &allocation).await.unwrap();
            let child = args.as_record_batch().column(0).as_fixed_size_list().values().as_primitive::<arrow_array::types::Float32Type>();
            if row == 0 {
                assert_eq!(child.values().as_ptr(), pointer);
                assert_eq!(child.value(0).to_bits(), nan.to_bits());
                assert_eq!(child.value(1).to_bits(), (-0.0f32).to_bits());
            } else {
                assert_eq!(child.value(0), 7.0);
                assert!(child.is_null(1));
                assert_eq!(child.value(1).to_bits(), 0);
            }
            assert!(parameters.evaluator().known(0).is_none());
        }
    }

    #[tokio::test]
    async fn control_string_reads_bound_text_without_populating_the_scalar_cache() {
        let memory = MemoryBudget::new(1 << 20);
        let field = Field::new("?_0", DataType::Utf8, true);
        let ty = rtdb_columnar::from_field(&field).unwrap();
        let batch = FundedBatch::admit_raw(RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![field])),
            vec![Arc::new(StringArray::from(vec![Some("UTC"), None]))]).unwrap(), &memory).unwrap();
        let expression = Expr::Parameter { index: 0, data_type: LogicalType::Nothing };
        for (row, expected) in [Some("UTC"), None].into_iter().enumerate() {
            let parameters = ControlArguments(BoundParameters::from_arrow(batch.clone(), row, vec![ty.clone()], &memory).unwrap());
            let allocation = EvaluationScope::new(&memory).unwrap();
            let session = control_session_env("UTC", false, "rtdb", rtdb_lang::Asker::in_public(Some("rtdb"))).unwrap();
            let eval = test_eval(&session, &memory, parameters.evaluator(), &allocation);
            assert_eq!(control_string(&expression, &eval, "TIME ZONE").await.unwrap().as_deref(), expected);
            assert!(parameters.evaluator().known(0).is_none());
        }
    }

    #[tokio::test]
    async fn set_formats_a_bound_float_list_without_populating_the_scalar_cache() {
        let memory = MemoryBudget::new(1 << 20);
        let item = Arc::new(Field::new("$data$", DataType::Float32, true));
        let components = Arc::new(Float32Array::from(vec![Some(-0.0), None, Some(f32::INFINITY)]));
        let column = FixedSizeListArray::new(item, 3, components, None);
        let field = Field::new("?_0", column.data_type().clone(), false);
        let ty = rtdb_columnar::from_field(&field).unwrap();
        let batch = FundedBatch::admit_raw(RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![field])), vec![Arc::new(column)]).unwrap(), &memory).unwrap();
        let parameters = ControlArguments(BoundParameters::from_arrow(batch, 0, vec![ty], &memory).unwrap());
        let allocation = EvaluationScope::new(&memory).unwrap();
        let session = control_session_env("UTC", false, "rtdb", rtdb_lang::Asker::in_public(Some("rtdb"))).unwrap();
        let eval = test_eval(&session, &memory, parameters.evaluator(), &allocation);
        let expression = Expr::Parameter { index: 0, data_type: LogicalType::Nothing };
        let expected = eval.scalar_str(rtdb_storage_encoding::value::Value::FixedSizeList(vec![
            rtdb_storage_encoding::value::Value::F32(-0.0), rtdb_storage_encoding::value::Value::Null, rtdb_storage_encoding::value::Value::F32(f32::INFINITY),
        ].into())).unwrap();
        assert_eq!(session_parameter_text(&expression, &eval, &allocation).await.unwrap().map(rtdb_storage_encoding::value::Value::Utf8), Some(expected));
        assert!(parameters.evaluator().known(0).is_none());
    }

    #[tokio::test]
    async fn set_formats_dense_float_legs_at_their_original_width() {
        use rtdb_storage_encoding::value::Value;

        let memory = MemoryBudget::new(1 << 20);
        let list = Value::list(vec![Value::F32(0.1), Value::Null, Value::F64(f64::from(0.1f32))]);
        let ty = list.logical_type();
        let field = rtdb_columnar::to_field("?_0", &ty).unwrap();
        let array = rtdb_columnar::build_array(&ty, std::slice::from_ref(&list)).unwrap();
        let batch = FundedBatch::admit_raw(RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![field])), vec![array]).unwrap(), &memory).unwrap();
        let parameters = ControlArguments(BoundParameters::from_arrow(batch, 0, vec![ty], &memory).unwrap());
        let allocation = EvaluationScope::new(&memory).unwrap();
        let session = control_session_env("UTC", false, "rtdb", rtdb_lang::Asker::in_public(Some("rtdb"))).unwrap();
        let eval = test_eval(&session, &memory, parameters.evaluator(), &allocation);
        let expression = Expr::Coalesce(vec![Expr::Literal(Value::Null), Expr::Parameter { index: 0, data_type: LogicalType::Nothing }]);
        let expected = eval.scalar_str(list).unwrap();
        assert_eq!(session_parameter_text(&expression, &eval, &allocation).await.unwrap().map(Value::Utf8), Some(expected));
        assert!(parameters.evaluator().known(0).is_none());
    }

    #[test]
    fn catalog_detection_reads_only_the_selected_regclass_cells() {
        let memory = MemoryBudget::new(1 << 20);
        let ty = LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::RegClass).maybe();
        let field = rtdb_columnar::to_field("?_0", &ty).unwrap();
        let array = rtdb_columnar::build_array(&ty, &[rtdb_storage_encoding::value::Value::RegClass(42), rtdb_storage_encoding::value::Value::Null]).unwrap();
        let batch = FundedBatch::admit_raw(RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![field])), vec![array]).unwrap(), &memory).unwrap();
        let expression = Expr::Parameter { index: 0, data_type: LogicalType::Nothing };
        for row in 0..2 {
            let parameters = ControlArguments(BoundParameters::from_arrow(batch.clone(), row, vec![ty.clone()], &memory).unwrap());
            assert_eq!(control_requires_catalog(&expression, parameters.evaluator()), row == 0);
            assert!(parameters.evaluator().known(0).is_none());
        }
    }
}

#[cfg(test)]
mod copy_target_tests {
    use rtdb_value::error::AnomalyCategory;

    use super::*;

    #[test]
    fn missing_and_unrecognized_copy_formats_fail_before_target_resolution() {
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        for options in ["", "FORMAT 'unknown'", "FORMAT 'ARROW-STREAM'", "FORMAT 'unknown', FORMAT 'arrow-stream'"] {
            let source = format!("COPY docs FROM STDIN WITH ({options})");
            let Some(ControlStatement::CopyIn { format, .. }) = rtdb_sql::parse_control_in(&source, &Default::default(), &memory).unwrap() else {
                panic!("COPY FROM STDIN");
            };
            let error = CopyTarget(Vec::new()).resolve(format, &["public".into()]).unwrap_err();
            assert_eq!(error.category(), AnomalyCategory::Incorrect);
            assert_eq!(error.code.name, "rtdb.session/invalid-copy-format");
            assert_eq!(error.context.get("format"), Some(&serde_json::Value::Null));
        }
    }

    #[test]
    fn copy_target_keeps_quoted_names_and_normalizes_unquoted_names() {
        let quoted = Identifier { text: "MixedCase".into(), quoted: true };
        let unquoted = Identifier { text: "DOCS".into(), quoted: false };
        let (table, format) = CopyTarget(vec![quoted, unquoted]).resolve(Some(CopyFormat::ArrowStream), &["public".into()]).unwrap();
        assert_eq!(table, TableRef::new("MixedCase", "docs"));
        assert_eq!(format, CopyFormat::ArrowStream);
    }
}
