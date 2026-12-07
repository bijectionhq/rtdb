use std::sync::Arc;
use std::time::Duration;

use rtdb_columnar::{BatchBuilder, OwnedBatch};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use {rtdb_budget::allocation::AllocationScope as EvaluationScope, rtdb_eval::Parameters};
use rtdb_lang::{CatalogNamesAdapter, DeclaredLocale, NeverCancelled, PgCatalogLookup, ServerIdentity, SessionEnv, StatementInstant};
use rtdb_plan::{Binder, ControlAccessOptions, ControlCommitMode, ControlStatement, ControlValue, DiscardTarget, Expr, Identifier, Schema, TransactionOptions};
use rtdb_query::{QueryContext, QueryCursor};
use rtdb_eval::parameters::BoundParameters;
use rtdb_tx::transaction_api::submission::UserMetadata;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, logical::{LogicalType, ScalarType, TimeUnit}, timestamp::Timestamp, value::Value};
use {rtdb_value::id::TableRef, rtdb_columnar::copy_format::{CopyFormat, CopyOutFormat}};
use tokio_util::sync::CancellationToken;

use crate::{connection::{NativeSession, NativeSessionBackend, QueryBasis}};
use crate::{connection::{AccessSettings, CommitMode, CommitResult, LastSubmittedTx, OptionUpdate, ReadOnlySettings, ReadWriteSettings, TransactionSettings, TransactionStatus}};
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ControlFrontend { #[default] Native, PostgreSql, Adbc, FlightSql }

#[derive(Clone, Copy, Debug, Default)]
pub struct ControlExecutionOptions {
    pub frontend: ControlFrontend,
    pub implicit_transaction: bool,
}

/// A budgeted Arrow parameter row ready for SQL transaction and session controls.
pub struct ControlArguments(BoundParameters);

impl ControlArguments {
    pub fn from_arrow(
        batch: &OwnedBatch, types: impl Iterator<Item = LogicalType>, memory: &Arc<MemoryBudget>,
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
    entropy: Option<&'a dyn rtdb_effects::Entropy>,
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
        rtdb_lang::scalar_call("str", &[value], &ctx)
    }

    fn selected_parameter_cell(&self, expression: &Expr) -> Result<Option<rtdb_columnar::ArrowCell<'a>>> {
        match expression {
            Expr::Parameter { index, .. } => Ok(self.parameters.arrow_cell(*index)),
            Expr::Coalesce(items) => {
                for item in items {
                    if let Some(cell) = self.selected_parameter_cell(item)? {
                        if !(cell.is_null()? && !cell.is_undefined()?) {
                            return Ok(Some(cell));
                        }
                    } else if matches!(item, Expr::Literal(Value::Null | Value::Undefined)) {
                        continue;
                    } else {
                        return Ok(None);
                    }
                }
                Ok(None)
            }
            _ => Ok(None),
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
    ExecuteArrow { name: String, arguments: OwnedBatch, allocation: Arc<EvaluationScope> },
    CopyIn { target: CopyTarget, format: Option<CopyFormat>, allocation: Arc<EvaluationScope> },
}

pub struct CopyTarget(Vec<Identifier>);

impl CopyTarget {
    pub fn resolve(self, format: Option<CopyFormat>) -> Result<(TableRef, CopyFormat)> {
        let format = format.ok_or_else(|| Anomaly::incorrect(
            "xtdb.pgwire/invalid-copy-format",
            "COPY IN requires a valid format: 'arrow-file', 'arrow-stream', 'transit-json', 'transit-msgpack'",
        ).with_context("format", serde_json::Value::Null))?;
        let table = match self.0.as_slice() {
            [table] => TableRef::new("public", table.normalized()),
            [schema, table] => TableRef::new(schema.normalized(), table.normalized()),
            _ => return Err(crate::statement_read::postgres_protocol("COPY table requires a table or schema.table")),
        };
        Ok((table, format))
    }
}

/// A control's connection effects and wire-visible result, without its expressions.
#[derive(Clone, Copy)]
pub struct SessionControl<'a>(pub(crate) &'a ControlStatement);

#[derive(Clone, Copy)]
pub enum ControlKind<'a> {
    Begin,
    SetTransaction,
    Commit,
    Rollback,
    SetTimeZone,
    SetClockTime,
    SetAwaitToken,
    SetRole,
    DiscardAll,
    Show(&'a str),
    ShowTransactionIsolationLevel,
    ShowSessionParameter,
    Execute(&'a str),
    CopyIn,
    CopyOut { query: &'a str, format: CopyOutFormat },
    Other,
}

impl<'a> SessionControl<'a> {
    pub fn kind(self) -> ControlKind<'a> {
        match self.0 {
            ControlStatement::Begin(_) => ControlKind::Begin,
            ControlStatement::SetTransaction(_) => ControlKind::SetTransaction,
            ControlStatement::Commit(_) => ControlKind::Commit,
            ControlStatement::Rollback => ControlKind::Rollback,
            ControlStatement::SetTimeZone(_) => ControlKind::SetTimeZone,
            ControlStatement::SetClockTime(_) => ControlKind::SetClockTime,
            ControlStatement::SetAwaitToken(_) => ControlKind::SetAwaitToken,
            ControlStatement::SetRole => ControlKind::SetRole,
            ControlStatement::Discard(DiscardTarget::All) => ControlKind::DiscardAll,
            ControlStatement::Show { name } => ControlKind::Show(name),
            ControlStatement::ShowTransactionIsolationLevel => ControlKind::ShowTransactionIsolationLevel,
            ControlStatement::ShowSessionParameter { .. } => ControlKind::ShowSessionParameter,
            ControlStatement::Execute { name, .. } => ControlKind::Execute(name),
            ControlStatement::CopyIn { .. } => ControlKind::CopyIn,
            ControlStatement::CopyOut { query, format } => ControlKind::CopyOut { query, format: *format },
            _ => ControlKind::Other,
        }
    }

    pub fn is_show(self) -> bool {
        self.0.is_show()
    }

    pub fn requires_read_transaction(self) -> bool {
        self.0.requires_read_transaction()
    }

    pub fn parameter_count(self) -> usize {
        self.0.parameter_count()
    }

    pub fn schema(self) -> Result<Option<Schema>> {
        control_schema(self.0)
    }
}

pub fn control_schema(statement: &ControlStatement) -> Result<Option<Schema>> {
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let fields = match statement {
        ControlStatement::ShowTransactionIsolationLevel => vec![("transaction_isolation", text)],
        ControlStatement::ShowSessionParameter { name } => vec![(name.as_str(), text.maybe())],
        ControlStatement::Show { name } => {
            let integer = LogicalType::Scalar(ScalarType::I64).maybe();
            let instant = LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) });
            match name.as_str() {
                "clock_time" => vec![(name.as_str(), instant)],
                "snapshot_token" | "timezone"
                | "rtdb_bounded_retry" | "rtdb_source_barrier" => vec![(name.as_str(), text)],
                "standard_conforming_strings" => vec![(name.as_str(), LogicalType::Scalar(ScalarType::Bool).maybe())],
                "latest_submitted_tx" => vec![("tx_id", integer), ("system_time", instant.maybe()), ("committed", LogicalType::Scalar(ScalarType::Bool).maybe()), ("error", text.clone().maybe()), ("await_token", text.maybe())],
                "latest_completed_txs" => vec![("db_name", text), ("part", LogicalType::Scalar(ScalarType::I32)), ("tx_id", integer), ("system_time", instant.maybe())],
                _ => vec![(name.as_str(), text.maybe())],
            }
        }
        _ => return Ok(None),
    };
    let mut binder = Binder::default();
    Schema::new(fields.into_iter().map(|(name, ty)| binder.field(name, None, ty)).collect::<Result<Vec<_>>>()?).map(Some)
}

impl<B: NativeSessionBackend> NativeSession<B> {
    pub(crate) fn instrument_query_context(&self, context: Arc<QueryContext>) -> Arc<QueryContext> {
        context.with_observer(crate::connection::SessionService::execution_observer(self.service.as_ref()))
            .with_tracer(self.service.tracer(), None)
            .with_application_name(Some(self.state.application_name()))
    }

    /// `cancellation` must descend from `state().cancellation()`; dropping preparation never pins a bare BEGIN.
    pub async fn prepare_context(&mut self, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        self.prepare_context_with_timezone(None, cancellation).await
    }

    /// Prepares on the current catalogue with the timezone captured by a gateway before a move.
    pub async fn prepare_context_with_timezone(&mut self, timezone: Option<&str>, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        cancellation.run_until_cancelled(async {
            let mut basis = self.state.prepare_basis().await?;
            if let Some(timezone) = timezone { basis.timezone = rtdb_lang::normalize_timezone(timezone)?; }
            Ok(self.instrument_query_context(self.service.query_context(self.state.database(), &basis, cancellation).await?))
        }).await.ok_or_else(cancelled)?
    }

    /// Prepares against a statement's captured default database without changing the session's current database.
    /// `cancellation` must descend from `state().cancellation()`.
    pub async fn prepare_context_for(&mut self, database: &str, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        cancellation.run_until_cancelled(async {
            let basis = self.state.prepare_basis().await?;
            Ok(self.instrument_query_context(self.service.query_context(database, &basis, cancellation).await?))
        }).await.ok_or_else(cancelled)?
    }

    /// Opens a checked read against a statement's captured default database and the session's read basis.
    /// `cancellation` must descend from `state().cancellation()`.
    pub async fn query_context_for(&mut self, database: &str, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        cancellation.run_until_cancelled(async {
            let basis = self.state.read_basis().await?;
            Ok(self.instrument_query_context(self.service.query_context(database, &basis, cancellation).await?))
        }).await.ok_or_else(cancelled)?
    }

    /// Revalidates and awaits this session before opening the supplied captured basis.
    /// `cancellation` must descend from `state().cancellation()`; this does not resolve the current transaction's access mode.
    pub async fn query_context_at(&mut self, basis: &QueryBasis<B::Capture>, cancellation: &CancellationToken) -> Result<Arc<QueryContext>> {
        cancellation.run_until_cancelled(async {
            self.state.prepare_basis().await?;
            Ok(self.instrument_query_context(self.service.query_context(self.state.database(), basis, cancellation).await?))
        }).await.ok_or_else(cancelled)?
    }

    /// Opens a checked read like [`Self::query_context_with`] and also returns the basis it pinned, so that a caller can replay that basis later.
    /// `cancellation` must descend from `state().cancellation()`.
    pub async fn read_context(&mut self, cancellation: &CancellationToken) -> Result<(QueryBasis<B::Capture>, Arc<QueryContext>)> {
        cancellation.run_until_cancelled(async {
            let basis = self.state.read_basis().await?;
            let context = self.instrument_query_context(self.service.query_context(self.state.database(), &basis, cancellation).await?);
            Ok((basis, context))
        }).await.ok_or_else(cancelled)?
    }

    /// `cancellation` must descend from `state().cancellation()`.
    /// Unchecked reads are for EXECUTE arguments and the frontend's exact pgjdbc type probe.
    pub async fn query_context_with(&mut self, cancellation: &CancellationToken, checked: bool) -> Result<Arc<QueryContext>> {
        cancellation.run_until_cancelled(async {
            let basis = if checked { self.state.read_basis().await? } else { self.state.unchecked_read_basis().await? };
            Ok(self.instrument_query_context(self.service.query_context(self.state.database(), &basis, cancellation).await?))
        }).await.ok_or_else(cancelled)?
    }

    /// `cancellation` must descend from `state().cancellation()`; the frontend owns returned PREPARE, EXECUTE, and COPY protocol state.
    pub async fn execute_control(&mut self, statement: &ControlStatement, arguments: &[Value], cancellation: &CancellationToken) -> Result<ControlResult> {
        self.execute_control_with(statement, arguments, cancellation, ControlExecutionOptions::default()).await
    }

    /// The cancellation token must descend from this session; protocol options distinguish explicit from implicit transactions.
    pub async fn execute_control_with(&mut self, statement: &ControlStatement, arguments: &[Value], cancellation: &CancellationToken, options: ControlExecutionOptions) -> Result<ControlResult> {
        cancellation.run_until_cancelled(self.control(statement, Parameters::Values(arguments), false, cancellation, options)).await.ok_or_else(cancelled)?
    }

    pub async fn execute_control_arrow_with(&mut self, statement: &ControlStatement, arguments: Option<&ControlArguments>, cancellation: &CancellationToken, options: ControlExecutionOptions) -> Result<ControlResult> {
        let parameters = arguments.map_or(Parameters::Values(&[]), ControlArguments::evaluator);
        cancellation.run_until_cancelled(self.control(statement, parameters, true, cancellation, options)).await.ok_or_else(cancelled)?
    }

    pub async fn execute_control_upload(
        &mut self, statement: &ControlStatement, arguments: Option<&crate::UploadedSqlArguments>,
        memory: &Arc<MemoryBudget>, cancellation: &CancellationToken, options: ControlExecutionOptions,
    ) -> Result<ControlResult> {
        let arguments = arguments.map(crate::UploadedSqlArguments::arguments);
        if let Some(arguments) = arguments && let Some(page) = arguments.first_arrow_page() {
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

    async fn admit_prepare(&mut self, arguments: Parameters<'_>, cancellation: &CancellationToken) -> Result<Arc<EvaluationScope>> {
        cancellation.run_until_cancelled(async {
            self.state.revalidate().await?;
            self.check_control_transaction(false)?;
            self.admit_control_arguments(arguments)
        }).await.ok_or_else(cancelled)?
    }

    fn check_control_transaction(&self, allows_failed: bool) -> Result<()> {
        if self.state.status() == TransactionStatus::Failed && !allows_failed {
            return Err(Anomaly::incorrect("xtdb/tx-failed", "current transaction is aborted, commands ignored until ROLLBACK is received"));
        }
        Ok(())
    }

    fn admit_control_arguments(&self, arguments: Parameters<'_>) -> Result<Arc<EvaluationScope>> {
        let allocation = Arc::new(EvaluationScope::new(self.service.memory())?);
        allocation.reserve(control_argument_bytes(arguments, 256)?)?;
        Ok(allocation)
    }

    async fn control(&mut self, statement: &ControlStatement, arguments: Parameters<'_>, arrow_execute: bool, cancellation: &CancellationToken, options: ControlExecutionOptions) -> Result<ControlResult> {
        self.state.revalidate().await?;
        if matches!(options.frontend, ControlFrontend::Adbc | ControlFrontend::FlightSql) && matches!(statement, ControlStatement::Begin(_) | ControlStatement::Commit(_) | ControlStatement::Rollback) {
            return Err(Anomaly::incorrect("xtdb.adbc/tx-control-as-sql", "BEGIN, START TRANSACTION, COMMIT and ROLLBACK aren't available as SQL here: use the transaction API (ADBC's autocommit, commit and rollback; Flight SQL's BeginTransaction and EndTransaction; Xtdb.Connection's begin, commitSync, commitAsync and rollbackTx), and SET TRANSACTION for a transaction's characteristics"));
        }
        let failed_inspection = matches!(options.frontend, ControlFrontend::Adbc | ControlFrontend::FlightSql)
            && statement.is_show() && !statement.requires_read_transaction();
        self.check_control_transaction(matches!(statement, ControlStatement::Rollback) || failed_inspection)?;
        if arguments.width() < statement.parameter_count() { return Err(Anomaly::incorrect("xtdb/missing-parameter", "Control statement has fewer parameters than its expressions")); }
        let allocation = self.admit_control_arguments(arguments)?;
        let admitted_arguments;
        let arguments = if let Parameters::Values(values) = arguments {
            admitted_arguments = values.iter().cloned().map(|mut value| {
                rtdb_columnar::admit_execution_value(&mut value)?;
                Ok(value)
            }).collect::<Result<Vec<_>>>()?;
            Parameters::Values(&admitted_arguments)
        } else { arguments };
        let needs_catalog = match statement {
            ControlStatement::Begin(options) | ControlStatement::SetTransaction(options) => options.expressions().iter().any(|expr| control_requires_catalog(expr, arguments)),
            ControlStatement::SetTimeZone(expr) | ControlStatement::SetAwaitToken(expr) | ControlStatement::SetParameter { value: expr, .. } => control_requires_catalog(expr, arguments),
            ControlStatement::SetClockTime(ControlValue::Expression(expr)) => control_requires_catalog(expr, arguments),
            _ => false,
        };
        let catalog_context = if needs_catalog {
            let basis = self.state.inspection_basis()?;
            Some(self.service.inspection_context(self.state.database(), &basis, cancellation).await?)
        } else { None };
        let catalog = catalog_context.as_ref().map(|context| &context.catalog as &dyn PgCatalogLookup);
        let entropy = crate::connection::SessionService::entropy(self.service.as_ref());
        let monotonic = crate::connection::SessionService::monotonic(self.service.as_ref());
        let principal = self.service.user().unwrap_or("xtdb");
        match statement {
            ControlStatement::Begin(options) => {
                self.state.check_begin()?;
                let settings = evaluate_transaction_settings(options, arguments, self.state.effective_timezone(), self.state.session_timezone(), self.state.database(), principal, self.service.query_instant(), entropy.as_deref(), monotonic.as_deref(), self.service.memory(), &allocation, catalog).await?;
                self.state.begin_with(settings)?;
                Ok(command("BEGIN", allocation))
            }
            ControlStatement::SetTransaction(options) => {
                let settings = evaluate_transaction_settings(options, arguments, self.state.effective_timezone(), self.state.session_timezone(), self.state.database(), principal, self.service.query_instant(), entropy.as_deref(), monotonic.as_deref(), self.service.memory(), &allocation, catalog).await?;
                self.state.set_transaction(settings)?; Ok(command("SET TRANSACTION", allocation))
            }
            ControlStatement::Commit(mode) => {
                let result = self.state.commit_tx(mode.map(|mode| match mode { ControlCommitMode::Sync => CommitMode::Sync, ControlCommitMode::Async => CommitMode::Async })).await?;
                if let CommitResult::Executed(tx) = &result { if let Some(error) = tx.error() { return Err(error.clone()); } }
                Ok(ControlResult::Command { tag: "COMMIT".into(), transaction: Some(result), parameter_status: None, allocation })
            }
            ControlStatement::Rollback => { self.state.rollback_tx()?; Ok(command("ROLLBACK", allocation)) }
            ControlStatement::SetSessionCharacteristics(access) => { self.state.set_session_characteristics(*access)?; Ok(command("SET SESSION CHARACTERISTICS", allocation)) }
            ControlStatement::SetTimeZone(expression) => {
                let session_env = control_session_env(self.state.effective_timezone(), self.state.database(), principal)?;
                let eval = self.control_context(&session_env, arguments, &allocation, entropy.as_deref(), monotonic.as_deref(), catalog);
                let timezone = control_string(expression, &eval, "TIME ZONE").await?.ok_or_else(|| invalid("TIME ZONE requires a string"))?;
                self.set_control_timezone(&timezone, options.frontend, "SET TIME ZONE", allocation)
            }
            ControlStatement::SetClockTime(value) => {
                let session_env = control_session_env(self.state.effective_timezone(), self.state.database(), principal)?;
                let eval = self.control_context(&session_env, arguments, &allocation, entropy.as_deref(), monotonic.as_deref(), catalog);
                let instant = match clock_update(Some(value), &eval).await? {
                    OptionUpdate::Set(instant) => Some(instant),
                    OptionUpdate::Clear | OptionUpdate::Unchanged => None,
                };
                self.state.set_clock_time(instant)?;
                Ok(command("SET CLOCK_TIME", allocation))
            }
            ControlStatement::SetAwaitToken(expression) => {
                let session_env = control_session_env(self.state.effective_timezone(), self.state.database(), principal)?;
                let eval = self.control_context(&session_env, arguments, &allocation, entropy.as_deref(), monotonic.as_deref(), catalog);
                let token = control_string(expression, &eval, "AWAIT_TOKEN").await?;
                self.state.set_await_token(token)?; Ok(command("SET AWAIT_TOKEN", allocation))
            }
            ControlStatement::SetParameter { name, value } => {
                let session_env = control_session_env(self.state.effective_timezone(), self.state.database(), principal)?;
                let eval = self.control_context(&session_env, arguments, &allocation, entropy.as_deref(), monotonic.as_deref(), catalog);
                let value = session_parameter_text(value, &eval, &allocation).await?;
                if name == "timezone" && matches!(options.frontend, ControlFrontend::PostgreSql | ControlFrontend::Native) {
                    let timezone = value.ok_or_else(|| invalid("TIME ZONE requires a string"))?;
                    return self.set_control_timezone(&timezone, options.frontend, "SET", allocation);
                }
                allocation.reserve(name.len().checked_mul(4).ok_or_else(|| invalid("SET name allocation overflow"))?)?;
                self.state.set_parameter(name.clone(), value.clone())?;
                Ok(ControlResult::Command { tag: "SET".into(), transaction: None, parameter_status: value.map(|value| (name.clone(), value)), allocation })
            }
            ControlStatement::SetRole => Ok(command("SET ROLE", allocation)),
            ControlStatement::Discard(target) => {
                if *target == DiscardTarget::All {
                    self.state.reset()?;
                }
                Ok(command(match target { DiscardTarget::All => "DISCARD ALL", DiscardTarget::Plans => "DISCARD PLANS", DiscardTarget::Temporary => "DISCARD TEMP", DiscardTarget::Sequences => "DISCARD SEQUENCES" }, allocation))
            }
            ControlStatement::ShowTransactionIsolationLevel => {
                self.show_transaction_isolation_level(cancellation).await.map(ControlResult::Rows)
            }
            ControlStatement::ShowSessionParameter { name } => {
                self.show(name, false, cancellation).await.map(ControlResult::Rows)
            }
            ControlStatement::Show { name } => {
                if name == "rtdb_source_barrier" {
                    if self.state.status() != TransactionStatus::Idle && !options.implicit_transaction {
                        return Err(Anomaly::incorrect("rtdb/source-barrier-in-transaction", "Complete the transaction before awaiting a source barrier"));
                    }
                    self.service.await_durable_source(self.state.database(), cancellation).await?;
                }
                self.show(name, statement.requires_read_transaction(), cancellation).await.map(ControlResult::Rows)
            },
            ControlStatement::Prepare { name, source } => {
                allocation.reserve(size(name.len(), source.len())?)?;
                Ok(ControlResult::Prepare { name: name.clone(), source: source.clone(), allocation })
            }
            ControlStatement::Execute { name, arguments: expressions } => {
                let context = self.query_context_with(cancellation, false).await?;
                let bound = control_argument_bytes(arguments, 8192)?;
                let _scratch = context.memory.reserve(size(bound, expressions.len().checked_mul(8192).ok_or_else(|| invalid("EXECUTE allocation size overflow"))?)?)?;
                let eval = ControlEval {
                    session: &context.session_env,
                    instant: context.statement_instant,
                    memory: &context.memory,
                    allocation: &allocation,
                    parameters: arguments,
                    entropy: context.entropy(),
                    catalog: Some(&context.catalog),
                };
                if arrow_execute {
                    let arguments = execute_arguments(expressions, &eval, &context.memory, &allocation).await?;
                    allocation.reserve(name.len())?;
                    return Ok(ControlResult::ExecuteArrow { name: name.clone(), arguments, allocation });
                }
                let mut arguments = Vec::with_capacity(expressions.len());
                for expression in expressions { arguments.push(eval.eval(expression)?); }
                let actual = arguments.iter().try_fold(0usize, |bytes, value| size(bytes, value.retained_bytes()?))?;
                let reservation = context.memory.reserve(size(actual, size(name.len(), 256)?)?)?;
                allocation.reserve(name.len())?;
                Ok(ControlResult::Execute { name: name.clone(), arguments, reservation, allocation })
            }
            ControlStatement::CopyOut { .. } => Err(Anomaly::unsupported(
                "xtdb/copy-out-frontend", "COPY TO STDOUT uses the PgWire protocol",
            )),
            ControlStatement::CopyIn { table, format } => {
                allocation.reserve(table.iter().try_fold(256usize, |bytes, identifier| size(bytes, size(identifier.text.len(), 128)?))?)?;
                Ok(ControlResult::CopyIn { target: CopyTarget(table.clone()), format: *format, allocation })
            }
        }
    }

    fn set_control_timezone(&mut self, timezone: &str, frontend: ControlFrontend, tag: &str, allocation: Arc<EvaluationScope>) -> Result<ControlResult> {
        let timezone = rtdb_lang::normalize_timezone(timezone).map_err(|mut error| {
            if frontend == ControlFrontend::PostgreSql && error.code == "xtdb/invalid-timezone" {
                error.category = AnomalyCategory::Fault;
            }
            error
        })?;
        allocation.reserve(timezone.len())?;
        self.state.set_timezone(timezone.clone())?;
        Ok(ControlResult::Command { tag: tag.into(), transaction: None, parameter_status: Some(("TimeZone".into(), timezone)), allocation })
    }

    fn control_context<'a>(
        &'a self,
        session_env: &'a SessionEnv,
        parameters: Parameters<'a>,
        allocation: &'a EvaluationScope,
        entropy: Option<&'a dyn rtdb_effects::Entropy>,
        _monotonic: Option<&'a dyn rtdb_effects::Monotonic>,
        catalog: Option<&'a dyn PgCatalogLookup>,
    ) -> ControlEval<'a> {
        let instant = StatementInstant::observed_instant(self.service.query_instant(), None);
        ControlEval {
            session: session_env,
            instant,
            memory: self.service.memory(),
            allocation,
            parameters,
            entropy,
            catalog,
        }
    }

    async fn show_transaction_isolation_level(&mut self, cancellation: &CancellationToken) -> Result<QueryCursor> {
        let isolation = if self.state.is_read_write() { "serializable" } else { "read committed" };
        let context = self.query_context_with(cancellation, true).await?;
        let reservation = context.memory.reserve(8192)?;
        let mut binder = Binder::default();
        let schema = Schema::new(vec![binder.field("transaction_isolation", None, LogicalType::Scalar(ScalarType::Utf8))?])?;
        QueryCursor::from_rows(schema, vec![vec![Value::Utf8(isolation.into())]], context, reservation)
    }

    async fn show(&mut self, name: &str, checked: bool, cancellation: &CancellationToken) -> Result<QueryCursor> {
        let context = if checked { self.query_context_with(cancellation, true).await? } else {
            let basis = self.state.inspection_basis()?;
            self.instrument_query_context(self.service.inspection_context(self.state.database(), &basis, cancellation).await?)
        };
        let mut bound = 8192usize;
        if let Some(value) = self.state.parameter(name) { bound = size(bound, value.len().checked_mul(4).ok_or_else(|| invalid("SHOW allocation size overflow"))?)?; }
        if let Some(token) = if name == "latest_submitted_tx" { self.state.last_submitted_await_token() } else { self.state.effective_await_token() } { bound = size(bound, token.len().checked_mul(4).ok_or_else(|| invalid("SHOW token size overflow"))?)?; }
        let snapshot_token = if checked && name == "snapshot_token" { Some(context.issue_snapshot_token()?.ok_or_else(crate::connection::snapshot_unretained)?) } else { None };
        if let Some(token) = &snapshot_token { bound = size(bound, token.len().checked_mul(4).ok_or_else(|| invalid("SHOW token size overflow"))?)?; }
        let error = match (name, self.state.last_submitted()) { ("latest_submitted_tx", Some(LastSubmittedTx::Executed(tx))) => tx.encoded_error()?, _ => None };
        if let Some(error) = &error { bound = size(bound, error.as_ref().len().checked_mul(4).ok_or_else(|| invalid("SHOW error size overflow"))?)?; }
        let databases = if name == "latest_completed_txs" {
            crate::connection::SessionService::await_client_token(self.service.as_ref(), self.state.effective_await_token(), Duration::from_secs(60), cancellation).await?;
            self.service.visible_databases()?
        } else { Default::default() };
        for name in databases.keys() { bound = size(bound, size(8192, name.len().checked_mul(4).ok_or_else(|| invalid("SHOW database name size overflow"))?)?)?; }
        let reservation = context.memory.reserve(bound)?;
        let text = LogicalType::Scalar(ScalarType::Utf8);
        let integer = LogicalType::Scalar(ScalarType::I64);
        let instant = LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) });
        let (fields, rows) = match name {
            "snapshot_token" if checked => (vec![(name, text.clone())], vec![vec![Value::Utf8(snapshot_token.unwrap_or_default())]]),
            "clock_time" if checked => {
                let zone = Some(self.state.effective_timezone().to_owned());
                (vec![(name, LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: zone.clone() }))],
                 vec![vec![Value::Timestamp { value: context.current_time.as_micros()?.0, unit: TimeUnit::Microsecond, timezone: zone }]])
            }
            "timezone" => (vec![(name, if checked { text.clone() } else { text.clone().maybe() })], vec![vec![Value::Utf8(self.state.effective_timezone().into())]]),
            "application_name" => (vec![(name, text.clone().maybe())], vec![vec![Value::Utf8(self.state.application_name().into())]]),
            "rtdb_bounded_retry" | "rtdb_source_barrier" => (vec![(name, text.clone())], vec![vec![Value::Utf8("1".into())]]),
            "await_token" => (vec![(name, text.clone().maybe())], vec![vec![self.state.effective_await_token().map_or(Value::Null, |token| Value::Utf8(token.into()))]]),
            "standard_conforming_strings" => (vec![(name, LogicalType::Scalar(ScalarType::Bool).maybe())], vec![vec![Value::Bool(self.state.parameter(name).is_some_and(|value| ["on", "true", "yes", "1"].contains(&value.to_ascii_lowercase().as_str())))]]),
            "latest_submitted_tx" => {
                let fields = vec![("tx_id", integer.clone().maybe()), ("system_time", instant.clone().maybe()), ("committed", LogicalType::Scalar(ScalarType::Bool).maybe()), ("error", text.clone().maybe()), ("await_token", text.clone().maybe())];
                let rows = self.state.last_submitted().map(|tx| {
                    let (system_time, committed) = match tx { LastSubmittedTx::Submitted(_) => (Value::Null, Value::Null), LastSubmittedTx::Executed(tx) => (timestamp(tx.tx_key().system_time), Value::Bool(tx.committed())) };
                    vec![Value::I64(tx.tx_id().0), system_time, committed, error.as_ref().map_or(Value::Null, |error| Value::Utf8(String::from_utf8_lossy(error.as_ref()).into_owned())), self.state.last_submitted_await_token().map_or(Value::Null, |token| Value::Utf8(token.into()))]
                }).into_iter().collect();
                (fields, rows)
            }
            "latest_completed_txs" => {
                let fields = vec![("db_name", text.clone()), ("part", LogicalType::Scalar(ScalarType::I32)), ("tx_id", integer.clone().maybe()), ("system_time", instant.clone().maybe())];
                let rows = databases.keys().map(|name| {
                    let key = context.catalog.database(name)?.partitions().first().and_then(|partition| partition.tx_basis());
                    Ok(vec![Value::Utf8(name.clone()), Value::I32(0), key.map_or(Value::Null, |key| Value::I64(key.tx_id.0)), key.map_or(Value::Null, |key| timestamp(key.system_time))])
                }).collect::<Result<Vec<_>>>()?;
                (fields, rows)
            }
            _ => (vec![(name, text.maybe())], vec![vec![self.state.parameter(name).map_or(Value::Null, |value| Value::Utf8(value.into()))]]),
        };
        let mut binder = Binder::default();
        let schema = Schema::new(fields.into_iter().map(|(name, ty)| binder.field(name, None, ty)).collect::<Result<Vec<_>>>()?)?;
        QueryCursor::from_rows(schema, rows, context, reservation)
    }

}

fn control_session_env(timezone: &str, database: &str, principal: &str) -> Result<Arc<SessionEnv>> {
    let zone = rtdb_value::zone::ZoneId::parse(timezone)
        .unwrap_or_else(|_| rtdb_value::zone::ZoneId::utc());
    let raw = rtdb_budget::version::runtime_version();
    let engine_version = match rtdb_budget::version::runtime_revision() {
        Some(revision) => format!("XTDB @ {raw} [{revision}]"),
        None => format!("XTDB @ {raw}"),
    };
    let identity = ServerIdentity {
        version: format!("PostgreSQL 16 (XTDB {raw})"),
        version_num: "160000".into(),
        engine_version,
        raw_version: raw.into(),
    };
    let session_memory = MemoryBudget::new(32 << 20);
    SessionEnv::new(
        zone,
        DeclaredLocale::root(),
        principal,
        database,
        vec!["public".into()],
        identity,
        &session_memory,
    )
}

/// Retain `allocation` until returned settings are installed into charged session state or dropped.
/// `catalog` must be the captured basis when an expression resolves relation names.
/// Evaluation stays on the caller's future; dropping it cancels SLEEP without installing partial settings.
pub async fn transaction_settings(options: &TransactionOptions, parameters: &[Value], timezone: &str, session_timezone: &str, current_time: impl Into<rtdb_value::instant_text::Instant>, memory: &Arc<MemoryBudget>, allocation: &EvaluationScope, catalog: Option<&dyn PgCatalogLookup>) -> Result<TransactionSettings> {
    evaluate_transaction_settings(options, Parameters::Values(parameters), timezone, session_timezone, "xtdb", "xtdb", current_time, None, None, memory, allocation, catalog).await
}

#[allow(clippy::too_many_arguments)]
async fn evaluate_transaction_settings(
    options: &TransactionOptions,
    parameters: Parameters<'_>,
    timezone: &str,
    session_timezone: &str,
    database: &str,
    principal: &str,
    current_time: impl Into<rtdb_value::instant_text::Instant>,
    entropy: Option<&dyn rtdb_effects::Entropy>,
    _monotonic: Option<&dyn rtdb_effects::Monotonic>,
    memory: &Arc<MemoryBudget>,
    allocation: &EvaluationScope,
    catalog: Option<&dyn PgCatalogLookup>,
) -> Result<TransactionSettings> {
    let instant = StatementInstant::observed_instant(current_time.into(), None);
    let initial_session = control_session_env(timezone, database, principal)?;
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
    let timezone = match &timezone_update { OptionUpdate::Set(timezone) => rtdb_lang::normalize_timezone(timezone)?, OptionUpdate::Clear => session_timezone.to_owned(), OptionUpdate::Unchanged => timezone.to_owned() };
    let next_session = if timezone == initial_session.timezone_str() {
        initial_session
    } else {
        control_session_env(&timezone, database, principal)?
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
    let instant = |value| {
        if matches!(value, Value::Null | Value::Undefined) { Ok(None) } else { rtdb_lang::timestamp_micros(&value, &timezone).map(Some) }
    };
    let access = match &options.access {
        None => None,
        Some(ControlAccessOptions::ReadOnly(options)) => Some(AccessSettings::ReadOnly(ReadOnlySettings {
            snapshot_token: update_string(options.snapshot_token.as_ref(), &eval, "Transaction token").await?, snapshot_time: update(options.snapshot_time.as_ref(), &eval, instant).await?,
            clock_time: clock_update(options.clock_time.as_ref(), &eval).await?, await_token: update_string(options.await_token.as_ref(), &eval, "Transaction token").await?,
        })),
        Some(ControlAccessOptions::ReadWrite(options)) => Some(AccessSettings::ReadWrite(ReadWriteSettings {
            system_time: update(options.system_time.as_ref(), &eval, instant).await?,
            user_metadata: update(options.metadata.as_ref(), &eval, |value| match value { Value::Null | Value::Undefined => Ok(None), value => UserMetadata::new(value, memory).map(Some) }).await?,
            asynchronous: update(options.asynchronous.as_ref(), &eval, |value| match value { Value::Null | Value::Undefined => Ok(None), Value::Bool(value) => Ok(Some(value)), _ => Err(invalid("ASYNC requires a boolean")) }).await?,
        })),
    };
    Ok(TransactionSettings { access, timezone: timezone_update })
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
    if let Expr::Parameter { index, .. } = expression
        && let Some(cell) = context.parameters.arrow_cell(*index)
    {
        let allocation = context.allocation();
        if cell.is_null()? && !cell.is_undefined()? { return Ok(None); }
        if let Some(text) = cell.utf8() {
            allocation.reserve(size(std::mem::size_of::<Value>(), text.len())?)?;
            return Ok(Some(text.to_owned()));
        }
    }
    string(context.eval(expression)?, option)
}

async fn session_parameter_text(expression: &Expr, context: &ControlEval<'_>, allocation: &EvaluationScope) -> Result<Option<String>> {
    let value = if let Expr::DurationLiteral(value) = expression {
        allocation.reserve(rtdb_value::temporal_text::DurationLiteral::MAX_TEXT_LEN)?;
        Value::Utf8(value.to_iso_string())
    } else {
        if let Some(cell) = context.selected_parameter_cell(expression)?
            && let Some(text) = rtdb_lang::arrow_text(cell, allocation)?
        {
            return Ok(Some(text));
        }
        context.eval(expression)?
    };
    allocation.reserve(value.text_allocation_bound()?)?;
    if matches!(value, Value::Null | Value::Undefined) { return Ok(None); }
    let Value::Utf8(text) = context.scalar_str(value)? else { return Err(invalid("Session parameter could not be formatted")); };
    Ok(Some(text))
}

async fn clock_update(option: Option<&ControlValue>, context: &ControlEval<'_>) -> Result<OptionUpdate<rtdb_value::instant_text::Instant>> {
    if let Some(ControlValue::TimestampLiteral(text)) = option {
        return rtdb_value::sql_time::parse_sql_timestamp_instant(text, context.timezone_str()).map(OptionUpdate::Set);
    }
    update(option,context,|value| if matches!(value,Value::Null | Value::Undefined) { Ok(None) }
        else { rtdb_lang::query_clock_instant(&value,context.timezone_str()).map(Some) }).await
}
fn string(value: Value, option: &str) -> Result<Option<String>> {
    match value { Value::Null | Value::Undefined => Ok(None), Value::Utf8(value) => Ok(Some(value)), _ => Err(invalid(format!("{option} requires a string"))) }
}
fn control_requires_catalog(expression: &Expr, arguments: Parameters<'_>) -> bool {
    fn regclass(value: &Value) -> bool { match value {
        Value::RegClass(_) => true,
        Value::Set(values) => values.iter().any(regclass),
        Value::List(values) | Value::FixedSizeList(values) => matches!(values.view(), rtdb_value::list_value::ListView::Values(values) if values.iter().any(regclass)),
        Value::Struct(fields) => fields.values().any(regclass),
        Value::Map { entries, .. } => entries.iter().any(|(key, value)| regclass(key) || regclass(value)),
        _ => false,
    } }
    if expression.volatility() >= rtdb_lang::Volatility::Stable { return true; }
    let mut required = false;
    expression.visit(&mut |expr| {
        if let Expr::Parameter { index, .. } = expr {
            required |= arguments.known(*index).is_some_and(regclass)
                || arguments.arrow_cell(*index).is_some_and(arrow_contains_regclass);
        }
    });
    required
}
fn arrow_contains_regclass(cell: rtdb_columnar::ArrowCell<'_>) -> bool {
    let Ok(cell) = cell.physical() else { return false; };
    let Ok(ty) = cell.logical_type() else { return false; };
    match ty {
        LogicalType::Scalar(ScalarType::RegClass) => true,
        ty if regclass_type(&ty) => {
            cell.structure().is_some_and(|mut children| children.any(arrow_contains_regclass))
                || cell.sequence().is_some_and(|mut children| children.any(arrow_contains_regclass))
        }
        _ => false,
    }
}
fn regclass_type(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Scalar(ScalarType::RegClass) => true,
        LogicalType::List { element, .. } | LogicalType::Maybe(element) | LogicalType::RunEndEncoded { value: element, .. } => regclass_type(element),
        LogicalType::Union(legs) => legs.iter().any(regclass_type),
        LogicalType::Struct(fields) => fields.values().any(regclass_type),
        _ => false,
    }
}

fn control_argument_bytes(arguments: Parameters<'_>, base: usize) -> Result<usize> {
    (0..arguments.width()).try_fold(base, |bytes, index| {
        let retained = if let Some(cell) = arguments.arrow_cell(index) {
            let payload = if let Some((values, range)) = cell.float_list_span() {
                let width = match values {
                    rtdb_value::list_value::ListView::F32(_) => 4,
                    rtdb_value::list_value::ListView::F64(_) => 8,
                    _ => 16,
                };
                let len = range.len();
                size(256, size(len.checked_mul(width).ok_or_else(|| invalid("Control allocation size overflow"))?, len.div_ceil(8))?)?
            } else { cell.payload_bytes()? };
            size(std::mem::size_of::<Value>(), payload)?
        } else {
            arguments.get(index)?.map(Value::retained_bytes).transpose()?.unwrap_or(0)
        };
        size(bytes, retained)
    })
}

async fn execute_arguments(expressions: &[Expr], eval: &ControlEval<'_>, memory: &Arc<MemoryBudget>, allocation: &EvaluationScope) -> Result<OwnedBatch> {
    use arrow_array::{RecordBatch, RecordBatchOptions};
    use arrow_schema::Schema as ArrowSchema;

    let mut output = BatchBuilder::new(size(256, expressions.len().checked_mul(512).ok_or_else(|| invalid("EXECUTE allocation size overflow"))?)?, memory)?;
    let mut fields = Vec::with_capacity(expressions.len());
    let mut columns = Vec::with_capacity(expressions.len());
    for (position, expression) in expressions.iter().enumerate() {
        let name = format!("?_{position}");
        if let Expr::Parameter { index, .. } = expression
            && let Some(cell) = eval.parameters.arrow_cell(*index)
            && cell.float_list_span().is_some()
        {
            let cell = cell.physical()?;
            allocation.reserve(cell.observed_type_bytes()?)?;
            let source = cell.field.clone().with_name(&name);
            let observed = cell.observed_type()?;
            let target = match &observed {
                LogicalType::List { element, .. } if matches!(element.as_ref(), LogicalType::Nothing | LogicalType::Null) => source.clone(),
                _ => rtdb_columnar::to_field(&name, &observed)?,
            };
            let array = cell.array.slice(cell.row, 1);
            if source.data_type() == target.data_type() {
                fields.push(target);
                columns.push(output.column(array.get_array_memory_size(), || Ok(array))?);
                continue;
            }
            if let Ok(bound) = rtdb_columnar::arrow_relayout_bound(array.as_ref(), &source, &target) {
                let _scratch = memory.reserve(bound)?;
                if let Ok((field, array)) = rtdb_columnar::relayout_arrow_column(array, &source, &target) {
                    fields.push(field);
                    columns.push(output.column(array.get_array_memory_size(), || Ok(array))?);
                    continue;
                }
            }
        }
        if let Expr::Parameter { index, .. } = expression
            && let Some(cell) = eval.parameters.arrow_cell(*index)
            && let Some((field, array)) = execute_scalar_cell(&name, cell, &mut output)?
        {
            fields.push(field);
            columns.push(array);
            continue;
        }
        if let Some(cell) = eval.selected_parameter_cell(expression)?
            && let Some((field, array)) = selected_execute_list(&name, cell, &mut output, allocation)?
        {
            fields.push(field);
            columns.push(array);
            continue;
        }
        let value = eval.eval(expression)?;
        let logical = value.logical_type();
        let field = rtdb_columnar::to_field(&name, &logical)?;
        let values = std::slice::from_ref(&value);
        let column = match packed_execute_list(&field, &value, &mut output)? {
            Some(array) => array,
            None => output.column(rtdb_columnar::estimate_builder_bytes(&logical, values)?, || rtdb_columnar::copy_array(&logical, values))?,
        };
        fields.push(field);
        columns.push(column);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(1));
    let batch = RecordBatch::try_new_with_options(Arc::new(ArrowSchema::new(fields)), columns, &options)
        .map_err(|error| invalid(error.to_string()))?;
    output.finish(batch)
}

fn execute_scalar_cell(
    name: &str, cell: rtdb_columnar::ArrowCell<'_>, output: &mut BatchBuilder,
) -> Result<Option<(arrow_schema::Field, arrow_array::ArrayRef)>> {
    use arrow_array::NullArray;
    use arrow_schema::{DataType, Field};
    use rtdb_value::logical::ScalarType;

    let data_type = cell.field.data_type();
    let plain = cell.field.metadata().is_empty() && matches!(data_type,
        DataType::Boolean | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        | DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::Utf8 | DataType::Binary
        | DataType::Date32 | DataType::Date64 | DataType::Time32(_) | DataType::Time64(_)
        | DataType::Timestamp(..) | DataType::Duration(_) | DataType::FixedSizeBinary(_)
    );
    let extension = match (data_type, cell.field.extension_type_name().and_then(rtdb_columnar::ExtensionType::from_name)) {
        (DataType::FixedSizeBinary(16), Some(rtdb_columnar::ExtensionType::Uuid)) => Some(ScalarType::Uuid),
        (DataType::Utf8, Some(rtdb_columnar::ExtensionType::Keyword)) => Some(ScalarType::Keyword),
        _ => None,
    };
    if !plain && extension.is_none() {
        return Ok(None);
    }
    if cell.is_null()? {
        let field = Field::new(name, DataType::Null, true);
        let array = output.column(512, || Ok(Arc::new(NullArray::new(1))))?;
        return Ok(Some((field, array)));
    }
    let arrays = [cell.array];
    let picks = [(0, cell.row)];
    let bound = rtdb_columnar::kernel::interleave_arrays_bound(&arrays, &picks)?;
    let field = if let Some(extension) = extension {
        rtdb_columnar::to_field(name, &LogicalType::Scalar(extension))?
    } else {
        Field::new(name, data_type.clone(), false)
    };
    let array = output.column(bound, || rtdb_columnar::copy_selected_cells(&arrays, &picks))?;
    Ok(Some((field, array)))
}

fn selected_execute_list(
    name: &str, cell: rtdb_columnar::ArrowCell<'_>, output: &mut BatchBuilder, allocation: &EvaluationScope,
) -> Result<Option<(arrow_schema::Field, arrow_array::ArrayRef)>> {
    use arrow_array::{Array, ArrayRef, NullArray, cast::AsArray, types::{Float32Type, Float64Type}};
    use arrow_schema::DataType;

    let Some((source, values, range)) = cell.sequence_range() else { return Ok(None); };
    if !source.metadata().is_empty() || range.is_empty() || !matches!(source.data_type(), DataType::Float32 | DataType::Float64) {
        return Ok(None);
    }
    allocation.reserve(cell.observed_type_bytes()?)?;
    let field = rtdb_columnar::to_field(name, &cell.observed_type()?)?;
    let Some((item, width)) = execute_list_layout(&field) else { return Ok(None); };
    let len = range.len();
    let compact_bound = size(1024, len.checked_mul(16).ok_or_else(|| invalid("EXECUTE allocation size overflow"))?)?;
    let retained = size(values.get_array_memory_size(), 512)?;
    let bound = if retained <= compact_bound { retained } else { compact_bound };
    let array = output.column(bound, || {
        // A computed float list is a fresh canonical argument, including the bytes beneath invalid components.
        macro_rules! float_child {
            ($ty:ty) => {{
                let array = values.as_primitive::<$ty>().slice(range.start, len);
                if array.null_count() != 0 || retained > compact_bound { Arc::new(array.iter().collect::<arrow_array::PrimitiveArray<$ty>>()) }
                else { Arc::new(array) }
            }};
        }
        let child: ArrayRef = match item.data_type() {
            DataType::Null => Arc::new(NullArray::new(len)),
            DataType::Float32 => float_child!(Float32Type),
            DataType::Float64 => float_child!(Float64Type),
            _ => unreachable!(),
        };
        wrap_execute_list(item, width, child)
    })?;
    Ok(Some((field, array)))
}

fn packed_execute_list(field: &arrow_schema::Field, value: &Value, output: &mut BatchBuilder) -> Result<Option<arrow_array::ArrayRef>> {
    use arrow_array::Array;
    use arrow_schema::DataType;

    let Some((item, width)) = execute_list_layout(field) else { return Ok(None); };
    let (Value::List(list) | Value::FixedSizeList(list)) = value else { return Ok(None); };
    let Some((source, child)) = list.packed_column() else { return Ok(None); };
    if source.data_type() != item.data_type() || source.metadata() != item.metadata() || child.is_empty() {
        return Ok(None);
    }
    if matches!(child.data_type(), DataType::Float32 | DataType::Float64) && child.null_count() != 0 {
        return Ok(None);
    }
    let bound = size(child.get_array_memory_size(), 512)?;
    if matches!(child.data_type(), DataType::Float32 | DataType::Float64)
        && bound > size(1024, child.len().checked_mul(16).ok_or_else(|| invalid("EXECUTE allocation size overflow"))?)?
    {
        return Ok(None);
    }
    output.column(bound, || wrap_execute_list(item, width, child)).map(Some)
}

fn execute_list_layout(field: &arrow_schema::Field) -> Option<(&arrow_schema::FieldRef, Option<i32>)> {
    use arrow_schema::DataType;

    match field.data_type() {
        DataType::List(item) => Some((item, None)),
        DataType::FixedSizeList(item, width) if *width > 0 => Some((item, Some(*width))),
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
            let len = i32::try_from(child.len()).map_err(|_| Anomaly::incorrect("rtdb/list-offset-overflow", "List children exceed i32 offsets").with_kind(rtdb_value::error::AnomalyKind::ProgramLimitExceeded))?;
            Arc::new(ListArray::try_new(Arc::clone(item), OffsetBuffer::new(vec![0, len].into()), child, None).map_err(error)?)
        }
    };
    Ok(array)
}

fn command(tag: &str, allocation: Arc<EvaluationScope>) -> ControlResult { ControlResult::Command { tag: tag.into(), transaction: None, parameter_status: None, allocation } }
fn timestamp(value: Timestamp) -> Value { Value::Timestamp { value: value.0, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) } }
fn size(left: usize, right: usize) -> Result<usize> { left.checked_add(right).ok_or_else(|| invalid("Control allocation size overflow")) }
fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::incorrect("xtdb/invalid-transaction-option", message) }
fn cancelled() -> Anomaly { Anomaly::new(AnomalyCategory::Interrupted, "xtdb/query-cancelled", "Control execution was cancelled") }

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use arrow_array::{Array, FixedSizeListArray, Float32Array, RecordBatch, StringArray, cast::AsArray};
    use arrow_buffer::NullBuffer;
    use arrow_schema::{DataType, Field, Schema as ArrowSchema};
    use rtdb_columnar::OwnedBatch;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_budget::allocation::AllocationScope as EvaluationScope;
    use rtdb_plan::Expr;
    use rtdb_eval::parameters::BoundParameters;
    use rtdb_value::logical::LogicalType;
    use super::{ControlArguments, ControlEval, control_requires_catalog, control_session_env, control_string, execute_arguments, session_parameter_text};

    fn test_eval<'a>(session: &'a rtdb_lang::SessionEnv, memory: &'a Arc<MemoryBudget>, parameters: rtdb_eval::Parameters<'a>, allocation: &'a EvaluationScope) -> ControlEval<'a> {
        ControlEval {
            session,
            instant: rtdb_lang::StatementInstant::pinned(rtdb_value::instant_text::Instant::default()),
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
        let parameters = ControlArguments::from_arrow(&OwnedBatch::new(batch, &memory).unwrap(), std::iter::once(ty.clone()), &memory).unwrap();
        let allocation = EvaluationScope::new(&memory).unwrap();
        let session = control_session_env("UTC", "xtdb", "xtdb").unwrap();
        let eval = test_eval(&session, &memory, parameters.evaluator(), &allocation);
        let parameter = Expr::Parameter { index: 0, data_type: LogicalType::Nothing };
        assert_eq!(parameters.0.types()[0], ty);
        let arguments = execute_arguments(&[parameter], &eval, &memory, &allocation).await.unwrap();
        let returned = arguments.batch().column(0).as_fixed_size_list().values().as_primitive::<arrow_array::types::Float32Type>();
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
        let batch = OwnedBatch::new(batch, &memory).unwrap();
        let expressions = [
            Expr::Parameter { index: 1, data_type: LogicalType::Nothing },
            Expr::Parameter { index: 0, data_type: LogicalType::Nothing },
        ];
        for (row, (integer, text)) in [(-7, Some("café")), (19, None)].into_iter().enumerate() {
            let parameters = ControlArguments(BoundParameters::from_arrow(batch.clone(), row, types.clone(), &memory).unwrap());
            let allocation = EvaluationScope::new(&memory).unwrap();
            let session = control_session_env("UTC", "xtdb", "xtdb").unwrap();
            let eval = test_eval(&session, &memory, parameters.evaluator(), &allocation);
            let output = execute_arguments(&expressions, &eval, &memory, &allocation).await.unwrap();
            let output = output.batch();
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
        let mut output = BatchBuilder::new(0, &memory).unwrap();
        let (_, selected) = execute_scalar_cell("parameter", rtdb_columnar::ArrowCell {
            field: &field, array: &source, row: 0,
        }, &mut output).unwrap().unwrap();
        assert_eq!(selected.as_string::<i32>().value(0), "chosen");
        assert!(memory.used_bytes() < 4096);
    }

    #[tokio::test]
    async fn execute_forwards_temporal_cells_without_decoding_and_keeps_nanoseconds() {
        use arrow_array::{Date64Array, TimestampNanosecondArray};
        use rtdb_value::{logical::TimeUnit, value::Value};

        let memory = MemoryBudget::new(1 << 20);
        let arrays: Vec<arrow_array::ArrayRef> = vec![
            Arc::new(TimestampNanosecondArray::from(vec![Some(-1999), None]).with_timezone("Europe/Paris")),
            Arc::new(Date64Array::from(vec![-86_400_001, 0])),
        ];
        let batch = RecordBatch::try_from_iter(["ts", "date"].into_iter().zip(arrays)).unwrap();
        let types = batch.schema_ref().fields().iter().map(|field| rtdb_columnar::from_field(field).unwrap()).collect::<Vec<_>>();
        let batch = OwnedBatch::new(batch, &memory).unwrap();
        let expressions = [0, 1].map(|index| Expr::Parameter { index, data_type: LogicalType::Nothing });
        for (row, expected) in [
            (0, [Value::Timestamp { value: -1999, unit: TimeUnit::Nanosecond, timezone: Some("Europe/Paris".into()) }, Value::DateMilli(-86_400_001)]),
            (1, [Value::Null, Value::DateMilli(0)]),
        ] {
            let parameters = ControlArguments(BoundParameters::from_arrow(batch.clone(), row, types.clone(), &memory).unwrap());
            let allocation = EvaluationScope::new(&memory).unwrap();
            let session = control_session_env("UTC", "xtdb", "xtdb").unwrap();
            let eval = test_eval(&session, &memory, parameters.evaluator(), &allocation);
            let output = execute_arguments(&expressions, &eval, &memory, &allocation).await.unwrap();
            let output = output.batch();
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
        use rtdb_value::{id::Keyword, logical::ScalarType, value::Value};

        let memory = MemoryBudget::new(1 << 20);
        let types = [ScalarType::Keyword, ScalarType::Binary].map(|ty| LogicalType::Scalar(ty).maybe());
        let values = [Value::Keyword(Keyword::from_name("space/symbol")), Value::Binary(vec![0, 0xfd, 0xff])];
        let fields = types.iter().enumerate().map(|(index, ty)| rtdb_columnar::to_field(&index.to_string(), ty).unwrap()).collect::<Vec<_>>();
        let columns = types.iter().zip(&values).map(|(ty, value)| rtdb_columnar::copy_array(ty, &[Value::Null, value.clone()]).unwrap()).collect();
        let batch = OwnedBatch::new(RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap(), &memory).unwrap();
        let expressions = [0, 1].map(|index| Expr::Parameter { index, data_type: LogicalType::Nothing });
        for row in 0..2 {
            let parameters = ControlArguments(BoundParameters::from_arrow(batch.clone(), row, types.to_vec(), &memory).unwrap());
            let allocation = EvaluationScope::new(&memory).unwrap();
            let session = control_session_env("UTC", "xtdb", "xtdb").unwrap();
            let eval = test_eval(&session, &memory, parameters.evaluator(), &allocation);
            let output = execute_arguments(&expressions, &eval, &memory, &allocation).await.unwrap();
            let output = output.batch();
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
        let batch = OwnedBatch::new(RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![field])), vec![Arc::new(column)]).unwrap(), &memory).unwrap();
        let expression = Expr::Coalesce(vec![Expr::Literal(rtdb_value::value::Value::Null), Expr::Parameter { index: 0, data_type: LogicalType::Nothing }]);
        for row in 0..2 {
            let parameters = ControlArguments(BoundParameters::from_arrow(batch.clone(), row, vec![ty.clone()], &memory).unwrap());
            let allocation = EvaluationScope::new(&memory).unwrap();
            let session = control_session_env("UTC", "xtdb", "xtdb").unwrap();
            let eval = test_eval(&session, &memory, parameters.evaluator(), &allocation);
            let args = execute_arguments(std::slice::from_ref(&expression), &eval, &memory, &allocation).await.unwrap();
            let child = args.batch().column(0).as_fixed_size_list().values().as_primitive::<arrow_array::types::Float32Type>();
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
        let batch = OwnedBatch::new(RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![field])),
            vec![Arc::new(StringArray::from(vec![Some("UTC"), None]))]).unwrap(), &memory).unwrap();
        let expression = Expr::Parameter { index: 0, data_type: LogicalType::Nothing };
        for (row, expected) in [Some("UTC"), None].into_iter().enumerate() {
            let parameters = ControlArguments(BoundParameters::from_arrow(batch.clone(), row, vec![ty.clone()], &memory).unwrap());
            let allocation = EvaluationScope::new(&memory).unwrap();
            let session = control_session_env("UTC", "xtdb", "xtdb").unwrap();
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
        let batch = OwnedBatch::new(RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![field])), vec![Arc::new(column)]).unwrap(), &memory).unwrap();
        let parameters = ControlArguments(BoundParameters::from_arrow(batch, 0, vec![ty], &memory).unwrap());
        let allocation = EvaluationScope::new(&memory).unwrap();
        let session = control_session_env("UTC", "xtdb", "xtdb").unwrap();
        let eval = test_eval(&session, &memory, parameters.evaluator(), &allocation);
        let expression = Expr::Parameter { index: 0, data_type: LogicalType::Nothing };
        let expected = eval.scalar_str(rtdb_value::value::Value::FixedSizeList(vec![
            rtdb_value::value::Value::F32(-0.0), rtdb_value::value::Value::Null, rtdb_value::value::Value::F32(f32::INFINITY),
        ].into())).unwrap();
        assert_eq!(session_parameter_text(&expression, &eval, &allocation).await.unwrap().map(rtdb_value::value::Value::Utf8), Some(expected));
        assert!(parameters.evaluator().known(0).is_none());
    }

    #[tokio::test]
    async fn set_formats_dense_float_legs_at_their_original_width() {
        use rtdb_value::value::Value;

        let memory = MemoryBudget::new(1 << 20);
        let list = Value::list(vec![Value::F32(0.1), Value::Null, Value::F64(f64::from(0.1f32))]);
        let ty = list.logical_type();
        let field = rtdb_columnar::to_field("?_0", &ty).unwrap();
        let array = rtdb_columnar::build_array(&ty, std::slice::from_ref(&list)).unwrap();
        let batch = OwnedBatch::new(RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![field])), vec![array]).unwrap(), &memory).unwrap();
        let parameters = ControlArguments(BoundParameters::from_arrow(batch, 0, vec![ty], &memory).unwrap());
        let allocation = EvaluationScope::new(&memory).unwrap();
        let session = control_session_env("UTC", "xtdb", "xtdb").unwrap();
        let eval = test_eval(&session, &memory, parameters.evaluator(), &allocation);
        let expression = Expr::Coalesce(vec![Expr::Literal(Value::Null), Expr::Parameter { index: 0, data_type: LogicalType::Nothing }]);
        let expected = eval.scalar_str(list).unwrap();
        assert_eq!(session_parameter_text(&expression, &eval, &allocation).await.unwrap().map(Value::Utf8), Some(expected));
        assert!(parameters.evaluator().known(0).is_none());
    }

    #[test]
    fn catalog_detection_reads_only_the_selected_regclass_cells() {
        let memory = MemoryBudget::new(1 << 20);
        let ty = LogicalType::Scalar(rtdb_value::logical::ScalarType::RegClass).maybe();
        let field = rtdb_columnar::to_field("?_0", &ty).unwrap();
        let array = rtdb_columnar::build_array(&ty, &[rtdb_value::value::Value::RegClass(42), rtdb_value::value::Value::Null]).unwrap();
        let batch = OwnedBatch::new(RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![field])), vec![array]).unwrap(), &memory).unwrap();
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
    use super::*;

    #[test]
    fn missing_and_unrecognized_copy_formats_fail_before_target_resolution() {
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        for options in ["", "FORMAT 'unknown'", "FORMAT 'ARROW-STREAM'", "FORMAT 'unknown', FORMAT 'arrow-stream'"] {
            let source = format!("COPY docs FROM STDIN WITH ({options})");
            let Some(ControlStatement::CopyIn { format, .. }) = rtdb_sql::parse_control_in(&source, &Default::default(), &memory).unwrap() else {
                panic!("COPY FROM STDIN");
            };
            let error = CopyTarget(Vec::new()).resolve(format).unwrap_err();
            assert_eq!(error.category, AnomalyCategory::Incorrect);
            assert_eq!(error.code, "xtdb.pgwire/invalid-copy-format");
            assert_eq!(error.context.get("format"), Some(&serde_json::Value::Null));
        }
    }

    #[test]
    fn copy_target_keeps_quoted_names_and_normalizes_unquoted_names() {
        let quoted = Identifier { text: "MixedCase".into(), quoted: true };
        let unquoted = Identifier { text: "DOCS".into(), quoted: false };
        let (table, format) = CopyTarget(vec![quoted, unquoted]).resolve(Some(CopyFormat::ArrowStream)).unwrap();
        assert_eq!(table, TableRef::new("MixedCase", "docs"));
        assert_eq!(format, CopyFormat::ArrowStream);
    }
}
