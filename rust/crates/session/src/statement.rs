
use std::sync::{Arc, Weak};

use rtdb_columnar::FundedBatch;
use rtdb_budget::memory::MemoryReservation;
use rtdb_plan::{Catalog, CatalogLookups, ColumnId, Field, PreparedStatement, RecordingCatalog, Schema, SqlNotice, Statement};
use rtdb_observe::TraceValue;
use rtdb_query::operators::RuntimeSchema;
use rtdb_query::{PreparedQuery, QueryAdmission, QueryBinding, QueryContext, QueryCursor, StatementSettings};
use crate::shared_plans::{SharedPlan, SharedPlanKey, SharedPlans};
use rtdb_sql::{DeferredStatementSyntax, ParsedStatement, PrepareOptions, RowUse, StatementKind, StatementSyntaxBatch};
use rtdb_tx_contract::{scheduled_operation::ScheduledWrite, values::{SqlArguments, SqlBinding, TxOp}};
use {
    rtdb_value::error::{Anomaly, Result},
    rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value},
    rtdb_budget::memory::MemoryBudget,
};
use join_step::joins;
use prepared_result::PreparedResult;
use rebind_step::{Rebinds, plans_in_the_query, rebinds};
use statement_step::{BindWriteOutcome, IntegerWidth, NarrowInteger, RebindSharedPath, SharedPlanMissAction, TypedHintAction};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod prepared_result;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rebind_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod statement_step;

/// The search path and parameter types a protocol binds for a request.
#[derive(Clone)]
pub struct StatementOptions {
    search_path: Vec<String>,
    parameter_types: std::collections::BTreeMap<usize, LogicalType>,
}

impl StatementOptions {
    pub fn with_search_path(search_path: Vec<String>) -> Self {
        Self { search_path, parameter_types: Default::default() }
    }

    /// For a request that belongs to no session, and so has no search path of its own.
    pub fn in_public() -> Self { Self::with_search_path(vec!["public".into()]) }

    pub fn typed(mut self, types: &[LogicalType]) -> Self {
        self.parameter_types = types.iter().cloned().enumerate().collect();
        self
    }

    pub(crate) fn declare_parameter(&mut self, index: usize, ty: LogicalType) { self.parameter_types.insert(index, ty); }

    pub fn search_path(&self) -> &[String] {
        &self.search_path
    }

    pub fn into_search_path(self) -> Vec<String> {
        self.search_path
    }

    /// A control reads no table and refuses a cast that needs a zone, so neither the zone nor the series rule has a bearing.
    pub(crate) fn for_control(&self) -> PrepareOptions {
        PrepareOptions {
            search_path: self.search_path.clone(), parameter_types: self.parameter_types.clone(),
            default_timezone: "UTC".into(), generate_series_end_exclusive: false,
        }
    }

    pub fn parse_control(&self, source: &str, memory: &Arc<MemoryBudget>) -> Result<Option<AdmittedSqlControl>> {
        rtdb_sql::parse_admitted_control_in(source, &self.for_control(), memory).map(|control| control.map(AdmittedSqlControl))
    }

    pub(crate) fn prepare(
        self, source: &str, binding: QueryBinding<'_>, plans: Option<&Arc<SharedPlans>>,
    ) -> Result<PreparedSql> {
        let options = PrepareOptions {
            search_path: self.search_path, parameter_types: self.parameter_types,
            default_timezone: binding.timezone.to_owned(), generate_series_end_exclusive: binding.generate_series_end_exclusive,
        };
        PreparedSql::prepare_bound(source, binding, options, plans)
    }
}

/// A parsed control with its syntax and binding allowance held.
pub struct AdmittedSqlControl(rtdb_sql::AdmittedControl);

impl AdmittedSqlControl {
    pub fn statement(&self) -> crate::session_control::SessionControl<'_> {
        crate::session_control::SessionControl(self.0.statement())
    }
}

struct PreparedData {
    source: String,
    options: PrepareOptions,
    parameters: Vec<LogicalType>,
    notices: Vec<SqlNotice>,
    ordered_index_command_tag: Option<&'static str>,
    snapshot_selector: rtdb_plan::QuerySettings,
    result: PreparedResult,
    /// The tables that the names of a write reached ([`SqlBinding::tables`]).
    tables: Vec<(rtdb_storage_encoding::id::TableRef, bool)>,
    shareable: bool,
    _reservation: Arc<MemoryReservation>,
    plan: parking_lot::Mutex<Option<CachedPlan>>,
}
/// Syntax evidence travels with the exact operations it describes, never with a connection or a plan key.
pub(crate) struct SessionWrites<T> {
    writes: T,
    used: UseCheck,
}

#[derive(Clone, Copy)]
enum UseCheck {
    Inspect,
    Parsed(RowUse),
}

impl UseCheck {
    /// Whether the statement reads stored rows, where its syntax was looked at.
    fn reads(self) -> Option<bool> {
        match self {
            Self::Inspect => None,
            Self::Parsed(used) => Some(used.reads),
        }
    }
}

impl<T> From<T> for SessionWrites<T> {
    fn from(writes: T) -> Self { Self { writes, used: UseCheck::Inspect } }
}

impl<T> SessionWrites<T> {
    pub(crate) fn into_inner(self) -> T { self.writes }

    pub(crate) fn row_use(&self, inspect: impl FnOnce(&T) -> Result<RowUse>) -> Result<RowUse> {
        match self.used {
            UseCheck::Inspect => inspect(&self.writes),
            UseCheck::Parsed(used) => Ok(used),
        }
    }
}

impl ScheduledWrite for SessionWrites<TxOp> {
    fn operation(&self) -> &TxOp { &self.writes }
    fn into_operation(self) -> TxOp { self.writes }

    fn append_sql(&mut self, next: Self) -> Result<Option<Self>> {
        if !joins(self.used.reads(), next.used.reads()) { return Ok(Some(next)); }
        // Only argument rows of identical SQL coalesce, leaving the original source intact.
        let remainder = self.writes.append_sql(next.writes)?;
        Ok(remainder.map(|writes| Self { writes, used: next.used }))
    }
}

impl SessionWrites<TxOp> {
    /// [`TxOp::bind_sql`] of the operation.
    pub(crate) fn bound_by(mut self, session: &Arc<SqlBinding>) -> Self { self.writes.bind_sql(session); self }

    pub(crate) fn single(self) -> SessionWrites<Vec<TxOp>> {
        SessionWrites { writes: vec![self.writes], used: self.used }
    }
}

impl Default for SessionWrites<Vec<TxOp>> {
    fn default() -> Self { Self { writes: Vec::new(), used: UseCheck::Parsed(RowUse::default()) } }
}

impl Extend<SessionWrites<TxOp>> for SessionWrites<Vec<TxOp>> {
    fn extend<I: IntoIterator<Item = SessionWrites<TxOp>>>(&mut self, operations: I) {
        let operations = operations.into_iter();
        self.writes.reserve(operations.size_hint().0);
        for operation in operations {
            self.used = match (self.used, operation.used) {
                (UseCheck::Parsed(a), UseCheck::Parsed(b)) => UseCheck::Parsed(a.and(b)),
                _ => UseCheck::Inspect,
            };
            self.writes.push(operation.writes);
        }
    }
}

/// Binds a write as it is prepared, with every table that its names reached, whichever front end asks. What is wrong with the
/// statement is its first answer. A catalog that cannot be read is an error of the preparation, because nobody can say what
/// the names meant.
fn bind_write(
    parsed: ParsedStatement<'_>, context: QueryBinding<'_>, options: &PrepareOptions,
) -> Result<(Result<PreparedStatement>, Vec<(rtdb_storage_encoding::id::TableRef, bool)>)> {
    let recording = RecordingCatalog::new(context.catalog);
    let bound = parsed.bind(&recording, options);
    let lookups = recording.finish();
    match (statement_step::bind_write_outcome(lookups.is_some(), bound.is_ok()), lookups, bound) {
        (BindWriteOutcome::RecordTables, Some(lookups), bound) => {
            let tables = lookups.reached_tables(bound.is_ok());
            Ok((bound, tables))
        }
        (BindWriteOutcome::PropagateBindError, _, Err(unread)) => Err(unread),
        _ => Err(Anomaly::from_code(rtdb_plan::errors::NAME_RESOLUTION, "A table that the write names could not be read")),
    }
}

/// An immutable SQL preparation; each query execution binds against its supplied snapshot.
/// Session access checks and read-basis capture precede this API and remain the caller's obligation.
#[derive(Clone)]
pub struct PreparedSql {
    data: Arc<PreparedData>,
    shared_plans: Weak<SharedPlans>,
    decimal_parameter_layout: DecimalParameterLayout,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DecimalParameterLayout {
    Declared,
    Bound,
}

fn deep<T>(source: &str, prepare: impl FnOnce() -> T) -> T {
    if statement_step::needs_deep_stack(source.len()) {
        stacker::grow(64 << 20, prepare)
    } else {
        stacker::maybe_grow(512 << 10, 8 << 20, prepare)
    }
}

#[cfg(test)]
#[test]
fn statement_options_keep_control_admission_until_drop() {
    let memory = MemoryBudget::new(1 << 20);
    let options = StatementOptions::with_search_path(vec!["other".into()]);
    assert!(options.parse_control("SELECT 1", &memory).unwrap().is_none());
    assert_eq!(memory.used_bytes(), 0);

    let control = options.parse_control("SHOW timezone", &memory).unwrap().unwrap();
    assert!(control.statement().is_show());
    assert!(memory.used_bytes() > 0);
    drop(control);
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(options.into_search_path(), ["other"]);
}

#[cfg(test)]
mod stack_tests {
    #[test]
    fn short_sql_preparation_checks_the_callers_remaining_stack() {
        stacker::grow(128 << 10, || {
            super::deep("SELECT 1", || assert!(stacker::remaining_stack().unwrap() > 512 << 10));
        });
    }
}

impl PreparedSql {
    pub fn prepare(source: &str, context: &Arc<QueryContext>, options: PrepareOptions) -> Result<Self> {
        Self::prepare_with_cache(source, context, options, None)
    }

    pub fn prepare_with_cache(
        source: &str, context: &Arc<QueryContext>, options: PrepareOptions,
        plans: Option<&Arc<SharedPlans>>,
    ) -> Result<Self> {
        Self::prepare_bound(source, context.binding(), options, plans)
    }

    fn prepare_bound(
        source: &str, context: QueryBinding<'_>, mut options: PrepareOptions,
        plans: Option<&Arc<SharedPlans>>,
    ) -> Result<Self> {
        let source_reservation = admit_source(source, context, &mut options)?;
        with_read_syntax(source, context, plans, || one_statement(source, context.memory), |parsed| {
            match parsed {
                Ok(parsed) => deep(source, || Self::prepare_parsed(parsed, context, options, &[], false, false, source_reservation, plans)),
                Err(error) => {
                    drop(source_reservation);
                    Err(statement_syntax_error(source, error, context.memory))
                }
            }
        })
    }

    pub fn prepare_typed(
        source: &str,
        context: &Arc<QueryContext>,
        search_path: Vec<String>,
        parameter_hints: &[Option<LogicalType>],
        resolve_result_schema: bool,
    ) -> Result<Self> {
        Self::prepare_typed_with_cache(source, context, search_path, parameter_hints, resolve_result_schema, None)
    }

    /// Parameter hints are frontend-neutral `LogicalType`s; `None` leaves a parameter untyped (dynamic).
    pub fn prepare_typed_with_cache(
        source: &str,
        context: &Arc<QueryContext>,
        search_path: Vec<String>,
        parameter_hints: &[Option<LogicalType>],
        resolve_result_schema: bool,
        plans: Option<&Arc<SharedPlans>>,
    ) -> Result<Self> {
        Self::prepare_typed_bound(source, context.binding(), search_path, parameter_hints, resolve_result_schema, plans)
    }

    pub(crate) fn prepare_typed_bound(
        source: &str,
        context: QueryBinding<'_>,
        search_path: Vec<String>,
        parameter_hints: &[Option<LogicalType>],
        resolve_result_schema: bool,
        plans: Option<&Arc<SharedPlans>>,
    ) -> Result<Self> {
        let parse = || {
            let syntax = rtdb_sql::parse_syntax_in(source, context.memory)?;
            exactly_one_statement(syntax.resolve_in(&rtdb_xtql::Xtql, context.memory)?)
        };
        with_read_syntax(source, context, plans, parse, |parsed| {
            Self::prepare_typed_parsed(parsed?, context, search_path, parameter_hints, resolve_result_schema, plans)
        })
    }

    pub fn prepare_typed_syntax(
        syntax: StatementSyntaxBatch<'_>,
        context: &Arc<QueryContext>,
        search_path: Vec<String>,
        parameter_hints: &[Option<LogicalType>],
        resolve_result_schema: bool,
    ) -> Result<Self> {
        let context = context.binding();
        let parsed = exactly_one_statement(syntax.resolve_in(&rtdb_xtql::Xtql, context.memory)?)?;
        Self::prepare_typed_parsed(parsed, context, search_path, parameter_hints, resolve_result_schema, None)
    }

    pub(crate) fn prepare_typed_statement(
        syntax: DeferredStatementSyntax<'_>,
        context: QueryBinding<'_>,
        search_path: Vec<String>,
        parameter_hints: &[Option<LogicalType>],
        resolve_result_schema: bool,
        plans: Option<&Arc<SharedPlans>>,
    ) -> Result<Self> {
        let parsed = syntax.resolve_in(&rtdb_xtql::Xtql, context.memory)?;
        let candidate = plans.filter(|plans| plans.can_keep_read_syntax(&parsed)).map(|_| parsed.clone());
        let prepared = Self::prepare_typed_parsed(parsed, context, search_path, parameter_hints, resolve_result_schema, plans)?;
        if let (Some(plans), Some(candidate)) = (plans, candidate) {
            plans.remember_read_syntax(&candidate);
        }
        Ok(prepared)
    }

    pub(crate) fn prepare_cached_read_bound(
        cached: &crate::CachedSqlRead,
        context: QueryBinding<'_>,
        search_path: Vec<String>,
        parameter_hints: &[Option<LogicalType>],
        resolve_result_schema: bool,
        plans: Option<&Arc<SharedPlans>>,
    ) -> Result<Self> {
        let parsed = cached.0.parsed_in(context.memory);
        Self::prepare_typed_parsed(parsed, context, search_path, parameter_hints, resolve_result_schema, plans)
    }

    fn prepare_typed_parsed(
        parsed: ParsedStatement<'_>,
        context: QueryBinding<'_>,
        search_path: Vec<String>,
        parameter_hints: &[Option<LogicalType>],
        resolve_result_schema: bool,
        plans: Option<&Arc<SharedPlans>>,
    ) -> Result<Self> {
        let source = parsed.source();
        deep(source, || {
            Self::prepare_typed_parsed_at(parsed, context, search_path, parameter_hints, resolve_result_schema, plans)
        })
    }

    fn prepare_typed_parsed_at(
        parsed: ParsedStatement<'_>,
        context: QueryBinding<'_>,
        search_path: Vec<String>,
        parameter_hints: &[Option<LogicalType>],
        resolve_result_schema: bool,
        plans: Option<&Arc<SharedPlans>>,
    ) -> Result<Self> {
        let source = parsed.source();
        let mut options = PrepareOptions {
            search_path, parameter_types: Default::default(),
            default_timezone: context.timezone.to_owned(), generate_series_end_exclusive: context.generate_series_end_exclusive,
        };
        if statement_step::typed_prepare_skips_hints(parsed.kind() == StatementKind::Dml, parsed.has_returning()) {
            let source_reservation = admit_source(source, context, &mut options)?;
            return Self::prepare_parsed(parsed, context, options, &[], false, parameter_hints.is_empty(), source_reservation, plans);
        }
        let count = parsed.parameter_count();
        let reserve_bytes = statement_step::parameter_reserve_base_bytes(count).ok_or_else(size_error)?;
        let _parameters = context.memory.reserve(reserve_bytes)?;
        let untyped = populate_typed_parameter_hints(count, parameter_hints, resolve_result_schema, &mut options);
        let source_reservation = admit_source(source, context, &mut options)?;
        Self::prepare_parsed(parsed, context, options, &untyped, resolve_result_schema, parameter_hints.is_empty(), source_reservation, plans)
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_parsed(
        parsed: ParsedStatement<'_>, context: QueryBinding<'_>, options: PrepareOptions, untyped: &[usize],
        resolve_result_schema: bool, dml_notices: bool, source_reservation: Arc<MemoryReservation>, plans: Option<&Arc<SharedPlans>>,
    ) -> Result<Self> {
        let source = parsed.source();
        let count = parsed.parameter_count();
        let ordered_index_command_tag = parsed.ordered_index_command_tag();
        let shareable = statement_step::statement_is_shareable(parsed.kind() == StatementKind::Query, parsed.is_explain());
        let plans = plans.filter(|_| shareable);
        let snapshot_selector = parsed.snapshot_selector()?;
        let (mut parameters, _param_charge) = reserve_declared_parameters(count, &options, context.memory)?;
        let parts = match parsed.kind() {
            StatementKind::Dml => {
                let used = parsed.row_use();
                let (returning, notices, tables) = bind_dml_parts(parsed, context, &options, &mut parameters, dml_notices)?;
                PreparedParts { notices, result: PreparedResult::Dml { returning, used }, tables, cached: None }
            }
            StatementKind::Query => prepare_query_result(source, parsed, context, &options, &mut parameters, resolve_result_schema, plans)?,
            StatementKind::Session => return Err(session_statement(source, &options, context.memory)),
        };
        let described = (ordered_index_command_tag, snapshot_selector, shareable);
        Self::hold_parts(source, options, untyped, parameters, parts, described, source_reservation, plans)
    }

    /// Exchanges the charge of the source for that of everything which the preparation retains.
    #[allow(clippy::too_many_arguments)]
    fn hold_parts(
        source: &str, mut options: PrepareOptions, untyped: &[usize], parameters: Vec<LogicalType>, parts: PreparedParts,
        (ordered_index_command_tag, snapshot_selector, shareable): (Option<&'static str>, rtdb_plan::QuerySettings, bool),
        source_reservation: Arc<MemoryReservation>, plans: Option<&Arc<SharedPlans>>,
    ) -> Result<Self> {
        let PreparedParts { notices, result, tables, cached } = parts;
        for index in untyped { options.parameter_types.remove(index); }
        let source = source.to_owned();
        let reservation = reserve_prepared_data(&source, &options, &parameters, &notices, &result, &snapshot_selector, &tables, source_reservation.budget())?;
        drop(source_reservation);
        Ok(Self {
            data: Arc::new(PreparedData { source, options, parameters, notices, ordered_index_command_tag, snapshot_selector, result, tables, shareable, _reservation: reservation, plan: parking_lot::Mutex::new(cached) }),
            shared_plans: plans.map_or_else(Weak::new, Arc::downgrade),
            decimal_parameter_layout: DecimalParameterLayout::Declared,
        })
    }

    /// Selects the cache for a reused statement's next rebind, even when its plan was prepared in another read scope.
    pub fn with_plan_cache(mut self, plans: Option<&Arc<SharedPlans>>) -> Self {
        self.shared_plans = plans.filter(|_| self.data.shareable).map_or_else(Weak::new, Arc::downgrade);
        self
    }

    /// Lets a protocol declare the decimal family at preparation and supply its layout at binding.
    pub fn with_runtime_decimal_layout(mut self) -> Self {
        self.decimal_parameter_layout = DecimalParameterLayout::Bound;
        self
    }

    fn binding_parameter_type<'a>(&self, declared: &'a LogicalType, argument: &'a LogicalType) -> &'a LogicalType {
        let is_decimal = |ty: &LogicalType| {
            let ty = match ty { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
            matches!(ty, LogicalType::Scalar(ScalarType::Decimal { .. }))
        };
        if statement_step::uses_bound_decimal_layout(
            self.decimal_parameter_layout == DecimalParameterLayout::Bound,
            is_decimal(declared),
            is_decimal(argument),
        ) {
            argument
        } else {
            declared
        }
    }

    pub fn search_path(&self) -> &[String] { &self.data.options.search_path }
    pub fn source(&self) -> &str { &self.data.source }
    pub fn parameter_count(&self) -> usize { self.data.parameters.len() }
    pub fn parameter_types(&self) -> &[LogicalType] { &self.data.parameters }
    /// Planning warnings in source traversal order; repeated occurrences are retained.
    /// Execution-time rebinding does not append warnings to this immutable preparation.
    pub fn notices(&self) -> &[SqlNotice] { &self.data.notices }
    pub fn ordered_index_command_tag(&self) -> Option<&'static str> { self.data.ordered_index_command_tag }
    pub fn selects_read_settings(&self) -> bool { self.data.snapshot_selector.snapshot_token.is_some() }
    pub fn supports_iid_scan_confinement(&self) -> bool {
        self.data.result.confines_iid_scan()
    }
    pub fn is_dml(&self) -> bool { self.data.result.is_dml() }
    pub fn prepared_schema(&self) -> Option<&Schema> {
        self.data.result.schema()
    }

    /// ADBC parameters are positional, have empty field names, and publish unknown nullable types.
    pub fn parameter_schema(&self) -> Result<Schema> {
        Schema::new((0..self.parameter_count()).map(|index| Ok(Field { id: ColumnId(u32::try_from(index).map_err(|_| size_error())?), name: String::new(), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Null })).collect::<Result<_>>()?)
    }

    /// Returns the current Arrow signature from supplied physical parameter fields without opening vectors.
    pub fn result_schema(&self, context: &Arc<QueryContext>, argument_types: &[LogicalType]) -> Result<Arc<RuntimeSchema>> {
        self.result_schema_bound(context.binding(), argument_types)
    }

    pub(crate) fn result_schema_bound(&self, binding: QueryBinding<'_>, argument_types: &[LogicalType]) -> Result<Arc<RuntimeSchema>> {
        deep(self.source(), || self.rebind(binding, argument_types, false))?.result_schema(binding)
    }

    pub async fn open_query(&self, context: Arc<QueryContext>, arguments: Vec<Value>) -> Result<QueryCursor> {
        self.open_query_with_claims(context, arguments, None).await
    }

    pub(crate) async fn open_query_with_claims(
        &self,
        read: impl ReadExecution,
        arguments: Vec<Value>,
        claim_reads: Option<&rtdb_domain::claim::reads::ClaimReads>,
    ) -> Result<QueryCursor> {
        let bound = arguments.iter().try_fold(1024usize, |bytes, value| bytes.checked_add(value.retained_bytes()?.checked_mul(8).ok_or_else(size_error)?).ok_or_else(size_error))?;
        let _types = read.binding().memory.reserve(bound)?;
        let types = arguments.iter().map(Value::logical_type).collect::<Vec<_>>();
        self.open_query_batches(read, arguments, &types, false, false, claim_reads).await.map(|(cursor, _)| cursor)
    }

    /// Opens one argument row using its vector field types, preserving typed nulls and empty containers.
    /// Unsigned storage types and values enter execution at the corresponding signed width, and a value that this width
    /// cannot hold is refused.
    pub async fn open_query_typed(&self, context: Arc<QueryContext>, arguments: Vec<Value>, types: &[LogicalType]) -> Result<QueryCursor> {
        self.open_query_batches(context, arguments, types, false, false, None).await.map(|(cursor, _)| cursor)
    }

    /// Opens Arrow batches directly for a client that consumes Arrow.
    pub async fn open_query_columns_typed(&self, context: Arc<QueryContext>, arguments: Vec<Value>, types: &[LogicalType]) -> Result<QueryCursor> {
        self.open_query_columns_typed_with_claims(context, arguments, types, None).await
    }

    pub(crate) async fn open_query_columns_typed_with_claims(
        &self,
        read: impl ReadExecution,
        arguments: Vec<Value>,
        types: &[LogicalType],
        claim_reads: Option<&rtdb_domain::claim::reads::ClaimReads>,
    ) -> Result<QueryCursor> {
        self.open_query_batches(read, arguments, types, true, false, claim_reads).await.map(|(cursor, _)| cursor)
    }

    pub(crate) async fn open_tracked_query_columns(
        &self, read: QueryAdmission, arguments: Vec<Value>, types: &[LogicalType],
        claim_reads: Option<&rtdb_domain::claim::reads::ClaimReads>,
    ) -> Result<(QueryCursor, rtdb_domain::claim::footprint::ClaimFootprint)> {
        self.open_query_batches(read, arguments, types, true, true, claim_reads).await
    }

    pub async fn try_open_query_arrow(&self, context: Arc<QueryContext>, arguments: &FundedBatch, types: &[LogicalType]) -> Result<Option<QueryCursor>> {
        self.try_open_query_arrow_with_claims(context, arguments, types, None).await
    }

    pub(crate) async fn try_open_query_arrow_with_claims(
        &self,
        read: impl ReadExecution,
        arguments: &FundedBatch,
        types: &[LogicalType],
        claim_reads: Option<&rtdb_domain::claim::reads::ClaimReads>,
    ) -> Result<Option<QueryCursor>> {
        if arguments.as_record_batch().num_rows() == 0 { return Ok(None); }
        self.open_arrow(read, arguments, types, true, None, claim_reads).await.map(Some)
    }

    pub(crate) async fn open_tracked_query_arrow(
        &self, read: QueryAdmission, arguments: &FundedBatch, types: &[LogicalType],
        claim_reads: Option<&rtdb_domain::claim::reads::ClaimReads>,
    ) -> Result<(QueryCursor, rtdb_domain::claim::footprint::ClaimFootprint)> {
        let mut footprint = Default::default();
        let cursor = self.open_arrow(read, arguments, types, true, Some(&mut footprint), claim_reads).await?;
        Ok((cursor, footprint))
    }

    pub(crate) async fn open_query_arrow_rows_with_claims(
        &self,
        read: impl ReadExecution,
        arguments: &FundedBatch,
        types: &[LogicalType],
        claim_reads: Option<&rtdb_domain::claim::reads::ClaimReads>,
    ) -> Result<QueryCursor> {
        self.open_arrow(read, arguments, types, false, None, claim_reads).await
    }

    async fn open_arrow(
        &self,
        read: impl ReadExecution,
        arguments: &FundedBatch,
        types: &[LogicalType],
        columnar: bool,
        claim: Option<&mut rtdb_domain::claim::footprint::ClaimFootprint>,
        claim_reads: Option<&rtdb_domain::claim::reads::ClaimReads>,
    ) -> Result<QueryCursor> {
        let binding = read.binding();
        let arguments = self.validate_and_cast_arrow(arguments, types, binding)?;
        let query = deep(self.source(), || self.rebind(binding, types, true))?;
        let settings = arrow_execution_settings(&read, query.settings(), &arguments)?;
        let context = read.start(settings)?.as_one_read();
        let ended = Arc::clone(&context);
        if let Some(reads) = claim_reads {
            reads.record(query.transaction_claim_footprint_arrow(&context, &arguments, 0, types)?);
        }
        record_prepare_notices(&context, claim.is_some(), self.notices());
        let fast = statement_step::parameter_projection_fast_path(
            columnar, claim.is_some(), self.data.options.parameter_types.is_empty(), query.is_parameter_projection(),
        );
        if fast && let Some(cursor) = query.execute_parameter_projection(Arc::clone(&context), &arguments, types).await.map_err(|error| ended.ended_by(error))? {
            return Ok(cursor);
        }
        finish_arrow_query(&query, context, ended, arguments, types, columnar, claim).await
    }

    fn validate_and_cast_arrow(&self, arguments: &FundedBatch, types: &[LogicalType], binding: QueryBinding<'_>) -> Result<FundedBatch> {
        if !statement_step::argument_count_matches(arguments.as_record_batch().num_columns(), self.parameter_count()) {
            return Err(parameter_error("Argument count differs from the prepared statement"));
        }
        rtdb_columnar::arguments::require_one_row(arguments.num_rows())?;
        self.cast_arrow_arguments(arguments.clone(), types, binding)
    }

    fn cast_arrow_arguments(&self, arguments: FundedBatch, types: &[LogicalType], binding: QueryBinding<'_>) -> Result<FundedBatch> {
        let mut replacement = None;
        for (&index, declared) in &self.data.options.parameter_types {
            let source = types.get(index).ok_or_else(|| parameter_error("Parameter field count differs from the prepared statement"))?;
            let target = rtdb_columnar::execution_type(self.binding_parameter_type(declared, source));
            if rtdb_columnar::execution_type(source).maybe() == target.clone().maybe() { continue; }
            self.cast_one_arrow_argument(index, source, &target, &arguments, binding, &mut replacement)?;
        }
        let Some((fields, pending, _setup)) = replacement else { return Ok(arguments); };
        finalize_cast_arrow_batch(&arguments, fields, pending, binding.memory)
    }

    fn cast_one_arrow_argument(
        &self, index: usize, source: &LogicalType, target: &LogicalType, arguments: &FundedBatch,
        binding: QueryBinding<'_>, replacement: &mut Option<CastReplacement>,
    ) -> Result<()> {
        let missing = || parameter_error("Argument count differs from the prepared statement");
        let batch = arguments.as_record_batch();
        let array = batch.column(index);
        let field = batch.schema_ref().field(index);
        let backing = arguments.columns().get(index).ok_or_else(missing)?.sole_adopted_reservation().filter(|lease| lease.backing().is_empty());
        let cell = rtdb_columnar::ArrowCell { field, array: array.as_ref(), row: 0 };
        if cell.is_null()? { return Ok(()); }
        let (fields, pending, setup) = ensure_cast_replacement(replacement, batch, self.data.options.parameter_types.len(), binding.memory)?;
        let allocation = setup.scratch();
        let (new_field, cast) = cast_arrow_cell(cell, source, target, backing, binding, allocation)?;
        *fields.get_mut(index).ok_or_else(missing)? = Arc::new(new_field);
        pending.push((index, cast));
        Ok(())
    }

    /// Uses the first Arrow parameter row directly when the query only projects parameters.
    pub async fn try_open_parameter_projection(&self, context: Arc<QueryContext>, arguments: &FundedBatch, types: &[LogicalType]) -> Result<Option<QueryCursor>> {
        if !statement_step::try_param_projection_eligible(
            self.data.result.projects_parameters(),
            self.data.options.parameter_types.is_empty(),
            arguments.as_record_batch().num_rows(),
            types.len(),
            self.parameter_count(),
        ) {
            return Ok(None);
        }
        let query = deep(self.source(), || self.bind(&context, types, true))?;
        query.execute_parameter_projection(context, arguments, types).await
    }

    async fn open_query_batches(
        &self,
        read: impl ReadExecution,
        mut arguments: Vec<Value>,
        types: &[LogicalType],
        columnar: bool,
        track: bool,
        claim_reads: Option<&rtdb_domain::claim::reads::ClaimReads>,
    ) -> Result<(QueryCursor, rtdb_domain::claim::footprint::ClaimFootprint)> {
        let binding = read.binding();
        self.validate_and_cast_values(&mut arguments, types, binding.timezone)?;
        let query = deep(self.source(), || self.rebind(binding, types, true))?;
        let settings = crate::statement_settings::execution_settings(
            query.settings(), rtdb_eval::Parameters::Values(&arguments), binding.timezone, read.clock(), read.snapshot_token(),
        )?;
        let context = read.start(settings)?.as_one_read();
        let ended = Arc::clone(&context);
        if let Some(reads) = claim_reads {
            reads.record(query.transaction_claim_footprint(&context, rtdb_eval::Parameters::Values(&arguments)));
        }
        finish_value_query(&query, context, ended, arguments, columnar, track, self.notices()).await
    }

    fn validate_and_cast_values(&self, arguments: &mut [Value], types: &[LogicalType], timezone: &str) -> Result<()> {
        if !statement_step::argument_count_matches(arguments.len(), self.parameter_count()) {
            return Err(parameter_error("Argument count differs from the prepared statement"));
        }
        self.admit_and_cast_value_arguments(arguments, types, timezone)
    }

    fn admit_and_cast_value_arguments(&self, arguments: &mut [Value], types: &[LogicalType], timezone: &str) -> Result<()> {
        rtdb_storage_encoding::client_input::validate_client_parameters(arguments)?;
        arguments.iter_mut().try_for_each(rtdb_columnar::admit_execution_value)?;
        for (index, declared) in &self.data.options.parameter_types {
            let argument = types.get(*index).map_or(declared, |t| t);
            let target = rtdb_columnar::execution_type(self.binding_parameter_type(declared, argument));
            let value = arguments.get_mut(*index).ok_or_else(|| parameter_error("Argument count differs from the prepared statement"))?;
            *value = rtdb_lang::cast_sql(value, &target, timezone)?;
        }
        Ok(())
    }

    /// Preserves absent arguments and an explicitly empty argument batch as distinct source operations.
    /// SQL argument-width validation belongs to submission and transaction resolution.
    /// The transaction binds it again, by the search path and to the tables of this preparation, in `timezone`, the zone of the
    /// session when it runs.
    pub fn dml_operation(&self, arguments: Option<SqlArguments>, timezone: &str) -> Result<TxOp> {
        self.scheduled_dml(arguments, timezone).map(SessionWrites::into_inner)
    }

    pub(crate) fn scheduled_dml(&self, arguments: Option<SqlArguments>, timezone: &str) -> Result<SessionWrites<TxOp>> {
        let Some(used) = self.data.result.row_use() else { return Err(kind_error()); };
        Ok(SessionWrites {
            writes: TxOp::bound_sql(self.data.source.clone(), arguments, Arc::new(SqlBinding {
                search_path: self.data.options.search_path.clone(), timezone: timezone.to_owned(), tables: self.data.tables.clone(),
            })),
            used: UseCheck::Parsed(*used),
        })
    }

    pub(crate) fn bind(&self, context: &Arc<QueryContext>, argument_types: &[LogicalType], execution: bool) -> Result<PreparedQuery> {
        self.rebind(context.binding(), argument_types, execution)
    }

    fn rebind(&self, context: QueryBinding<'_>, argument_types: &[LogicalType], execution: bool) -> Result<PreparedQuery> {
        context.check_cancelled()?;
        self.require_rebind(argument_types.len())?;
        let mut span = context.start_preparation_span("rtdb.query.prepare.rebind");
        if let Some(span) = span.as_mut() { span.attribute("rebind.execution", TraceValue::Boolean(execution)); }
        if let Some(query) = self.try_reuse_cached_plan(context, argument_types, execution, span.as_deref_mut())? {
            return Ok(query);
        }
        let options = self.bound_options(context.timezone, argument_types, execution);
        self.plan_rebind(context, &options, span.as_deref_mut())
    }

    fn require_rebind(&self, arguments: usize) -> Result<()> {
        match rebinds(self.is_dml(), arguments, self.parameter_count()) {
            Rebinds::NoQuery => Err(kind_error()),
            Rebinds::OtherCount => Err(parameter_error("Parameter field count differs from the prepared statement")),
            Rebinds::Binds => Ok(()),
        }
    }

    /// Plans through the node's cache, or for this statement alone where the cache keeps no plan of it.
    fn plan_rebind(
        &self, context: QueryBinding<'_>, options: &PrepareOptions, mut span: Option<&mut (dyn rtdb_observe::TraceSpan + 'static)>,
    ) -> Result<PreparedQuery> {
        let plans = self.shared_plans.upgrade();
        let syntax = std::cell::OnceCell::new();
        let prepare = |catalog: &dyn Catalog, memory: &Arc<MemoryBudget>| {
            let cached = syntax.get_or_init(|| plans.as_ref().and_then(|plans| plans.read_syntax(self.source())));
            let parsed = match cached {
                Some(syntax) => syntax.parsed_in(memory),
                None => parse_read(context, || one_statement(self.source(), memory))?,
            };
            bind_read(context, || parsed.bind(catalog, options))
        };
        if let Some(query) = self.rebind_via_shared_plan(context, options, plans.as_deref(), &prepare, span.as_deref_mut())? {
            return Ok(query);
        }
        self.rebind_local_plan(context, options, &prepare, span)
    }

    fn try_reuse_cached_plan(
        &self, context: QueryBinding<'_>, argument_types: &[LogicalType], execution: bool,
        span: Option<&mut (dyn rtdb_observe::TraceSpan + 'static)>,
    ) -> Result<Option<PreparedQuery>> {
        let cached = self.data.plan.lock().as_ref()
            .filter(|plan| self.binds_to(&plan.options, context.timezone, argument_types, execution))
            .and_then(|plan| plan.plan.acquire());
        if let Some(cached) = cached && let Some(query) = cached.reuse(context)? {
            tell_rebind_path(span, "statement");
            return Ok(Some(query));
        }
        Ok(None)
    }

    fn rebind_via_shared_plan(
        &self, context: QueryBinding<'_>, options: &PrepareOptions, plans: Option<&SharedPlans>,
        prepare: &impl Fn(&dyn Catalog, &Arc<MemoryBudget>) -> Result<PreparedStatement>,
        span: Option<&mut (dyn rtdb_observe::TraceSpan + 'static)>,
    ) -> Result<Option<PreparedQuery>> {
        let mut replanned = false;
        let Some(shared) = shared_plan(self.source(), context, options, plans, |catalog, memory| {
            replanned = true;
            prepare(catalog, memory)
        })? else { return Ok(None); };
        if let Some(span) = span {
            let path = match statement_step::rebind_shared_path(replanned) {
                RebindSharedPath::SharedReplan => "shared_replan",
                RebindSharedPath::SharedHit => "shared_hit",
            };
            span.attribute("rebind.path", TraceValue::Text(path));
        }
        let query = shared.query.recharged(context.memory)?;
        *self.data.plan.lock() = Some(CachedPlan { options: options.clone(), plan: KeptPlan::Shared(Arc::downgrade(&shared)) });
        Ok(Some(query))
    }

    fn rebind_local_plan(
        &self, context: QueryBinding<'_>, options: &PrepareOptions,
        prepare: &impl Fn(&dyn Catalog, &Arc<MemoryBudget>) -> Result<PreparedStatement>,
        span: Option<&mut (dyn rtdb_observe::TraceSpan + 'static)>,
    ) -> Result<PreparedQuery> {
        tell_rebind_path(span, "local");
        let budget = self.data._reservation.budget();
        let (kept, lookups) = match plan_recorded(context, prepare, budget) {
            Err(error) if plans_in_the_query(error.is_memory_exhausted(), Arc::ptr_eq(budget, context.memory)) => {
                return Ok(plan_recorded(context, prepare, context.memory)?.0);
            }
            result => result?,
        };
        let query = kept.recharged(context.memory)?;
        if let Some(lookups) = lookups {
            *self.data.plan.lock() = Some(CachedPlan { options: options.clone(), plan: KeptPlan::Own { lookups: Arc::new(lookups), query: kept } });
        }
        Ok(query)
    }

    /// The options a query binds with, including each parameter's bound layout and execution type.
    fn bound_options(&self, timezone: &str, argument_types: &[LogicalType], execution: bool) -> PrepareOptions {
        let mut options = self.data.options.clone();
        timezone.clone_into(&mut options.default_timezone);
        for (index, argument) in argument_types.iter().enumerate() {
            let ty = self.data.options.parameter_types.get(&index)
                .map_or(argument, |declared| self.binding_parameter_type(declared, argument));
            options.parameter_types.insert(index, if execution { rtdb_columnar::execution_type(ty) } else { ty.clone() });
        }
        options
    }

    /// Whether `bound` equals `bound_options(timezone, argument_types, execution)`, without building those.
    fn binds_to(&self, bound: &PrepareOptions, timezone: &str, argument_types: &[LogicalType], execution: bool) -> bool {
        let prepared = &self.data.options;
        let undeclared = (0..argument_types.len()).filter(|index| !prepared.parameter_types.contains_key(index)).count();
        if !statement_step::binds_to_header_matches(
            bound.search_path == prepared.search_path,
            bound.default_timezone == timezone,
            bound.generate_series_end_exclusive == prepared.generate_series_end_exclusive,
            prepared.parameter_types.len(),
            undeclared,
            bound.parameter_types.len(),
        ) {
            return false;
        }
        self.binds_to_parameter_types(&bound.parameter_types, argument_types, execution)
    }

    fn binds_to_parameter_types(
        &self, bound_params: &std::collections::BTreeMap<usize, LogicalType>, argument_types: &[LogicalType], execution: bool,
    ) -> bool {
        let prepared = &self.data.options;
        bound_params.iter().all(|(index, bound)| argument_types.get(*index).is_some_and(|argument| {
            let ty = prepared.parameter_types.get(index)
                .map_or(argument, |declared| self.binding_parameter_type(declared, argument));
            let expected = if execution { rtdb_columnar::execution_type(ty) } else { ty.clone() };
            expected == *bound
        }))
    }
}

fn tell_rebind_path(span: Option<&mut (dyn rtdb_observe::TraceSpan + 'static)>, path: &'static str) {
    if let Some(span) = span { span.attribute("rebind.path", TraceValue::Text(path)); }
}

/// Plans in `memory` and answers what the planning read, where the catalog could record it.
fn plan_recorded(
    context: QueryBinding<'_>, prepare: &impl Fn(&dyn Catalog, &Arc<MemoryBudget>) -> Result<PreparedStatement>, memory: &Arc<MemoryBudget>,
) -> Result<(PreparedQuery, Option<CatalogLookups>)> {
    let recording = RecordingCatalog::new(context.catalog);
    let prepared = prepare(&recording, memory)?;
    let query = optimize_read(prepared, context, memory)?;
    Ok((query, recording.finish()))
}

struct PreparedParts {
    notices: Vec<SqlNotice>,
    result: PreparedResult,
    tables: Vec<(rtdb_storage_encoding::id::TableRef, bool)>,
    cached: Option<CachedPlan>,
}

fn populate_typed_parameter_hints(
    count: usize, parameter_hints: &[Option<LogicalType>], resolve_result_schema: bool, options: &mut PrepareOptions,
) -> Vec<usize> {
    let mut untyped = Vec::new();
    for index in 0..count {
        let hint = parameter_hints.get(index).and_then(|h| h.as_ref());
        if declare_hint(index, hint, resolve_result_schema, options) { untyped.push(index); }
    }
    untyped
}

/// Declares the type of one parameter, and answers whether it stands in for a type that the client did not give.
fn declare_hint(index: usize, hint: Option<&LogicalType>, resolve_result_schema: bool, options: &mut PrepareOptions) -> bool {
    match (statement_step::typed_hint_action(hint.is_some(), resolve_result_schema), hint) {
        (TypedHintAction::InsertDeclared, Some(ty)) => { options.parameter_types.insert(index, ty.clone().maybe()); false }
        (TypedHintAction::InsertUtf8Untyped, _) => { options.parameter_types.insert(index, LogicalType::Scalar(ScalarType::Utf8).maybe()); true }
        (TypedHintAction::InsertDeclared, None) | (TypedHintAction::LeaveUndeclared, _) => false,
    }
}

fn reserve_declared_parameters(
    count: usize, options: &PrepareOptions, memory: &Arc<MemoryBudget>,
) -> Result<(Vec<LogicalType>, Arc<MemoryReservation>)> {
    if options.parameter_types.keys().any(|index| *index >= count) {
        return Err(parameter_error("Declared parameter lies outside the statement"));
    }
    let base = statement_step::parameter_reserve_base_bytes(count).ok_or_else(size_error)?;
    let parameter_bytes = options.parameter_types.values().try_fold(base, |bytes, ty| bytes.checked_add(ty.retained_bytes()?).ok_or_else(size_error))?;
    let charge = memory.reserve(parameter_bytes)?;
    let parameters = (0..count).map(|index| options.parameter_types.get(&index).cloned().map_or(LogicalType::Null, |t| t)).collect();
    Ok((parameters, charge))
}

fn bind_dml_parts(
    parsed: ParsedStatement<'_>, context: QueryBinding<'_>, options: &PrepareOptions,
    parameters: &mut [LogicalType], dml_notices: bool,
) -> Result<(Option<Schema>, Vec<SqlNotice>, Vec<(rtdb_storage_encoding::id::TableRef, bool)>)> {
    let told = statement_step::dml_collects_returning(dml_notices, parsed.has_returning());
    let (bound, tables) = bind_write(parsed, context, options)?;
    if !told { return Ok((None, Vec::new(), tables)); }
    let prepared = bound?;
    fill_undeclared_parameters(prepared.parameter_types, options, parameters);
    Ok((returned_schema(&prepared.statement), prepared.notices, tables))
}

fn fill_undeclared_parameters(
    bound: std::collections::BTreeMap<usize, LogicalType>, options: &PrepareOptions, parameters: &mut [LogicalType],
) {
    for (index, ty) in bound {
        if !options.parameter_types.contains_key(&index) && let Some(parameter) = parameters.get_mut(index) { *parameter = ty; }
    }
}

fn returned_schema(statement: &Statement) -> Option<Schema> {
    match statement { Statement::Dml(dml) => dml.returning().map(|output| output.schema.clone()), _ => None }
}

fn prepare_query_result(
    source: &str, parsed: ParsedStatement<'_>, context: QueryBinding<'_>, options: &PrepareOptions,
    parameters: &mut [LogicalType], resolve_result_schema: bool, plans: Option<&Arc<SharedPlans>>,
) -> Result<PreparedParts> {
    if let Some(plans) = plans { plans.record_read_preparation(); }
    let shared = shared_plan(source, context, options, plans.map(Arc::as_ref), |catalog, budget| {
        bind_read(context, || parsed.bind_in(catalog, options, budget))
    })?;
    let (query, inferred, notices, kept) = resolve_query_plan(parsed, context, options, shared)?;
    apply_inferred_parameters(&inferred, options, parameters)?;
    let schema = if resolve_result_schema { query.result_schema(context)?.schema().clone() } else { query.schema().clone() };
    let result = PreparedResult::Query {
        schema, parameter_projection: query.is_parameter_projection(), iid_scan_confinable: query.relation().supports_iid_scan_confinement(),
    };
    let cached = kept.map(|plan| CachedPlan { options: options.clone(), plan });
    Ok(PreparedParts { notices, result, tables: Vec::new(), cached })
}

type ResolvedPlan = (PreparedQuery, std::collections::BTreeMap<usize, LogicalType>, Vec<SqlNotice>, Option<KeptPlan<Weak<SharedPlan>>>);

fn resolve_query_plan(
    parsed: ParsedStatement<'_>, context: QueryBinding<'_>, options: &PrepareOptions, shared: Option<Arc<SharedPlan>>,
) -> Result<ResolvedPlan> {
    if let Some(shared) = shared {
        return Ok((shared.query.clone(), shared.parameter_types.clone(), shared.notices.clone(), Some(KeptPlan::Shared(Arc::downgrade(&shared)))));
    }
    let recording = RecordingCatalog::new(context.catalog);
    let prepared = bind_read(context, || parsed.bind(&recording, options))?;
    let inferred = prepared.parameter_types.clone();
    let notices = prepared.notices.clone();
    let query = optimize_read(prepared, context, context.memory)?;
    let kept = recording.finish().map(|lookups| KeptPlan::Own { lookups: Arc::new(lookups), query: query.clone() });
    Ok((query, inferred, notices, kept))
}

fn apply_inferred_parameters(
    inferred: &std::collections::BTreeMap<usize, LogicalType>, options: &PrepareOptions, parameters: &mut [LogicalType],
) -> Result<()> {
    for (index, ty) in inferred {
        if options.parameter_types.contains_key(index) { continue; }
        let parameter = parameters.get_mut(*index).ok_or_else(|| parameter_error("Inferred parameter lies outside the statement"))?;
        *parameter = ty.clone();
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn reserve_prepared_data(
    source: &String, options: &PrepareOptions, parameters: &Vec<LogicalType>, notices: &Vec<SqlNotice>,
    result: &PreparedResult, snapshot_selector: &rtdb_plan::QuerySettings,
    tables: &[(rtdb_storage_encoding::id::TableRef, bool)], memory: &Arc<MemoryBudget>,
) -> Result<Arc<MemoryReservation>> {
    let bytes = retained_bytes(source, options, parameters, notices, result)?
        .checked_add(snapshot_selector.retained_bytes()?).ok_or_else(size_error)?;
    let bytes = tables.iter().try_fold(bytes, |bytes, (table, _)| {
        statement_step::table_entry_retained_bytes(bytes, table.schema.capacity(), table.table.capacity())
    }).ok_or_else(size_error)?;
    memory.reserve(bytes)
}

enum CastColumn {
    Funded(rtdb_columnar::FundedColumn),
    Settle { array: arrow_array::ArrayRef, grant: Arc<MemoryReservation>, shared: bool },
}

type CastReplacement = (Vec<arrow_schema::FieldRef>, Vec<(usize, CastColumn)>, rtdb_budget::allocation::AllocationScope);

fn ensure_cast_replacement<'a>(
    replacement: &'a mut Option<CastReplacement>, batch: &arrow_array::RecordBatch, param_len: usize, memory: &Arc<MemoryBudget>,
) -> Result<&'a mut CastReplacement> {
    if replacement.is_none() {
        let slots = param_len.checked_mul(std::mem::size_of::<(usize, CastColumn)>())
            .and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
        let bound = rtdb_columnar::ipc::schema_translation_bound(batch.schema_ref())?.checked_add(slots).ok_or_else(size_error)?;
        let setup = rtdb_budget::allocation::AllocationScope::new(memory)?;
        setup.reserve(bound)?;
        *replacement = Some((batch.schema_ref().fields().to_vec(), Vec::with_capacity(param_len), setup));
    }
    replacement.as_mut().ok_or_else(size_error)
}

fn cast_arrow_cell(
    cell: rtdb_columnar::ArrowCell<'_>, source: &LogicalType, target: &LogicalType,
    backing: Option<&Arc<MemoryReservation>>, binding: QueryBinding<'_>, allocation: rtdb_budget::allocation::AllocationScope,
) -> Result<(arrow_schema::Field, CastColumn)> {
    if let Some(cast) = cast_arrow_float_list(cell, target, backing, &allocation)? {
        let grant = allocation.into_reservation()?.ok_or_else(grant_escaped)?;
        return Ok((cast.0, CastColumn::Settle { array: cast.1, grant, shared: cast.2 }));
    }
    if let Some((field, array)) = cast_arrow_integer(cell, source, target, &allocation)?
        .map_or_else(|| cast_arrow_timestamp(cell, source, target, binding.timezone, &allocation), |c| Ok(Some(c)))?
    {
        let grant = allocation.into_reservation()?.ok_or_else(grant_escaped)?;
        return Ok((field, CastColumn::Settle { array, grant, shared: false }));
    }
    cast_arrow_fallback(cell, source, target, binding, &allocation)
}

fn cast_arrow_float_list(
    cell: rtdb_columnar::ArrowCell<'_>, target: &LogicalType, backing: Option<&Arc<MemoryReservation>>,
    allocation: &rtdb_budget::allocation::AllocationScope,
) -> Result<Option<(arrow_schema::Field, arrow_array::ArrayRef, bool)>> {
    use arrow_array::ListArray;
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::DataType;

    let Some((element, child, shared)) = rtdb_lang::cast_bound_float_list(cell, target, allocation, backing)? else {
        return Ok(None);
    };
    let length = i32::try_from(child.len()).map_err(|_| Anomaly::from_code(rtdb_columnar::errors::LIST_OFFSET_OVERFLOW, "List children exceed i32 offsets"))?;
    allocation.reserve(cell.field.name().len().checked_add(1024).ok_or_else(size_error)?)?;
    let field = rtdb_columnar::to_field(cell.field.name(), &LogicalType::list(element))?;
    #[allow(clippy::unreachable, reason = "`to_field` gives a list type the Arrow type `List`.")]
    let DataType::List(item) = field.data_type() else { unreachable!("float list binding") };
    let array = ListArray::try_new(Arc::clone(item), OffsetBuffer::new(vec![0, length].into()), child, None).map_err(rtdb_columnar::arrow_error)?;
    Ok(Some((field, Arc::new(array), shared)))
}

fn cast_arrow_fallback(
    cell: rtdb_columnar::ArrowCell<'_>, source: &LogicalType, target: &LogicalType,
    binding: QueryBinding<'_>, allocation: &rtdb_budget::allocation::AllocationScope,
) -> Result<(arrow_schema::Field, CastColumn)> {
    allocation.reserve(rtdb_columnar::estimate_read_cell_bytes(cell.field, cell.array, 0)?)?;
    let value = rtdb_columnar::read_execution_value_as(source, cell.field, cell.array, 0)?;
    let value = rtdb_lang::cast_sql(&value, target, binding.timezone)?;
    allocation.reserve(value.retained_bytes()?)?;
    let logical = value.logical_type();
    let column = rtdb_columnar::copy_funded_column(&logical, std::slice::from_ref(&value), binding.memory)?;
    Ok((rtdb_columnar::to_field(cell.field.name(), &logical)?, CastColumn::Funded(column)))
}

fn finalize_cast_arrow_batch(
    arguments: &FundedBatch, fields: Vec<arrow_schema::FieldRef>,
    pending: Vec<(usize, CastColumn)>, memory: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    let batch = arguments.as_record_batch();
    let schema_bytes = fields.iter().try_fold(256usize, |bytes, field| field.size().checked_add(32).and_then(|s| bytes.checked_add(s)).ok_or_else(size_error))?;
    let schema_charge = memory.reserve(schema_bytes)?;
    let page_bytes = cast_batch_page_bytes(batch, &pending)?;
    let mut reservation = memory.reserve(page_bytes)?;
    let page = Arc::get_mut(&mut reservation).ok_or_else(grant_escaped)?;
    let columns = settle_cast_columns(arguments.columns(), pending, page)?;
    let batch = FundedBatch::from_columns(Arc::new(arrow_schema::Schema::new(fields)), columns, batch.num_rows())?;
    let retained = memory.reserve_with_backing(0, [reservation, schema_charge].into_iter())?;
    Ok(batch.with_schema_reservation(retained))
}

fn cast_batch_page_bytes(batch: &arrow_array::RecordBatch, pending: &[(usize, CastColumn)]) -> Result<usize> {
    let base = batch.num_columns().checked_mul(std::mem::size_of::<arrow_array::ArrayRef>())
        .and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
    batch.columns().iter().enumerate().try_fold(base, |bytes, (index, array)| {
        if pending.binary_search_by_key(&index, |(position, ..)| *position).is_ok() { return Ok(bytes); }
        array.get_array_memory_size().checked_sub(array.get_buffer_memory_size()).and_then(|s| bytes.checked_add(s)).ok_or_else(size_error)
    })
}

fn settle_cast_columns(
    existing: &[rtdb_columnar::FundedColumn], pending: Vec<(usize, CastColumn)>, page: &mut MemoryReservation,
) -> Result<Vec<rtdb_columnar::FundedColumn>> {
    let missing = || parameter_error("Argument count differs from the prepared statement");
    let mut columns = existing.to_vec();
    for (index, cast) in pending {
        let column = match cast {
            CastColumn::Funded(column) => column,
            CastColumn::Settle { array, grant, shared } => {
                settle_cast_column(existing.get(index).ok_or_else(missing)?, array, grant, shared, page)?
            }
        };
        *columns.get_mut(index).ok_or_else(missing)? = column;
    }
    Ok(columns)
}

/// A cast that shares the buffers of its source keeps the owners of those. `page` takes what the grant has left.
fn settle_cast_column(
    source: &rtdb_columnar::FundedColumn, array: arrow_array::ArrayRef, grant: Arc<MemoryReservation>, shared: bool, page: &mut MemoryReservation,
) -> Result<rtdb_columnar::FundedColumn> {
    let (column, residual) = if shared {
        rtdb_columnar::FundedColumn::admit_relayout(array, grant, Some(source.array()), source.owners(), source.sole_adopted_reservation(), false)?
    } else {
        rtdb_columnar::FundedColumn::admit_relayout(array, grant, None, &[], None, false)?
    };
    if let Some(mut residual) = residual { page.absorb(Arc::get_mut(&mut residual).ok_or_else(grant_escaped)?)?; }
    Ok(column)
}

fn record_prepare_notices(context: &QueryContext, active: bool, notices: &[SqlNotice]) {
    if active && !notices.is_empty() && let Some(observer) = context.execution_observer() {
        observer.record_query_warning();
    }
}

async fn finish_arrow_query(
    query: &PreparedQuery, context: Arc<QueryContext>, ended: Arc<QueryContext>,
    arguments: FundedBatch, types: &[LogicalType], columnar: bool,
    claim: Option<&mut rtdb_domain::claim::footprint::ClaimFootprint>,
) -> Result<QueryCursor> {
    let cursor = if columnar {
        query.execute_arrow_columns_with_claim(context, arguments, 0, types, claim).await
    } else {
        query.execute_arrow_column_rows(context, arguments, 0, types).await
    };
    cursor.map_err(|error| ended.ended_by(error))
}

async fn finish_value_query(
    query: &PreparedQuery, context: Arc<QueryContext>, ended: Arc<QueryContext>,
    arguments: Vec<Value>, columnar: bool, track: bool, notices: &[SqlNotice],
) -> Result<(QueryCursor, rtdb_domain::claim::footprint::ClaimFootprint)> {
    record_prepare_notices(&context, true, notices);
    let footprint = if track { query.claim_footprint(&context, rtdb_eval::Parameters::Values(&arguments)) } else { Default::default() };
    let cursor = if columnar {
        query.execute_columns(context, arguments).await
    } else {
        query.execute_column_rows(context, arguments).await
    };
    cursor.map(|cursor| (cursor, footprint)).map_err(|error| ended.ended_by(error))
}

/// The last plan a statement bound, and what its planning read from the catalog: a snapshot that answers those
/// lookups the same plans the statement the same way, so it reuses the plan.
struct CachedPlan { options: PrepareOptions, plan: KeptPlan<Weak<SharedPlan>> }

enum KeptPlan<Shared> {
    /// Planned by the statement and charged to it.
    Own { lookups: Arc<CatalogLookups>, query: PreparedQuery },
    /// The statement holds a weak reference, while a rebind keeps the shared entry and its charge alive.
    Shared(Shared),
}

impl KeptPlan<Weak<SharedPlan>> {
    fn acquire(&self) -> Option<KeptPlan<Arc<SharedPlan>>> {
        match self {
            Self::Own { lookups, query } => Some(KeptPlan::Own { lookups: Arc::clone(lookups), query: query.clone() }),
            Self::Shared(plan) => plan.upgrade().map(KeptPlan::Shared),
        }
    }
}

impl KeptPlan<Arc<SharedPlan>> {
    fn reuse(&self, context: QueryBinding<'_>) -> Result<Option<PreparedQuery>> {
        let (lookups, query) = match self {
            Self::Own { lookups, query } => (lookups, query),
            Self::Shared(plan) => (&plan.lookups, &plan.query),
        };
        let lookups_ok = lookups.replay(context.catalog)?;
        let stats_ok = lookups_ok && query.join_statistics_match(context.catalog)?;
        if !statement_step::kept_plan_reusable(lookups_ok, stats_ok) { return Ok(None); }
        query.recharged(context.memory).map(Some)
    }
}

fn with_read_syntax<'input, T>(
    source: &'input str, context: QueryBinding<'_>, plans: Option<&Arc<SharedPlans>>,
    parse: impl FnOnce() -> Result<ParsedStatement<'input>>,
    prepare: impl for<'a> FnOnce(Result<ParsedStatement<'a>>) -> Result<T>,
) -> Result<T> {
    let parse = || parse_read(context, parse);
    let Some(plans) = plans else { return prepare(parse()); };
    if let Some(syntax) = plans.read_syntax(source) {
        return prepare(Ok(syntax.parsed_in(context.memory)));
    }
    let parsed = parse();
    let candidate = keepable_syntax(plans, &parsed);
    let prepared = prepare(parsed)?;
    if let Some(candidate) = candidate { plans.remember_read_syntax(&candidate); }
    Ok(prepared)
}

/// A copy of the syntax that the cache may keep once its preparation succeeds.
fn keepable_syntax<'input>(plans: &SharedPlans, parsed: &Result<ParsedStatement<'input>>) -> Option<ParsedStatement<'input>> {
    match parsed {
        Ok(parsed) if plans.can_keep_read_syntax(parsed) => Some(parsed.clone()),
        _ => None,
    }
}

fn parse_read<T>(context: QueryBinding<'_>, parse: impl FnOnce() -> Result<T>) -> Result<T> {
    let _span = context.start_preparation_span("rtdb.query.prepare.parse");
    parse()
}

fn bind_read(context: QueryBinding<'_>, bind: impl FnOnce() -> Result<PreparedStatement>) -> Result<PreparedStatement> {
    let _span = context.start_preparation_span("rtdb.query.prepare.bind");
    bind()
}

fn optimize_read(prepared: PreparedStatement, context: QueryBinding<'_>, memory: &Arc<MemoryBudget>) -> Result<PreparedQuery> {
    let _span = context.start_preparation_span("rtdb.query.prepare.plan");
    PreparedQuery::from_prepared_in(prepared, context.catalog, memory)
}

/// The node's shared plan for `source`, planning it into the node's cache on a miss.
/// Returns `Ok(None)` when no cache is present, the statement is not a sharable query, or the plan exceeds the cache's
/// per-entry budget; every other planning error propagates directly so the caller does not plan a failing query twice.
fn shared_plan(
    source: &str, context: QueryBinding<'_>, options: &PrepareOptions, plans: Option<&SharedPlans>,
    prepare: impl FnOnce(&dyn Catalog, &Arc<MemoryBudget>) -> Result<PreparedStatement>,
) -> Result<Option<Arc<SharedPlan>>> {
    let Some(plans) = plans else { return Ok(None); };
    context.check_cancelled()?;
    let key = shared_plan_key(source, options);
    if let Some(shared) = plans.get(&key, context.catalog)? { return Ok(Some(shared)); }
    insert_shared_plan_on_miss(plans, key, plan_for_sharing(source, context, &plans.entry_budget(), prepare))
}

fn shared_plan_key(source: &str, options: &PrepareOptions) -> SharedPlanKey {
    let PrepareOptions { search_path, parameter_types, default_timezone, generate_series_end_exclusive } = options;
    SharedPlanKey {
        source: source.to_owned(), search_path: search_path.clone(), parameter_types: parameter_types.clone(),
        timezone: default_timezone.clone(), generate_series_end_exclusive: *generate_series_end_exclusive,
    }
}

fn insert_shared_plan_on_miss(
    plans: &SharedPlans, key: SharedPlanKey, planned: Result<Option<SharablePlan>>,
) -> Result<Option<Arc<SharedPlan>>> {
    match (shared_plan_miss(&planned), planned) {
        (SharedPlanMissAction::InsertAndReturn, Ok(Some((lookups, query, inferred, notices)))) => plans.insert(key, lookups, query, inferred, notices),
        (SharedPlanMissAction::PropagateError, Err(error)) => Err(error),
        _ => Ok(None),
    }
}

fn shared_plan_miss(planned: &Result<Option<SharablePlan>>) -> SharedPlanMissAction {
    statement_step::shared_plan_miss_action(
        matches!(planned, Ok(Some(_))),
        matches!(planned, Ok(None)),
        matches!(planned, Err(error) if error.is_memory_exhausted()),
    )
}

type SharablePlan = (Arc<CatalogLookups>, PreparedQuery, std::collections::BTreeMap<usize, LogicalType>, Vec<SqlNotice>);

fn plan_for_sharing(
    _source: &str, context: QueryBinding<'_>, budget: &Arc<MemoryBudget>,
    prepare: impl FnOnce(&dyn Catalog, &Arc<MemoryBudget>) -> Result<PreparedStatement>,
) -> Result<Option<SharablePlan>> {
    let recording = RecordingCatalog::new(context.catalog);
    let mut prepared = prepare(&recording, budget)?;
    if !matches!(&prepared.statement, Statement::Query(_)) { return Ok(None); }
    let inferred = prepared.parameter_types.clone();
    let notices = std::mem::take(&mut prepared.notices);
    let query = optimize_read(prepared, context, budget)?;
    Ok(recording.finish().map(|lookups| (Arc::new(lookups), query, inferred, notices)))
}

fn admit_source(source: &str, context: QueryBinding<'_>, options: &mut PrepareOptions) -> Result<Arc<MemoryReservation>> {
    context.check_cancelled()?;
    options.default_timezone = context.timezone.to_owned();
    options.generate_series_end_exclusive = context.generate_series_end_exclusive;
    let bytes = statement_step::source_admit_bytes(source.len()).ok_or_else(size_error)?;
    context.memory.reserve(bytes)
}

pub(crate) fn prepare_query_at_snapshot(
    parsed: ParsedStatement<'_>, admission: QueryAdmission, options: &PrepareOptions, arguments: &[Value],
    redeemed_token: Option<&str>,
) -> Result<(PreparedQuery, Arc<QueryContext>)> {
    let binding = admission.binding();
    binding.check_cancelled()?;
    let prepared = parsed.bind(binding.catalog, options)?;
    let settings = crate::statement_settings::execution_settings(
        &prepared.settings,
        rtdb_eval::Parameters::Values(arguments),
        binding.timezone,
        admission.clock(),
        redeemed_token,
    )?;
    let query = optimize_read(prepared, binding, binding.memory)?;
    Ok((query, admission.open(settings)?))
}

/// A caller-owned read supplies the captured inputs used for both binding and opening the statement.
pub(crate) trait ReadExecution {
    fn binding(&self) -> QueryBinding<'_>;
    fn clock(&self) -> rtdb_storage_encoding::instant_text::Instant;
    fn snapshot_token(&self) -> Option<&str>;
    fn start(self, settings: StatementSettings) -> Result<Arc<QueryContext>>;
}

impl ReadExecution for QueryAdmission {
    fn binding(&self) -> QueryBinding<'_> { self.binding() }
    fn clock(&self) -> rtdb_storage_encoding::instant_text::Instant { self.clock() }
    fn snapshot_token(&self) -> Option<&str> { self.snapshot_token() }
    fn start(self, settings: StatementSettings) -> Result<Arc<QueryContext>> { self.open(settings) }
}

impl ReadExecution for Arc<QueryContext> {
    fn binding(&self) -> QueryBinding<'_> { self.as_ref().binding() }
    fn clock(&self) -> rtdb_storage_encoding::instant_text::Instant { self.current_time }
    fn snapshot_token(&self) -> Option<&str> { self.as_ref().snapshot_token() }
    fn start(self, settings: StatementSettings) -> Result<Arc<QueryContext>> { self.settled(settings) }
}

fn arrow_execution_settings(
    read: &impl ReadExecution,
    settings: &rtdb_plan::QuerySettings,
    arguments: &FundedBatch,
) -> Result<StatementSettings> {
    if settings == &rtdb_plan::QuerySettings::default() { return Ok(StatementSettings::default()); }
    let binding = read.binding();
    let param_indices = collect_setting_param_indices(settings);
    if param_indices.is_empty() {
        return crate::statement_settings::execution_settings(
            settings, rtdb_eval::Parameters::Values(&[]), binding.timezone, read.clock(), read.snapshot_token(),
        );
    }
    let (values, _charge) = read_setting_param_values(arguments.as_record_batch(), &param_indices, binding.memory)?;
    crate::statement_settings::execution_settings(
        settings, rtdb_eval::Parameters::Values(&values), binding.timezone, read.clock(), read.snapshot_token(),
    )
}

fn collect_setting_param_indices(settings: &rtdb_plan::QuerySettings) -> Vec<usize> {
    [settings.clock_time.as_ref(), settings.snapshot_time.as_ref(), settings.snapshot_token.as_ref()]
        .into_iter()
        .filter_map(|setting| match setting {
            Some(rtdb_plan::SettingValue::Parameter { index }) => Some(*index),
            _ => None,
        })
        .collect()
}

fn read_setting_param_values(
    batch: &arrow_array::RecordBatch, param_indices: &[usize], memory: &Arc<MemoryBudget>,
) -> Result<(Vec<Value>, Arc<MemoryReservation>)> {
    let max_index = param_indices.iter().copied().max().map_or(0, |m| m);
    let width = statement_step::arrow_settings_width(max_index).ok_or_else(size_error)?;
    let charge = memory.reserve(setting_param_bytes(batch, param_indices, width)?)?;
    let mut values = vec![Value::Null; width];
    for &index in param_indices {
        if index < batch.num_columns() {
            *values.get_mut(index).ok_or_else(size_error)? = rtdb_columnar::read_execution_value(batch.schema_ref().field(index), batch.column(index).as_ref(), 0)?;
        }
    }
    Ok((values, charge))
}

/// The slots of all parameters up to the last one, and the cells that the batch has for the settings.
fn setting_param_bytes(batch: &arrow_array::RecordBatch, param_indices: &[usize], width: usize) -> Result<usize> {
    let mut bytes = width.checked_mul(std::mem::size_of::<Value>()).ok_or_else(size_error)?;
    for &index in param_indices {
        if index < batch.num_columns() {
            let cell = rtdb_columnar::estimate_read_cell_bytes(batch.schema_ref().field(index), batch.column(index).as_ref(), 0)?;
            bytes = bytes.checked_add(cell).ok_or_else(size_error)?;
        }
    }
    Ok(bytes)
}

pub fn prepare_query(source: &str, context: &QueryContext, options: &PrepareOptions) -> Result<PreparedQuery> {
    let prepared = rtdb_sql::prepare_in(source, &rtdb_xtql::Xtql, &context.catalog, options, &context.memory)?;
    PreparedQuery::from_prepared_in(prepared, &context.catalog, &context.memory)
}

pub(crate) fn one_statement<'input>(source: &'input str, memory: &Arc<MemoryBudget>) -> Result<ParsedStatement<'input>> {
    exactly_one_statement(rtdb_sql::parse_in(source, &rtdb_xtql::Xtql, memory)?)
}

/// Statements outside the reference grammar fail there as parse errors rather than as unsupported features.
fn session_statement(source: &str, options: &PrepareOptions, memory: &Arc<MemoryBudget>) -> Anomaly {
    match rtdb_sql::parse_admitted_control_in(source, options, memory) {
        Ok(Some(_)) => Anomaly::from_code(crate::errors::PREPARED_SESSION_STATEMENT, "Session-control statements execute through the session API"),
        Ok(None) => Anomaly::from_code(rtdb_plan::errors::SQL_ERROR, "Unsupported SQL statement"),
        Err(error) => error,
    }
}

fn statement_syntax_error(_source: &str, error: Anomaly, _memory: &Arc<MemoryBudget>) -> Anomaly {
    error
}

fn exactly_one_statement(mut parsed: Vec<ParsedStatement<'_>>) -> Result<ParsedStatement<'_>> {
    if !statement_step::exact_single_statement(parsed.len()) {
        return Err(Anomaly::from_code(rtdb_plan::errors::SQL_ERROR, "A prepared statement must contain exactly one SQL statement"));
    }
    Ok(parsed.remove(0))
}

fn cast_arrow_integer(
    cell: rtdb_columnar::ArrowCell<'_>, source: &LogicalType, target: &LogicalType, allocation: &rtdb_budget::allocation::AllocationScope,
) -> Result<Option<(arrow_schema::Field, arrow_array::ArrayRef)>> {
    let Some(value) = cell.signed_integer() else { return Ok(None); };
    if unwrap_maybe(source) != &cell.logical_type()? { return Ok(None); }
    let Some(value) = integer_width(unwrap_maybe(target)).and_then(|width| statement_step::narrow_integer(value, width)) else { return Ok(None); };
    allocation.reserve(cell.field.name().len().checked_add(512).ok_or_else(size_error)?)?;
    let array = integer_array(value);
    Ok(Some((arrow_schema::Field::new(cell.field.name(), array.data_type().clone(), false), array)))
}

fn integer_width(target: &LogicalType) -> Option<IntegerWidth> {
    match target {
        LogicalType::Scalar(ScalarType::I8) => Some(IntegerWidth::I8),
        LogicalType::Scalar(ScalarType::I16) => Some(IntegerWidth::I16),
        LogicalType::Scalar(ScalarType::I32) => Some(IntegerWidth::I32),
        LogicalType::Scalar(ScalarType::I64) => Some(IntegerWidth::I64),
        _ => None,
    }
}

fn integer_array(value: NarrowInteger) -> arrow_array::ArrayRef {
    match value {
        NarrowInteger::I8(value) => Arc::new(arrow_array::Int8Array::from(vec![value])),
        NarrowInteger::I16(value) => Arc::new(arrow_array::Int16Array::from(vec![value])),
        NarrowInteger::I32(value) => Arc::new(arrow_array::Int32Array::from(vec![value])),
        NarrowInteger::I64(value) => Arc::new(arrow_array::Int64Array::from(vec![value])),
    }
}

fn cast_arrow_timestamp(
    cell: rtdb_columnar::ArrowCell<'_>, source: &LogicalType, target: &LogicalType,
    timezone: &str, allocation: &rtdb_budget::allocation::AllocationScope,
) -> Result<Option<(arrow_schema::Field, arrow_array::ArrayRef)>> {
    let logical @ LogicalType::Scalar(ScalarType::Timestamp { unit, timezone: zone }) = unwrap_maybe(target) else { return Ok(None); };
    if !casts_to_timestamp(cell.field) { return Ok(None); }
    allocation.reserve(timestamp_cast_reserve_bytes(cell.field, zone.as_deref())?)?;
    if unwrap_maybe(source) != &cell.logical_type()? { return Ok(None); }
    let Some(raw) = compute_timestamp_cast_ticks(cell, *unit, zone.is_some(), timezone)? else { return Ok(None); };
    Ok(Some((rtdb_columnar::to_field(cell.field.name(), logical)?, build_timestamp_array(*unit, raw, zone.as_deref()))))
}

fn casts_to_timestamp(field: &arrow_schema::Field) -> bool {
    use arrow_schema::DataType;
    let supported = matches!(field.data_type(), DataType::Timestamp(..) | DataType::Utf8 | DataType::Date32 | DataType::Date64);
    statement_step::cast_timestamp_eligible(field.metadata().is_empty(), supported)
}

fn unwrap_maybe(ty: &LogicalType) -> &LogicalType {
    match ty { LogicalType::Maybe(inner) => inner, ty => ty }
}

fn timestamp_cast_reserve_bytes(field: &arrow_schema::Field, zone: Option<&str>) -> Result<usize> {
    field.name().len().checked_add(zone.map_or(0, str::len))
        .and_then(|bytes| bytes.checked_add(field.size()))
        .and_then(|bytes| bytes.checked_add(1024))
        .ok_or_else(size_error)
}

fn compute_timestamp_cast_ticks(
    cell: rtdb_columnar::ArrowCell<'_>, unit: rtdb_storage_encoding::logical::TimeUnit, has_zone: bool, timezone: &str,
) -> Result<Option<i64>> {
    use arrow_array::{cast::AsArray, types::{Date32Type, Date64Type}};
    use arrow_schema::DataType;

    let raw_days = match cell.field.data_type() {
        DataType::Date32 => Some(i64::from(cell.array.as_primitive::<Date32Type>().value(cell.row))),
        DataType::Date64 => Some(cell.array.as_primitive::<Date64Type>().value(cell.row).div_euclid(rtdb_storage_encoding::calendar::MILLIS_PER_DAY)),
        _ => None,
    };
    if let Some(days) = raw_days {
        return rtdb_lang::cast_date_timestamp_ticks(days, unit, has_zone, timezone).map(Some);
    }
    rtdb_lang::cast_bound_timestamp(cell, unit, has_zone, timezone)
}

fn build_timestamp_array(unit: rtdb_storage_encoding::logical::TimeUnit, raw: i64, zone: Option<&str>) -> arrow_array::ArrayRef {
    use arrow_array::{TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray};
    use rtdb_storage_encoding::logical::TimeUnit;

    match unit {
        TimeUnit::Second => Arc::new(TimestampSecondArray::from(vec![raw]).with_timezone_opt(zone)),
        TimeUnit::Millisecond => Arc::new(TimestampMillisecondArray::from(vec![raw]).with_timezone_opt(zone)),
        TimeUnit::Microsecond => Arc::new(TimestampMicrosecondArray::from(vec![raw]).with_timezone_opt(zone)),
        TimeUnit::Nanosecond => Arc::new(TimestampNanosecondArray::from(vec![raw]).with_timezone_opt(zone)),
    }
}

fn parameter_error(message: &str) -> Anomaly { Anomaly::from_code(crate::errors::PARAMETER_COUNT_MISMATCH, message) }
fn kind_error() -> Anomaly { Anomaly::from_code(crate::errors::STATEMENT_KIND, "Prepared statement has the wrong execution kind") }
fn grant_escaped() -> Anomaly {
    Anomaly::from_code(rtdb_columnar::errors::SHARED_ALLOCATION_RESERVATION, "Argument cast construction grant escaped")
}
fn size_error() -> Anomaly { Anomaly::from_code(crate::errors::PREPARATION_SIZE, "Prepared statement retained size exceeds usize") }
fn retained_bytes(source: &String, options: &PrepareOptions, parameters: &Vec<LogicalType>, notices: &Vec<SqlNotice>, result: &PreparedResult) -> Result<usize> {
    let mut bytes = 1024usize.checked_add(source.capacity()).and_then(|bytes| bytes.checked_add(options.default_timezone.capacity())).ok_or_else(size_error)?;
    for path in &options.search_path { bytes = bytes.checked_add(path.capacity()).and_then(|n| n.checked_add(64)).ok_or_else(size_error)?; }
    for ty in options.parameter_types.values().chain(parameters) { bytes = bytes.checked_add(ty.retained_bytes()?).and_then(|n| n.checked_add(256)).ok_or_else(size_error)?; }
    bytes = bytes.checked_add(options.search_path.capacity().checked_mul(std::mem::size_of::<String>()).ok_or_else(size_error)?).and_then(|n| n.checked_add(parameters.capacity().checked_mul(std::mem::size_of::<LogicalType>())?)).ok_or_else(size_error)?;
    bytes = bytes.checked_add(notices.capacity().checked_mul(std::mem::size_of::<SqlNotice>()).ok_or_else(size_error)?).ok_or_else(size_error)?;
    for notice in notices { bytes = bytes.checked_add(notice.message.capacity()).ok_or_else(size_error)?; }
    with_schema_bytes(bytes, result.schema())
}

/// `bytes` with what the fields of the result retain.
fn with_schema_bytes(mut bytes: usize, schema: Option<&Schema>) -> Result<usize> {
    let Some(schema) = schema else { return Ok(bytes) };
    for field in schema.fields() { bytes = bytes.checked_add(field.data_type.retained_bytes()?).and_then(|n| n.checked_add(field.name.capacity())).and_then(|n| n.checked_add(256)).ok_or_else(size_error)?; }
    Ok(bytes)
}

#[cfg(test)]
#[test]
fn arrow_surface_preparation_reuses_the_first_plan_across_query_budgets() {
    use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, QueryOptions};

    let catalog = CatalogSnapshot::new("xtdb", [("xtdb".into(), DatabaseSnapshot::without_partitions(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source))].into_iter().collect()).unwrap();
    let cancellation = tokio_util::sync::CancellationToken::new();
    let statement_budget = MemoryBudget::new(1 << 20);
    let context = QueryContext::new(catalog, Arc::clone(&statement_budget), rtdb_value::timestamp::Timestamp(0), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &cancellation).unwrap();
    let prepared = PreparedSql::prepare("SELECT 1", &context, Default::default()).unwrap();
    let original = {
        let cached = prepared.data.plan.lock();
        let KeptPlan::Own { query, .. } = &cached.as_ref().unwrap().plan else {
            panic!("a context without a shared cache keeps its own plan");
        };
        Arc::clone(query.relation())
    };
    let query_budget = MemoryBudget::new(1 << 20);
    let mut query_context = context;
    Arc::make_mut(&mut query_context).memory = Arc::clone(&query_budget);

    let bound = prepared.bind(&query_context, &[], true).unwrap();
    assert!(Arc::ptr_eq(bound.relation(), &original));
    assert!(query_budget.used_bytes() > 0);
    drop(bound);
    assert_eq!(query_budget.used_bytes(), 0);
    assert!(statement_budget.used_bytes() > 0);
}

#[cfg(test)]
#[test]
fn a_bound_plan_matches_exactly_the_options_its_arguments_bind_with() {
    use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, QueryOptions};
    use rtdb_storage_encoding::logical::ScalarType;

    let catalog = CatalogSnapshot::new("xtdb", [("xtdb".into(), DatabaseSnapshot::without_partitions(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source))].into_iter().collect()).unwrap();
    let cancellation = tokio_util::sync::CancellationToken::new();
    let context = QueryContext::new(catalog, MemoryBudget::new(1 << 22), rtdb_value::timestamp::Timestamp(0), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &cancellation).unwrap();
    let (unsigned, signed, text) = (LogicalType::Scalar(ScalarType::U32), LogicalType::Scalar(ScalarType::I64), LogicalType::Scalar(ScalarType::Utf8));
    let options = PrepareOptions { parameter_types: [(1, unsigned.clone())].into_iter().collect(), ..Default::default() };
    let prepared = PreparedSql::prepare("SELECT $1 AS a, $2 AS b, $3 AS c", &context, options).unwrap();
    let arguments = [vec![signed.clone(), unsigned.clone(), text.clone()], vec![unsigned.clone(), signed.clone(), text.clone()],
        vec![text.clone(), unsigned.clone(), signed.clone()]];
    let mut candidates = Vec::new();
    for types in &arguments {
        for execution in [false, true] {
            for timezone in ["UTC", "Europe/Paris"] { candidates.push(prepared.bound_options(timezone, types, execution)); }
        }
    }
    let mut searching = prepared.bound_options("UTC", &arguments[0], true);
    searching.search_path.push("other".into());
    candidates.push(searching);
    let mut series = prepared.bound_options("UTC", &arguments[0], true);
    series.generate_series_end_exclusive = !series.generate_series_end_exclusive;
    candidates.push(series);
    let mut extra = prepared.bound_options("UTC", &arguments[0], true);
    extra.parameter_types.insert(3, text.clone());
    candidates.push(extra);
    for types in &arguments {
        for execution in [false, true] {
            for timezone in ["UTC", "Europe/Paris"] {
                let expected = prepared.bound_options(timezone, types, execution);
                for candidate in &candidates {
                    assert_eq!(prepared.binds_to(candidate, timezone, types, execution), *candidate == expected);
                }
            }
        }
    }
}

#[cfg(test)]
#[test]
fn statements_prepared_in_different_sessions_share_the_nodes_plan() {
    use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, QueryOptions};

    let node_budget = MemoryBudget::new(1 << 24);
    let plans = Arc::new(SharedPlans::new(&node_budget));
    let cancellation = tokio_util::sync::CancellationToken::new();
    let session = || {
        let catalog = CatalogSnapshot::new("xtdb", [("xtdb".into(), DatabaseSnapshot::without_partitions(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source))].into_iter().collect()).unwrap();
        QueryContext::new(catalog, MemoryBudget::new(1 << 20), rtdb_value::timestamp::Timestamp(0), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &cancellation).unwrap()
    };
    let sql = "SELECT 1 AS one";
    let (first, second) = (session(), session());
    let a = PreparedSql::prepare_with_cache(sql, &first, Default::default(), Some(&plans)).unwrap();
    let b = PreparedSql::prepare_with_cache(sql, &second, Default::default(), Some(&plans)).unwrap();
    let (a, b) = (a.bind(&first, &[], true).unwrap(), b.bind(&second, &[], true).unwrap());
    assert!(Arc::ptr_eq(a.relation(), b.relation()));
    drop((a, b));
    assert!(node_budget.used_bytes() > 0);
}

#[cfg(test)]
mod shared_plan_tests {
    use super::*;
    use rtdb_columnar::read_value;
    use rtdb_query::{CatalogSnapshot, MemoryDatabase, QueryOptions};
    use rtdb_storage_encoding::position::{TransactionKey, TxId};
    use {rtdb_value::{time::Interval, timestamp::Timestamp}, rtdb_storage_encoding::{ordered::StructFields, id::TableRef}};
    use std::collections::BTreeMap;

    fn put(state: &MemoryDatabase, tx: i64, schema: &str, value: Value, memory: &Arc<MemoryBudget>) {
        state.put(TransactionKey { tx_id: TxId(tx), system_time: Timestamp(tx) }, TableRef::new(schema, "docs"), StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), value)]), Interval::from_micros(0, i64::MAX).unwrap(), memory);
    }

    fn session(databases: &[(&str, &MemoryDatabase)], default: &str, timezone: &str) -> Arc<QueryContext> {
        let snapshots = databases.iter().map(|(name, state)| ((*name).to_owned(), state.snapshot(rtdb_effects::system::monotonic()))).collect::<BTreeMap<_, _>>();
        let catalog = CatalogSnapshot::new(default, snapshots).unwrap();
        QueryContext::new(catalog, MemoryBudget::new(1 << 26), Timestamp(100), timezone, rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &tokio_util::sync::CancellationToken::new()).unwrap()
    }

    async fn first_value(statement: &PreparedSql, context: &Arc<QueryContext>) -> Value {
        let mut cursor = statement.open_query(Arc::clone(context), vec![]).await.unwrap();
        let page = cursor.next_batch().await.unwrap().unwrap();
        read_value(page.as_record_batch().schema().field(0), page.as_record_batch().column(0).as_ref(), 0).unwrap()
    }

    async fn value_of(sql: &str, context: &Arc<QueryContext>, search_path: &[&str], plans: &Arc<SharedPlans>) -> Value {
        let options = PrepareOptions { search_path: search_path.iter().map(|schema| (*schema).to_owned()).collect(), ..Default::default() };
        first_value(&PreparedSql::prepare_with_cache(sql, context, options, Some(plans)).unwrap(), context).await
    }

    fn plan_of(sql: &str, context: &Arc<QueryContext>, plans: &Arc<SharedPlans>) -> Arc<rtdb_plan::Relation> {
        let statement = PreparedSql::prepare_with_cache(sql, context, Default::default(), Some(plans)).unwrap();
        Arc::clone(statement.bind(context, &[], true).unwrap().relation())
    }

    type Stages = Arc<parking_lot::Mutex<Vec<(String, Option<String>)>>>;

    struct PreparationTracer(Stages);
    struct PreparationSpan { stages: Stages, name: String, path: Option<String> }

    impl rtdb_observe::Tracer for PreparationTracer {
        fn query_enabled(&self) -> bool { true }
        fn transaction_enabled(&self) -> bool { false }
        fn start(&self, _: Option<rtdb_observe::SpanContext>, name: &str, _: &[(&str, TraceValue<'_>)]) -> Option<Box<dyn rtdb_observe::TraceSpan>> {
            if !name.starts_with("rtdb.query.prepare.") && name != "rtdb.query" { return None; }
            Some(Box::new(PreparationSpan { stages: Arc::clone(&self.0), name: name.into(), path: None }))
        }
    }

    impl rtdb_observe::TraceSpan for PreparationSpan {
        fn context(&self) -> rtdb_observe::SpanContext { rtdb_observe::SpanContext { trace_id: [1; 16], span_id: [1; 8] } }
        fn attribute(&mut self, name: &str, value: TraceValue<'_>) {
            if name == "rebind.path" && let TraceValue::Text(path) = value { self.path = Some(path.into()); }
        }
    }

    impl Drop for PreparationSpan {
        fn drop(&mut self) {
            self.stages.lock().push((std::mem::take(&mut self.name), self.path.take()));
        }
    }

    #[tokio::test]
    async fn preparation_trace_separates_cold_parse_warm_rebind_and_execution() {
        let node = MemoryBudget::new(1 << 30);
        let plans = Arc::new(SharedPlans::new(&node));
        let state = MemoryDatabase::default();
        put(&state, 1, "public", Value::I64(11), &node);
        let stages: Stages = Arc::default();
        let cancellation = tokio_util::sync::CancellationToken::new();
        let at = |timezone| {
            let context = session(&[("xtdb", &state)], "xtdb", timezone);
            let observation = rtdb_query::Observation { tracer: Some(Arc::new(PreparationTracer(Arc::clone(&stages)))), ..rtdb_query::Observation::unobserved() };
            QueryContext::observed(context.catalog.clone(), observation, Arc::clone(&context.memory), context.current_time, context.timezone.clone(), rtdb_domain::scope::ScopeFilter::Database, context.options.clone(), &cancellation).unwrap()
        };
        let utc = at("UTC");
        let prepare = || PreparedSql::prepare_typed_with_cache("SELECT v FROM docs", &utc, vec!["public".into()], &[], true, Some(&plans)).unwrap();
        let take = || std::mem::take(&mut *stages.lock());
        let stage = |name: &str, path: Option<&str>| (format!("rtdb.query.prepare.{name}"), path.map(str::to_owned));

        let first = prepare();
        assert_eq!(take(), [stage("parse", None), stage("bind", None), stage("plan", None)]);
        let second = prepare();
        assert!(take().is_empty());
        assert_eq!(first_value(&first, &utc).await, Value::I64(11));
        assert_eq!(take(), [stage("rebind", Some("statement")), ("rtdb.query".into(), None)]);

        let paris = at("Europe/Paris");
        assert_eq!(first_value(&first, &paris).await, Value::I64(11));
        assert_eq!(take(), [
            stage("bind", None), stage("plan", None), stage("rebind", Some("shared_replan")), ("rtdb.query".into(), None),
        ]);
        assert_eq!(first_value(&second, &at("Europe/Paris")).await, Value::I64(11));
        assert_eq!(take(), [stage("rebind", Some("shared_hit")), ("rtdb.query".into(), None)]);
    }

    #[test]
    fn an_inflight_rebind_keeps_evicted_plan_metadata_charged() {
        let node = MemoryBudget::new(1 << 30);
        let plans = Arc::new(SharedPlans::new(&node));
        let state = MemoryDatabase::default();
        let context = session(&[("xtdb", &state)], "xtdb", "UTC");
        let statement = PreparedSql::prepare_with_cache("SELECT 1 AS one", &context, Default::default(), Some(&plans)).unwrap();
        let reader = statement.data.plan.lock().as_ref().unwrap().plan.acquire().unwrap();
        assert!(matches!(&reader, KeptPlan::Shared(_)));
        let charge = plans.stats().plan_charged_bytes;
        assert!(charge > 0);
        drop((context, plans));
        assert_eq!(node.used_bytes(), charge);

        drop(reader);
        assert_eq!(node.used_bytes(), 0);
        assert!(statement.data.plan.lock().as_ref().unwrap().plan.acquire().is_none());
    }

    #[test]
    fn repeated_typed_prepare_reuses_syntax_and_only_matching_plan_options() {
        use rtdb_storage_encoding::logical::ScalarType;

        let node = MemoryBudget::new(1 << 26);
        let plans = Arc::new(SharedPlans::new(&node));
        let state = MemoryDatabase::default();
        let source = "/* é */\nSELECT ? AS value; ";

        let prepare = |ty: LogicalType| {
            let context = session(&[("xtdb", &state)], "xtdb", "UTC");
            PreparedSql::prepare_typed_with_cache(source, &context, vec!["public".into()], &[Some(ty)], true, Some(&plans)).unwrap()
        };
        let first = prepare(LogicalType::Scalar(ScalarType::I32));
        let cold = plans.stats();
        assert_eq!((cold.read_preparations, cold.plan_misses, cold.syntax_hits, cold.syntax_misses), (1, 1, 0, 1));
        assert!(cold.plan_charged_bytes > 0);
        assert!(cold.syntax_retained_bytes > 0);
        assert_eq!(node.used_bytes(), cold.plan_charged_bytes + cold.syntax_retained_bytes);

        let repeated = prepare(LogicalType::Scalar(ScalarType::I32));
        assert_eq!(repeated.source(), source);
        assert_eq!(repeated.prepared_schema().unwrap().fields()[0].data_type, LogicalType::Scalar(ScalarType::I32).maybe());
        let warm = plans.stats();
        assert_eq!((warm.read_preparations, warm.plan_misses, warm.syntax_hits, warm.syntax_misses), (2, 1, 1, 1));
        assert_eq!(warm.plan_charged_bytes, cold.plan_charged_bytes);
        assert_eq!(warm.syntax_retained_bytes, cold.syntax_retained_bytes);

        let bigint = prepare(LogicalType::Scalar(ScalarType::I64));
        assert_eq!(bigint.prepared_schema().unwrap().fields()[0].data_type, LogicalType::Scalar(ScalarType::I64).maybe());
        assert_eq!(first.prepared_schema().unwrap().fields()[0].data_type, LogicalType::Scalar(ScalarType::I32).maybe());
        let changed = plans.stats();
        assert_eq!((changed.read_preparations, changed.plan_misses, changed.syntax_hits, changed.syntax_misses), (3, 2, 2, 1));
        assert_eq!(changed.syntax_retained_bytes, cold.syntax_retained_bytes);
    }

    #[test]
    fn a_reused_statement_rebinds_in_the_reached_plan_cache() {
        let memory = MemoryBudget::new(1 << 26);
        let original = Arc::new(SharedPlans::new(&memory));
        let reached = Arc::new(SharedPlans::new(&memory));
        let state = MemoryDatabase::default();
        put(&state, 1, "public", Value::I64(1), &memory);
        let before = session(&[("xtdb", &state)], "xtdb", "UTC");
        let statement = PreparedSql::prepare_with_cache(
            "SELECT v FROM docs", &before, Default::default(), Some(&original),
        ).unwrap();
        put(&state, 2, "public", Value::Utf8("text".into()), &memory);
        let after = session(&[("xtdb", &state)], "xtdb", "UTC");
        let original_misses = original.stats().plan_misses;
        let rebound = statement.clone().with_plan_cache(Some(&reached)).bind(&after, &[], true).unwrap();
        assert_ne!(statement.prepared_schema().unwrap(), rebound.schema());
        assert_eq!(original.stats().plan_misses, original_misses);
        assert_eq!(reached.stats().plan_misses, 1);
    }

    #[test]
    fn execution_context_and_prepared_sql_release_the_node_cache_with_its_owner() {
        let memory = MemoryBudget::new(1 << 26);
        let state = MemoryDatabase::default();
        let context = session(&[("xtdb", &state)], "xtdb", "UTC");
        let plans = Arc::new(SharedPlans::new(&memory));
        let statement = PreparedSql::prepare_with_cache(
            "SELECT 1 AS one", &context, Default::default(), Some(&plans),
        ).unwrap();
        assert!(memory.used_bytes() > 0);
        drop(plans);
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(statement.bind(&context, &[], true).unwrap().schema().fields()[0].name, "one");
    }

    #[test]
    fn a_statement_that_does_not_bind_returns_its_bind_error() {
        let state = MemoryDatabase::default();
        let context = session(&[("xtdb", &state)], "xtdb", "UTC");
        let error = prepare_query("SELECT * FROM missing", &context, &PrepareOptions::default()).err().unwrap();
        assert_eq!(error.code, rtdb_plan::errors::TABLE_NOT_FOUND);
    }

    #[test]
    fn syntax_hit_preserves_the_catalog_diagnostic_and_original_source() {
        let memory = MemoryBudget::new(1 << 26);
        let plans = Arc::new(SharedPlans::new(&memory));
        let state = MemoryDatabase::default();
        put(&state, 1, "public", Value::I64(1), &memory);
        let initial = session(&[("xtdb", &state), ("other", &state)], "xtdb", "UTC");
        let source = "/* é */\nSELECT v FROM other.public.docs; ";
        let prepare = |context, plans| PreparedSql::prepare_with_cache(source, context, Default::default(), plans);
        assert_eq!(prepare(&initial, Some(&plans)).unwrap().source(), source);

        let missing = session(&[("xtdb", &state)], "xtdb", "UTC");
        let error = prepare(&missing, Some(&plans)).err().expect("a disappeared catalog must invalidate the plan");
        let uncached = session(&[("xtdb", &state)], "xtdb", "UTC");
        assert_eq!(prepare(&uncached, None).err().unwrap(), error);
        assert_eq!(plans.stats().syntax_hits, 1);
        assert_eq!(plans.stats().plan_misses, 2);
    }

    #[test]
    fn evicted_read_syntax_stays_charged_until_its_last_reader_releases_it() {
        let node = MemoryBudget::new(1 << 26);
        let plans = Arc::new(SharedPlans::new(&node));
        let state = MemoryDatabase::default();
        let context = session(&[("xtdb", &state)], "xtdb", "UTC");
        let source = "SELECT 1 AS one";
        plan_of(source, &context, &plans);
        let reader = plans.read_syntax(source).unwrap();
        let charge = plans.stats().syntax_retained_bytes;
        for n in 0..128 {
            plan_of(&format!("SELECT {n} AS other"), &context, &plans);
            assert!(plans.stats().syntax_retained_bytes <= (1 << 17));
        }
        assert!(plans.read_syntax(source).is_none());
        drop((context, plans));

        assert_eq!(reader.source(), source);
        assert_eq!(node.used_bytes(), charge);
        drop(reader);
        assert_eq!(node.used_bytes(), 0);
    }

    #[tokio::test]
    async fn a_session_on_another_default_database_reads_its_own_table() {
        let memory = MemoryBudget::new(1 << 26);
        let plans = Arc::new(SharedPlans::new(&MemoryBudget::new(1 << 30)));
        let (a, b) = (MemoryDatabase::default(), MemoryDatabase::default());
        put(&a, 1, "public", Value::I64(1), &memory);
        put(&b, 1, "public", Value::I64(2), &memory);
        let databases = [("a", &a), ("b", &b)];
        let sql = "SELECT v FROM docs";
        assert_eq!(value_of(sql, &session(&databases, "a", "UTC"), &["public"], &plans).await, Value::I64(1));
        assert_eq!(value_of(sql, &session(&databases, "b", "UTC"), &["public"], &plans).await, Value::I64(2));
        let (first, second) = (session(&databases, "a", "UTC"), session(&databases, "a", "UTC"));
        assert!(Arc::ptr_eq(&plan_of(sql, &first, &plans), &plan_of(sql, &second, &plans)), "sessions with the same inputs share the plan");
    }

    #[tokio::test]
    async fn a_session_with_another_search_path_reads_its_own_schema() {
        let memory = MemoryBudget::new(1 << 26);
        let plans = Arc::new(SharedPlans::new(&MemoryBudget::new(1 << 30)));
        let state = MemoryDatabase::default();
        put(&state, 1, "public", Value::I64(1), &memory);
        put(&state, 2, "alt", Value::I64(2), &memory);
        let databases = [("xtdb", &state)];
        let sql = "SELECT v FROM docs";
        assert_eq!(value_of(sql, &session(&databases, "xtdb", "UTC"), &["public"], &plans).await, Value::I64(1));
        assert_eq!(value_of(sql, &session(&databases, "xtdb", "UTC"), &["alt"], &plans).await, Value::I64(2));
    }

    #[tokio::test]
    async fn a_session_in_another_timezone_does_not_reuse_the_plan() {
        let plans = Arc::new(SharedPlans::new(&MemoryBudget::new(1 << 30)));
        let state = MemoryDatabase::default();
        let sql = "SELECT CAST(TIMESTAMP '2020-01-01 00:00:00' AS TIMESTAMP WITH TIME ZONE) AS t";
        let utc = value_of(sql, &session(&[("xtdb", &state)], "xtdb", "UTC"), &[], &plans).await;
        let paris = value_of(sql, &session(&[("xtdb", &state)], "xtdb", "Europe/Paris"), &[], &plans).await;
        assert_ne!(utc, paris);
    }

    #[tokio::test]
    async fn sessions_binding_other_parameter_types_get_their_own_signature() {
        let plans = Arc::new(SharedPlans::new(&MemoryBudget::new(1 << 30)));
        let state = MemoryDatabase::default();
        let typed = |ty| PrepareOptions { parameter_types: BTreeMap::from([(0, ty)]), ..Default::default() };
        let sql = "SELECT $1 AS x";
        let int = PreparedSql::prepare_with_cache(sql, &session(&[("xtdb", &state)], "xtdb", "UTC"), typed(LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::I32)), Some(&plans)).unwrap();
        let text = PreparedSql::prepare_with_cache(sql, &session(&[("xtdb", &state)], "xtdb", "UTC"), typed(LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Utf8)), Some(&plans)).unwrap();
        assert_ne!(int.prepared_schema().unwrap().fields()[0].data_type, text.prepared_schema().unwrap().fields()[0].data_type);
    }

    #[tokio::test]
    async fn a_column_type_change_replans_for_a_later_session() {
        let memory = MemoryBudget::new(1 << 26);
        let plans = Arc::new(SharedPlans::new(&MemoryBudget::new(1 << 30)));
        let state = MemoryDatabase::default();
        put(&state, 1, "public", Value::I32(1), &memory);
        let sql = "SELECT v FROM docs";
        let before = PreparedSql::prepare_with_cache(sql, &session(&[("xtdb", &state)], "xtdb", "UTC"), Default::default(), Some(&plans)).unwrap();
        put(&state, 2, "public", Value::Utf8("two".into()), &memory);
        let after = session(&[("xtdb", &state)], "xtdb", "UTC");
        let replanned = PreparedSql::prepare_with_cache(sql, &after, Default::default(), Some(&plans)).unwrap();
        assert_ne!(before.prepared_schema(), replanned.prepared_schema());
        assert_eq!(first_value(&replanned, &after).await, Value::Utf8("two".into()));
    }

    #[test]
    fn prepared_and_shared_plans_refresh_join_order_when_estimates_change() {
        fn first_scan(relation: &rtdb_plan::Relation) -> Option<&str> {
            if let rtdb_plan::RelationNode::Scan(scan) = relation.node() {
                return Some(&scan.table.name.table.schema);
            }
            relation.children().into_iter().find_map(|child| first_scan(child))
        }

        let memory = MemoryBudget::new(1 << 26);
        let plans = Arc::new(SharedPlans::new(&MemoryBudget::new(1 << 30)));
        let state = MemoryDatabase::default();
        put(&state, 1, "public", Value::I64(1), &memory);
        put(&state, 2, "alt", Value::I64(1), &memory);
        put(&state, 3, "alt", Value::I64(1), &memory);
        let databases = [("xtdb", &state)];
        let before = session(&databases, "xtdb", "UTC");
        let sql = "SELECT a.v FROM public.docs a JOIN alt.docs b ON a.v = b.v";
        let explain = format!("EXPLAIN {sql}");
        let prepare = |sql: &str, context: &Arc<QueryContext>| {
            PreparedSql::prepare_with_cache(sql, context, Default::default(), Some(&plans)).unwrap()
        };
        let query = prepare(sql, &before);
        let explained = prepare(&explain, &before);
        for prepared in [&query, &explained] {
            let original = prepared.bind(&before, &[], true).unwrap();
            assert_eq!(first_scan(original.relation()), Some("public"));
        }

        put(&state, 4, "public", Value::I64(1), &memory);
        put(&state, 5, "public", Value::I64(1), &memory);
        let after = session(&databases, "xtdb", "UTC");
        let before_rebind = plans.stats();
        let reused = query.bind(&after, &[], true).unwrap();
        let after_rebind = plans.stats();
        assert_eq!(after_rebind.plan_misses, before_rebind.plan_misses + 1);
        assert_eq!(after_rebind.syntax_hits, before_rebind.syntax_hits + 1);
        assert_eq!(after_rebind.read_preparations, before_rebind.read_preparations);
        let new_session = prepare(sql, &after).bind(&after, &[], true).unwrap();
        assert_eq!(first_scan(new_session.relation()), Some("alt"));
        assert!(Arc::ptr_eq(reused.relation(), new_session.relation()));
        let rebound = explained.bind(&after, &[], true).unwrap();
        assert_eq!(rebound.relation(), reused.relation());

        put(&state, 6, "unrelated", Value::I64(1), &memory);
        let unrelated = session(&databases, "xtdb", "UTC");
        let unchanged = query.bind(&unrelated, &[], true).unwrap();
        assert!(Arc::ptr_eq(unchanged.relation(), reused.relation()));
    }

    #[tokio::test]
    async fn a_table_created_earlier_on_the_search_path_replans_for_a_later_session() {
        let memory = MemoryBudget::new(1 << 26);
        let plans = Arc::new(SharedPlans::new(&MemoryBudget::new(1 << 30)));
        let state = MemoryDatabase::default();
        put(&state, 1, "public", Value::I64(1), &memory);
        let sql = "SELECT v FROM docs";
        assert_eq!(value_of(sql, &session(&[("xtdb", &state)], "xtdb", "UTC"), &["alt", "public"], &plans).await, Value::I64(1));
        put(&state, 2, "alt", Value::I64(2), &memory);
        assert_eq!(value_of(sql, &session(&[("xtdb", &state)], "xtdb", "UTC"), &["alt", "public"], &plans).await, Value::I64(2));
    }

    #[test]
    fn simple_insert_reuses_its_syntax_at_staging_and_commit() {
        use crate::statement_batch::{BatchExecution, BatchStatement, StatementBatch};

        let state = MemoryDatabase::default();
        let context = session(&[("xtdb", &state)], "xtdb", "UTC");
        let sql = "INSERT INTO docs (_id, v) VALUES (1, 'ERASE FROM docs')";
        let mut batch = StatementBatch::parse(sql, &context.memory).unwrap();
        let Some(BatchExecution::Command(command)) = batch.next_for_execution() else { panic!() };
        let (BatchStatement::Sql(syntax), _charge) = command.bind(&StatementOptions::in_public()).unwrap() else { panic!() };
        let read = crate::StatementRead::new(Arc::clone(&context));
        let prepared = syntax.prepare(read.binding(), StatementOptions::with_search_path(vec!["public".into()]), None).unwrap();
        let operation = prepared.scheduled_dml(None, "UTC").unwrap();
        let given = RowUse { writes: true, ..RowUse::default() };
        assert_eq!(operation.row_use(|_| panic!("reparsed at staging")).unwrap(), given);
        let mut submitted = SessionWrites::default();
        submitted.extend([operation]);
        assert_eq!(submitted.row_use(|_| panic!("reparsed at commit")).unwrap(), given);
        assert!(matches!(submitted.into_inner().as_slice(), [TxOp::Sql { sql: text, args: None, .. }] if text.as_str() == sql));
    }

    #[test]
    fn a_statement_reads_rows_unless_it_gives_every_one() {
        let memory = MemoryBudget::new(1 << 20);
        for (sql, erases, writes, reads) in [
            ("INSERT INTO docs (_id, v) VALUES (1, 2)", false, true, false),
            ("INSERT INTO docs RECORDS {_id: 1, v: 'from'}", false, true, false),
            ("INSERT INTO docs SELECT _id, v FROM other", false, true, true),
            ("INSERT INTO docs (_id, v) VALUES (1, (SELECT max(v) FROM other))", false, true, true),
            ("INSERT INTO docs (_id, v) VALUES (1, 2) RETURNING (SELECT max(v) FROM other)", false, true, true),
            ("INSERT INTO docs (_id, v) VALUES (1, CASE WHEN 'a' LIKE 'b' ESCAPE (SELECT v FROM other) THEN 1 END)", false, true, true),
            ("INSERT INTO docs WITH a AS (SELECT v FROM other) SELECT 1 AS _id", false, true, true),
            ("INSERT INTO docs SELECT _id FROM rtdb_search('other', 'v', 'word', 3) AS found", false, true, true),
            ("INSERT INTO docs XTQL $$(from :other [*])$$", false, true, true),
            ("INSERT INTO docs SELECT 1 AS _id FROM (XTQL $$(from :other [*])$$) AS found", false, true, true),
            ("INSERT INTO docs SELECT v AS _id FROM UNNEST(?) AS given(v)", false, true, false),
            ("INSERT INTO docs SELECT v AS _id FROM generate_series(1, 3) AS given(v)", false, true, false),
            ("INSERT INTO docs (_id, v) VALUES (1, extract(year FROM TIMESTAMP '2020-01-01T00:00:00'))", false, true, false),
            ("UPDATE docs SET v = 1", false, true, true),
            ("DELETE FROM docs WHERE v = 1", false, true, true),
            ("ERASE FROM docs WHERE _id = 1", true, false, true),
            ("ASSERT NOT EXISTS (SELECT 1 FROM docs)", false, false, true),
            ("CREATE TABLE docs (v BIGINT)", false, true, false),
        ] {
            assert_eq!(rtdb_sql::parse_syntax_in(sql, &memory).unwrap().row_use(), RowUse { erases, writes, reads }, "{sql}");
        }
    }

    #[test]
    fn prepared_erasure_survives_batching_and_raw_operations_require_inspection() {
        let state = MemoryDatabase::default();
        let context = session(&[("xtdb", &state)], "xtdb", "UTC");
        let prepare = |sql| PreparedSql::prepare(sql, &context, Default::default()).unwrap().scheduled_dml(None, "UTC").unwrap();
        let insert = "INSERT INTO docs (_id) VALUES (1)";
        let erase = "ERASE FROM docs WHERE _id = 1";
        let mut batch = prepare(insert).single();
        batch.extend([prepare(erase), prepare(insert)]);
        let all = RowUse { erases: true, writes: true, reads: true };
        assert_eq!(batch.row_use(|_| panic!("reparsed prepared batch")).unwrap(), all);
        let mut mixed = prepare(insert).single();
        mixed.extend([SessionWrites::from(TxOp::sql(erase.into(), None)), prepare(insert)]);
        let mut inspected = false;
        assert_eq!(mixed.row_use(|writes| {
            inspected = true;
            assert!(matches!(&writes[1], TxOp::Sql { sql, .. } if sql.as_str() == erase));
            Ok(all)
        }).unwrap(), all);
        assert!(inspected);
    }

    #[test]
    fn explain_and_dml_never_plan_into_the_shared_cache() {
        let node = MemoryBudget::new(1 << 30);
        let plans = Arc::new(SharedPlans::new(&node));
        let state = MemoryDatabase::default();
        let context = session(&[("xtdb", &state)], "xtdb", "UTC");
        let explain = PreparedSql::prepare_with_cache("EXPLAIN SELECT 1 AS one", &context, Default::default(), Some(&plans)).unwrap();
        explain.bind(&context, &[], true).unwrap();
        let dml = PreparedSql::prepare_with_cache("DELETE FROM docs WHERE _id = 1", &context, Default::default(), Some(&plans)).unwrap();
        assert!(dml.bind(&context, &[], true).is_err());
        assert_eq!(node.peak_bytes(), 0);
        PreparedSql::prepare_with_cache("SELECT 1 AS one", &context, Default::default(), Some(&plans)).unwrap();
        assert!(node.used_bytes() > 0, "a plain query is shared");
    }

    #[test]
    fn inline_xtql_and_over_budget_syntax_can_prepare_without_syntax_retention() {
        let state = MemoryDatabase::default();
        let plans = Arc::new(SharedPlans::new(&MemoryBudget::new(1 << 30)));
        let context = session(&[("xtdb", &state)], "xtdb", "UTC");
        let large = format!("SELECT 1 AS n /* {} */", "x".repeat(40 * 1024));
        for source in [r#"XTQL $$(rel [{:n 1}] [n])$$"#, &large] {
            let prepared = PreparedSql::prepare_with_cache(source, &context, Default::default(), Some(&plans)).unwrap();
            assert_eq!(prepared.prepared_schema().unwrap().fields()[0].name, "n");
            assert_eq!(plans.stats().syntax_retained_bytes, 0);
        }
    }


    #[test]
    fn a_full_cache_budget_evicts_old_plans_for_new_ones() {
        let node = MemoryBudget::new(1 << 30);
        let plans = Arc::new(SharedPlans::new(&node));
        let state = MemoryDatabase::default();
        let wide = |n: usize| format!("SELECT {} AS c{n}", (0..20).map(|i| format!("{}", i + n)).collect::<Vec<_>>().join(" + "));
        for n in 0..100 {
            drop(PreparedSql::prepare_with_cache(&wide(n), &session(&[("xtdb", &state)], "xtdb", "UTC"), Default::default(), Some(&plans)).unwrap());
            assert!(node.used_bytes() <= 16 << 20);
        }
        let latest = wide(1000);
        let (first, second) = (session(&[("xtdb", &state)], "xtdb", "UTC"), session(&[("xtdb", &state)], "xtdb", "UTC"));
        assert!(Arc::ptr_eq(&plan_of(&latest, &first, &plans), &plan_of(&latest, &second, &plans)));
        drop((first, second));
        drop(plans);
        assert_eq!(node.used_bytes(), 0);
    }

    #[test]
    fn an_evicted_plan_stops_charging_the_cache_while_its_statement_lives_on() {
        let state = MemoryDatabase::default();
        let sql = "SELECT 1 AS one";
        let after_eviction = |keep: bool| {
            let node = MemoryBudget::new(1 << 30);
            let plans = Arc::new(SharedPlans::new(&node));
            let context = session(&[("xtdb", &state)], "xtdb", "UTC");
            let statement = PreparedSql::prepare_with_cache(sql, &context, Default::default(), Some(&plans)).unwrap();
            drop(statement.bind(&context, &[], true).unwrap());
            let kept = keep.then_some(statement);
            for n in 0..200 {
                drop(PreparedSql::prepare_with_cache(&format!("SELECT {n} AS c"), &context, Default::default(), Some(&plans)).unwrap());
            }
            let used = node.used_bytes();
            if let Some(statement) = &kept {
                drop(statement.bind(&context, &[], true).unwrap());
                assert!(node.used_bytes() > used, "rebinding after eviction shares the plan again");
            }
            used
        };
        assert_eq!(after_eviction(true), after_eviction(false));
    }

    #[test]
    fn shared_preparation_preserves_a_prepare_childs_batch_offsets() {
        use rtdb_sql::{BatchExecution, ExecutableSyntax, SqlPrepareChild, parse_statement_batch};

        let state = MemoryDatabase::default();
        let cache_memory = MemoryBudget::new(1 << 30);
        let plans = Arc::new(SharedPlans::new(&cache_memory));
        let context = session(&[("xtdb", &state)], "xtdb", "UTC");
        let source = "SELECT 'é';\nPREPARE bad AS XTQL $$(from {:table :docs :db :absent} [v])$$;";
        let mut batch = parse_statement_batch(source, &context.memory).unwrap();
        drop(batch.next_for_execution().unwrap());
        let BatchExecution::Prepare(prepare) = batch.next_for_execution().unwrap() else { panic!("expected PREPARE"); };
        let (_, SqlPrepareChild::Command { syntax: ExecutableSyntax::Sql(syntax), allocation }) =
            prepare.into_child().unwrap() else { panic!("expected a query child"); };
        let start = source.find("XTQL").unwrap();
        let end = start + syntax.source().len();

        let Err(error) = PreparedSql::prepare_typed_statement(syntax, context.binding(), vec!["public".into()], &[], true, Some(&plans))
            else { panic!("expected database resolution to fail"); };
        assert_eq!(error.code.name, "rtdb.cell/unknown-db");
        assert_eq!(error.context["position"], serde_json::json!(start + 1));
        assert_eq!(error.context["span"], serde_json::json!({"start": start, "end": end}));
        assert_eq!(cache_memory.used_bytes(), 0);
        drop((allocation, batch));
        assert_eq!(context.memory.used_bytes(), 0);
    }

    #[test]
    fn shared_plan_propagates_planning_errors_and_declines_only_on_cache_budget() {
        let state = MemoryDatabase::default();
        let plans = Arc::new(SharedPlans::new(&MemoryBudget::new(1 << 30)));
        let context = session(&[("xtdb", &state)], "xtdb", "UTC");
        let source = "SELECT * FROM (SELECT 1) AS a CROSS JOIN (SELECT 2) AS a";
        let options = PrepareOptions::default();
        let error = super::shared_plan(source, context.binding(), &options, Some(&plans), |catalog, budget| rtdb_sql::prepare_in(source, &rtdb_xtql::Xtql, catalog, &options, budget))
            .err().expect("a binder error must propagate instead of being swallowed and re-planned");
        assert!(!error.is_memory_exhausted());

        let tiny_node = MemoryBudget::new(1);
        let tiny_plans = Arc::new(SharedPlans::new(&tiny_node));
        let tiny_context = session(&[("xtdb", &state)], "xtdb", "UTC");
        let local = PreparedSql::prepare_with_cache("SELECT regexp_replace('abc', 'a', 'x') AS v", &tiny_context, options, Some(&tiny_plans)).unwrap();
        assert!(matches!(&local.data.plan.lock().as_ref().unwrap().plan, KeptPlan::Own { .. }));
        assert_eq!(tiny_node.used_bytes(), 0);
        assert_eq!(tiny_plans.stats().syntax_retained_bytes, 0);
        drop(local);
        assert_eq!(tiny_context.memory.used_bytes(), 0);
    }
}

#[cfg(test)]
mod argument_cast_tests {
    use super::*;
    use arrow_array::{Array, FixedSizeListArray, Float64Array, Int64Array, RecordBatch, StringArray, cast::AsArray, types::{Float32Type, Int16Type, Int32Type}};
    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, QueryOptions};
    use {rtdb_storage_encoding::logical::{ListKind, ScalarType}, rtdb_value::timestamp::Timestamp};
    use tokio_util::sync::CancellationToken;

    #[test]
    fn prepared_timestamp_cells_match_the_scalar_cast_for_zone_changes_and_negative_fractions() {
        use arrow_array::{TimestampNanosecondArray, types::TimestampMicrosecondType};
        use rtdb_columnar::ArrowCell;
        use rtdb_storage_encoding::logical::TimeUnit;

        let memory = MemoryBudget::new(1 << 20);
        let allocation = rtdb_budget::allocation::AllocationScope::new(&memory).unwrap();
        let session_zone = "America/New_York";
        let target = LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) });
        let cases: Vec<(ArrowField, arrow_array::ArrayRef)> = vec![
            (ArrowField::new("zoned", DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, Some("Europe/Paris".into())), false),
                Arc::new(TimestampNanosecondArray::from(vec![-1999]).with_timezone("Europe/Paris"))),
            (ArrowField::new("local", DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, None), false),
                Arc::new(TimestampNanosecondArray::from(vec![-1999]))),
            (ArrowField::new("text", DataType::Utf8, false),
                Arc::new(StringArray::from(vec!["2024-11-03T01:30:00.000000999-04:00"]))),
        ];
        for (field, array) in cases {
            let source = rtdb_columnar::from_field(&field).unwrap();
            let value = rtdb_columnar::read_execution_value_as(&source, &field, array.as_ref(), 0).unwrap();
            let expected = rtdb_lang::cast(&value, &target, session_zone).unwrap();
            let cell = ArrowCell { field: &field, array: array.as_ref(), row: 0 };
            let (out_field, output) = cast_arrow_timestamp(cell, &source, &target, session_zone, &allocation).unwrap().unwrap();
            assert_eq!(out_field, rtdb_columnar::to_field(field.name(), &target).unwrap());
            assert_eq!(rtdb_columnar::read_value(&out_field, output.as_ref(), 0).unwrap(), expected);
            if field.name() == "zoned" {
                assert_eq!(output.as_primitive::<TimestampMicrosecondType>().value(0), -2);
            }
        }
        let field = ArrowField::new("invalid", DataType::Utf8, false);
        let source = LogicalType::Scalar(ScalarType::Utf8);
        let text = "not a timestamp";
        let array = StringArray::from(vec![text]);
        let cell = ArrowCell { field: &field, array: &array, row: 0 };
        let error = cast_arrow_timestamp(cell, &source, &target, session_zone, &allocation).unwrap_err();
        let expected = rtdb_lang::cast(&Value::Utf8(text.into()), &target, session_zone).unwrap_err();
        assert_eq!((error.code, error.kind, error.message), (expected.code, expected.kind, expected.message));
    }

    #[test]
    fn prepared_date_cells_match_scalar_timestamp_casts_at_local_midnight_and_overflow() {
        use arrow_array::{ArrayRef, Date32Array, Date64Array};
        use rtdb_columnar::ArrowCell;
        use rtdb_storage_encoding::logical::TimeUnit;

        let memory = MemoryBudget::new(1 << 20);
        let allocation = rtdb_budget::allocation::AllocationScope::new(&memory).unwrap();
        let arrays: [ArrayRef; 3] = [
            Arc::new(Date32Array::from(vec![0, 20_030])),
            Arc::new(Date64Array::from(vec![-1, -86_400_001])),
            Arc::new(Date64Array::from(vec![i64::MAX])),
        ];
        for array in arrays {
            let field = ArrowField::new("date", array.data_type().clone(), true);
            let source = rtdb_columnar::from_field(&field).unwrap();
            for row in 0..array.len() {
                let cell = ArrowCell { field: &field, array: array.as_ref(), row };
                let value = rtdb_columnar::read_execution_value_as(&source, &field, array.as_ref(), row).unwrap();
                for zone in [None, Some("UTC".into())] {
                    let target = LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Nanosecond, timezone: zone });
                    let expected = rtdb_lang::cast(&value, &target, "America/New_York");
                    let actual = cast_arrow_timestamp(cell, &source, &target, "America/New_York", &allocation.scratch());
                    match expected {
                        Ok(expected) => {
                            let (field, array) = actual.unwrap().unwrap();
                            assert_eq!(field, rtdb_columnar::to_field("date", &target).unwrap());
                            assert_eq!(rtdb_columnar::read_value(&field, array.as_ref(), 0).unwrap(), expected);
                        }
                        Err(expected) => {
                            let actual = actual.unwrap_err();
                            assert_eq!((actual.code, actual.kind, actual.message), (expected.code, expected.kind, expected.message));
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn prepared_cast_retains_unchanged_owners_and_funds_the_one_row_replacements() {
        let memory = MemoryBudget::new(1 << 20);
        let source_memory = MemoryBudget::new(1 << 24);
        let database = DatabaseSnapshot::without_partitions(Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
        let catalog = CatalogSnapshot::new("xtdb", [("xtdb".into(), database)].into()).unwrap();
        let context = QueryContext::new(catalog, Arc::clone(&memory), Timestamp(0), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &CancellationToken::new()).unwrap();
        let options = PrepareOptions {
            parameter_types: [
                (0, LogicalType::list(LogicalType::Scalar(ScalarType::F32))),
                (2, LogicalType::Scalar(ScalarType::I32)),
                (3, LogicalType::Scalar(ScalarType::I16)),
            ].into(),
            ..Default::default()
        };
        let prepared = PreparedSql::prepare(
            "SELECT $1 AS xs, $2 AS kept, $3 AS converted, $4 AS narrowed", &context, options,
        ).unwrap();
        let source_element = Arc::new(ArrowField::new("client-child", DataType::Float64, true));
        let vectors = FixedSizeListArray::try_new(source_element, 3,
            Arc::new(Float64Array::from(vec![Some(-0.0), None, Some(8.5)])), None).unwrap();
        let text = "x".repeat(2 << 20);
        let kept_field = ArrowField::new("client-text", DataType::Utf8, false)
            .with_metadata([("label", "original")]);
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("client-vector", vectors.data_type().clone(), false),
            kept_field.clone(),
            ArrowField::new("client-number", DataType::Utf8, false),
            ArrowField::new("client-integer", DataType::Int64, true),
        ]));
        let input = RecordBatch::try_new(schema, vec![
            Arc::new(vectors),
            Arc::new(StringArray::from(vec![text.as_str()])),
            Arc::new(StringArray::from(vec!["17"])),
            Arc::new(Int64Array::from(vec![i64::from(i16::MIN)])),
        ]).unwrap();
        let input = FundedBatch::admit_raw(input, &source_memory).unwrap();
        let kept_ptr = input.as_record_batch().column(1).as_string::<i32>().value(0).as_ptr();
        let types = [
            LogicalType::List { kind: ListKind::FixedSizeList(3), element: Box::new(LogicalType::Scalar(ScalarType::F64).maybe()) },
            LogicalType::Scalar(ScalarType::Utf8),
            LogicalType::Scalar(ScalarType::Utf8),
            LogicalType::Scalar(ScalarType::I64).maybe(),
        ];

        let before = memory.used_bytes();
        let mut overflowing = input.as_record_batch().columns().to_vec();
        overflowing[3] = Arc::new(Int64Array::from(vec![i64::from(i16::MAX) + 1]));
        let overflowing = RecordBatch::try_new(input.as_record_batch().schema(), overflowing).unwrap();
        let overflowing = FundedBatch::admit_raw(overflowing, &source_memory).unwrap();
        let error = prepared.cast_arrow_arguments(overflowing, &types, context.binding()).unwrap_err();
        let scalar_error = rtdb_lang::cast(&Value::I64(i64::from(i16::MAX) + 1), &LogicalType::Scalar(ScalarType::I16), "UTC").unwrap_err();
        assert_eq!(error.code, scalar_error.code);
        assert_eq!(error.message, scalar_error.message);
        assert_eq!(error.kind, scalar_error.kind);
        assert_eq!(memory.used_bytes(), before);

        let output = prepared.cast_arrow_arguments(input, &types, context.binding()).unwrap();
        let record = output.as_record_batch();
        assert_eq!(record.num_rows(), 1);
        assert_eq!(record.schema_ref().field(1), &kept_field);
        assert_eq!(record.schema_ref().field(0).name(), "client-vector");
        assert!(!record.schema_ref().field(0).is_nullable());
        let DataType::List(item) = record.schema_ref().field(0).data_type() else { panic!("expected variable list"); };
        assert_eq!(item.as_ref(), &ArrowField::new("$data$", DataType::Float32, true));
        let list = record.column(0).as_list::<i32>();
        assert_eq!(list.value_offsets(), &[0, 3]);
        assert_eq!(list.values().as_primitive::<Float32Type>().iter()
            .map(|cell| cell.map(f32::to_bits)).collect::<Vec<_>>(),
            [Some((-0.0f32).to_bits()), None, Some(8.5f32.to_bits())]);
        assert_eq!(record.column(2).as_primitive::<Int32Type>().value(0), 17);
        assert_eq!(record.schema_ref().field(3), &ArrowField::new("client-integer", DataType::Int16, false));
        assert_eq!(record.column(3).as_primitive::<Int16Type>().value(0), i16::MIN);

        let kept = Arc::clone(record.column(1));
        let cast = Arc::clone(record.column(0));
        drop(output);
        assert_eq!(kept.as_string::<i32>().value(0).as_ptr(), kept_ptr);
        assert_eq!(kept.as_string::<i32>().value(0).len(), text.len());
        assert_eq!(cast.as_list::<i32>().value_length(0), 3);
        assert!(memory.used_bytes() > before);
        assert!(source_memory.used_bytes() > 0);
        drop(kept);
        assert_eq!(source_memory.used_bytes(), 0);
        drop(cast);
        assert_eq!(memory.used_bytes(), before);
    }
}
