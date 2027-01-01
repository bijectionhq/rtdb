use std::{mem::size_of, sync::Arc};

use arrow_array::{
    Array, ArrayRef, RecordBatch, cast::AsArray,
    types::{ArrowPrimitiveType, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type},
};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use rtdb_budget::allocation::{checked_add as add, checked_mul as mul};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_adapter_feeds::read_files::DatabaseFiles;
use rtdb_columnar::{
    ArrowCell, FundedBatch,
    arguments::{
        ArgumentBatch, first_query_row, reserve_first_query_row, schema_bound,
        validate_argument_columns,
    },
};
use rtdb_domain::claim::footprint::ClaimFootprint;
pub use rtdb_plan::Schema;
use rtdb_plan::{QualifiedTable, TableBinding};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, DeliveryGuard, Observation, QueryAdmission, QueryBinding, QueryContext, QueryCursor, QueryDeliveryGuard, QueryHost, QueryOptions, ReadSettings, open_source};
use rtdb_sql::DeferredStatementSyntax;
use rtdb_storage_encoding::coord::Cut;
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::{logical::LogicalType, id::TableRef, value::Value}};
use tokio_util::sync::CancellationToken;

use crate::{BoundSqlArguments, QueryCapture, node_runtime::Database, query_basis::QueryBasis, session::Session, statement_read_step, PreparedSql, SharedPlans, StatementOptions};
use arrow_step::{ArrowBinds, ArrowOpens, arrow_binds, arrow_opens};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod arrow_step;

pub use crate::delivery::{MaterializedDelivery, StatementRead};
use crate::statement_admission::StatementAdmission;

impl StatementAdmission {
    pub fn binding(&self) -> StatementBinding<'_> {
        StatementBinding(self.read.binding())
    }

    pub fn erasure_fingerprint(&self, name: &str) -> Result<Option<[u8; 32]>> {
        let database = self.read.binding().catalog.database(name)?;
        Ok(database.partitions().first().map(|partition| partition.read().head().erasure_fingerprint()))
    }

    pub fn visible_cut(&self, name: &str) -> Result<Option<Cut>> {
        let database = self.read.binding().catalog.database(name)?;
        Ok(database.partitions().first().map(|partition| partition.cut().basis))
    }

    pub fn reader_scope_fingerprint(&self) -> [u8; 32] {
        self.read.reader_scope_fingerprint()
    }

    pub fn require_erasure_digest(&self, name: &str, expected: [u8; 32]) -> Result<()> {
        rtdb_adapter_feeds::read_capture::require_erasure_digest(self.erasure_fingerprint(name)?, expected)
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> { self.read.binding().memory }

    pub fn under_trace_parent(mut self, parent: Option<rtdb_observe::SpanContext>) -> Self {
        self.read = self.read.under_trace_parent(parent);
        self
    }

    /// The same read for a statement that was described on `search_path`, whatever the session has set since.
    pub fn with_search_path(mut self, search_path: &[String]) -> Self {
        self.read = self.read.with_search_path(search_path);
        self
    }

    pub fn with_default_valid_time(mut self, valid_at: Option<Timestamp>) -> Result<Self> {
        self.read = self.read.with_default_valid_time(valid_at)?;
        Ok(self)
    }

    pub fn with_default_valid_time_range(mut self, range: Option<rtdb_value::time::Interval>) -> Result<Self> {
        self.read = self.read.with_default_valid_time_range(range)?;
        Ok(self)
    }

    pub fn with_traffic_lane(mut self, lane: rtdb_budget::traffic_lane::TrafficLane) -> Self {
        self.read = self.read.with_traffic_lane(lane);
        self
    }

    pub fn with_scan_iid_range(mut self, range: Option<crate::IidRange>) -> Result<Self> {
        self.read = self.read.with_scan_iid_range(range.map(|r| (r.start, r.end)))?;
        Ok(self)
    }

    pub fn open_read(self) -> Result<StatementRead> {
        self.read.open(Default::default()).map(StatementRead::new)
    }
}

/// A session's admitted catalog for a protocol preparation or schema request.
pub struct StatementPreparation(QueryAdmission);

impl StatementPreparation {
    pub fn binding(&self) -> StatementBinding<'_> {
        StatementBinding(self.0.binding())
    }
}

/// SQL preparation over the catalog a protocol is describing or executing.
#[derive(Clone, Copy)]
pub struct StatementBinding<'a>(QueryBinding<'a>);

impl<'a> StatementBinding<'a> {
    pub fn check_cancelled(self) -> Result<()> { self.0.check_cancelled() }

    pub fn memory(self) -> &'a Arc<MemoryBudget> { self.0.memory }

    pub fn prepare(
        &self, options: StatementOptions, source: &str, plans: Option<&Arc<SharedPlans>>,
    ) -> Result<PreparedSql> {
        options.prepare(source, self.0, plans)
    }

    pub fn result_schema(
        &self, prepared: &PreparedSql, types: &[LogicalType],
    ) -> Result<Arc<rtdb_query::operators::RuntimeSchema>> {
        prepared.result_schema_bound(self.0, types)
    }

    pub fn prepare_typed(
        &self,
        source: &str,
        search_path: Vec<String>,
        parameter_hints: &[Option<LogicalType>],
        resolve_result_schema: bool,
        plans: Option<&Arc<SharedPlans>>,
    ) -> Result<PreparedSql> {
        PreparedSql::prepare_typed_bound(source, self.0, search_path, parameter_hints, resolve_result_schema, plans)
    }

    /// Prepares a read query directly from a cached parsed AST without re-lexing or re-parsing SQL text.
    pub fn prepare_cached_read(
        &self,
        cached: &crate::CachedSqlRead,
        search_path: Vec<String>,
        parameter_hints: &[Option<LogicalType>],
        resolve_result_schema: bool,
        plans: Option<&Arc<SharedPlans>>,
    ) -> Result<PreparedSql> {
        PreparedSql::prepare_cached_read_bound(cached, self.0, search_path, parameter_hints, resolve_result_schema, plans)
    }

    pub(crate) fn prepare_statement(
        &self,
        syntax: DeferredStatementSyntax<'_>,
        search_path: Vec<String>,
        plans: Option<&Arc<SharedPlans>>,
    ) -> Result<PreparedSql> {
        PreparedSql::prepare_typed_statement(syntax, self.0, search_path, &[], true, plans)
    }

    pub fn prepare_copy_query(
        &self,
        source: &str,
        mut options: StatementOptions,
        parameter_hints: &[Option<LogicalType>],
        plans: Option<&Arc<SharedPlans>>,
    ) -> Result<PreparedSql> {
        declare_hints(&mut options, parameter_hints);
        let query = options.prepare(source, self.0, plans)?;
        match statement_read_step::copy_query_admitted(query.is_dml(), parameter_hints.len(), query.parameter_count()) {
            statement_read_step::CopyQueryVerdict::Admitted => Ok(query),
            statement_read_step::CopyQueryVerdict::DmlNotAllowed => Err(protocol_violation("COPY TO requires a read query")),
            statement_read_step::CopyQueryVerdict::TooManyParameterTypes => Err(protocol_violation("Too many COPY parameter types")),
        }
    }

}

fn declare_hints(options: &mut StatementOptions, hints: &[Option<LogicalType>]) {
    for (index, hint) in hints.iter().enumerate() {
        if let Some(ty) = hint {
            options.declare_parameter(index, ty.clone().maybe());
        }
    }
}

impl crate::statement_batch::StatementSyntax<'_> {
    pub fn prepare(
        self, binding: StatementBinding<'_>, options: StatementOptions, plans: Option<&Arc<SharedPlans>>,
    ) -> Result<PreparedSql> {
        binding.prepare_statement(self.0, options.into_search_path(), plans)
    }
}

impl Session {
    pub async fn prepare_statement_read(
        &mut self, timezone: Option<&str>, cancellation: &CancellationToken,
    ) -> Result<StatementPreparation> {
        self.prepare_admission_in(None, timezone, cancellation).await.map(StatementPreparation)
    }

    /// Prepares against the default database held by the statement when it was created.
    pub async fn prepare_statement_read_for(
        &mut self, database: &str, cancellation: &CancellationToken,
    ) -> Result<StatementPreparation> {
        self.prepare_admission_in(Some(database), None, cancellation).await.map(StatementPreparation)
    }

    /// Admits a checked execution against the default database held by the statement.
    pub async fn admit_statement_read_for(
        &mut self, database: &str, cancellation: &CancellationToken,
    ) -> Result<StatementAdmission> {
        cancellation.run_until_cancelled(std::pin::pin!(async {
            let basis = self.state.read_basis().await?;
            let claims = basis.capture.as_ref().and_then(QueryCapture::claim_reads).cloned();
            let read = self.state.query_admission(Some(database), &basis, None, cancellation).await?;
            Ok(StatementAdmission { read, claims })
        })).await.ok_or_else(|| Anomaly::from_code(rtdb_query::operators::errors::QUERY_CANCELLED, "Read admission was cancelled"))?
    }

    pub async fn admit_statement_read(&mut self, cancellation: &CancellationToken) -> Result<StatementAdmission> {
        let database = self.state.database().to_owned();
        self.admit_statement_read_for(&database, cancellation).await
    }

    pub async fn open_statement_read(
        &mut self, cancellation: &CancellationToken, checked: bool,
    ) -> Result<StatementRead> {
        self.query_context_with(cancellation, checked).await.map(StatementRead::new)
    }

    /// Stages a mutation and retains its row output and delivery authority for the same attempt.
    /// The caller obtains a delivery grant from the returned read before exposing a page.
    pub async fn execute_bound_returning(
        &mut self,
        statement: &crate::PreparedSql,
        arguments: Option<crate::BoundSqlArguments>,
        cancellation: &CancellationToken,
    ) -> Result<(rtdb_tx_contract::returned_rows::ReturnedRows, StatementRead)> {
        let autocommit = statement_read_step::autocommit_idle(
            self.state.auto_commit(),
            self.state.status() == crate::session::TransactionStatus::Idle,
        );
        let result = async {
            let returned = cancellation.run_until_cancelled(std::pin::pin!(
                self.state.stage_bound_returning(statement, arguments)
            )).await
                .ok_or_else(|| Anomaly::from_code(rtdb_query::operators::errors::QUERY_CANCELLED, "RETURNING was cancelled"))??;
            let read = self.open_statement_read(cancellation, true).await?;
            if autocommit { self.commit_returning().await?; }
            Ok((returned, read))
        }.await;
        let result = result.map_err(|error| self.state.of_transaction(error));
        if result.is_err() { self.end_failed_returning(autocommit); }
        result
    }

    /// Submits the implicit transaction of a RETURNING and waits for its result.
    async fn commit_returning(&mut self) -> Result<()> {
        match self.state.commit_tx(Some(rtdb_schema_vocab::control_modes::CommitMode::Sync)).await?.applied()? {
            crate::session::CommitResult::Executed(_) => Ok(()),
            _ => Err(Anomaly::from_code(crate::errors::COMMIT_MODE, "Synchronous submission returned no transaction result")),
        }
    }

    fn end_failed_returning(&mut self, autocommit: bool) {
        match statement_read_step::returning_error_action(autocommit) {
            statement_read_step::ReturningErrorAction::Abandon => self.state.abandon(),
            statement_read_step::ReturningErrorAction::FailTransaction => self.state.fail_transaction(),
        }
    }

    /// Captures a statement read at the requested cut and valid time.
    pub async fn capture_statement_read_at(
        &mut self,
        exact_cut: Option<Cut>,
        valid_at: Option<Timestamp>,
        valid_range: Option<rtdb_value::time::Interval>,
        cancellation: &CancellationToken,
    ) -> Result<(QueryBasis<QueryCapture<Database>>, StatementRead)> {
        let Some(cut) = self.owned_exact_cut(exact_cut)? else {
            let (basis, context) = self.read_context_with_valid_at(valid_at, valid_range, cancellation).await?;
            return Ok((basis, StatementRead::new(context)));
        };
        let basis = self.exact_cut_basis();
        let selector = Some(rtdb_history::attachment::read_selector::ReadSelector::exact(cut));
        let read = self
            .query_admission_at(&basis, selector, cancellation)
            .await?
            .with_default_valid_time(valid_at)?
            .with_default_valid_time_range(valid_range)?;
        let context = read.open(Default::default())?;
        Ok((basis, StatementRead::new(context)))
    }

    /// The requested cut, which has to belong to the database of the session.
    fn owned_exact_cut(&self, cut: Option<Cut>) -> Result<Option<Cut>> {
        let same_db = match cut {
            Some(cut) => cut.database_id() == self.database_id()?,
            None => false,
        };
        match statement_read_step::exact_cut_route(cut.is_some(), same_db) {
            statement_read_step::ExactCutRoute::DefaultRead | statement_read_step::ExactCutRoute::PinnedExact => Ok(cut),
            statement_read_step::ExactCutRoute::ForeignDatabase => Err(Anomaly::from_code(
                rtdb_database::errors::FOREIGN_BASIS,
                "The requested exact cut belongs to another database",
            )),
        }
    }

    /// The settings of the session for a read whose selector names the cut.
    fn exact_cut_basis(&self) -> QueryBasis<QueryCapture<Database>> {
        QueryBasis {
            snapshot: rtdb_storage_encoding::position::TimeBasis::default(),
            capture: None,
            resume_token: None,
            await_floor: None,
            snapshot_time: None,
            current_time: self.state.clock_time().unwrap_or_else(|| self.state.service.query_instant()),
            timezone: self.state.effective_timezone().to_owned(),
            search_path: self.state.settings().search_path().to_vec(),
        }
    }

    pub async fn readmission_for_statement(
        &mut self, basis: &QueryBasis<QueryCapture<Database>>, cut: Option<Cut>, cancellation: &CancellationToken,
    ) -> Result<StatementAdmission> {
        let claims = basis.capture.as_ref().and_then(QueryCapture::claim_reads).cloned();
        let selector = cut.map(rtdb_history::attachment::read_selector::ReadSelector::exact);
        let read = self.query_admission_at(basis, selector, cancellation).await?;
        Ok(StatementAdmission { read, claims })
    }
}

impl StatementRead {
    /// A read over a database with no partition under its admitted scope.
    pub fn without_partitions(
        database: &str, storage: &DatabaseFiles, memory: Arc<MemoryBudget>, clock: Timestamp,
        reader_scope: rtdb_domain::scope::ScopeFilter, delivery_guard: Arc<dyn QueryDeliveryGuard>, observation: Observation,
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        let snapshot = DatabaseSnapshot::without_partitions(Arc::clone(storage.engine_files()), open_source);
        let settings = ReadSettings::at(clock, "UTC", rtdb_query::Asker::nobody(), reader_scope, DeliveryGuard::Judged(delivery_guard));
        detached_admission(database, snapshot, memory, settings, observation, cancellation)?
            .open(Default::default()).map(Self::new)
    }

    pub fn for_page(&self, cancellation: &CancellationToken) -> Self {
        Self(self.0.for_wire_scope_page(cancellation))
    }

    pub fn check_cancelled(&self) -> Result<()> {
        self.0.check_cancelled()
    }

    /// When a transport that holds an answer of this read must judge it again ([`Self::judge_held`]).
    pub fn judged_until(&self) -> Option<bijection_effects::Tick> {
        self.0.judged_until()
    }

    /// Whether a transport may still hold an answer of this read; an error says that its rows must go now.
    pub async fn judge_held(&self) -> Result<()> {
        self.0.judge_held().await
    }

    pub fn timezone(&self) -> &str {
        &self.0.timezone
    }

    pub async fn check_reading(&self) -> Result<()> {
        self.0.reading(async { Ok(()) }).await
    }

    pub fn database_names(&self) -> impl Iterator<Item = &str> {
        self.0.catalog.database_names()
    }

    pub fn table_names(
        &self, database: &str, memory: &Arc<MemoryBudget>,
    ) -> Result<rtdb_observe::CatalogRows<TableRef>> {
        self.0.catalog.table_names_reserved(database, memory)
    }

    pub fn table_binding(
        &self, database: &str, table: TableRef, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<(TableBinding, Arc<rtdb_budget::memory::MemoryReservation>)>> {
        let name = QualifiedTable { database: database.into(), table };
        self.0.catalog.table_binding_reserved(&name, memory)
    }

    pub fn visible_cut(&self, name: &str) -> Result<Option<Cut>> {
        let database = self.0.catalog.database(name)?;
        Ok(database.partitions().first().map(|partition| partition.cut().basis))
    }

    pub fn erasure_fingerprint(&self, name: &str) -> Result<Option<[u8; 32]>> {
        let database = self.0.catalog.database(name)?;
        Ok(database.partitions().first().map(|partition| partition.read().head().erasure_fingerprint()))
    }

    pub fn reader_scope_fingerprint(&self) -> [u8; 32] {
        match self.0.visibility() {
            rtdb_domain::scope::StatementScope::Query(scope) => scope.read_fingerprint(),
            rtdb_domain::scope::StatementScope::Decision(decision) => decision.read_scope().read_fingerprint(),
        }
    }

    pub fn require_erasure_digest(&self, name: &str, expected: [u8; 32]) -> Result<()> {
        rtdb_adapter_feeds::read_capture::require_erasure_digest(self.erasure_fingerprint(name)?, expected)
    }

    pub fn binding(&self) -> StatementBinding<'_> {
        StatementBinding(self.0.binding())
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> {
        &self.0.memory
    }
}

impl StatementAdmission {
    pub async fn execute(self, query: &PreparedSql, values: Vec<Value>) -> Result<ResultCursor> {
        query.open_query_with_claims(self.read, values, self.claims.as_deref()).await.map(ResultCursor)
    }

    pub async fn execute_query(
        self,
        prepared: &PreparedSql,
        parameters: Option<&ArgumentBatch>,
        track: bool,
    ) -> Result<(ResultCursor, ClaimFootprint)> {
        let memory = self.read.binding().memory;
        let claims = self.claims.as_deref();
        let (row, types, _row_charge) = if let Some(parameters) = parameters {
            parameters.validate_columns(memory)?;
            if let Some(result) = try_open_arrow(parameters, prepared, &self.read, track, claims).await? {
                return Ok((ResultCursor::from(result.0), result.1));
            }
            let types = parameters.types();
            let (row, charge) = parameters.first_row(memory)?;
            (row, types, Some(charge))
        } else {
            (Vec::new(), &[][..], None)
        };
        self.execute_row(prepared, row, types, track).await
    }

    async fn execute_row(
        self, prepared: &PreparedSql, row: Vec<Value>, types: &[LogicalType], track: bool,
    ) -> Result<(ResultCursor, ClaimFootprint)> {
        let claims = self.claims.as_deref();
        if track {
            let (cursor, footprint) = prepared.open_tracked_query_columns(self.read, row, types, claims).await?;
            Ok((ResultCursor::from(cursor), footprint))
        } else {
            let cursor = prepared.open_query_columns_typed_with_claims(self.read, row, types, claims).await?;
            Ok((ResultCursor::from(cursor), ClaimFootprint::default()))
        }
    }

    pub async fn execute_rows(
        self,
        query: &PreparedSql,
        arguments: Option<&BoundSqlArguments>,
    ) -> Result<ResultCursor> {
        match arguments {
            Some(args) => query.open_query_arrow_rows_with_claims(self.read, args.page(), args.types(), self.claims.as_deref()).await,
            None => query.open_query_with_claims(self.read, Vec::new(), self.claims.as_deref()).await,
        }
        .map(ResultCursor)
    }

    /// Opens a columnar cursor for a protocol that delivers Arrow directly.
    pub async fn execute_columns(
        self,
        query: &PreparedSql,
        arguments: Option<&BoundSqlArguments>,
    ) -> Result<ResultCursor> {
        let cursor = match arguments {
            Some(args) => query
                .try_open_query_arrow_with_claims(self.read, args.page(), args.types(), self.claims.as_deref())
                .await?
                .ok_or_else(|| protocol_violation("Portal arguments have no rows"))?,
            None => query.open_query_columns_typed_with_claims(self.read, Vec::new(), &[], self.claims.as_deref()).await?,
        };
        Ok(ResultCursor(cursor))
    }

    pub async fn execute_uploaded_query(
        self,
        prepared: &PreparedSql,
        parameters: Option<(&FundedBatch, &[LogicalType])>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<ResultCursor> {
        let claims = self.claims.as_deref();
        if let Some((batch, types)) = parameters {
            validate_argument_columns(batch.as_record_batch(), types, memory)?;
            if batch.as_record_batch().num_rows() != 0 {
                let cursor = prepared.try_open_query_arrow_with_claims(self.read, batch, types, claims).await?
                    .ok_or_else(|| protocol_violation("Query arguments have no rows"))?;
                return Ok(ResultCursor(cursor));
            }
            let (row, _values) = first_query_row(batch.as_record_batch(), types, memory)?;
            return prepared.open_query_columns_typed_with_claims(self.read, row, types, claims).await.map(ResultCursor::from);
        }
        let _values = memory.reserve(1024)?;
        prepared.open_query_columns_typed_with_claims(self.read, Vec::new(), &[], claims).await.map(ResultCursor::from)
    }
}

fn detached_admission(
    database: &str, snapshot: DatabaseSnapshot, memory: Arc<MemoryBudget>, settings: ReadSettings,
    observation: Observation, cancellation: &CancellationToken,
) -> Result<QueryAdmission> {
    let catalog = CatalogSnapshot::new(database, [(database.to_owned(), snapshot)].into())?;
    QueryAdmission::new(catalog, QueryHost::detached(), observation, settings, memory, QueryOptions::default(), cancellation, cancellation)
}

fn is_plain_numeric_or_bool(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
    )
}

fn binds_arrow_without_row_admission(batch: &RecordBatch) -> bool {
    statement_read_step::arrow_batch_has_columns(batch.columns().len())
        && batch
            .schema_ref()
            .fields()
            .iter()
            .zip(batch.columns())
            .all(|(field, column)| {
                statement_read_step::binds_arrow_field_plain(
                    field.metadata().is_empty(),
                    is_plain_numeric_or_bool(field.data_type()),
                    column.is_valid(0),
                )
            })
}

fn logical_is_scalar_or_null(logical: &LogicalType) -> bool {
    match logical {
        LogicalType::Scalar(_) | LogicalType::Null => true,
        LogicalType::Maybe(inner) => matches!(inner.as_ref(), LogicalType::Scalar(_)),
        _ => false,
    }
}

fn classify_arrow_field(field: &Field) -> (statement_read_step::ArrowFieldKind, bool, bool) {
    use statement_read_step::ArrowFieldKind;
    match field.data_type() {
        DataType::Union(..) | DataType::RunEndEncoded(..) => (ArrowFieldKind::UnsupportedUnionOrRun, false, false),
        DataType::List(child) => (ArrowFieldKind::List, plain_float_list(field, child), false),
        DataType::FixedSizeList(child, width) => (ArrowFieldKind::FixedSizeList, plain_float_list(field, child), *width > 0),
        DataType::Struct(_) => (ArrowFieldKind::Struct, false, false),
        _ => (ArrowFieldKind::Scalar, false, false),
    }
}

fn can_bind_arrow_column(
    field: &Field,
    array: &ArrayRef,
    logical: &LogicalType,
    track: bool,
    admit_collections: bool,
    memory: &Arc<MemoryBudget>,
) -> bool {
    let (kind, is_plain_float, width_pos) = classify_arrow_field(field);
    use statement_read_step::ColumnCheck;
    let check = statement_read_step::column_check(kind, track, admit_collections, is_plain_float, width_pos);
    let observed = match check {
        ColumnCheck::None => false,
        ColumnCheck::Collection => compatible_collection(ArrowCell { field, array: array.as_ref(), row: 0 }, logical, memory),
        ColumnCheck::Tracked => tracked_scalar(field),
        ColumnCheck::Logical => logical_is_scalar_or_null(logical),
    };
    // The verdict consults only the observation that `check` names.
    statement_read_step::arrow_column_bindable(kind, track, admit_collections, is_plain_float, width_pos, observed, observed, observed)
}

fn can_bind_arrow(
    parameters: &ArgumentBatch,
    track: bool,
    admit_collections: bool,
    memory: &Arc<MemoryBudget>,
) -> bool {
    let batch = parameters.batch().as_record_batch();
    statement_read_step::arrow_batch_has_columns(batch.num_columns())
        && batch
            .schema_ref()
            .fields()
            .iter()
            .zip(batch.columns())
            .zip(parameters.types())
            .all(|((field, array), logical)| can_bind_arrow_column(field, array, logical, track, admit_collections, memory))
}

fn reserve_scalar_row_bound(
    batch: &RecordBatch,
    memory: &Arc<MemoryBudget>,
) -> Result<Arc<MemoryReservation>> {
    let base = add(1024, mul(batch.num_columns(), 3 * size_of::<Value>())?)?;
    let bound = batch
        .schema_ref()
        .fields()
        .iter()
        .zip(batch.columns())
        .try_fold(base, |bytes, (field, array)| {
            let read = rtdb_columnar::estimate_read_value_bytes(field, array.as_ref(), 0)?;
            let copy = rtdb_columnar::estimate_read_cell_bytes(field, array.as_ref(), 0)?;
            add(bytes, add(read, copy)?)
        })?;
    memory.reserve(bound)
}

async fn try_open_arrow_fallback(
    funded: &FundedBatch,
    types: &[LogicalType],
    prepared: &PreparedSql,
    read: &QueryAdmission,
    track: bool,
    collections: bool,
    claims: Option<&rtdb_domain::claim::reads::ClaimReads>,
) -> Result<Option<(QueryCursor, ClaimFootprint)>> {
    let memory = read.binding().memory;
    let batch = funded.as_record_batch();
    let binds = arrow_binds(
        track, binds_tracked_byte_arguments(batch), collections, can_bind_only_byte_runs(batch), can_bind_plain_scalar_runs(batch),
    );
    if matches!(binds, ArrowBinds::Values) {
        return Ok(None);
    }
    let _row_admission = reserve_first_query_row(batch, types.len(), memory)?;
    let inner = inner_types(binds, types, memory)?;
    let types = inner.as_ref().map_or(types, |(types, _)| types.as_slice());
    open_arrow_as(funded, types, prepared, read, track, claims).await
}

/// The types inside the runs and their charge, where the arguments bind under those.
fn inner_types(
    binds: ArrowBinds, types: &[LogicalType], memory: &Arc<MemoryBudget>,
) -> Result<Option<(Vec<LogicalType>, Arc<MemoryReservation>)>> {
    match binds {
        ArrowBinds::Inner => {
            let charge = memory.reserve(mul(types.len(), size_of::<LogicalType>())?)?;
            Ok(Some((types.iter().map(inner_type).collect(), charge)))
        }
        ArrowBinds::Values | ArrowBinds::Declared => Ok(None),
    }
}

/// Opens the query over the columns under `types`. Only a tracked one answers what it read.
async fn open_arrow_as(
    arguments: &FundedBatch,
    types: &[LogicalType],
    prepared: &PreparedSql,
    read: &QueryAdmission,
    track: bool,
    claims: Option<&rtdb_domain::claim::reads::ClaimReads>,
) -> Result<Option<(QueryCursor, ClaimFootprint)>> {
    if track {
        return prepared.open_tracked_query_arrow(read.clone(), arguments, types, claims).await.map(Some);
    }
    let cursor = prepared.try_open_query_arrow_with_claims(read.clone(), arguments, types, claims).await?;
    Ok(cursor.map(|cursor| (cursor, ClaimFootprint::default())))
}

fn observed_row0_types(types: &[LogicalType], batch: &RecordBatch) -> Vec<LogicalType> {
    types
        .iter()
        .zip(batch.columns())
        .map(|(logical, array)| {
            if array.is_null(0) {
                LogicalType::Null
            } else {
                match logical {
                    LogicalType::Maybe(inner) => rtdb_columnar::execution_type(inner),
                    other => rtdb_columnar::execution_type(other),
                }
            }
        })
        .collect()
}

async fn open_arrow_non_direct(
    funded: &FundedBatch,
    types: &[LogicalType],
    prepared: &PreparedSql,
    read: &QueryAdmission,
    track: bool,
    claims: Option<&rtdb_domain::claim::reads::ClaimReads>,
) -> Result<Option<(QueryCursor, ClaimFootprint)>> {
    let memory = read.binding().memory;
    let signed = signed_arguments(funded, memory)?;
    let arguments = signed.as_ref().unwrap_or(funded);
    if track {
        return open_arrow_as(arguments, types, prepared, read, true, claims).await;
    }
    let observed = observed_row0_types(types, funded.as_record_batch());
    open_arrow_as(arguments, &observed, prepared, read, false, claims).await
}

/// The batch with signed columns, where it has an unsigned one.
fn signed_arguments(funded: &FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Option<FundedBatch>> {
    let has_unsigned = funded.as_record_batch().schema_ref().fields().iter().any(|field| field.data_type().is_unsigned_integer());
    if has_unsigned { signed_batch(funded, memory).map(Some) } else { Ok(None) }
}

async fn open_arrow_kinds(
    parameters: &ArgumentBatch,
    prepared: &PreparedSql,
    read: &QueryAdmission,
    track: bool,
    claims: Option<&rtdb_domain::claim::reads::ClaimReads>,
) -> Result<Option<(QueryCursor, ClaimFootprint)>> {
    let memory = read.binding().memory;
    let funded = parameters.batch();
    let batch = funded.as_record_batch();
    let types = parameters.types();
    let collections = statement_read_step::arrow_collections_admitted(
        track, prepared.notices().is_empty(), read.observes_execution(),
    );
    if !can_bind_arrow(parameters, track, collections, memory) {
        return try_open_arrow_fallback(funded, types, prepared, read, track, collections, claims).await;
    }
    if !track {
        drop(reserve_scalar_row_bound(batch, memory)?);
    }
    open_arrow_non_direct(funded, types, prepared, read, track, claims).await
}

async fn try_open_arrow(
    parameters: &ArgumentBatch,
    prepared: &PreparedSql,
    read: &QueryAdmission,
    track: bool,
    claims: Option<&rtdb_domain::claim::reads::ClaimReads>,
) -> Result<Option<(QueryCursor, ClaimFootprint)>> {
    let funded = parameters.batch();
    let types = parameters.types();
    match row_opens(parameters, prepared, track) {
        ArrowOpens::Values => Ok(None),
        ArrowOpens::Direct => open_arrow_as(funded, types, prepared, read, false, claims).await,
        ArrowOpens::Row => open_arrow_non_direct(funded, types, prepared, read, track, claims).await,
        ArrowOpens::Kinds => open_arrow_kinds(parameters, prepared, read, track, claims).await,
    }
}

fn row_opens(parameters: &ArgumentBatch, prepared: &PreparedSql, track: bool) -> ArrowOpens {
    let batch = parameters.batch().as_record_batch();
    let empty = batch.num_rows() == 0;
    let plain = !empty && binds_arrow_without_row_admission(batch);
    arrow_opens(empty, plain, track, prepared.parameter_count() == parameters.types().len())
}

/// The type of the values inside a run, without the mark that one may be missing.
fn inner_type(ty: &LogicalType) -> LogicalType {
    let ty = match ty {
        LogicalType::RunEndEncoded { value, .. } => value.as_ref(),
        ty => ty,
    };
    unmarked(ty).clone()
}

/// The type without the mark that a value may be missing.
fn unmarked(ty: &LogicalType) -> &LogicalType {
    match ty {
        LogicalType::Maybe(inner) => inner.as_ref(),
        ty => ty,
    }
}

fn binds_tracked_byte_arguments(batch: &RecordBatch) -> bool {
    statement_read_step::arrow_batch_has_columns(batch.num_columns())
        && batch.schema_ref().fields().iter().zip(batch.columns()).all(|(field, array)| {
            statement_read_step::tracked_byte_arg_ok(
                matches!(field.data_type(), DataType::Utf8 | DataType::Binary),
                field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY),
                array.is_valid(0),
            )
        })
}

fn is_plain_scalar_field(field: &Field) -> bool {
    field.metadata().is_empty()
        && (is_plain_numeric_or_bool(field.data_type())
            || matches!(field.data_type(), DataType::Utf8 | DataType::Binary))
}

fn can_bind_plain_scalar_runs(batch: &RecordBatch) -> bool {
    let fields = batch.schema_ref().fields();
    let runs = fields.iter().filter(|field| is_run(field)).count();
    let compatible = fields.iter().zip(batch.columns())
        .all(|(field, array)| is_plain_scalar_or_run(field) && first_row_present(field, array));
    statement_read_step::plain_scalar_runs_ok(compatible, runs != 0, runs != fields.len())
}

fn is_run(field: &Field) -> bool { matches!(field.data_type(), DataType::RunEndEncoded(..)) }

fn is_plain_scalar_or_run(field: &Field) -> bool {
    match field.data_type() {
        DataType::RunEndEncoded(_, value) => field.metadata().is_empty() && is_plain_scalar_field(value),
        _ => is_plain_scalar_field(field),
    }
}

/// A cell that cannot be read is not present.
fn first_row_present(field: &Field, array: &ArrayRef) -> bool {
    (ArrowCell { field, array: array.as_ref(), row: 0 }).is_null().is_ok_and(|is_null| !is_null)
}

fn is_valid_byte_run_column(field: &Field, array: &ArrayRef) -> bool {
    let DataType::RunEndEncoded(_, child) = field.data_type() else {
        return statement_read_step::byte_run_column_ok(false, field.metadata().is_empty(), false, false, false);
    };
    statement_read_step::byte_run_column_ok(
        true,
        field.metadata().is_empty(),
        child.metadata().is_empty(),
        matches!(child.data_type(), DataType::Utf8 | DataType::Binary),
        first_row_present(field, array),
    )
}

fn can_bind_only_byte_runs(batch: &RecordBatch) -> bool {
    statement_read_step::arrow_batch_has_columns(batch.num_columns())
        && batch.schema_ref().fields().iter().zip(batch.columns()).all(|(field, array)| {
            is_valid_byte_run_column(field, array)
        })
}

fn signed_batch(funded: &FundedBatch, memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
    let batch = funded.as_record_batch();
    let metadata = memory.reserve(schema_bound(batch.schema_ref())?)?;
    let mut fields = batch.schema_ref().fields().to_vec();
    let mut arrays = batch.columns().to_vec();
    for (field, array) in fields.iter_mut().zip(&mut arrays) {
        if let Some(signed) = signed_array(field.data_type(), array) {
            *field = Arc::new(field.as_ref().clone().with_data_type(signed.data_type().clone()));
            *array = signed;
        }
    }
    let schema = Arc::new(ArrowSchema::new_with_metadata(fields, batch.schema_ref().metadata().clone()));
    // Each signed view reinterprets its source buffers, so it keeps that column's owners.
    let columns = funded
        .columns()
        .iter()
        .zip(arrays)
        .map(|(column, array)| column.checked_view(array))
        .collect::<Result<Vec<_>>>()?;
    Ok(FundedBatch::from_columns(schema, columns, batch.num_rows())?.with_schema_reservation(metadata))
}

/// The signed view of an unsigned column, or none for every other one.
fn signed_array(data_type: &DataType, array: &ArrayRef) -> Option<ArrayRef> {
    match data_type {
        DataType::UInt8 => Some(signed_view::<UInt8Type, Int8Type>(array)),
        DataType::UInt16 => Some(signed_view::<UInt16Type, Int16Type>(array)),
        DataType::UInt32 => Some(signed_view::<UInt32Type, Int32Type>(array)),
        DataType::UInt64 => Some(signed_view::<UInt64Type, Int64Type>(array)),
        _ => None,
    }
}

fn signed_view<Unsigned: ArrowPrimitiveType, Signed: ArrowPrimitiveType>(array: &ArrayRef) -> ArrayRef {
    let array = array.as_primitive::<Unsigned>();
    let values = ScalarBuffer::from(array.values().inner().clone());
    Arc::new(arrow_array::PrimitiveArray::<Signed>::new(values, array.nulls().cloned()))
}

fn plain_float_list(field: &Field, child: &Field) -> bool {
    statement_read_step::plain_float_list_ok(
        field.metadata().is_empty(),
        child.metadata().is_empty(),
        child.name() == "$data$",
        matches!(child.data_type(), DataType::Float32 | DataType::Float64),
    )
}

fn plain_collection_field(field: &Field) -> bool {
    if !field.metadata().is_empty() { return false; }
    match field.data_type() {
        DataType::Struct(fields) => plain_struct(fields),
        DataType::List(child) => plain_list_child(true, child),
        DataType::FixedSizeList(child, width) => plain_list_child(*width > 0, child),
        data_type => statement_read_step::plain_collection_leaf_ok(true, data_type.is_unsigned_integer(), tracked_scalar(field)),
    }
}

fn plain_struct(fields: &arrow_schema::Fields) -> bool { fields.iter().all(|field| plain_collection_field(field)) }

fn plain_list_child(holds_elements: bool, child: &Field) -> bool {
    statement_read_step::plain_list_shape(holds_elements, child.name() == "$data$") && plain_collection_field(child)
}

fn compatible_collection(cell: ArrowCell<'_>, declared: &LogicalType, memory: &Arc<MemoryBudget>) -> bool {
    if !plain_collection_field(cell.field) { return false; }
    if cell.array.is_null(cell.row) { return true; }
    let Ok(_scratch) = cell.observed_type_bytes().and_then(|bytes| memory.reserve(bytes)) else {
        return false;
    };
    cell.observed_type().is_ok_and(|observed| observed == *unmarked(declared))
}

fn is_standard_tracked_scalar(data_type: &DataType) -> bool {
    data_type.is_integer()
        || matches!(
            data_type,
            DataType::Boolean
                | DataType::Utf8
                | DataType::Binary
                | DataType::Float32
                | DataType::Float64
                | DataType::Date32
                | DataType::Date64
                | DataType::Time32(_)
                | DataType::Time64(_)
                | DataType::Timestamp(..)
                | DataType::Duration(_)
        )
}

fn tracked_scalar(field: &Field) -> bool {
    // The claim's IID readers must see the same identity as the scalar binding.
    let extension = field.metadata().get(rtdb_columnar::EXTENSION_NAME_KEY)
        .map(|name| rtdb_columnar::ExtensionType::from_name(name));
    let kind = match (field.data_type(), extension) {
        (DataType::FixedSizeBinary(16), Some(Some(rtdb_columnar::ExtensionType::Uuid)))
        | (DataType::Utf8, Some(Some(rtdb_columnar::ExtensionType::Keyword))) => statement_read_step::TrackedScalarKind::KnownExtension,
        (DataType::Null, None) => statement_read_step::TrackedScalarKind::NullNoExt,
        (_, None) => statement_read_step::TrackedScalarKind::PlainNoExt,
        _ => statement_read_step::TrackedScalarKind::Unsupported,
    };
    statement_read_step::tracked_scalar_ok(
        kind,
        field.metadata().is_empty(),
        field.is_nullable(),
        is_standard_tracked_scalar(field.data_type()),
    )
}

pub(crate) fn protocol_violation(message: &str) -> Anomaly {
    Anomaly::from_code(
        crate::errors::PROTOCOL_VIOLATION,
        message,
    )
}

/// The session's pull port for a result and its delivery lease.
pub struct ResultCursor(QueryCursor);

impl From<QueryCursor> for ResultCursor {
    fn from(cursor: QueryCursor) -> Self {
        Self(cursor)
    }
}

impl ResultCursor {
    pub fn schema(&self) -> &Schema {
        self.0.schema()
    }

    pub fn statement_read(&self) -> StatementRead {
        StatementRead::new(Arc::clone(self.0.context()))
    }

    pub fn runtime_schema(&self) -> &Schema {
        self.0.runtime_schema()
    }

    /// When a transport that holds this cursor must judge its read again ([`StatementRead::judge_held`]).
    pub fn judged_until(&self) -> Option<bijection_effects::Tick> {
        self.0.context().judged_until()
    }

    pub async fn next_batch(&mut self) -> Result<Option<FundedBatch>> {
        self.0.next_batch().await
    }

    pub fn cancel(&mut self) {
        self.0.cancel();
    }

    /// Encodes a batch that this cursor gave, on the query's CPU allowance.
    pub fn encode<T>(&self, batch: &FundedBatch, encode: impl FnOnce(&FundedBatch) -> T) -> T {
        self.0.encode(batch, encode)
    }

    pub async fn encode_next_batch<T>(&mut self, encode: impl FnOnce(&FundedBatch) -> T) -> Result<Option<T>> {
        self.0.encode_next_batch(encode).await
    }

    pub fn check_delivery(&self) -> impl Future<Output = Result<()>> + Send + use<> {
        self.statement_read().check_delivery()
    }

    /// Rechecks the query context where the caller checks the database basis separately.
    pub fn check_context(&self) -> impl Future<Output = Result<()>> + Send + use<> {
        self.0.check_delivery()
    }

    pub fn record_consumer_error(&self) {
        self.0.record_consumer_error();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{
        BinaryArray, BooleanArray, FixedSizeListArray, Float32Array, Float64Array, Int64Array,
        ListArray, NullArray, StringArray, UInt64Array,
    };
    use arrow_buffer::{Buffer, OffsetBuffer};
    use rtdb_columnar::arguments::ArgumentLimits;

    #[test]
    fn statement_admission_and_returning_keep_one_read_future_in_place() {
        // Obtain the concrete type without needing a live database or polling the future.
        fn check<A, F: Future>(name: &str, _build: impl FnOnce(A) -> F) {
            let bytes = std::mem::size_of::<F>();
            assert!(bytes <= 16 * 1024, "{name} holds {bytes} bytes across cancellation");
        }

        type Connection = &'static mut Session;
        type Token = &'static CancellationToken;
        check("admit", |(session, token): (Connection, Token)| session.admit_statement_read(token));
        check("open", |(session, token): (Connection, Token)| session.open_statement_read(token, true));
        check("returning", |(session, sql, token): (Connection, &'static crate::PreparedSql, Token)| {
            session.execute_bound_returning(sql, None, token)
        });
    }

    #[test]
    fn only_a_statement_with_its_own_guard_can_check_delivery() {
        use rtdb_query::Unguarded;

        assert_eq!(statement_read_step::require_guard::<Unguarded>(None), Ok(()));
        for reason in [Unguarded::Transport, Unguarded::Fragment, Unguarded::Internal] {
            assert_eq!(statement_read_step::require_guard(Some(reason)), Err(reason));
            let refusal = crate::delivery::guarded(&DeliveryGuard::Unguarded(reason)).unwrap_err();
            assert_eq!(refusal.code, crate::errors::UNGUARDED_DELIVERY);
        }
    }

    fn admit_ipc(batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> ArgumentBatch {
        let ipc = rtdb_ipc::write_stream(batch.schema_ref(), std::slice::from_ref(batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let stream = rtdb_ipc::OwnedStream::read_buffer(Buffer::from_vec(ipc), memory).unwrap();
        ArgumentBatch::from_funded(stream.pages()[0].clone(), memory, ArgumentLimits::single_row()).unwrap()
    }

    #[test]
    fn plain_parameter_validation_needs_no_additional_schema_budget() {
        let memory = MemoryBudget::new(1 << 20);
        let batch =
            RecordBatch::try_from_iter([("p", Arc::new(Int64Array::from(vec![42])) as ArrayRef)])
                .unwrap();
        let parameters = admit_ipc(&batch, &memory);
        let _remaining = memory.reserve(memory.available_bytes()).unwrap();

        parameters.validate_columns(&memory).unwrap();
    }

    #[test]
    fn tracked_byte_binding_admits_annotations_but_needs_plain_present_cells() {
        let memory = MemoryBudget::new(1 << 20);
        for (column, metadata, admit) in [
            (
                Arc::new(BinaryArray::from(vec![&b"payload"[..]])) as ArrayRef,
                [("client", "annotation")],
                true,
            ),
            (
                Arc::new(BinaryArray::from(vec![None::<&[u8]>])) as ArrayRef,
                [("client", "annotation")],
                false,
            ),
        ] {
            let field = Field::new("p", DataType::Binary, true).with_metadata(metadata);
            let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![field])), vec![column]).unwrap();
            let parameters = ArgumentBatch::admit(batch, &memory, ArgumentLimits::single_row()).unwrap();
            assert!(!can_bind_arrow(&parameters, true, true, &memory));
            assert_eq!(binds_tracked_byte_arguments(parameters.batch().as_record_batch()), admit);
        }
    }

    #[test]
    fn all_byte_runs_require_plain_non_null_selected_values() {
        use arrow_array::{Int16Array, RunArray};

        let memory = MemoryBudget::new(1 << 20);
        let run_end = Int16Array::from(vec![1]);
        let binary = BinaryArray::from(vec![&b"\0\xfe\xff"[..]]);
        for (text, annotate, admit) in [
            (Some("é"), false, true),
            (Some("é"), true, false),
            (None, false, false),
        ] {
            let text = StringArray::from(vec![text]);
            let run_text = RunArray::<Int16Type>::try_new(&run_end, &text).unwrap();
            let run_binary = RunArray::<Int16Type>::try_new(&run_end, &binary).unwrap();
            let mut field = Field::new("p", run_text.data_type().clone(), false);
            if annotate {
                field = field.with_metadata([("client", "annotation")]);
            }
            let schema = Arc::new(ArrowSchema::new(vec![
                field,
                Field::new("q", run_binary.data_type().clone(), false),
            ]));
            let batch = RecordBatch::try_new(schema, vec![Arc::new(run_text), Arc::new(run_binary)]).unwrap();
            let parameters = ArgumentBatch::admit(batch, &memory, ArgumentLimits::single_row()).unwrap();

            assert!(!can_bind_plain_scalar_runs(parameters.batch().as_record_batch()));
            assert_eq!(can_bind_only_byte_runs(parameters.batch().as_record_batch()), admit);
        }
    }

    #[test]
    fn arrow_binding_accepts_scalar_and_type_preserving_float_list_profiles() {
        let memory = MemoryBudget::new(1 << 20);
        let signed = Arc::new(Int64Array::from(vec![Some(42)])) as ArrayRef;
        let item = Arc::new(Field::new("$data$", DataType::Float32, false));
        let list = |child, components: Vec<f32>| -> ArrayRef {
            let end = i32::try_from(components.len()).unwrap();
            Arc::new(ListArray::new(
                child,
                OffsetBuffer::new(ScalarBuffer::from(vec![0, end])),
                Arc::new(Float32Array::from(components)),
                None,
            ))
        };
        let fixed = Arc::new(FixedSizeListArray::new(
            Arc::clone(&item),
            2,
            Arc::new(Float32Array::from(vec![-0.0, 1.0])),
            None,
        )) as ArrayRef;
        for (other, annotated, expected) in [
            (Arc::new(BooleanArray::from(vec![true])) as ArrayRef, false, true),
            (Arc::new(Float32Array::from(vec![-0.0])) as ArrayRef, false, true),
            (Arc::new(Float64Array::from(vec![f64::NAN])) as ArrayRef, false, true),
            (Arc::new(Float64Array::from(vec![1.0])) as ArrayRef, true, true),
            (Arc::new(Float32Array::from(vec![None])) as ArrayRef, false, true),
            (Arc::new(Int64Array::from(vec![None])) as ArrayRef, false, true),
            (Arc::new(NullArray::new(1)) as ArrayRef, false, true),
            (Arc::new(UInt64Array::from(vec![u64::MAX])) as ArrayRef, false, true),
            (Arc::new(StringArray::from(vec!["text"])) as ArrayRef, false, true),
            (Arc::new(BinaryArray::from(vec![&b"\0\xff"[..]])) as ArrayRef, false, true),
            (list(Arc::clone(&item), vec![-0.0, 1.0]), false, true),
            (fixed, false, true),
            (list(Arc::clone(&item), vec![]), false, true),
            (list(Arc::new(item.as_ref().clone().with_nullable(true)), vec![1.0]), false, true),
            (list(item, vec![1.0]), true, false),
        ] {
            let mut field = Field::new("b", other.data_type().clone(), true);
            if annotated {
                field = field.with_metadata([("tag", "parameter")]);
            }
            let schema = Arc::new(ArrowSchema::new(vec![
                Field::new("a", DataType::Int64, false),
                field,
            ]));
            let batch = RecordBatch::try_new(schema, vec![Arc::clone(&signed), other]).unwrap();
            let parameters = admit_ipc(&batch, &memory);
            assert_eq!(can_bind_arrow(&parameters, false, true, &memory), expected);
            assert_eq!(can_bind_arrow(&parameters, true, true, &memory), expected && !annotated);
        }
    }

    #[test]
    fn mixed_parameters_admit_stable_integer_lists_and_keep_unstable_layouts_on_the_row_path() {
        let memory = MemoryBudget::new(1 << 20);
        let schema_cell = |child_name: &str, nullable: bool, values: Vec<Option<i64>>| {
            let len = values.len() as i32;
            let child = Arc::new(Field::new(child_name, DataType::Int64, nullable));
            Arc::new(ListArray::new(
                child,
                OffsetBuffer::new(vec![0, len].into()),
                Arc::new(Int64Array::from(values)),
                None,
            )) as ArrayRef
        };
        for (list, expected) in [
            (schema_cell("$data$", false, vec![Some(7)]), true),
            (schema_cell("$data$", true, vec![Some(7), None]), true),
            (schema_cell("$data$", false, vec![]), false),
            (schema_cell("client-name", false, vec![Some(7)]), false),
        ] {
            let id = Arc::new(UInt64Array::from(vec![7])) as ArrayRef;
            let batch = RecordBatch::try_from_iter([("id", id), ("xs", list)]).unwrap();
            let parameters = admit_ipc(&batch, &memory);
            parameters.validate_columns(&memory).unwrap();
            assert_eq!(can_bind_arrow(&parameters, true, true, &memory), expected);
            assert_eq!(can_bind_arrow(&parameters, false, true, &memory), expected);
            assert!(!can_bind_arrow(&parameters, false, false, &memory));
        }
    }

    #[test]
    fn unsigned_views_keep_the_ipc_values_and_validity() {
        let memory = MemoryBudget::new(1 << 20);
        for value in [Some(u64::MAX), None] {
            let source = Arc::new(UInt64Array::from(vec![value])) as ArrayRef;
            let batch = RecordBatch::try_from_iter([("u", source)]).unwrap();
            let parameters = admit_ipc(&batch, &memory);
            let signed = signed_batch(parameters.batch(), &memory).unwrap();
            let source = parameters
                .batch()
                .as_record_batch()
                .column(0)
                .as_primitive::<UInt64Type>();
            let array = signed.as_record_batch().column(0).as_primitive::<Int64Type>();
            assert_eq!(source.values().as_ptr().cast::<i64>(), array.values().as_ptr());
            assert_eq!(array.iter().next(), Some(value.map(|value| value as i64)));
            assert_eq!(
                parameters.batch().as_record_batch().schema_ref().field(0).data_type(),
                &DataType::UInt64
            );
        }
    }

    #[test]
    fn direct_binding_checks_eager_payload_bounds_without_retaining_row_memory() {
        let memory = MemoryBudget::new(1 << 22);
        let text = "x".repeat(1 << 14);
        let batch = RecordBatch::try_from_iter([(
            "p",
            Arc::new(StringArray::from(vec![text.as_str()])) as ArrayRef,
        )])
        .unwrap();
        let parameters = admit_ipc(&batch, &memory);
        let small = MemoryBudget::new(1 << 14);
        assert!(reserve_scalar_row_bound(parameters.batch().as_record_batch(), &small).is_err());
        assert_eq!(small.used_bytes(), 0);
        let before = memory.used_bytes();
        let reserved = reserve_scalar_row_bound(parameters.batch().as_record_batch(), &memory).unwrap();
        assert!(reserved.bytes() > text.len());
        drop(reserved);
        assert_eq!(memory.used_bytes(), before);
    }
}
