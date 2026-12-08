use std::{sync::Arc, time::Instant};

use rtdb_cell::database_handle::read_files::DatabaseFiles;
use rtdb_cell::database_handle::held_read::HeldRead;
use rtdb_cell::database_handle::delivery::DeliveryGrant;
use rtdb_columnar::FundedBatch;
use rtdb_budget::memory::MemoryBudget;
pub use rtdb_plan::Schema;
use rtdb_plan::{Binder, QualifiedTable, TableBinding};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, Observation, QueryContext, QueryCpu, QueryCursor, QueryHost, QueryOptions, ReadSettings, open_source};
use rtdb_sql::DeferredStatementSyntax;
use rtdb_value::{error::{Anomaly, Result}, logical::{LogicalType, ScalarType, TimeUnit}, id::TableRef, timestamp::Timestamp, value::Value};
use tokio_util::sync::CancellationToken;

use crate::{BoundSqlArguments, connection::{NativeSession, NativeSessionBackend, QueryBasis, SessionCapture}, PreparedSql, SharedPlans, StatementOptions};
use rtdb_query_scan::ReaderScope;

/// A captured statement basis shared by preparation and execution.
#[derive(Clone)]
pub struct StatementRead(
    pub(crate) Arc<QueryContext>,
    pub(crate) Option<Arc<rtdb_keys::claim_reads::ClaimReads>>,
);

impl StatementRead {
    pub(crate) fn new(context: Arc<QueryContext>) -> Self {
        Self(context, None)
    }

    pub(crate) fn with_claim_reads(mut self, reads: Option<Arc<rtdb_keys::claim_reads::ClaimReads>>) -> Self {
        self.1 = reads;
        self
    }

    /// This read with its statements' spans opened under `parent`, a caller's W3C trace context passed explicitly
    /// (pass G: no ambient trace slot); `None` keeps the parent the read was built with.
    pub fn under_trace_parent(self, parent: Option<rtdb_observe::SpanContext>) -> Self {
        match parent {
            Some(parent) => Self(self.0.under_span(Some(parent)), self.1),
            None => self,
        }
    }
}

/// The CPU allowance shared by statements on an enrolled read replica.
#[derive(Clone)]
pub struct ReadCpuAllowance(pub(crate) Arc<QueryCpu>);

impl ReadCpuAllowance {
    pub fn limited(
        millis_per_second: u64,
        cpu: Arc<dyn rtdb_effects::CpuMeter>,
        monotonic: Arc<dyn rtdb_effects::Monotonic>,
    ) -> Result<Self> {
        QueryCpu::limited(millis_per_second, cpu, monotonic).map(Self)
    }
}

impl<B: NativeSessionBackend> NativeSession<B> {
    pub async fn prepare_statement_read(
        &mut self, timezone: Option<&str>, cancellation: &CancellationToken,
    ) -> Result<StatementRead> {
        self.prepare_context_with_timezone(timezone, cancellation).await.map(StatementRead::new)
    }

    pub async fn open_statement_read(
        &mut self, cancellation: &CancellationToken, checked: bool,
    ) -> Result<StatementRead> {
        let basis = if checked { self.state.read_basis().await? } else { self.state.unchecked_read_basis().await? };
        let claim_reads = basis.capture.as_ref().and_then(SessionCapture::claim_reads).cloned();
        let context = self.query_context_at(&basis, cancellation).await?;
        Ok(StatementRead::new(context).with_claim_reads(claim_reads))
    }

    pub async fn capture_statement_read(
        &mut self, cancellation: &CancellationToken,
    ) -> Result<(QueryBasis<B::Capture>, StatementRead)> {
        let (basis, context) = self.read_context(cancellation).await?;
        let claim_reads = basis.capture.as_ref().and_then(SessionCapture::claim_reads).cloned();
        Ok((basis, StatementRead::new(context).with_claim_reads(claim_reads)))
    }

    pub async fn resume_statement_read(
        &mut self, basis: &QueryBasis<B::Capture>, cancellation: &CancellationToken,
    ) -> Result<StatementRead> {
        let claim_reads = basis.capture.as_ref().and_then(SessionCapture::claim_reads).cloned();
        let context = self.query_context_at(basis, cancellation).await?;
        Ok(StatementRead::new(context).with_claim_reads(claim_reads))
    }
}

impl StatementRead {
    /// An unrestricted read over a database with no partition, which holds no table, observed through `observation`.
    pub fn without_partitions(
        database: &str, storage: &DatabaseFiles, memory: Arc<MemoryBudget>, clock: Timestamp, observation: Observation,
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        let snapshot = DatabaseSnapshot::without_partitions(Arc::clone(storage.engine_files()), open_source);
        Self::over(database, snapshot, memory, ReadSettings::at(clock, "UTC"), observation, cancellation)
    }

    /// A read over the cell's admitted `read` for a reader in `reader_scope`, whose statements each open the stored
    /// tables they scan (Pass J §3.1), observed through `observation`.
    #[allow(clippy::too_many_arguments)]
    pub fn admitted(
        database: &str, storage: &DatabaseFiles, read: HeldRead, memory: Arc<MemoryBudget>, clock: Timestamp,
        reader_scope: ReaderScope, observation: Observation, cancellation: &CancellationToken,
    ) -> Result<Self> {
        let settings = ReadSettings { reader_scope, ..ReadSettings::at(clock, "UTC") };
        Self::over(database, crate::admitted_snapshot(read, storage)?, memory, settings, observation, cancellation)
    }

    fn over(
        database: &str, snapshot: DatabaseSnapshot, memory: Arc<MemoryBudget>, settings: ReadSettings, observation: Observation,
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        let catalog = CatalogSnapshot::new(database, [(database.to_owned(), snapshot)].into())?;
        QueryContext::hosted(catalog, QueryHost::detached(), observation, settings, memory, QueryOptions::default(), cancellation, cancellation)
            .map(StatementRead::new)
    }

    pub fn for_page(&self, cancellation: &CancellationToken) -> Self {
        Self(self.0.for_wire_scope_page(cancellation), self.1.clone())
    }

    pub fn check_cancelled(&self) -> Result<()> {
        self.0.check_cancelled()
    }

    pub fn retention_deadline(&self) -> Option<rtdb_effects::Tick> {
        self.0.retention_deadline()
    }

    pub fn timezone(&self) -> &str {
        &self.0.timezone
    }

    pub async fn check_reading(&self) -> Result<()> {
        self.0.reading(async { Ok(()) }).await
    }

    pub async fn delivery_grant(&self) -> Result<DeliveryGrant> {
        self.0.delivery_grant().await.map(DeliveryGrant::from)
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

    pub fn visible_time(&self, name: &str) -> Result<Option<rtdb_value::instant_text::Instant>> {
        let database = self.0.catalog.database(name)?;
        Ok(database.partitions().first().and_then(|snapshot| snapshot.tx_basis().map(|head| {
            snapshot.system_time_cap().map_or(head.system_time, |cap| cap.min(head.system_time)).into()
        })))
    }

    pub fn prepare(
        &self, options: StatementOptions, source: &str, plans: Option<&Arc<SharedPlans>>,
    ) -> Result<PreparedSql> {
        options.prepare(source, &self.0, plans)
    }

    pub fn result_schema(
        &self, prepared: &PreparedSql, types: &[LogicalType],
    ) -> Result<Arc<rtdb_query_operators::RuntimeSchema>> {
        prepared.result_schema(&self.0, types)
    }

    pub async fn execute(self, query: &PreparedSql, values: Vec<Value>) -> Result<ResultCursor> {
        query.open_query_with_claims(self.0, values, self.1.as_deref()).await.map(ResultCursor)
    }

    pub fn clock_result(self) -> Result<ResultCursor> {
        let context = self.0;
        let reservation = context.memory.reserve(8192)?;
        let timezone = Some(context.timezone.clone());
        let unit = TimeUnit::Microsecond;
        let ty = LogicalType::Scalar(ScalarType::Timestamp { unit, timezone: timezone.clone() });
        let field = Binder::default().field("clock_time", None, ty)?;
        let schema = Schema::new(vec![field])?;
        let value = Value::Timestamp { value: context.current_time.as_micros()?.0, unit, timezone };
        QueryCursor::from_rows(schema, vec![vec![value]], context, reservation).map(ResultCursor)
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> {
        &self.0.memory
    }

    pub fn prepare_typed(
        &self,
        source: &str,
        search_path: Vec<String>,
        parameter_hints: &[Option<LogicalType>],
        resolve_result_schema: bool,
        plans: Option<&Arc<SharedPlans>>,
        syntax_error: impl FnOnce(Anomaly) -> Anomaly,
    ) -> Result<PreparedSql> {
        PreparedSql::prepare_typed_with_syntax_error(
            source,
            &self.0,
            search_path,
            parameter_hints,
            resolve_result_schema,
            plans,
            syntax_error,
        )
    }

    pub(crate) fn prepare_statement(
        &self,
        syntax: DeferredStatementSyntax<'_>,
        search_path: Vec<String>,
        plans: Option<&Arc<SharedPlans>>,
    ) -> Result<PreparedSql> {
        PreparedSql::prepare_typed_statement(syntax, &self.0, search_path, &[], true, plans)
    }

    pub fn prepare_copy_query(
        &self,
        source: &str,
        mut options: StatementOptions,
        parameter_hints: &[Option<LogicalType>],
        plans: Option<&Arc<SharedPlans>>,
    ) -> Result<PreparedSql> {
        for (index, hint) in parameter_hints.iter().enumerate() {
            if let Some(ty) = hint {
                options.0.parameter_types.insert(index, ty.clone().maybe());
            }
        }
        let query = options.prepare(source, &self.0, plans)?;
        if query.is_dml() {
            return Err(protocol_violation("COPY TO requires a read query"));
        }
        if parameter_hints.len() > query.parameter_count() {
            return Err(protocol_violation("Too many COPY parameter types"));
        }
        Ok(query)
    }

    pub async fn execute_rows(
        self,
        query: &PreparedSql,
        arguments: Option<&BoundSqlArguments>,
    ) -> Result<ResultCursor> {
        match arguments {
            Some(args) => query.open_query_arrow_rows_with_claims(self.0, args.page(), args.types(), self.1.as_deref()).await,
            None => query.open_query_with_claims(self.0, Vec::new(), self.1.as_deref()).await,
        }
        .map(ResultCursor)
    }

    pub async fn execute_copy(
        self,
        query: &PreparedSql,
        arguments: Option<&BoundSqlArguments>,
    ) -> Result<ResultCursor> {
        let cursor = match arguments {
            Some(args) => query
                .try_open_query_arrow_with_claims(self.0, args.page(), args.types(), self.1.as_deref())
                .await?
                .ok_or_else(|| protocol_violation("Portal arguments have no rows"))?,
            None => query.open_query_columns_typed_with_claims(self.0, Vec::new(), &[], self.1.as_deref()).await?,
        };
        Ok(ResultCursor(cursor))
    }
}

pub(crate) fn protocol_violation(message: &str) -> Anomaly {
    Anomaly::from_code(
        rtdb_value::error::Code::new(
            "rtdb.session/protocol-violation",
            rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::ProtocolViolation),
        ),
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

    pub fn retention_deadline(&self) -> Option<rtdb_effects::Tick> {
        self.0.context().retention_deadline()
    }

    pub async fn next_batch(&mut self) -> Result<Option<FundedBatch>> {
        self.0.next_batch().await
    }

    pub async fn encode_next_batch<T>(&mut self, encode: impl FnOnce(&FundedBatch) -> T) -> Result<Option<T>> {
        self.0.encode_next_batch(encode).await
    }

    pub fn delivery_grant(&self) -> impl Future<Output = Result<DeliveryGrant>> + Send + use<> {
        let grant = self.0.delivery_grant();
        async move { grant.await.map(DeliveryGrant::from) }
    }

    pub fn record_consumer_error(&self) {
        self.0.record_consumer_error();
    }
}
