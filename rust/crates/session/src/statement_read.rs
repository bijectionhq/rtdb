use std::{sync::Arc, time::Instant};

use rtdb_cell::database_handle::read_capture::DatabaseRead;
use rtdb_cell::database_handle::delivery::DeliveryGrant;
use rtdb_columnar::OwnedBatch;
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{Binder, QualifiedTable, Schema, TableBinding};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, QueryContext, QueryCpu, QueryCursor, QueryOptions, open_source};
use rtdb_sql::DeferredStatementSyntax;
use rtdb_value::{error::{Anomaly, Result}, logical::{LogicalType, ScalarType, TimeUnit}, pg::PgType, id::TableRef, timestamp::Timestamp, value::Value};
use tokio_util::sync::CancellationToken;

use crate::{BoundSqlArguments, custody::CustodyScan, connection::{NativeSession, NativeSessionBackend, QueryBasis}, PreparedSql, QueryFiles, QueryHead, ScopedLabels, SharedPlans, StatementOptions, cut};

/// A captured statement basis shared by preparation and execution.
#[derive(Clone)]
pub struct StatementRead(pub(crate) Arc<QueryContext>);

/// The CPU allowance shared by statements on an enrolled read replica.
#[derive(Clone)]
pub struct ReadCpuAllowance(Arc<QueryCpu>);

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
        self.prepare_context_with_timezone(timezone, cancellation).await.map(StatementRead)
    }

    pub async fn open_statement_read(
        &mut self, cancellation: &CancellationToken, checked: bool,
    ) -> Result<StatementRead> {
        self.query_context_with(cancellation, checked).await.map(StatementRead)
    }

    pub async fn capture_statement_read(
        &mut self, cancellation: &CancellationToken,
    ) -> Result<(QueryBasis<B::Capture>, StatementRead)> {
        let (basis, context) = self.read_context(cancellation).await?;
        Ok((basis, StatementRead(context)))
    }

    pub async fn resume_statement_read(
        &mut self, basis: &QueryBasis<B::Capture>, cancellation: &CancellationToken,
    ) -> Result<StatementRead> {
        self.query_context_at(basis, cancellation).await.map(StatementRead)
    }
}

impl StatementRead {
    pub fn from_view(
        database: &str, files: &QueryFiles, read: Option<DatabaseRead>,
        memory: Arc<MemoryBudget>, clock: Timestamp, cancellation: &CancellationToken,
    ) -> Result<Self> {
        let snapshot = match read {
            Some(read) => crate::query_view::engine_snapshot(read, files.storage()),
            None => DatabaseSnapshot::without_partitions(Arc::clone(files.storage().engine_files()), open_source),
        };
        let catalog = CatalogSnapshot::new(database, [(database.to_owned(), snapshot)].into(), false)?;
        QueryContext::new(catalog, memory, clock, "UTC", QueryOptions::default(), cancellation).map(Self)
    }

    pub async fn retain_head(
        database: &str, files: &QueryFiles, mut head: QueryHead, memory: Arc<MemoryBudget>,
        deadline: Instant, cancellation: &CancellationToken,
    ) -> Result<Self> {
        let custody = head.custody_scan.take();
        let loaded = head.unloaded().await?;
        let snapshot = crate::query_view::engine_snapshot(loaded, files.storage());
        let time = head.cut.system_time;
        let catalog = CatalogSnapshot::new(database, [(database.to_owned(), snapshot)].into(), false)?
            .with_statement_residency(Arc::new(cut::HeadResidency::new(head, database.to_owned())));
        let read = Self(QueryContext::new(catalog, memory, time, "UTC", QueryOptions::default(), cancellation)?)
            .with_wire_cut(time, time.into())?.with_scoped_rows(database, None, custody.as_ref())?;
        read.0.retain_wire_scope(deadline).await?;
        Ok(read)
    }

    pub fn for_page(&self, cancellation: &CancellationToken) -> Self {
        Self(self.0.for_wire_scope_page(cancellation))
    }

    pub fn with_wire_cut(self, time: Timestamp, clock: rtdb_value::instant_text::Instant) -> Result<Self> {
        self.0.with_wire_cut(time, clock).map(Self)
    }

    pub fn replace_snapshot(
        self, read: DatabaseRead, files: Option<QueryFiles>, time: Timestamp, clock: rtdb_value::instant_text::Instant,
    ) -> Result<Self> {
        QueryFiles::replace_snapshot(self.0, read, files, time, clock).map(Self)
    }

    pub fn with_query_cpu(self, allowance: Option<&ReadCpuAllowance>) -> Self {
        Self(self.0.with_query_cpu(allowance.map(|allowance| Arc::clone(&allowance.0))))
    }

    pub fn with_scoped_rows(
        self, database: &str, labels: Option<&ScopedLabels>, custody: Option<&CustodyScan>,
    ) -> Result<Self> {
        let context = match labels {
            Some(labels) => self.0.with_label_filter(labels.filter(database)),
            None => self.0,
        };
        match custody {
            Some(scan) => scan.install(database, context).map(Self),
            None => Ok(Self(context)),
        }
    }

    pub fn check_cancelled(&self) -> Result<()> {
        self.0.check_cancelled()
    }

    pub fn retention_deadline(&self) -> Option<Instant> {
        self.0.retention_deadline()
    }

    pub fn timezone(&self) -> &str {
        &self.0.timezone
    }

    pub fn with_plaintext(self) -> Self {
        Self(self.0.with_plaintext())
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
        query.open_query(self.0, values).await.map(ResultCursor)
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

    pub fn reserve_rewrite(
        original_bytes: usize, rewritten_bytes: usize, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Arc<rtdb_budget::memory::MemoryReservation>>> {
        if rewritten_bytes <= original_bytes {
            return Ok(None);
        }
        let too_large = || postgres_protocol("Prepared statement is too large");
        let original = rtdb_sql::statement_syntax_estimate(original_bytes).ok_or_else(too_large)?;
        let rewritten = rtdb_sql::statement_syntax_estimate(rewritten_bytes).ok_or_else(too_large)?;
        memory.reserve(rewritten - original).map(Some)
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> {
        &self.0.memory
    }

    pub fn prepare_postgres(
        &self, source: &str, search_path: Vec<String>, oids: &[i32], plans: Option<&Arc<SharedPlans>>,
        syntax_error: impl FnOnce(Anomaly) -> Anomaly,
    ) -> Result<PreparedSql> {
        PreparedSql::prepare_postgres_with_syntax_error(source, &self.0, search_path, oids, plans, syntax_error)
    }

    pub(crate) fn prepare_postgres_statement(
        &self, syntax: DeferredStatementSyntax<'_>, search_path: Vec<String>, plans: Option<&Arc<SharedPlans>>,
    ) -> Result<PreparedSql> {
        PreparedSql::prepare_postgres_statement(syntax, &self.0, search_path, &[], plans)
    }

    pub fn prepare_postgres_copy(
        &self, source: &str, mut options: StatementOptions, oids: &[i32], plans: Option<&Arc<SharedPlans>>,
    ) -> Result<PreparedSql> {
        for (index, &oid) in oids.iter().enumerate() {
            if let Some(ty) = PgType::from_oid(oid).and_then(PgType::logical_type) {
                options.0.parameter_types.insert(index, ty.maybe());
            }
        }
        let query = options.prepare(source, &self.0, plans)?;
        if query.is_dml() {
            return Err(postgres_protocol("COPY TO requires a read query"));
        }
        if oids.len() > query.parameter_count() {
            return Err(postgres_protocol("Too many COPY parameter types"));
        }
        Ok(query)
    }

    pub async fn execute_postgres(
        self, query: &PreparedSql, arguments: Option<&BoundSqlArguments>,
    ) -> Result<ResultCursor> {
        match arguments {
            Some(args) => query.open_query_arrow_rows(self.0, args.page(), args.types()).await,
            None => query.open_query(self.0, Vec::new()).await,
        }.map(ResultCursor)
    }

    pub async fn execute_postgres_copy(
        self, query: &PreparedSql, arguments: Option<&BoundSqlArguments>,
    ) -> Result<ResultCursor> {
        let cursor = match arguments {
            Some(args) => query.try_open_query_arrow(self.0, args.page(), args.types()).await?
                .ok_or_else(|| postgres_protocol("Portal arguments have no rows"))?,
            None => query.open_query_columns_typed(self.0, Vec::new(), &[]).await?,
        };
        Ok(ResultCursor(cursor))
    }
}

pub(crate) fn postgres_protocol(message: &str) -> Anomaly {
    Anomaly::incorrect("xtdb.pgwire/protocol-violation", message).with_context("sql-state", "08P01".into())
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
        StatementRead(Arc::clone(self.0.context()))
    }

    pub fn runtime_schema(&self) -> &Schema {
        self.0.runtime_schema()
    }

    pub fn retention_deadline(&self) -> Option<Instant> {
        self.0.context().retention_deadline()
    }

    pub async fn next_batch(&mut self) -> Result<Option<OwnedBatch>> {
        self.0.next_batch().await
    }

    pub async fn encode_next_batch<T>(&mut self, encode: impl FnOnce(&OwnedBatch) -> T) -> Result<Option<T>> {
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
