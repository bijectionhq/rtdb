use std::{sync::Arc, time::Instant};

use rtdb_cell::delivery::DeliveryGrant;
use rtdb_columnar::{MemoryBudget, OwnedBatch};
use rtdb_plan::Schema;
use rtdb_query::{QueryContext, QueryCursor};
use rtdb_sql::DeferredStatementSyntax;
use rtdb_types::{Anomaly, PgType, Result};
use tokio_util::sync::CancellationToken;

use crate::{BoundSqlArguments, NativeSession, NativeSessionBackend, PreparedSql, ResultSignaturePolicy, SharedPlans, StatementOptions};

/// A captured statement basis shared by preparation and execution.
pub struct StatementRead(Arc<QueryContext>);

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
}

impl StatementRead {
    pub fn reserve_rewrite(
        original_bytes: usize, rewritten_bytes: usize, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Arc<rtdb_columnar::MemoryReservation>>> {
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

fn postgres_protocol(message: &str) -> Anomaly {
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
