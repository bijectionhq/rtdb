use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use rtdb_query::{PreparedQuery, QueryContext, QueryCursor};
use rtdb_value::{error::Result, logical::LogicalType, position::TransactionKey, value::Value};
use tokio_util::sync::CancellationToken;

use crate::connection::{QueryBasis, Session, SessionCapture, SessionService, TransactionWrite};

#[async_trait]
pub trait NativeSessionBackend: SessionService<Self::Capture, Self::Write> + 'static {
    type Capture: SessionCapture;
    type Write: TransactionWrite<Self::Capture>;
    type Attachment: Send + Sync;

    async fn reopen_settled(&self, database: &str);
    fn shared_plans(&self) -> Option<&Arc<crate::SharedPlans>>;
    /// A context for the session's statement at `basis`, observed through the host's observation and named by the
    /// session's `application_name`.
    async fn query_context(&self, database: &str, basis: &QueryBasis<Self::Capture>, application_name: &str, cancellation: &CancellationToken) -> Result<Arc<QueryContext>>;
    async fn inspection_context(&self, database: &str, basis: &QueryBasis<Self::Capture>, application_name: &str, cancellation: &CancellationToken) -> Result<Arc<QueryContext>>;
    async fn await_durable_source(&self, database: &str, cancellation: &CancellationToken) -> Result<()>;
    fn visible_databases(&self) -> Result<BTreeMap<String, Arc<Self::Attachment>>>;
}

pub struct NativeSession<B: NativeSessionBackend> {
    pub(crate) state: Session<B::Capture, B::Write>,
    pub(crate) service: Arc<B>,
}

impl<B: NativeSessionBackend> NativeSession<B> {
    pub fn new(service: Arc<B>, database: impl Into<String>, timezone: &str, parent: &CancellationToken) -> Result<Self> {
        let state = Session::new(service.clone(), database, timezone, parent)?;
        Ok(Self { state, service })
    }

    /// Waits up to the reopen wait window for a reopen of the session's database to attach the replacement, so
    /// that a command arriving while the reopen has no attachment runs on the replacement.
    pub async fn reopen_settled(&self) {
        self.service.reopen_settled(self.state.database()).await;
    }

    pub fn shared_plans(&self) -> Option<&Arc<crate::SharedPlans>> { self.service.shared_plans() }

    pub fn state(&self) -> &Session<B::Capture, B::Write> { &self.state }
    pub fn state_mut(&mut self) -> &mut Session<B::Capture, B::Write> { &mut self.state }

    /// Reserves a fresh system time by awaiting an ordered, fact-free source transaction.
    /// The key is durable in this database's history. Later transactions in that history have strictly greater system times.
    pub async fn reserve_ordered_present(&mut self) -> Result<TransactionKey> {
        self.state.reserve_ordered_present().await
    }

    pub async fn query_context(&mut self) -> Result<Arc<QueryContext>> {
        let basis = self.state.read_basis().await?;
        self.service.query_context(self.state.database(), &basis, self.state.application_name(), self.state.cancellation()).await
    }

    pub async fn query_sql(&mut self, sql: &str, arguments: Vec<Value>) -> Result<QueryCursor> {
        let basis = self.state.read_basis().await?;
        let claim_reads = basis.capture.as_ref().and_then(SessionCapture::claim_reads).cloned();
        let context = self.service.query_context(self.state.database(), &basis, self.state.application_name(), self.state.cancellation()).await?;
        let options = rtdb_sql::PrepareOptions { parameter_types: arguments.iter().enumerate().map(|(index, value)| (index, rtdb_columnar::execution_type(&value.logical_type()))).collect(), default_timezone: context.timezone.clone(), generate_series_end_exclusive: context.options.generate_series_end_exclusive, ..Default::default() };
        let (prepared, context) = crate::prepare_query_at_snapshot(sql, context, &options, &arguments).await?;
        if let Some(reads) = &claim_reads {
            reads.record(prepared.transaction_claim_footprint(&context, rtdb_eval::Parameters::Values(&arguments)));
        }
        prepared.execute_column_rows(context, arguments, None).await
    }
    pub async fn query_xtql(&mut self, source: &str, arguments: Vec<Value>) -> Result<QueryCursor> {
        let basis = self.state.read_basis().await?;
        let claim_reads = basis.capture.as_ref().and_then(SessionCapture::claim_reads).cloned();
        let context = self.service.query_context(self.state.database(), &basis, self.state.application_name(), self.state.cancellation()).await?;
        let options = rtdb_xtql::CompileOptions { parameter_types: arguments.iter().map(|value| rtdb_columnar::execution_type(&value.logical_type())).collect(), default_timezone: context.timezone.clone(), ..Default::default() };
        let prepared = rtdb_xtql::compile_in(source, &context.catalog, &options, &context.memory)?;
        let query = PreparedQuery::from_prepared(prepared, &context.memory)?;
        if let Some(reads) = &claim_reads {
            reads.record(query.transaction_claim_footprint(&context, rtdb_eval::Parameters::Values(&arguments)));
        }
        query.execute_column_rows(context, arguments, None).await
    }
}
