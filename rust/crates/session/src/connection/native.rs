use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use rtdb_columnar::read_value;
use rtdb_query::{PreparedQuery, QueryContext, QueryCursor};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, logical::LogicalType, ordered::StructFields, position::{TimeBasis, TransactionKey}, value::Value};
use tokio_util::sync::CancellationToken;

use crate::{connection::{QueryBasis, Session, SessionCapture, SessionService, TransactionWrite}, prepare_query};
use crate::connection::placed_receipts::AwaitAuthority;

mod durable_range;
mod funded_mutation_clock;
mod transaction_evidence;

pub use durable_range::{DurableRange, MAX_DURABLE_RANGE_BYTES};
pub use funded_mutation_clock::{FundedMutationClock, MAX_FUNDED_MUTATION_CLOCK_TOKEN_BYTES};

#[async_trait]
pub trait NativeSessionBackend: SessionService<Self::Capture, Self::Write> + 'static {
    type Capture: SessionCapture;
    type Write: TransactionWrite<Self::Capture>;
    type Attachment: Send + Sync;

    async fn reopen_settled(&self, database: &str);
    fn with_receipt<R>(&self, action: impl FnOnce(&AwaitAuthority) -> Result<R>) -> Result<R>;
    fn shared_plans(&self) -> Option<&Arc<crate::SharedPlans>>;
    fn tracer(&self) -> Option<Arc<dyn rtdb_observe::Tracer>>;
    fn has_decision_clock(&self) -> bool;
    async fn funded_observation_context(&self, database: &str, basis: &QueryBasis<Self::Capture>, cancellation: &CancellationToken) -> Result<Arc<QueryContext>>;
    async fn query_context(&self, database: &str, basis: &QueryBasis<Self::Capture>, cancellation: &CancellationToken) -> Result<Arc<QueryContext>>;
    async fn inspection_context(&self, database: &str, basis: &QueryBasis<Self::Capture>, cancellation: &CancellationToken) -> Result<Arc<QueryContext>>;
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
    /// Identifies the placed replica history of this authenticated attachment.
    pub fn placed_history(&self) -> Result<Option<rtdb_format::PlacedAttemptScope>> {
        self.service.with_receipt(|authority| Ok(authority.codec().map(|codec| codec.scope())))
    }

    /// Reserves a fresh system time by awaiting an ordered, fact-free source transaction.
    /// The key is durable in this database's history. Later transactions in that history have strictly greater system times.
    pub async fn reserve_ordered_present(&mut self) -> Result<TransactionKey> {
        self.state.reserve_ordered_present().await
    }
    /// Reads an acceptance observation by the exact installed transaction key.
    pub async fn funded_commit_observation(&self, key: TransactionKey) -> Result<Option<rtdb_cell::database_handle::decision_clock::AcceptedObservation>> {
        if !self.service.has_decision_clock() { return Ok(None); }
        let basis = QueryBasis { snapshot: TimeBasis::default(), capture: None, resume_token: None,
            has_await_floor: false, snapshot_time: None, current_time: self.service.query_instant(), timezone: self.state.session_timezone().to_owned() };
        let context = self.service.funded_observation_context(self.state.database(), &basis, self.state.cancellation()).await?;
        ordered_commit_observation(context, key).await
    }

    pub async fn query_context(&mut self) -> Result<Arc<QueryContext>> {
        let basis = self.state.read_basis().await?;
        Ok(self.instrument_query_context(self.service.query_context(self.state.database(), &basis, self.state.cancellation()).await?))
    }

    pub async fn query_sql(&mut self, sql: &str, arguments: Vec<Value>) -> Result<QueryCursor> {
        let context = self.query_context().await?;
        let options = rtdb_sql::PrepareOptions { parameter_types: arguments.iter().enumerate().map(|(index, value)| (index, rtdb_columnar::execution_type(&value.logical_type()))).collect(), default_timezone: context.timezone.clone(), generate_series_end_exclusive: context.options.generate_series_end_exclusive, ..Default::default() };
        let (prepared, context) = crate::prepare_query_at_snapshot(sql, context, &options, &arguments).await?;
        prepared.execute_column_rows(context, arguments, None).await
    }
    pub async fn query_xtql(&mut self, source: &str, arguments: Vec<Value>) -> Result<QueryCursor> {
        let context = self.query_context().await?;
        let options = rtdb_xtql::CompileOptions { parameter_types: arguments.iter().map(|value| rtdb_columnar::execution_type(&value.logical_type())).collect(), default_timezone: context.timezone.clone(), ..Default::default() };
        let prepared = rtdb_xtql::compile_in(source, &context.catalog, &options, &context.memory)?;
        PreparedQuery::from_prepared(prepared, &context.memory)?.execute_column_rows(context, arguments, None).await
    }

    /// Opens a logical relation against the same transaction read basis as SQL and XTQL.
    /// The operation token belongs to this session's cancellation tree.
    pub async fn query_ra(&mut self, source: &str, arguments: StructFields<Value>, cancellation: &CancellationToken) -> Result<QueryCursor> {
        let database = self.state.database().to_owned();
        let context = self.query_context_for(&database, cancellation).await?;
        let overflow = || Anomaly::incorrect("rtdb.query/parameter-size", "Logical relation parameter metadata exceeds addressable memory").with_kind(rtdb_value::error::AnomalyKind::ProgramLimitExceeded);
        let per_name = std::mem::size_of::<(String, (usize, LogicalType))>() * 16 + 256;
        let metadata_bytes = arguments.iter().try_fold(4096usize, |total, (name, value)| {
            let names = name.len().checked_mul(4).ok_or_else(overflow)?;
            let types = value.retained_bytes()?.checked_mul(16).ok_or_else(overflow)?;
            total.checked_add(per_name).and_then(|bytes| bytes.checked_add(names))
                .and_then(|bytes| bytes.checked_add(types)).ok_or_else(overflow)
        })?;
        let metadata = context.memory.reserve(metadata_bytes)?;
        let named_parameters = arguments.iter().enumerate().map(|(index, (name, value))| {
            (name.clone(), (index, rtdb_columnar::execution_type(&value.logical_type())))
        }).collect();
        let options = rtdb_xtql::CompileOptions { named_parameters, default_timezone: context.timezone.clone(), ..Default::default() };
        let prepared = rtdb_xtql::compile_ra_in(source, &context.catalog, &options, &context.memory)?;
        let query = PreparedQuery::from_prepared(prepared, &context.memory)?;
        drop(options);
        drop(metadata);
        let container_bytes = arguments.len().checked_mul(std::mem::size_of::<Value>())
            .and_then(|bytes| bytes.checked_add(256)).ok_or_else(overflow)?;
        let _container = context.memory.reserve(container_bytes)?;
        query.execute_pages(context, arguments.into_values().collect()).await
    }

    pub async fn query_ra_arrow(&mut self, source: &str, names: &[String], arguments: &rtdb_tx::values::SqlArguments, cancellation: &CancellationToken) -> Result<QueryCursor> {
        let batch = arguments.single_arrow_page().filter(|batch| batch.batch().num_rows() == 1)
            .ok_or_else(|| Anomaly::incorrect("rtdb.query/parameter-row", "Logical relation arguments require one Arrow row"))?;
        let database = self.state.database().to_owned();
        let context = self.query_context_for(&database, cancellation).await?;
        let overflow = || Anomaly::incorrect("rtdb.query/parameter-size", "Logical relation parameter metadata exceeds addressable memory").with_kind(rtdb_value::error::AnomalyKind::ProgramLimitExceeded);
        let per_name = std::mem::size_of::<(String, (usize, LogicalType))>() * 16 + 256;
        let metadata_bytes = names.iter().zip(arguments.types()).try_fold(4096usize, |total, (name, ty)| {
            let names = name.len().checked_mul(4).ok_or_else(overflow)?;
            let types = ty.retained_bytes()?.checked_mul(16).ok_or_else(overflow)?;
            total.checked_add(per_name).and_then(|bytes| bytes.checked_add(names))
                .and_then(|bytes| bytes.checked_add(types)).ok_or_else(overflow)
        })?;
        let _metadata = context.memory.reserve(metadata_bytes)?;
        let named_parameters = names.iter().cloned().zip(arguments.execution_types()).enumerate()
            .map(|(index, (name, ty))| (name, (index, ty))).collect::<BTreeMap<_, _>>();
        if named_parameters.len() != names.len() || names.len() != batch.batch().num_columns() {
            return Err(Anomaly::incorrect("rtdb.query/parameter-row", "Logical relation arguments require unique column names"));
        }
        let options = rtdb_xtql::CompileOptions { named_parameters, default_timezone: context.timezone.clone(), ..Default::default() };
        let prepared = rtdb_xtql::compile_ra_in(source, &context.catalog, &options, &context.memory)?;
        let query = PreparedQuery::from_prepared(prepared, &context.memory)?;
        drop(options);
        drop(_metadata);
        query.execute_arrow_pages(context, batch.clone(), arguments.types()).await
    }
}

async fn ordered_commit_observation(
    context: Arc<QueryContext>, key: TransactionKey,
) -> Result<Option<rtdb_cell::database_handle::decision_clock::AcceptedObservation>> {
    let unavailable = || Anomaly::new(AnomalyCategory::Unavailable, "rtdb.owned/no-acceptance-observation",
        "The original ordered receipt has no verified receiver clock observation");
    let args = vec![Value::I64(key.tx_id.0)];
    let options = rtdb_sql::PrepareOptions {
        parameter_types: args.iter().enumerate().map(|(index, value)| (index, value.logical_type())).collect(),
        default_timezone: context.timezone.clone(),
        ..Default::default()
    };
    let mut cursor = prepare_query(
        "SELECT _id, system_time, decision_clock FROM xt.txs FOR ALL VALID_TIME WHERE _id = ? AND committed",
        &context, &options,
    )?.execute(context, args).await?;
    let batch = cursor.next_batch().await?.filter(|batch| batch.batch().num_rows() == 1).ok_or_else(unavailable)?;
    if cursor.next_batch().await?.is_some() { return Err(unavailable()); }
    let batch = batch.batch();
    if !transaction_evidence::matches_transaction_result(batch, false, key)? {
        return Err(unavailable());
    }
    let Value::Binary(bytes) = read_value(batch.schema_ref().field(2), batch.column(2).as_ref(), 0)? else {
        return Err(unavailable());
    };
    rtdb_cell::database_handle::decision_clock::AcceptedObservation::decode(&bytes, key.tx_id).map(Some)
}
