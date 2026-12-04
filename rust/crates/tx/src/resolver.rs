use rtdb_types::transit_value::AnomalyTransitContext;
use rtdb_fold::OwnedRelationFold;
use rtdb_types::StructFields;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::num::NonZeroU32;
use std::sync::Arc;

use async_trait::async_trait;
use prost::Message;
use arrow_array::{Array, ArrayRef, RecordBatch, cast::AsArray};
use arrow_schema::{DataType, Schema};
use rtdb_columnar::{ArrowCell, EntityIdRef, MemoryBudget, MemoryReservation, OwnedBatch};
use rtdb_format::{envelope::{ReplicaBody, ReplicaEnvelope}, data::{StoredEvent, StoredOperation}, generated::xtdb::log::proto::{AcceptanceStage, ResolvedTx as WireResolvedTx, resolved_tx::DbOp}};
use rtdb_format::transit::{self, TransitValue as T};
use rtdb_index::{Snapshot, StagedWrite, TransactionBuffer};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryCursor, QueryOptions};
use rtdb_storage::cache::BufferPool;
use rtdb_types::{Anomaly, AnomalyCategory, EntityId, EventHeader, EventOp, Iid, Interval, LogicalType, OwnedRelation, PLACED_ATTEMPT_OUTCOME_TABLE, Result, ScalarType, SourcePosition, TableRef, TimeUnit, Timestamp, TransactionKey, TxId, Value, kernel::Pos};
use rtdb_format::PlacedAttempt;
use rtdb_types::{ROOT_ROW_CARRIERS, RootRowCarrier, SHARED_COLUMN_CARRIERS, SharedColumnCarrierPrefix};
use tokio_util::sync::CancellationToken;

use crate::bounded_retry::is_bounded_receipts_table;
use crate::control_order;
use crate::replay_submission::{ReplaySubmission, duplicate_replay, is_replay_table, replay_table};
use crate::resolve::{PredecessorHead, Resolve, ResolveInput, ResolveOutcome, ResolveRequest};
use crate::source_failure::{self, SourceFailure};
use crate::system_time::{DEFAULT_SYSTEM_TIME_LEAD_MICROS, TimeReq, assign, time_refusal};
use crate::values::{BoundArgumentRow, IngestMode, OwnedRowLayout, plain_scalar_field};
use crate::writer::{TransactionWriter, WriteQueryCursor, WriteTransaction, WriterPublication, WriterResult};
use crate::{
    ArrowDocumentWrite, ArrowDocuments, SourceTransaction, SubmitOptions, TransactionResult, TxOp,
    UserMetadata,
    source::{Operation, SourceGuard, decode_arguments, is_reserved_write_schema, table_name},
};

mod hosted_control;
mod mutation_plans;
#[cfg(test)]
use mutation_plans::MutationPlans;
mod relation_adoption;
mod prepared_landing;
mod prepared_landing_basis;
pub(crate) use prepared_landing::{PreparedLanding, is_landing as is_prepared_landing};
mod constraint_receipt;
mod resolution_candidate;
mod footprint_grant;
mod footprint_grant_state;
pub use footprint_grant_state::FootprintGrantOptions;
mod owned_flight_decision;
use owned_flight_decision::{PrimaryResult, Publish, select_publication, stage_marker};
mod schedule_order;
mod retry;
mod retention;
mod sql_argument_table;

mod interactive;
pub use interactive::InteractiveTransaction;
mod writer_batch;
pub use writer_batch::WriterBatch;
pub(crate) use interactive::PreparedInteractive;
pub use retention::installed_receipt_time;
mod fixed_range;
pub(crate) mod ordered_micros;
mod replay_constraints;
mod replay_worlds;
mod replay_rank;
mod erasure_admission;
mod footprint;
mod owned_capacity;
use crate::hosted_control::HOSTED_CAPACITY_DECLARATIONS;
use owned_capacity::OwnedCapacityChanges;
mod owned_unique;
mod positioned_control;
use owned_unique::OwnedUniqueChanges;
mod world_constraints;
pub use world_constraints::{ArchivedWorldConstraints, AssertionFenceClaim, AssertionFenceWorldWinner, PreparedFamilyDerivative, WorldConstraintArchive};

pub const IDEMPOTENCY_GUARD_RESULT: &str = "rtdb/idempotency-guard";

pub trait TransactionAuthorization: Send + Sync {
    /// Rejects an absent principal or a principal without the reference superuser authority.
    fn check_role_membership(&self, database: &str, principal: Option<&str>) -> Result<()>;
    /// Identifies the configured principal entitled to order hosted control effects.
    fn is_hosted_control_owner(&self, _principal: &str) -> bool { false }
}

#[derive(Clone)]
pub struct ResolveContext {
    pub footprint_grants: FootprintGrantOptions,
    pub decision_clock: Option<Arc<dyn crate::DecisionClock>>,
    pub write_event_origins: bool,
    pub owned_witness_scope: Option<rtdb_format::PlacedAttemptScope>,
    pub world_constraints: Option<Arc<dyn WorldConstraintArchive>>,
    pub database: String,
    pub storage: Arc<BufferPool>,
    pub memory: Arc<MemoryBudget>,
    pub query_options: QueryOptions,
    pub scan_accelerators: Arc<[Arc<dyn rtdb_query::ScanAccelerator>]>,
    /// The side index a spatial readiness check asks; without one, no spatial path is ready.
    pub path_extension: Option<Arc<dyn rtdb_query::PathExtension>>,
    pub cancellation: CancellationToken,
    pub default_tz: String,
    pub authorization: Arc<dyn TransactionAuthorization>,
    pub execution_observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
    pub tracer: Option<Arc<dyn rtdb_observe::Tracer>>,
}

impl ResolveContext {
    fn query_context(&self, snapshot: Snapshot, time: Timestamp, timezone: &str, parent: Option<rtdb_observe::SpanContext>) -> Result<Arc<QueryContext>> {
        let catalog = CatalogSnapshot::new(self.database.clone(), BTreeMap::from([(self.database.clone(), DatabaseSnapshot::unfiltered(vec![snapshot], Arc::clone(&self.storage)))]), true)?;
        Ok(QueryContext::new(catalog, Arc::clone(&self.memory), time, timezone, self.query_options.clone(), &self.cancellation)?
            .with_accelerators(Arc::clone(&self.scan_accelerators)).with_tracer(self.tracer.clone(), parent))
    }
    fn transaction_span(&self, parent: Option<rtdb_observe::SpanContext>, name: &str, attributes: &[(&str, rtdb_observe::TraceValue<'_>)]) -> Option<Box<dyn rtdb_observe::TraceSpan>> {
        self.tracer.as_ref().filter(|tracer| tracer.transaction_enabled()).and_then(|tracer| tracer.start(parent, name, attributes))
    }
    fn check_cancelled(&self) -> Result<()> {
        if self.cancellation.is_cancelled() { Err(Anomaly::new(AnomalyCategory::Interrupted, "xtdb/transaction-cancelled", "Transaction resolution was cancelled")) } else { Ok(()) }
    }
}

async fn open_read_query(context: Arc<QueryContext>, sql: &str, arguments: Vec<Value>) -> Result<QueryCursor> {
    let options = rtdb_sql::PrepareOptions { parameter_types: arguments.iter().enumerate().map(|(index, value)| (index, rtdb_columnar::execution_type(&value.logical_type()))).collect(), default_timezone: context.timezone.clone(), generate_series_end_exclusive: context.options.generate_series_end_exclusive, ..Default::default() };
    let query = {
        let _syntax = admit_sql_syntax(sql, &context.memory)?;
        let prepared = rtdb_sql::prepare_in(sql, &context.catalog, &options, &context.memory)?;
        PreparedQuery::from_prepared(prepared, &context.memory)?
    };
    query.execute_with_text(context, arguments, Some(sql)).await
}

pub struct OwnedReplicaBody { body: ReplicaBody, _reservation: Arc<MemoryReservation>, _table_reservations: Vec<Arc<MemoryReservation>> }
impl OwnedReplicaBody {
    pub fn body(&self) -> &ReplicaBody { &self.body }
    fn acceptance_stage(&self) -> Option<&AcceptanceStage> {
        let ReplicaBody::ResolvedTx(tx) = &self.body else { return None; };
        tx.acceptance_stage.as_ref()
    }
}

#[derive(Clone, Copy)]
enum ResolvedInput {
    Position(SourcePosition),
    Placed(PlacedAttempt),
}

impl ResolvedInput {
    fn position(self) -> SourcePosition {
        match self { Self::Position(position) => position, Self::Placed(attempt) => attempt.position() }
    }
}

pub struct ResolvedTx {
    writes: Arc<StagedWrite>,
    result: TransactionResult,
    input: ResolvedInput,
    external_token: Option<Vec<u8>>,
    db_op: Option<DbOp>,
    inline_replica: Option<OwnedReplicaBody>,
    _reservation: Arc<MemoryReservation>,
}

impl ResolvedTx {
    fn new(writes: StagedWrite, result: TransactionResult, input: ResolvedInput, token: Option<Vec<u8>>, db_op: Option<DbOp>, context: &ResolveContext) -> Result<Self> {
        let bound = 4096usize.checked_add(token.as_ref().map_or(0, Vec::capacity)).and_then(|bytes| bytes.checked_add(db_op_bytes(db_op.as_ref()).ok()?)).and_then(|bytes| bytes.checked_add(result.error().map(crate::values::anomaly_bytes).transpose().ok()?.unwrap_or(0))).ok_or_else(overflow)?;
        let reservation = context.memory.reserve(bound)?;
        let writes = if context.write_event_origins && writes.row_count()? > 0 { writes.assign_event_origins(&context.memory)? } else { writes };
        Ok(Self { writes: Arc::new(writes), result, input, external_token: token, db_op, inline_replica: None, _reservation: reservation })
    }

    pub fn writes(&self) -> &Arc<StagedWrite> { &self.writes }
    pub fn result(&self) -> &TransactionResult { &self.result }
    pub fn source_position(&self) -> SourcePosition { self.input.position() }
    pub fn placed_attempt(&self) -> Option<PlacedAttempt> {
        match self.input { ResolvedInput::Placed(attempt) => Some(attempt), ResolvedInput::Position(_) => None }
    }
    pub fn external_token(&self) -> Option<&[u8]> { self.external_token.as_deref() }
    pub fn db_op(&self) -> Option<&DbOp> { self.db_op.as_ref() }
    pub fn inline_replica_body(&self) -> Option<&ReplicaBody> { self.inline_replica.as_ref().map(OwnedReplicaBody::body) }
    pub fn staging_clock_upper(&self) -> Option<Timestamp> {
        self.inline_replica.as_ref()?.acceptance_stage()?.clock_upper_micros.map(Timestamp)
    }

    fn prepare_inline_replica(&mut self, writer: Option<&WriterPublication<'_>>, until: Timestamp, log_before: Option<rtdb_types::TimedLogCutoff>, memory: &Arc<MemoryBudget>) -> Result<()> {
        let (writer, maximum) = if log_before.is_some() {
            writer.and_then(|writer| writer.maximum_timed_original_bytes.map(|maximum| (writer, maximum)))
                .ok_or_else(|| Anomaly::unsupported(
                    "rtdb.owned/timed-original-quorum-unavailable",
                    "The installed log cannot enforce the original quorum cutoff",
                ))?
        } else {
            writer.and_then(|writer| writer.maximum_inline_bytes.map(|maximum| (writer, maximum)))
                .ok_or_else(|| Anomaly::unsupported("rtdb.owned/replica-inline-unavailable", "The writer has no installed inline replica limit"))?
        };
        // The sample uses a fixed-width field. Reserving it before the
        // capacity check makes substituting the live sample size invariant.
        // The sealed log cutoff and certificate digest are the only source
        // for the guarded append, so the frame cannot name other clock evidence.
        let mut body = self.encode_replica_body(memory, Some(AcceptanceStage {
            clock_upper_micros: Some(0), cutoff_micros: Some(until.0),
            log_cutoff_micros: log_before.map(|cutoff| cutoff.before().0),
            clock_certificate_sha256: log_before.map(|cutoff| cutoff.certificate_sha256().to_vec()),
        }))?;
        if ReplicaEnvelope::maximum_encoded_len(body.body()) > maximum {
            return Err(Anomaly::incorrect("rtdb.owned/replica-inline-bound", "The resolved transaction exceeds the writer's inline replica limit").with_kind(rtdb_types::AnomalyKind::ProgramLimitExceeded));
        }
        // The effect and receipt are encoded, and the candidate can still be discarded.
        // Round up the sampled clock because its microsecond coordinate was truncated.
        let Some(upper) = control_order::staging_clock_upper((writer.clock)().0, until.0) else {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/expired", "Owned transaction reached its deadline before staging"));
        };
        let ReplicaBody::ResolvedTx(WireResolvedTx { acceptance_stage: Some(stage), .. }) = &mut body.body else {
            return Err(Anomaly::fault("rtdb.tx/acceptance-stage", "Prepared replica body has no acceptance stage"));
        };
        stage.clock_upper_micros = Some(upper);
        self.inline_replica = Some(body);
        Ok(())
    }

    /// Serializes only this transaction's deltas, including zero-row schema declarations.
    /// The append owner supplies the term and sequence after obtaining this body.
    pub fn to_replica_body(&self, memory: &Arc<MemoryBudget>) -> Result<OwnedReplicaBody> {
        let stage = self.inline_replica.as_ref().and_then(OwnedReplicaBody::acceptance_stage).cloned();
        self.encode_replica_body(memory, stage)
    }

    fn encode_replica_body(&self, memory: &Arc<MemoryBudget>, acceptance_stage: Option<AcceptanceStage>) -> Result<OwnedReplicaBody> {
        let mut tables = Vec::new();
        let mut table_reservations = Vec::new();
        let mut bound = 65_536usize.checked_add(db_op_bytes(self.db_op.as_ref())?).ok_or_else(overflow)?;
        for (table, write) in self.writes.tables() {
            let batch = write.batch().ok_or_else(|| Anomaly::fault("rtdb.tx/missing-table-batch", "Resolved table declaration has no Arrow batch"))?;
            let declaration_page;
            let page = if write.declared_columns().is_empty() {
                batch.arrow()
            } else {
                let schema = rtdb_format::catalog::schema_with_declarations(
                    batch.arrow().schema_ref().as_ref().clone(), write.declared_columns(),
                )?;
                declaration_page = batch.arrow().clone().with_schema(Arc::new(schema))
                    .map_err(|error| Anomaly::incorrect("rtdb.tx/declaration-schema", error.to_string()))?;
                &declaration_page
            };
            let history_page;
            let page = if write.is_adopted_history() {
                let mut metadata = page.schema_ref().metadata().clone();
                metadata.insert(crate::replica::ADOPTED_HISTORY_METADATA.into(), "1".into());
                history_page = page.clone().with_schema(Arc::new(page.schema_ref().as_ref().clone().with_metadata(metadata)))
                    .map_err(|error| relation_adoption::uncovered(error.to_string()))?;
                &history_page
            } else { page };
            let bytes = crate::ipc::encode(page.schema_ref(), [page], memory)?;
            let name = format!("{}/{}", table.schema, table.table);
            bound = bound.checked_add(name.capacity()).and_then(|bound| bound.checked_add(512)).ok_or_else(overflow)?;
            let (bytes, reservation) = bytes.into_parts();
            tables.push((name, bytes));
            table_reservations.push(reservation);
        }
        let error = self.result.encoded_error()?;
        bound = bound.checked_add(error.as_ref().map_or(0, |error| error.as_slice().len())).and_then(|bound| bound.checked_add(self.external_token.as_ref().map_or(0, Vec::capacity))).ok_or_else(overflow)?;
        let reservation = memory.reserve(bound)?;
        let key = self.result.tx_key();
        let placed_attempt = match self.input {
            ResolvedInput::Placed(attempt) => Some(rtdb_format::envelope::encode_replica_outcome_attempt(attempt).into()),
            ResolvedInput::Position(_) => None,
        };
        let body = ReplicaBody::ResolvedTx(WireResolvedTx {
            tx_id: Some(key.tx_id.0), system_time_micros: Some(key.system_time.0), committed: Some(self.result.committed()), error: error.map(|error| bytes::Bytes::copy_from_slice(error.as_slice())),
            table_data: tables.into_iter().collect(),
            db_op: self.db_op.clone(), external_source_token: self.external_token.clone(), src_msg_id: Some(self.source_position().0),
            placed_attempt, acceptance_stage, search_delta: None, placed_slot_terminal: None, placed_direct_admission: None,
        });
        Ok(OwnedReplicaBody { body, _reservation: reservation, _table_reservations: table_reservations })
    }
}

struct ResolvedHead {
    key: TransactionKey,
    receipt_time: Option<Option<Timestamp>>,
}

pub struct TxResolver {
    system_time_lead_micros: u64,
    resolved_head: Option<ResolvedHead>,
    source_position: SourcePosition,
    external_token: Option<Vec<u8>>,
    queue: VecDeque<Arc<ResolvedTx>>,
    memory: Arc<MemoryBudget>,
    token_reservation: Arc<MemoryReservation>,
    queue_reservation: Arc<MemoryReservation>,
    plans: Arc<mutation_plans::MutationPlans>,
}
impl TxResolver {
    pub fn new(
        seed: Option<TransactionKey>,
        source_position: SourcePosition,
        external_token: Option<Vec<u8>>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let token_reservation = memory.reserve(external_token.as_ref().map_or(0, Vec::capacity).checked_add(512).ok_or_else(overflow)?)?;
        let queue_reservation = memory.reserve(128 + 8 * std::mem::size_of::<Arc<ResolvedTx>>())?;
        Ok(Self {
            system_time_lead_micros: DEFAULT_SYSTEM_TIME_LEAD_MICROS,
            resolved_head: seed.map(|key| ResolvedHead {
                key,
                receipt_time: None,
            }),
            source_position,
            external_token,
            queue: VecDeque::with_capacity(8),
            memory: Arc::clone(memory),
            token_reservation,
            queue_reservation,
            plans: mutation_plans::MutationPlans::new(memory),
        })
    }
    pub fn with_system_time_lead(mut self, microseconds: u64) -> Self {
        self.system_time_lead_micros = microseconds;
        self
    }

    pub fn resolved_head(&self) -> Option<TransactionKey> { self.resolved_head.as_ref().map(|head| head.key) }
    /// The position after the resolved head: the next batch's position where nothing else is appended between batches.
    pub fn next_position(&self) -> Result<Pos> {
        let next = self.resolved_head().map_or(Ok(0), |head| head.tx_id.0.checked_add(1).ok_or_else(overflow))?;
        u64::try_from(next).map(Pos).map_err(|_| overflow())
    }
    fn observed_receipt_time(&self) -> Option<Option<Timestamp>> {
        self.resolved_head.as_ref().map_or(Some(None), |head| head.receipt_time)
    }
    fn predecessor(&self) -> PredecessorHead {
        PredecessorHead {
            head: self.resolved_head(),
            receipt_time: self.observed_receipt_time(),
            staged: !self.queue.is_empty(),
            system_time_lead_micros: self.system_time_lead_micros,
        }
    }

    pub fn receipt_clock_ready(&self) -> bool { self.observed_receipt_time().is_some() }

    pub fn preserve_receipt_clock(&mut self, previous: &Self) {
        if let (Some(head), Some(prior)) = (&mut self.resolved_head, &previous.resolved_head)
            && head.key == prior.key
        {
            head.receipt_time = prior.receipt_time;
        }
    }

    pub async fn initialize_receipt_clock(&mut self, applied: Snapshot, context: &ResolveContext) -> Result<()> {
        let port: &dyn Resolve = &SqlResolve::new(context, &self.plans);
        if let Some(head) = &mut self.resolved_head && head.receipt_time.is_none() {
            if applied.tx_basis() != Some(head.key) {
                return Err(Anomaly::fault("rtdb.tx/receipt-predecessor", "The receipt clock requires the exact applied predecessor"));
            }
            head.receipt_time = Some(port.head_receipt_time(applied, head.key).await?);
        }
        Ok(())
    }
    pub fn source_position(&self) -> SourcePosition { self.source_position }
    pub fn external_token(&self) -> Option<&[u8]> { self.external_token.as_deref() }
    pub fn staged_rows(&self) -> Result<u64> { self.queue.iter().try_fold(0u64, |rows, tx| rows.checked_add(tx.writes.row_count()?).ok_or_else(overflow)) }
    pub fn advance_source(&mut self, position: SourcePosition) -> Result<()> {
        if position < self.source_position { return Err(Anomaly::fault("rtdb.tx/source-watermark", "Resolve-side source watermark moved backwards")); }
        self.source_position = position;
        Ok(())
    }
    pub fn observe_applied_serving(&mut self, key: TransactionKey) -> Result<()> {
        if !self.queue.is_empty() || self.resolved_head().is_some_and(|previous| {
            previous.tx_id >= key.tx_id || previous.system_time > key.system_time
        }) {
            return Err(Anomaly::fault("rtdb.tx/serving-predecessor", "The serving transaction does not extend the physical prefix"));
        }
        self.resolved_head = Some(ResolvedHead { key, receipt_time: self.observed_receipt_time() });
        self.advance_source(self.source_position.max(SourcePosition(key.tx_id.0)))
    }

    /// Transfers the oldest staged value before the read-back caller validates and applies it.
    pub fn take_head(&mut self) -> Option<Arc<ResolvedTx>> { self.queue.pop_front() }
    pub fn discard_staged(&mut self) { self.queue.clear(); }
    pub fn staged_db_op(&self, name: &str) -> Option<&DbOp> {
        self.queue.iter().rev().filter_map(|tx| tx.db_op()).find(|operation| match operation {
            DbOp::AttachDatabase(attach) => attach.db_name.as_deref() == Some(name),
            DbOp::DetachDatabase(detach) => detach.db_name.as_deref() == Some(name),
        })
    }
    pub fn resolving_snapshot(&self, durable: Snapshot) -> Result<Snapshot> {
        let writes = self.queue.iter().map(|tx| Arc::clone(&tx.writes)).collect::<Vec<_>>();
        let snapshot = durable.with_staged(&writes)?;
        if snapshot.tx_basis() != self.resolved_head() { return Err(Anomaly::fault("rtdb.tx/resolved-basis", "Resolver head differs from durable and staged snapshots")); }
        Ok(snapshot)
    }

    /// Stages the skipped transaction outcome after its source payload has been persisted for inspection.
    pub async fn resolve_skipped(&mut self, durable: Snapshot, at: Pos, position: SourcePosition, log_time: Timestamp, attempt: Option<PlacedAttempt>, context: &ResolveContext) -> Result<Arc<ResolvedTx>> {
        let reason = Anomaly::fault("xtdb/skipped-tx", "Transaction was skipped");
        self.resolve_source_abort(durable, at, position, log_time, attempt, context, reason, false).await
    }

    pub async fn resolve_placed_fence(&mut self, durable: Snapshot, at: Pos, attempt: PlacedAttempt, log_time: Timestamp, context: &ResolveContext) -> Result<Arc<ResolvedTx>> {
        let reason = Anomaly::new(rtdb_types::AnomalyCategory::Conflict, "rtdb/attempt-fenced",
            "The receiver closed the original attempt before it could apply");
        self.resolve_source_abort(durable, at, attempt.position(), log_time, Some(attempt), context, reason, true).await
    }

    pub async fn resolve_source_abort(&mut self, durable: Snapshot, at: Pos, position: SourcePosition, log_time: Timestamp, attempt: Option<PlacedAttempt>, context: &ResolveContext, reason: Anomaly, fenced: bool) -> Result<Arc<ResolvedTx>> {
        let snapshot = self.resolving_snapshot(durable)?;
        let port: &dyn Resolve = &SqlResolve::new(context, &self.plans);
        let input = ResolveInput::SourceAbort { position, log_time, attempt, reason, fenced };
        let outcome = port.resolve(ResolveRequest { snapshot, at, predecessor: self.predecessor(), input }).await?;
        self.stage_resolved(outcome.resolved, outcome.receipt_time)
    }

    pub async fn resolve_source(&mut self, durable: Snapshot, at: Pos, position: SourcePosition, log_time: Timestamp, request: SourceTransaction, context: &ResolveContext) -> Result<Arc<ResolvedTx>> {
        rtdb_types::boxed_with(self, |this| this.resolve_source_for_writer(durable, at, position, log_time, request, context, None)).await
    }

    pub async fn resolve_source_for_writer(&mut self, durable: Snapshot, at: Pos, position: SourcePosition, log_time: Timestamp, request: SourceTransaction, context: &ResolveContext,
        writer: Option<WriterPublication<'_>>,
    ) -> Result<Arc<ResolvedTx>> {
        rtdb_types::boxed_with(self, |this| this.resolve_source_with_authority(durable, at, position, log_time, request, context, writer, None)).await
            .map_err(Anomaly::from)
    }

    /// `at` is the log position reserved for the batch, which is its transaction id; `position` is where its request
    /// was read from the source log.
    pub async fn resolve_source_with_authority(&mut self, durable: Snapshot, at: Pos, position: SourcePosition, log_time: Timestamp,
        request: SourceTransaction, context: &ResolveContext, writer: Option<WriterPublication<'_>>,
        classic_authority: Option<&rtdb_index::fold_meta::FoldMeta>,
    ) -> std::result::Result<Arc<ResolvedTx>, SourceFailure> {
        let snapshot = self.resolving_snapshot(durable)?;
        let port: &dyn Resolve = &SqlResolve::new(context, &self.plans);
        let input = ResolveInput::Source { position, log_time, request, writer, classic_authority };
        let outcome = port.resolve(ResolveRequest { snapshot, at, predecessor: self.predecessor(), input }).await?;
        self.stage_resolved(outcome.resolved, outcome.receipt_time).map_err(SourceFailure::from)
    }

    pub async fn resolve_local_interactive<T>(
        &mut self, durable: Snapshot, at: Pos, position: SourcePosition, log_time: Timestamp, request: SourceTransaction,
        context: &ResolveContext, authority: Option<&rtdb_index::fold_meta::FoldMeta>, skipped: bool,
        preflight: impl Fn(&ResolvedTx, &Arc<MemoryBudget>) -> Result<T>,
    ) -> Result<(Arc<ResolvedTx>, T, Option<Arc<MemoryBudget>>)> {
        let funding = request.local_interactive_rejection_budget()
            .ok_or_else(|| Anomaly::fault("rtdb.tx/interactive-funding", "Interactive commit has no funded rejection"))?;
        let previous_receipt = self.observed_receipt_time()
            .ok_or_else(|| Anomaly::fault("rtdb.tx/interactive-receipt", "Interactive commit has no established receipt clock"))?;
        if !self.queue.is_empty() {
            return Err(Anomaly::fault("rtdb.tx/interactive-order", "Interactive preflight needs the applied predecessor"));
        }
        let port: &dyn Resolve = &SqlResolve::new(context, &self.plans);
        let candidate = if skipped {
            Err(Anomaly::fault("xtdb/skipped-tx", "Transaction was skipped"))
        } else {
            let resolved = match self.resolving_snapshot(durable.clone()) {
                Ok(snapshot) => {
                    let input = ResolveInput::Source { position, log_time, request, writer: None, classic_authority: authority };
                    port.resolve(ResolveRequest { snapshot, at, predecessor: self.predecessor(), input }).await.map_err(Anomaly::from)
                }
                Err(error) => Err(error),
            };
            resolved.and_then(|outcome| {
                let dispatch = preflight(&outcome.resolved, &context.memory)?;
                Ok((outcome, dispatch))
            })
        };
        match candidate {
            Ok((outcome, dispatch)) => Ok((self.stage_resolved(outcome.resolved, outcome.receipt_time)?, dispatch, None)),
            Err(error) if skipped || error.is(rtdb_types::AnomalyKind::ResourceExhausted) || error.is(rtdb_types::AnomalyKind::ProgramLimitExceeded) => {
                let input = ResolveInput::InteractiveRefusal { position, log_time, previous_receipt, error, funding: Arc::clone(&funding) };
                let outcome = port.resolve(ResolveRequest { snapshot: durable, at, predecessor: self.predecessor(), input }).await?;
                let dispatch = preflight(&outcome.resolved, &funding)?;
                Ok((self.stage_resolved(outcome.resolved, outcome.receipt_time)?, dispatch, Some(funding)))
            }
            Err(error) => Err(error),
        }
    }

    pub async fn resolve_external(
        &mut self,
        durable: Snapshot,
        at: Pos,
        now: Timestamp,
        system_time: Option<Timestamp>,
        token: Option<Vec<u8>>,
        writer: &mut dyn TransactionWriter,
        context: &ResolveContext,
    ) -> Result<Arc<ResolvedTx>> {
        let snapshot = self.resolving_snapshot(durable)?;
        let port: &dyn Resolve = &SqlResolve::new(context, &self.plans);
        let input = ResolveInput::External { position: self.source_position, now, system_time, token, writer };
        let outcome = port.resolve(ResolveRequest { snapshot, at, predecessor: self.predecessor(), input }).await?;
        self.stage_resolved(outcome.resolved, outcome.receipt_time)
    }

    pub async fn resolve_db_op(&mut self, durable: Snapshot, at: Pos, position: SourcePosition, log_time: Timestamp, operation: DbOp, verdict: Result<()>, context: &ResolveContext) -> Result<Arc<ResolvedTx>> {
        let snapshot = self.resolving_snapshot(durable)?;
        let port: &dyn Resolve = &SqlResolve::new(context, &self.plans);
        let input = ResolveInput::DbOp { position, log_time, operation, verdict };
        let outcome = port.resolve(ResolveRequest { snapshot, at, predecessor: self.predecessor(), input }).await?;
        self.stage_resolved(outcome.resolved, outcome.receipt_time)
    }

    pub fn prepared_publication_key(&self, at: Pos, appended: Timestamp) -> Result<TransactionKey> {
        Ok(TransactionKey { tx_id: tx_id(at)?, system_time: self.predecessor().smooth(appended)? })
    }

    fn previous_system_time(&self) -> Option<i64> { self.resolved_head().map(|key| key.system_time.0) }

    fn stage_resolved(
        &mut self,
        resolved: ResolvedTx,
        receipt_time: Timestamp,
    ) -> Result<Arc<ResolvedTx>> {
        let position = resolved.source_position();
        if position < self.source_position { return Err(Anomaly::fault("rtdb.tx/source-watermark", "Resolve-side source watermark moved backwards")); }
        let key = resolved.result.tx_key();
        match control_order::source_order(
            resolved.placed_attempt().is_some(), position.0, self.resolved_head().map(|head| head.tx_id.0), key.tx_id.0,
        ) {
            control_order::SourceOrder::PlacedPositionMismatch =>
                return Err(Anomaly::fault("rtdb.tx/placed-attempt-position", "A placed attempt must match its transaction result")),
            control_order::SourceOrder::Nonadvancing =>
                return Err(Anomaly::fault("rtdb.tx/transaction-order", "Resolved transaction position does not advance its predecessor")),
            control_order::SourceOrder::Admitted => (),
        }
        if resolved.writes.tx_key() != key
            || key.system_time == Timestamp::MAX
            || !crate::system_time::advances(self.previous_system_time(), key.system_time.0)
        {
            return Err(Anomaly::fault("rtdb.tx/system-time", "Resolved transaction does not advance its predecessor's system time"));
        }
        let next_token_charge = resolved.external_token.as_ref().map(|token| self.memory.reserve(token.capacity().checked_add(512).ok_or_else(overflow)?)).transpose()?;
        if self.queue.len() == self.queue.capacity() {
            let capacity = self.queue.capacity().max(4).checked_mul(2).ok_or_else(overflow)?;
            let charge = self.memory.reserve(capacity.checked_mul(std::mem::size_of::<Arc<ResolvedTx>>()).and_then(|bytes| bytes.checked_add(128)).ok_or_else(overflow)?)?;
            self.queue.reserve_exact(capacity - self.queue.len());
            self.queue_reservation = charge;
        }
        let resolved = Arc::new(resolved);
        self.queue.push_back(Arc::clone(&resolved));
        self.resolved_head = Some(ResolvedHead { key, receipt_time: Some(Some(receipt_time)) });
        self.source_position = position;
        if let Some(token) = &resolved.external_token {
            self.external_token = Some(token.clone());
            self.token_reservation = next_token_charge.ok_or_else(|| Anomaly::fault("rtdb.tx/token-reservation", "External token has no reservation"))?;
        }
        Ok(resolved)
    }
}

/// The SQL resolver behind the writer's [`Resolve`] port.
struct SqlResolve<'r> {
    context: &'r ResolveContext,
    plans: &'r Arc<mutation_plans::MutationPlans>,
}

impl<'r> SqlResolve<'r> {
    fn new(context: &'r ResolveContext, plans: &'r Arc<mutation_plans::MutationPlans>) -> Self { Self { context, plans } }
}

#[async_trait]
impl Resolve for SqlResolve<'_> {
    async fn resolve(&self, request: ResolveRequest<'_>) -> std::result::Result<ResolveOutcome, SourceFailure> {
        let ResolveRequest { snapshot, at, predecessor, input } = request;
        let resolving = Resolving { context: self.context, plans: self.plans, predecessor };
        let (resolved, receipt_time) = match input {
            ResolveInput::Source { position, log_time, request, writer, classic_authority } =>
                resolving.build_source(snapshot, at, position, log_time, request, writer, classic_authority).await?,
            ResolveInput::SourceAbort { position, log_time, attempt, reason, fenced } =>
                resolving.source_abort(snapshot, at, position, log_time, attempt, reason, fenced).await?,
            ResolveInput::DbOp { position, log_time, operation, verdict } =>
                resolving.db_op(snapshot, at, position, log_time, operation, verdict).await?,
            ResolveInput::External { position, now, system_time, token, writer } =>
                resolving.external(snapshot, at, position, now, system_time, token, writer).await?,
            ResolveInput::InteractiveRefusal { position, log_time, previous_receipt, error, funding } =>
                resolving.interactive_refusal(snapshot, at, position, log_time, previous_receipt, error, funding).await?,
        };
        Ok(ResolveOutcome { resolved, receipt_time })
    }

    async fn head_receipt_time(&self, applied: Snapshot, head: TransactionKey) -> Result<Option<Timestamp>> {
        let query = self.context.query_context(applied, head.system_time, &self.context.default_tz, None)?;
        installed_receipt_time(query, head).await
    }
}

/// One call to [`SqlResolve::resolve`], with the predecessor it resolves after.
struct Resolving<'r> {
    context: &'r ResolveContext,
    plans: &'r Arc<mutation_plans::MutationPlans>,
    predecessor: PredecessorHead,
}

impl Resolving<'_> {
    fn resolved_head(&self) -> Option<TransactionKey> { self.predecessor.head }
    fn latest_receipt_time(&self) -> Option<Timestamp> { self.predecessor.latest_receipt_time() }
    fn smooth(&self, observed: Timestamp) -> Result<Timestamp> { self.predecessor.smooth(observed) }

    async fn source_abort(&self, base: Snapshot, at: Pos, position: SourcePosition, log_time: Timestamp, attempt: Option<PlacedAttempt>, reason: Anomaly, fenced: bool) -> Result<(ResolvedTx, Timestamp)> {
        let context = self.context;
        let _span = context.transaction_span(None, "xtdb.transaction", &[("operations.count", rtdb_observe::TraceValue::Unsigned(0))]);
        context.check_cancelled()?;
        let key = TransactionKey { tx_id: tx_id(at)?, system_time: self.smooth(log_time)? };
        let options = SubmitOptions { default_tz: context.default_tz.clone(), ..SubmitOptions::default() };
        let mut tx = OpenTransaction::new(base, key, &options, context)?;
        let error = crate::RetainedAnomaly::new(reason, &context.memory)?;
        let result = TransactionResult::Aborted { tx_key: key, error: Some(error) };
        let clock = tx.observe_retention_clock(log_time, self.latest_receipt_time()).await?;
        let receipt_time = clock.time;
        if !fenced { tx.retire_expired_receipts(clock).await?; }
        tx.write_result(&result, None, Some(position), Some(log_time), receipt_time)?;
        if let Some(attempt) = attempt {
            if !fenced { tx.retire_placed_outcomes(clock).await?; }
            tx.write_attempt_outcome(attempt, &result, log_time, Default::default(), Vec::new(), false)?;
        }
        let input = attempt.map_or(ResolvedInput::Position(position), ResolvedInput::Placed);
        let resolved = ResolvedTx::new(tx.buffer.stage()?, result, input, None, None, context)?;
        Ok((resolved, receipt_time))
    }

    async fn build_source(
        &self,
        base: Snapshot,
        at: Pos,
        position: SourcePosition,
        log_time: Timestamp,
        mut request: SourceTransaction,
        writer: Option<WriterPublication<'_>>,
        classic_authority: Option<&rtdb_index::fold_meta::FoldMeta>,
    ) -> std::result::Result<(ResolvedTx, Timestamp), SourceFailure> {
        let context = self.context;
        let _sample = rtdb_plan::ExecutionSample::new(context.execution_observer.clone(), rtdb_observe::ExecutionTimer::TxOp);
        let span = context.transaction_span(None, "xtdb.transaction", &[("operations.count", rtdb_observe::TraceValue::Unsigned(request.operations.len() as u64))]);
        context.check_cancelled()?;
        if request.requires_durable_predecessor() && self.predecessor.staged {
            return Err(Anomaly::fault("rtdb.tx/strict-predecessor", "A strict source transaction requires a durable predecessor").into());
        }
        let attempt = request.placed_attempt(position)?;
        let lookup_receipt = matches!(request.guard, Some(SourceGuard::Bounded(_)))
            || (request.guard.is_none() && request.idempotency_key().is_some());
        let probe = if lookup_receipt {
            let decision = match &context.decision_clock {
                Some(clock) => Some(clock.observe().await?),
                None => None,
            };
            let predecessor = base.tx_basis();
            let lookup = retry::ReceiptLookup::new(
                &base, context, predecessor.map_or(log_time, |head| head.system_time),
                &request.options.default_tz, span.as_ref().map(|span| span.context()),
            )?;
            let previous = match (self.latest_receipt_time(), predecessor) {
                (Some(time), _) => Some(time),
                (None, Some(head)) => installed_receipt_time(Arc::clone(&lookup.context), head).await?,
                (None, None) => None,
            };
            let clock = retention::RetentionClock::with_decision(previous, log_time, decision);
            let receipt = lookup.admit(&request, attempt.map(PlacedAttempt::scope), clock.time).await?;
            Some((decision, clock, receipt))
        } else {
            None
        };
        let refused_retry = probe.as_ref().is_some_and(|(_, _, receipt)| receipt.is_err());
        let has_owned_operations = request.operations.iter().any(Operation::is_owned);
        let interactive_basis = request.interactive.as_ref().map_or(Ok(()), |prepared| prepared.validate_basis(&base));
        let supplied_time = match request.interactive.as_ref() {
            Some(prepared) if interactive_basis.is_ok() => Ok(Some(prepared.system_time())),
            Some(_) => Ok(None),
            None if refused_retry => Ok(None),
            None => self.supplied_time(request.options.system_time, log_time, tx_id(at)?)?,
        };
        let system_time = match supplied_time.as_ref().ok().copied().flatten() {
            Some(assigned) => assigned,
            None => self.smooth(log_time)?,
        };
        let decision = match (&probe, &context.decision_clock) {
            (Some((decision, _, _)), _) => *decision,
            (None, Some(clock)) => Some(clock.observe().await?),
            (None, None) => None,
        };
        context.check_cancelled()?;
        let slot = request.operations.iter().find_map(|operation| match operation {
            Operation::Public(TxOp::OwnedClockSlot { slot }) => Some(*slot),
            _ => None,
        });
        let slot_time = slot.map(|slot| {
            let mut count = 0;
            request.operations.retain(|operation| {
                let is_slot = matches!(operation, Operation::Public(TxOp::OwnedClockSlot { .. }));
                count += usize::from(is_slot);
                !is_slot
            });
            if count != 1 || request.options.system_time.is_some() || request.guard.is_some()
                || request.idempotency_key().is_some() || attempt.is_none()
                || attempt.map(PlacedAttempt::scope) != context.owned_witness_scope
                || !request.operations.iter().any(|operation| matches!(operation,
                    Operation::Public(TxOp::OwnedDeadline { .. })))
            {
                return Err(Anomaly::incorrect("rtdb.owned/invalid-clock-slot", "A clock slot requires a fresh placed transaction with a deadline"));
            }
            if slot.funded && (request.prepared_landing.is_some()
                || !request.operations.iter().any(|operation| matches!(operation,
                    Operation::Public(TxOp::OwnedDeadline { recheck_at_staging: true, log_before: Some(cutoff), .. })
                        if slot.reading.0.checked_add(1_000_000).is_some_and(|end| cutoff.before().0 <= end)
                )))
            {
                return Err(Anomaly::incorrect("rtdb.owned/invalid-clock-slot", "A funded clock slot requires its guarded window"));
            }
            let observed = decision.ok_or_else(|| Anomaly::incorrect(
                "rtdb.owned/clock-slot-missed", "The offered transaction clock is unavailable",
            ))?;
            crate::system_time::clock_slot_time(slot, self.resolved_head(), log_time, observed)
                .ok_or_else(|| Anomaly::incorrect("rtdb.owned/clock-slot-missed", "The offered transaction clock is unavailable"))
        }).transpose();
        let key = TransactionKey {
            tx_id: tx_id(at)?,
            system_time,
        };
        let slot_reading = slot_time.as_ref().ok().copied().flatten();
        let terms_time = slot_reading.unwrap_or(key.system_time);
        let acceptance_relative = Timestamp(crate::system_time::acceptance_relative_time(
            slot_reading.map(|reading| reading.0), decision.map(|sample| sample.instant.0), log_time.0,
        ));
        let placed_periods = request.guard.is_none() && request.idempotency_key().is_none()
            && attempt.map(PlacedAttempt::scope) == context.owned_witness_scope;
        let placement = if supplied_time.is_ok() && slot_time.is_ok() {
            request.place_owned_periods(acceptance_relative, placed_periods)
                .and_then(|()| request.place_proposal_keys(terms_time, placed_periods))
        } else {
            Ok(())
        };
        let mut tx = OpenTransaction::new(base.clone(), key, &request.options, context)?;
        tx.plans = Some(Arc::clone(self.plans));
        tx.terms_time = terms_time;
        tx.attempt.clock_slot = slot.filter(|_| slot_time.is_ok());
        tx.decision = decision;
        tx.trace_parent = span.as_ref().map(|span| span.context());
        tx.attempt.placed = attempt;
        let replay = match &request.guard {
            Some(SourceGuard::Replay(replay)) => Some(replay),
            _ => None,
        };
        let (clock, receipt) = match probe {
            Some((_, clock, receipt)) => (clock, receipt),
            None => (tx.observe_retention_clock(log_time, self.latest_receipt_time()).await?,
                     Ok(retry::ReceiptWrite::None)),
        };
        let receipt_time = clock.time;
        let (classic_receipt, bounded_receipt, retry_error) = match receipt {
            Ok(retry::ReceiptWrite::None) => (None, None, None),
            Ok(retry::ReceiptWrite::Classic { id, digest }) => (Some((id, digest)), None, None),
            Ok(retry::ReceiptWrite::Bounded(receipt)) => (None, Some(receipt), None),
            Err(error) => (None, None, Some(error)),
        };
        let plan = constraint_receipt::split(
            &request.operations,
            attempt.is_some() && request.guard.is_none() && request.idempotency_key().is_none(),
        );
        let (primary, refusal, plan_error) = match plan {
            Ok((primary, refusal)) => (primary, refusal, None),
            Err(error) => (request.operations.as_slice(), &[][..], Some(error)),
        };
        let staging_deadline = primary.iter().find_map(|operation| match operation {
            Operation::Public(TxOp::OwnedDeadline { until, recheck_at_staging: true, log_before }) => Some((*until, *log_before)),
            _ => None,
        });
        let mut constraint_failed = false;
        let mut prepared_writes = None;
        let mut settled = false;
        let mut failed_op = None;
        let outcome = if let Some(error) = retry_error.or(interactive_basis.err()).or(supplied_time.err()).or(slot_time.err()).or(placement.err()).or(plan_error) {
            Err(error)
        } else if has_owned_operations && matches!(request.guard, Some(SourceGuard::Bounded(_))) {
            Err(Anomaly::incorrect("rtdb/idempotency-owned-scope", "Bounded application retry metadata is supported on ordinary transactions"))
        } else if has_owned_operations
            && !request.operations.iter().all(Operation::is_owned)
        {
            Err(Anomaly::incorrect("rtdb.owned/mixed-transaction", "Owned and ordinary writes require separate transactions"))
        } else if staging_deadline.is_some() && (attempt.is_none() || attempt.map(PlacedAttempt::scope) != context.owned_witness_scope
            || request.guard.is_some() || request.idempotency_key().is_some()) {
            Err(Anomaly::incorrect("rtdb.owned/staging-deadline", "A staging deadline requires a fresh placed source attempt"))
        } else if let Some(prepared) = request.interactive.take() {
            match prepared.resolve(key, &context.memory) {
                Ok(writes) => { prepared_writes = Some(writes); Ok(()) }
                Err(error) if error.is(rtdb_types::AnomalyKind::ResourceExhausted) => Err(error),
                Err(error) => return Err(error.into()),
            }
        } else if let Some(generation) = request.prepared_landing.take() {
            if request.guard.is_some() || request.options.user_metadata.is_some() || request.options.system_time.is_some() {
                return Err(Anomaly::fault("rtdb.owned/prepared-generation", "A prepared generation carried unsupported transaction options").into());
            }
            if primary.iter().any(|operation| matches!(operation,
                Operation::Public(TxOp::OwnedDeadline { until, .. }) if !crate::system_time::owned_deadline_is_live(tx.decision_time().0, until.0)
            )) {
                Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/expired", "Owned transaction reached its deadline before ordering"))
            } else {
                generation.choose(
                    &base, key, slot, primary, refusal, attempt.map(PlacedAttempt::scope),
                    request.options.user.as_deref(), context,
                )
                .map(|(writes, refused)| {
                    prepared_writes = Some(writes);
                    settled = refused;
                })
            }
        } else if prepared_landing::is_landing(primary) {
            Err(Anomaly::incorrect("rtdb.owned/prepared-generation-required", "Proposal landing requires a prepared generation"))
        } else if let Some(replay) = replay && let Err(error) = tx.check_replay_marker(replay, receipt_time).await {
            Err(error)
        } else {
            let mut outcome = Ok(());
            if has_owned_operations && outcome.is_ok() {
                outcome = tx.check_owned_preconditions(primary, attempt.map(PlacedAttempt::scope), slot.is_some()).await;
            }
            for (index, operation) in primary.iter().enumerate().take_while(|_| outcome.is_ok()) {
                context.check_cancelled()?;
                if let Err(error) = validate_document_operation(operation, request.options.user.as_deref()) {
                    outcome = Err(error);
                    break;
                }
                if let Err(error) = tx.apply(operation).await {
                    failed_op = source_failure::failed_operation(&tx.buffer, operation, &error);
                    let error = match source_failure::document_write(operation) {
                        Some((table, _)) if !error.context.contains_key("table") => error.with_transit_context("table", &T::table_ref(table))?,
                        _ => error,
                    };
                    let error = if error.code == footprint_grant_state::ASSERT_FAILED {
                        match &request.guard {
                            Some(SourceGuard::Application(guard)) => {
                                let guard_time = crate::guard_attribution::guard_time_at(index, guard.after_bootstrap, guard.submitted_at.0);
                                let error = error.with_context(IDEMPOTENCY_GUARD_RESULT, guard_time.map_or(false.into(), Into::into));
                                if let (Some(sample), Some(id)) = (guard_time, request.idempotency_key())
                                    && let Some(original) = tx.historical_guard_original(id, Timestamp(sample)).await?
                                {
                                    crate::guard_attribution::with_historical_original(error, original)
                                } else {
                                    error
                                }
                            }
                            Some(SourceGuard::Replay(_) | SourceGuard::Bounded(_)) => error.with_context(IDEMPOTENCY_GUARD_RESULT, false.into()),
                            None => error,
                        }
                    } else { error };
                    outcome = Err(error.with_context("tx-op-idx", index.into()).with_context("tx-key", tx_key_context(key)?));
                    break;
                }
            }
            let evaluated = has_owned_operations && outcome.is_ok();
            if evaluated {
                outcome = tx.finish_owned_effects(primary).await;
            } else if outcome.is_ok() {
                outcome = tx.finish_owned_capacity().await;
            }
            constraint_failed = evaluated && outcome.as_ref().err().is_some_and(constraint_receipt::may_settle);
            if outcome.is_ok() {
                outcome = tx.write_owned_changes().await;
            }
            if outcome.is_ok() {
                outcome = tx.buffer.require_archived_positions_consumed();
            }
            outcome.and_then(|()| match (replay, classic_receipt) {
                (Some(replay), _) => tx.write_replay_marker(replay),
                (None, Some((id, digest))) => tx.put_receipt(&id, &digest, receipt_time),
                (None, None) => Ok(()),
            })
        };
        let primary_result = match outcome {
            Ok(()) => PrimaryResult::Staged(()),
            Err(error) if constraint_failed => PrimaryResult::Constraint(error),
            Err(error) => PrimaryResult::Failed(error),
        };
        let mut outcome = match select_publication(primary_result, (!refusal.is_empty()).then_some(refusal)) {
            Publish::Primary(()) => Ok(()),
            Publish::Abort(error) => Err(error),
            Publish::StageRefusal(refusal) => {
                drop(tx);
                tx = OpenTransaction::new(base.clone(), key, &request.options, context)?;
                tx.terms_time = terms_time;
                tx.attempt.clock_slot = slot;
                tx.decision = decision;
                tx.trace_parent = span.as_ref().map(|span| span.context());
                let result = tx.apply_selected_refusal(primary, refusal, attempt.map(PlacedAttempt::scope)).await;
                settled = result.is_ok();
                result
            }
        };
        if outcome.is_ok() && let Some(authority) = classic_authority {
            let mut tables = tx.buffer.pending_tables().chain(prepared_writes.iter().flat_map(|write| write.tables().keys()));
            outcome = tables.try_for_each(|table| authority.require_classic_write(table, &base.addresses()));
            if outcome.is_ok() {
                outcome = tx.buffer.pending_tables()
                    .try_for_each(|table| authority.require_declared_columns(table, &tx.buffer.pending_put_types(table)));
            }
            if outcome.is_ok() {
                outcome = prepared_writes.iter().flat_map(|write| write.tables())
                    .try_for_each(|(table, write)| authority.require_declared_columns(table, write.column_types()));
            }
        }
        let ss8_debit = primary.iter().find_map(|operation| match operation {
            Operation::Public(TxOp::OwnedFootprintGrant(crate::OwnedFootprintGrantOp::DebitOnConflict {
                work_key,
                work_age,
                limit,
            })) => Some((work_key.as_str(), *work_age, *limit)),
            _ => None,
        });
        let ss8_carried = primary.iter().find_map(|operation| match operation {
            Operation::Public(TxOp::OwnedFootprintGrant(crate::OwnedFootprintGrantOp::CarryGrant {
                work_key,
                writer_attempt,
                ..
            })) => Some((work_key.as_str(), *writer_attempt)),
            _ => None,
        });
        if outcome.is_ok() {
            let written_tables: BTreeSet<String> = tx
                .buffer
                .pending_tables()
                .chain(prepared_writes.iter().flat_map(|write| write.tables().keys()))
                .filter(|table| !footprint_grant_state::is_ss8_system_table(table))
                .map(|table| format!("{}.{}", table.schema, table.table))
                .collect();
            let writer_kind = if has_owned_operations {
                footprint_grant::WriterKind::Flight
            } else {
                footprint_grant::WriterKind::Sql
            };
            outcome = tx.check_ss8_writer_fence(writer_kind, &written_tables, ss8_carried).await;
            if outcome.is_ok() {
                if let Some((work_key, attempt)) = ss8_carried {
                    outcome = tx.retire_ss8_work_on_commit(work_key, Some(attempt)).await;
                } else if let Some((work_key, _, _)) = ss8_debit {
                    outcome = tx.retire_ss8_work_on_commit(work_key, None).await;
                }
            }
        }
        let candidate = resolution_candidate::resolve_candidate(tx, prepared_writes, outcome);
        let (mut tx, prepared_writes, result) = match candidate {
            Ok((original, writes)) => (original, writes, TransactionResult::Committed { tx_key: key }),
            Err(error) if error.is_caller_error() => {
                if let Some(observer) = &context.execution_observer { observer.record_error(rtdb_observe::ExecutionError::Transaction); }
                let mut tx = OpenTransaction::new(base.clone(), key, &request.options, context)?;
                tx.decision = decision;
                let result = TransactionResult::Aborted {
                    tx_key: key,
                    error: Some(crate::RetainedAnomaly::new(error, &context.memory)?),
                };
                (tx, None, result)
            }
            Err(error) => return Err(SourceFailure { error, operation: failed_op }),
        };
        if !result.committed()
            && result.error().is_some_and(footprint_grant_state::is_definite_occ_conflict)
            && let Some((work_key, work_age, limit)) = ss8_debit
        {
            tx.record_ss8_occ_debit(work_key, work_age, limit).await?;
        }
        if let Some(receipt) = bounded_receipt { tx.write_bounded_receipt(receipt, receipt_time)?; }
        if !has_owned_operations { tx.retire_expired_receipts(clock).await?; }
        let input = attempt.map_or(ResolvedInput::Position(position), ResolvedInput::Placed);
        let selected = if settled { refusal } else { primary };
        if result.committed() { tx.attempt.clock_slot = slot; }
        let mut resolved = tx.finish_source(result, input, log_time, clock, selected, prepared_writes).await?;
        if resolved.result().committed() && let Some((until, log_before)) = staging_deadline
            && let Err(error) = resolved.prepare_inline_replica(writer.as_ref(), until, log_before, &context.memory)
        {
            if !error.is_caller_error() { return Err(error.into()); }
            drop(resolved);
            if let Some(observer) = &context.execution_observer { observer.record_error(rtdb_observe::ExecutionError::Transaction); }
            let mut tx = OpenTransaction::new(base, key, &request.options, context)?;
            tx.decision = decision;
            let result = TransactionResult::Aborted { tx_key: key, error: Some(crate::RetainedAnomaly::new(error, &context.memory)?) };
            resolved = tx.finish_source(result, input, log_time, clock, &[], None).await?;
        }
        context.check_cancelled()?;
        Ok((resolved, receipt_time))
    }

    async fn interactive_refusal(
        &self, durable: Snapshot, at: Pos, position: SourcePosition, log_time: Timestamp, previous_receipt: Option<Timestamp>,
        error: Anomaly, funding: Arc<MemoryBudget>,
    ) -> Result<(ResolvedTx, Timestamp)> {
        let mut context = self.context.clone();
        context.memory = funding;
        let key = TransactionKey { tx_id: tx_id(at)?, system_time: self.smooth(log_time)? };
        let options = SubmitOptions { default_tz: context.default_tz.clone(), ..SubmitOptions::default() };
        let mut tx = OpenTransaction::new(durable, key, &options, &context)?;
        let clock = retention::RetentionClock::observe(previous_receipt, log_time);
        let result = TransactionResult::Aborted {
            tx_key: key,
            error: Some(crate::RetainedAnomaly::new(error, &context.memory)?),
        };
        let resolved = tx.finish_source(result, ResolvedInput::Position(position), log_time, clock, &[], None).await?;
        context.check_cancelled()?;
        Ok((resolved, clock.time))
    }

    async fn external(
        &self,
        base: Snapshot,
        at: Pos,
        position: SourcePosition,
        now: Timestamp,
        system_time: Option<Timestamp>,
        token: Option<Vec<u8>>,
        writer: &mut dyn TransactionWriter,
    ) -> Result<(ResolvedTx, Timestamp)> {
        let context = self.context;
        context.check_cancelled()?;
        let request = system_time.map_or(TimeReq::Observed(now.0), |hint| TimeReq::Hint {
            hint: hint.0,
            observed: now.0,
        });
        let system_time = assign(
            Some(self.predecessor.system_time_lead_micros),
            self.predecessor.previous_system_time(),
            request,
        )
        .map(Timestamp)
        .map_err(time_refusal)?;
        let key = TransactionKey { tx_id: tx_id(at)?, system_time };
        let options = SubmitOptions { default_tz: context.default_tz.clone(), ..SubmitOptions::default() };
        let mut tx = OpenTransaction::new(base.clone(), key, &options, context)?;
        let (result, metadata) = match writer.write(&mut tx).await? {
            WriterResult::Committed { user_metadata } => (TransactionResult::Committed { tx_key: key }, user_metadata),
            WriterResult::Aborted { error, user_metadata } => {
                if let Some(observer) = &context.execution_observer { observer.record_error(rtdb_observe::ExecutionError::Transaction); }
                drop(tx); tx = OpenTransaction::new(base, key, &options, context)?;
                (TransactionResult::Aborted { tx_key: key, error: Some(crate::RetainedAnomaly::new(error, &context.memory)?) }, user_metadata)
            }
        };
        let clock = tx.observe_retention_clock(now, self.latest_receipt_time()).await?;
        tx.retire_expired_receipts(clock).await?;
        tx.write_result(&result, metadata.as_ref(), None, None, clock.time)?;
        context.check_cancelled()?;
        let input = ResolvedInput::Position(position);
        let resolved = ResolvedTx::new(tx.buffer.stage()?, result, input, token, None, context)?;
        Ok((resolved, clock.time))
    }

    async fn db_op(&self, base: Snapshot, at: Pos, position: SourcePosition, log_time: Timestamp, operation: DbOp, verdict: Result<()>) -> Result<(ResolvedTx, Timestamp)> {
        let context = self.context;
        let key = TransactionKey { tx_id: tx_id(at)?, system_time: self.smooth(log_time)? };
        let (result, operation) = match verdict {
            Ok(()) => (TransactionResult::Committed { tx_key: key }, Some(operation)),
            Err(error) if error.is_caller_error() => (TransactionResult::Aborted { tx_key: key, error: Some(crate::RetainedAnomaly::new(error, &context.memory)?) }, None),
            Err(error) => return Err(error),
        };
        let options = SubmitOptions { default_tz: context.default_tz.clone(), ..SubmitOptions::default() };
        let mut tx = OpenTransaction::new(base, key, &options, context)?;
        let clock = tx.observe_retention_clock(log_time, self.latest_receipt_time()).await?;
        let receipt_time = clock.time;
        tx.retire_expired_receipts(clock).await?;
        tx.write_result(&result, None, Some(position), Some(log_time), receipt_time)?;
        context.check_cancelled()?;
        let input = ResolvedInput::Position(position);
        let resolved = ResolvedTx::new(tx.buffer.stage()?, result, input, None, operation, context)?;
        Ok((resolved, receipt_time))
    }

    fn supplied_time(
        &self,
        requested: Option<Timestamp>,
        observed: Timestamp,
        tx_id: TxId,
    ) -> Result<std::result::Result<Option<Timestamp>, Anomaly>> {
        let Some(requested) = requested else {
            return Ok(Ok(None));
        };
        let time = assign(
            Some(self.predecessor.system_time_lead_micros),
            self.predecessor.previous_system_time(),
            TimeReq::Explicit {
                requested: requested.0,
                observed: observed.0,
            },
        );
        let refusal = match time {
            Ok(time) => return Ok(Ok(Some(Timestamp(time)))),
            Err(refusal) => refusal,
        };
        let mut error = time_refusal(refusal).with_context(
            "tx-key",
            tx_key_context(TransactionKey {
                tx_id,
                system_time: requested,
            })?,
        );
        if let Some(head) = self.resolved_head() {
            error = error.with_context("latest-completed-tx", tx_key_context(head)?);
        }
        Ok(Err(error))
    }
}

fn independent_world_observations(operations: &[Operation], publishing: &BTreeSet<Iid>) -> BTreeSet<Iid> {
    operations.iter().filter_map(|operation| match operation {
        Operation::Public(TxOp::OwnedCheckWorldPurge { relation, .. }) => relation.world(),
        Operation::Public(TxOp::OwnedCheckWorldScope { clock: Some(clock), .. }) => Some(clock.world),
        _ => None,
    }).filter(|world| !publishing.contains(world)).collect()
}

#[cfg(test)]
#[test]
fn batch_observers_exclude_the_publishing_world_and_include_clock_only_worlds() -> Result<()> {
    let writer = Iid([1; 16]);
    let clock_only = Iid([2; 16]);
    let scope = rtdb_format::PlacedAttemptScope::new("held-batch-observations", 1)?;
    let guarded = rtdb_types::OwnedRelation::new("facts")?.in_world(writer)?;
    let operations = [
        Operation::Public(TxOp::OwnedCheckWorldPurge {
            relation: guarded, pin: writer, frontier: 0, local_frontier: None,
        }),
        Operation::Public(TxOp::OwnedCheckWorldScope {
            scope,
            clock: Some(rtdb_fold::WorldClockLimit { world: clock_only, pin: clock_only, before: Timestamp(7) }),
        }),
    ];
    assert_eq!(independent_world_observations(&operations, &BTreeSet::from([writer])),
        BTreeSet::from([clock_only]));
    Ok(())
}

struct FixedRangeSide {
    id: EntityId,
    valid_at: Timestamp,
    before: Value,
    after: Value,
}

#[derive(Default)]
struct PendingOwnedChanges {
    bytes: usize,
    erased: bool,
    touches: Vec<Value>,
    fixed_sides: Option<Vec<(i64, FixedRangeSide)>>,
    fixed_bytes: usize,
    reservations: Vec<Arc<MemoryReservation>>,
}

pub struct OpenTransaction<'a> {
    buffer: TransactionBuffer, options: &'a SubmitOptions, context: &'a ResolveContext, trace_parent: Option<rtdb_observe::SpanContext>,
    unique_changes: OwnedUniqueChanges,
    capacity_changes: OwnedCapacityChanges,
    footprint: footprint::Footprint,
    owned_changes: BTreeMap<String, PendingOwnedChanges>,
    hosted_replay: Option<crate::hosted_control::HostedReplay>,
    erasures: erasure_admission::ErasureAdmission,
    attempt: footprint::Attempt,
    decision: Option<crate::DecisionObservation>,
    terms_time: Timestamp,
    interactive: bool,
    /// The resolver's kept plans, where this transaction may reuse and keep them.
    plans: Option<Arc<mutation_plans::MutationPlans>>,
}
#[async_trait]
impl WriteTransaction for OpenTransaction<'_> {
    fn tx_key(&self) -> TransactionKey {
        OpenTransaction::tx_key(self)
    }

    fn iids(&self, table: &TableRef) -> rtdb_types::TableIids {
        OpenTransaction::iids(self, table)
    }

    fn append(&mut self, table: TableRef, event: StoredEvent) -> Result<()> {
        OpenTransaction::append(self, table, event)
    }

    async fn execute_sql(&mut self, sql: &str, arguments: Option<&[Value]>) -> Result<()> {
        OpenTransaction::execute_sql(self, sql, arguments).await
    }

    async fn open_query(&self, sql: &str, arguments: Vec<Value>) -> Result<Box<dyn WriteQueryCursor>> {
        let cursor = OpenTransaction::open_query(self, sql, arguments).await?;
        Ok(Box::new(TransactionQueryCursor(cursor)))
    }
}

struct TransactionQueryCursor(QueryCursor);

#[async_trait]
impl WriteQueryCursor for TransactionQueryCursor {
    async fn next_batch(&mut self) -> Result<Option<OwnedBatch>> {
        self.0.next_batch().await
    }
}

impl<'a> OpenTransaction<'a> {
    fn new(base: Snapshot, key: TransactionKey, options: &'a SubmitOptions, context: &'a ResolveContext) -> Result<Self> {
        let buffer = TransactionBuffer::new(base, key, Arc::clone(&context.memory))?;
        Ok(Self::with_buffer(buffer, options, context))
    }

    fn with_buffer(buffer: TransactionBuffer, options: &'a SubmitOptions, context: &'a ResolveContext) -> Self {
        let terms_time = buffer.tx_key().system_time;
        Self { buffer, options, context, trace_parent: None, unique_changes: OwnedUniqueChanges::default(), capacity_changes: OwnedCapacityChanges::default(), footprint: Default::default(), owned_changes: BTreeMap::new(), hosted_replay: None, erasures: Default::default(), attempt: Default::default(), decision: None, terms_time, interactive: false, plans: None }
    }
    pub fn tx_key(&self) -> TransactionKey { self.buffer.tx_key() }

    /// The iids of `table` in the database this transaction writes.
    pub fn iids(&self, table: &TableRef) -> rtdb_types::TableIids { self.buffer.iids(table) }

    fn decision_time(&self) -> Timestamp {
        self.attempt.clock_slot.map_or_else(|| self.receiver_time(), |slot| slot.reading)
    }

    fn receiver_time(&self) -> Timestamp {
        self.decision.map_or(self.terms_time, |sample| sample.instant)
    }

    async fn finish_source(
        mut self, result: TransactionResult, input: ResolvedInput, log_time: Timestamp,
        clock: retention::RetentionClock, selected: &[Operation], prepared: Option<StagedWrite>,
    ) -> Result<ResolvedTx> {
        let options = self.options;
        self.write_result(&result, options.user_metadata.as_ref(), Some(input.position()), Some(log_time), clock.time)?;
        if let ResolvedInput::Placed(attempt) = input {
            let controls = selected.iter().filter_map(|operation| match operation {
                Operation::Public(TxOp::HostedControl(control)) if result.committed() && !control.is_check() => Some(control.name()),
                _ => None,
            }).collect();
            let worlds = if result.committed() { crate::replica::worlds::source_inventory(selected)? } else { Vec::new() };
            self.retire_placed_outcomes(clock).await?;
            let archive_replay = result.committed() && self.hosted_replay.is_some();
            self.write_attempt_outcome(attempt, &result, clock.time, controls, worlds, archive_replay)?;
        }
        let lineage_keys = self.buffer.lineage_keys().clone();
        let mut writes = self.buffer.stage()?;
        if let Some(prepared) = prepared {
            writes.install_prepared_generation(prepared, &self.context.memory)?;
        }
        if let Some(replay) = self.hosted_replay.as_ref().filter(|_| result.committed()) {
            crate::hosted_control::replay_rank::verify(
                replay.rank(), writes.tables(), result.tx_key(), &self.context.memory, &lineage_keys,
            )?;
        }
        ResolvedTx::new(writes, result, input, None, None, self.context)
    }

    async fn finish_owned_effects(&mut self, operations: &[Operation]) -> Result<()> {
        self.finish_owned_unique().await?;
        self.finish_owned_capacity().await?;
        if let Some(replay) = &self.hosted_replay {
            replay.require_constraints_matched()?;
            replay.require_expiries_matched()?;
            self.erasures.require_replay_rank_spent()?;
        }
        self.check_final_constraints(operations).await?;
        self.check_spatial_readiness(operations).await
    }

    /// Constraint checks interpret mutations at their authored valid time.
    /// Held replay retains that time while ordering new system revisions.
    fn owned_constraint_present(&self) -> Timestamp {
        self.hosted_replay.as_ref().map_or(self.tx_key().system_time, |replay| replay.source_time())
    }

    pub fn snapshot(&self) -> Result<Snapshot> { self.buffer.snapshot() }
    pub fn append(&mut self, table: TableRef, event: StoredEvent) -> Result<()> {
        self.context.check_cancelled()?;
        check_writer_table(&table)?;
        self.buffer.append(table, event)
    }
    /// Stages a source's Arrow documents in their input order under this transaction's system time.
    pub fn append_arrow_puts(
        &mut self, table: &TableRef, documents: arrow_array::ArrayRef, headers: &[EventHeader],
    ) -> Result<()> {
        self.context.check_cancelled()?;
        check_writer_table(table)?;
        let batch = rtdb_format::data::owned_put_batch(documents, headers, None, &self.context.memory)?;
        self.buffer.append_batch(table, batch)
    }
    /// Stages one bounded page of source deletes under this transaction's system time.
    /// The ID iterator must produce the same identities when retried.
    pub fn append_arrow_deletes<'b>(
        &mut self, table: &TableRef, ids: impl ExactSizeIterator<Item = Result<EntityIdRef<'b>>> + Clone,
    ) -> Result<()> {
        let table_iids = self.buffer.iids(table);
        let iids = ids.map(move |id| id.map(|id| id.iid_in(&table_iids)));
        if iids.len() == 0 { return Ok(()); }
        let system_from = self.tx_key().system_time;
        let mut checked_rows = 0;
        if !table.is_owned_event_data() && let Ok(valid_time) = Interval::new(system_from, Timestamp::MAX)
            && check_writer_table(table).is_ok()
        {
            let iids = iids.clone().map(|iid| {
                let iid = iid?;
                self.context.check_cancelled()?;
                checked_rows += 1;
                Ok(iid)
            });
            let batch = rtdb_format::data::owned_delete_batch(iids, system_from, valid_time, &self.context.memory);
            if batch.and_then(|batch| self.buffer.append_batch(table, batch)).is_ok() {
                return Ok(());
            }
        }
        // Batch admission leaves positions untouched on failure. Keep the cancellation checks
        // the prefix already passed so a later cancelled row cannot mask an earlier append error.
        for (row, iid) in iids.enumerate() {
            let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None,
                iid: iid?, system_from, valid_time: Interval::new(system_from, Timestamp::MAX)?,
                operation: StoredOperation::Delete, recency: None };
            if row < checked_rows {
                self.buffer.append_to(table, event)?;
            } else {
                self.append(table.clone(), event)?;
            }
        }
        Ok(())
    }
    pub fn declare_table(&mut self, table: TableRef, columns: impl IntoIterator<Item = String>) -> Result<()> { check_table(&table)?; self.buffer.declare_table(table, columns) }

    pub async fn open_query(&self, sql: &str, arguments: Vec<Value>) -> Result<QueryCursor> {
        let context = self.context.query_context(self.snapshot()?, self.decision_time(), &self.options.default_tz, self.trace_parent)?;
        open_read_query(context, sql, arguments).await
    }

    pub async fn execute_sql(&mut self, sql: &str, arguments: Option<&[Value]>) -> Result<()> {
        self.execute_sql_typed(sql, arguments.map(|values| BoundArgumentRow::Values { values, types: None }), &mut None).await
    }

    /// `planned` carries one operation's mutation from each argument row to the next, which reuses it while the
    /// transaction's catalog answers the planning's lookups the same.
    async fn execute_sql_typed(&mut self, sql: &str, arguments: Option<BoundArgumentRow<'_>>, planned: &mut Option<PlannedMutation>) -> Result<()> {
        let (mutation, query, context, syntax) = self.plan_sql_mutation(sql, arguments, planned)?;
        if self.interactive && !matches!(mutation, rtdb_sql::Mutation::Put { .. } | rtdb_sql::Mutation::Patch { .. } | rtdb_sql::Mutation::Delete { .. }
            | rtdb_sql::Mutation::Assert { .. } | rtdb_sql::Mutation::CreateTable { .. })
        {
            return Err(interactive::unsupported());
        }
        self.execute_mutation(mutation, query, context, arguments, Some(syntax)).await.map_err(|error| error.with_context("sql", sql.into()))
    }

    fn plan_sql_mutation(&self, sql: &str, arguments: Option<BoundArgumentRow<'_>>, planned: &mut Option<PlannedMutation>)
        -> Result<(rtdb_sql::Mutation, Option<PreparedQuery>, Arc<QueryContext>, Arc<MemoryReservation>)> {
        self.context.check_cancelled()?;
        // A statement whose plan reads no table can't see the transaction's own writes, so it skips extending the snapshot with them.
        let snapshot = if planned.as_ref().is_some_and(|planned| !planned.reads) { self.buffer.base_snapshot() } else { self.snapshot()? };
        let context = self.context.query_context(snapshot, self.decision_time(), &self.options.default_tz, self.trace_parent)?;
        let parameter_types = match arguments {
            Some(BoundArgumentRow::Values { types: Some(types), .. } | BoundArgumentRow::Arrow { types, .. }) =>
                types.iter().map(rtdb_columnar::execution_type).enumerate().collect(),
            Some(BoundArgumentRow::Values { values, .. }) =>
                values.iter().enumerate().map(|(index, value)| (index, rtdb_columnar::execution_type(&value.logical_type()))).collect(),
            None => Default::default(),
        };
        let options = rtdb_sql::PrepareOptions { parameter_types, default_timezone: context.timezone.clone(), generate_series_end_exclusive: context.options.generate_series_end_exclusive, ..Default::default() };
        let with_sql = |error: Anomaly| error.with_context("sql", sql.into());
        let syntax = admit_sql_syntax(sql, &context.memory).map_err(with_sql)?;
        if planned.is_none() && let Some(plans) = &self.plans { *planned = plans.get(sql); }
        let reused = match planned.as_ref().filter(|planned| planned.options == options) {
            Some(planned) if planned.lookups.replay(&context.catalog).map_err(with_sql)? => Some((planned.mutation.clone(), planned.query.clone())),
            _ => None,
        };
        let (mutation, query) = match reused {
            Some(reused) => reused,
            None => {
                let recording = rtdb_plan::RecordingCatalog::new(&context.catalog);
                // Planning into its own scope shows whether the plan retains any memory, which would keep it to this transaction.
                let planning = context.memory.scope();
                let mutation = rtdb_sql::prepare_tx_in(sql, &recording, &options, &planning).map_err(with_sql)?;
                let retained_bytes = planning.used_bytes();
                *planned = recording.finish().map(|lookups| PlannedMutation { options, lookups, reads: reads_tables(&mutation), mutation: mutation.clone(), query: None });
                if let (Some(plans), Some(planned)) = (&self.plans, planned.as_ref()) { plans.remember(sql, planned, retained_bytes); }
                (mutation, None)
            }
        };
        Ok((mutation, query, context, syntax))
    }

    fn put_receipt(&mut self, id: &str, digest: &str, log_time: Timestamp) -> Result<()> {
        let key = self.tx_key();
        let document = StructFields::from([
            ("_id".into(), receipt_id(id, receipt_bucket(log_time))), ("digest".into(), Value::Utf8(digest.into())),
            ("tx_id".into(), Value::I64(key.tx_id.0)), ("tx_system_time".into(), time_value(key.system_time)),
        ]);
        let expires = Timestamp(log_time.0.saturating_add(RECEIPT_WINDOW_MICROS));
        self.buffer.put(receipts_table(), document, interval(log_time, expires)?)
    }

    fn write_attempt_outcome(
        &mut self, attempt: PlacedAttempt, result: &TransactionResult, log_time: Timestamp,
        controls: std::collections::BTreeSet<&str>, worlds: Vec<Value>, archive_replay: bool,
    ) -> Result<()> {
        let key = self.tx_key();
        let mut document = StructFields::from([
            ("_id".into(), Value::Utf8(attempt.outcome_key())),
            ("committed".into(), Value::Bool(result.committed())),
            ("tx_id".into(), Value::I64(key.tx_id.0)),
            ("tx_system_time".into(), time_value(key.system_time)),
        ]);
        if !controls.is_empty() {
            document.insert(crate::hosted_control::CONTROL_TABLES.into(),
                Value::list(controls.into_iter().map(|name| Value::Utf8(name.into())).collect()));
        }
        if !worlds.is_empty() {
            document.insert(crate::replica::worlds::WORLD_EFFECTS.into(), Value::list(worlds));
        }
        if archive_replay {
            document.insert(crate::hosted_control::RESOLVED_ARCHIVE_REPLAY.into(), Value::Bool(true));
        }
        let expires = Timestamp(log_time.0.saturating_add(RECEIPT_WINDOW_MICROS));
        self.buffer.put(TableRef::new("xt", PLACED_ATTEMPT_OUTCOME_TABLE), document, interval(log_time, expires)?)
    }

    async fn index_exists(&self, catalog: &str, name: &str) -> Result<bool> {
        if !self.buffer.contains_table(&TableRef::new("xt", catalog)) { return Ok(false); }
        let sql = format!("SELECT _id FROM xt.{catalog} WHERE _id = ?");
        let mut query = self.open_query(&sql, vec![Value::Utf8(name.into())]).await?;
        Ok(query.next_batch().await?.is_some())
    }

    /// `query` is `mutation`'s input already prepared, where its planning prepared one.
    async fn execute_mutation(&mut self, mutation: rtdb_sql::Mutation, query: Option<PreparedQuery>, context: Arc<QueryContext>, arguments: Option<BoundArgumentRow<'_>>, syntax: Option<Arc<MemoryReservation>>) -> Result<()> {
        use rtdb_sql::Mutation;
        let (table, input, kind) = match mutation {
            Mutation::Put { table, input } => (Some(table), input, MutationKind::Put),
            Mutation::Patch { table, input } => {
                if table.database != self.context.database { return Err(rtdb_plan::table_not_found("Mutation cannot write to another database")); }
                check_table(&table.table)?;
                let cursor = match query {
                    Some(query) => execute_prepared(&input, query, context, arguments, syntax).await?,
                    None => execute(input, context, arguments, syntax).await?,
                };
                // The document patch prepares a put through this dispatcher.
                return Box::pin(self.patch_sql_documents(&table.table, cursor)).await;
            }
            Mutation::Delete { table, input } => (Some(table), input, MutationKind::Delete),
            Mutation::Erase { table, input } => (Some(table), input, MutationKind::Erase),
            Mutation::Assert { input, message } => {
                let mut cursor = execute(input, context, arguments, syntax).await?;
                while let Some(batch) = cursor.next_batch().await? {
                    if batch.batch().num_rows() > 0 { return Ok(()); }
                }
                return Err(footprint_grant_state::assert_failed(message.unwrap_or_else(|| "Assert failed".into())));
            }
            Mutation::CreateTable { table, columns } => {
                let table = table.table;
                self.declare_table(table.clone(), columns.iter().map(|(name, _)| name.clone()))?;
                return self.buffer.record_sql_declaration(&table, &columns);
            },
            Mutation::CreateSearchIndex { name, table, columns, analyzer, history, if_not_exists } => {
                if table.database != self.context.database { return Err(rtdb_plan::table_not_found("A search index cannot cover another database's table")); }
                if TableRef::owned_schema(&table.table.schema) { check_table(&table.table)?; }
                check_search_index_name(&name)?;
                if if_not_exists && self.index_exists("search_indexes", &name).await? { return Ok(()); }
                let document = rtdb_types::StructFields::from([
                    ("_id".into(), Value::Utf8(name)), ("schema_name".into(), Value::Utf8(table.table.schema.clone())), ("table_name".into(), Value::Utf8(table.table.table.clone())),
                    ("columns".into(), Value::list(columns.into_iter().map(Value::Utf8).collect())), ("analyzer".into(), Value::Utf8(analyzer.name().into())),
                    ("version".into(), Value::I64(self.tx_key().tx_id.0)), ("history".into(), Value::Bool(history)),
                ]);
                return self.buffer.put(TableRef::new("xt", "search_indexes"), document, interval(self.tx_key().system_time, Timestamp::MAX)?);
            }
            Mutation::DropSearchIndex { name } => {
                check_search_index_name(&name)?;
                return self.buffer.delete(TableRef::new("xt", "search_indexes"), &rtdb_types::EntityId::String(name), interval(self.tx_key().system_time, Timestamp::MAX)?);
            }
            Mutation::CreateOrderedIndex { name, table, columns, if_not_exists } => {
                if table.database != self.context.database { return Err(rtdb_plan::table_not_found("An ordered index must cover a table in this database")); }
                check_table(&table.table)?;
                check_ordered_index_name(&name)?;
                if columns.iter().collect::<std::collections::BTreeSet<_>>().len() != columns.len()
                    || columns.iter().any(|column| matches!(column.as_str(), "_iid" | "_valid_from" | "_valid_to" | "_valid_time" | "_system_from" | "_system_to" | "_system_time" | "_recency"))
                {
                    return Err(Anomaly::incorrect("xtdb/invalid-index-columns", "An ordered index requires distinct stored columns"));
                }
                if self.index_exists("ordered_indexes", &name).await? {
                    if if_not_exists { return Ok(()); }
                    return Err(Anomaly::incorrect("xtdb/index-already-exists", format!("Index {name} already exists")));
                }
                let document = StructFields::from([
                    ("_id".into(), Value::Utf8(name)),
                    ("schema_name".into(), Value::Utf8(table.table.schema)),
                    ("table_name".into(), Value::Utf8(table.table.table)),
                    ("columns".into(), Value::list(columns.into_iter().map(Value::Utf8).collect())),
                    ("version".into(), Value::I64(self.tx_key().tx_id.0)),
                ]);
                return self.buffer.put(TableRef::new("xt", "ordered_indexes"), document, interval(self.tx_key().system_time, Timestamp::MAX)?);
            }
            Mutation::DropOrderedIndex { name } => {
                check_ordered_index_name(&name)?;
                if !self.index_exists("ordered_indexes", &name).await? {
                    return Err(Anomaly::incorrect("xtdb/index-not-found", format!("Index {name} does not exist")));
                }
                return self.buffer.delete(TableRef::new("xt", "ordered_indexes"), &rtdb_types::EntityId::String(name), interval(self.tx_key().system_time, Timestamp::MAX)?);
            }
            Mutation::CreateVectorIndex { name, table, column, partition, dimensions, method, recall, if_not_exists } => {
                if table.database != self.context.database { return Err(rtdb_plan::table_not_found("A vector index must cover a table in this database")); }
                check_table(&table.table)?;
                check_search_index_name(&name)?;
                let method = method.to_ascii_lowercase();
                if method != "ivf" { return Err(Anomaly::incorrect("rtdb.vector/method", format!("Unknown approximate method {method}; the supported method is ivf"))); }
                if !(recall.is_finite() && recall > 0.0 && recall <= 1.0) || dimensions <= 0 {
                    return Err(Anomaly::incorrect("rtdb.vector/definition", "A vector index needs positive dimensions and a recall target in (0, 1]"));
                }
                if self.index_exists("vector_indexes", &name).await? {
                    if if_not_exists { return Ok(()); }
                    return Err(Anomaly::incorrect("xtdb/index-already-exists", format!("Index {name} already exists")));
                }
                let document = StructFields::from([
                    ("_id".into(), Value::Utf8(name)),
                    ("schema_name".into(), Value::Utf8(table.table.schema)),
                    ("table_name".into(), Value::Utf8(table.table.table)),
                    ("column_name".into(), Value::Utf8(column)),
                    ("partition_columns".into(), Value::list(partition.into_iter().map(Value::Utf8).collect())),
                    ("dimensions".into(), Value::I64(dimensions)),
                    ("method".into(), Value::Utf8(method)),
                    ("recall".into(), Value::F64(recall)),
                    ("version".into(), Value::I64(self.tx_key().tx_id.0)),
                ]);
                return self.buffer.put(TableRef::new("xt", "vector_indexes"), document, interval(self.tx_key().system_time, Timestamp::MAX)?);
            }
            Mutation::DropVectorIndex { name } => {
                check_search_index_name(&name)?;
                if !self.index_exists("vector_indexes", &name).await? {
                    return Err(Anomaly::incorrect("xtdb/index-not-found", format!("Index {name} does not exist")));
                }
                return self.buffer.delete(TableRef::new("xt", "vector_indexes"), &rtdb_types::EntityId::String(name), interval(self.tx_key().system_time, Timestamp::MAX)?);
            }
            Mutation::GrantRole { user, role, revoke } => {
                if self.context.database != "xtdb" { return Err(Anomaly::incorrect("xtdb/role-membership-non-primary", "Role membership can only be managed on the primary 'xtdb' database.").with_context("db", self.context.database.clone().into())); }
                self.context.authorization.check_role_membership(&self.context.database, self.options.user.as_deref())?;
                use sha2::{Digest, Sha256};
                let length = i32::try_from(user.len()).map_err(|_| overflow())?;
                let mut hash = Sha256::new();
                hash.update(length.to_be_bytes());
                hash.update(user.as_bytes());
                hash.update(role.as_bytes());
                let digest = hash.finalize();
                let iid = Iid::from_slice(&digest[..16])?;
                let operation = if revoke { StoredOperation::Delete } else { StoredOperation::Put(StructFields::from([("user".into(), Value::Utf8(user)), ("role".into(), Value::Utf8(role))])) };
                return self.buffer.append(TableRef::new("xt", "role_membership"), StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid, system_from: self.tx_key().system_time, valid_time: interval(self.tx_key().system_time, Timestamp::MAX)?, operation, recency: None });
            }
        };
        let table = table.ok_or_else(|| Anomaly::fault("rtdb.tx/mutation-table", "Mutation has no target"))?;
        if table.database != self.context.database { return Err(rtdb_plan::table_not_found("Mutation cannot write to another database")); }
        if matches!(kind, MutationKind::Put)
            && table.table.schema == "xt" && table.table.table == HOSTED_CAPACITY_DECLARATIONS
        {
            let writer = self.hosted_capacity_writer().await?;
            let cursor = execute(input, context, arguments, syntax).await?;
            return self.stage_hosted_capacity_declarations(cursor, writer).await;
        }
        check_table(&table.table)?;
        let mut cursor = match query {
            Some(query) => execute_prepared(&input, query, context, arguments, syntax).await?,
            None => execute(input, context, arguments, syntax).await?,
        };
        let system_time = self.tx_key().system_time;
        while let Some(batch) = cursor.next_batch().await? {
            match kind {
                MutationKind::Put => {
                    let (page, _iids) = with_put_iids(&batch, &self.buffer.iids(&table.table), &self.context.memory)?;
                    self.stage_mutation_puts(&table.table, &page, system_time)?
                }
                MutationKind::Erase => {
                    let batch = batch.batch();
                    stage_mutation_tombstones(&mut self.buffer, &table.table, batch, kind, system_time, &self.context.memory)?;
                    let iids = mutation_column(batch, "_iid")?;
                    for row in 0..batch.num_rows() {
                        self.retire_unit_metadata(&table.table, iids.iid(row)?, None).await?;
                    }
                }
                MutationKind::Delete => stage_mutation_tombstones(
                    &mut self.buffer, &table.table, batch.batch(), kind, system_time, &self.context.memory,
                )?,
            }
        }
        Ok(())
    }

    fn stage_mutation_puts(&mut self, table: &TableRef, page: &OwnedBatch, system_time: Timestamp) -> Result<()> {
        let batch = page.batch();
        if batch.num_rows() == 0 { return Ok(()); }
        let memory = &self.context.memory;
        if let Some(put) = mutation_put_batch(page, system_time, memory)? { return self.buffer.append_batch(table, put); }

        let iids = mutation_column(batch, "_iid")?;
        let from = mutation_column(batch, "_valid_from")?;
        let to = mutation_column(batch, "_valid_to")?;
        let documents = batch.column_by_name("doc")
            .ok_or_else(|| Anomaly::fault("rtdb.tx/mutation-document", "Put mutation has no document column"))?;
        let read_header = |row| Ok(EventHeader {
            position: None,
            commit_position: 0,
            iid: iids.iid(row)?, system_from: system_time,
            valid_time: interval(from.time(row, system_time)?, to.time(row, Timestamp::MAX)?)?, op: EventOp::Put,
        });
        if matches!(documents.data_type(), DataType::Union(..))
            && let Some((put, declarations)) = mutation_layout_batch(documents.as_ref(), &read_header, memory)? {
            return self.buffer.append_assembled_put_batch(table, put, &declarations);
        }
        let mut start = 0;
        while start < batch.num_rows() {
            let Some((document, _)) = mutation_document(documents.as_ref(), start) else {
                read_header(start)?;
                return Err(Anomaly::fault("rtdb.tx/mutation-document", "Put mutation has no document"));
            };
            let end = mutation_document_run(documents.as_ref(), start, document);
            let gathered_end = if end == start + 1 {
                alternating_document_run(documents.as_ref(), start, document)
            } else { end };
            if gathered_end > start + 1
                && let Some(batch) = mutation_run_batch(documents.as_ref(), document, start..gathered_end, &read_header, memory)? {
                self.buffer.append_batch(table, batch)?;
                start = gathered_end;
                continue;
            }
            for row in start..end {
                let header = read_header(row)?;
                let (document, index) = mutation_document(documents.as_ref(), row).expect("A document run has a struct at every position");
                let content = document.slice(index, 1);
                let batch = rtdb_format::data::funded_put_batch(Arc::new(content), &[header], memory)?;
                self.buffer.append_batch(table, batch)?;
            }
            start = end;
        }
        Ok(())
    }

    async fn apply(&mut self, operation: &Operation) -> Result<()> {
        let direct = if let (Some(replay), Some(relation)) =
            (&mut self.hosted_replay, operation.direct_archive_relation())
        {
            let position = replay.take_direct_effect()?;
            if position == 0 && matches!(operation, Operation::Public(TxOp::OwnedReplayResidue { .. })) {
                return Err(replay_period_unavailable());
            }
            let owner = self.options.user.as_deref().ok_or_else(no_owned_principal)?;
            self.buffer.begin_direct_archive_effect(relation.table(owner), position)?;
            true
        } else {
            false
        };
        let span = match operation {
            Operation::Public(TxOp::Sql { sql, .. } | TxOp::SqlBytes { sql, .. }) => self.context.transaction_span(self.trace_parent, "xtdb.transaction.sql", &[("query.text", rtdb_observe::TraceValue::Text(sql))]),
            Operation::Public(TxOp::PatchDocs { table, .. } | TxOp::WriteArrowDocs { table, write: ArrowDocumentWrite::Patch, .. }) => self.context.transaction_span(self.trace_parent, "xtdb.transaction.patch-docs", &[("db", rtdb_observe::TraceValue::Text(&self.context.database)), ("schema", rtdb_observe::TraceValue::Text(&table.schema)), ("table", rtdb_observe::TraceValue::Text(&table.table))]),
            _ => None,
        };
        let parent = self.trace_parent;
        self.trace_parent = span.as_ref().map(|span| span.context()).or(parent);
        let result = rtdb_types::boxed_with(&mut *self, |this| this.apply_inner(operation)).await;
        self.trace_parent = parent;
        result?;
        if direct {
            self.buffer.finish_direct_archive_effect()?;
        }
        Ok(())
    }
    async fn apply_inner(&mut self, operation: &Operation) -> Result<()> {
        self.context.check_cancelled()?;
        match operation {
            Operation::Public(TxOp::Sql { sql, args }) => match args {
                Some(arguments) => self.execute_sql_arguments(sql, arguments).await,
                None => self.execute_sql(sql, None).await,
            }.map_err(|error| error.with_context("sql", sql.as_str().into())),
            Operation::Public(TxOp::SqlBytes { sql, arg_bytes }) => {
                async {
                    if arg_bytes.as_slice().is_empty() { return self.execute_sql(sql, None).await; }
                    let arguments = decode_arguments(arg_bytes.clone().into_bytes(), &self.context.memory)?;
                    self.execute_sql_arguments(sql, &arguments).await
                }.await.map_err(|error| error.with_context("sql", sql.as_str().into()))
            }
            Operation::Public(TxOp::PutArrowDocs { table, documents }) => self.put_arrow_documents(table, documents, None, None, false).await,
            Operation::Public(TxOp::WriteArrowDocs { table, documents, write, valid_from, valid_to }) => match write {
                ArrowDocumentWrite::Put => self.put_arrow_documents(table, documents, *valid_from, *valid_to, false).await,
                ArrowDocumentWrite::Insert => self.put_arrow_documents(table, documents, *valid_from, *valid_to, true).await,
                ArrowDocumentWrite::Patch => self.patch_arrow_documents(table, documents, *valid_from, *valid_to).await,
            },
            Operation::Public(TxOp::OwnedDeclareRelation { relation, schema }) =>
                self.declare_owned_relation(relation, schema).await,
            Operation::Public(TxOp::OwnedDeclareFixedRange { relation, rule }) => self.declare_fixed_range(relation, rule).await,
            Operation::Public(TxOp::OwnedDeclareCapacity { relation, column, prefix_bytes, cap, when }) =>
                self.declare_owned_capacity(relation, column, *prefix_bytes, *cap, when).await,
            Operation::Public(TxOp::OwnedDeclareUniquePath { relation, name, column }) =>
                self.declare_owned_unique_path(relation, name, column).await,
            Operation::Public(TxOp::OwnedDeclarePath { relation, name, columns }) =>
                self.declare_owned_path(relation, name, columns, OwnedPathKind::Ordered).await,
            Operation::Public(TxOp::OwnedDropSpatialPath { relation, name }) =>
                self.drop_owned_spatial_path(relation, name).await,
            Operation::Public(TxOp::OwnedAdoptRelation { source, destination, retain_micros }) =>
                self.adopt_owned_relation(source, destination, *retain_micros).await,
            Operation::Public(TxOp::OwnedRetireRelation { relation, retain_micros }) =>
                self.retire_owned_relation(relation, *retain_micros).await,
            Operation::Public(TxOp::OwnedDeclareSpatialPath { relation, name, columns }) =>
                self.declare_owned_path(relation, name, columns, OwnedPathKind::Spatial(rtdb_types::SpatialGeometryEncoding::TaggedWkb)).await,
            Operation::Public(TxOp::OwnedDeclareEncodedSpatialPath { relation, name, columns, encoding }) =>
                self.declare_owned_path(relation, name, columns, OwnedPathKind::Spatial(*encoding)).await,
            Operation::Public(TxOp::OwnedDeclareSearchPath { relation, name, column, analyzer }) =>
                self.declare_owned_path(relation, name, std::slice::from_ref(column), OwnedPathKind::Search(*analyzer)).await,
            Operation::Public(TxOp::OwnedDeclareVectorPath { relation, name, column, dimensions, recall }) =>
                self.declare_owned_vector_path(relation, name, column, *dimensions, *recall).await,
            Operation::Public(TxOp::HostedConstraintRefusal) => {
                Err(Anomaly::incorrect("rtdb.hosted/constraint-receipt", "Unexpected refusal boundary"))
            }
            Operation::Public(TxOp::HostedControl(control)) => {
                let transient_replay = self.hosted_replay.as_ref()
                    .is_some_and(|replay| replay.is_transient_replay_control(control));
                if !control_order::writes_hosted_control(control.is_check(), transient_replay) {
                    return Ok(());
                }
                if let Some(documents) = control.arrow_replacement() {
                    return self.put_arrow_documents(&control.table(), documents, Some(Timestamp(0)), Some(Timestamp::MAX), false).await;
                }
                if let Some(replacement) = control.replacement() {
                    let valid = interval(Timestamp(0), Timestamp::MAX)?;
                    self.buffer.put(control.table(), replacement.clone(), valid)?;
                }
                Ok(())
            }
            Operation::Public(TxOp::OwnedForkWorld { record, previous, sibling, attempt, fingerprint, root, .. }) => {
                self.reserve_owned_attempt(attempt, *fingerprint).await?;
                let documents = crate::Documents::new(vec![record.clone()], &self.context.memory)?;
                let relation = rtdb_types::OwnedRelation::world_catalog();
                if matches!(root, crate::OwnedForkRoot::WritesAdvance | crate::OwnedForkRoot::WritesRenewal | crate::OwnedForkRoot::ProposalHold | crate::OwnedForkRoot::ProposalShorten) {
                    // The ordered preconditions compared the exact original
                    // registration and its lease on the base snapshot.
                    let owner = self.options.user.as_deref().ok_or_else(no_owned_principal)?;
                    self.put_documents(&relation.table(owner), &documents, Some(Timestamp::MIN), Some(Timestamp::MAX),
                        DocumentWrite::Owned { relation: &relation, owner, create_only: false }).await?;
                } else {
                    self.write_owned(&relation, &documents, None, None, previous.is_none() || sibling.is_some()).await?;
                }
                if matches!(*root, crate::OwnedForkRoot::Writes | crate::OwnedForkRoot::WritesAdvance | crate::OwnedForkRoot::WritesRenewal | crate::OwnedForkRoot::WritesSibling | crate::OwnedForkRoot::ProposalWrites | crate::OwnedForkRoot::ProposalHold | crate::OwnedForkRoot::ProposalShorten) {
                    self.publish_owned_root_head().await?;
                }
                Ok(())
            }
            Operation::Public(TxOp::OwnedPublishRoot { attempt, fingerprint }) => {
                self.reserve_owned_attempt(attempt, *fingerprint).await?;
                self.publish_owned_root_head().await
            }
            Operation::Public(TxOp::OwnedPublishWorld { world, parent_pin, attempt, fingerprint, expected, advance_to, drop_world, settlement_pin, land_root, delete_root }) => {
                self.publish_owned_world(*world, *parent_pin, attempt, *fingerprint, *expected, *advance_to, *drop_world, *settlement_pin).await?;
                if delete_root.is_some() || land_root.is_some() { self.publish_owned_root_head().await?; }
                Ok(())
            },
            Operation::Public(TxOp::OwnedRequireSpatialPath { .. }) => Ok(()),
            Operation::Public(TxOp::OwnedDeadline { .. } | TxOp::OwnedClockSlot { .. } | TxOp::OwnedCheckWorldScope { .. } | TxOp::OwnedCheckWorldPurge { .. } | TxOp::OwnedCheckRange { .. } | TxOp::OwnedCheckCapacity { .. } | TxOp::OwnedCheck { .. }) => Ok(()),
            Operation::Public(TxOp::OwnedFootprintGrant(op)) => self.apply_ss8_grant_op(op).await,
            Operation::Public(TxOp::OwnedReplayResidue { relation, id, origin, valid }) =>
                self.replay_owned_residue(relation, id, *origin, *valid).await,
            Operation::Public(TxOp::OwnedErase { relation, id }) =>
                self.erase_owned(relation, id, rtdb_fold::OwnedChangeKind::Erase).await,
            Operation::Public(TxOp::OwnedSweepExpired { relation, id, created, expiry, .. }) =>
                self.sweep_owned_expiry(relation, id, *created, *expiry).await,
            Operation::Public(TxOp::OwnedDelete { relation, id, valid_from, valid_to }) =>
                self.delete_owned(relation, id, *valid_from, *valid_to).await,
            Operation::Public(TxOp::OwnedArrowDocs { relation, documents, create_only, valid_from, valid_to }) =>
                self.write_owned_arrow(relation, documents, *valid_from, *valid_to, *create_only).await,
            Operation::Public(TxOp::OwnedInsertDocs { relation, documents, valid_from, valid_to }) =>
                self.write_owned(relation, documents, *valid_from, *valid_to, true).await,
            Operation::Public(TxOp::OwnedRelativePeriod { .. }) => Err(Anomaly::incorrect(
                "rtdb.owned/validity-policy", "The Root period must be placed before staging",
            )),
            Operation::Public(TxOp::OwnedReplaceDocs { relation, documents, valid_from, valid_to }) =>
                self.write_owned(relation, documents, *valid_from, *valid_to, false).await,
            Operation::Public(TxOp::InsertDocs { table, documents, valid_from, valid_to }) => self.put_documents(table, documents, *valid_from, *valid_to, DocumentWrite::Insert).await,
            Operation::Public(TxOp::PutDocs { table, documents, valid_from, valid_to }) => self.put_documents(table, documents, *valid_from, *valid_to, DocumentWrite::Put).await,
            Operation::Public(TxOp::DeleteDocs { table, ids, valid_from, valid_to }) => {
                check_table(table)?;
                if ids.ids().is_empty() { return Ok(()); }
                let interval = interval(valid_from.unwrap_or(self.tx_key().system_time), valid_to.unwrap_or(Timestamp::MAX))?;
                for id in ids.ids() { self.buffer.delete(table.clone(), id, interval)?; }
                Ok(())
            }
            Operation::Public(TxOp::EraseDocs { table, ids }) => {
                check_table(table)?;
                for id in ids.ids() {
                    self.buffer.erase(table.clone(), id)?;
                    let iid = self.buffer.iids(table).of(id);
                    self.retire_unit_metadata(table, iid, None).await?;
                }
                Ok(())
            }
            Operation::Public(TxOp::PatchDocs { table, documents, valid_from, valid_to }) => self.patch_documents(table, documents, *valid_from, *valid_to).await,
            Operation::Removed(name) => Err(Anomaly::unsupported(if name == "xtql" { "xtdb/xtql-dml-removed" } else { "xtdb/tx-fns-removed" }, if name == "xtql" { "XTQL DML is no longer supported, as of 2.0.0-beta7. Please use SQL DML statements instead - see the release notes for more information." } else { "tx-fns are no longer supported, as of 2.0.0-beta7. Please use ASSERTs and SQL DML statements instead - see the release notes for more information." })),
        }
    }
    /// Patches the documents a SQL PATCH's input yields over the valid time it evaluated, as a document patch does.
    async fn patch_sql_documents(&mut self, table: &TableRef, mut cursor: QueryCursor) -> Result<()> {
        let mut rows: Vec<StructFields<Value>> = Vec::new();
        let mut valid = None;
        while let Some(page) = cursor.next_batch().await? {
            let batch = page.batch();
            let documents = mutation_column(batch, "doc")?;
            let from = mutation_column(batch, "_valid_from")?;
            let to = mutation_column(batch, "_valid_to")?;
            for row in 0..batch.num_rows() {
                if valid.is_none() { valid = Some((from.time(row, Timestamp::MIN)?, to.time(row, Timestamp::MAX)?)); }
                let Value::Struct(document) = documents.read(row)? else {
                    return Err(Anomaly::fault("rtdb.tx/mutation-document", "Patch mutation has no document"));
                };
                rows.push(document.iter().filter(|(_, value)| !matches!(value, Value::Undefined))
                    .map(|(name, value)| (name.clone(), value.clone())).collect());
            }
        }
        drop(cursor);
        let Some((from, to)) = valid else { return Ok(()); };
        let documents = crate::Documents::new(rows, &self.context.memory)?;
        self.patch_documents(table, &documents, Some(from), Some(to)).await
    }

    async fn patch_documents(&mut self, table: &TableRef, documents: &crate::Documents, from: Option<Timestamp>, to: Option<Timestamp>) -> Result<()> {
        let documents = crate::source::owned_row_documents(documents, &self.context.memory)?;
        self.patch_arrow_documents(table, &documents, from, to).await
    }

    async fn patch_arrow_documents(&mut self, table: &TableRef, documents: &ArrowDocuments, from: Option<Timestamp>, to: Option<Timestamp>) -> Result<()> {
        use rtdb_plan::{Binder, Expr, NamedExpr, Relation, RelationNode, Schema};
        let valid = interval(from.unwrap_or(self.tx_key().system_time), to.unwrap_or(Timestamp::MAX))?;
        if documents.array().is_empty() { return Ok(()); }
        let memory = &self.context.memory;
        let _iids = memory.reserve(documents.array().len().checked_mul(std::mem::size_of::<Iid>()).ok_or_else(overflow)?)?;
        let reader = documents.id_reader()?;
        let table_iids = self.buffer.iids(table);
        let iids = (0..documents.array().len())
            .map(|row| documents.with_entity_id(row, reader.as_ref(), memory, |id| id.iid_in(&table_iids)))
            .collect::<Result<Vec<_>>>()?;
        let batch = documents.patch_parameter(&iids, &self.context.memory)?;
        let ty = rtdb_columnar::from_field(batch.batch().schema_ref().field(0))?;
        let LogicalType::List { element, .. } = &ty else {
            return Err(Anomaly::fault("rtdb.tx/patch-parameters", "Patch argument has no documents"));
        };
        let mut binder = Binder::default();
        let element = binder.field("patch_doc", None, element.as_ref().clone())?;
        let expr = Expr::Parameter { index: 0, data_type: ty.clone() };
        let rows = Arc::new(Relation::new(Schema::new(vec![element.clone()])?, RelationNode::ColumnTable { expr, element: element.clone() })?);
        let expressions = ["_iid", "doc"].into_iter().map(|name| {
            let data_type = rtdb_plan::field_type(&element.data_type, name);
            Ok(NamedExpr {
                field: binder.field(name, None, data_type.clone())?,
                expr: Expr::Field { expr: Box::new(element.expression()), name: name.into(), data_type },
            })
        }).collect::<Result<Vec<_>>>()?;
        let input = Arc::new(rows.project(expressions)?);
        self.execute_patch(table, input, valid, Some(BoundArgumentRow::Arrow { batch: &batch, row: 0, types: &[ty] })).await
    }

    async fn execute_patch(&mut self, table: &TableRef, input: Arc<rtdb_plan::Relation>, valid: Interval, arguments: Option<BoundArgumentRow<'_>>) -> Result<()> {
        use rtdb_plan::{Expr, QualifiedTable, TemporalFilter};
        let context = self.context.query_context(self.snapshot()?, self.tx_key().system_time, &self.options.default_tz, self.trace_parent)?;
        let temporal = TemporalFilter::FromTo {
            from: Expr::Literal(time_value(valid.lower())),
            to: Expr::Literal(time_value(valid.upper())),
        };
        let table = QualifiedTable { database: self.context.database.clone(), table: table.clone() };
        let mutation = rtdb_sql::prepare_patch(table, input, temporal, &context.catalog)?;
        Box::pin(self.execute_mutation(mutation, None, context, arguments, None)).await
    }
    async fn declare_owned_relation(&mut self, relation: &rtdb_types::OwnedRelation, schema: &rtdb_fold::OwnedSchema) -> Result<()> {
        let owner = self.options.user.as_deref().filter(|owner| !owner.is_empty()).ok_or_else(no_owned_principal)?;
        if relation.world().is_some() || relation.is_world_catalog() { return Err(rtdb_fold::OwnedWorld::unavailable()); }
        require_root_carrier_schema(relation, Some(schema))?;
        let conflict = || Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/relation-exists",
            "The owned relation already has a different declaration or inferred data");
        let existing = self.read_owned_schema(owner, relation).await?;
        if let Some((existing, _)) = &existing {
            if existing == schema { return Ok(()); }
            if !existing.is_v2() || !schema.is_v2() { return Err(conflict()); }
        }
        let snapshot = self.snapshot()?;
        let widened;
        let _widening;
        let schema = if let Some((existing, _)) = &existing {
            _widening = self.context.memory.reserve((existing.retained_bytes() + schema.retained_bytes()) * 8 + 4096)?;
            widened = existing.widened(schema)?.ok_or_else(conflict)?;
            if *existing == widened { return Ok(()); }
            self.check_widened_paths(&snapshot, owner, relation, existing, &widened).await?;
            &widened
        } else {
            schema
        };
        if existing.is_none() && snapshot.contains_table(&relation.table(owner)) {
            return Err(conflict());
        }
        if let Some(duration) = schema.lifetime_micros().filter(|_| existing.is_none()) {
            if !relation.is_root_data() || snapshot.contains_table(&relation.unique_table(owner))
                || snapshot.contains_table(&relation.capacity_table(owner))
            {
                return Err(lifetime_uncovered());
            }
            let floor = rtdb_fold::OwnedLifetimeFloor::at(duration, self.tx_key().system_time)?;
            self.put_owned_lifetime_floor(owner, relation, floor)?;
        }
        self.check_capacity_schema(snapshot.clone(), owner, relation, schema).await?;
        self.check_unique_schema(snapshot, owner, relation, schema).await?;
        let _encoded = self.context.memory.reserve(schema.retained_bytes() * 8 + 4096)?;
        let document = StructFields::from([
            ("_id".into(), Value::Utf8(relation.name().into())),
            ("schema".into(), Value::Binary(schema.to_json()?)),
        ]);
        self.buffer.put(rtdb_types::OwnedRelation::relation_catalog(owner), document, Interval::ALL)
    }

    async fn check_widened_paths(
        &self, snapshot: &Snapshot, owner: &str, relation: &rtdb_types::OwnedRelation,
        before: &rtdb_fold::OwnedSchema, after: &rtdb_fold::OwnedSchema,
    ) -> Result<()> {
        let target = relation.table(owner);
        let conflict = || Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/relation-exists",
            "The owned declaration would change an installed path column");
        for catalog in [rtdb_types::OwnedRelation::path_catalog(owner), rtdb_types::OwnedRelation::search_catalog(owner), rtdb_types::OwnedRelation::spatial_catalog(owner), rtdb_types::OwnedRelation::vector_catalog(owner)] {
            if !snapshot.contains_table(&catalog) { continue; }
            let context = self.context.query_context(snapshot.clone(), self.tx_key().system_time,
                &self.options.default_tz, self.trace_parent)?.with_accelerators(Arc::from([]));
            let Some(mut paths) = rtdb_query::open_owned_path_catalog(context, &catalog, None).await? else { continue; };
            while let Some(batch) = paths.next_batch().await? {
                let batch = batch.batch();
                for row in 0..batch.num_rows() {
                    let cell = |name| ArrowCell::named(batch, name, row);
                    if cell("schema_name").and_then(ArrowCell::utf8) != Some(target.schema.as_str())
                        || cell("table_name").and_then(ArrowCell::utf8) != Some(target.table.as_str())
                    { continue; }
                    let columns = cell("columns").and_then(ArrowCell::list).ok_or_else(conflict)?;
                    for name in columns {
                        let name = name.utf8().ok_or_else(conflict)?;
                        let column_type = |schema: &rtdb_fold::OwnedSchema| if catalog.is_owned_search_catalog() {
                            schema.search_column_logical_type(name)
                        } else {
                            schema.path_column_logical_type(name)
                        };
                        if column_type(before) != column_type(after) {
                            return Err(conflict());
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn read_owned_schema(&self, owner: &str, relation: &rtdb_types::OwnedRelation) -> Result<Option<(rtdb_fold::OwnedSchema, Arc<MemoryReservation>)>> {
        let snapshot = self.snapshot()?;
        if !snapshot.contains_table(&rtdb_types::OwnedRelation::relation_catalog(owner)) {
            return Ok(None);
        }
        let context = self.context.query_context(snapshot, self.tx_key().system_time, &self.options.default_tz, self.trace_parent)?
            .with_accelerators(Arc::from([]));
        rtdb_query::read_owned_relation_schema(context, owner, relation).await
    }

    async fn drop_owned_spatial_path(
        &mut self, relation: &rtdb_types::OwnedRelation, path: &rtdb_types::OwnedRelation,
    ) -> Result<()> {
        let owner = self.options.user.as_deref().filter(|owner| !owner.is_empty()).ok_or_else(no_owned_principal)?;
        if relation.world().is_some() || relation.is_world_catalog() { return Err(rtdb_fold::OwnedWorld::unavailable()); }
        let catalog = rtdb_types::OwnedRelation::spatial_catalog(owner);
        let target = relation.table(owner);
        let snapshot = self.snapshot()?;
        let context = self.context.query_context(snapshot, self.tx_key().system_time, &self.options.default_tz, self.trace_parent)?;
        let Some(mut cursor) = rtdb_query::open_owned_path_catalog(context, &catalog, Some(path.name())).await? else {
            return Ok(());
        };
        let mut present = false;
        while let Some(batch) = cursor.next_batch().await? {
            let batch = batch.batch();
            for row in 0..batch.num_rows() {
                let text = |field| ArrowCell::named(batch, field, row).and_then(ArrowCell::utf8);
                if present
                    || text("_id") != Some(path.name())
                    || text("schema_name") != Some(target.schema.as_str())
                    || text("table_name") != Some(target.table.as_str())
                {
                    return Err(Anomaly::incorrect("rtdb.owned/spatial-path", "Spatial path belongs to another relation"));
                }
                present = true;
            }
        }
        if present { self.buffer.delete(catalog, &rtdb_types::EntityId::String(path.name().into()), Interval::ALL)?; }
        Ok(())
    }

    /// Fences the relation at this transaction: its paths leave the current catalogs, so no index serves it again.
    /// Its declaration stays, so historical reads inside the retention keep resolving its schema.
    /// Collection reclaims its tables once the retention has passed (gc.allium).
    async fn retire_owned_relation(&mut self, relation: &rtdb_types::OwnedRelation, retain_micros: i64) -> Result<()> {
        let owner = self.options.user.as_deref().filter(|owner| !owner.is_empty()).ok_or_else(no_owned_principal)?;
        if !relation.is_root_data() { return Err(rtdb_fold::OwnedWorld::unavailable()); }
        let retirement = rtdb_fold::OwnedRetirement::at(self.tx_key().system_time, retain_micros)?;
        let retired = rtdb_types::OwnedRelation::retired_catalog(owner);
        let snapshot = self.snapshot()?;
        let context = self.context.query_context(snapshot.clone(), self.tx_key().system_time, &self.options.default_tz, self.trace_parent)?;
        if snapshot.contains_table(&retired)
            && let Some(existing) = rtdb_query::read_owned_retirement(Arc::clone(&context), owner, relation).await?
        {
            return if existing.retain_micros == retain_micros { Ok(()) } else {
                Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/relation-retired", "The owned relation is already retired with another retention"))
            };
        }
        let id = |name: &str| rtdb_types::EntityId::String(name.into());
        let target = relation.table(owner);
        for catalog in [
            rtdb_types::OwnedRelation::path_catalog(owner),
            rtdb_types::OwnedRelation::search_catalog(owner),
            rtdb_types::OwnedRelation::spatial_catalog(owner),
            rtdb_types::OwnedRelation::vector_catalog(owner),
        ] {
            if !snapshot.contains_table(&catalog) { continue; }
            let Some(mut cursor) = rtdb_query::open_owned_path_catalog(Arc::clone(&context), &catalog, None).await? else { continue; };
            let mut paths = Vec::new();
            while let Some(batch) = cursor.next_batch().await? {
                let batch = batch.batch();
                for row in 0..batch.num_rows() {
                    let text = |field| ArrowCell::named(batch, field, row).and_then(ArrowCell::utf8);
                    if text("schema_name") == Some(target.schema.as_str()) && text("table_name") == Some(target.table.as_str())
                        && let Some(path) = text("_id")
                    {
                        paths.push(path.to_owned());
                    }
                }
            }
            for path in paths { self.buffer.delete(catalog.clone(), &id(&path), Interval::ALL)?; }
        }
        self.buffer.put(retired, retirement.record(relation), Interval::ALL)
    }

    /// No write or declaration reaches a relation this transaction or an earlier one retired.
    async fn check_unretired(&self, owner: &str, operations: &[Operation]) -> Result<()> {
        let retiring: BTreeSet<&str> = operations.iter().filter_map(|operation| match operation {
            Operation::Public(TxOp::OwnedRetireRelation { relation, .. }) => Some(relation.name()),
            _ => None,
        }).collect();
        let mut touched = BTreeSet::new();
        for operation in operations {
            if matches!(operation, Operation::Public(TxOp::OwnedRetireRelation { .. })) { continue; }
            let Some(relation) = operation.owned_relation() else { continue; };
            let root = relation.root_relation();
            let target = root.as_ref().unwrap_or(relation);
            if !target.is_root_data() { continue; }
            // A layout replacement rechecks the original population against
            // the committed prestate before retiring that relation.
            let prestate_range = matches!(operation, Operation::Public(TxOp::OwnedCheckRange { .. })) && root.is_none();
            if retiring.contains(target.name()) && !prestate_range { return Err(relation_retired()); }
            touched.insert(target.clone());
        }
        let snapshot = self.buffer.base_snapshot();
        if touched.is_empty() || !snapshot.contains_table(&rtdb_types::OwnedRelation::retired_catalog(owner)) { return Ok(()); }
        let context = self.context.query_context(snapshot, self.tx_key().system_time, &self.options.default_tz, self.trace_parent)?;
        for relation in touched {
            if rtdb_query::read_owned_retirement(Arc::clone(&context), owner, &relation).await?.is_some() {
                return Err(relation_retired());
            }
        }
        Ok(())
    }

    async fn declare_owned_path(
        &mut self, relation: &rtdb_types::OwnedRelation, name: &rtdb_types::OwnedRelation,
        columns: &[String], kind: OwnedPathKind,
    ) -> Result<()> {
        let owner = self.options.user.as_deref().filter(|owner| !owner.is_empty()).ok_or_else(no_owned_principal)?;
        if relation.world().is_some() || relation.is_world_catalog() { return Err(rtdb_fold::OwnedWorld::unavailable()); }
        let target = relation.table(owner);
        if kind != OwnedPathKind::Ordered && self.owned_changes.get(relation.name()).is_some_and(|group| group.erased) {
            return Err(purge_path_uncovered());
        }
        let catalog = match kind {
            OwnedPathKind::Search(_) => rtdb_types::OwnedRelation::search_catalog(owner),
            OwnedPathKind::Ordered => rtdb_types::OwnedRelation::path_catalog(owner),
            OwnedPathKind::Spatial(_) => rtdb_types::OwnedRelation::spatial_catalog(owner),
        };
        let declaration = self.read_owned_schema(owner, relation).await?;
        let snapshot = self.snapshot()?;
        if declaration.is_none() && !snapshot.contains_table(&target) {
            return Err(Anomaly::incorrect("rtdb.owned/path-relation", "Owned path requires a declared or stored relation"));
        }
        let declared_type = |name: &str| declaration.as_ref().and_then(|(schema, _)| schema.path_column_type(name));
        let available = snapshot.column_names(&target);
        if matches!(kind, OwnedPathKind::Spatial(_)) {
            if !(1..=16).contains(&columns.len())
                || columns.iter().collect::<std::collections::BTreeSet<_>>().len() != columns.len()
                || columns.iter().any(|column| column.starts_with('_') || declared_type(column) != Some(rtdb_types::ScalarType::Binary))
            {
                return Err(Anomaly::incorrect("rtdb.owned/spatial-path-columns", "Owned spatial paths require distinct declared Binary columns, geometry first"));
            }
        } else if matches!(kind, OwnedPathKind::Search(_)) {
            let [column] = columns else { return Err(invalid_search_path_column()); };
            let clear = if let Some((schema, _)) = &declaration {
                schema.search_column_logical_type(column).is_some()
            } else {
                let types = snapshot.column_types_for(&target, columns.iter().cloned());
                types.get(column).is_some_and(rtdb_types::LogicalType::is_clear_search_text)
            };
            if column.starts_with('_') || !clear {
                return Err(invalid_search_path_column());
            }
        } else if !(2..=16).contains(&columns.len())
            || columns.last().is_none_or(|column| column != "_id")
            || columns.iter().collect::<std::collections::BTreeSet<_>>().len() != columns.len()
            || columns[..columns.len() - 1].iter().any(|column| {
                column.starts_with('_') || if declaration.is_some() {
                    declared_type(column).is_none()
                } else {
                    !available.contains(column)
                }
            })
        {
            return Err(Anomaly::incorrect("rtdb.owned/path-columns", "Owned path requires distinct stored columns ending in _id"));
        }
        if snapshot.contains_table(&catalog) {
            let context = self.context.query_context(snapshot, self.tx_key().system_time, &self.options.default_tz, self.trace_parent)?;
            if let Some(mut existing) = rtdb_query::open_owned_path_catalog(context, &catalog, Some(name.name())).await? {
                let different = || Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/path-exists", "Owned path name has a different declaration");
                let mut found = false;
                while let Some(batch) = existing.next_batch().await? {
                    let batch = batch.batch();
                    for row in 0..batch.num_rows() {
                        if found { return Err(different()); }
                        let cell = |field| ArrowCell::named(batch, field, row);
                        let text = |field| cell(field).and_then(ArrowCell::utf8);
                        let stored_columns = cell("columns").and_then(ArrowCell::list).ok_or_else(different)?;
                        if text("_id") != Some(name.name())
                            || text("schema_name") != Some(target.schema.as_str())
                            || text("table_name") != Some(target.table.as_str())
                            || stored_columns.len() != columns.len()
                            || !stored_columns.zip(columns).all(|(value, expected)| value.utf8() == Some(expected.as_str()))
                        {
                            return Err(different());
                        }
                        if let OwnedPathKind::Spatial(expected) = kind {
                            let declared = match cell("geometry_encoding").map(ArrowCell::physical).transpose()? {
                                Some(value) if value.field.data_type() != &DataType::Null && !value.array.is_null(value.row) =>
                                    Some(value.utf8().ok_or_else(|| Anomaly::fault("rtdb.spatial/path-catalog",
                                        "The spatial path catalog contains an invalid declaration"))?),
                                _ => None,
                            };
                            let stored = rtdb_types::SpatialGeometryEncoding::parse_declared(declared)?;
                            if stored != expected { return Err(different()); }
                        }
                        if let OwnedPathKind::Search(expected) = kind
                            && text("analyzer").map_or(Some(rtdb_plan::Analyzer::Simple), rtdb_plan::Analyzer::parse) != Some(expected)
                        {
                            return Err(different());
                        }
                        found = true;
                    }
                }
                if found { return Ok(()); }
            }
        }
        use arrow_array::{ArrayRef, Int64Array, StringArray, StructArray, builder::{ListBuilder, StringBuilder}};
        let name_bytes = columns.iter().try_fold(0usize, |bytes, name| {
            bytes.checked_add(name.len()).ok_or_else(overflow)
        })?;
        let column_bytes = name_bytes.checked_add(columns.len() * 32 + 4096).ok_or_else(overflow)?;
        let _scratch = self.context.memory.reserve(column_bytes)?;
        let strings = StringBuilder::with_capacity(columns.len(), name_bytes);
        let mut column_names = ListBuilder::with_capacity(strings, 1);
        for column in columns {
            column_names.values().append_value(column);
        }
        column_names.append(true);
        let text = |value| Arc::new(StringArray::from(vec![value])) as ArrayRef;
        let mut columns = vec![
            ("_id", text(name.name())),
            ("schema_name", text(target.schema.as_str())),
            ("table_name", text(target.table.as_str())),
            ("columns", Arc::new(column_names.finish())),
            ("version", Arc::new(Int64Array::from(vec![self.tx_key().tx_id.0]))),
        ];
        if let OwnedPathKind::Spatial(encoding) = kind
            && encoding != rtdb_types::SpatialGeometryEncoding::TaggedWkb
        {
            columns.push(("geometry_encoding", text(encoding.name())));
        }
        if let OwnedPathKind::Search(analyzer) = kind && analyzer != rtdb_plan::Analyzer::Simple {
            columns.push(("analyzer", text(analyzer.name())));
        }
        let document = RecordBatch::try_from_iter(columns)
            .map_err(|error| Anomaly::fault("rtdb.owned/path-catalog", error.to_string()))?;
        let header = EventHeader { position: None,
            commit_position: 0,
            iid: self.buffer.iids(&catalog).of(&rtdb_types::EntityId::String(name.name().into())),
            system_from: self.tx_key().system_time,
            valid_time: Interval::ALL,
            op: EventOp::Put,
        };
        let batch = rtdb_format::data::owned_put_batch(
            Arc::new(StructArray::from(document)), &[header], None, &self.context.memory,
        )?;
        self.buffer.append_batch(&catalog, batch)
    }

    /// Declares an approximate vector path; a repeated declaration must match the installed one exactly.
    async fn declare_owned_vector_path(
        &mut self, relation: &rtdb_types::OwnedRelation, name: &rtdb_types::OwnedRelation, column: &str, dimensions: i64, recall: f64,
    ) -> Result<()> {
        let owner = self.options.user.as_deref().filter(|owner| !owner.is_empty()).ok_or_else(no_owned_principal)?;
        if relation.world().is_some() || relation.is_world_catalog() { return Err(rtdb_fold::OwnedWorld::unavailable()); }
        if column.starts_with('_') || !(1..=4096).contains(&dimensions) || !(recall.is_finite() && recall > 0.0 && recall <= 1.0) {
            return Err(Anomaly::incorrect("rtdb.owned/vector-path", "An owned vector path names one stored column, 1 to 4096 dimensions and a recall target in (0, 1]"));
        }
        let target = relation.table(owner);
        let catalog = rtdb_types::OwnedRelation::vector_catalog(owner);
        let declaration = self.read_owned_schema(owner, relation).await?;
        let snapshot = self.snapshot()?;
        if declaration.is_none() && !snapshot.contains_table(&target) {
            return Err(Anomaly::incorrect("rtdb.owned/path-relation", "Owned path requires a declared or stored relation"));
        }
        if snapshot.contains_table(&catalog) {
            let context = self.context.query_context(snapshot, self.tx_key().system_time, &self.options.default_tz, self.trace_parent)?;
            if let Some(mut existing) = rtdb_query::open_owned_path_catalog(context, &catalog, Some(name.name())).await? {
                let different = || Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/path-exists", "Owned path name has a different declaration");
                let mut found = false;
                while let Some(batch) = existing.next_batch().await? {
                    let batch = batch.batch();
                    for row in 0..batch.num_rows() {
                        if found { return Err(different()); }
                        let cell = |field| ArrowCell::named(batch, field, row);
                        let text = |field| cell(field).and_then(ArrowCell::utf8);
                        let mut stored = cell("columns").and_then(ArrowCell::list).ok_or_else(different)?;
                        let stored_column = stored.next().and_then(|cell| cell.utf8());
                        let stored_recall = cell("recall").and_then(|cell| rtdb_columnar::read_value(cell.field, cell.array, cell.row).ok());
                        if text("_id") != Some(name.name())
                            || text("schema_name") != Some(target.schema.as_str())
                            || text("table_name") != Some(target.table.as_str())
                            || stored_column != Some(column) || stored.next().is_some()
                            || cell("dimensions").and_then(ArrowCell::int64) != Some(dimensions)
                            || stored_recall != Some(Value::F64(recall))
                        {
                            return Err(different());
                        }
                        found = true;
                    }
                }
                if found { return Ok(()); }
            }
        }
        use arrow_array::{ArrayRef, Float64Array, Int64Array, StringArray, StructArray, builder::{ListBuilder, StringBuilder}};
        let _scratch = self.context.memory.reserve(column.len().saturating_add(4096))?;
        let mut column_names = ListBuilder::with_capacity(StringBuilder::with_capacity(1, column.len()), 1);
        column_names.values().append_value(column);
        column_names.append(true);
        let text = |value| Arc::new(StringArray::from(vec![value])) as ArrayRef;
        let document = RecordBatch::try_from_iter([
            ("_id", text(name.name())),
            ("schema_name", text(target.schema.as_str())),
            ("table_name", text(target.table.as_str())),
            ("columns", Arc::new(column_names.finish()) as ArrayRef),
            ("version", Arc::new(Int64Array::from(vec![self.tx_key().tx_id.0])) as ArrayRef),
            ("dimensions", Arc::new(Int64Array::from(vec![dimensions])) as ArrayRef),
            ("recall", Arc::new(Float64Array::from(vec![recall])) as ArrayRef),
        ]).map_err(|error| Anomaly::fault("rtdb.owned/path-catalog", error.to_string()))?;
        let header = EventHeader { position: None,
            commit_position: 0,
            iid: self.buffer.iids(&catalog).of(&rtdb_types::EntityId::String(name.name().into())),
            system_from: self.tx_key().system_time,
            valid_time: Interval::ALL,
            op: EventOp::Put,
        };
        let batch = rtdb_format::data::owned_put_batch(
            Arc::new(StructArray::from(document)), &[header], None, &self.context.memory,
        )?;
        self.buffer.append_batch(&catalog, batch)
    }

    async fn apply_selected_refusal(
        &mut self,
        primary: &[Operation],
        refusal: &[Operation],
        scope: Option<rtdb_format::PlacedAttemptScope>,
    ) -> Result<()> {
        let _checks = self.context.memory.reserve(
            (primary.len() + refusal.len()).checked_mul(std::mem::size_of::<Operation>() + 128)
                .ok_or_else(overflow)?,
        )?;
        let reads_worlds = primary.iter().any(|op| matches!(op,
            Operation::Public(TxOp::OwnedCheckWorldPurge { .. }
                | TxOp::OwnedCheckWorldScope { clock: Some(_), .. })
        ));
        let operations = primary.iter().filter_map(constraint_receipt::shared_check)
            .filter(|op| reads_worlds || !matches!(op,
                Operation::Public(TxOp::OwnedCheckWorldScope { clock: None, .. })
            ))
            .chain(refusal).cloned().collect::<Vec<_>>();
        let operations = operations.as_slice();
        self.check_owned_preconditions(operations, scope, false).await?;
        for operation in operations {
            self.context.check_cancelled()?;
            validate_document_operation(operation, self.options.user.as_deref())?;
            self.apply(operation).await?;
        }
        self.finish_owned_unique().await?;
        self.finish_owned_capacity().await?;
        self.check_spatial_readiness(operations).await?;
        self.write_owned_changes().await
    }

    async fn check_spatial_readiness(&self, operations: &[Operation]) -> Result<()> {
        let mut context = None;
        for operation in operations {
            let Operation::Public(TxOp::OwnedRequireSpatialPath { relation, name, columns, encoding }) = operation
            else { continue; };
            let owner = self.options.user.as_deref().ok_or_else(no_owned_principal)?;
            let context = match &context {
                Some(context) => Arc::clone(context),
                None => {
                    let final_context = self.context.query_context(
                        self.snapshot()?, self.tx_key().system_time, &self.options.default_tz, self.trace_parent,
                    )?;
                    context = Some(Arc::clone(&final_context));
                    final_context
                }
            };
            let extension = self.context.path_extension.as_ref().ok_or_else(|| Anomaly::new(AnomalyCategory::Conflict,
                "rtdb.owned/spatial-not-ready", "No spatial index is registered for this database"))?;
            let check = extension.require_path_ready(Arc::clone(&context), owner, relation, name, columns, *encoding);
            context.reading(check).await?;
        }
        Ok(())
    }

    async fn check_owned_preconditions(
        &mut self, operations: &[Operation], source_scope: Option<rtdb_format::PlacedAttemptScope>, has_clock_slot: bool,
    ) -> Result<()> {
        let owner = self.options.user.as_deref().filter(|owner| !owner.is_empty()).ok_or_else(no_owned_principal)?;
        let replay = crate::hosted_control::hosted_replay_controls(operations.iter().filter_map(|op| match op {
            Operation::Public(TxOp::HostedControl(control)) => Some(control),
            _ => None,
        }))?;
        if replay.is_none() {
            schedule_order::validate(operations)?;
        }
        let mut deadline = None;
        for operation in operations {
            if let Operation::Public(TxOp::OwnedDeadline { until, .. }) = operation {
                if deadline.replace(*until).is_some() {
                    return Err(Anomaly::incorrect("rtdb.owned/duplicate-deadline", "An owned transaction may supply at most one deadline"));
                }
            }
        }
        if let Some(scope) = operations.iter().find_map(|operation| match operation {
            Operation::Public(TxOp::OwnedSweepExpired { scope, .. }) => Some(*scope),
            _ => None,
        }) {
            self.context.authorization.check_role_membership(&self.context.database, self.options.user.as_deref())?;
            if operations.len() != 2 || deadline.is_none() || source_scope != Some(scope) {
                return Err(lifetime_uncovered());
            }
        }
        self.check_unretired(owner, operations).await?;
        let base = self.buffer.base_snapshot();
        let new_lifetimes: BTreeSet<_> = operations.iter().filter_map(|operation| match operation {
            Operation::Public(TxOp::OwnedDeclareRelation { relation, schema }) if schema.lifetime_micros().is_some() => Some(relation),
            _ => None,
        }).collect();
        for operation in operations {
            let Some(relation) = operation.owned_relation() else { continue; };
            let root = relation.root_relation();
            let target = root.as_ref().unwrap_or(relation);
            if new_lifetimes.contains(target) || base.contains_table(&target.lifetime_table(owner)) {
                match operation {
                    Operation::Public(TxOp::OwnedErase { .. }) if replay.is_some() && root.is_none() => (),
                    Operation::Public(TxOp::OwnedDeclareRelation { .. } | TxOp::OwnedDeclarePath { .. }
                        | TxOp::OwnedInsertDocs { .. } | TxOp::OwnedCheck { .. } | TxOp::OwnedCheckRange { .. }
                        | TxOp::OwnedSweepExpired { .. } | TxOp::OwnedRequireSpatialPath { .. } | TxOp::OwnedRetireRelation { .. })
                    | Operation::Public(TxOp::OwnedArrowDocs { create_only: true, .. }) if root.is_none() => (),
                    _ => return Err(lifetime_uncovered()),
                }
            }
        }
        let unavailable = rtdb_fold::OwnedWorld::unavailable;
        let publications = operations.iter().filter_map(|operation| match operation {
            Operation::Public(TxOp::OwnedPublishWorld { world, parent_pin, attempt, fingerprint, advance_to, drop_world, settlement_pin, .. }) =>
                Some((*world, attempt, *fingerprint, *advance_to, *drop_world, *settlement_pin, *parent_pin)),
            _ => None,
        }).take(9).collect::<Vec<_>>();
        let mut root_publications = operations.iter().filter_map(|operation| match operation {
            Operation::Public(TxOp::OwnedPublishRoot { attempt, fingerprint }) => Some((attempt, *fingerprint)),
            _ => None,
        });
        let root_publication = root_publications.next();
        if root_publication.is_some() && (root_publications.next().is_some() || publications.is_empty()) {
            return Err(unavailable());
        }
        let publishing_worlds = publications.iter().map(|(world, ..)| *world).collect::<BTreeSet<_>>();
        let observing_worlds = independent_world_observations(operations, &publishing_worlds);
        let world_batch = publications.len() > 1 || root_publication.is_some()
            || (!publications.is_empty() && !observing_worlds.is_empty());
        let hosted_world_reads = crate::hosted_control::hosted_root_world_reads(operations);
        let root_conditions = !publications.is_empty() && operations.iter().any(|operation| match operation {
            Operation::Public(TxOp::OwnedCheck { relation, .. } | TxOp::OwnedCheckRange { relation, .. }
                | TxOp::OwnedCheckCapacity { relation, .. }) =>
                relation.world().is_none() && !relation.is_world_catalog(),
            _ => false,
        });
        if publications.len() + observing_worlds.len() > 8 { return Err(unavailable()); }
        if publications.is_empty() && operations.iter().any(|operation| match operation {
            Operation::Public(TxOp::OwnedInsertDocs { relation, .. } | TxOp::OwnedReplaceDocs { relation, .. }) => relation.world().is_some(),
            _ => false,
        }) {
            return Err(unavailable());
        }
        let mut scoped = operations.iter().filter_map(Operation::owned_relation);
        let mut admitted = BTreeSet::new();
        if let Some(first) = scoped.next() {
            if first.is_world_catalog() { return Err(unavailable()); }
            let world = first.world();
            if world_batch || root_conditions || hosted_world_reads {
                for relation in std::iter::once(first).chain(scoped) {
                    match relation.world() {
                        Some(world) => { admitted.insert(world); }
                        None if (hosted_world_reads || root_conditions || root_publication.is_some())
                            && !relation.is_world_catalog() => (),
                        None => return Err(unavailable()),
                    }
                    if admitted.len() > 8 { return Err(unavailable()); }
                }
            } else {
                if scoped.any(|relation| relation.world() != world || relation.is_world_catalog()) {
                    return Err(unavailable());
                }
                admitted.extend(world);
            }
        }
        let retained_release = crate::hosted_control::retained_release_world(operations);
        let proposal_overlay = crate::hosted_control::hosted_proposal_overlay(operations);
        let proposal_land = crate::hosted_control::hosted_proposal_land(operations);
        if !has_clock_slot && proposal_land.is_some_and(|land| {
            land.effect != crate::hosted_control::ProposalLandingEffect::Close
        }) {
            return Err(Anomaly::incorrect(
                "rtdb.owned/invalid-clock-slot", "Proposal landing requires its assigned transaction clock",
            ));
        }
        let mut clock_worlds = BTreeSet::new();
        for clock in operations.iter().filter_map(|operation| match operation {
            Operation::Public(TxOp::OwnedCheckWorldScope { clock: Some(clock), .. }) => Some(clock),
            _ => None,
        }) {
            if !(hosted_world_reads || world_batch) || publishing_worlds.contains(&clock.world)
                || !clock_worlds.insert(clock.world)
            {
                return Err(unavailable());
            }
            admitted.insert(clock.world);
            if admitted.len() > 8 {
                return Err(unavailable());
            }
        }
        if !publications.is_empty() && !observing_worlds.is_empty()
            && (proposal_land.is_some() || proposal_overlay.is_some() || retained_release.is_some())
        {
            return Err(unavailable());
        }
        if proposal_land.is_some() {
            self.buffer.retain_owned_positions()?;
        }
        if let Some(replay) = &replay {
            self.buffer.retain_archived_owned_positions(replay.commit_positions().to_vec())?;
        } else if proposal_land.is_none() && !publications.is_empty() {
            self.buffer.retain_world_carrier_positions()?;
        }
        admitted.extend(proposal_land.map(|landing| landing.world));
        if proposal_land.is_none() && operations.iter().any(|op| matches!(op,
            Operation::Public(TxOp::OwnedPublishWorld { land_root: Some(_), .. })
        )) {
            return Err(unavailable());
        }
        admitted.extend(retained_release);
        admitted.extend(proposal_overlay);
        admitted.extend(publishing_worlds);
        if proposal_overlay.is_none() && publications.iter().any(|publication| publication.5.is_some()) {
            return Err(unavailable());
        }
        if retained_release.is_none() && operations.iter().any(|op| matches!(
            op, Operation::Public(TxOp::OwnedPublishWorld { delete_root: Some(_), .. })
        )) {
            return Err(unavailable());
        }
        if !admitted.is_empty() {
            let context = self.context.query_context(self.snapshot()?, self.tx_key().system_time, &self.options.default_tz, self.trace_parent)?;
            for world in admitted {
                let record = rtdb_query::read_owned_world(Arc::clone(&context), owner, world).await?.ok_or_else(unavailable)?;
                if record.0.dropped || self.decision_time() >= record.0.until {
                    return Err(unavailable());
                }
                self.footprint.reach(world, record);
            }
        }
        if publications.iter().any(|(world, _, _, _, _, _, parent_pin)| {
            !self.footprint.holds_at(*world, *parent_pin)
        }) {
            return Err(unavailable());
        }
        if deadline.is_some_and(|until| !crate::system_time::owned_deadline_is_live(self.decision_time().0, until.0)) {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/expired", "Owned transaction reached its deadline before ordering"));
        }
        if let Some(root) = operations.iter().find_map(|operation| match operation {
            Operation::Public(TxOp::OwnedForkWorld { root, .. }) => Some(*root),
            _ => None,
        }) {
            use crate::OwnedForkRoot;
            let proposal_shorten = root == OwnedForkRoot::ProposalShorten;
            let proposal_hold = matches!(root, OwnedForkRoot::ProposalHold | OwnedForkRoot::ProposalShorten);
            let renewal = root == OwnedForkRoot::WritesRenewal || proposal_hold;
            let sibling_fork = root == OwnedForkRoot::WritesSibling;
            let replaces_pin = matches!(root, OwnedForkRoot::WritesAdvance | OwnedForkRoot::WritesRenewal | OwnedForkRoot::ProposalHold | OwnedForkRoot::ProposalShorten);
            let bounded_write = replaces_pin || sibling_fork;
            let publish_root = root == OwnedForkRoot::Writes || root == OwnedForkRoot::ProposalWrites || bounded_write;
            let with_root = root != OwnedForkRoot::None;
            let proposal_publication = matches!(root, OwnedForkRoot::ProposalControls | OwnedForkRoot::ProposalWrites);
            let mut held_publication = false;
            let mut forks = 0;
            let mut checks = 0;
            let mut root_rows = 0usize;
            let mut control_writes = 0usize;
            let mut existing_control_write = false;
            let mut replacement = None;
            let mut effects = 1usize + usize::from(publish_root); // Shared attempt and optional Root head.
            let mut expected_tip = None;
            let mut checked_tip = None;
            if !crate::hosted_control::root_partition_frontiers_match(operations) {
                return Err(unavailable());
            }
            for operation in operations {
                effects = effects.saturating_add(1);
                if publish_root && crate::hosted_control::source_public_root_version_marker(operation) {
                    continue;
                }
                if publish_root && let Some(markers) = crate::hosted_control::root_partition_frontier_rows(operation) {
                    effects = effects.saturating_add(markers.rows().len() - 1);
                    continue;
                }
                if let Some((relation, rows)) = operation.owned_documents()
                    && publish_root && !bounded_write && relation.is_root_data() && rows > 0
                {
                    root_rows = root_rows.saturating_add(rows);
                    effects = effects.saturating_add(rows - 1);
                    continue;
                }
                match operation {
                    Operation::Public(TxOp::OwnedDeadline { .. }) => {}
                    Operation::Public(TxOp::HostedControl(control)) if control.is_check() => { checks += 1; }
                    Operation::Public(TxOp::HostedControl(control)) if with_root => {
                        control_writes += 1;
                        existing_control_write |= control.expected().is_some();
                    }
                    Operation::Public(TxOp::OwnedCheck { relation, .. } | TxOp::OwnedCheckRange { relation, .. }
                        | TxOp::OwnedCheckCapacity { relation, .. })
                        if with_root && relation.is_root_data() => {}
                    Operation::Public(TxOp::OwnedReplaceDocs { relation, documents, valid_from: None, valid_to: None })
                        if replaces_pin && !proposal_hold && relation.is_root_data() && documents.rows().len() == 1
                            && replacement.is_none() => {
                        let id = crate::source::owned_document_id(&documents.rows()[0], &self.context.memory)?;
                        replacement = Some((relation, id));
                        root_rows += 1;
                    }
                    Operation::Public(TxOp::OwnedInsertDocs { relation, documents, valid_from: None, valid_to: None })
                        if (sibling_fork || (proposal_hold && !proposal_shorten)) && relation.is_root_data() && documents.rows().len() == 1
                            && replacement.is_none() => {
                        let id = crate::source::owned_document_id(&documents.rows()[0], &self.context.memory)?;
                        replacement = Some((relation, id));
                        root_rows += 1;
                    }
                    Operation::Public(TxOp::OwnedArrowDocs { relation, documents, valid_from: None, valid_to: None, create_only })
                        if relation.is_root_data() && documents.array().len() == 1 && replacement.is_none()
                            && if *create_only { sibling_fork || (proposal_hold && !proposal_shorten) }
                                else { replaces_pin && !proposal_hold } => {
                        replacement = Some((relation, documents.owned_id(0)?));
                        root_rows += 1;
                    }
                    Operation::Public(TxOp::OwnedDelete { relation, id, valid_from: None, valid_to: None })
                        if proposal_shorten && relation.is_root_data() && replacement.is_none() => {
                        replacement = Some((relation, id.clone()));
                        root_rows += 1;
                    }
                    Operation::Public(TxOp::OwnedDelete { relation, .. }) if publish_root && !bounded_write && relation.is_root_data() => {
                        root_rows = root_rows.saturating_add(1);
                    }
                    Operation::Public(TxOp::OwnedCheck { relation, id: rtdb_types::EntityId::String(id), valid_at, expected, .. })
                        if matches!(relation.name(), rtdb_types::OWNED_ROOT_PUBLICATION_RELATION
                            | rtdb_types::OWNED_PUBLIC_ROOT_VERSIONS_RELATION)
                            && id == "head" && checked_tip.is_none() => {
                        checked_tip = Some((*valid_at, *expected,
                            relation.name() == rtdb_types::OWNED_PUBLIC_ROOT_VERSIONS_RELATION));
                    }
                    Operation::Public(TxOp::OwnedForkWorld { record, previous, sibling, overlay_source, .. }) => {
                        let world = rtdb_fold::OwnedWorld::from_record(record)?;
                        use rtdb_fold::WorldClockMode;
                        held_publication = matches!(root, OwnedForkRoot::Controls | OwnedForkRoot::Writes)
                            && overlay_source.is_none() && world.is_held_root_fork();
                        let valid_mode = if proposal_publication || proposal_hold {
                            world.mode == WorldClockMode::Proposal
                        } else {
                            held_publication || world.mode == WorldClockMode::Retained
                        };
                        if world.dropped || world.basis.system_time >= self.tx_key().system_time
                            || deadline.is_none_or(|until| until > world.until)
                            || sibling.is_some() != sibling_fork
                            || (with_root && ((previous.is_some() != bounded_write)
                                || !valid_mode
                                || ((proposal_publication || bounded_write) && world.parent_publication != Some(world.basis.system_time))
                                || world.basis.tx_id >= self.tx_key().tx_id))
                        {
                            return Err(unavailable());
                        }
                        if let Some((source_id, source_pin)) = overlay_source {
                            if with_root || previous.is_some() || sibling.is_some()
                                || world.ancestors.iter().any(|ancestor|
                                    ancestor.basis.system_time >= self.tx_key().system_time
                                        || ancestor.basis.tx_id >= self.tx_key().tx_id)
                            {
                                return Err(unavailable());
                            }
                            let base = self.buffer.base_snapshot();
                            let context = self.context.query_context(base, self.tx_key().system_time, &self.options.default_tz, self.trace_parent)?;
                            let (source, registered, _charge) = rtdb_query::read_owned_world_with_revision(Arc::clone(&context), owner, *source_id)
                                .await?.ok_or_else(unavailable)?;
                            let admits_child = if !world.ancestors.is_empty() {
                                source.can_retain_overlay(&world)
                            } else {
                                source.can_retain_parent(&world)
                            };
                            if source.pin != *source_pin || !admits_child
                                || self.decision_time() >= source.until
                                || world.fork_lineage != source.retained_child_lineage(&world, registered)?
                            {
                                return Err(unavailable());
                            }
                            // The live writer can independently certify the actual local
                            // publication. A retained alias owns its original archive
                            // through the directory even after the writer's live history is gone.
                            if let Some(ancestor) = world.ancestor()
                                && ancestor.world == source.id.0
                            {
                                let (original, reading, _charge) = rtdb_query::read_held_world_publication(
                                    &context, owner, source.id, ancestor.publication,
                                ).await?;
                                if original != source || reading != ancestor.logical || ancestor.publication != ancestor.basis {
                                    return Err(unavailable());
                                }
                            }
                        } else if !world.ancestors.is_empty()
                            || (previous.is_none() && !world.fork_lineage.is_empty())
                        {
                            return Err(unavailable());
                        }
                        if let Some(previous) = previous {
                            let base = self.buffer.base_snapshot();
                            let context = self.context.query_context(base, self.tx_key().system_time, &self.options.default_tz, self.trace_parent)?;
                            let (prior, _charge) = rtdb_query::read_owned_world(context, owner, sibling.unwrap_or(world.id)).await?.ok_or_else(unavailable)?;
                            let fits = if sibling_fork {
                                deadline.is_some_and(|until| until.0 <= prior.until.0.saturating_sub(crate::SIBLING_PIN_MARGIN_MICROS))
                                    && prior.can_seed_sibling(&world)
                            } else if replaces_pin {
                                deadline.is_some_and(|until| until <= prior.until) && if proposal_shorten {
                                    prior.can_shorten_proposal(&world)
                                } else if proposal_hold {
                                    prior.can_hold_proposal(&world)
                                } else if renewal {
                                    prior.can_renew_to(&world)
                                } else {
                                    prior.can_advance_to(&world)
                                }
                            } else {
                                prior.can_move_to(&world)
                            };
                            if prior.pin != *previous || !fits {
                                return Err(unavailable());
                            }
                        } else {
                            if world.pin != world.id { return Err(unavailable()); }
                        }
                        if world.initial_clock() > world.inherited_clock() || (world.mode == rtdb_fold::WorldClockMode::Proposal && !proposal_hold)
                            || (with_root && !renewal && !sibling_fork && !held_publication
                                && world.parent_publication == Some(world.basis.system_time))
                        {
                            expected_tip = Some((world.basis, world.parent_publication));
                        }
                        forks += 1;
                    }
                    _ => return Err(unavailable()),
                }
            }
            let replacement_checked = replacement.is_some_and(|(relation, id)| operations.iter().any(|operation| matches!(
                operation,
                Operation::Public(TxOp::OwnedCheck { relation: checked, id: observed, expected, .. })
                    if *checked == *relation && *observed == id && expected.is_none() == (sibling_fork || (proposal_hold && !proposal_shorten))
            )));
            let tip_matches = match (expected_tip, checked_tip) {
                (None, None) => true,
                (Some((basis, Some(_))), None) if root == OwnedForkRoot::Controls => {
                    // An exact retained archive can be registered after its
                    // publication stopped being the tip. Certify the original
                    // marker at that position independently of today's head.
                    let base = self.buffer.base_snapshot();
                    let context = self.context.query_context(base, self.tx_key().system_time, &self.options.default_tz, self.trace_parent)?;
                    let context = context.with_owned_transaction_cut(basis, &context.cancellation)?;
                    rtdb_query::read_owned_root_publication(context, owner).await? == Some(basis)
                }
                (Some((basis, publication)), Some((valid_at, observed, public))) => {
                    valid_at == basis.system_time && observed.map(|point| point.history) == publication
                        && if public {
                            observed.is_some_and(|point| point.position.transaction == basis.tx_id)
                        } else {
                            observed.is_none_or(|point| point.position.transaction <= basis.tx_id)
                        }
                }
                _ => false,
            };
            if (bounded_write && (!replacement_checked || !existing_control_write || control_writes > (5 + usize::from(proposal_hold))))
                || forks != 1 || checks == 0 || !tip_matches || effects > 4096
                || (publish_root && root_rows == 0)
                || ((held_publication || root == OwnedForkRoot::Controls || proposal_publication) && control_writes == 0)
            {
                return Err(unavailable());
            }
        }
        if let Some(world) = proposal_overlay {
            if !self.footprint.holds_proposal(world) {
                return Err(unavailable());
            }
        }
        let mut held_create_readings = BTreeMap::new();
        for operation in operations {
            let Some(write) = crate::hosted_control::proposal_overlay_write(operation) else { continue; };
            let world = write.relation.world().ok_or_else(unavailable)?;
            let root = write.relation.root_relation().ok_or_else(unavailable)?;
            let record = self.footprint.world(world).ok_or_else(unavailable)?;
            let schema = record.schemas.relation(&root).ok_or_else(unavailable)?;
            let bounded = schema.requires_bounded_period();
            let custody_control = root.is_world_custody_control();
            let protected_create = write.create_only && (custody_control
                || root.admits_world_ciphertext_points(schema) || schema.has_world_assertion_log());
            let custody_all_time = custody_control && (write.from, write.to) == (Some(Timestamp::MIN), Some(Timestamp::MAX));
            let explicit = write.from.is_some() && write.to.is_some() && !custody_all_time;
            let held = matches!(record.mode, rtdb_fold::WorldClockMode::Held { .. });
            let publishes_overlay = publications.iter().any(|(published, _, _, advance, drop, settlement, _)| {
                *published == world && (advance.is_none() || held) && !*drop && settlement.is_none()
            });
            if !publishes_overlay
                || (!held && (bounded || (write.create_only && !protected_create)) && proposal_overlay != Some(world))
                || (proposal_overlay == Some(world) && bounded != explicit)
            {
                return Err(unavailable());
            }
            if write.create_only && (held || protected_create) {
                if held && ((!schema.has_acceptance_validity() && !custody_control) || explicit) {
                    return Err(unavailable());
                }
                let reading = if held {
                    Some(match held_create_readings.entry(world) {
                        std::collections::btree_map::Entry::Occupied(entry) => *entry.get(),
                        std::collections::btree_map::Entry::Vacant(entry) => *entry.insert(
                            self.owned_world_clock(owner, world).await?.unwrap_or(record.initial_clock()),
                        ),
                    })
                } else {
                    None
                };
                for row in write.documents.rows() {
                    use crate::hosted_control::OwnedDocumentRow;
                    let (id, _identity) = match row {
                        OwnedDocumentRow::Values(row) => (crate::source::owned_document_id(row, &self.context.memory)?, None),
                        OwnedDocumentRow::Arrow(documents, row) => {
                            let id = documents.owned_id_ref(row)?;
                            let reservation = self.context.memory.reserve(id.owned_payload_bytes().saturating_mul(4))?;
                            (id.into_owned(), Some(reservation))
                        }
                    };
                    if !operations.iter().any(|operation| matches!(operation,
                        Operation::Public(TxOp::OwnedCheck { relation, id: observed, valid_at, expected: None, .. })
                            if relation == write.relation && observed == &id && reading.is_none_or(|reading| *valid_at == reading)
                    )) {
                        return Err(unavailable());
                    }
                }
            }
        }
        if let Some(crate::hosted_control::HostedProposalLanding { world, pin, effect }) = proposal_land {
            use crate::hosted_control::ProposalLandingEffect;
            let record = self.footprint.world(world).ok_or_else(unavailable)?;
            let parent = record.parent_publication.ok_or_else(unavailable)?;
            if record.mode != rtdb_fold::WorldClockMode::Proposal || record.pin != pin
                || record.basis.system_time != parent || deadline.is_none()
                || operations.len().saturating_add(2) > 4096
                || operations.iter().filter(|op| matches!(op, Operation::Public(TxOp::OwnedCheckWorldScope { .. }))).count() != 1
                || (effect == ProposalLandingEffect::WithPoints && rtdb_query::read_owned_root_publication(
                    self.context.query_context(self.snapshot()?, self.decision_time(), &self.options.default_tz, self.trace_parent)?,
                    owner,
                ).await? != Some(record.basis))
            {
                return Err(unavailable());
            }
            for operation in operations {
                if let Operation::Public(TxOp::OwnedArrowDocs { relation, documents, create_only: true, .. }) = operation
                {
                    for row in 0..documents.row_count() {
                        let id = documents.owned_id(row)?;
                        self.require_world_create_absence(owner, relation, relation, &id).await?;
                    }
                    continue;
                }
                let (relation, documents) = match operation {
                    Operation::Public(TxOp::OwnedInsertDocs { relation, documents, .. }) =>
                        (relation, documents),
                    _ => continue,
                };
                for document in documents.rows() {
                    let id = crate::source::owned_document_id(document, &self.context.memory)?;
                    self.require_world_create_absence(owner, relation, relation, &id).await?;
                }
            }
        } else if let Some(world) = retained_release {
            let original_pin = operations.iter().find_map(|op| match op {
                Operation::Public(TxOp::OwnedPublishWorld { delete_root, .. }) => *delete_root,
                _ => None,
            });
            let represented = operations.len().saturating_add(2);
            if represented > 4096 || deadline.is_none()
                || !self.footprint.releases_retained(world, original_pin)
                || operations.iter().filter(|op| matches!(op, Operation::Public(TxOp::OwnedCheckWorldScope { .. }))).count() != 1
            {
                return Err(unavailable());
            }
        } else if !publications.is_empty() {
            // One immutable attempt per world and one Root attempt and head when writing Root.
            let mut effects = publications.len() + 2 * usize::from(root_publication.is_some());
            let mut root_rows = 0usize;
            let mut scoped_checks = 0;
            let mut hosted = false;
            let mut counts: BTreeMap<Iid, (usize, usize)> = publications.iter()
                .map(|(world, ..)| (*world, (0, 0))).collect();
            if !crate::hosted_control::root_partition_frontiers_match(operations) {
                return Err(unavailable());
            }
            let family_fence = operations.iter().any(|operation| matches!(operation,
                Operation::Public(TxOp::HostedControl(control)) if control.is_assertion_family_marker()));
            for (index, operation) in operations.iter().enumerate() {
                let size = match operation {
                    _ if root_publication.is_some() && crate::hosted_control::source_public_root_version_marker(operation) => 1,
                    _ if root_publication.is_some() && crate::hosted_control::root_partition_frontier_rows(operation).is_some() => {
                        crate::hosted_control::root_partition_frontier_rows(operation).expect("matched frontier write").rows().len()
                    }
                    _ if root_publication.is_some() && operation.owned_documents().is_some_and(|(relation, rows)| relation.is_root_data() && rows != 0) => {
                        let (_, count) = operation.owned_documents().expect("matched document write");
                        root_rows += count;
                        count
                    }
                    Operation::Public(TxOp::OwnedDelete { relation, .. })
                        if root_publication.is_some() && relation.is_root_data() => {
                        root_rows += 1;
                        1
                    }
                    Operation::Public(TxOp::OwnedErase { relation, .. })
                        if family_fence && root_publication.is_some() && relation.is_root_data() => {
                        root_rows += 1;
                        1
                    }
                    _ if operation.owned_documents().is_some_and(|(_, rows)| rows != 0) => {
                        let (relation, count) = operation.owned_documents().expect("matched document write");
                        let world = relation.world().ok_or_else(unavailable)?;
                        counts.entry(world).or_default().0 += count;
                        count
                    }
                    Operation::Public(TxOp::OwnedCheck { relation, .. } | TxOp::OwnedCheckRange { relation, .. })
                        if relation.world().is_none() && !relation.is_world_catalog() => 1,
                    Operation::Public(TxOp::OwnedCheckCapacity { relation, .. })
                        if !relation.is_world_catalog()
                            && relation.world().is_none_or(|world| Some(world) == proposal_overlay) => 1,
                    Operation::Public(TxOp::OwnedCheck { relation, .. }) => {
                        if !index.checked_sub(1).is_some_and(|previous|
                            matches!(&operations[previous], Operation::Public(TxOp::OwnedCheckWorldPurge { relation: guarded, .. }) if guarded == relation))
                        {
                            return Err(unavailable());
                        }
                        1
                    }
                    Operation::Public(TxOp::OwnedCheckWorldPurge { relation, .. }) => {
                        let world = relation.world().ok_or_else(unavailable)?;
                        counts.entry(world).or_default().1 += 1;
                        1
                    }
                    Operation::Public(TxOp::HostedControl(control)) if control.is_check() || control.is_assertion_family_marker() || proposal_overlay.is_some() => {
                        hosted = true;
                        1
                    }
                    Operation::Public(TxOp::OwnedCheckWorldScope { clock, .. }) => {
                        scoped_checks += usize::from(clock.is_none());
                        1
                    }
                    Operation::Public(TxOp::OwnedDeadline { .. }
                        | TxOp::OwnedPublishWorld { .. } | TxOp::OwnedPublishRoot { .. }) => 1,
                    _ => return Err(unavailable()),
                };
                effects = effects.saturating_add(size);
                if effects > 4096 { return Err(unavailable()); }
            }
            if deadline.is_none() || scoped_checks != 1 || !hosted
                || self.footprint.world_count() != publications.len() + observing_worlds.len()
            {
                return Err(unavailable());
            }
            let fingerprint = publications[0].2;
            let mut attempts = BTreeSet::new();
            if let Some((attempt, root_fingerprint)) = root_publication {
                if root_rows == 0 || root_fingerprint != fingerprint {
                    return Err(unavailable());
                }
                attempts.insert(attempt);
            }
            for (world, attempt, own_fingerprint, advance_to, drop_world, settlement_pin, _) in publications {
                let (rows, witnesses) = counts.remove(&world).ok_or_else(unavailable)?;
                let proposal_drop = drop_world && self.footprint.drops_proposal(world);
                if (witnesses == 0 && (proposal_drop || (proposal_overlay.is_some() && settlement_pin.is_none())))
                    || witnesses > 128 || !attempts.insert(attempt) || own_fingerprint != fingerprint
                    || (rows == 0 && advance_to.is_none() && !drop_world && settlement_pin.is_none())
                    || (rows != 0 && (drop_world || settlement_pin.is_some()))
                    || drop_world && advance_to.is_some()
                {
                    return Err(unavailable());
                }
                if let Some(at) = advance_to.filter(|_| rows != 0) {
                    let record = self.footprint.world(world).ok_or_else(unavailable)?;
                    if !matches!(record.mode, rtdb_fold::WorldClockMode::Held { .. })
                        || !record.admits_clock_publication(at, self.decision_time())
                    {
                        return Err(unavailable());
                    }
                    self.footprint.overlay_at(world, at);
                }
            }
            if counts.iter().any(|(world, (rows, witnesses))| {
                !observing_worlds.contains(world) || *rows != 0 || !(1..=128).contains(witnesses)
            }) {
                return Err(unavailable());
            }
        }
        let archive_replay = replay.is_some();
        self.check_hosted_controls(operations, source_scope, replay).await?;
        self.check_relation_adoption(operations, source_scope, owner, has_clock_slot).await?;
        let signed_root_count = has_clock_slot && proposal_land.is_some_and(|landing| {
            landing.effect != crate::hosted_control::ProposalLandingEffect::Close
        });
        self.check_capacity_source(operations, proposal_overlay, signed_root_count).await?;
        let publishes_catalog = operations.iter().any(|operation| matches!(operation,
            Operation::Public(TxOp::HostedControl(control)) if control.replaces_root_catalog()
        ));
        for operation in operations {
            if let Operation::Public(TxOp::OwnedRequireSpatialPath { relation, .. }) = operation
                && (!relation.is_root_data() || !publishes_catalog || source_scope.is_none()
                    || source_scope != self.context.owned_witness_scope)
            {
                return Err(unavailable());
            }
        }
        for operation in operations {
            if let Operation::Public(TxOp::OwnedCheckWorldScope { scope, clock }) = operation {
                if self.footprint.reaches_no_world() || deadline.is_none()
                    || Some(*scope) != source_scope || Some(*scope) != self.context.owned_witness_scope
                {
                    return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/world-witness-unavailable",
                        "Owned world point witness is no longer admissible"));
                }
                if let Some(clock) = clock {
                    let world = self.footprint.world(clock.world).ok_or_else(unavailable)?;
                    if world.pin != clock.pin { return Err(unavailable()); }
                    use rtdb_fold::WorldClockMode;
                    let reading = match world.mode {
                        WorldClockMode::Retained => world.initial_clock(),
                        WorldClockMode::Held { .. } => self.owned_world_clock(owner, world.id).await?.unwrap_or(world.initial_clock()),
                        WorldClockMode::Proposal => self.decision_time(),
                    };
                    if !clock.admits(world, reading) {
                        return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/world-clock-expired",
                            "The owned world reached its exclusive clock bound"));
                    }
                }
                continue;
            }
            if let Operation::Public(TxOp::OwnedCheckWorldPurge { relation, pin, frontier, local_frontier }) = operation {
                let root = relation.root_relation().ok_or_else(unavailable)?;
                let base = self.buffer.base_snapshot();
                if !self.footprint.witnesses_purge(relation.world(), *pin, local_frontier.is_some())
                    || *frontier < 0
                    || base.contains_table(&rtdb_types::OwnedRelation::obsolete_purge_table(owner))
                    || base.relation_event_frontier(&root.purge_table(owner))? != *frontier
                {
                    return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/world-witness-unavailable",
                        "The world point's retained parent or root erasure frontier changed before ordering"));
                }
                if let Some(expected) = local_frontier
                    && base.relation_event_frontier(&relation.table(owner))? != *expected
                {
                    return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/world-witness-unavailable",
                        "The world overlay changed before ordering"));
                }
                continue;
            }
            if let Operation::Public(TxOp::OwnedCheckRange { relation, basis, scope, frontier, until, region, revealed }) = operation {
                let base = self.buffer.base_snapshot();
                let unavailable = || Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/range-witness-unavailable",
                    "Owned range witness is no longer admissible");
                if Some(*scope) != source_scope || Some(*scope) != self.context.owned_witness_scope
                    || self.decision_time() >= *until || *frontier < 0 || basis.tx_id.0 < 0
                    || relation.world().is_some() || relation.is_world_catalog()
                    || base.tx_basis().is_none_or(|head| basis.tx_id > head.tx_id || basis.system_time > head.system_time
                        || (basis.tx_id == head.tx_id && basis.system_time != head.system_time))
                {
                    return Err(unavailable());
                }
                // A range a decision depends on over its clock interval is
                // undetermined when acceptance falls outside that interval;
                // its witness `until` already carries the earliest valid-time
                // boundary among the matched rows and the covered absence.
                if let Some(clock) = revealed.as_ref().and_then(|revealed| revealed.clock)
                    && !clock.contains(self.decision_time())
                {
                    return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/undetermined-range",
                        "Acceptance falls outside the range observation's clock interval"));
                }
                let head = base.relation_event_frontier(&relation.table(owner))?;
                if head != *frontier {
                    let exact = async {
                        let context = self.context.query_context(
                            base.clone(), self.tx_key().system_time, &self.options.default_tz, self.trace_parent,
                        )?;
                        let exact = match region.as_deref() {
                            None => false,
                            Some(rtdb_fold::OwnedRangeEvidence::FixedPath(evidence)) =>
                                rtdb_query::verify_owned_fixed_range(&context, &base, owner, relation, *basis, *frontier, head, evidence).await?,
                            Some(rtdb_fold::OwnedRangeEvidence::Entity { anchor, region }) =>
                                rtdb_query::verify_owned_entity_region(&context, &base, owner, relation, *basis, *frontier, head, *anchor, region).await?,
                        };
                        // A change that leaves everything the reader revealed
                        // unchanged does not abort it, so a hidden write is
                        // never disclosed by the abort.
                        match revealed {
                            Some(revealed) if !exact =>
                                rtdb_query::verify_owned_revealed_range(&context, &base, owner, relation, *basis, *frontier, head, revealed).await,
                            _ => Ok(exact),
                        }
                    }.await;
                    require_unchanged_range(exact)?;
                }
                continue;
            }
            let Operation::Public(TxOp::OwnedCheck { relation, id, valid_at, expected, revealed }) = operation else { continue; };
            require_root_carrier_id(relation, id.into())?;
            let observed = if self.buffer.base_snapshot().contains_table(&relation.lifetime_table(owner)) {
                let accepted = self.decision_time();
                if *valid_at > accepted {
                    return Err(lifetime_uncovered());
                }
                // Expiration does not publish a new row revision. Certify
                // visibility again at acceptance, not at the old valid instant.
                accepted
            } else {
                *valid_at
            };
            let upper = observed.0.checked_add(1).map(Timestamp)
                .ok_or_else(|| Anomaly::incorrect("rtdb.owned/invalid-read-instant", "The observation's valid instant has no following microsecond"))?;
            let context = self.context.query_context(self.snapshot()?, self.tx_key().system_time, &self.options.default_tz, self.trace_parent)?;
            let actual = rtdb_query::read_owned_point_version(Arc::clone(&context), owner, relation, id, Interval::new(observed, upper)?).await?;
            let coordinate = |version: rtdb_types::OwnedPointVersion| {
                (version.position.transaction.0, version.position.ordinal, version.history.0)
            };
            let same_version = crate::system_time::owned_point_matches(actual.map(coordinate), expected.map(coordinate));
            let Some(revealed) = revealed else {
                if !same_version {
                    return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/stale-point", "The owned point observation changed before ordering"));
                }
                continue;
            };
            let stale = || Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/stale-point", "The owned point observation changed before ordering");
            let undetermined = || Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/undetermined-point",
                "The owned point changes inside the observation's clock interval");
            // The decision's clock interval, or else the read's valid instant
            // through acceptance. A read whose projection changes inside it
            // is undetermined.
            let accepted = self.decision_time();
            let interval = match revealed.clock {
                Some(clock) if accepted >= clock.upper() => return Err(undetermined()),
                Some(clock) => Interval::new(observed.min(clock.lower()), clock.upper().max(upper))?,
                None => Interval::new(observed, accepted.max(observed).0.checked_add(1).map(Timestamp)
                    .ok_or_else(|| Anomaly::incorrect("rtdb.owned/invalid-read-instant", "The observation's clock interval has no following microsecond"))?)?,
            };
            if same_version && interval == Interval::new(observed, upper)? {
                continue;
            }
            let current = rtdb_query::owned_revealed_timeline(context, owner, relation, id, interval, &revealed.hidden).await?
                .and_then(|timeline| rtdb_query::owned_revealed_constant(&timeline, interval));
            // An unchanged winner is what the reader saw; it only has to hold
            // throughout the interval.
            if same_version {
                if current.is_some_and(|current| current.is_some() == expected.is_some()) { continue; }
                return Err(undetermined());
            }
            // What the reader saw: absence, or its winner's projection at the
            // winner's own system time.
            let original = match expected {
                None => Some(None),
                Some(version) => {
                    let at = self.context.query_context(
                        self.buffer.base_snapshot(), self.tx_key().system_time, &self.options.default_tz, self.trace_parent,
                    )?;
                    let at = at.with_owned_system_cut(version.history, &at.cancellation).map_err(|_| stale())?;
                    rtdb_query::owned_revealed_timeline(at, owner, relation, id, interval, &revealed.hidden).await?
                        .and_then(|timeline| rtdb_query::owned_revealed_constant(&timeline, interval))
                        .filter(|projection| projection.is_some())
                },
            };
            match (original, current) {
                (Some(original), Some(current)) if original == current => {},
                (Some(_), Some(_)) => return Err(stale()),
                _ => return Err(undetermined()),
            }
        }
        self.check_shared_column_retirement(owner, operations, archive_replay).await?;
        self.check_shared_search_erasure(owner, operations, archive_replay).await?;
        self.claim_assertion_family_fences(owner, operations, archive_replay).await
    }

    async fn read_owned_revision(&self, owner: &str, relation: &rtdb_types::OwnedRelation, id: &rtdb_types::EntityId, valid: Interval) -> Result<Option<Timestamp>> {
        let context = self.context.query_context(self.snapshot()?, self.tx_key().system_time, &self.options.default_tz, self.trace_parent)?;
        rtdb_query::read_owned_point_revision(context, owner, relation, id, valid).await
    }

    async fn require_world_create_absence(
        &self, owner: &str, root: &rtdb_types::OwnedRelation, relation: &rtdb_types::OwnedRelation, id: &rtdb_types::EntityId,
    ) -> Result<()> {
        let context = self.context.query_context(
            self.snapshot()?, self.tx_key().system_time, &self.options.default_tz, self.trace_parent,
        )?;
        if rtdb_query::owned_purge_floor(context, owner, root, id).await?.is_some()
            || self.read_owned_revision(owner, relation, id, Interval::ALL).await?.is_some()
        {
            return Err(insert_exists());
        }
        Ok(())
    }

    async fn owned_world_clock(&self, owner: &str, world: Iid) -> Result<Option<Timestamp>> {
        let context = self.context.query_context(
            self.buffer.base_snapshot(), self.tx_key().system_time, &self.options.default_tz, self.trace_parent,
        )?;
        rtdb_query::read_owned_world_clock(context, owner, world).await
    }

    async fn held_overlay_reading(
        &self, owner: &str, world: &rtdb_fold::OwnedWorld,
    ) -> Result<Timestamp> {
        if let Some(reading) = self.footprint.overlay_reading(world.id) {
            return Ok(reading);
        }
        self.owned_world_clock(owner, world.id).await?.unwrap_or(world.initial_clock()).next()
    }

    async fn publish_owned_world(
        &mut self, world: Iid, parent_pin: Iid, attempt: &str, fingerprint: [u8; 32], expected: Option<Timestamp>,
        advance_to: Option<Timestamp>, drop_world: bool, settlement_pin: Option<Iid>,
    ) -> Result<()> {
        use rtdb_types::OwnedRelation;
        use rtdb_fold::{OwnedWorld, WorldClockMode};
        let owner = self.options.user.as_deref().filter(|owner| !owner.is_empty()).ok_or_else(no_owned_principal)?;
        let record = self.footprint.world(world).ok_or_else(OwnedWorld::unavailable)?;
        if record.pin != parent_pin || (!record.mode.is_writable() && !drop_world) {
            return Err(OwnedWorld::unavailable());
        }
        let initial_clock = record.initial_clock();
        let previous = self.owned_world_clock(owner, world).await?;
        if previous != expected || previous.is_some_and(|at| !record.mode.is_writable() || at <= initial_clock) {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.world/stale-clock", "The hosted world application clock changed"));
        }
        if let Some(pin) = settlement_pin {
            if record.mode != WorldClockMode::Proposal || record.pin != pin || drop_world || advance_to.is_some() {
                return Err(OwnedWorld::unavailable());
            }
            return self.reserve_owned_attempt(attempt, fingerprint).await;
        }
        let head = previous.unwrap_or(initial_clock);
        let next = if drop_world {
            None
        } else {
            Some(match (record.mode, advance_to) {
                (WorldClockMode::Held { .. }, Some(to)) => to,
                (WorldClockMode::Held { .. }, None) => head.next()?,
                (WorldClockMode::Proposal, None) => self.terms_time,
                _ => return Err(OwnedWorld::unavailable()),
            })
        };
        if next.is_some_and(|next| next <= head || !record.admits_clock_publication(next, self.decision_time())) {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.world/clock-bound",
                "A world publication requires a strictly increasing finite reading"));
        }

        self.reserve_owned_attempt(attempt, fingerprint).await?;
        if let Some(next) = next {
            return self.buffer.put(OwnedRelation::world_clock_table(owner), StructFields::from([
                ("_id".into(), Value::Uuid(world.0)), ("clock".into(), Value::I64(next.0)),
            ]), Interval::ALL);
        }
        let mut terminal = self.footprint.world(world).ok_or_else(OwnedWorld::unavailable)?.record();
        terminal.insert("dropped".into(), Value::Bool(true));
        let documents = crate::Documents::new(vec![terminal], &self.context.memory)?;
        self.write_owned(&OwnedRelation::world_catalog(), &documents, None, None, false).await
    }

    async fn publish_owned_root_head(&mut self) -> Result<()> {
        let relation = rtdb_types::OwnedRelation::new(rtdb_types::OWNED_ROOT_PUBLICATION_RELATION)?;
        let documents = crate::Documents::new(vec![StructFields::from([
            ("_id".into(), Value::Utf8("head".into())),
        ])], &self.context.memory)?;
        self.write_owned(&relation, &documents, Some(Timestamp::MIN), Some(Timestamp::MAX), false).await
    }

    async fn reserve_owned_attempt(&mut self, attempt: &str, fingerprint: [u8; 32]) -> Result<()> {
        use rtdb_types::{EntityId, OWNED_ATTEMPT_RELATION, OwnedRelation};
        use rtdb_fold::OwnedWorld;
        let owner = self.options.user.as_deref().filter(|owner| !owner.is_empty()).ok_or_else(no_owned_principal)?;
        if attempt.len() != 22 || !attempt.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)) {
            return Err(OwnedWorld::unavailable());
        }
        let relation = OwnedRelation::new(OWNED_ATTEMPT_RELATION)?;
        let id = EntityId::String(attempt.to_owned());
        let observed = self.read_owned_revision(owner, &relation, &id, Interval::ALL).await?;
        let marker = stage_marker(attempt, fingerprint, self.tx_key().system_time.0, observed.map(|time| time.0))
            .ok_or_else(|| Anomaly::new(AnomalyCategory::Conflict, "rtdb.world/context-used", "The attempt context has already published"))?;
        if self.tx_key().system_time.0 != marker.revision {
            return Err(Anomaly::fault("rtdb.owned/marker-revision", "Attempt marker requires the assigned transaction revision"));
        }
        let docs = crate::Documents::new(
            vec![attempt_marker_document(marker.context, marker.fingerprint)], &self.context.memory,
        )?;
        self.write_owned(&relation, &docs, Some(Timestamp::MIN), Some(Timestamp::MAX), true).await
    }

    async fn sweep_owned_expiry(
        &mut self, relation: &rtdb_types::OwnedRelation, id: &rtdb_types::EntityId,
        created: Timestamp, nominated_expiry: Timestamp,
    ) -> Result<()> {
        use rtdb_fold::{OwnedChangeKind, OwnedLifetimeFloor};
        let owner = self.options.user.as_deref().filter(|owner| !owner.is_empty()).ok_or_else(no_owned_principal)?;
        let ordered = self.decision_time();
        if !relation.is_root_data() { return Err(lifetime_uncovered()); }
        let lifetime = self.read_owned_schema(owner, relation).await?
            .and_then(|(schema, _)| schema.lifetime_micros()).ok_or_else(lifetime_uncovered)?;
        let expires = Timestamp(created.0.checked_add(lifetime).ok_or_else(overflow)?);
        let cutoff = OwnedLifetimeFloor::expiry_replay_cutoff(ordered);
        if expires != nominated_expiry || expires > cutoff { return Err(lifetime_uncovered()); }
        let snapshot = self.snapshot()?;
        if snapshot.contains_table(&relation.fixed_range_table(owner)) {
            return Err(purge_path_uncovered());
        }
        let context = self.context.query_context(snapshot, ordered, &self.options.default_tz, self.trace_parent)?;
        let mut floor = rtdb_query::read_owned_lifetime_floor(Arc::clone(&context), owner, relation).await?;
        floor.check(lifetime, ordered)?;
        if rtdb_query::owned_purge_floor(Arc::clone(&context), owner, relation, id).await?.is_some() {
            return Ok(());
        }
        if self.observed_owned_lifetime(context, owner, relation, id, lifetime).await?
            != Some((created, expires))
        {
            return Err(lifetime_uncovered());
        }
        floor.expired_created_through = OwnedLifetimeFloor::at(lifetime, ordered)?.expired_created_through;
        floor.swept_present_through = floor.swept_present_through.max(cutoff);
        let original = rtdb_fold::expired_lifetime_interval(created, expires)?;
        self.erase_owned(relation, id, OwnedChangeKind::Expired(original)).await?;
        self.put_owned_lifetime_floor(owner, relation, floor)?;
        Ok(())
    }

    async fn observed_owned_lifetime(
        &self,
        context: Arc<rtdb_query::QueryContext>,
        owner: &str,
        relation: &rtdb_types::OwnedRelation,
        id: &rtdb_types::EntityId,
        duration: i64,
    ) -> Result<Option<(Timestamp, Timestamp)>> {
        let columns = ["_id", "_system_from", "_valid_from", "_valid_to"];
        let Some(mut point) = rtdb_query::open_owned_point(
            context, owner, relation, id, Some(Interval::ALL), Some(&columns),
        ).await? else { return Ok(None); };
        let mut observed = None;
        while let Some(batch) = point.next_batch().await? {
            for row in 0..batch.batch().num_rows() {
                if observed.is_some() { return Err(lifetime_uncovered()); }
                let revision = rtdb_query::owned_row_revision(batch.batch(), row, id, &self.context.memory)?;
                observed = Some(rtdb_query::owned_row_lifetime(batch.batch(), row, revision, duration)?);
            }
        }
        Ok(observed)
    }

    async fn replay_owned_residue(
        &mut self, relation: &rtdb_types::OwnedRelation, id: &EntityId,
        origin: rtdb_types::EventOrigin, valid: Interval,
    ) -> Result<()> {
        require_root_carrier_id(relation, id.into())?;
        let replay = self.hosted_replay.as_ref()
            .filter(|_| relation.is_root_data())
            .ok_or_else(replay_period_unavailable)?;
        let original_time = replay.source_time();
        let owner = self.options.user.as_deref().filter(|owner| !owner.is_empty()).ok_or_else(no_owned_principal)?;
        let (schema, _) = self.read_owned_schema(owner, relation).await?.ok_or_else(replay_period_unavailable)?;
        schema.require_replayed_period(valid, original_time, EventOp::Put)?;
        let snapshot = self.snapshot()?;
        if snapshot.contains_table(&relation.unique_table(owner))
            || snapshot.contains_table(&relation.capacity_table(owner))
            || self.has_staged_capacity(relation)
        {
            return Err(purge_path_uncovered());
        }
        let fixed_before = self.fixed_range_before(owner, relation, id, valid).await;
        let iid = self.buffer.iids(&relation.table(owner)).of(id);
        let position = self.buffer.append_to(&relation.table(owner), StoredEvent {
            position: None,
            origin: Some(origin),
            commit_position: 0,
            entity_key: Some(id.handle_bytes().into()),
            iid,
            system_from: self.tx_key().system_time,
            valid_time: valid,
            operation: StoredOperation::Redacted,
            recency: None,
        })?;
        let fixed = self.fixed_range_pair(id, fixed_before, |_| Ok(None));
        self.record_owned_change(relation, id.clone(), rtdb_fold::OwnedChangeKind::Redacted, valid, position, fixed)
    }

    async fn erase_owned(
        &mut self, relation: &rtdb_types::OwnedRelation, id: &rtdb_types::EntityId,
        kind: rtdb_fold::OwnedChangeKind,
    ) -> Result<()> {
        use rtdb_types::OwnedRelation;
        if relation.name() == rtdb_types::OWNED_ATTEMPT_RELATION {
            return Err(Anomaly::incorrect("rtdb.owned/immutable-attempt", "Attempt reservations are immutable"));
        }
        let options = self.options;
        let owner = options.user.as_deref().filter(|owner| !owner.is_empty()).ok_or_else(no_owned_principal)?;
        if relation.world().is_some() || relation.is_world_catalog() {
            return Err(rtdb_fold::OwnedWorld::unavailable());
        }
        require_root_carrier_id(relation, id.into())?;
        let replay_lifetime = if self.hosted_replay.is_some() {
            let (schema, _) = self.read_owned_schema(owner, relation).await?.ok_or_else(replay_period_unavailable)?;
            schema.lifetime_micros().map(|duration| {
                let replay = self.hosted_replay.as_mut().ok_or_else(lifetime_uncovered)?;
                let floor = replay.lifetime(relation).ok_or_else(lifetime_uncovered)?;
                floor.check(duration, replay.source_time())?;
                let original = replay.take_expiry(relation, id)?;
                Ok::<_, Anomaly>((duration, original))
            }).transpose()?
        } else { None };
        let snapshot = self.snapshot()?;
        if snapshot.contains_table(&OwnedRelation::obsolete_purge_table(owner)) {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.owned/purge-history-reset", "Owner-wide purge history requires a reset before native erasure"));
        }
        if snapshot.contains_table(&relation.unique_table(owner))
            || snapshot.contains_table(&relation.capacity_table(owner)) || self.has_staged_capacity(relation)
        {
            return Err(purge_path_uncovered());
        }
        let table = relation.table(owner);
        let ordered = self.tx_key();
        let context = self.context.query_context(snapshot.clone(), ordered.system_time, &self.options.default_tz, self.trace_parent)?;
        if let Some((predecessor, _)) = rtdb_query::read_owned_adoption(Arc::clone(&context), owner, relation).await? {
            if self.hosted_replay.is_some() {
                return Err(relation_adoption::uncovered("Original archive erasure needs the adopted relation and its predecessor"));
            }
            if snapshot.trie_catalog().retired_as_of(&predecessor.table(owner)).is_some() {
                // A held reader can still own the old files after catalog retirement.
                let markers = predecessor.purge_table(owner);
                if !self.buffer.has_pending_table(&markers) {
                    self.buffer.put(markers, StructFields::from([
                        ("_id".into(), Value::I64(ordered.tx_id.0)),
                    ]), Interval::ALL)?;
                }
            } else {
                Box::pin(self.erase_owned(&predecessor, id, kind)).await?;
            }
        }
        let kind = if let Some((duration, original)) = replay_lifetime {
            if self.observed_owned_lifetime(Arc::clone(&context), owner, relation, id, duration)
                .await?.is_some_and(|(created, expires)| created != original.lower() || expires != original.upper())
            {
                return Err(lifetime_uncovered());
            }
            rtdb_fold::OwnedChangeKind::Expired(original)
        } else { kind };
        // The admitted erasure names every selector and writes the held
        // search revocation marker and the relation's purge frontier.
        let archived_rank_erase = self.hosted_replay.is_some()
            && crate::hosted_control::replay_rank::rank_base(relation.name()).is_some();
        let admitted = self.erasures.admits(archived_rank_erase, relation, id)?;
        if !admitted {
            let search = OwnedRelation::search_catalog(owner);
            if let Some(mut rows) = rtdb_query::open_owned_path_catalog(Arc::clone(&context), &search, None).await? {
                while let Some(batch) = rows.next_batch().await? {
                    let batch = batch.batch();
                    for row in 0..batch.num_rows() {
                        let read = |name| {
                            let (slot, field) = batch.schema_ref().column_with_name(name).ok_or_else(purge_path_uncovered)?;
                            let array = batch.column(slot).as_ref();
                            let bound = rtdb_columnar::estimate_read_value_bytes(field, array, row)?;
                            let _charge = self.context.memory.reserve(bound.saturating_add(4096))?;
                            rtdb_columnar::read_value(field, array, row)
                        };
                        let (Value::Utf8(schema), Value::Utf8(name)) = (read("schema_name")?, read("table_name")?) else {
                            return Err(purge_path_uncovered());
                        };
                        if table.schema == schema && table.table == name { return Err(purge_path_uncovered()); }
                    }
                }
            }
        }
        let bucket = rtdb_query::read_owned_purge_bucket(Arc::clone(&context), owner, relation, id).await?;
        // The full handle, including its type, is the erasure target even
        // when the locality prefix is shared or the key has no live winner.
        let first_erase = !self.owned_changes.get(relation.name()).is_some_and(|group| group.erased);
        let fixed_before = self.fixed_range_before(owner, relation, id, Interval::ALL).await;
        let iid = self.buffer.iids(&table).of(id);
        let position = self.buffer.append_to(&table, StoredEvent { position: None,
            origin: None,
            commit_position: 0,
            entity_key: Some(id.handle_bytes().into()), iid,
            system_from: self.tx_key().system_time, valid_time: Interval::ALL,
            operation: StoredOperation::Erase, recency: None,
        })?;
        self.retire_unit_metadata(&table, iid, Some(&id.handle_bytes())).await?;
        let fixed = self.fixed_range_pair(id, fixed_before, |_| Ok(None));
        self.record_owned_change(relation, id.clone(), kind, Interval::ALL, position, fixed)?;
        let floors = relation.purge_floor_table(owner);
        let update = bucket.advance(id, ordered)?;
        let update_iid = self.buffer.iids(&floors).of(update.id());
        if !update.arrow_document(&self.context.memory).ok().flatten().is_some_and(|document| {
            self.try_stage_control_put(&floors, update_iid, Interval::ALL, document)
        }) {
            self.buffer.put(floors.clone(), update.document(), Interval::ALL)?;
        } else {
            drop(update);
        }
        if first_erase {
            let markers = relation.purge_table(owner);
            let through = self.snapshot()?.relation_event_frontier(&markers)?
                .checked_add(1).ok_or_else(overflow)?;
            self.buffer.put(markers, StructFields::from([
                ("_id".into(), Value::I64(ordered.tx_id.0)),
            ]), Interval::ALL)?;
            self.buffer.put(floors, rtdb_query::purge_coverage_document(through), Interval::ALL)?;
        }
        Ok(())
    }

    fn try_stage_control_put(
        &mut self, table: &TableRef, iid: Iid, valid_time: Interval, document: ArrayRef,
    ) -> bool {
        let header = EventHeader {
            position: None, commit_position: 0, iid, system_from: self.tx_key().system_time, valid_time, op: EventOp::Put,
        };
        rtdb_format::data::funded_put_batch(document, &[header], &self.context.memory)
            .and_then(|batch| self.buffer.append_assembled_put_batch(table, batch, &StructFields::new()))
            .is_ok()
    }

    fn reserve_bounded_period_write(
        &mut self, relation: &rtdb_types::OwnedRelation, id: rtdb_types::EntityId,
    ) -> Result<()> {
        if relation.is_root_data() && self.buffer.retains_owned_positions() {
            return Ok(());
        }
        let bytes = id.as_value().retained_bytes()?.checked_mul(2)
            .and_then(|bytes| bytes.checked_add(1024)).ok_or_else(overflow)?;
        let key = (relation.clone(), id);
        self.footprint.claim_bounded_period(key, || Ok(self.context.memory.reserve(bytes)?))
    }

    async fn delete_owned(&mut self, relation: &rtdb_types::OwnedRelation, id: &rtdb_types::EntityId, from: Option<Timestamp>, to: Option<Timestamp>) -> Result<()> {
        if relation.name() == rtdb_types::OWNED_ATTEMPT_RELATION {
            return Err(Anomaly::incorrect("rtdb.owned/immutable-attempt", "Attempt reservations are immutable"));
        }
        let options = self.options;
        let owner = options.user.as_deref().filter(|owner| !owner.is_empty()).ok_or_else(no_owned_principal)?;
        if relation.world().is_some() || relation.is_world_catalog() { return Err(rtdb_fold::OwnedWorld::unavailable()); }
        require_root_carrier_id(relation, id.into())?;
        let selected_valid = if let Some(source) = self.hosted_replay.as_ref().map(|replay| replay.source_time()) {
            let (schema, _retained) = self.read_owned_schema(owner, relation).await?.ok_or_else(replay_period_unavailable)?;
            let valid = replay_period(from, to)?;
            schema.require_replayed_period(valid, source, EventOp::Delete)?;
            if schema.requires_bounded_period() {
                self.reserve_bounded_period_write(relation, id.clone())?;
            }
            valid
        } else {
            if let Some((schema, _retained)) = self.read_owned_schema(owner, relation).await? {
                schema.require_root_write_period(from, to)?;
                if schema.requires_bounded_period() {
                    self.reserve_bounded_period_write(relation, id.clone())?;
                }
            }
            interval(from.unwrap_or(self.terms_time), to.unwrap_or(Timestamp::MAX))?
        };
        let valid = selected_valid;
        self.read_owned_revision(owner, relation, id, Interval::ALL).await?;
        self.track_unique_mutation(owner, relation, id, valid).await?;
        self.track_capacity_mutation(owner, relation, id, valid).await?;
        let fixed_before = self.fixed_range_before(owner, relation, id, valid).await;
        let system_from = self.tx_key().system_time;
        let iid = self.buffer.iids(&relation.table(owner)).of(id);
        let position = self.buffer.append_to(&relation.table(owner), StoredEvent { position: None, origin: None, commit_position: 0, entity_key: Some(id.handle_bytes().into()),
            iid, system_from, valid_time: valid, operation: StoredOperation::Delete, recency: None,
        })?;
        let fixed = self.fixed_range_pair(id, fixed_before, |_| Ok(None));
        self.record_owned_change(relation, id.clone(), rtdb_fold::OwnedChangeKind::Delete, valid, position, fixed)
    }

    async fn write_owned(&mut self, relation: &rtdb_types::OwnedRelation, documents: &crate::Documents, from: Option<Timestamp>, to: Option<Timestamp>, create_only: bool) -> Result<()> {
        if relation.name() == rtdb_types::OWNED_ATTEMPT_RELATION
            && (!create_only || from != Some(Timestamp::MIN) || to.is_some_and(|to| to != Timestamp::MAX)
                || documents.rows().iter().any(|row| row.len() != 2
                    || !matches!(row.get("_id"), Some(Value::Utf8(_)))
                    || !matches!(row.get("fingerprint"), Some(Value::Binary(bytes)) if bytes.len() == 32)))
        {
            return Err(Anomaly::incorrect("rtdb.owned/immutable-attempt", "Attempt reservations require complete immutable fingerprints"));
        }
        let options = self.options;
        let owner = options.user.as_deref().filter(|owner| !owner.is_empty()).ok_or_else(no_owned_principal)?;
        let table = relation.table(owner);
        let uses_ordered_micros = documents.columns().iter().any(|name| name == ordered_micros::FIELD);
        if uses_ordered_micros && (!relation.is_root_data()
            || self.context.owned_witness_scope.is_none() || self.hosted_replay.is_some()
            || !documents.has_exact_presence())
        {
            return Err(ordered_micros::invalid());
        }
        if relation.is_world_catalog() {
            let unavailable = rtdb_fold::OwnedWorld::unavailable;
            if from.is_some() || to.is_some() || documents.rows().len() != 1 || !documents.has_exact_presence() {
                return Err(unavailable());
            }
            let record = rtdb_fold::OwnedWorld::from_record(&documents.rows()[0])?;
            let ordered = self.tx_key().system_time;
            if create_only {
                if record.dropped || record.basis.system_time >= ordered || record.until <= ordered {
                    return Err(unavailable());
                }
            } else {
                let context = self.context.query_context(self.snapshot()?, ordered, &self.options.default_tz, self.trace_parent)?;
                let (previous, _retained) = rtdb_query::read_owned_world(context, owner, record.id).await?.ok_or_else(unavailable)?;
                if record.dropped {
                    if !previous.same_fork(&record) { return Err(unavailable()); }
                    if previous.dropped { return Ok(()); }
                } else if !previous.can_move_to(&record) {
                    return Err(unavailable());
                }
            }
            return self.put_documents(&table, documents, Some(Timestamp::MIN), Some(Timestamp::MAX),
                DocumentWrite::Owned { relation, owner, create_only }).await;
        }
        if let Some(root) = relation.root_relation() {
            let snapshot = self.snapshot()?;
            let unavailable = rtdb_fold::OwnedWorld::unavailable;
            let (schema, period, bounded_held) = self.world_shadow_write_period(owner, relation, &root, from, to, create_only, documents.has_exact_presence()).await?;
            for row in documents.rows() {
                let _scratch = self.context.memory.reserve(Value::document_retained_bytes(row)?
                    .checked_mul(2).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(overflow)?)?;
                let id = crate::source::owned_document_id(row, &self.context.memory)?;
                validate_world_shadow_row(schema, row, &id, create_only)?;
                if create_only {
                    self.require_world_create_absence(owner, &root, relation, &id).await?;
                }
            }
            if self.context.world_constraints.is_none() {
                self.require_noncharging_world_write(owner, &root, schema, documents.rows()).await?;
                if snapshot.contains_table(&root.unique_table(owner))
                    && !documents.rows().iter().all(rtdb_fold::WorldShadow::is_tombstone)
                {
                    return Err(Anomaly::incorrect("rtdb.owned/world-unique-uncovered", "World writes require inherited unique occupancy"));
                }
            }
            if bounded_held {
                for row in documents.rows() {
                    let id = crate::source::owned_document_id(row, &self.context.memory)?;
                    self.reserve_bounded_period_write(relation, id)?;
                }
            }
            return self.put_documents(&table, documents, Some(period.lower()), Some(period.upper()),
                DocumentWrite::Owned { relation, owner, create_only }).await;
        }
        let declaration = self.read_owned_schema(owner, relation).await?;
        require_root_carrier_schema(relation, declaration.as_ref().map(|(schema, _)| schema))?;
        if matches!(relation.name(), SHARED_COLUMN_CARRIERS | ROOT_ROW_CARRIERS) {
            for row in documents.rows() {
                let Some(Value::Binary(id)) = row.get("_id") else {
                    return Err(if relation.name() == SHARED_COLUMN_CARRIERS {
                        invalid_shared_column_carrier()
                    } else {
                        invalid_root_row_carrier()
                    });
                };
                require_root_carrier_id(relation, EntityIdRef::Binary(id))?;
            }
        }
        let filled = if uses_ordered_micros {
            let (schema, _) = declaration.as_ref().ok_or_else(ordered_micros::invalid)?;
            Some(ordered_micros::fill(
                documents,
                self.terms_time,
                |column| column.starts_with("p_")
                    && schema.path_column_type(column) == Some(rtdb_types::ScalarType::Binary),
                &self.context.memory,
            )?)
        } else {
            None
        };
        let documents = filled.as_ref().unwrap_or(documents);
        if let Some(source) = self.hosted_replay.as_ref().map(|replay| replay.source_time()) {
            let (schema, _retained) = declaration.as_ref().ok_or_else(replay_period_unavailable)?;
            let valid = replay_period(from, to)?;
            schema.require_replayed_period(valid, source, EventOp::Put)?;
            let lifetime = schema.lifetime_micros().is_some();
            if !documents.has_exact_presence() || (lifetime && !create_only) {
                return Err(replay_period_unavailable());
            }
            let context = if lifetime {
                Some(self.context.query_context(self.snapshot()?, self.tx_key().system_time,
                    &self.options.default_tz, self.trace_parent)?.with_accelerators(Arc::from([])))
            } else { None };
            let mut identities = BTreeSet::new();
            for row in documents.rows() {
                if row.contains_key("_valid_from") || row.contains_key("_valid_to") {
                    return Err(replay_period_unavailable());
                }
                validate_owned_schema(schema, row)?;
                if let Some(context) = &context {
                    let id = crate::source::owned_document_id(row, &self.context.memory)?;
                    if !identities.insert(id.clone())
                        || rtdb_query::owned_purge_floor(Arc::clone(context), owner, relation, &id).await?.is_some()
                        || self.read_owned_revision(owner, relation, &id, Interval::ALL).await?.is_some()
                    { return Err(insert_exists()); }
                }
                if schema.requires_bounded_period() {
                    let id = crate::source::owned_document_id(row, &self.context.memory)?;
                    self.reserve_bounded_period_write(relation, id)?;
                }
            }
            return self.put_documents(&table, documents, Some(valid.lower()), Some(valid.upper()),
                DocumentWrite::Owned { relation, owner, create_only }).await;
        }
        if let Some((schema, _retained)) = declaration {
            schema.require_root_write_period(from, to)?;
            if !documents.has_exact_presence() {
                return Err(Anomaly::incorrect("rtdb.owned/field-presence", "Declared owned writes require exact field presence"));
            }
            for row in documents.rows() {
                let row_bounds = row.get("_valid_from").is_some() || row.get("_valid_to").is_some();
                if schema.requires_bounded_period() {
                    if row_bounds {
                        return Err(Anomaly::incorrect(
                            "rtdb.owned/validity-policy", "A bounded period belongs to the ordered operation",
                        ));
                    }
                    let id = crate::source::owned_document_id(row, &self.context.memory)?;
                    self.reserve_bounded_period_write(relation, id)?;
                } else {
                    schema.require_write_validity(row_bounds)?;
                }
                validate_owned_schema(&schema, row)?;
            }
            if let Some(lifetime) = schema.lifetime_micros() {
                if !create_only { return Err(lifetime_uncovered()); }
                let created = self.terms_time;
                let expires = Timestamp(created.0.checked_add(lifetime).ok_or_else(overflow)?);
                let context = self.context.query_context(self.snapshot()?, created, &self.options.default_tz, self.trace_parent)?
                    .with_accelerators(Arc::from([]));
                let floor = rtdb_query::read_owned_lifetime_floor(Arc::clone(&context), owner, relation).await?;
                floor.check(lifetime, created)?;
                let mut next = rtdb_fold::OwnedLifetimeFloor::at(lifetime, created)?;
                next.swept_present_through = floor.swept_present_through;
                for row in documents.rows() {
                    let id = crate::source::owned_document_id(row, &self.context.memory)?;
                    if rtdb_query::owned_purge_floor(Arc::clone(&context), owner, relation, &id).await?.is_some()
                        || self.read_owned_revision(owner, relation, &id, Interval::ALL).await?.is_some() {
                        return Err(insert_exists());
                    }
                }
                if next.expired_created_through > floor.expired_created_through {
                    self.put_owned_lifetime_floor(owner, relation, next)?;
                }
                return self.put_documents(&table, documents, Some(created), Some(expires),
                    DocumentWrite::Owned { relation, owner, create_only }).await;
            }
        }
        self.put_documents(&table, documents, from, to, DocumentWrite::Owned { relation, owner, create_only }).await
    }

    async fn world_shadow_write_period(
        &self, owner: &str, relation: &OwnedRelation, root: &OwnedRelation,
        from: Option<Timestamp>, to: Option<Timestamp>, create_only: bool, exact: bool,
    ) -> Result<(&rtdb_fold::OwnedSchema, Interval, bool)> {
        use rtdb_fold::WorldClockMode;

        let unavailable = rtdb_fold::OwnedWorld::unavailable;
        if matches!(root.name(), SHARED_COLUMN_CARRIERS | ROOT_ROW_CARRIERS) { return Err(unavailable()); }
        let world = relation.world().ok_or_else(unavailable)?;
        let record = self.footprint.world(world).ok_or_else(unavailable)?;
        let schema = record.schemas.relation(root)
            .ok_or_else(|| Anomaly::incorrect("rtdb.owned/world-undeclared", "World writes require a schema retained from the parent cut"))?;
        if schema.lifetime_micros().is_some() { return Err(lifetime_uncovered()); }
        let custody_control = root.is_world_custody_control();
        let custody_all_time = custody_control && (from, to) == (Some(Timestamp::MIN), Some(Timestamp::MAX));
        let (from, to, explicit) = if matches!(record.mode, WorldClockMode::Held { .. })
            && (schema.has_acceptance_validity() || (custody_control && (from, to) == (None, None)))
        {
            let accepted = self.held_overlay_reading(owner, record).await?;
            if (from, to) != (None, None) && (from, to) != (Some(accepted), Some(Timestamp::MAX)) {
                return Err(Anomaly::incorrect(
                    "rtdb.owned/validity-policy",
                    "This held relation requires validity from its ordered world clock with an open end",
                ));
            }
            (accepted, Timestamp::MAX, false)
        } else {
            match (record.mode, from, to) {
                (mode, Some(from), Some(to)) if mode.is_writable() => (from, to, true),
                (WorldClockMode::Proposal, None, None) => (self.terms_time, Timestamp::MAX, false),
                _ => return Err(unavailable()),
            }
        };
        if (create_only && (!record.mode.is_writable() || (explicit && !custody_all_time)))
            || from >= to || !exact
        {
            return Err(unavailable());
        }
        if schema.requires_bounded_period() {
            schema.require_root_write_period(Some(from), Some(to))?;
        } else {
            schema.require_write_validity(explicit)?;
        }
        let bounded_held = schema.requires_bounded_period() && matches!(record.mode, WorldClockMode::Held { .. });
        Ok((schema, interval(from, to)?, bounded_held))
    }

    async fn write_arrow_world_shadow(
        &mut self, owner: &str, relation: &OwnedRelation, root: &OwnedRelation,
        documents: &ArrowDocuments, from: Option<Timestamp>, to: Option<Timestamp>,
        create_only: bool,
    ) -> Result<()> {
        use rtdb_fold::{OwnedChangeKind, OwnedWorld, WorldShadow};

        let array = documents.array();
        let memory = Arc::clone(&self.context.memory);
        let unavailable = OwnedWorld::unavailable;
        let snapshot = self.snapshot()?;
        let (schema, valid, bounded_held) = self.world_shadow_write_period(owner, relation, root, from, to, create_only, true).await?;
        let row_cells = |row: usize| array.fields().iter().zip(array.columns()).map(move |(field, values)| ArrowCell { field, array: values.as_ref(), row });
        let selected = |row| row_cells(row).filter_map(|cell| match documents.row_layout_cell_is_present(cell) {
            Ok(true) => Some(Ok(cell)),
            Ok(false) => None,
            Err(error) => Some(Err(error)),
        });
        let read_id = |row| -> Result<(EntityId, Arc<MemoryReservation>)> {
            let id = documents.owned_id_ref(row)?;
            let reservation = memory.reserve(id.owned_payload_bytes().saturating_mul(4))?;
            Ok((id.into_owned(), reservation))
        };
        let _scratch = memory.reserve(4096usize.saturating_add(array.fields().len().saturating_mul(512)))?;
        let mut all_deleted = true;
        for row in 0..array.len() {
            let cells = selected(row).collect::<Result<Vec<_>>>()?;
            let marker = cells.iter().find(|cell| cell.field.name() == WorldShadow::FIELDS).copied().ok_or_else(unavailable)?;
            let deleted = marker.is_null()? && !marker.is_undefined()?;
            if deleted {
                let id = cells.iter().find(|cell| cell.field.name() == "_id").ok_or_else(unavailable)?;
                if create_only || cells.len() != 2
                    || matches!(id.logical_type()?, LogicalType::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32))
                { return Err(unavailable()); }
            } else {
                let names = marker.list().ok_or_else(unavailable)?;
                let mut types = StructFields::new();
                let mut nan = false;
                for name in names {
                    let name = name.utf8().filter(|name| !name.starts_with('_')).ok_or_else(unavailable)?;
                    let cell = cells.iter().find(|cell| cell.field.name() == name).copied().ok_or_else(unavailable)?;
                    let ty = cell.logical_type()?;
                    if ty == LogicalType::Nothing { return Err(unavailable()); }
                    let physical = cell.physical()?;
                    nan |= match ty {
                        LogicalType::Scalar(ScalarType::F32) => physical.array.as_primitive::<arrow_array::types::Float32Type>().value(physical.row).is_nan(),
                        LogicalType::Scalar(ScalarType::F64) => physical.array.as_primitive::<arrow_array::types::Float64Type>().value(physical.row).is_nan(),
                        _ => false,
                    };
                    if types.insert(name.to_owned(), ty).is_some() { return Err(unavailable()); }
                }
                for cell in &cells {
                    let name = cell.field.name().as_str();
                    if !matches!(name, "_id" | WorldShadow::FIELDS) && !types.contains_key(name)
                        && !cell.is_null()? && !cell.is_undefined()?
                    { return Err(unavailable()); }
                }
                schema.validate_types(&types)?;
                // The shadow contract compares the reconstructed fact using Value equality.
                if nan || types.len() + 2 != cells.len() { return Err(unavailable()); }
            }
            all_deleted &= deleted;
            if create_only {
                let (id, _identity) = read_id(row)?;
                self.require_world_create_absence(owner, root, relation, &id).await?;
            }
        }
        if self.context.world_constraints.is_none() {
            self.require_noncharging_world_rows(owner, root, schema, all_deleted, array.len(), |row, qualifiers| {
                let cells = selected(row).collect::<Result<Vec<_>>>()?;
                if cells.iter().find(|cell| cell.field.name() == WorldShadow::FIELDS)
                    .is_some_and(|cell| cell.list().is_none())
                { return Ok(false); }
                for &(name, expected) in qualifiers {
                    if !cells.iter().find(|cell| cell.field.name() == name).and_then(|cell| cell.binary()).is_some_and(|bytes| bytes == expected) {
                        return Ok(false);
                    }
                }
                Ok(true)
            }).await?;
            if !all_deleted && snapshot.contains_table(&root.unique_table(owner)) {
                return Err(Anomaly::incorrect("rtdb.owned/world-unique-uncovered", "World writes require inherited unique occupancy"));
            }
        }
        if bounded_held {
            for row in 0..array.len() {
                let (id, _identity) = read_id(row)?;
                self.reserve_bounded_period_write(relation, id)?;
            }
        }
        let table = relation.table(owner);
        let system_from = self.tx_key().system_time;
        let mut projection = OwnedPutProjection::default();
        for row in 0..array.len() {
            let (id, _identity) = read_id(row)?;
            let iid = self.buffer.iids(&table).of(&id);
            let mut positions = Vec::new();
            let mut kind = OwnedChangeKind::Put;
            for (position, cell) in row_cells(row).enumerate() {
                if !documents.row_layout_cell_is_present(cell)? { continue; }
                if cell.field.name() == WorldShadow::FIELDS && cell.is_null()? { kind = OwnedChangeKind::Delete; }
                positions.push(position);
            }
            let key = self.admit_owned_put(&table, relation, owner, &id, iid, valid, create_only).await?
                .ok_or_else(|| Anomaly::fault("rtdb.owned/missing-entity-key", "Governed put has no complete key"))?;
            let content = projection.select(array, positions, row, BTreeMap::new())?;
            let header = EventHeader { position: None, commit_position: 0, iid, system_from, valid_time: valid, op: EventOp::Put };
            let fixed_before = self.fixed_range_before(owner, relation, &id, valid).await;
            let fixed = self.fixed_range_pair(&id, fixed_before, |column| {
                let content = content.as_any().downcast_ref::<arrow_array::StructArray>()
                    .ok_or_else(rtdb_fold::change_feed_uncovered)?;
                let Some((field, values)) = content.fields().iter().zip(content.columns())
                    .find(|(field, _)| field.name() == column)
                else { return Err(rtdb_fold::change_feed_uncovered()); };
                let size = rtdb_columnar::estimate_read_value_bytes(field, values.as_ref(), 0)?;
                let _charge = memory.reserve(size.checked_add(512).ok_or_else(overflow)?)?;
                let value = rtdb_columnar::read_value(field, values.as_ref(), 0)?;
                rtdb_fold::FixedRangeKey::from_cells(&value, &id).map(Some)
            });
            let position = self.buffer.append_owned_put(&table, content, header, &key, documents.source_bytes())?;
            self.record_owned_change(relation, id, kind, valid, position, fixed)?;
        }
        self.buffer.declare_document_types(&table, documents.declared_types().iter())
    }

    async fn write_owned_arrow(
        &mut self, relation: &rtdb_types::OwnedRelation, documents: &ArrowDocuments,
        from: Option<Timestamp>, to: Option<Timestamp>, create_only: bool,
    ) -> Result<()> {
        let row_layout = documents.owned_row_layout().is_some();
        if !relation.is_root_data()
            && !(row_layout && (relation.world().is_some() || relation.name() == rtdb_types::OWNED_ROOT_PUBLICATION_RELATION))
        {
            return Err(rtdb_fold::OwnedWorld::unavailable());
        }
        let owner = self.options.user.as_deref().filter(|owner| !owner.is_empty()).ok_or_else(no_owned_principal)?;
        if let Some(root) = relation.root_relation() {
            return self.write_arrow_world_shadow(owner, relation, &root, documents, from, to, create_only).await;
        }
        let table = relation.table(owner);
        let declaration = self.read_owned_schema(owner, relation).await?;
        require_root_carrier_schema(relation, declaration.as_ref().map(|(schema, _)| schema))?;
        let mut row_layout_scalar_root = false;
        if row_layout && (declaration.is_some() || self.hosted_replay.is_some()) {
            let typed_lifetime = declaration.as_ref().is_some_and(|(schema, _)| schema.lifetime_micros().is_some())
                && documents.array().fields().iter().all(|field| crate::values::owned_row_arrow_field(field));
            row_layout_scalar_root = declaration.as_ref().is_some_and(|(schema, _)| schema.lifetime_micros().is_none())
                && relation.is_root_data()
                && !matches!(relation.name(), SHARED_COLUMN_CARRIERS | ROOT_ROW_CARRIERS)
                && row_layout_scalar_root_layout(documents);
            if !typed_lifetime && !row_layout_scalar_root {
                let rows = documents.read_owned_row_layout(&self.context.memory)?;
                return self.write_owned(relation, &rows, from, to, create_only).await;
            }
        }
        let base_time = self.terms_time;
        let restoring = self.hosted_replay.as_ref().map(|replay| replay.source_time());
        let mut lifetime_context = None;
        let mut lifetime_period = None;
        let mut lifetime_floor = None;
        if let Some((schema, _)) = &declaration {
            if let Some(source) = restoring {
                let valid = replay_period(from, to)?;
                schema.require_replayed_period(valid, source, EventOp::Put)?;
            } else {
                schema.require_root_write_period(from, to)?;
            }
            if let Some(duration) = schema.lifetime_micros() {
                if row_layout {
                    if restoring.is_some() && !create_only { return Err(replay_period_unavailable()); }
                    let array = documents.array();
                    let _scratch = self.context.memory.reserve(4096usize.saturating_add(array.fields().len().saturating_mul(512)))?;
                    for row in 0..array.len() {
                        let mut types = StructFields::new();
                        let mut explicit_validity = false;
                        for (field, data) in array.fields().iter().zip(array.columns()) {
                            let cell = ArrowCell { field, array: data.as_ref(), row };
                            if !documents.row_layout_cell_is_present(cell)? { continue; }
                            if matches!(field.name().as_str(), "_valid_from" | "_valid_to") { explicit_validity = true; }
                            types.insert(field.name().clone(), cell.logical_type()?);
                        }
                        if restoring.is_some() && explicit_validity { return Err(replay_period_unavailable()); }
                        schema.require_write_validity(explicit_validity)?;
                        schema.validate_types(&types)?;
                    }
                }
                if !create_only {
                    return Err(if restoring.is_some() { replay_period_unavailable() } else { lifetime_uncovered() });
                }
                let context = self.context.query_context(self.snapshot()?, base_time,
                    &self.options.default_tz, self.trace_parent)?.with_accelerators(Arc::from([]));
                if restoring.is_none() {
                    let end = Timestamp(base_time.0.checked_add(duration).ok_or_else(overflow)?);
                    lifetime_period = Some(interval(base_time, end)?);
                    let floor = rtdb_query::read_owned_lifetime_floor(Arc::clone(&context), owner, relation).await?;
                    floor.check(duration, base_time)?;
                    let mut next = rtdb_fold::OwnedLifetimeFloor::at(duration, base_time)?;
                    next.swept_present_through = floor.swept_present_through;
                    if next.expired_created_through > floor.expired_created_through { lifetime_floor = Some(next); }
                }
                lifetime_context = Some(context);
            }
        } else if restoring.is_some() {
            return Err(replay_period_unavailable());
        }
        let mut lifetime_ids = BTreeSet::new();
        let array = documents.array();
        let memory = Arc::clone(&self.context.memory);
        let _scratch = memory.reserve(4096usize.saturating_add(array.fields().len().saturating_mul(256)))?;
        let row_cells = |row: usize| array.fields().iter().zip(array.columns()).map(move |(field, values)| ArrowCell { field, array: values.as_ref(), row });
        if row_layout_scalar_root {
            let (schema, _) = declaration.as_ref().expect("Declared Root row-layout write");
            for row in 0..array.len() {
                let bounded = schema.requires_bounded_period();
                let reserve_period = |tx: &mut Self| {
                    let id = documents.owned_id_ref(row)?;
                    let _id = memory.reserve(id.owned_payload_bytes().checked_mul(4).ok_or_else(overflow)?)?;
                    tx.reserve_bounded_period_write(relation, id.into_owned())
                };
                if bounded && restoring.is_none() {
                    reserve_period(self)?;
                } else if restoring.is_none() {
                    schema.require_write_validity(false)?;
                }
                let mut types = StructFields::new();
                for cell in row_cells(row) {
                    if documents.row_layout_cell_is_present(cell)? {
                        types.insert(cell.field.name().clone(), cell.logical_type()?);
                    }
                }
                schema.validate_types(&types)?;
                for cell in row_cells(row) {
                    if types.contains_key(cell.field.name()) { cell.validate_decimal_precision()?; }
                }
                if bounded && restoring.is_some() {
                    reserve_period(self)?;
                }
            }
        }
        let endpoint = |cell: ArrowCell<'_>| -> Result<Option<Timestamp>> {
            if cell.is_null()? { return Ok(None); }
            cell.zoned_micros().map(Some).ok_or_else(|| Anomaly::fault("xtdb/invalid-timestamp-col-type", "Invalid timestamp col type"))
        };
        if let Some(floor) = lifetime_floor {
            self.put_owned_lifetime_floor(owner, relation, floor)?;
        }
        let mut projection = OwnedPutProjection::default();
        for row in 0..array.len() {
            let selected = documents.recorded_owned_fields().map(|fields| &fields[row]);
            let cell_is_present = |cell: ArrowCell<'_>| -> Result<bool> {
                if row_layout { return documents.row_layout_cell_is_present(cell); }
                Ok(selected.is_none_or(|selection| selection.contains(cell.field.name())) && !cell.is_undefined()?)
            };
            let id_cell = row_cells(row).find(|cell| cell.field.name() == "_id")
                .ok_or_else(|| Anomaly::incorrect("rtdb.owned/missing-id", "Owned row has no _id"))?;
            let _id = memory.reserve(rtdb_columnar::estimate_copy_cell_bytes(id_cell.field, id_cell.array, row)?.saturating_mul(4))?;
            let id = documents.owned_id(row)?;
            require_root_carrier_id(relation, (&id).into())?;
            let iid = self.buffer.iids(&table).of(&id);
            if !cell_is_present(id_cell)? {
                return Err(Anomaly::incorrect("xtdb/invalid-iids", "Owned document IID does not match its identity"));
            }
            let mut filled = BTreeMap::<&str, Vec<u8>>::new();
            let mut slot_reservations = Vec::new();
            if let Some(slots) = row_cells(row).find(|cell| cell.field.name() == ordered_micros::FIELD)
                && cell_is_present(slots)?
            {
                let (schema, _) = declaration.as_ref().filter(|_| {
                    self.context.owned_witness_scope.is_some() && restoring.is_none()
                }).ok_or_else(ordered_micros::invalid)?;
                if !slots.is_null()? {
                    let slots = slots.binary().ok_or_else(ordered_micros::invalid)?;
                    ordered_micros::fill_slots(slots, base_time,
                        |column| column.starts_with("p_") && schema.path_column_type(column) == Some(ScalarType::Binary),
                        |name, start, bytes| {
                            if !filled.contains_key(name) {
                                let cell = row_cells(row).find(|cell| cell.field.name() == name).ok_or_else(ordered_micros::invalid)?;
                                if !cell_is_present(cell)? { return Err(ordered_micros::invalid()); }
                                let source = cell.binary().ok_or_else(ordered_micros::invalid)?;
                                let bound = source.len().checked_mul(2).and_then(|size| size.checked_add(512)).ok_or_else(overflow)?;
                                slot_reservations.push(memory.reserve(bound)?);
                                filled.insert(cell.field.name(), source.to_vec());
                            }
                            let cell = filled.get_mut(name).ok_or_else(ordered_micros::invalid)?;
                            ordered_micros::fill_bytes(cell, start, bytes)
                        },
                    )?;
                }
            }
            let mut types = StructFields::new();
            let mut positions = Vec::new();
            let mut fields_present = 0;
            let mut explicit_validity = false;
            let mut valid_from = from.unwrap_or(base_time);
            let mut valid_to = to.unwrap_or(Timestamp::MAX);
            for (position, cell) in row_cells(row).enumerate() {
                if !cell_is_present(cell)? { continue; }
                fields_present += 1;
                match cell.field.name().as_str() {
                    ordered_micros::FIELD => continue,
                    "_valid_from" | "_valid_to" => {
                        explicit_validity = true;
                        if let Some(time) = endpoint(cell)? {
                            if cell.field.name() == "_valid_from" { valid_from = time; } else { valid_to = time; }
                        }
                    }
                    name => {
                        if !row_layout {
                            let source_type = documents.column_type(name).expect("documents carry their column types");
                            rtdb_columnar::validate_readable_cell(cell.field, cell.array, source_type, row, &memory)?;
                        }
                        if declaration.is_some() && !row_layout_scalar_root { types.insert(name.to_owned(), cell.logical_type()?); }
                        positions.push(position);
                    }
                }
            }
            if selected.is_some_and(|expected| expected.len() != fields_present) {
                return Err(Anomaly::incorrect("rtdb.tx/document-presence", "Document presence names an unknown column"));
            }
            if restoring.is_some() && explicit_validity { return Err(replay_period_unavailable()); }
            if !row_layout_scalar_root && let Some((schema, _)) = &declaration {
                if schema.requires_bounded_period() {
                    if explicit_validity {
                        return Err(Anomaly::incorrect(
                            "rtdb.owned/validity-policy", "A bounded period belongs to the ordered operation",
                        ));
                    }
                    self.reserve_bounded_period_write(relation, id.clone())?;
                } else if restoring.is_none() {
                    schema.require_write_validity(explicit_validity)?;
                }
                schema.validate_types(&types)?;
                for &position in &positions {
                    let field = &array.fields()[position];
                    if schema.is_v2() || matches!(types.get(field.name()), Some(LogicalType::Scalar(ScalarType::Decimal { .. }))) {
                        rtdb_columnar::validate_projected_decimals(field, array.column(position).slice(row, 1).as_ref())?;
                    }
                }
            }
            if let Some(context) = &lifetime_context {
                if (restoring.is_some() && !lifetime_ids.insert(id.clone()))
                    || rtdb_query::owned_purge_floor(Arc::clone(context), owner, relation, &id).await?.is_some()
                    || self.read_owned_revision(owner, relation, &id, Interval::ALL).await?.is_some()
                { return Err(insert_exists()); }
            }
            let valid_time = match lifetime_period {
                Some(valid) => valid,
                None => interval(valid_from, valid_to)?,
            };
            let key = self.admit_owned_put(&table, relation, owner, &id, iid, valid_time, create_only).await?
                .ok_or_else(|| Anomaly::fault("rtdb.owned/missing-entity-key", "Governed put has no complete key"))?;
            let (content, system_from) = if row_layout_scalar_root {
                (project_scalar_row_layout(array, &positions, row)?, self.tx_key().system_time)
            } else {
                (projection.select(array, positions, row, filled)?, base_time)
            };
            let header = EventHeader { position: None, commit_position: 0, iid, system_from, valid_time, op: EventOp::Put };
            let fixed_before = self.fixed_range_before(owner, relation, &id, valid_time).await;
            let fixed = self.fixed_range_pair(&id, fixed_before, |column| {
                let content = content.as_any().downcast_ref::<arrow_array::StructArray>()
                    .ok_or_else(rtdb_fold::change_feed_uncovered)?;
                let Some((field, values)) = content.fields().iter().zip(content.columns())
                    .find(|(field, _)| field.name() == column)
                else { return Err(rtdb_fold::change_feed_uncovered()); };
                let size = rtdb_columnar::estimate_read_value_bytes(field, values.as_ref(), 0)?;
                let _charge = memory.reserve(size.checked_add(512).ok_or_else(overflow)?)?;
                let value = rtdb_columnar::read_value(field, values.as_ref(), 0)?;
                rtdb_fold::FixedRangeKey::from_cells(&value, &id).map(Some)
            });
            let position = self.buffer.append_owned_put(&table, content, header, &key, documents.source_bytes())?;
            self.record_owned_change(relation, id, rtdb_fold::OwnedChangeKind::Put, valid_time, position, fixed)?;
        }
        if matches!(documents.owned_row_layout(), Some(OwnedRowLayout::Recorded(_))) && !array.is_empty() {
            self.buffer.declare_document_types(&table, documents.declared_types().iter()
                .filter(|(name, _)| !matches!(name.as_str(), "_valid_from" | "_valid_to")))?;
        }
        Ok(())
    }

    async fn admit_owned_put(
        &mut self, table: &TableRef, relation: &rtdb_types::OwnedRelation, owner: &str,
        id: &EntityId, iid: Iid, valid: Interval, create_only: bool,
    ) -> Result<Option<Arc<[u8]>>> {
        let key = if relation.is_world_catalog() {
            None
        } else {
            if iid != self.buffer.iids(table).of(id) {
                return Err(Anomaly::incorrect("rtdb.owned/invalid-locality", "Owned row locality differs from the canonical key"));
            }
            self.track_unique_mutation(owner, relation, id, valid).await?;
            self.track_capacity_mutation(owner, relation, id, valid).await?;
            Some(id.handle_bytes().into())
        };
        if self.snapshot()?.contains_table(table) {
            let existing = self.read_owned_revision(owner, relation, id, Interval::ALL).await?;
            if create_only && existing.is_some()
                && self.read_owned_revision(owner, relation, id, valid).await?.is_some()
            {
                return Err(insert_exists());
            }
        }
        Ok(key)
    }

    async fn scan_insert_intervals(&self, table: &TableRef, iids: BTreeSet<Iid>, valid: Interval, names: &[&str]) -> Result<Option<QueryCursor>> {
        use rtdb_plan::{Catalog, ColumnId, Expr, Field, QualifiedTable, Relation, Scan, TemporalFilter};

        let snapshot = self.snapshot()?;
        if !snapshot.contains_table(table) { return Ok(None); }
        let context = self.context.query_context(snapshot, self.tx_key().system_time, &self.options.default_tz, self.trace_parent)?
            .with_accelerators(Arc::from([]));
        let table = context.catalog.table(&QualifiedTable { database: self.context.database.clone(), table: table.clone() })?
            .ok_or_else(|| Anomaly::fault("rtdb.tx/insert-table", "Insert table disappeared from its ordered snapshot"))?;
        let columns = names.iter().copied().enumerate().map(|(index, name)| Field {
            id: ColumnId(index as u32), name: name.into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: table.scan_column_type(name),
        }).collect();
        let scan = Relation::scan(Scan {
            table, columns,
            valid_time: TemporalFilter::FromTo { from: Expr::Literal(time_value(valid.lower())), to: Expr::Literal(time_value(valid.upper())) },
            system_time: TemporalFilter::Default, clamp_valid_time: false,
            iids: Some(iids), predicates: Vec::new(), top_k: None, ordered_top_k: None, nullness: Default::default(), matches: Vec::new(),
        })?;
        let query = PreparedQuery::new_in(Arc::new(scan), &context.memory)?;
        query.execute_columns(context, Vec::new()).await.map(Some)
    }

    async fn insert_batch_is_absent(&self, table: &TableRef, headers: &[EventHeader]) -> Result<bool> {
        let _scratch = self.context.memory.reserve(headers.len().checked_mul(96).ok_or_else(overflow)?)?;
        let mut intervals = BTreeMap::<(Iid, Timestamp), Timestamp>::new();
        let mut iids = BTreeSet::new();
        let mut lower = Timestamp::MAX;
        let mut upper = Timestamp::MIN;
        for header in headers {
            let valid = header.valid_time;
            if insert_interval_overlaps(&intervals, header.iid, valid) { return Ok(false); }
            intervals.insert((header.iid, valid.lower()), valid.upper());
            iids.insert(header.iid);
            lower = lower.min(valid.lower());
            upper = upper.max(valid.upper());
        }
        let Some(mut cursor) = self.scan_insert_intervals(table, iids, Interval::new(lower, upper)?, &["_iid", "_valid_from", "_valid_to"]).await? else { return Ok(true); };
        while let Some(batch) = cursor.next_batch().await? {
            let batch = batch.batch();
            let iids = mutation_column(batch, "_iid")?;
            let from = mutation_column(batch, "_valid_from")?;
            let to = mutation_column(batch, "_valid_to")?;
            for row in 0..batch.num_rows() {
                let valid = Interval::new(from.time(row, Timestamp::MIN)?, to.time(row, Timestamp::MAX)?)?;
                if insert_interval_overlaps(&intervals, iids.iid(row)?, valid) { return Ok(false); }
            }
        }
        Ok(true)
    }

    fn put_owned_lifetime_floor(&mut self, owner: &str, relation: &OwnedRelation, floor: rtdb_fold::OwnedLifetimeFloor) -> Result<()> {
        use arrow_array::{ArrayRef, Int64Array, StringArray, StructArray};

        let _scratch = self.context.memory.reserve(4096 + relation.name().len())?;
        let integer = |value| Arc::new(Int64Array::from(vec![value])) as ArrayRef;
        let document = RecordBatch::try_from_iter([
            ("_id", Arc::new(StringArray::from(vec![relation.name()])) as ArrayRef),
            ("duration", integer(floor.duration)),
            ("expired_created_through", integer(floor.expired_created_through.0)),
            ("swept_present_through", integer(floor.swept_present_through.0)),
        ]).map_err(|error| Anomaly::fault("rtdb.owned/lifetime-floor", error.to_string()))?;
        let header = EventHeader {
            position: None,
            commit_position: 0, iid: self.buffer.iids(&relation.lifetime_table(owner)).of(&EntityId::String(relation.name().into())),
            system_from: self.tx_key().system_time, valid_time: Interval::ALL, op: EventOp::Put,
        };
        let batch = rtdb_format::data::owned_put_batch(Arc::new(StructArray::from(document)), &[header], None, &self.context.memory)?;
        self.buffer.append_batch(&relation.lifetime_table(owner), batch)
    }

    async fn put_documents(&mut self, table: &TableRef, documents: &crate::Documents, from: Option<Timestamp>, to: Option<Timestamp>, write: DocumentWrite<'_>) -> Result<()> {
        let (relation, owner, create_only) = match write {
            DocumentWrite::Owned { relation, owner, create_only } => (relation, owner, create_only),
            DocumentWrite::Put | DocumentWrite::Insert => {
                let documents = crate::source::owned_row_documents(documents, &self.context.memory)?;
                return self.put_arrow_documents(table, &documents, from, to, matches!(write, DocumentWrite::Insert)).await;
            }
        };
        let is_content = |name: &str| !matches!(name, "_valid_from" | "_valid_to");
        for (index, document) in documents.rows().iter().enumerate() {
            let id = crate::source::owned_document_id(document, &self.context.memory)?;
            let iid = self.buffer.iids(table).of(&id);
            let default_from = from.unwrap_or(self.terms_time);
            let default_to = to.unwrap_or(Timestamp::MAX);
            let row_from = document.get("_valid_from").map(|value| timestamp(value, default_from)).transpose()?.unwrap_or(default_from);
            let row_to = document.get("_valid_to").map(|value| timestamp(value, default_to)).transpose()?.unwrap_or(default_to);
            let valid_time = interval(row_from, row_to)?;
            let kind = if relation.world().is_some() && rtdb_fold::WorldShadow::is_tombstone(document) {
                rtdb_fold::OwnedChangeKind::Delete
            } else {
                rtdb_fold::OwnedChangeKind::Put
            };
            let entity_key = self.admit_owned_put(table, relation, owner, &id, iid, valid_time, create_only).await?;
            if relation.is_world_catalog() {
                let documents = crate::source::owned_row_documents(documents, &self.context.memory)?;
                let header = EventHeader { position: None, commit_position: 0, iid, system_from: self.tx_key().system_time, valid_time, op: EventOp::Put };
                let content = Arc::new(documents.array().slice(index, 1));
                let batch = rtdb_format::data::owned_put_batch(content, &[header], documents.source_bytes(), &self.context.memory)?;
                self.buffer.append_batch(table, batch)?;
                continue;
            }
            let fixed_before = self.fixed_range_before(owner, relation, &id, valid_time).await;
            let fixed = self.fixed_range_pair(&id, fixed_before, |column| {
                let value = document.get(column).ok_or_else(rtdb_fold::change_feed_uncovered)?;
                rtdb_fold::FixedRangeKey::from_cells(value, &id).map(Some)
            });
            let document = document.iter().filter(|(name, _)| is_content(name)).map(|(name, value)| (name.clone(), value.clone())).collect();
            let position = self.buffer.append_to(table, StoredEvent { position: None, origin: None, commit_position: 0, entity_key, iid, system_from: self.tx_key().system_time, valid_time, operation: StoredOperation::Put(document), recency: None })?;
            if !relation.is_world_catalog() {
                self.record_owned_change(relation, id, kind, valid_time, position, fixed)?;
            }
        }
        if let Some(types) = documents.declared_types().filter(|_| !documents.rows().is_empty()) {
            self.buffer.declare_document_types(table, types.iter().filter(|(name, _)| is_content(name)))?;
        }
        Ok(())
    }
    fn record_owned_change(
        &mut self, relation: &rtdb_types::OwnedRelation, id: rtdb_types::EntityId,
        kind: rtdb_fold::OwnedChangeKind, valid: Interval,
        assertion_ordinal: Option<NonZeroU32>,
        fixed: Result<Option<(FixedRangeSide, Arc<MemoryReservation>)>>,
    ) -> Result<()> {
        let too_large = || Anomaly::incorrect("rtdb.owned/change-group-too-large", "An owned relation's change group exceeds its byte limit").with_kind(rtdb_types::AnomalyKind::ProgramLimitExceeded);
        use rtdb_fold::{OwnedChange, OwnedChangeKind};
        let group = self.owned_changes.entry(relation.name().to_owned()).or_insert_with(|| PendingOwnedChanges {
            fixed_sides: Some(Vec::new()), ..PendingOwnedChanges::default()
        });
        match (group.fixed_sides.as_mut(), fixed) {
            (Some(sides), Ok(Some((pair, charge))))
                if sides.len() < rtdb_fold::FIXED_RANGE_MAX_IDS
                    && group.fixed_bytes.saturating_add(charge.bytes()) <= fixed_range::MAX_SIDE_BYTES =>
            {
                let slot = i64::try_from(group.touches.len()).map_err(|_| overflow())?;
                group.fixed_bytes += charge.bytes();
                sides.push((slot, pair));
                group.reservations.push(charge);
            },
            (_, Ok(None)) | (None, _) => (),
            (Some(_), _) => group.fixed_sides = None,
        }
        if group.erased || matches!(kind, OwnedChangeKind::Erase | OwnedChangeKind::Expired(_)) {
            for previous in &group.touches {
                let previous = OwnedChange::from_value(previous)?;
                if previous.id == id && (matches!(kind, OwnedChangeKind::Erase | OwnedChangeKind::Expired(_)) || matches!(previous.kind, OwnedChangeKind::Erase | OwnedChangeKind::Expired(_))) {
                    return Err(Anomaly::incorrect("rtdb.owned/purge-overlap", "Owned erase cannot share its identity with another mutation in the same commit"));
                }
            }
        }
        let entry = OwnedChange { id, kind, valid, assertion_ordinal }.to_value();
        let bytes = entry.retained_bytes()?.checked_add(128).ok_or_else(too_large)?;
        let group_bytes = group.bytes.checked_add(bytes).filter(|size| *size <= rtdb_fold::OWNED_CHANGE_GROUP_BYTES)
            .ok_or_else(too_large)?;
        let charge = self.context.memory.reserve(bytes)?;
        group.touches.push(entry);
        group.reservations.push(charge);
        group.bytes = group_bytes;
        group.erased |= matches!(kind, OwnedChangeKind::Erase | OwnedChangeKind::Expired(_));
        Ok(())
    }

    async fn write_owned_changes(&mut self) -> Result<()> {
        use rtdb_types::OwnedRelation;

        if self.owned_changes.is_empty() { return Ok(()); }
        let owner = self.options.user.as_deref().filter(|owner| !owner.is_empty()).ok_or_else(no_owned_principal)?;
        let base = self.buffer.base_snapshot();
        for (name, group) in std::mem::take(&mut self.owned_changes) {
            self.context.check_cancelled()?;
            let relation = OwnedRelation::from_source(name)?;
            let db_log = relation.change_log(owner)?;
            let frontier = base.relation_event_frontier(&db_log)?;
            let previous = base.relation_event_frontier(&relation.table(owner))?;
            let revision = frontier.max(1);
            if frontier == 0 {
                let floor = StructFields::from([
                    ("_id".into(), Value::I64(0)), ("entry".into(), Value::Null),
                    ("through_events".into(), Value::I64(previous)),
                ]);
                self.buffer.put(db_log.clone(), floor, Interval::ALL)?;
            } else {
                let context = self.context.query_context(base.clone(), self.tx_key().system_time, &self.options.default_tz, self.trace_parent)?;
                let Some(entry) = rtdb_query::try_read_owned_change_entry(context, owner, &relation, revision - 1).await? else {
                    return Err(Anomaly::incorrect("rtdb.owned/change-feed-gap", "The owned relation has a change feed coverage gap"));
                };
                if !matches!(entry.value, Value::List(touches) if !touches.is_empty()) || entry.through_events != previous {
                    return Err(Anomaly::incorrect("rtdb.owned/change-feed-gap", "The owned relation has a change feed coverage gap"));
                }
            }
            let through = previous.checked_add(i64::try_from(group.touches.len()).map_err(|_| overflow())?)
                .ok_or_else(overflow)?;
            if revision == i64::MAX {
                return Err(Anomaly::incorrect("rtdb.owned/change-feed-exhausted", "The owned change feed revision space is exhausted"));
            }
            let rule_table = relation.fixed_range_table(owner);
            let mut entry = StructFields::from([
                ("_id".into(), Value::I64(revision)), ("entry".into(), Value::list(group.touches)),
                ("through_events".into(), Value::I64(through)),
            ]);
            if let Some(sides) = group.fixed_sides
                && (base.contains_table(&rule_table) || self.buffer.has_pending_table(&rule_table))
            {
                entry.insert("fixed_assertion_keys".into(), Value::Struct(StructFields::from([
                    ("event_count".into(), Value::I64(through - previous)),
                    ("sides".into(), Value::list(sides.into_iter()
                        .map(|(slot, side)| Value::Struct(StructFields::from([
                            ("event_slot".into(), Value::I64(slot)),
                            ("valid_at".into(), Value::I64(side.valid_at.0)),
                            ("before".into(), side.before),
                            ("after".into(), side.after),
                        ]))).collect())),
                ])));
            }
            self.buffer.put(db_log, entry, Interval::ALL)?;
        }
        Ok(())
    }

    async fn put_arrow_documents(&mut self, table: &TableRef, documents: &crate::ArrowDocuments, from: Option<Timestamp>, to: Option<Timestamp>, create_only: bool) -> Result<()> {
        let array = documents.array();
        let memory = Arc::clone(&self.context.memory);
        let bytes = array.len().checked_mul(128).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(overflow)?;
        let _scratch = memory.reserve(bytes)?;
        let id = documents.id_reader()?;
        let endpoint = |name: &str| -> Result<_> {
            array.fields().iter().enumerate()
                .find(|(_, field)| field.name() == name && field.data_type() != &arrow_schema::DataType::Null)
                .map(|(index, field)| OutputColumn::new(field, array.column(index).as_ref()))
                .transpose()
        };
        let row_from = endpoint("_valid_from")?;
        let row_to = endpoint("_valid_to")?;
        let row_time = |column: &Option<OutputColumn<'_>>, row: usize, default| {
            match column { Some(column) => column.time(row, default), None => Ok(default) }
        };
        let system_from = self.tx_key().system_time;
        let table_iids = self.buffer.iids(table);
        let header = |row| {
            let iid = documents.with_entity_id(row, id.as_ref(), &memory, |id| id.iid_in(&table_iids))?;
            let valid_time = interval(row_time(&row_from, row, from.unwrap_or(system_from))?, row_time(&row_to, row, to.unwrap_or(Timestamp::MAX))?)?;
            Ok(EventHeader { position: None, commit_position: 0, iid, system_from, valid_time, op: EventOp::Put })
        };
        let (fields, columns): (Vec<_>, Vec<_>) = array.fields().iter().zip(array.columns())
            .filter(|(field, _)| !matches!(field.name().as_str(), "_valid_from" | "_valid_to"))
            .map(|(field, column)| (Arc::clone(field), Arc::clone(column))).unzip();
        let content = rtdb_columnar::build_struct_array(fields.into(), &columns, array.len(), None)?;
        if create_only {
            // A header error is left to the ordered replay, which reports it after any earlier row's conflict.
            if array.len() > 1
                && let Ok(headers) = (0..array.len()).map(header).collect::<Result<Vec<_>>>()
                && self.insert_batch_is_absent(table, &headers).await?
            {
                return self.buffer.append_put_documents(table, content, headers, documents.source_bytes());
            }
            // Replay in order when the group conflicts, so a later conflict cannot mask an earlier failure.
            for row in 0..array.len() {
                let event = header(row)?;
                if let Some(cursor) = self.scan_insert_intervals(table, [event.iid].into(), event.valid_time, &["_iid"]).await? {
                    require_empty_insert(cursor).await?;
                }
                self.buffer.append_put_documents(table, content.slice(row, 1), vec![event], documents.source_bytes())?;
            }
            return Ok(());
        }
        let headers = (0..array.len()).map(header).collect::<Result<Vec<_>>>()?;
        self.buffer.append_put_documents(table, content, headers, documents.source_bytes())
    }
    async fn check_replay_marker(&self, replay: &ReplaySubmission, observed: Timestamp) -> Result<()> {
        if observed >= replay.not_after() {
            return Err(Anomaly::incorrect("rtdb.node/replay-window-elapsed", "Replay submission reached its exclusive cutoff in the ordered log"));
        }
        if !self.snapshot()?.contains_table(&replay_table()) { return Ok(()); }
        let mut cursor = self.open_query(
            "SELECT original_tx_id, _system_from FROM xt.rtdb_replay_keys FOR VALID_TIME FROM ? TO NULL WHERE _id = ? ORDER BY _system_from DESC LIMIT 1",
            vec![time_value(replay.submitted_at()), Value::Utf8(replay.key().to_owned())],
        ).await?;
        while let Some(batch) = cursor.next_batch().await? {
            let batch = batch.batch();
            if batch.num_rows() == 0 { continue; }
            let id = rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), 0)?;
            let system = rtdb_columnar::read_value(batch.schema().field(1), batch.column(1).as_ref(), 0)?;
            let (Value::I64(id), Value::Timestamp { value, unit: TimeUnit::Microsecond, .. }) = (id, system) else {
                return Err(Anomaly::fault("rtdb.tx/private-replay-marker", "Replay marker has no original transaction key"));
            };
            return Err(duplicate_replay(TransactionKey { tx_id: TxId(id), system_time: Timestamp(value) }));
        }
        Ok(())
    }

    fn write_replay_marker(&mut self, replay: &ReplaySubmission) -> Result<()> {
        let document = StructFields::from([
            ("_id".into(), Value::Utf8(replay.key().to_owned())),
            ("original_tx_id".into(), Value::I64(self.tx_key().tx_id.0)),
        ]);
        self.buffer.put(replay_table(), document, interval(replay.submitted_at(), replay.expires_at())?)
    }

    fn write_result(
        &mut self, result: &TransactionResult, metadata: Option<&UserMetadata>,
        source: Option<SourcePosition>, appended: Option<Timestamp>, observed: Timestamp,
    ) -> Result<()> {
        let key = result.tx_key();
        let error = result.encoded_error()?;
        let bound = error.as_ref().map_or(0, |error| error.as_slice().len()).checked_add(metadata.map(|value| value.value().retained_bytes()).transpose()?.unwrap_or(0)).and_then(|bytes| bytes.checked_add(16_384)).ok_or_else(overflow)?;
        let _reservation = self.context.memory.reserve(bound)?;
        let table = TableRef::new("xt", "txs");
        let error_column = "error".to_owned();
        let metadata_column = "user_metadata".to_owned();
        let metadata_type = metadata.map_or_else(
            || LogicalType::Struct(StructFields::new()).maybe(),
            |metadata| metadata.value().logical_type().maybe(),
        );
        if let Some(metadata) = metadata {
            use crate::values::MetadataErasureUnit;

            let unit = metadata.erasure_unit()?;
            let linked = match &unit {
                Some(MetadataErasureUnit::Table { table, id }) => Some((table.clone(), self.buffer.iids(table).of(id), None)),
                Some(MetadataErasureUnit::Owned { relation, id }) => self.options.user.as_deref()
                    .filter(|owner| !owner.is_empty()).map(|owner| {
                        let id = id.as_ref();
                        let table = relation.table(owner);
                        let iid = id.iid_in(&self.buffer.iids(&table));
                        (table, iid, Some(id))
                    }),
                None => None,
            };
            let mut retained = StructFields::new();
            let keep = match linked {
                Some((table, iid, entity)) if result.committed() => {
                    let mut integer = [0; 8];
                    let handle = match &entity {
                        Some(id) => Some(id.handle_parts(&mut integer)),
                        None => None,
                    };
                    let linked = self.buffer.puts_metadata_unit(&table, iid, handle)?;
                    if linked {
                        let erased_with = retention::metadata_erasure_key_parts(&table, iid, handle);
                        retained.insert(retention::METADATA_ERASURE_UNIT.into(), Value::Utf8(erased_with));
                    }
                    linked
                }
                _ => unit.is_none(),
            };
            if keep {
                let expiry = Timestamp(observed.0.saturating_add(RECEIPT_WINDOW_MICROS));
                retained.insert("_id".into(), Value::I64(key.tx_id.0));
                retained.insert(metadata_column.clone(), metadata.value().clone());
                self.buffer.put(receipts_table(), retained, interval(observed, expiry)?)?;
            }
        }
        let mut document = StructFields::from([
            ("_id".into(), Value::I64(key.tx_id.0)), ("system_time".into(), time_value(key.system_time)),
            ("source_position".into(), source.map_or(Value::Null, |position| Value::I64(position.0))),
            ("source_log_time".into(), appended.map(time_value).unwrap_or(Value::Null)),
            ("receipt_time".into(), time_value(observed)),
            ("committed".into(), Value::Bool(result.committed())),
            (metadata_column.clone(), Value::Null),
            (error_column.clone(), error.map(|error| Value::Transit(error.as_slice().to_vec())).unwrap_or(Value::Null)),
        ]);
        if let Some(sample) = self.decision {
            document.insert("decision_clock".into(), Value::Binary(crate::OrderedClockEvidence {
                observation: sample, slot: self.attempt.clock_slot,
            }.encode().to_vec()));
        }
        self.buffer.put(table.clone(), document, interval(key.system_time, Timestamp::MAX)?)?;
        self.buffer.declare_document_types(&table, [(&error_column, &LogicalType::Scalar(ScalarType::Transit).maybe()), (&metadata_column, &metadata_type)])
    }
}

pub const HISTORICAL_KEYED_TRANSACTION_SQL: &str = "SELECT _id, system_time FROM xt.txs FOR ALL VALID_TIME WHERE committed = true AND system_time = (SELECT k._system_from FROM public.rtdb_idempotency_keys FOR SYSTEM_TIME AS OF ? FOR VALID_TIME FROM ? TO NULL AS k WHERE k._id = ? ORDER BY k._system_from DESC LIMIT 1)";

/// How long, from source-log admission, a receipt answers retries of its identity.
pub const RECEIPT_WINDOW_MICROS: i64 = 3_600_000_000;
fn receipt_bucket(time: Timestamp) -> i64 { time.0.div_euclid(RECEIPT_WINDOW_MICROS) }
fn receipt_id(id: &str, bucket: i64) -> Value { Value::Utf8(format!("{bucket}/{id}")) }

pub fn attempt_marker_document(attempt: &str, fingerprint: [u8; 32]) -> StructFields<Value> {
    StructFields::from([
        ("_id".into(), Value::Utf8(attempt.to_owned())),
        ("fingerprint".into(), Value::Binary(control_order::fingerprint_bytes(&fingerprint))),
    ])
}

fn receipts_table() -> TableRef { TableRef::new("xt", "idempotency_receipts") }

fn db_op_bytes(operation: Option<&DbOp>) -> Result<usize> {
    let encoded = match operation { Some(DbOp::AttachDatabase(value)) => value.encoded_len(), Some(DbOp::DetachDatabase(value)) => value.encoded_len(), None => 0 };
    encoded.checked_mul(4).and_then(|bytes| bytes.checked_add(512)).ok_or_else(overflow)
}

fn admit_sql_syntax(sql: &str, memory: &Arc<MemoryBudget>) -> Result<Arc<MemoryReservation>> {
    memory.reserve(rtdb_sql::statement_syntax_estimate(sql.len()).ok_or_else(overflow)?)
}

/// A mutation planned for one argument row, and what its planning read from the catalog.
#[derive(Clone)]
struct PlannedMutation { options: rtdb_sql::PrepareOptions, lookups: rtdb_plan::CatalogLookups, reads: bool, mutation: rtdb_sql::Mutation, query: Option<PreparedQuery> }

/// Whether a mutation's input may read the transaction's own writes: anything but literal rows and the expressions over
/// them may, and so may an expression that resolves a relation through the catalog.
fn reads_tables(mutation: &rtdb_sql::Mutation) -> bool {
    fn reads(relation: &rtdb_plan::Relation) -> bool {
        use rtdb_plan::RelationNode as N;
        !matches!(relation.node(), N::Values { .. } | N::LiteralPages { .. } | N::ArrowLiteralPages { .. } | N::Project { .. } | N::Extend { .. } | N::Rename { .. } | N::Filter { .. })
            || relation.expressions().into_iter().any(rtdb_expr::requires_pg_catalog)
            || relation.children().into_iter().any(|child| reads(child))
    }
    match mutation {
        rtdb_sql::Mutation::Put { input, .. } | rtdb_sql::Mutation::Patch { input, .. } | rtdb_sql::Mutation::Delete { input, .. }
        | rtdb_sql::Mutation::Erase { input, .. } => reads(input),
        _ => true,
    }
}

async fn execute(input: Arc<rtdb_plan::Relation>, context: Arc<QueryContext>, arguments: Option<BoundArgumentRow<'_>>, syntax: Option<Arc<MemoryReservation>>) -> Result<QueryCursor> {
    check_argument_count(&input, arguments)?;
    let query = PreparedQuery::new_in(input, &context.memory)?;
    run_prepared(query, context, arguments, syntax).await
}
/// Runs `query`, prepared from `input`.
async fn execute_prepared(input: &rtdb_plan::Relation, query: PreparedQuery, context: Arc<QueryContext>, arguments: Option<BoundArgumentRow<'_>>, syntax: Option<Arc<MemoryReservation>>) -> Result<QueryCursor> {
    check_argument_count(input, arguments)?;
    run_prepared(query, context, arguments, syntax).await
}
/// The input of a put, patch, delete or erase, prepared for execution.
pub(super) fn mutation_query(mutation: &rtdb_sql::Mutation, memory: &Arc<MemoryBudget>) -> Result<Option<PreparedQuery>> {
    match mutation {
        rtdb_sql::Mutation::Put { input, .. } | rtdb_sql::Mutation::Patch { input, .. } | rtdb_sql::Mutation::Delete { input, .. }
        | rtdb_sql::Mutation::Erase { input, .. } =>
            PreparedQuery::new_in(Arc::clone(input), memory).map(Some),
        _ => Ok(None),
    }
}
fn check_argument_count(input: &rtdb_plan::Relation, arguments: Option<BoundArgumentRow<'_>>) -> Result<()> {
    let count = input.parameter_count();
    if arguments.is_none() && count != 0 { return Err(Anomaly::incorrect("xtdb.indexer/missing-sql-args", "Arguments list was expected but not provided").with_context("param-count", count.into())); }
    let width = arguments.map_or(0, BoundArgumentRow::width);
    if width != count { return Err(Anomaly::incorrect("xtdb.indexer/incorrect-sql-arg-count", format!("Parameter error: {width} provided, {count} expected")).with_context("param-count", count.into()).with_context("arg-count", width.into())); }
    Ok(())
}
async fn run_prepared(query: PreparedQuery, context: Arc<QueryContext>, arguments: Option<BoundArgumentRow<'_>>, syntax: Option<Arc<MemoryReservation>>) -> Result<QueryCursor> {
    drop(syntax);
    match arguments {
        Some(BoundArgumentRow::Arrow { batch, row, types }) => query.execute_arrow_columns(context, batch.clone(), row, types, None).await,
        Some(BoundArgumentRow::Values { values, .. }) => query.execute_columns(context, values.to_vec()).await,
        None => query.execute_columns(context, Vec::new()).await,
    }
}
async fn require_empty_insert(mut cursor: QueryCursor) -> Result<()> {
    while let Some(batch) = cursor.next_batch().await? {
        if batch.batch().num_rows() != 0 {
            return Err(insert_exists());
        }
    }
    Ok(())
}

fn insert_interval_overlaps(intervals: &BTreeMap<(Iid, Timestamp), Timestamp>, iid: Iid, valid: Interval) -> bool {
    intervals.range((iid, Timestamp::MIN)..(iid, valid.upper())).next_back()
        .is_some_and(|(_, end)| *end > valid.lower())
}

fn insert_exists() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.tx/exists", "Insert overlaps an existing document")
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OwnedPathKind {
    Ordered,
    Search(rtdb_plan::Analyzer),
    Spatial(rtdb_types::SpatialGeometryEncoding),
}

fn invalid_search_path_column() -> Anomaly {
    Anomaly::incorrect("rtdb.owned/search-column", "Owned search requires one stored clear-text UTF-8 column")
}

fn replay_period(from: Option<Timestamp>, to: Option<Timestamp>) -> Result<Interval> {
    let (Some(from), Some(to)) = (from, to) else { return Err(replay_period_unavailable()); };
    interval(from, to)
}

fn replay_period_unavailable() -> Anomaly {
    Anomaly::incorrect("rtdb.owned/restore-validity", "Native replay requires explicit original intervals and an exact declared effect")
}

fn row_layout_scalar_root_layout(documents: &ArrowDocuments) -> bool {
    documents.declared_types().iter().all(|(name, ty)| {
        !matches!(name.as_str(), "_valid_from" | "_valid_to" | ordered_micros::FIELD)
            && match ty {
                LogicalType::Scalar(_) | LogicalType::Null => true,
                LogicalType::Maybe(ty) => matches!(ty.as_ref(), LogicalType::Scalar(_)),
                LogicalType::Union(legs) => legs.iter().all(|leg| matches!(leg,
                    LogicalType::Null | LogicalType::Scalar(ScalarType::Bool | ScalarType::I64 | ScalarType::Utf8))),
                _ => false,
            }
    })
}

fn project_scalar_row_layout(array: &arrow_array::StructArray, positions: &[usize], row: usize) -> Result<ArrayRef> {
    let mut fields = Vec::with_capacity(positions.len());
    let mut columns = Vec::with_capacity(positions.len());
    for &position in positions {
        let source_field = &array.fields()[position];
        let cell = ArrowCell { field: source_field, array: array.column(position).as_ref(), row }.physical()?;
        let ty = cell.logical_type()?;
        let field = rtdb_columnar::to_field(source_field.name(), &ty)?;
        let column = if ty == LogicalType::Null {
            arrow_array::new_null_array(&DataType::Null, 1)
        } else {
            let selected = cell.array.slice(cell.row, 1);
            if selected.nulls().is_none() { selected } else {
                let data = selected.to_data().into_builder().nulls(None).build()
                    .map_err(|error| Anomaly::fault("rtdb.tx/document-schema", error.to_string()))?;
                arrow_array::make_array(data)
            }
        };
        fields.push(Arc::new(field));
        columns.push(column);
    }
    rtdb_columnar::build_struct_array(fields.into(), &columns, 1, None)
}

#[derive(Default)]
struct OwnedPutProjection {
    projection: Option<(Vec<usize>, arrow_array::StructArray)>,
}

impl OwnedPutProjection {
    fn select(
        &mut self, array: &arrow_array::StructArray, positions: Vec<usize>, row: usize,
        mut filled: BTreeMap<&str, Vec<u8>>,
    ) -> Result<arrow_array::ArrayRef> {
        if !filled.is_empty() {
            let mut fields = Vec::with_capacity(positions.len());
            let mut columns: Vec<arrow_array::ArrayRef> = Vec::with_capacity(positions.len());
            for position in positions {
                let field = &array.fields()[position];
                let Some(bytes) = filled.remove(field.name().as_str()) else {
                    fields.push(Arc::clone(field));
                    columns.push(array.column(position).slice(row, 1));
                    continue;
                };
                let end = i32::try_from(bytes.len()).map_err(|_| overflow())?;
                let offsets = arrow_buffer::OffsetBuffer::new(vec![0, end].into());
                let replacement = arrow_array::BinaryArray::new(offsets, arrow_buffer::Buffer::from_vec(bytes), None);
                fields.push(Arc::new(arrow_schema::Field::new(field.name(), arrow_schema::DataType::Binary, false)));
                columns.push(Arc::new(replacement));
            }
            return rtdb_columnar::build_struct_array(fields.into(), &columns, 1, None);
        }
        if positions.len() == array.num_columns() {
            return Ok(Arc::new(if array.len() == 1 { array.clone() } else { array.slice(row, 1) }));
        }
        if let Some((previous, projection)) = &self.projection && previous == &positions {
            return Ok(Arc::new(projection.slice(row, 1)));
        }
        let fields: arrow_schema::Fields = positions.iter().map(|&position| Arc::clone(&array.fields()[position])).collect();
        let columns = positions.iter().map(|&position| Arc::clone(array.column(position))).collect::<Vec<_>>();
        let projection = rtdb_columnar::build_struct_array(fields, &columns, array.len(), None)?.as_struct().clone();
        let selected = Arc::new(projection.slice(row, 1));
        self.projection = Some((positions, projection));
        Ok(selected)
    }
}

fn invalid_shared_column_carrier() -> Anomaly {
    Anomaly::incorrect("rtdb.owned/shared-column-carrier", "Shared-column Root carriers require the installed opaque relation and a complete Binary BFCP2 identity")
}

fn invalid_root_row_carrier() -> Anomaly {
    Anomaly::incorrect("rtdb.owned/root-row-carrier", "Protected Root rows require the installed opaque relation and a complete Binary address")
}

fn require_root_carrier_schema(relation: &OwnedRelation, schema: Option<&rtdb_fold::OwnedSchema>) -> Result<()> {
    if schema.is_some_and(rtdb_fold::OwnedSchema::is_opaque_root_carrier) { return Ok(()); }
    match relation.name() {
        SHARED_COLUMN_CARRIERS => Err(invalid_shared_column_carrier()),
        ROOT_ROW_CARRIERS => Err(invalid_root_row_carrier()),
        _ => Ok(()),
    }
}

fn require_root_carrier_id(relation: &OwnedRelation, id: EntityIdRef<'_>) -> Result<()> {
    match relation.name() {
        SHARED_COLUMN_CARRIERS if !matches!(id, EntityIdRef::Binary(id) if SharedColumnCarrierPrefix::of_identity(id).is_some()) =>
            Err(invalid_shared_column_carrier()),
        ROOT_ROW_CARRIERS if !matches!(id, EntityIdRef::Binary(id) if RootRowCarrier::parse(id).is_some()) =>
            Err(invalid_root_row_carrier()),
        _ => Ok(()),
    }
}

fn validate_owned_schema(schema: &rtdb_fold::OwnedSchema, row: &StructFields<Value>) -> Result<()> {
    schema.validate_row(row)?;
    row.values().try_for_each(validate_owned_decimals)
}

fn validate_world_shadow_row(
    schema: &rtdb_fold::OwnedSchema, row: &StructFields<Value>, id: &EntityId, create_only: bool,
) -> Result<()> {
    use rtdb_fold::{OwnedWorld, WorldShadow};

    if matches!((row.first_key_value(), id),
        (Some((name, Value::Utf8(stored))), EntityId::String(id)) if name == "_id" && stored == id)
        && let Some((name, Value::List(marker))) = row.last_key_value()
        && name == WorldShadow::FIELDS
        && row.len() == marker.len() + 2
        && row.iter().skip(1).take(marker.len()).enumerate().all(|(index, (name, value))| {
            !name.starts_with('_') && marker.view().utf8(index) == Some(name.as_str())
                && matches!(value, Value::Utf8(_) | Value::Binary(_) | Value::Null)
        })
    {
        return schema.validate_world_payload(row);
    }

    let shadow = WorldShadow::from_record(row.clone())?;
    match &shadow {
        WorldShadow::Present(fact) => validate_owned_schema(schema, fact)?,
        WorldShadow::Deleted if create_only => return Err(OwnedWorld::unavailable()),
        WorldShadow::Deleted => (),
    }
    if &shadow.record(id)? != row { return Err(OwnedWorld::unavailable()); }
    Ok(())
}

fn validate_owned_decimals(value: &Value) -> Result<()> {
    match value {
        Value::Decimal(_) => { rtdb_columnar::build_array(&value.logical_type(), std::slice::from_ref(value))?; }
        Value::Struct(fields) => fields.values().try_for_each(validate_owned_decimals)?,
        Value::List(list) => match list.view() {
            rtdb_types::ListView::Values(values) => values.iter().try_for_each(validate_owned_decimals)?,
            rtdb_types::ListView::Numeric(values) => rtdb_columnar::validate_projected_decimals(values.field(), values.array().as_ref())?,
            _ => {}
        },
        _ => {}
    }
    Ok(())
}

fn purge_path_uncovered() -> Anomaly {
    Anomaly::incorrect("rtdb.owned/purge-path-uncovered", "Owned erase is unsupported while the relation has a search or final-state constraint path")
}

fn relation_retired() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/relation-retired", "The owned relation is retired and accepts no write or declaration")
}

fn no_owned_principal() -> Anomaly {
    Anomaly::new(AnomalyCategory::Forbidden, "rtdb.owned/no-owner", "Owned relations require an authenticated principal")
}

fn validate_document_operation(operation: &Operation, owner: Option<&str>) -> Result<()> {
    let put_columns = &["_id", "_fn", "_valid_from", "_valid_to"][..];
    let root_columns = &["_id", "_fn", "_valid_from", "_valid_to", ordered_micros::FIELD][..];
    if let Operation::Public(TxOp::OwnedArrowDocs { relation, documents, .. }) = operation {
        let owner = owner.filter(|owner| !owner.is_empty()).ok_or_else(no_owned_principal)?;
        let permitted = if relation.world().is_some() {
            &["_id", rtdb_fold::WorldShadow::FIELDS][..]
        } else if relation.is_root_data() {
            root_columns
        } else {
            put_columns
        };
        return validate_document_columns(&relation.table(owner), documents.columns(), "insert", permitted);
    }
    if let Operation::Public(TxOp::OwnedInsertDocs { relation, documents, .. } | TxOp::OwnedReplaceDocs { relation, documents, .. }) = operation {
        let owner = owner.filter(|owner| !owner.is_empty()).ok_or_else(no_owned_principal)?;
        let permitted = if relation.world().is_some() {
            &["_id", rtdb_fold::WorldShadow::FIELDS][..]
        } else if relation.is_root_data() {
            root_columns
        } else {
            put_columns
        };
        return validate_document_columns(&relation.table(owner), documents.columns(), "insert", permitted);
    }
    let (table, columns, verb, permitted) = match operation {
        Operation::Public(TxOp::InsertDocs { table, documents, .. }) =>
            (table, documents.columns(), "insert", put_columns),
        Operation::Public(TxOp::WriteArrowDocs { table, documents, write: ArrowDocumentWrite::Insert, .. }) =>
            (table, documents.columns(), "insert", put_columns),
        Operation::Public(TxOp::PutDocs { table, documents, .. }) =>
            (table, documents.columns(), "put", put_columns),
        Operation::Public(TxOp::PutArrowDocs { table, documents } | TxOp::WriteArrowDocs { table, documents, write: ArrowDocumentWrite::Put, .. }) =>
            (table, documents.columns(), "put", put_columns),
        Operation::Public(TxOp::PatchDocs { table, documents, .. }) =>
            (table, documents.columns(), "patch", &["_id", "_fn"][..]),
        Operation::Public(TxOp::WriteArrowDocs { table, documents, write: ArrowDocumentWrite::Patch, .. }) =>
            (table, documents.columns(), "patch", &["_id", "_fn"][..]),
        _ => return Ok(()),
    };
    check_table(table)?;
    validate_document_columns(table, columns, verb, permitted)
}

fn validate_document_columns(table: &TableRef, columns: &[String], verb: &str, permitted: &[&str]) -> Result<()> {
    let forbidden: Vec<_> = columns.iter().map(String::as_str)
        .filter(|name| name.starts_with('_') && !permitted.contains(name)).collect();
    if forbidden.is_empty() { return Ok(()); }
    Err(Anomaly::incorrect("xtdb/forbidden-columns", format!("Cannot {verb} documents with columns: [{}]", forbidden.join(", ")))
        .with_transit_context("table", &T::table_ref(table))?
        .with_context("forbidden-cols", serde_json::json!(forbidden)))
}

fn check_writer_table(table: &TableRef) -> Result<()> {
    if is_replay_table(table) || *table == receipts_table() || is_bounded_receipts_table(table) || footprint_grant_state::is_ss8_system_table(table) || TableRef::owned_schema(&table.schema) {
        check_table(table)?;
    }
    Ok(())
}

fn check_table(table: &TableRef) -> Result<()> {
    if is_reserved_write_schema(&table.schema) {
        return Err(Anomaly::incorrect("xtdb/forbidden-table", format!("Cannot write to table: {}", table_name(table)))
            .with_context("table", transit::to_json_value(&T::table_ref(table))?));
    }
    Ok(())
}
fn interval(from: Timestamp, to: Timestamp) -> Result<Interval> {
    if from >= to {
        return Err(Anomaly::incorrect("xtdb.indexer/invalid-valid-times", "Invalid valid times")
            .with_context("valid-from", transit::to_json_value(&T::instant(from.into())?)?)
            .with_context("valid-to", transit::to_json_value(&T::instant(to.into())?)?));
    }
    Interval::new(from, to)
}
fn lifetime_uncovered() -> Anomaly {
    Anomaly::incorrect("rtdb.owned/lifetime-uncovered", "Acceptance-lifetime relations admit only immutable creation and present point reads")
}

#[derive(Clone, Copy)]
enum DocumentWrite<'a> { Insert, Put, Owned { relation: &'a rtdb_types::OwnedRelation, owner: &'a str, create_only: bool } }

#[derive(Clone, Copy)]
enum MutationKind { Put, Delete, Erase }

fn mutation_put_batch(page: &OwnedBatch, system_time: Timestamp, memory: &Arc<MemoryBudget>) -> Result<Option<OwnedBatch>> {
    assemble_mutation_put_batch(page.batch(), &[], true, system_time, memory)
}

fn scalar_mutation_put_field(field: &arrow_schema::Field) -> bool {
    plain_scalar_field(field) && !matches!(field.data_type(), DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64)
}

fn mutation_put_headers(batch: &RecordBatch, system_time: Timestamp) -> Result<impl Iterator<Item = Result<EventHeader>> + '_> {
    let iid = mutation_column(batch, "_iid")?;
    let from = mutation_column(batch, "_valid_from")?;
    let to = mutation_column(batch, "_valid_to")?;
    Ok((0..batch.num_rows()).map(move |row| {
        Ok(EventHeader { position: None,
            commit_position: 0,
            iid: iid.iid(row)?, system_from: system_time,
            valid_time: interval(from.time(row, system_time)?, to.time(row, Timestamp::MAX)?)?, op: EventOp::Put,
        })
    }))
}

fn mutation_put_batches(
    batch: &RecordBatch, rest: &[OwnedBatch], system_time: Timestamp, memory: &Arc<MemoryBudget>,
) -> Result<Option<OwnedBatch>> {
    assemble_mutation_put_batch(batch, rest, false, system_time, memory)
}

fn assemble_mutation_put_batch(
    batch: &RecordBatch, rest: &[OwnedBatch], funded_page: bool, system_time: Timestamp, memory: &Arc<MemoryBudget>,
) -> Result<Option<OwnedBatch>> {
    let Some((index, _)) = batch.schema_ref().column_with_name("doc") else { return Ok(None); };
    let Some(content) = batch.column(index).as_struct_opt() else { return Ok(None); };
    if content.is_empty() || content.null_count() != 0 { return Ok(None); }
    let scalar = content.fields().iter().all(|field| scalar_mutation_put_field(field));
    if !scalar && !rest.is_empty() { return Ok(None); }
    // A nullable field stores the scalar leg before null. When a later write adds a different type,
    // a null seen before the first scalar must still take its position in the transaction's union.
    if scalar && content.columns().iter().any(|array| array.is_null(0) && array.null_count() != array.len()) {
        return Ok(None);
    }

    let first_headers = mutation_put_headers(batch, system_time)?;
    let rows = rest.iter().try_fold(batch.num_rows(), |rows, page| {
        rows.checked_add(page.batch().num_rows()).ok_or_else(overflow)
    })?;
    let bound = content.fields().iter().try_fold(4096usize, |bytes, field| {
        bytes.checked_add(field.size().checked_mul(4).ok_or_else(overflow)?).ok_or_else(overflow)
    })?.checked_add(rtdb_index::IndexBatch::header_bytes(rows)?).ok_or_else(overflow)?;
    let _scratch = memory.reserve(bound)?;
    let mut headers = Vec::with_capacity(rows);
    let header_pages = std::iter::once(Ok(first_headers)).chain(
        rest.iter().map(|page| mutation_put_headers(page.batch(), system_time)),
    );
    for page in header_pages {
        for header in page? {
            // The row path orders header errors against admission of earlier documents.
            let Ok(header) = header else { return Ok(None); };
            headers.push(header);
        }
    }
    if !scalar {
        let content = RecordBatch::from(content.clone());
        let Some(documents) = ArrowDocuments::from_canonical_ingest(&content, IngestMode::Mutation, memory)? else { return Ok(None); };
        return rtdb_format::data::owned_put_batch(Arc::new(documents.array().clone()), &headers, None, memory).map(Some);
    }
    if funded_page {
        let Some(documents) = ArrowDocuments::from_scalar_mutation_page(content, memory)? else { return Ok(None); };
        return rtdb_format::data::funded_put_batch(Arc::new(documents.array().clone()), &headers, memory).map(Some);
    }
    let documents = || {
        std::iter::once(content).chain(rest.iter().map(move |page| page.batch().column(index).as_struct()))
    };
    let source_list_bytes = rest.len().checked_mul(2 * std::mem::size_of::<&dyn Array>()).ok_or_else(overflow)?;
    let copy_bound = documents().flat_map(|document| document.columns()).try_fold(
        rows.checked_mul(64).and_then(|bytes| bytes.checked_add(4096))
            .and_then(|bytes| bytes.checked_add(source_list_bytes)).ok_or_else(overflow)?,
        |bytes, array| bytes.checked_add(array.get_array_memory_size().checked_mul(4).ok_or_else(overflow)?).ok_or_else(overflow),
    )?;
    let _copy = memory.reserve(copy_bound)?;
    let mut cells = Vec::with_capacity(rows);
    for (source, document) in documents().enumerate() {
        cells.extend((0..document.len()).map(|row| Some((source, row))));
    }
    let mut sources = Vec::new();
    let columns = content.columns().iter().enumerate().map(|(column, array)| {
        if rest.is_empty() {
            return rtdb_columnar::copy_nullable_cells(&[array.as_ref()], &cells);
        }
        sources.clear();
        sources.extend(documents().map(|document| document.column(column).as_ref()));
        rtdb_columnar::copy_nullable_cells(&sources, &cells)
    }).collect::<Result<Vec<_>>>()?;
    let schema = Arc::new(Schema::new(content.fields().clone()));
    let content = RecordBatch::try_new(schema, columns).map_err(|error| Anomaly::fault("rtdb.tx/mutation-schema", error.to_string()))?;
    let Some(documents) = ArrowDocuments::from_record_batch(&content, memory)? else { return Ok(None); };
    rtdb_format::data::owned_put_batch(Arc::new(documents.array().clone()), &headers, None, memory).map(Some)
}

fn mutation_document(array: &dyn Array, row: usize) -> Option<(&arrow_array::StructArray, usize)> {
    if let Some(document) = array.as_struct_opt() {
        return document.is_valid(row).then_some((document, row));
    }
    let union = array.as_any().downcast_ref::<arrow_array::UnionArray>()?;
    mutation_document(union.child(union.type_id(row)).as_ref(), union.value_offset(row))
}

fn mutation_document_run(array: &dyn Array, start: usize, document: &arrow_array::StructArray) -> usize {
    (start + 1..array.len()).find(|&row| {
        !mutation_document(array, row).is_some_and(|(next, _)| std::ptr::eq(next, document))
    }).unwrap_or(array.len())
}

fn alternating_document_run(array: &dyn Array, start: usize, document: &arrow_array::StructArray) -> usize {
    (start..array.len()).find(|&row| {
        let Some((source, _)) = mutation_document(array, row) else { return true; };
        source.fields() != document.fields()
            || row + 1 < array.len() && mutation_document(array, row + 1).is_some_and(|(next, _)| std::ptr::eq(next, source))
    }).unwrap_or(array.len())
}

struct MutationPut<'a> {
    document: &'a arrow_array::StructArray,
    row: usize,
    header: EventHeader,
}

impl rtdb_format::data::EncodedEvent for MutationPut<'_> {
    fn header(&self) -> EventHeader { self.header }
    fn recency(&self) -> Option<Timestamp> { None }
    fn put_within(&self, fields: &StructFields<LogicalType>) -> bool {
        self.document.fields().iter().all(|field| fields.contains_key(field.name()))
    }
    fn put_cell(&self, name: &str, ty: &LogicalType) -> Result<std::borrow::Cow<'_, Value>> {
        let Some(index) = self.document.fields().iter().position(|field| field.name() == name) else {
            return Ok(std::borrow::Cow::Owned(match ty { LogicalType::Nothing => Value::Undefined, _ => Value::Null }));
        };
        let field = &self.document.fields()[index];
        let value = match rtdb_columnar::from_field(field)? {
            LogicalType::Nothing => Value::Undefined,
            stored => rtdb_columnar::read_value_as(&stored, field, self.document.column(index).as_ref(), self.row)?,
        };
        Ok(std::borrow::Cow::Owned(value))
    }
    fn put_column(&self, name: &str) -> Option<rtdb_format::data::PutColumn<'_>> {
        use rtdb_format::data::PutColumn;
        Some(match self.document.fields().iter().position(|field| field.name() == name) {
            Some(index) => PutColumn::Stored(&self.document.fields()[index], self.document.column(index).as_ref(), self.row),
            None => PutColumn::Absent,
        })
    }
}

fn mutation_layout_batch(
    input: &dyn Array, read_header: impl Fn(usize) -> Result<EventHeader>, memory: &Arc<MemoryBudget>,
) -> Result<Option<(OwnedBatch, StructFields<LogicalType>)>> {
    let Some((first, _)) = mutation_document(input, 0) else { return Ok(None); };
    if (1..input.len()).all(|row| mutation_document(input, row).is_some_and(|(source, _)| source.fields() == first.fields())) {
        return Ok(None);
    }

    let bound = input.len().checked_mul(256).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(overflow)?;
    let mut scratch = memory.reserve(bound)?;
    let mut puts = Vec::with_capacity(input.len());
    let mut layouts = std::collections::HashSet::new();
    let mut declared = StructFields::<LogicalType>::new();
    let mut observed: Option<StructFields<LogicalType>> = None;
    for position in 0..input.len() {
        let Some((document, row)) = mutation_document(input, position) else { return Ok(None); };
        let header = read_header(position)?;
        if layouts.insert(document.fields()) {
            let lease = Arc::get_mut(&mut scratch).expect("The put selection owns its layouts");
            let bytes = document.fields().iter().try_fold(lease.bytes(), |bytes, field| {
                bytes.checked_add(field.size().checked_mul(16).ok_or_else(overflow)?).ok_or_else(overflow)
            })?;
            lease.grow_to(bytes)?;
            let fields = document.fields().iter().map(|field| {
                Ok((field.name().clone(), rtdb_columnar::from_field(field)?))
            }).collect::<Result<StructFields<_>>>()?;
            for (name, ty) in fields.iter() {
                let ty = declared.get(name).map_or_else(|| ty.clone(), |old| old.join(ty));
                declared.insert(name.clone(), ty);
            }
            observed = Some(match observed {
                Some(previous) => rtdb_index::merge_column_types(&previous, &fields),
                None => fields,
            });
        }
        puts.push(MutationPut { document, row, header });
    }
    let batch = rtdb_format::data::owned_event_batch(&puts, observed, true, memory)?;
    Ok(Some((batch, declared)))
}

fn interleave_slot_bytes(ty: &DataType) -> Result<usize> {
    let children = match ty {
        DataType::Struct(fields) => fields.iter().try_fold(0usize, |bytes, field| {
            bytes.checked_add(interleave_slot_bytes(field.data_type())?).ok_or_else(overflow)
        })?,
        DataType::Union(fields, _) => fields.iter().try_fold(0usize, |bytes, (_, field)| {
            bytes.checked_add(interleave_slot_bytes(field.data_type())?).ok_or_else(overflow)
        })?,
        DataType::List(field) | DataType::LargeList(field) | DataType::ListView(field)
        | DataType::LargeListView(field) | DataType::Map(field, _) => interleave_slot_bytes(field.data_type())?,
        DataType::FixedSizeList(field, width) => interleave_slot_bytes(field.data_type())?
            .checked_mul(usize::try_from(*width).map_err(|_| overflow())?).ok_or_else(overflow)?,
        DataType::RunEndEncoded(ends, values) => interleave_slot_bytes(ends.data_type())?
            .checked_add(interleave_slot_bytes(values.data_type())?).ok_or_else(overflow)?,
        DataType::FixedSizeBinary(width) => usize::try_from(*width).map_err(|_| overflow())?,
        ty => ty.primitive_width().unwrap_or_default(),
    };
    children.checked_add(32).ok_or_else(overflow)
}

fn interleave_offsets<O: arrow_buffer::ArrowNativeType>(offsets: &[O], row: usize) -> std::ops::Range<usize> {
    offsets[row].as_usize()..offsets[row + 1].as_usize()
}

fn interleave_cell_payload(array: &dyn Array, row: usize) -> Result<usize> {
    use arrow_array::types::{Int16Type, Int32Type, Int64Type};
    use arrow_schema::UnionMode;

    let payload = |array: &dyn Array, mut rows: std::ops::Range<usize>, initial| {
        if array.data_type().primitive_width().is_some() || matches!(array.data_type(),
            DataType::Null | DataType::Boolean | DataType::FixedSizeBinary(_) | DataType::Dictionary(..)
            | DataType::Utf8View | DataType::BinaryView) {
            return Ok(initial);
        }
        rows.try_fold(initial, |bytes: usize, row| {
            bytes.checked_add(interleave_cell_payload(array, row)?).ok_or_else(overflow)
        })
    };
    let list = |values: &dyn Array, rows: std::ops::Range<usize>| {
        let bytes = interleave_slot_bytes(values.data_type())?.checked_mul(rows.len()).ok_or_else(overflow)?;
        payload(values, rows, bytes)
    };
    // Arrow interleave can copy variable-width payload under a null mask.
    match array.data_type() {
        DataType::Utf8 => Ok(interleave_offsets(array.as_string::<i32>().value_offsets(), row).len()),
        DataType::LargeUtf8 => Ok(interleave_offsets(array.as_string::<i64>().value_offsets(), row).len()),
        DataType::Binary => Ok(interleave_offsets(array.as_binary::<i32>().value_offsets(), row).len()),
        DataType::LargeBinary => Ok(interleave_offsets(array.as_binary::<i64>().value_offsets(), row).len()),
        DataType::Struct(_) => array.as_struct().columns().iter().try_fold(0usize, |bytes, column| {
            bytes.checked_add(interleave_cell_payload(column.as_ref(), row)?).ok_or_else(overflow)
        }),
        DataType::List(_) => {
            let array = array.as_list::<i32>();
            list(array.values().as_ref(), interleave_offsets(array.value_offsets(), row))
        }
        DataType::LargeList(_) => {
            let array = array.as_list::<i64>();
            list(array.values().as_ref(), interleave_offsets(array.value_offsets(), row))
        }
        DataType::ListView(_) => {
            let array = array.as_list_view::<i32>();
            let start = array.value_offset(row) as usize;
            let end = start.checked_add(array.value_size(row) as usize).ok_or_else(overflow)?;
            list(array.values().as_ref(), start..end)
        }
        DataType::LargeListView(_) => {
            let array = array.as_list_view::<i64>();
            let start = array.value_offset(row) as usize;
            let end = start.checked_add(array.value_size(row) as usize).ok_or_else(overflow)?;
            list(array.values().as_ref(), start..end)
        }
        DataType::FixedSizeList(_, width) => {
            let array = array.as_fixed_size_list();
            let start = array.value_offset(row) as usize;
            let end = start.checked_add(*width as usize).ok_or_else(overflow)?;
            payload(array.values().as_ref(), start..end, 0)
        }
        DataType::Map(..) => {
            let array = array.as_map();
            list(array.entries(), interleave_offsets(array.value_offsets(), row))
        }
        DataType::Union(_, UnionMode::Dense) => {
            let array = array.as_union();
            interleave_cell_payload(array.child(array.type_id(row)).as_ref(), array.value_offset(row))
        }
        DataType::Union(fields, UnionMode::Sparse) => {
            let array = array.as_union();
            fields.iter().try_fold(0usize, |bytes, (id, _)| {
                bytes.checked_add(interleave_cell_payload(array.child(id).as_ref(), array.value_offset(row))?).ok_or_else(overflow)
            })
        }
        DataType::RunEndEncoded(ends, _) => {
            let (values, index) = match ends.data_type() {
                DataType::Int16 => { let array = array.as_run::<Int16Type>(); (array.values(), array.get_physical_index(row)) }
                DataType::Int32 => { let array = array.as_run::<Int32Type>(); (array.values(), array.get_physical_index(row)) }
                DataType::Int64 => { let array = array.as_run::<Int64Type>(); (array.values(), array.get_physical_index(row)) }
                _ => unreachable!("Arrow run ends are signed integers"),
            };
            interleave_cell_payload(values.as_ref(), index)
        }
        _ => Ok(0),
    }
}

fn mutation_run_batch(
    input: &dyn Array, document: &arrow_array::StructArray, rows: std::ops::Range<usize>,
    read_header: impl Fn(usize) -> Result<EventHeader>, memory: &Arc<MemoryBudget>,
) -> Result<Option<OwnedBatch>> {
    let _headers = memory.reserve(rtdb_index::IndexBatch::header_bytes(rows.len())?)?;
    let mut headers = Vec::with_capacity(rows.len());
    for row in rows.clone() {
        // Invalid later headers must be ordered against the earlier rows' admission.
        let Ok(header) = read_header(row) else { return Ok(None); };
        headers.push(header);
    }
    let locate = |row| mutation_document(input, row).expect("A document run has a struct at every position");
    let (_, first) = locate(rows.start);
    let same_source = rows.clone().all(|row| std::ptr::eq(locate(row).0, document));
    if rows.clone().enumerate().all(|(position, row)| {
        let (source, offset) = locate(row);
        std::ptr::eq(source, document) && offset == first + position
    }) {
        return rtdb_format::data::funded_put_batch(
            Arc::new(document.slice(first, rows.len())), &headers, memory,
        ).map(Some);
    }
    let (content, _copy) = if same_source {
        let field = arrow_schema::Field::new("doc", document.data_type().clone(), false);
        let bound = rows.clone().try_fold(4096usize, |bytes, row| {
            rtdb_columnar::estimate_event_copy_cell_bytes(&field, document, locate(row).1)?
                .checked_mul(4).and_then(|cell| bytes.checked_add(cell)).ok_or_else(overflow)
        })?;
        let copy = memory.reserve(bound)?;
        let picks = rows.map(|row| Some((0, locate(row).1))).collect::<Vec<_>>();
        (rtdb_columnar::copy_event_cells(&[document], &picks)?, copy)
    } else {
        let inventory = rows.len().checked_mul(128).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(overflow)?;
        let mut inventory = memory.reserve(inventory)?;
        let mut sources = Vec::<&dyn Array>::new();
        let mut slots = std::collections::HashMap::new();
        let mut picks = Vec::with_capacity(rows.len());
        for row in rows {
            let (source, offset) = locate(row);
            let entry = slots.entry(std::ptr::from_ref(source));
            let slot = match entry {
                std::collections::hash_map::Entry::Occupied(slot) => *slot.get(),
                std::collections::hash_map::Entry::Vacant(slot) => {
                    let source_bytes = source.get_array_memory_size();
                    // A single put of a larger retained array can compact its masked payload cells.
                    if source_bytes > 4096 { return Ok(None); }
                    // Arrow interleave can rebuild the full source dictionaries.
                    let lease = Arc::get_mut(&mut inventory).expect("The mutation gather owns its source inventory");
                    lease.grow_to(source_bytes.checked_mul(4).and_then(|bytes| lease.bytes().checked_add(bytes)).ok_or_else(overflow)?)?;
                    let index = sources.len();
                    sources.push(source);
                    *slot.insert(index)
                }
            };
            picks.push((slot, offset));
        }
        let slots_bytes = interleave_slot_bytes(document.data_type())?.checked_mul(picks.len()).ok_or_else(overflow)?;
        let payload = picks.iter().try_fold(slots_bytes, |bytes, &(source, offset)| {
            bytes.checked_add(interleave_cell_payload(sources[source], offset)?).ok_or_else(overflow)
        })?;
        let copy = memory.reserve(payload.checked_mul(4).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(overflow)?)?;
        let Ok(array) = arrow_select::interleave::interleave(&sources, &picks) else { return Ok(None); };
        (array, copy)
    };
    rtdb_format::data::owned_put_batch(content, &headers, None, memory).map(Some)
}

/// A put's output with the `_iid` its rows' document `_id`s have in their table: SQL derives no iid, the resolver does.
fn with_put_iids(page: &OwnedBatch, iids: &rtdb_types::TableIids, memory: &Arc<MemoryBudget>) -> Result<(OwnedBatch, Arc<MemoryReservation>)> {
    let batch = page.batch();
    let rows = batch.num_rows();
    let charge = memory.reserve(rows.checked_mul(std::mem::size_of::<Iid>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(overflow)?)?;
    let documents = batch.column_by_name("doc")
        .ok_or_else(|| Anomaly::fault("rtdb.tx/mutation-document", "Put mutation has no document column"))?;
    let mut derived = arrow_array::builder::FixedSizeBinaryBuilder::with_capacity(rows, 16);
    for row in 0..rows {
        derived.append_value(put_iid(documents.as_ref(), iids, row)?.0)
            .map_err(|error| Anomaly::fault("rtdb.tx/mutation-schema", error.to_string()))?;
    }
    let schema = batch.schema_ref();
    let mut fields = schema.fields().to_vec();
    fields.push(Arc::new(arrow_schema::Field::new("_iid", DataType::FixedSizeBinary(16), false)));
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(derived.finish()));
    let batch = RecordBatch::try_new(Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())), columns)
        .map_err(|error| Anomaly::fault("rtdb.tx/mutation-schema", error.to_string()))?;
    Ok((page.with_retained_buffers(batch), charge))
}

fn put_iid(documents: &dyn Array, iids: &rtdb_types::TableIids, row: usize) -> Result<Iid> {
    let (document, offset) = mutation_document(documents, row)
        .ok_or_else(|| Anomaly::fault("rtdb.tx/mutation-document", "Put mutation has no document"))?;
    let index = document.fields().iter().position(|field| field.name() == "_id")
        .ok_or_else(|| Anomaly::invalid_entity_id("A put document has no _id"))?;
    let field = &document.fields()[index];
    let id = rtdb_columnar::read_value_as(&rtdb_columnar::from_field(field)?, field, document.column(index).as_ref(), offset)?;
    Ok(iids.of(&id.entity_id()?))
}

fn mutation_column<'a>(batch: &'a RecordBatch, name: &str) -> Result<OutputColumn<'a>> {
    let schema = batch.schema_ref();
    let index = schema.index_of(name).map_err(|error| Anomaly::fault("rtdb.tx/mutation-schema", error.to_string()))?;
    OutputColumn::new(schema.field(index), batch.column(index).as_ref())
}

fn stage_mutation_tombstones(
    buffer: &mut TransactionBuffer, table: &TableRef, batch: &RecordBatch, kind: MutationKind,
    system_time: Timestamp, memory: &Arc<MemoryBudget>,
) -> Result<()> {
    if !table.is_owned_event_data() && let Ok(Some(())) = mutation_tombstone_batch(batch, kind, system_time, memory)
        .and_then(|page| page.map(|page| buffer.append_batch(table, page)).transpose())
    {
        return Ok(());
    }
    // Row staging can fail on an earlier row than a whole-page validation or reservation.
    mutation_events(batch, kind, system_time, |event| buffer.append_to(table, event).map(drop))
}

fn mutation_tombstone_batch(
    batch: &RecordBatch, kind: MutationKind, system_time: Timestamp, memory: &Arc<MemoryBudget>,
) -> Result<Option<OwnedBatch>> {
    if batch.num_rows() == 0 { return Ok(None); }
    let OutputColumn::Iids(iids) = mutation_column(batch, "_iid")? else { return Ok(None); };
    let times = match kind {
        MutationKind::Delete => {
            let from = mutation_column(batch, "_valid_from")?;
            let to = mutation_column(batch, "_valid_to")?;
            if !matches!((&from, &to), (OutputColumn::Times(_), OutputColumn::Times(_))) { return Ok(None); }
            Some((from, to))
        }
        MutationKind::Erase => None,
        MutationKind::Put => return Ok(None),
    };
    let intervals = times.map(|(from, to)| {
        (0..batch.num_rows()).map(move |row| interval(from.time(row, system_time)?, to.time(row, Timestamp::MAX)?))
    });
    rtdb_format::data::owned_tombstone_batch(iids, system_time, intervals, memory).map(Some)
}

/// The events one batch of a mutation's output writes, in its row order.
fn mutation_events(batch: &RecordBatch, kind: MutationKind, system_time: Timestamp, mut append: impl FnMut(StoredEvent) -> Result<()>) -> Result<()> {
    let column = |name| mutation_column(batch, name);
    let iids = column("_iid")?;
    let times = match kind { MutationKind::Erase => None, _ => Some((column("_valid_from")?, column("_valid_to")?)) };
    let documents = match kind { MutationKind::Put => Some(column("doc")?), _ => None };
    for row in 0..batch.num_rows() {
        let iid = iids.iid(row)?;
        let valid_time = match &times { None => Interval::ALL, Some((from, to)) => interval(from.time(row, system_time)?, to.time(row, Timestamp::MAX)?)? };
        let operation = match (&documents, kind) {
            (Some(documents), _) => match documents.read(row)? { Value::Struct(document) => StoredOperation::Put(document), _ => return Err(Anomaly::fault("rtdb.tx/mutation-document", "Put mutation has no document")) },
            (None, MutationKind::Delete) => StoredOperation::Delete,
            (None, _) => StoredOperation::Erase,
        };
        append(StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid, system_from: system_time, valid_time, operation, recency: None })?;
    }
    Ok(())
}

/// One column of a mutation's output, read through its typed array where its layout is the one the event field takes,
/// and cell by cell as `read_value` reads it otherwise.
enum OutputColumn<'a> {
    Iids(&'a arrow_array::FixedSizeBinaryArray),
    Times(&'a arrow_array::TimestampMicrosecondArray),
    Struct { array: &'a arrow_array::StructArray, children: Vec<(&'a String, Option<(LogicalType, &'a arrow_schema::Field)>)> },
    Cells(rtdb_columnar::ColumnReader<'a>, &'a dyn arrow_array::Array),
}

impl<'a> OutputColumn<'a> {
    fn new(field: &'a arrow_schema::Field, array: &'a dyn arrow_array::Array) -> Result<Self> {
        use arrow_schema::DataType;
        let reader = rtdb_columnar::ColumnReader::new(field)?;
        let logical = match reader.logical() { LogicalType::Maybe(inner) => inner.as_ref(), logical => logical };
        let any = array.as_any();
        Ok(match (logical, field.data_type()) {
            (LogicalType::Scalar(ScalarType::FixedSizeBinary(16)), DataType::FixedSizeBinary(16)) => match any.downcast_ref() { Some(array) => Self::Iids(array), None => Self::Cells(reader, array) },
            (LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some(_) }), DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, _)) => match any.downcast_ref() { Some(array) => Self::Times(array), None => Self::Cells(reader, array) },
            (LogicalType::Struct(types), DataType::Struct(fields)) => {
                let children = fields.iter().map(|child| match types.get(child.name()) {
                    Some(LogicalType::Nothing) => Some((child.name(), None)),
                    Some(logical) => Some((child.name(), Some((logical.clone(), child.as_ref())))),
                    None => None,
                }).collect::<Option<Vec<_>>>();
                match (children, any.downcast_ref::<arrow_array::StructArray>()) { (Some(children), Some(structs)) => Self::Struct { array: structs, children }, _ => Self::Cells(reader, array) }
            }
            _ => Self::Cells(reader, array),
        })
    }
    fn read(&self, row: usize) -> Result<Value> {
        match self {
            Self::Struct { array, children } => {
                if row >= array.len() { return Err(Anomaly::incorrect("rtdb/row-index", "Cell index exceeds array length")); }
                if array.is_null(row) { return Ok(Value::Null); }
                let mut values = StructFields::new();
                for (index, (name, child)) in children.iter().enumerate() {
                    let value = match child { None => Value::Undefined, Some((logical, field)) => rtdb_columnar::read_value_as(logical, field, array.column(index).as_ref(), row)? };
                    values.insert((*name).clone(), value);
                }
                Ok(Value::Struct(values))
            }
            // A Null-typed column (all of its cells null) has the bottom logical type, which the reader refuses to read.
            Self::Cells(_, array) if array.data_type() == &arrow_schema::DataType::Null => Ok(Value::Null),
            Self::Cells(reader, array) => reader.read(*array, row),
            Self::Iids(array) => Ok(if array.is_null(row) { Value::Null } else { Value::FixedSizeBinary(array.value(row).to_vec()) }),
            Self::Times(array) => Ok(if array.is_null(row) { Value::Null } else { time_value(Timestamp(array.value(row))) }),
        }
    }
    fn iid(&self, row: usize) -> Result<Iid> {
        let invalid = || Anomaly::invalid_entity_id("Mutation IID is null or invalid");
        match self {
            Self::Iids(array) => if array.is_null(row) { Err(invalid()) } else { Iid::from_slice(array.value(row)) },
            column => match column.read(row)? { Value::FixedSizeBinary(bytes) => Iid::from_slice(&bytes), _ => Err(invalid()) },
        }
    }
    fn time(&self, row: usize, fallback: Timestamp) -> Result<Timestamp> {
        match self {
            Self::Times(array) => Ok(if array.is_null(row) { fallback } else { Timestamp(array.value(row)) }),
            column => timestamp(&column.read(row)?, fallback),
        }
    }
}

fn timestamp(value: &Value, fallback: Timestamp) -> Result<Timestamp> {
    match value { Value::Null | Value::Undefined => Ok(fallback), Value::Timestamp { value, unit: TimeUnit::Microsecond, timezone: Some(_) } => Ok(Timestamp(*value)), _ => Err(Anomaly::fault("xtdb/invalid-timestamp-col-type", "Invalid timestamp col type")) }
}
fn time_value(time: Timestamp) -> Value { Value::Timestamp { value: time.0, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) } }
fn tx_key_context(key: TransactionKey) -> Result<serde_json::Value> {
    transit::to_json_value(&T::Tagged { tag: "xtdb/tx-key".into(), representation: Box::new(T::Map(vec![
        (T::Keyword("tx-id".into()), T::Integer(key.tx_id.0)),
        (T::Keyword("system-time".into()), T::instant(key.system_time.into())?),
    ])) })
}

/// A batch's transaction id is the log position reserved for it.
pub fn tx_id(at: Pos) -> Result<TxId> { i64::try_from(at.0).map(TxId).map_err(|_| overflow()) }

fn overflow() -> Anomaly { Anomaly::fault("rtdb.tx/overflow", "Transaction position or allocation exceeded its range") }

/// Only a completed evaluation that cannot show the range unchanged is a stale-range conflict.
fn require_unchanged_range(verified: Result<bool>) -> Result<()> {
    if verified? { return Ok(()); }
    Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/stale-range", "The observed owned relation changed before ordering"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_world_shadow_validation_preserves_presence_and_checked_errors() -> Result<()> {
        use rtdb_fold::{OwnedSchema, OwnedWorld, WorldShadow};

        let schema = OwnedSchema::from_json(br#"{"fields":[
            {"name":"note","type":{"kind":"utf8"},"optional":true,"nullable":false},
            {"name":"label","type":{"kind":"utf8"},"optional":false,"nullable":true},
            {"name":"payload","type":{"kind":"binary"},"optional":false,"nullable":false},
            {"name":"score","type":{"kind":"f64"},"optional":true,"nullable":false}
        ]}"#)?;
        let id = EntityId::String("world-column/slot".into());
        let mut fact = StructFields::from([
            ("_id".into(), id.as_value()),
            ("payload".into(), Value::Binary(vec![0xa5; 4096])),
            ("label".into(), Value::Null),
        ]);
        let row = WorldShadow::Present(fact.clone()).record(&id)?;
        assert_eq!(WorldShadow::Present(fact.clone()).record(&EntityId::Binary(b"world-column/slot".to_vec())).unwrap_err(),
            OwnedWorld::unavailable());
        validate_world_shadow_row(&schema, &row, &id, false)?;
        assert_eq!(row.keys().map(String::as_str).collect::<Vec<_>>(), ["_id", "payload", "label", WorldShadow::FIELDS]);
        assert_eq!(row.get("label"), Some(&Value::Null));

        let names = arrow_array::StringArray::from(vec!["payload", "label"]);
        let packed_names = rtdb_types::ListValue::from_scalar_arrow(
            Arc::new(arrow_schema::Field::new("item", DataType::Utf8, false)), Arc::new(names),
        ).unwrap();
        let mut packed = row.clone();
        packed.insert(WorldShadow::FIELDS.into(), Value::List(packed_names));
        validate_world_shadow_row(&schema, &packed, &id, false)?;
        packed.swap_indices(1, 2);
        validate_world_shadow_row(&schema, &packed, &id, false)?;

        fact.insert("note".into(), Value::Utf8("café".into()));
        validate_world_shadow_row(&schema, &WorldShadow::Present(fact.clone()).record(&id)?, &id, true)?;
        let mut nan = fact.clone();
        nan.insert("score".into(), Value::F64(f64::NAN));
        let nan = WorldShadow::Present(nan).record(&id)?;
        assert_eq!(validate_world_shadow_row(&schema, &nan, &id, false).unwrap_err(), OwnedWorld::unavailable());
        fact.remove("label");
        let missing = WorldShadow::Present(fact.clone()).record(&id)?;
        assert_eq!(validate_world_shadow_row(&schema, &missing, &id, false).unwrap_err(),
            validate_owned_schema(&schema, &fact).unwrap_err());

        let mut malformed = row.clone();
        malformed.insert(WorldShadow::FIELDS.into(), Value::list(vec![Value::Utf8("payload".into()); 2]));
        assert_eq!(validate_world_shadow_row(&schema, &malformed, &id, false).unwrap_err(), OwnedWorld::unavailable());
        let mut padded = row;
        padded.insert("extra".into(), Value::Undefined);
        assert_eq!(validate_world_shadow_row(&schema, &padded, &id, false).unwrap_err(), OwnedWorld::unavailable());

        let deleted = WorldShadow::Deleted.record(&id)?;
        validate_world_shadow_row(&schema, &deleted, &id, false)?;
        assert_eq!(validate_world_shadow_row(&schema, &deleted, &id, true).unwrap_err(), OwnedWorld::unavailable());
        Ok(())
    }

    #[test]
    fn range_validation_reports_a_stale_range_only_for_a_completed_negative_evaluation() {
        assert!(require_unchanged_range(Ok(true)).is_ok());
        let stale = require_unchanged_range(Ok(false)).unwrap_err();
        assert_eq!((stale.category, stale.code.as_str()), (AnomalyCategory::Conflict, "rtdb.owned/stale-range"));

        let exhausted = rtdb_types::MemoryBudget::new(0).reserve(1).err().expect("an empty budget refuses a byte");
        for failure in [
            Anomaly::new(AnomalyCategory::Interrupted, "xtdb/cancelled", "cancelled"),
            Anomaly::fault("rtdb.storage/io", "read failed"),
            exhausted,
        ] {
            assert_eq!(require_unchanged_range(Err(failure.clone())).unwrap_err(), failure);
        }
    }

    #[test]
    fn owned_put_projection_reuses_the_fields_and_float_buffer_for_repeated_presence() {
        use arrow_array::{ArrayRef, Float64Array, Int64Array, ListArray, StructArray};
        use arrow_schema::Field;

        let vector = ListArray::from_iter_primitive::<arrow_array::types::Float64Type, _, _>([
            Some(vec![Some(-0.0)]), Some(vec![None, Some(f64::from_bits(0x7ff8_0000_0000_1234))]),
        ]);
        let array = StructArray::new(vec![Field::new("_id", DataType::Int64, false),
            Field::new("v", vector.data_type().clone(), false), Field::new("other", DataType::Null, true)].into(),
            vec![Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef, Arc::new(vector), Arc::new(arrow_array::NullArray::new(2))], None);
        let mut projection = OwnedPutProjection::default();
        let first = projection.select(&array, vec![0, 1], 0, BTreeMap::new()).unwrap();
        let second = projection.select(&array, vec![0, 1], 1, BTreeMap::new()).unwrap();
        assert_eq!(first.as_struct().fields().as_ptr(), second.as_struct().fields().as_ptr());
        let float_values = |array: &StructArray| array.column(1).as_list::<i32>().values().to_data();
        assert_eq!(float_values(&array).buffers()[0].as_ptr(), float_values(second.as_struct()).buffers()[0].as_ptr());
        let values = second.as_struct().column(1).as_list::<i32>().value(0);
        let values = values.as_any().downcast_ref::<Float64Array>().unwrap();
        assert!(values.is_null(0));
        assert_eq!(values.value(1).to_bits(), 0x7ff8_0000_0000_1234);
    }

    #[test]
    fn owned_put_projection_adopts_the_filled_binary_buffer() {
        use arrow_array::{BinaryArray, StructArray};

        let source = Arc::new(BinaryArray::from_iter_values([b"original"]));
        let batch = RecordBatch::try_from_iter([("payload", source.clone() as arrow_array::ArrayRef)]).unwrap();
        let content = StructArray::from(batch);
        let bytes = Vec::from(*b"accepted");
        let pointer = bytes.as_ptr();
        let mut projection = OwnedPutProjection::default();
        let projected = projection.select(&content, vec![0], 0, BTreeMap::from([("payload", bytes)])).unwrap();
        let written = projected.as_struct().column(0).as_binary::<i32>();
        assert_eq!(written.value(0).as_ptr(), pointer);
        assert_eq!(written.value(0), b"accepted");
        assert_eq!(source.value(0), b"original");
    }

    #[tokio::test]
    async fn declared_row_layout_scalar_root_replay_preserves_presence_time_and_decimal_validation() -> Result<()> {
        let memory = MemoryBudget::new(1 << 24);
        let context = ResolveContext {
            footprint_grants: Default::default(), decision_clock: None,
            write_event_origins: false, owned_witness_scope: None,
            world_constraints: None, database: "application".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(), scan_accelerators: Default::default(), path_extension: None,
            cancellation: CancellationToken::new(), default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let partition = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests())?;
        let relation = OwnedRelation::new("scalar_facts")?;
        let schema = rtdb_fold::OwnedSchema::from_json(br#"{
            "fields":[{"name":"v","type":{"kind":"decimal","precision":4,"scale":2,"bitWidth":128},"optional":true,"nullable":true}],
            "validity":"acceptance"
        }"#)?;
        let options = SubmitOptions { user: Some("owner".into()), ..Default::default() };
        let mut declare = OpenTransaction::new(partition.snapshot(), TransactionKey { tx_id: TxId(1), system_time: Timestamp(1) }, &options, &context)?;
        declare.declare_owned_relation(&relation, &schema).await?;
        let snapshot = declare.snapshot()?;
        let key = TransactionKey { tx_id: TxId(2), system_time: Timestamp(10) };
        let hosted = serde_json::json!({
            "binding": ([1u8; 32]), "archive": ([2u8; 32]), "through": 4000,
            "original_authority": ([4u8; 16]), "captured": {"tx_id": 3, "system_time": 4},
            "handoff": null, "previous": null, "source": {"tx_id": 3, "system_time": 4},
            "logical_at": 3000, "fingerprint": ([3u8; 32]), "commit_positions": [],
            "assertion_lines": {"lines": [], "by_position": []},
        }).to_string();
        let table = relation.table("owner");
        for restoring in [false, true] {
            let from = restoring.then_some(Timestamp(3));
            let to = restoring.then_some(Timestamp::MAX);
            for coefficient in [-123i128, 10000] {
                let decimal = Value::Decimal(rtdb_types::DecimalValue::new(coefficient.to_be_bytes().to_vec(), 4, 2, 128)?);
                let documents = crate::Documents::new(vec![
                    StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::Null)]),
                    StructFields::from([("_id".into(), Value::I64(2))]),
                    StructFields::from([("_id".into(), Value::I64(3)), ("v".into(), decimal)]),
                ], &memory)?;
                let source = SourceTransaction::new(vec![TxOp::OwnedInsertDocs {
                    relation: relation.clone(), documents, valid_from: from, valid_to: to,
                }], options.clone(), &memory)?;
                let bytes = source.encode()?;
                let message = rtdb_format::envelope::SourceMessage::decode(bytes.as_slice())?.unwrap();
                let replay = SourceTransaction::decode(&message, &memory)?;
                let [op @ Operation::Public(TxOp::OwnedArrowDocs { documents, .. })] = replay.operations.as_slice() else {
                    panic!("expected a retained legacy scalar mutation");
                };
                let rows = documents.read_owned_row_layout(&memory)?;
                let mut baseline = OpenTransaction::new(snapshot.clone(), key, &options, &context)?;
                let mut typed = OpenTransaction::new(snapshot.clone(), key, &options, &context)?;
                if restoring {
                    for tx in [&mut baseline, &mut typed] {
                        tx.hosted_replay = Some(crate::hosted_control::HostedReplay::decode_resolved(hosted.as_bytes(), key.system_time)?);
                        tx.terms_time = Timestamp(3);
                    }
                }
                let expected = baseline.write_owned(&relation, &rows, from, to, true).await;
                let observed = typed.apply_inner(op).await;
                if coefficient == 10000 {
                    let error = expected.unwrap_err();
                    assert_eq!(error.code, "rtdb/decimal-precision");
                    assert_eq!(observed.unwrap_err(), error);
                    assert!(!typed.buffer.stage()?.tables().contains_key(&table));
                } else {
                    expected?;
                    observed?;
                    let baseline = baseline.buffer.stage()?;
                    let typed = typed.buffer.stage()?;
                    let expected = baseline.tables()[&table].batch().unwrap().arrow();
                    let observed = typed.tables()[&table].batch().unwrap().arrow();
                    let encode = |batch: &RecordBatch| crate::ipc::encode(batch.schema_ref(), [batch], &memory);
                    assert_eq!(encode(expected)?.as_slice(), encode(observed)?.as_slice());
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn declared_legacy_root_flat_union_replay_matches_rows() -> Result<()> {
        let memory = MemoryBudget::new(1 << 24);
        let context = ResolveContext {
            footprint_grants: Default::default(), decision_clock: None,
            write_event_origins: false, owned_witness_scope: None,
            world_constraints: None, database: "application".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(), scan_accelerators: Default::default(), path_extension: None,
            cancellation: CancellationToken::new(), default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let partition = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests())?;
        let relation = OwnedRelation::new("union_facts")?;
        let schema = rtdb_fold::OwnedSchema::from_json(br#"{
            "version":2,"validity":"explicit",
            "fields":[{"name":"choice","type":{"kind":"union","legs":[{"kind":"i64"},{"kind":"utf8"}]},"optional":true,"nullable":true}]
        }"#)?;
        let options = SubmitOptions { user: Some("owner".into()), ..Default::default() };
        let mut declare = OpenTransaction::new(partition.snapshot(), TransactionKey { tx_id: TxId(1), system_time: Timestamp(1) }, &options, &context)?;
        declare.declare_owned_relation(&relation, &schema).await?;
        let snapshot = declare.snapshot()?;
        let key = TransactionKey { tx_id: TxId(2), system_time: Timestamp(20) };
        let table = relation.table("owner");
        let (from, to) = (Some(Timestamp(5)), Some(Timestamp(15)));
        for reject in [false, true] {
            let first = StructFields::from([("_id".into(), Value::I64(1)), ("choice".into(), Value::I64(-4))]);
            let missing = StructFields::from([("_id".into(), Value::I64(2))]);
            let mut nullable = StructFields::from([("_id".into(), Value::I64(3)), ("choice".into(), Value::Null)]);
            let mut last = StructFields::from([("_id".into(), Value::I64(4)), ("choice".into(), Value::Utf8("selected".into()))]);
            if reject {
                nullable.insert("choice".into(), Value::Bool(true));
                last.insert("extra".into(), Value::I64(9));
            }
            let documents = crate::Documents::new(vec![first, missing, nullable, last], &memory)?;
            let source = SourceTransaction::new(vec![TxOp::OwnedInsertDocs {
                relation: relation.clone(), documents, valid_from: from, valid_to: to,
            }], options.clone(), &memory)?;
            let bytes = source.encode()?;
            let message = rtdb_format::envelope::SourceMessage::decode(bytes.as_slice())?.unwrap();
            let replay = SourceTransaction::decode(&message, &memory)?;
            let [op @ Operation::Public(TxOp::OwnedArrowDocs { documents, .. })] = replay.operations.as_slice() else {
                panic!("expected a retained legacy union mutation");
            };
            assert!(matches!(documents.column_type("choice"), Some(LogicalType::Union(_))));
            assert!(row_layout_scalar_root_layout(documents));
            let rows = documents.read_owned_row_layout(&memory)?;
            assert!(!rows.rows()[1].contains_key("choice"));
            let mut baseline = OpenTransaction::new(snapshot.clone(), key, &options, &context)?;
            let mut typed = OpenTransaction::new(snapshot.clone(), key, &options, &context)?;
            baseline.terms_time = Timestamp(18);
            typed.terms_time = Timestamp(18);
            let expected = baseline.write_owned(&relation, &rows, from, to, true).await;
            let observed = typed.apply_inner(op).await;
            if reject {
                let error = expected.unwrap_err();
                assert_eq!(error.code, "rtdb.owned/nonconforming");
                assert_eq!(error.context["field"], "choice");
                assert_eq!(observed.unwrap_err(), error);
                assert!(!typed.buffer.stage()?.tables().contains_key(&table));
            } else {
                assert_eq!(rows.rows()[2].get("choice"), Some(&Value::Null));
                expected?;
                observed?;
                let baseline = baseline.buffer.stage()?;
                let typed = typed.buffer.stage()?;
                let expected = baseline.tables()[&table].batch().unwrap().arrow();
                let observed = typed.tables()[&table].batch().unwrap().arrow();
                let encode = |batch: &RecordBatch| crate::ipc::encode(batch.schema_ref(), [batch], &memory);
                assert_eq!(encode(expected)?.as_slice(), encode(observed)?.as_slice());
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn legacy_lifetime_replay_stages_arrow_and_preserves_the_replica_tables() -> Result<()> {
        let memory = MemoryBudget::new(1 << 24);
        let context = ResolveContext {
            footprint_grants: Default::default(), decision_clock: None,
            write_event_origins: false, owned_witness_scope: None,
            world_constraints: None, database: "application".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(), scan_accelerators: Default::default(), path_extension: None,
            cancellation: CancellationToken::new(), default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let partition = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests())?;
        let relation = OwnedRelation::new("expiring")?;
        let schema = rtdb_fold::OwnedSchema::from_json(br#"{
            "fields":[{"name":"v","type":{"kind":"binary"},"optional":true,"nullable":true}],
            "validity":"acceptance","lifetime_micros":50
        }"#)?;
        let options = SubmitOptions { user: Some("owner".into()), ..Default::default() };
        let mut declare = OpenTransaction::new(partition.snapshot(), TransactionKey { tx_id: TxId(1), system_time: Timestamp(100) }, &options, &context)?;
        declare.declare_owned_relation(&relation, &schema).await?;
        let snapshot = declare.snapshot()?;
        let key = TransactionKey { tx_id: TxId(2), system_time: Timestamp(125) };
        let row = |id| StructFields::from([("_id".into(), Value::I64(id))]);
        let mut first = row(1);
        first.insert("v".into(), Value::Binary(vec![7, 9]));
        let mut second = row(2);
        second.insert("v".into(), Value::Null);
        let documents = crate::Documents::new(vec![first, second, row(3)], &memory)?;
        let source = SourceTransaction::new(vec![TxOp::OwnedInsertDocs {
            relation: relation.clone(), documents, valid_from: None, valid_to: None,
        }], options.clone(), &memory)?;
        let bytes = source.encode()?;
        let message = rtdb_format::envelope::SourceMessage::decode(bytes.as_slice())?.unwrap();
        let replay = SourceTransaction::decode(&message, &memory)?;
        let [operation @ Operation::Public(TxOp::OwnedArrowDocs { documents, .. })] = replay.operations.as_slice() else {
            panic!("expected an Arrow lifetime mutation");
        };
        let rows = documents.read_owned_row_layout(&memory)?;
        let mut baseline = OpenTransaction::new(snapshot.clone(), key, &options, &context)?;
        baseline.write_owned(&relation, &rows, None, None, true).await?;
        let mut typed = OpenTransaction::new(snapshot, key, &options, &context)?;
        typed.apply(operation).await?;
        let baseline = baseline.buffer.stage()?;
        let typed = typed.buffer.stage()?;
        for table in [relation.table("owner"), relation.lifetime_table("owner")] {
            let expected = baseline.tables()[&table].batch().unwrap().arrow();
            let observed = typed.tables()[&table].batch().unwrap().arrow();
            let encode = |batch: &RecordBatch| crate::ipc::encode(batch.schema_ref(), [batch], &memory);
            assert_eq!(encode(expected)?.as_slice(), encode(observed)?.as_slice());
        }
        let table = relation.lifetime_table("owner");
        let mut previous = TransactionBuffer::new(partition.snapshot(), key, Arc::clone(&memory))?;
        previous.put(table.clone(), rtdb_fold::OwnedLifetimeFloor::at(50, key.system_time)?.record(&relation), Interval::ALL)?;
        let previous = previous.stage()?;
        let encode = |batch: &RecordBatch| crate::ipc::encode(batch.schema_ref(), [batch], &memory);
        assert_eq!(encode(previous.tables()[&table].batch().unwrap().arrow())?.as_slice(),
            encode(typed.tables()[&table].batch().unwrap().arrow())?.as_slice());
        Ok(())
    }

    pub(super) struct NoRoleChecks;
    impl TransactionAuthorization for NoRoleChecks {
        fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { panic!("unexpected role check") }
    }

    #[test]
    fn replayed_owned_metadata_keeps_the_exact_typed_receipt_link_and_window() -> Result<()> {
        let memory = MemoryBudget::new(1 << 24);
        let context = ResolveContext {
            footprint_grants: Default::default(), decision_clock: None,
            write_event_origins: false, owned_witness_scope: None,
            world_constraints: None, database: "application".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(), scan_accelerators: Default::default(), path_extension: None,
            cancellation: CancellationToken::new(), default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let relation = rtdb_types::OwnedRelation::new("records")?;
        let table = relation.table("owner");
        let snapshot = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests())?.snapshot();
        let key = TransactionKey { tx_id: TxId(2), system_time: Timestamp(99) };
        let observed = Timestamp(100);
        for id in [
            rtdb_types::EntityId::Binary(vec![0, 0xfe, 0xff]),
            rtdb_types::EntityId::Binary(vec![]),
            rtdb_types::EntityId::String("places/東京".into()),
            rtdb_types::EntityId::Keyword(rtdb_types::Keyword::from_name("places/東京")),
            rtdb_types::EntityId::Integer(-31),
            rtdb_types::EntityId::Uuid([7; 16]),
        ] {
            let metadata = Value::Struct(StructFields::from([("rtdb_erasure_unit_v1".into(), Value::Struct(StructFields::from([
                ("owned_relation".into(), Value::Utf8(relation.name().into())),
                ("id".into(), id.as_value()),
            ])))]));
            let source = SourceTransaction::new(vec![], SubmitOptions {
                user: Some("owner".into()), user_metadata: Some(UserMetadata::new(metadata.clone(), &memory)?),
                ..Default::default()
            }, &memory)?;
            let encoded = source.encode()?;
            let message = rtdb_format::envelope::SourceMessage::decode(encoded.as_slice())?.unwrap();
            let replayed = SourceTransaction::decode(&message, &memory)?;
            assert_eq!(source.body_digest()?, replayed.body_digest()?);
            let user_metadata = replayed.options.user_metadata.as_ref().unwrap();
            let Some(crate::values::MetadataErasureUnit::Owned { id: association, .. }) = user_metadata.erasure_unit()? else {
                panic!("Expected a typed metadata association");
            };
            let id_cell = user_metadata.value().field("rtdb_erasure_unit_v1").and_then(|unit| unit.field("id")).unwrap();
            let borrowed = match id_cell {
                Value::Binary(payload) => Some(payload.as_slice()),
                Value::Utf8(payload) => Some(payload.as_bytes()),
                Value::Keyword(payload) => Some(payload.as_str().as_bytes()),
                _ => None,
            };
            if let Some(borrowed) = borrowed {
                let mut integer = [0; 8];
                let association = association.as_ref();
                assert_eq!(association.handle_parts(&mut integer).1.as_ptr(), borrowed.as_ptr());
            }

            let canonical = id.handle_bytes();
            let mut wrong_tag = canonical.clone();
            wrong_tag[0] = if canonical[0] == 4 { 0 } else { 4 };
            let mut wrong_payload = canonical.clone();
            wrong_payload.push(0);
            for (handle, erased, arrow) in [
                (&canonical, false, false), (&canonical, false, true),
                (&wrong_tag, false, true), (&wrong_payload, false, false),
                (&canonical, true, false),
            ] {
                let mut tx = OpenTransaction::new(snapshot.clone(), key, &replayed.options, &context)?;
                let iid = tx.iids(&table).of(&id);
                let document = StructFields::from([("_id".into(), id.as_value())]);
                if arrow {
                    let document = Value::Struct(document);
                    let array = rtdb_columnar::build_array(&document.logical_type(), std::slice::from_ref(&document))?;
                    let header = EventHeader {
                        position: None, commit_position: 0, iid: iid,
                        system_from: key.system_time, valid_time: Interval::ALL, op: EventOp::Put,
                    };
                    tx.buffer.append_owned_put(&table, array, header, handle, None)?;
                } else {
                    tx.buffer.append(table.clone(), StoredEvent {
                        position: None, origin: None, commit_position: 0, entity_key: Some(Arc::from(handle.as_slice())), iid: iid,
                        system_from: key.system_time, valid_time: Interval::ALL, recency: None, operation: StoredOperation::Put(document),
                    })?;
                }
                if erased {
                    tx.buffer.append(table.clone(), StoredEvent {
                        position: None, origin: None, commit_position: 0, entity_key: Some(Arc::from(handle.as_slice())), iid: iid,
                        system_from: key.system_time, valid_time: Interval::ALL, recency: None, operation: StoredOperation::Erase,
                    })?;
                }
                tx.write_result(&TransactionResult::Committed { tx_key: key }, Some(user_metadata), Some(SourcePosition(1)), Some(Timestamp(98)), observed)?;
                let writes = tx.buffer.stage()?;
                let receipt = writes.tables().get(&receipts_table());
                assert_eq!(receipt.is_some(), handle == &canonical && !erased);
                if let Some(receipt) = receipt {
                    let event = receipt.batch().unwrap().view().read_event(0)?;
                    assert_eq!(event.valid_time, interval(observed, Timestamp(observed.0 + RECEIPT_WINDOW_MICROS))?);
                    let StoredOperation::Put(row) = event.operation else { panic!("Expected a retained receipt"); };
                    assert_eq!(row.get("user_metadata"), Some(&metadata));
                    assert_eq!(row.get(retention::METADATA_ERASURE_UNIT),
                        Some(&Value::Utf8(retention::metadata_erasure_key(&table, iid, Some(&canonical)))));
                }
            }
        }
        Ok(())
    }

    struct CapturingWriter {
        store: Arc<rtdb_storage::LocalStore>,
        proposed_floor: rtdb_types::CatalogCut,
        cursor: Option<Box<dyn WriteQueryCursor>>,
    }

    #[async_trait]
    impl TransactionWriter for CapturingWriter {
        async fn write(&mut self, tx: &mut dyn WriteTransaction) -> Result<WriterResult> {
            use rtdb_storage::catalog_authority::CatalogAuthority;

            assert!(self.store.advance_catalog_floor(self.proposed_floor).await?,
                "an active transaction registers no catalog and never holds the floor back");
            tx.execute_sql("INSERT INTO docs RECORDS {_id: 42}", None).await?;
            self.cursor = Some(tx.open_query("SELECT _id FROM docs", Vec::new()).await?);
            Ok(WriterResult::Committed { user_metadata: None })
        }
    }

    #[tokio::test]
    async fn transaction_resolution_registers_no_catalog_with_storage() {
        use rtdb_storage::{LocalStore, ObjectStore};
        use rtdb_types::{CatalogCut, ReplicaPosition, StorageEpoch, StorageVersion};

        let directory = tempfile::tempdir().unwrap();
        let open = || Arc::new(LocalStore::open(directory.path()).unwrap().with_catalog_ledger(StorageEpoch(0)));
        let store = open();
        let mut writer = CapturingWriter {
            store: open(),
            proposed_floor: CatalogCut {
                storage_version: StorageVersion(6),
                storage_epoch: StorageEpoch(0),
                replica_epoch: StorageEpoch(0),
                through: ReplicaPosition(1),
            },
            cursor: None,
        };
        let state = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests()).unwrap();
        let cut = CatalogCut { through: ReplicaPosition(0), ..writer.proposed_floor };
        state.publish_catalog_cut(cut, rtdb_types::CatalogCheckpoint { boundary: cut.through, root: [1; 32] }).unwrap();
        let memory = MemoryBudget::new(1 << 24);
        let context = ResolveContext { footprint_grants: Default::default(), decision_clock: None,
            write_event_origins: false,
            owned_witness_scope: None,
            world_constraints: None,
            database: "xtdb".into(),
            storage: Arc::new(BufferPool::new(store, 1 << 20)),
            memory: Arc::clone(&memory),
            query_options: QueryOptions::default(),
            scan_accelerators: Default::default(), path_extension: None,
            cancellation: CancellationToken::new(),
            default_tz: "UTC".into(),
            authorization: Arc::new(NoRoleChecks),
            execution_observer: None,
            tracer: None,
        };

        let mut resolver = TxResolver::new(None, SourcePosition(0), None, &memory).unwrap();
        let outcome = resolver.resolve_external(state.snapshot(), resolver.next_position().unwrap(), Timestamp(100), None, None, &mut writer, &context).await.unwrap();
        assert!(outcome.result().committed());
        let tickets = || std::fs::read_dir(directory.path().join(".tmp/catalog-ledger")).map_or(0, |entries| entries
            .filter(|entry| entry.as_ref().is_ok_and(|entry| entry.file_name().to_string_lossy().starts_with("reader-"))).count());
        assert_eq!(tickets(), 0, "resolution writes no reader ticket on the commit path");
        let mut cursor = writer.cursor.take().unwrap();
        assert_eq!(cursor.next_batch().await.unwrap().unwrap().batch().num_rows(), 1,
            "the open cursor still reads its catalog inside the GC window");
        assert!(cursor.next_batch().await.unwrap().is_none());
        drop(cursor);

        let request = SourceTransaction::new(Vec::new(), SubmitOptions::default(), &memory).unwrap();
        resolver.resolve_source(state.snapshot(), rtdb_types::kernel::Pos(1), SourcePosition(1), Timestamp(101), request, &context).await
            .expect("a catalog older than the latest retirement is resolved without a storage admission");
        assert_eq!(tickets(), 0);
    }

    #[tokio::test]
    async fn a_resolver_keeps_only_plans_that_hold_no_transaction_memory() {
        let memory = MemoryBudget::new(1 << 26);
        let resolve = ResolveContext { footprint_grants: Default::default(), decision_clock: None,
            write_event_origins: false,
            owned_witness_scope: None,
            world_constraints: None,
            database: "xtdb".into(), storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory), query_options: QueryOptions { batch_rows: 1, ..Default::default() },
            scan_accelerators: Default::default(), path_extension: None,
            cancellation: CancellationToken::new(), default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let state = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests()).unwrap();
        let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &memory).unwrap();
        let plans = Arc::clone(&resolver.plans);
        let mut position = 0;
        let mut resolve_sql = async |sql: &str, args: Option<Vec<Value>>| {
            let args = args.map(|args| crate::SqlArguments::from_rows(vec![args], &memory).unwrap());
            let request = SourceTransaction::new(vec![crate::TxOp::Sql { sql: sql.into(), args }], SubmitOptions::default(), &memory).unwrap();
            let resolved = resolver.resolve_source(state.value().snapshot(), rtdb_types::kernel::Pos(u64::try_from(position).unwrap()), SourcePosition(position), Timestamp(100 + position), request, &resolve).await.unwrap();
            assert!(resolved.result().committed(), "{sql}: {:?}", resolved.result().error());
            state.apply(resolved.writes()).unwrap();
            resolver.take_head().unwrap();
            position += 1;
        };
        resolve_sql("INSERT INTO docs (_id, v, name) VALUES (1, 1, 'one'), (2, 2, 'two')", None).await;
        let kept = plans.len();
        for id in [1, 2, 1] { resolve_sql("UPDATE docs SET v = v + 1 WHERE _id = ?", Some(vec![Value::I64(id)])).await; }
        assert_eq!(plans.len(), kept + 1, "one statement run in three transactions is kept once");
        resolve_sql("DELETE FROM docs WHERE name LIKE_REGEX 'x.z'", None).await;
        assert_eq!(plans.len(), kept + 2, "a pattern evaluated as an ordinary argument holds no memory");
        for _ in 0..2 { resolve_sql("UPDATE docs SET name = REGEXP_REPLACE(name, 'o', '0') WHERE _id = 1", None).await; }
        let long = format!("UPDATE docs SET v = v + 1 WHERE _id = 2 /*{}*/", "x".repeat(MutationPlans::MAXIMUM_SQL_BYTES));
        resolve_sql(&long, None).await;
        assert_eq!(plans.len(), kept + 2, "a plan holding compiled regular-expression forms, or keyed by a long statement, is not kept");
    }

    struct FixedDecisionClock(crate::DecisionObservation);

    #[async_trait]
    impl crate::DecisionClock for FixedDecisionClock {
        async fn observe(&self) -> Result<crate::DecisionObservation> { Ok(self.0) }
    }

    #[tokio::test]
    async fn the_port_resolves_a_timed_transaction_to_the_same_bytes_from_the_same_request() {
        let memory = MemoryBudget::new(1 << 24);
        let observation = crate::DecisionObservation { domain: [7; 16], epoch: 1, sequence: 3, instant: Timestamp(950) };
        let context = ResolveContext { footprint_grants: Default::default(),
            decision_clock: Some(Arc::new(FixedDecisionClock(observation))),
            write_event_origins: false,
            owned_witness_scope: None,
            world_constraints: None,
            database: "xtdb".into(), storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            scan_accelerators: Default::default(), path_extension: None,
            cancellation: CancellationToken::new(), default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let state = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests()).unwrap();
        let plans = MutationPlans::new(&memory);
        let port: &dyn Resolve = &SqlResolve::new(&context, &plans);
        let resolve = async || {
            let options = SubmitOptions { system_time: Some(Timestamp(900)), ..SubmitOptions::default() };
            let operations = vec![crate::TxOp::Sql { sql: "INSERT INTO docs RECORDS {_id: 1, v: 'one'}".into(), args: None }];
            let request = SourceTransaction::new(operations, options, &memory).unwrap();
            let input = ResolveInput::Source { position: SourcePosition(0), log_time: Timestamp(1_000), request, writer: None, classic_authority: None };
            let predecessor = PredecessorHead { head: None, receipt_time: Some(None), staged: false, system_time_lead_micros: DEFAULT_SYSTEM_TIME_LEAD_MICROS };
            let outcome = port.resolve(ResolveRequest { snapshot: state.snapshot(), at: Pos(0), predecessor, input }).await.unwrap();
            assert!(outcome.resolved.result().committed(), "{:?}", outcome.resolved.result().error());
            let body = outcome.resolved.to_replica_body(&memory).unwrap();
            let ReplicaBody::ResolvedTx(wire) = body.body() else { panic!("Expected a resolved transaction") };
            (outcome.resolved.result().tx_key(), outcome.receipt_time, prost::Message::encode_to_vec(wire))
        };
        let first = resolve().await;
        assert_eq!(first.0.system_time, Timestamp(900));
        assert_eq!(first, resolve().await);
    }

    #[tokio::test]
    async fn mutation_syntax_is_charged_until_the_plan_takes_ownership() {
        let memory = MemoryBudget::new(1 << 24);
        let resolve = ResolveContext { footprint_grants: Default::default(), decision_clock: None,
            write_event_origins: false,
            owned_witness_scope: None,
            world_constraints: None,
            database: "xtdb".into(), storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory), query_options: QueryOptions { batch_rows: 1, ..Default::default() },
            scan_accelerators: Default::default(), path_extension: None,
            cancellation: CancellationToken::new(), default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let state = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests()).unwrap();
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(state.value().snapshot(), TransactionKey { tx_id: TxId(0), system_time: Timestamp(100) }, &options, &resolve).unwrap();
        let baseline = memory.used_bytes();

        let malformed = "DELETE FROM docs WHERE @";
        let syntax_bytes = rtdb_sql::statement_syntax_estimate(malformed.len()).unwrap();
        let lexical_error = rtdb_sql::parse_in(malformed, &memory).unwrap_err().with_context("sql", malformed.into());
        assert_eq!(lexical_error.code, "xtdb/sql-error");
        for (headroom, code) in [(syntax_bytes - 1, "rtdb/memory-budget-exceeded"), (syntax_bytes, "xtdb/sql-error")] {
            let held = memory.reserve(memory.limit_bytes() - baseline - headroom).unwrap();
            let error = tx.execute_sql(malformed, None).await.unwrap_err();
            assert_eq!(error.code, code);
            assert_eq!(error.context["sql"], malformed);
            if headroom == syntax_bytes { assert_eq!(error, lexical_error); }
            assert_eq!(memory.used_bytes(), baseline + held.bytes());
        }

        let source = format!("ASSERT TRUE /*{}*/", "x".repeat(4096));
        let syntax_bytes = rtdb_sql::statement_syntax_estimate(source.len()).unwrap();
        let probe = MemoryBudget::new(1 << 20);
        let context = resolve.query_context(tx.snapshot().unwrap(), tx.tx_key().system_time, "UTC", None).unwrap();
        let raw = rtdb_sql::prepare_tx_in(&source, &context.catalog, &Default::default(), &probe).unwrap();
        let rtdb_sql::Mutation::Assert { input, .. } = raw else { panic!("expected ASSERT relation"); };
        assert_eq!(probe.used_bytes(), 0);
        let query = PreparedQuery::new_in(input, &probe).unwrap();
        let plan_bytes = probe.used_bytes();
        assert!(plan_bytes > 0);
        drop((query, context));
        assert_eq!(probe.used_bytes(), 0);
        assert_eq!(memory.used_bytes(), baseline);

        let headroom = syntax_bytes + plan_bytes;
        let short = memory.reserve(memory.limit_bytes() - baseline - headroom + 1).unwrap();
        let error = tx.execute_sql(&source, None).await.unwrap_err();
        let retained = baseline + short.bytes() + syntax_bytes;
        let expected = format!("Cannot reserve {plan_bytes} bytes from budget {} with {retained} retained", memory.limit_bytes());
        assert_eq!(error.code, "rtdb/memory-budget-exceeded");
        assert_eq!(error.message.as_deref(), Some(expected.as_str()));
        assert_eq!(error.context["sql"], source.as_str());
        assert_eq!(memory.used_bytes(), baseline + short.bytes());
        drop(short);

        let exact = memory.reserve(memory.limit_bytes() - baseline - headroom).unwrap();
        tx.execute_sql(&source, None).await.unwrap();
        assert_eq!(memory.used_bytes(), baseline + exact.bytes());
        drop(exact);
        let missing = tx.execute_sql("INSERT INTO docs (_id) VALUES (?)", None).await.unwrap_err();
        assert_eq!(missing.code, "xtdb.indexer/missing-sql-args");
        assert_eq!(memory.used_bytes(), baseline);
        drop(tx);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn reserved_tables_in_resolution_retain_the_table_reference() {
        let table = TableRef::new("information_schema", "columns");
        let error = check_table(&table).unwrap_err();
        assert_eq!(error.code, "xtdb/forbidden-table");
        assert_eq!(error.message.as_deref(), Some("Cannot write to table: information_schema/columns"));
        assert_eq!(transit::from_json_value(&error.context["table"]).unwrap(), T::table_ref(&table));
        assert!(check_table(&TableRef::new("public", "columns")).is_ok());
    }

    #[tokio::test]
    async fn hosted_capacity_sql_stages_under_the_exact_installed_writer() -> Result<()> {
        struct HostedWriter;
        impl TransactionAuthorization for HostedWriter {
            fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { panic!("unexpected role check") }
            fn is_hosted_control_owner(&self, principal: &str) -> bool { principal == "owner" }
        }

        let memory = MemoryBudget::new(1 << 24);
        let context = ResolveContext { footprint_grants: Default::default(), decision_clock: None,
            write_event_origins: false,
            owned_witness_scope: Some(rtdb_format::PlacedAttemptScope::new("native-capacity", 1)?),
            world_constraints: None,
            database: "application".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory),
            query_options: QueryOptions::default(),
            scan_accelerators: Default::default(), path_extension: None,
            cancellation: CancellationToken::new(),
            default_tz: "UTC".into(),
            authorization: Arc::new(HostedWriter),
            execution_observer: None,
            tracer: None,
        };
        let state = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests())?;
        let options = SubmitOptions { user: Some("owner".into()), ..Default::default() };
        let mut installation = OpenTransaction::new(
            state.value().snapshot(), TransactionKey { tx_id: TxId(1), system_time: Timestamp(100) }, &options, &context,
        )?;
        installation.buffer.put(TableRef::new("public", "bj_installation"), StructFields::from([
            ("_id".into(), Value::Utf8("authority".into())),
            ("writer".into(), Value::Utf8("installed".into())),
        ]), Interval::new(Timestamp(0), Timestamp::MAX)?)?;
        let mut publication = OpenTransaction::new(
            installation.snapshot()?, TransactionKey { tx_id: TxId(2), system_time: Timestamp(200) }, &options, &context,
        )?;
        let sql = r#"INSERT INTO xt.hosted_capacity_declarations
            (_id, relation, "column", cap, predicate, writer_micros) VALUES (?, ?, ?, ?, ?, ?)"#;
        let mut arguments = [
            Value::Utf8("partition".into()), Value::Utf8("facts".into()), Value::Utf8("partition".into()),
            Value::I64(3), Value::Binary(Vec::new()), Value::I64(99),
        ];
        let error = publication.execute_sql(sql, Some(&arguments)).await.unwrap_err();
        assert_eq!(error.code, "rtdb.hosted/stale-control");
        arguments[5] = Value::I64(100);
        publication.execute_sql(sql, Some(&arguments)).await?;
        publication.finish_owned_capacity().await?;
        let relation = rtdb_types::OwnedRelation::new("facts")?;
        let applied = publication.snapshot()?;
        assert!(applied.contains_table(&relation.capacity_table("owner")));
        assert!(!applied.contains_table(&TableRef::new("xt", HOSTED_CAPACITY_DECLARATIONS)));
        Ok(())
    }

    #[tokio::test]
    async fn a_hosted_root_can_publish_only_a_ready_spatial_index() -> Result<()> {
        use rtdb_types::{EntityId, OwnedRelation, SpatialGeometryEncoding};
        use rtdb_format::PlacedAttemptScope;
        use rtdb_fold::OwnedSchema;

        let scope = PlacedAttemptScope::new("spatial-catalog", 1)?;
        let memory = MemoryBudget::new(1 << 24);
        let context = ResolveContext { footprint_grants: Default::default(), decision_clock: None,
            write_event_origins: false,
            owned_witness_scope: Some(scope),
            world_constraints: None,
            database: "application".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory),
            query_options: QueryOptions::default(),
            scan_accelerators: Default::default(), path_extension: None,
            cancellation: CancellationToken::new(),
            default_tz: "UTC".into(),
            authorization: Arc::new(NoRoleChecks),
            execution_observer: None,
            tracer: None,
        };
        let options = SubmitOptions { user: Some("owner".into()), ..Default::default() };
        let state = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests())?;
        let installed_at = TransactionKey { tx_id: TxId(1), system_time: Timestamp(100) };
        let mut installation = OpenTransaction::new(state.snapshot(), installed_at, &options, &context)?;
        let relation = OwnedRelation::new("places")?;
        let path = OwnedRelation::new("by-location")?;
        let catalog = OwnedRelation::new("bj_fact_root_owner")?;
        let marker = OwnedRelation::new("fact_publications")?;
        let catalog_row = |schema| StructFields::from([
            ("_id".into(), Value::Utf8("root".into())),
            ("schema".into(), Value::I64(schema)),
        ]);
        installation.buffer.put(
            TableRef::new("public", catalog.name()),
            catalog_row(1),
            Interval::new(Timestamp(0), Timestamp::MAX)?,
        )?;
        installation.buffer.put(
            TableRef::new("public", "bj_installation"),
            StructFields::from([
                ("_id".into(), Value::Utf8("authority".into())),
                ("kind".into(), Value::Utf8("hosted".into())),
                ("database_id".into(), Value::Binary(vec![7; 16])),
                ("writer".into(), Value::Utf8("11111111111111111111111111111111".into())),
            ]),
            Interval::new(Timestamp(0), Timestamp::MAX)?,
        )?;
        let schema = OwnedSchema::from_json(
            br#"{"fields":[{"name":"location","type":{"kind":"binary"},"optional":false,"nullable":false}]}"#,
        )?;
        installation.apply(&Operation::Public(TxOp::OwnedDeclareRelation {
            relation: relation.clone(), schema,
        })).await?;
        installation.apply(&Operation::Public(TxOp::OwnedDeclareRelation {
            relation: marker.clone(), schema: OwnedSchema::from_json(br#"{"fields":[]}"#)?,
        })).await?;
        let durable = installation.snapshot()?;
        let mut resolver = TxResolver::new(durable.tx_basis(), SourcePosition(1), None, &memory)?;
        let encoding = SpatialGeometryEncoding::BijectionGeometry;
        let columns = vec!["location".into()];
        let hook_id = EntityId::String("hook".into());
        let hook = RecordBatch::try_from_iter([
            ("_id", Arc::new(arrow_array::StringArray::from(vec!["hook"])) as arrow_array::ArrayRef),
            ("location", Arc::new(arrow_array::BinaryArray::from(vec![b"\x0dcoordinates\0\x01\x0c\x05\x80\0\0\0\0\0\0\0\x05\x80\0\0\0\0\0\0\0\0\0type\0\x01\x09Point\0\x01\0\0".as_slice()]))),
        ]).unwrap();
        let hook = rtdb_columnar::OwnedBatch::new(hook, &memory)?;
        let hook = crate::ArrowDocuments::from_batch(&hook, &memory)?.unwrap();
        let publication = |encoding| -> Result<SourceTransaction> {
            let control = crate::HostedControlWrite::new(
                catalog.clone(), scope, Some(installed_at.system_time), catalog_row(2),
            )?;
            let documents = crate::Documents::new(vec![StructFields::from([
                ("_id".into(), Value::Utf8("head".into())),
            ])], &memory)?;
            let mut authority = [crate::HostedControlWrite::check(
                OwnedRelation::new("bj_installation")?, scope, Some(installed_at.system_time),
                StructFields::from([("_id".into(), Value::Utf8("authority".into()))]),
            )?];
            let mut proof = [0x11; crate::HostedAuthority::WIDTH];
            proof[..8].copy_from_slice(&installed_at.system_time.0.to_be_bytes());
            proof[8..24].fill(7);
            crate::bind_installed_authority(&mut authority, crate::HostedAuthority::decode(&proof)?)?;
            let [authority] = authority;
            let operations = vec![
                TxOp::HostedControl(authority),
                TxOp::OwnedDeadline { until: Timestamp(1000), recheck_at_staging: false, log_before: None },
                TxOp::OwnedReplaceDocs { relation: marker.clone(), documents, valid_from: Some(Timestamp::MIN), valid_to: None },
                TxOp::OwnedArrowDocs { relation: relation.clone(), documents: hook.clone(), create_only: true, valid_from: None, valid_to: None },
                TxOp::OwnedRequireSpatialPath { relation: relation.clone(), name: path.clone(), columns: columns.clone(), encoding },
                TxOp::HostedControl(control),
            ];
            Ok(SourceTransaction::new(operations, options.clone(), &memory)?.with_placed_seed(Some(crate::issue_placed_attempt(scope))))
        };

        let before_backfill = resolver.resolve_source(
            durable.clone(), rtdb_types::kernel::Pos(2), SourcePosition(2), Timestamp(200), publication(encoding)?, &context,
        ).await?;
        assert_eq!(before_backfill.result().error().unwrap().code, "rtdb.owned/spatial-not-ready");

        let declaration = SourceTransaction::new(vec![TxOp::OwnedDeclareEncodedSpatialPath {
            relation: relation.clone(), name: path.clone(), columns: columns.clone(), encoding,
        }], options.clone(), &memory)?.with_placed_seed(Some(crate::issue_placed_attempt(scope)));
        let staged = resolver.resolve_source(durable.clone(), rtdb_types::kernel::Pos(3), SourcePosition(3), Timestamp(300), declaration, &context).await?;
        assert!(staged.result().committed(), "{:?}", staged.result().error());

        let wrong_encoding = resolver.resolve_source(
            durable.clone(), rtdb_types::kernel::Pos(4), SourcePosition(4), Timestamp(400),
            publication(SpatialGeometryEncoding::TaggedWkb)?, &context,
        ).await?;
        assert_eq!(wrong_encoding.result().error().unwrap().code, "rtdb.owned/spatial-not-ready");

        let ordered = resolver.resolve_source(
            durable.clone(), rtdb_types::kernel::Pos(5), SourcePosition(5), Timestamp(500), publication(encoding)?, &context,
        ).await?;
        assert!(ordered.result().committed(), "{:?}", ordered.result().error());
        let published = context.query_context(resolver.resolving_snapshot(durable)?, Timestamp(500), "UTC", None)?;
        let observed = rtdb_query::read_hosted_control_point(
            Arc::clone(&published), TableRef::new("public", catalog.name()), &EntityId::String("root".into()), false,
        ).await?;
        let hook_revision = rtdb_query::read_owned_point_revision(
            published, "owner", &relation, &hook_id, Interval::new(Timestamp(500), Timestamp(501))?,
        ).await?;
        assert_eq!(observed.row.map(|(_, revision)| revision), Some(ordered.result().tx_key().system_time));
        assert_eq!(hook_revision, Some(ordered.result().tx_key().system_time));
        Ok(())
    }

    #[tokio::test]
    async fn governed_worlds_order_withdrawals_and_uncapped_replacements() -> Result<()> {
        use rtdb_types::{EntityId, OwnedRelation};
        use rtdb_fold::{OwnedSchema, OwnedWorld, WorldClockMode, WorldSchemas, WorldShadow};

        let memory = MemoryBudget::new(1 << 24);
        let context = ResolveContext { footprint_grants: Default::default(), decision_clock: None,
            write_event_origins: false,
            owned_witness_scope: None,
            world_constraints: None,
            database: "application".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory),
            query_options: QueryOptions::default(),
            scan_accelerators: Default::default(), path_extension: None,
            cancellation: CancellationToken::new(),
            default_tz: "UTC".into(),
            authorization: Arc::new(NoRoleChecks),
            execution_observer: None,
            tracer: None,
        };
        let state = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests())?;
        let options = SubmitOptions { user: Some("owner".into()), ..Default::default() };
        let cut = TransactionKey { tx_id: TxId(1), system_time: Timestamp(100) };
        let relation = OwnedRelation::new("facts")?;
        let mut declaration = OpenTransaction::new(state.value().snapshot(), cut, &options, &context)?;
        let predicate = b"\x09partition\x00\x01x";
        declaration.declare_owned_capacity(&relation, "partition", 0, 3, predicate).await?;
        declaration.finish_owned_capacity().await?;
        let base = declaration.snapshot()?;
        let schema = OwnedSchema::from_json(br#"{"fields":[{"name":"partition","type":{"kind":"binary"},"optional":false,"nullable":false}],"validity":"acceptance"}"#)?;
        let id = EntityId::String("a".into());
        let replace = |key| WorldShadow::Present(StructFields::from([
            ("_id".into(), id.as_value()), ("partition".into(), Value::Binary(vec![key])),
        ])).record(&id);
        let allowed = crate::Documents::new(vec![replace(b'y')?], &memory)?;
        let charged = crate::Documents::new(vec![replace(b'x')?], &memory)?;
        let withdrawn = crate::Documents::new(vec![WorldShadow::Deleted.record(&id)?], &memory)?;
        let ordered = TransactionKey { tx_id: TxId(2), system_time: Timestamp(200) };
        for (mode, valid) in [(WorldClockMode::Proposal, Timestamp(200)), (WorldClockMode::Held { start: Timestamp(100) }, Timestamp(101))] {
            let world = Iid([1; 16]);
            let record = OwnedWorld {
                ancestors: Vec::new(),
                fork_lineage: Vec::new(),
                id: world, pin: Iid([2; 16]), capture: Iid([3; 16]), suffix: None,
                manifest: "a".repeat(43), basis: cut, parent_publication: None,
                mode, until: Timestamp(1000), dropped: false,
                schemas: WorldSchemas::new(BTreeMap::from([(relation.name().into(), schema.clone())]))?,
            };
            let mut tx = OpenTransaction::new(base.clone(), ordered, &options, &context)?;
            tx.footprint.reach(world, (record, memory.reserve(4096)?));
            let overlay = relation.in_world(world)?;
            let error = tx.write_owned(&overlay, &charged, None, None, false).await.unwrap_err();
            assert_eq!(error.code, "rtdb.owned/world-capacity-uncovered");
            if matches!(mode, WorldClockMode::Held { .. }) {
                let error = tx.write_owned(&overlay, &allowed, Some(cut.system_time), Some(Timestamp::MAX), false).await.unwrap_err();
                assert_eq!(error.code, "rtdb.owned/validity-policy");
            }
            tx.write_owned(&overlay, &allowed, None, None, false).await?;
            assert_eq!(tx.read_owned_revision("owner", &overlay, &id, Interval::at(valid)?).await?, Some(ordered.system_time));
            tx.write_owned(&overlay, &withdrawn, None, None, false).await?;
            if matches!(mode, WorldClockMode::Held { .. }) {
                let period_schema = OwnedSchema::from_json(br#"{"fields":[{"name":"partition","type":{"kind":"binary"},"optional":false,"nullable":false}],"validity":"bounded_period"}"#)?;
                let world = tx.footprint.world_mut(world).expect("original test world");
                world.schemas = WorldSchemas::new(BTreeMap::from([(relation.name().into(), period_schema)]))?;
                let from = Timestamp(10);
                let to = Timestamp(30);
                let error = tx.write_owned(&overlay, &allowed, Some(from), Some(Timestamp::MAX), false).await.unwrap_err();
                assert_eq!(error.code, "rtdb.owned/validity-policy");
                tx.write_owned(&overlay, &allowed, Some(from), Some(to), false).await?;
                assert_eq!(tx.read_owned_revision("owner", &overlay, &id, Interval::at(from)?).await?, Some(ordered.system_time));
                assert_eq!(tx.read_owned_revision("owner", &overlay, &id, Interval::at(to)?).await?, None);
                let error = tx.write_owned(&overlay, &withdrawn, Some(from), Some(to), false).await.unwrap_err();
                assert_eq!(error.code, "rtdb.owned/repeated-period");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn finite_world_unique_claims_check_exact_half_open_shadow_coverage() -> Result<()> {
        use rtdb_types::{EntityId, OwnedRelation};
        use rtdb_fold::{OwnedSchema, OwnedWorld, WorldClockMode, WorldSchemas, WorldShadow};

        struct Parent(Arc<QueryContext>);
        #[async_trait]
        impl WorldConstraintArchive for Parent {
            async fn check(&self, check: ArchivedWorldConstraints<'_>) -> Result<()> {
                check.validate(Arc::clone(&self.0)).await
            }
        }

        let memory = MemoryBudget::new(1 << 24);
        let context = ResolveContext { footprint_grants: Default::default(), decision_clock: None,
            write_event_origins: false,
            owned_witness_scope: Some(rtdb_format::PlacedAttemptScope::new("native-world-unique", 1)?),
            world_constraints: None,
            database: "application".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory),
            query_options: QueryOptions::default(),
            scan_accelerators: Default::default(), path_extension: None,
            cancellation: CancellationToken::new(),
            default_tz: "UTC".into(),
            authorization: Arc::new(NoRoleChecks),
            execution_observer: None,
            tracer: None,
        };
        let state = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests())?;
        let options = SubmitOptions { user: Some("owner".into()), ..Default::default() };
        let relation = OwnedRelation::new("facts")?;
        let schema = OwnedSchema::from_json(
            br#"{"fields":[{"name":"key","type":{"kind":"binary"},"optional":false,"nullable":false}],"validity":"bounded_period"}"#,
        )?;
        let fact = |id: &EntityId| StructFields::from([
            ("_id".into(), id.as_value()), ("key".into(), Value::Binary(b"shared".to_vec())),
        ]);
        let parent_occupant = EntityId::String("parent".into());
        let other = EntityId::String("other".into());
        let local = EntityId::String("local".into());
        let cut = TransactionKey { tx_id: TxId(1), system_time: Timestamp(100) };
        let mut root = OpenTransaction::new(state.value().snapshot(), cut, &options, &context)?;
        root.declare_owned_relation(&relation, &schema).await?;
        root.declare_owned_unique_path(&relation, &OwnedRelation::new("by-key")?, "key").await?;
        root.write_owned(&relation, &crate::Documents::new(vec![fact(&parent_occupant)], &memory)?, Some(Timestamp(10)), Some(Timestamp(30)), false).await?;
        root.finish_owned_unique().await?;
        let parent = root.snapshot()?;
        drop(root);
        let archive = parent.clone().with_system_time_cap(Some(cut.system_time))?;
        let archive = context.query_context(archive, cut.system_time, "UTC", None)?;
        let context = ResolveContext { world_constraints: Some(Arc::new(Parent(archive))), ..context };
        let world = Iid([1; 16]);
        let overlay = relation.in_world(world)?;
        let write = |id: &EntityId, from, to, tombstone| -> Result<Operation> {
            let shadow = if tombstone { WorldShadow::Deleted } else { WorldShadow::Present(fact(id)) };
            Ok(Operation::Public(TxOp::OwnedReplaceDocs {
                relation: overlay.clone(), documents: crate::Documents::new(vec![shadow.record(id)?], &memory)?,
                valid_from: Some(Timestamp(from)), valid_to: Some(Timestamp(to)),
            }))
        };
        for mode in [WorldClockMode::Proposal, WorldClockMode::Held { start: cut.system_time }] {
            let record = OwnedWorld {
                ancestors: Vec::new(), fork_lineage: Vec::new(), id: world, pin: Iid([2; 16]), capture: Iid([3; 16]), suffix: None,
                manifest: "a".repeat(43), basis: cut, parent_publication: None, mode,
                until: Timestamp(1000), dropped: false,
                schemas: WorldSchemas::new(BTreeMap::from([(relation.name().into(), schema.clone())]))?,
            };
            for (start, shadow, another_start, accepted) in [
                (20, None, None, false),
                (20, Some((&other, 20)), None, false),
                (20, Some((&parent_occupant, 21)), None, false),
                (20, Some((&parent_occupant, 20)), Some(40), true),
                (30, None, Some(39), false),
                (30, None, Some(40), true),
            ] {
                let mut tx = OpenTransaction::new(
                    parent.clone(), TransactionKey { tx_id: TxId(2), system_time: Timestamp(200) },
                    &options, &context,
                )?;
                tx.footprint.reach(world, (record.clone(), memory.reserve(4096)?));
                let mut writes = vec![write(&local, start, 40, false)?];
                if let Some((id, from)) = shadow { writes.push(write(id, from, 30, true)?); }
                if let Some(from) = another_start { writes.push(write(&other, from, 50, false)?); }
                for operation in &writes { tx.apply(operation).await?; }
                let result = tx.check_final_constraints(&writes).await;
                if accepted {
                    result?;
                } else {
                    assert_eq!(result.unwrap_err().code, "rtdb.owned/unique-taken");
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn native_world_constraints_combine_current_policy_with_inherited_rows_and_local_shadows() -> Result<()> {
        use rtdb_types::{EntityId, OwnedRelation};
        use rtdb_fold::{OwnedSchema, OwnedWorld, WorldClockMode, WorldSchemas, WorldShadow};

        struct Parent(Arc<QueryContext>);
        #[async_trait]
        impl WorldConstraintArchive for Parent {
            async fn check(&self, check: ArchivedWorldConstraints<'_>) -> Result<()> {
                check.validate(Arc::clone(&self.0)).await
            }
        }

        let memory = MemoryBudget::new(1 << 24);
        let context = ResolveContext { footprint_grants: Default::default(), decision_clock: None,
            write_event_origins: false,
            owned_witness_scope: Some(rtdb_format::PlacedAttemptScope::new("native-world-capacity", 1)?),
            world_constraints: None,
            database: "application".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory),
            query_options: QueryOptions::default(),
            scan_accelerators: Default::default(), path_extension: None,
            cancellation: CancellationToken::new(),
            default_tz: "UTC".into(),
            authorization: Arc::new(NoRoleChecks),
            execution_observer: None,
            tracer: None,
        };
        let state = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests())?;
        let options = SubmitOptions { user: Some("owner".into()), ..Default::default() };
        let relation = OwnedRelation::new("facts")?;
        let schema = OwnedSchema::from_json(br#"{"fields":[
            {"name":"partition","type":{"kind":"binary"},"optional":false,"nullable":false},
            {"name":"key","type":{"kind":"binary"},"optional":false,"nullable":false}
        ],"validity":"acceptance"}"#)?;
        let fact = |id: &EntityId, key: &[u8]| StructFields::from([
            ("_id".into(), id.as_value()), ("partition".into(), Value::Binary(b"bucket".to_vec())),
            ("key".into(), Value::Binary(key.to_vec())),
        ]);
        let inherited = EntityId::String("inherited".into());
        let cut = TransactionKey { tx_id: TxId(1), system_time: Timestamp(100) };
        let mut root = OpenTransaction::new(state.value().snapshot(), cut, &options, &context)?;
        root.declare_owned_relation(&relation, &schema).await?;
        root.declare_owned_unique_path(&relation, &OwnedRelation::new("by-key")?, "key").await?;
        root.write_owned(&relation, &crate::Documents::new(vec![fact(&inherited, b"inherited")], &memory)?, None, None, false).await?;
        root.finish_owned_unique().await?;
        let parent = root.snapshot()?;
        drop(root);
        let archived = context.query_context(parent.clone(), cut.system_time, "UTC", None)?;
        let context = ResolveContext { world_constraints: Some(Arc::new(Parent(archived))), ..context };
        let mut cap = OpenTransaction::new(
            parent.clone(), TransactionKey { tx_id: TxId(2), system_time: Timestamp(200) }, &options, &context,
        )?;
        cap.declare_owned_capacity(&relation, "partition", 0, 2, &[]).await?;
        cap.finish_owned_capacity().await?;

        let world = Iid([1; 16]);
        let overlay = relation.in_world(world)?;
        let record = OwnedWorld {
            ancestors: Vec::new(),
            fork_lineage: Vec::new(),
            id: world, pin: Iid([2; 16]), capture: Iid([3; 16]), suffix: None, manifest: "a".repeat(43),
            basis: cut, parent_publication: None, mode: WorldClockMode::Proposal, until: Timestamp(1000), dropped: false,
            schemas: WorldSchemas::new(BTreeMap::from([(relation.name().into(), schema)]))?,
        };
        let write = |shadow: WorldShadow, id: &EntityId| -> Result<Operation> {
            Ok(Operation::Public(TxOp::OwnedReplaceDocs {
                relation: overlay.clone(), documents: crate::Documents::new(vec![shadow.record(id)?], &memory)?,
                valid_from: None, valid_to: None,
            }))
        };
        let one = EntityId::String("one".into());
        let mut duplicate = OpenTransaction::new(
            parent, TransactionKey { tx_id: TxId(2), system_time: Timestamp(150) }, &options, &context,
        )?;
        duplicate.footprint.reach(world, (record.clone(), memory.reserve(4096)?));
        let inherited_key = [write(WorldShadow::Present(fact(&one, b"inherited")), &one)?];
        duplicate.apply(&inherited_key[0]).await?;
        assert_eq!(duplicate.check_final_constraints(&inherited_key).await.unwrap_err().code, "rtdb.owned/unique-taken");

        let held = OwnedWorld {
            mode: WorldClockMode::Held { start: cut.system_time },
            ..record.clone()
        };
        let mut timed = OpenTransaction::new(
            cap.snapshot()?, TransactionKey { tx_id: TxId(3), system_time: Timestamp(300) },
            &options, &context,
        )?;
        timed.footprint.reach(world, (held, memory.reserve(4096)?));
        timed.footprint.overlay_at(world, Timestamp(700));
        timed.apply(&inherited_key[0]).await?;
        assert_eq!(
            timed.check_final_constraints(&inherited_key).await.unwrap_err().code,
            "rtdb.owned/unique-taken",
        );

        let first = [write(WorldShadow::Present(fact(&one, b"one")), &one)?];
        let [Operation::Public(operation)] = &first else { unreachable!() };
        let source = SourceTransaction::new(vec![operation.clone()], options.clone(), &memory)?;
        let bytes = source.encode()?;
        let message = rtdb_format::envelope::SourceMessage::decode(bytes.as_slice())?.unwrap();
        let replay = SourceTransaction::decode(&message, &memory)?;
        let [Operation::Public(TxOp::OwnedArrowDocs { .. })] = replay.operations.as_slice() else {
            panic!("expected an Arrow world shadow");
        };
        assert_eq!(replay.body_digest()?, source.body_digest()?);
        let base = cap.snapshot()?;
        let key = TransactionKey { tx_id: TxId(3), system_time: Timestamp(300) };
        let catalog = OwnedRelation::world_catalog();
        let catalog_table = catalog.table("owner");
        let mut catalog_write = OpenTransaction::new(base.clone(), key, &options, &context)?;
        let catalog_document = record.record();
        let catalog_rows = crate::Documents::new(vec![catalog_document.clone()], &memory)?;
        catalog_write.write_owned(&catalog, &catalog_rows, None, None, true).await?;
        let mut row_catalog = TransactionBuffer::new(base.clone(), key, Arc::clone(&memory))?;
        row_catalog.put(catalog_table.clone(), catalog_document, Interval::ALL)?;
        let row_catalog = row_catalog.stage()?;
        let arrow_catalog = catalog_write.buffer.stage()?;
        let encode_table = |write: &StagedWrite| {
            let batch = write.tables()[&catalog_table].batch().unwrap().arrow();
            crate::ipc::encode(batch.schema_ref(), [batch], &memory)
        };
        assert_eq!(encode_table(&row_catalog)?.as_slice(), encode_table(&arrow_catalog)?.as_slice());
        let mut accepted = OpenTransaction::new(
            base.clone(), key, &options, &context,
        )?;
        accepted.footprint.reach(world, (record.clone(), memory.reserve(4096)?));
        accepted.apply(&first[0]).await?;
        accepted.check_final_constraints(&first).await?;
        let mut typed = OpenTransaction::new(base, key, &options, &context)?;
        typed.footprint.reach(world, (record.clone(), memory.reserve(4096)?));
        typed.apply(&replay.operations[0]).await?;
        typed.check_final_constraints(&replay.operations).await?;
        let table = overlay.table("owner");
        let encode = |snapshot: Snapshot| -> Result<_> {
            let batch = snapshot.iter_segments(&table).flat_map(|segment| segment.batches()).next().unwrap().arrow();
            crate::ipc::encode(batch.schema_ref(), [batch], &memory)
        };
        assert_eq!(encode(typed.snapshot()?)?.as_slice(), encode(accepted.snapshot()?)?.as_slice());

        let two = EntityId::String("two".into());
        let before = accepted.snapshot()?;
        let ordered = TransactionKey { tx_id: TxId(4), system_time: Timestamp(400) };
        let mut duplicate = OpenTransaction::new(before.clone(), ordered, &options, &context)?;
        duplicate.footprint.reach(world, (record.clone(), memory.reserve(4096)?));
        let local_key = [write(WorldShadow::Present(fact(&two, b"one")), &two)?];
        duplicate.apply(&local_key[0]).await?;
        assert_eq!(duplicate.check_final_constraints(&local_key).await.unwrap_err().code, "rtdb.owned/unique-taken");

        let claim = write(WorldShadow::Present(fact(&two, b"two")), &two)?;
        let mut overflow = OpenTransaction::new(before.clone(), ordered, &options, &context)?;
        overflow.footprint.reach(world, (record.clone(), memory.reserve(4096)?));
        overflow.apply(&claim).await?;
        assert_eq!(
            overflow.check_final_constraints(std::slice::from_ref(&claim)).await.unwrap_err().code,
            "rtdb.owned/capacity-exceeded"
        );
        let replacement = [
            write(WorldShadow::Present(fact(&two, b"inherited")), &two)?,
            write(WorldShadow::Deleted, &inherited)?,
        ];
        let mut accepted = OpenTransaction::new(before, ordered, &options, &context)?;
        accepted.footprint.reach(world, (record, memory.reserve(4096)?));
        for write in &replacement { accepted.apply(write).await?; }
        accepted.check_final_constraints(&replacement).await
    }

    #[tokio::test]
    async fn owned_unique_claims_use_the_complete_valid_interval() -> Result<()> {
        use rtdb_types::{EntityId, OwnedRelation};
        use rtdb_fold::OwnedSchema;

        let memory = MemoryBudget::new(1 << 24);
        let context = ResolveContext { footprint_grants: Default::default(), decision_clock: None,
            write_event_origins: false,
            owned_witness_scope: Some(rtdb_format::PlacedAttemptScope::new("valid-unique", 1)?),
            world_constraints: None,
            database: "application".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory),
            query_options: QueryOptions::default(),
            scan_accelerators: Default::default(), path_extension: None,
            cancellation: CancellationToken::new(),
            default_tz: "UTC".into(),
            authorization: Arc::new(NoRoleChecks),
            execution_observer: None,
            tracer: None,
        };
        let state = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests())?;
        let options = SubmitOptions { user: Some("owner".into()), ..Default::default() };
        let relation = OwnedRelation::new("facts")?;
        let path = OwnedRelation::new("by-key")?;
        let schema = OwnedSchema::from_json(br#"{"fields":[
            {"name":"key","type":{"kind":"binary"},"optional":false,"nullable":false}
        ],"validity":"bounded_period"}"#)?;
        let document = |id: &EntityId| crate::Documents::new(vec![StructFields::from([
            ("_id".into(), id.as_value()),
            ("key".into(), Value::Binary(b"shared".to_vec())),
        ])], &memory);
        let before = EntityId::String("before".into());
        let next = EntityId::String("next".into());
        let correction = EntityId::String("correction".into());
        let first = TransactionKey { tx_id: TxId(1), system_time: Timestamp(100) };
        let mut tx = OpenTransaction::new(state.value().snapshot(), first, &options, &context)?;
        tx.declare_owned_relation(&relation, &schema).await?;
        tx.declare_owned_unique_path(&relation, &path, "key").await?;
        tx.write_owned(&relation, &document(&before)?, Some(Timestamp(50)), Some(Timestamp(80)), false).await?;
        tx.write_owned(&relation, &document(&next)?, Some(Timestamp(80)), Some(Timestamp(100)), false).await?;
        tx.finish_owned_unique().await?;
        let base = tx.snapshot()?;

        let second = TransactionKey { tx_id: TxId(2), system_time: Timestamp(200) };
        let mut overlapping = OpenTransaction::new(base.clone(), second, &options, &context)?;
        overlapping.write_owned(&relation, &document(&correction)?, Some(Timestamp(60)), Some(Timestamp(70)), false).await?;
        assert_eq!(overlapping.finish_owned_unique().await.unwrap_err().code, "rtdb.owned/unique-taken");

        let mut replaced = OpenTransaction::new(base.clone(), second, &options, &context)?;
        replaced.delete_owned(&relation, &before, Some(Timestamp(60)), Some(Timestamp(70))).await?;
        replaced.write_owned(&relation, &document(&correction)?, Some(Timestamp(60)), Some(Timestamp(70)), false).await?;
        replaced.finish_owned_unique().await?;
        let corrected = replaced.snapshot()?;
        for (snapshot, at, expected) in [
            (base, 65, Some(&before)),
            (corrected.clone(), 59, Some(&before)),
            (corrected.clone(), 60, Some(&correction)),
            (corrected.clone(), 70, Some(&before)),
            (corrected.clone(), 80, Some(&next)),
            (corrected, 100, None),
        ] {
            let query = context.query_context(snapshot, second.system_time, "UTC", None)?;
            let hit = rtdb_query::lookup_owned_unique(
                query, "owner", &relation, &path, "key", b"shared", Timestamp(at),
            ).await?;
            match expected {
                Some(id) => {
                    let hit = hit.expect("expected a unique occupant");
                    assert_eq!(rtdb_query::owned_row_revision(hit.row.batch(), 0, id, &memory)?, hit.revision);
                },
                None => assert!(hit.is_none()),
            }
        }
        Ok(())
    }

    #[test]
    fn error_transaction_keys_preserve_jvm_instant_text() {
        for (micros, text) in [(0, "1970-01-01T00:00:00Z"), (-1, "1969-12-31T23:59:59.999999Z"), (1000, "1970-01-01T00:00:00.001Z"), (946_684_800_000_000, "2000-01-01T00:00:00Z")] {
            assert_eq!(T::instant(Timestamp(micros).into()).unwrap(), T::Tagged { tag: "time/instant".into(), representation: Box::new(T::String(text.into())) });
        }
    }

    #[test]
    fn invalid_valid_time_errors_roundtrip_with_instant_bounds() {
        let error = interval(Timestamp(0), Timestamp(-1)).unwrap_err();
        assert_eq!(error.code, "xtdb.indexer/invalid-valid-times");
        let durable = transit::decode_anomaly(&transit::encode_anomaly(&error).unwrap()).unwrap();
        for (field, text) in [("valid-from", "1970-01-01T00:00:00Z"), ("valid-to", "1969-12-31T23:59:59.999999Z")] {
            assert_eq!(transit::from_json_value(&durable.context[field]).unwrap(), T::Tagged { tag: "time/instant".into(), representation: Box::new(T::String(text.into())) });
        }
    }

    /// The events a mutation's output writes when every cell is read through `read_value`, as each row once was.
    async fn events_read_row_by_row(mut cursor: QueryCursor, kind: MutationKind, iids: &rtdb_types::TableIids, system_time: Timestamp) -> Vec<StoredEvent> {
        let mut events = Vec::new();
        while let Some(batch) = cursor.next_batch().await.unwrap() {
            let (batch, schema) = (batch.batch(), batch.batch().schema());
            let cell = |name: &str, row| { let index = schema.index_of(name).unwrap(); rtdb_columnar::read_value(schema.field(index), batch.column(index).as_ref(), row).unwrap() };
            for row in 0..batch.num_rows() {
                let iid = match kind {
                    MutationKind::Put => {
                        let Value::Struct(document) = cell("doc", row) else { panic!("a document") };
                        iids.of(&document.get("_id").expect("an _id").entity_id().unwrap())
                    }
                    _ => { let Value::FixedSizeBinary(iid) = cell("_iid", row) else { panic!("an IID") }; Iid::from_slice(&iid).unwrap() }
                };
                let valid_time = match kind { MutationKind::Erase => Interval::ALL, _ => interval(timestamp(&cell("_valid_from", row), system_time).unwrap(), timestamp(&cell("_valid_to", row), Timestamp::MAX).unwrap()).unwrap() };
                let operation = match kind { MutationKind::Put => { let Value::Struct(document) = cell("doc", row) else { panic!("a document") }; StoredOperation::Put(document) }, MutationKind::Delete => StoredOperation::Delete, MutationKind::Erase => StoredOperation::Erase };
                events.push(StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid, system_from: system_time, valid_time, operation, recency: None });
            }
        }
        events
    }

    #[test]
    fn scalar_mutation_put_reuses_canonical_buffers_and_preserves_encoded_events() {
        use arrow_array::{BooleanArray, FixedSizeBinaryArray, Int64Array, StringArray, StructArray, TimestampMicrosecondArray, types::Int64Type};
        use arrow_buffer::{BooleanBuffer, NullBuffer, ScalarBuffer};
        use arrow_schema::{Field, TimeUnit as ArrowTimeUnit};

        let memory = MemoryBudget::new(1 << 24);
        let query_memory = MemoryBudget::new(1 << 24);
        let ids = Arc::new(Int64Array::from(vec![1, 2]));
        let clean_null = Arc::new(Int64Array::new(ScalarBuffer::from(vec![8, 0]), Some(NullBuffer::from(vec![true, false]))));
        let strings = Arc::new(StringArray::from(vec!["first", "second"]));
        let sliced = Arc::new(StringArray::from(vec!["prefix", "a", "b", "suffix"]).slice(1, 2));
        let flags = Arc::new(BooleanArray::new(BooleanBuffer::new(vec![0b1111_1101].into(), 0, 2), None));
        let make_documents = |cells: Vec<bool>| StructArray::try_new(vec![
            Arc::new(Field::new("_id", DataType::Int64, false)),
            Arc::new(Field::new("n", DataType::Int64, true)),
            Arc::new(Field::new("nulls", DataType::Int64, true)),
            Arc::new(Field::new("s", DataType::Utf8, false)),
            Arc::new(Field::new("slice", DataType::Utf8, false)),
            Arc::new(Field::new("flags", DataType::Boolean, false)),
            Arc::new(Field::new("clean_null", DataType::Int64, true)),
        ].into(), vec![ids.clone(),
            Arc::new(Int64Array::new(ScalarBuffer::from(vec![7, 99]), Some(NullBuffer::from(cells)))),
            Arc::new(Int64Array::from(vec![None::<i64>; 2])), strings.clone(), sliced.clone(), flags.clone(), clean_null.clone(),
        ], None).unwrap();
        let iids = FixedSizeBinaryArray::try_from_iter([[1_u8; 16], [2; 16]].into_iter()).unwrap();
        let times = DataType::Timestamp(ArrowTimeUnit::Microsecond, Some("UTC".into()));
        let make_columns = |cells| -> Vec<ArrayRef> { vec![Arc::new(iids.clone()),
            Arc::new(TimestampMicrosecondArray::from(vec![None, Some(1)]).with_timezone("UTC")),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(12), None]).with_timezone("UTC")),
            Arc::new(make_documents(cells)),
        ] };
        let columns = make_columns(vec![true, false]);
        let schema = Arc::new(Schema::new(vec![Field::new("_iid", DataType::FixedSizeBinary(16), false),
            Field::new("_valid_from", times.clone(), true), Field::new("_valid_to", times, true),
            Field::new("doc", columns[3].data_type().clone(), false),
        ]));
        let output = OwnedBatch::new(RecordBatch::try_new(Arc::clone(&schema), columns).unwrap(), &query_memory).unwrap();
        let system_time = Timestamp(10);
        let mut events = Vec::new();
        mutation_events(output.batch(), MutationKind::Put, system_time, |event| { events.push(event); Ok(()) }).unwrap();
        let expected = rtdb_index::IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap();
        let copied = mutation_put_batches(output.batch(), &[], system_time, &memory).unwrap().unwrap();

        let put = mutation_put_batch(&output, system_time, &memory).unwrap().unwrap();

        assert_eq!(put.batch(), expected.arrow());
        let encode = |batch: &RecordBatch| crate::ipc::encode(batch.schema_ref(), [batch], &memory).unwrap();
        assert_eq!(encode(put.batch()).as_slice(), encode(copied.batch()).as_slice());
        let content = put.batch().column_by_name("op").unwrap().as_union().child(2).as_struct();
        assert_eq!(content.column(0).as_primitive::<Int64Type>().values().as_ptr(), ids.values().as_ptr());
        assert_eq!(content.column(1).as_primitive::<Int64Type>().value(1), 0);
        assert_eq!(content.column(3).as_string::<i32>().value_data().as_ptr(), strings.value_data().as_ptr());
        assert_eq!(content.column(4).as_string::<i32>().value_offsets(), &[0, 1, 2]);
        assert_eq!(content.column(4).as_string::<i32>().value_data(), b"ab");
        assert_eq!(content.column(5).as_boolean().values().inner().as_slice(), &[1]);
        assert_eq!(content.column(6).as_primitive::<Int64Type>().values().as_ptr(), clean_null.values().as_ptr());
        let escaped = content.column(0).clone();
        drop(output);
        assert!(query_memory.used_bytes() > 0);
        drop(put);
        assert!(query_memory.used_bytes() > 0);
        drop(escaped);
        assert_eq!(query_memory.used_bytes(), 0);

        let null_first = RecordBatch::try_new(Arc::clone(&schema), make_columns(vec![false, true])).unwrap();
        let null_first = OwnedBatch::new(null_first, &query_memory).unwrap();
        assert!(mutation_put_batch(&null_first, system_time, &memory).unwrap().is_none());

        let mut invalid_times = make_columns(vec![true, false]);
        invalid_times[2] = Arc::new(TimestampMicrosecondArray::from(vec![Some(12), Some(0)]).with_timezone("UTC"));
        let invalid_times = OwnedBatch::new(RecordBatch::try_new(schema, invalid_times).unwrap(), &query_memory).unwrap();
        assert!(mutation_put_batch(&invalid_times, system_time, &memory).unwrap().is_none());
        let error = mutation_events(invalid_times.batch(), MutationKind::Put, system_time, |_| {
            memory.reserve(memory.limit_bytes())?;
            Ok(())
        }).unwrap_err();
        assert_eq!(error.code, "rtdb/memory-budget-exceeded");
    }

    #[test]
    fn mutation_runs_gather_sparse_union_offsets_with_nullable_vectors() {
        use arrow_array::{StructArray, UnionArray};
        use arrow_buffer::ScalarBuffer;
        use arrow_schema::{Field, UnionFields};

        let memory = MemoryBudget::new(1 << 24);
        let vector = Value::FixedSizeList(vec![Value::F32(-0.0), Value::Null].into());
        let ty = vector.logical_type().maybe();
        let data = rtdb_columnar::copy_array(&ty, &[vector.clone(), Value::Null, vector]).unwrap();
        let source = StructArray::new(
            vec![rtdb_columnar::to_field("vector", &ty).unwrap()].into(), vec![data], None,
        );
        let fields = UnionFields::try_new([3, 5], [
            Field::new("struct", source.data_type().clone(), false), Field::new("null", DataType::Null, true),
        ]).unwrap();
        let input = UnionArray::try_new(fields, ScalarBuffer::from(vec![3, 3, 5, 3]), Some(ScalarBuffer::from(vec![2, 1, 0, 0])), vec![
            Arc::new(source), Arc::new(arrow_array::NullArray::new(1)),
        ]).unwrap();
        let (source, _) = mutation_document(&input, 0).unwrap();
        assert_eq!(mutation_document_run(&input, 0, source), 2);
        assert!(mutation_document(&input, 2).is_none());
        let read_header = |row| Ok(EventHeader {
            position: None,
            commit_position: 0, iid: Iid([row as u8; 16]), system_from: Timestamp(10),
            valid_time: Interval::ALL, op: EventOp::Put,
        });
        let owned = mutation_run_batch(&input, source, 0..2, read_header, &memory).unwrap().unwrap();
        let put = owned.batch().column_by_name("op").unwrap().as_union().child(2).as_struct();
        assert_eq!(put.len(), 2);
        assert_eq!(put.fields(), source.fields());
        let vector = put.column(0).as_fixed_size_list();
        assert!(vector.is_null(1));
        let items = vector.values().as_primitive::<arrow_array::types::Float32Type>();
        assert_eq!(items.value(0).to_bits(), (-0.0_f32).to_bits());
        assert!(items.is_null(1));
    }

    #[test]
    fn mutation_run_gathers_alternating_legs_of_the_same_struct_layout() {
        use arrow_array::{StructArray, UnionArray, Float64Array};
        use arrow_buffer::ScalarBuffer;
        use arrow_schema::{Field, UnionFields};

        let memory = MemoryBudget::new(1 << 24);
        let list = |value| Arc::new(arrow_array::FixedSizeListArray::new(
            Arc::new(Field::new("item", DataType::Float64, true)), 2,
            Arc::new(Float64Array::from(vec![Some(value), None])), None,
        )) as ArrayRef;
        let doc = |value| {
            let data = list(value);
            StructArray::new(vec![Field::new("vector", data.data_type().clone(), false)].into(), vec![data], None)
        };
        let a = doc(-0.0);
        let b = doc(7.0);
        let fields = UnionFields::try_new([3, 5], [
            Field::new("first", a.data_type().clone(), false), Field::new("second", b.data_type().clone(), false),
        ]).unwrap();
        let input = UnionArray::try_new(fields, ScalarBuffer::from(vec![5, 3, 5, 3]), Some(ScalarBuffer::from(vec![0; 4])), vec![
            Arc::new(a), Arc::new(b),
        ]).unwrap();
        let (source, _) = mutation_document(&input, 0).unwrap();
        assert_eq!(alternating_document_run(&input, 0, source), 4);
        let batch = mutation_run_batch(&input, source, 0..4, |row| Ok(EventHeader {
            position: None,
            commit_position: 0, iid: Iid([row as u8; 16]), system_from: Timestamp(10),
            valid_time: Interval::ALL, op: EventOp::Put,
        }), &memory).unwrap().unwrap();
        let put = batch.batch().column_by_name("op").unwrap().as_union().child(2).as_struct();
        let values = put.column(0).as_fixed_size_list().values().as_primitive::<arrow_array::types::Float64Type>();
        assert_eq!(values.iter().map(|value| value.map(f64::to_bits)).collect::<Vec<_>>(), [
            Some(7.0_f64.to_bits()), None, Some((-0.0_f64).to_bits()), None,
            Some(7.0_f64.to_bits()), None, Some((-0.0_f64).to_bits()), None,
        ]);
    }

    #[test]
    fn alternating_mutation_run_admits_distinct_sources_and_selected_payload() {
        use arrow_array::{StringArray, StructArray, UnionArray};
        use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
        use arrow_schema::{Field, UnionFields};

        let rows = 64;
        let make_input = |masked_bytes: usize, pick| {
            let document = |first| {
                let mut values = vec![b'x'; 1 + masked_bytes];
                values[0] = first;
                let offsets = OffsetBuffer::new(ScalarBuffer::from(vec![0, 1, (1 + masked_bytes) as i32]));
                let column = StringArray::new(offsets, values.into(), Some(NullBuffer::from(vec![true, false])));
                StructArray::new(vec![Field::new("payload", DataType::Utf8, true)].into(), vec![Arc::new(column)], None)
            };
            let a = document(b'a');
            let b = document(b'b');
            let fields = UnionFields::try_new([3, 5], [
                Field::new("a", a.data_type().clone(), false), Field::new("b", b.data_type().clone(), false),
            ]).unwrap();
            let types = (0..rows).map(|row| if row % 2 == 0 { 5_i8 } else { 3 }).collect::<Vec<_>>();
            UnionArray::try_new(fields, types.into(), Some(vec![pick; rows].into()), vec![Arc::new(a), Arc::new(b)]).unwrap()
        };
        let read_header = |row| Ok(EventHeader {
            position: None,
            commit_position: 0, iid: Iid([row as u8; 16]), system_from: Timestamp(10),
            valid_time: Interval::ALL, op: EventOp::Put,
        });
        let memory = MemoryBudget::new(100_000);
        let input = make_input(2400, 0);
        let (source, _) = mutation_document(&input, 0).unwrap();
        assert!(source.get_array_memory_size() <= 4096);
        let gathered = mutation_run_batch(&input, source, 0..rows, read_header, &memory).unwrap().unwrap();
        let put = gathered.batch().column_by_name("op").unwrap().as_union().child(2).as_struct();
        let strings = put.column(0).as_string::<i32>();
        let events = rtdb_format::data::EventBatch::new(gathered.batch().clone()).unwrap();
        for row in 0..rows {
            assert_eq!(strings.value(row), if row % 2 == 0 { "b" } else { "a" });
            assert_eq!(events.header(row).unwrap().iid, read_header(row).unwrap().iid);
        }
        drop(events);
        drop(gathered);
        assert_eq!(memory.used_bytes(), 0);

        let masked = make_input(2400, 1);
        let (source, _) = mutation_document(&masked, 0).unwrap();
        let error = mutation_run_batch(&masked, source, 0..rows, read_header, &memory).unwrap_err();
        assert_eq!(error.code, "rtdb/memory-budget-exceeded");
        assert_eq!(memory.used_bytes(), 0);

        let large = make_input(5000, 0);
        let (source, _) = mutation_document(&large, 0).unwrap();
        assert!(mutation_run_batch(&large, source, 0..rows, read_header, &memory).unwrap().is_none());
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn staged_mutation_puts_have_the_same_bytes_under_any_budget_that_admits_them() -> Result<()> {
        use arrow_array::{FixedSizeBinaryArray, Float64Array, StructArray, TimestampMicrosecondArray, UnionArray};
        use arrow_buffer::ScalarBuffer;
        use arrow_schema::{Field, Schema, TimeUnit as ArrowTimeUnit, UnionFields};

        let doc = |value: Value, marker: Option<i64>| {
            let ty = value.logical_type();
            let data = rtdb_columnar::copy_array(&ty, &[value]).unwrap();
            let mut fields = vec![rtdb_columnar::to_field("vector", &ty).unwrap(), Field::new("tag", DataType::Float64, true)];
            let mut columns = vec![data, Arc::new(Float64Array::from(vec![Some(1.0)])) as ArrayRef];
            if let Some(marker) = marker {
                fields.push(Field::new("marker", DataType::Int64, false));
                columns.push(Arc::new(arrow_array::Int64Array::from(vec![marker])));
            }
            StructArray::new(fields.into(), columns, None)
        };
        let a = doc(Value::list(vec![Value::F32(-0.0), Value::Null]), None);
        let b = doc(Value::list(vec![Value::F64(3.0), Value::Null]), Some(42));
        let legs = UnionFields::try_new([3, 5], [
            Field::new("first", a.data_type().clone(), false), Field::new("second", b.data_type().clone(), false),
        ]).unwrap();
        let documents = UnionArray::try_new(legs, ScalarBuffer::from(vec![3, 5, 3, 5]), Some(ScalarBuffer::from(vec![0; 4])), vec![
            Arc::new(a), Arc::new(b),
        ]).unwrap();
        let times = DataType::Timestamp(ArrowTimeUnit::Microsecond, Some("UTC".into()));
        let schema = Arc::new(Schema::new(vec![Field::new("_iid", DataType::FixedSizeBinary(16), false),
            Field::new("_valid_from", times.clone(), true), Field::new("_valid_to", times, true),
            Field::new("doc", documents.data_type().clone(), false),
        ]));
        let page = RecordBatch::try_new(schema, vec![
            Arc::new(FixedSizeBinaryArray::try_from_iter((1_u8..=4).map(|id| [id; 16])).unwrap()),
            Arc::new(TimestampMicrosecondArray::from(vec![None::<i64>; 4]).with_timezone("UTC")),
            Arc::new(TimestampMicrosecondArray::from(vec![None::<i64>; 4]).with_timezone("UTC")),
            Arc::new(documents),
        ]).unwrap();
        let table = TableRef::new("public", "vectors");
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let encoding = MemoryBudget::new(1 << 24);
        let staged = |limit: usize| -> Result<Vec<u8>> {
            let memory = MemoryBudget::new(limit);
            let context = ResolveContext {
                footprint_grants: Default::default(), decision_clock: None, write_event_origins: false,
                owned_witness_scope: None, world_constraints: None, database: "xtdb".into(),
                storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
                memory: Arc::clone(&memory), query_options: QueryOptions::default(),
                scan_accelerators: Default::default(), path_extension: None, cancellation: CancellationToken::new(),
                default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
                execution_observer: None, tracer: None,
            };
            let base = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests())?;
            let options = SubmitOptions::default();
            let mut tx = OpenTransaction::new(base.snapshot(), key, &options, &context)?;
            let page = OwnedBatch::new(page.clone(), &memory)?;
            tx.stage_mutation_puts(&table, &page, key.system_time)?;
            let writes = tx.buffer.stage()?;
            let batch = writes.tables()[&table].batch().expect("the page stages puts").arrow();
            Ok(crate::ipc::encode(batch.schema_ref(), [batch], &encoding)?.as_slice().to_vec())
        };
        let ample = staged(1 << 24)?;
        let mut refused = false;
        for limit in (16 << 10..=1 << 20).step_by(8 << 10) {
            match staged(limit) {
                Ok(bytes) => assert_eq!(bytes, ample, "a {limit}-byte budget changed the staged bytes"),
                Err(error) => { assert_eq!(error.code, "rtdb/memory-budget-exceeded"); refused = true; }
            }
        }
        assert!(refused, "the smallest budgets refuse the page instead of staging another layout");
        Ok(())
    }

    #[test]
    fn heterogeneous_mutation_batch_matches_the_event_schema_and_bytes_of_individual_puts() {
        use arrow_array::{Float64Array, StructArray, UnionArray};
        use arrow_buffer::{NullBuffer, ScalarBuffer};
        use arrow_schema::{Field, UnionFields};

        let memory = MemoryBudget::new(1 << 24);
        let doc = |value: Value, marker: Option<i64>| {
            let ty = value.logical_type();
            let data = rtdb_columnar::copy_array(&ty, &[value]).unwrap();
            let mut fields = vec![rtdb_columnar::to_field("vector", &ty).unwrap(), Field::new("tag", DataType::Float64, true)];
            let mut columns = vec![data, Arc::new(Float64Array::from(vec![Some(1.0)]))];
            if let Some(marker) = marker {
                fields.push(Field::new("marker", DataType::Int64, false));
                columns.push(Arc::new(arrow_array::Int64Array::from(vec![marker])));
            }
            StructArray::new(fields.into(), columns, None)
        };
        let a = doc(Value::list(vec![Value::F32(-0.0), Value::Null]), None);
        let b = doc(Value::list(vec![Value::F64(3.0), Value::Null]), Some(42));
        let fields = UnionFields::try_new([3, 5], [
            Field::new("first", a.data_type().clone(), false), Field::new("second", b.data_type().clone(), false),
        ]).unwrap();
        let input = UnionArray::try_new(fields, ScalarBuffer::from(vec![3, 5, 3, 5]), Some(ScalarBuffer::from(vec![0; 4])), vec![
            Arc::new(a), Arc::new(b),
        ]).unwrap();
        let target = TableRef::new("public", "vectors");
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let header = |row| Ok(EventHeader { position: None, commit_position: 0, iid: Iid([row as u8; 16]),
            system_from: key.system_time, valid_time: Interval::ALL, op: EventOp::Put });
        let base = Snapshot::new(Arc::new(rtdb_index::TrieCatalog::default()), Arc::new(rtdb_index::TableCatalog::default()),
            Arc::new(rtdb_index::LiveIndex::new(None, rtdb_trie::TrieConfig::default())), rtdb_types::LineageKeys::for_tests());
        let mut old = TransactionBuffer::new(base.clone(), key, Arc::clone(&memory)).unwrap();
        for row in 0..input.len() {
            let (document, offset) = mutation_document(&input, row).unwrap();
            let batch = rtdb_format::data::owned_put_batch(Arc::new(document.slice(offset, 1)), &[header(row).unwrap()], None, &memory).unwrap();
            old.append_batch(&target, batch).unwrap();
        }
        let mut combined = TransactionBuffer::new(base, key, Arc::clone(&memory)).unwrap();
        let (batch, declarations) = mutation_layout_batch(&input, header, &memory).unwrap().unwrap();
        assert_eq!(declarations.get("marker"), Some(&LogicalType::Scalar(ScalarType::I64)));
        let put = batch.batch().column_by_name("op").unwrap().as_union().child(2).as_struct().slice(0, 1);
        let mut columns = put.columns().to_vec();
        let tag = put.fields().iter().position(|field| field.name() == "tag").unwrap();
        columns[tag] = Arc::new(Float64Array::new(vec![123.0].into(), Some(NullBuffer::from(vec![false]))));
        let extra = StructArray::new(put.fields().clone(), columns, None);
        let extra = rtdb_format::data::owned_put_batch(Arc::new(extra), &[header(4).unwrap()], None, &memory).unwrap();
        combined.append_assembled_put_batch(&target, batch, &declarations).unwrap();
        old.append_batch(&target, extra.clone()).unwrap();
        combined.append_batch(&target, extra).unwrap();
        let old = old.stage().unwrap();
        let combined = combined.stage().unwrap();
        let (old, combined) = (&old.tables()[&target], &combined.tables()[&target]);
        assert_eq!(old.column_types(), combined.column_types());
        let encode = |write: &rtdb_index::TableWrite| {
            let batch = write.batch().unwrap().arrow();
            crate::ipc::encode(batch.schema_ref(), [batch], &memory).unwrap()
        };
        assert_eq!(encode(old).as_slice(), encode(combined).as_slice());
    }

    #[test]
    fn heterogeneous_mutation_layout_reads_any_cell_and_reports_its_own_errors() {
        use arrow_array::{Int64Array, StringArray, StructArray, UnionArray};
        use arrow_buffer::ScalarBuffer;
        use arrow_schema::{Field, UnionFields};
        use rtdb_format::data::EncodedEvent;

        let memory = MemoryBudget::new(1 << 24);
        let a = StructArray::new(vec![Field::new("_id", DataType::Int64, false), Field::new("label", DataType::Utf8, true)].into(),
            vec![Arc::new(Int64Array::from(vec![1])), Arc::new(StringArray::from(vec![Some("one")]))], None);
        let b = StructArray::new(vec![Field::new("_id", DataType::Int64, false)].into(),
            vec![Arc::new(Int64Array::from(vec![2]))], None);
        let header = |row: usize| EventHeader { position: None, commit_position: 0, iid: Iid([row as u8; 16]),
            system_from: Timestamp(10), valid_time: Interval::ALL, op: EventOp::Put };

        let put = MutationPut { document: &a, row: 0, header: header(0) };
        assert_eq!(*put.put_cell("label", &LogicalType::Scalar(ScalarType::Utf8)).unwrap(), Value::Utf8("one".into()));
        let absent = MutationPut { document: &b, row: 0, header: header(1) };
        assert_eq!(*absent.put_cell("label", &LogicalType::Scalar(ScalarType::Utf8)).unwrap(), Value::Null);
        assert_eq!(*absent.put_cell("label", &LogicalType::Nothing).unwrap(), Value::Undefined);

        let fields = UnionFields::try_new([0, 1], [
            Field::new("first", a.data_type().clone(), false), Field::new("second", b.data_type().clone(), false),
        ]).unwrap();
        let input = UnionArray::try_new(fields, ScalarBuffer::from(vec![0, 1]), Some(ScalarBuffer::from(vec![0, 0])), vec![
            Arc::new(a.clone()), Arc::new(b.clone()),
        ]).unwrap();
        let (batch, _) = mutation_layout_batch(&input, |row| Ok(header(row)), &memory).unwrap().expect("differing layouts batch together");
        assert_eq!(batch.batch().num_rows(), 2);
        let refused = |row| if row == 1 { Err(Anomaly::incorrect("xtdb.indexer/invalid-valid-times", "test")) } else { Ok(header(row)) };
        let error = mutation_layout_batch(&input, refused, &memory).unwrap_err();
        assert_eq!(error.code, "xtdb.indexer/invalid-valid-times");
    }

    async fn query_rows(tx: &OpenTransaction<'_>, sql: &str) -> Result<Vec<Vec<Value>>> {
        let mut cursor = tx.open_query(sql, Vec::new()).await?;
        let mut rows = Vec::new();
        while let Some(page) = cursor.next_batch().await? {
            let batch = page.batch();
            let schema = batch.schema();
            for row in 0..batch.num_rows() {
                rows.push((0..batch.num_columns())
                    .map(|index| rtdb_columnar::read_value(schema.field(index), batch.column(index).as_ref(), row))
                    .collect::<Result<Vec<_>>>()?);
            }
        }
        Ok(rows)
    }

    #[tokio::test]
    async fn sql_inserts_patches_and_updates_store_the_iid_their_transaction_derives_from_each_id() -> Result<()> {
        let memory = MemoryBudget::new(1 << 26);
        let context = ResolveContext {
            footprint_grants: Default::default(), decision_clock: None, write_event_origins: false,
            owned_witness_scope: None, world_constraints: None, database: "xtdb".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            scan_accelerators: Default::default(), path_extension: None, cancellation: CancellationToken::new(),
            default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let base = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests())?;
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(base.snapshot(), key, &options, &context)?;
        tx.execute_sql("INSERT INTO docs RECORDS {_id: 1, v: 1}, {_id: 'two', v: 2}", None).await?;
        tx.execute_sql("PATCH INTO docs RECORDS {_id: 1, w: 3}, {_id: 3, w: 4}", None).await?;
        tx.execute_sql("UPDATE docs SET v = 5 WHERE _id = 'two'", None).await?;

        let iids = tx.iids(&TableRef::new("public", "docs"));
        let rows = query_rows(&tx, "SELECT _id, _iid FROM docs FOR ALL VALID_TIME").await?;
        let mut ids = BTreeSet::new();
        for row in &rows {
            let Value::FixedSizeBinary(iid) = &row[1] else { panic!("an iid: {row:?}") };
            assert_eq!(Iid::from_slice(iid)?, iids.of(&row[0].entity_id()?), "{row:?}");
            ids.insert(format!("{:?}", row[0]));
        }
        assert_eq!(ids.len(), 3, "{rows:?}");
        assert_eq!(query_rows(&tx, "SELECT v, w FROM docs WHERE _id = 1").await?, [vec![Value::I64(1), Value::I64(3)]],
            "the patch merges onto the inserted document");
        Ok(())
    }

    #[test]
    fn nested_dml_payloads_use_arrow_with_distinct_per_row_valid_times() {
        use arrow_array::{ArrayRef, FixedSizeBinaryArray, TimestampMicrosecondArray};
        use arrow_schema::Field;

        let memory = MemoryBudget::new(1 << 24);
        let docs = (1i64..=2).map(|id| Value::Struct(StructFields::from([
            ("_id".into(), Value::I64(id)),
            ("value".into(), Value::Struct(StructFields::from([
                ("dates".into(), Value::list(vec![Value::I64(id * 10), Value::I64(id * 11)])),
                ("flags".into(), Value::FixedSizeList(vec![Value::Bool(id == 1), Value::Bool(true)].into())),
            ]))),
        ]))).collect::<Vec<_>>();
        let doc_type = docs[0].logical_type();
        let doc_field = rtdb_columnar::to_field("doc", &doc_type).unwrap();
        let iids = (1i64..=2).map(|id| rtdb_types::LineageKeys::for_tests().table(&TableRef::new("public", "docs")).of(&rtdb_types::EntityId::Integer(id)).0).collect::<Vec<_>>();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(FixedSizeBinaryArray::try_from_iter(iids.iter()).unwrap()),
            Arc::new(TimestampMicrosecondArray::from(vec![12, 50]).with_timezone("UTC")),
            Arc::new(TimestampMicrosecondArray::from(vec![20, 75]).with_timezone("UTC")),
            rtdb_columnar::copy_array(&doc_type, &docs).unwrap(),
        ];
        let fields = vec![
            Field::new("_iid", columns[0].data_type().clone(), false),
            Field::new("_valid_from", columns[1].data_type().clone(), false),
            Field::new("_valid_to", columns[2].data_type().clone(), false),
            doc_field,
        ];
        let query_memory = MemoryBudget::new(1 << 24);
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        let batch = OwnedBatch::new(batch, &query_memory).unwrap();
        let system_time = Timestamp(10);
        let mut events = Vec::new();
        mutation_events(batch.batch(), MutationKind::Put, system_time, |event| { events.push(event); Ok(()) }).unwrap();
        let expected = rtdb_index::IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap();
        let output = mutation_put_batch(&batch, system_time, &memory).unwrap().expect("Expected Arrow mutation payload");
        drop(batch);
        assert_eq!(query_memory.used_bytes(), 0);
        assert_eq!(output.batch(), expected.arrow());
        assert_eq!(events[0].valid_time, Interval::from_micros(12, 20).unwrap());
        assert_eq!(events[1].valid_time, Interval::from_micros(50, 75).unwrap());
    }

    fn tombstone_selection(
        iids: Vec<Option<[u8; 16]>>, from: Vec<Option<i64>>, to: Vec<Option<i64>>,
    ) -> RecordBatch {
        use arrow_array::{FixedSizeBinaryArray, TimestampMicrosecondArray};

        RecordBatch::try_from_iter([
            ("_iid", Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(iids.into_iter(), 16).unwrap()) as ArrayRef),
            ("_valid_from", Arc::new(TimestampMicrosecondArray::from(from).with_timezone("Australia/Sydney"))),
            ("_valid_to", Arc::new(TimestampMicrosecondArray::from(to).with_timezone("UTC"))),
        ]).unwrap()
    }

    #[test]
    fn tombstone_pages_keep_ordinals_and_replica_bytes_across_mixed_writes() -> Result<()> {
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let table = TableRef::new("public", "items");
        let other = TableRef::new("public", "other");
        let memory = MemoryBudget::new(1 << 24);
        let input_memory = MemoryBudget::new(1 << 24);
        let base = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests())?;
        let stage = |typed| {
            let mut buffer = TransactionBuffer::new(base.snapshot(), key, Arc::clone(&memory))?;
            let page = OwnedBatch::new(tombstone_selection(
                vec![Some([1; 16]), Some([2; 16]), Some([3; 16]), Some([4; 16])],
                vec![None, None, Some(20), None], vec![None, Some(40), None, None],
            ), &input_memory)?;
            let selection = page.batch().slice(1, 2);
            let tombstones = |buffer: &mut TransactionBuffer, table, kind| {
                if typed { stage_mutation_tombstones(buffer, table, &selection, kind, key.system_time, &memory) }
                else { mutation_events(&selection, kind, key.system_time, |event| buffer.append_to(table, event).map(drop)) }
            };
            let document = StructFields::from([("_id".into(), Value::I64(1))]);
            buffer.put(table.clone(), document.clone(), Interval::ALL)?;
            tombstones(&mut buffer, &table, MutationKind::Delete)?;
            tombstones(&mut buffer, &other, MutationKind::Erase)?;
            let fields = document.iter().map(|(name, value)| (name.clone(), value.logical_type())).collect();
            let put = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None,
                iid: buffer.iids(&table).of(&EntityId::Integer(1)), system_from: key.system_time, valid_time: Interval::ALL,
                operation: StoredOperation::Put(document), recency: None };
            buffer.append_batch(&table, rtdb_format::data::owned_event_batch(&[put], Some(fields), false, &memory)?)?;
            tombstones(&mut buffer, &table, MutationKind::Erase)?;
            tombstones(&mut buffer, &other, MutationKind::Delete)?;
            drop(selection);
            drop(page);
            assert_eq!(input_memory.used_bytes(), 0);
            buffer.stage()
        };
        let rows = stage(false)?;
        let batches = stage(true)?;
        for (target, ordinals) in [(&table, &[0, 1, 2, 5, 6, 7][..]), (&other, &[3, 4, 8, 9][..])] {
            let actual = batches.tables()[target].batch().unwrap();
            let expected = rows.tables()[target].batch().unwrap();
            let bytes = |page: &RecordBatch| crate::ipc::encode(page.schema_ref(), [page], &memory);
            assert_eq!(bytes(actual.arrow())?.as_slice(), bytes(expected.arrow())?.as_slice());
            let positions = (0..actual.len()).map(|row| actual.header(row).unwrap().position.unwrap().ordinal).collect::<Vec<_>>();
            assert_eq!(positions.as_slice(), ordinals);
        }
        let actual = batches.tables()[&table].batch().unwrap();
        let headers = (1..=2).map(|row| actual.header(row).unwrap()).collect::<Vec<_>>();
        assert_eq!(headers[0].iid, Iid([2; 16]));
        assert_eq!(headers[0].valid_time, Interval::from_micros(10, 40)?);
        assert_eq!(headers[1].iid, Iid([3; 16]));
        assert_eq!(headers[1].valid_time, Interval::new(Timestamp(20), Timestamp::MAX)?);
        assert_eq!(actual.header(4)?.valid_time, Interval::ALL);
        Ok(())
    }

    #[test]
    fn tombstone_page_fallback_keeps_row_errors_and_empty_schema_validation() -> Result<()> {
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let table = TableRef::new("public", "items");
        let base = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests())?;
        let page = tombstone_selection(vec![Some([1; 16]), Some([2; 16]), None],
            vec![None, Some(20), None], vec![None, Some(20), None]);
        for (budget, error) in [(1, "rtdb/memory-budget-exceeded"), (1 << 20, "xtdb.indexer/invalid-valid-times")] {
            let memory = MemoryBudget::new(budget);
            let mut buffer = TransactionBuffer::new(base.snapshot(), key, Arc::clone(&memory))?;
            let actual = stage_mutation_tombstones(&mut buffer, &table, &page, MutationKind::Delete, key.system_time, &memory).unwrap_err();
            assert_eq!(actual.code, error);
        }

        let memory = MemoryBudget::new(1 << 20);
        let mut buffer = TransactionBuffer::new(base.snapshot(), key, Arc::clone(&memory))?;
        let empty = page.slice(0, 0);
        stage_mutation_tombstones(&mut buffer, &table, &empty, MutationKind::Delete, key.system_time, &memory)?;
        assert!(!buffer.has_pending_table(&table));
        let missing = empty.project(&[0]).unwrap();
        let error = stage_mutation_tombstones(&mut buffer, &table, &missing, MutationKind::Delete, key.system_time, &memory).unwrap_err();
        assert_eq!(error.code, "rtdb.tx/mutation-schema");

        let untyped_bounds = RecordBatch::try_from_iter([
            ("_iid", Arc::clone(page.slice(0, 1).column(0))),
            ("_valid_from", Arc::new(arrow_array::NullArray::new(1))),
            ("_valid_to", Arc::new(arrow_array::NullArray::new(1))),
        ]).unwrap();
        stage_mutation_tombstones(&mut buffer, &table, &untyped_bounds, MutationKind::Delete, key.system_time, &memory)?;
        let writes = buffer.stage()?;
        let event = writes.tables()[&table].batch().unwrap().header(0)?;
        assert_eq!(event.valid_time, Interval::new(key.system_time, Timestamp::MAX)?);
        Ok(())
    }

    #[tokio::test]
    async fn a_positioned_purge_bucket_preserves_coverage_row_order_and_replica_bytes() -> Result<()> {
        let memory = MemoryBudget::new(1 << 24);
        let context = ResolveContext {
            footprint_grants: Default::default(), decision_clock: None,
            write_event_origins: false, owned_witness_scope: None,
            world_constraints: None, database: "application".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(), scan_accelerators: Default::default(), path_extension: None,
            cancellation: CancellationToken::new(), default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let options = SubmitOptions::default();
        let prior = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let key = TransactionKey { tx_id: TxId(2), system_time: Timestamp(20) };
        let base = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests())?;
        let owner = "owner";
        let relation = OwnedRelation::new("facts")?;
        let table = relation.purge_floor_table(owner);
        let uuid = EntityId::Uuid([200; 16]);
        let bucket = StructFields::from([
            ("_id".into(), uuid.as_value()),
            ("floors".into(), Value::list(vec![Value::Struct(StructFields::from([
                ("handle".into(), Value::Binary(uuid.handle_bytes())),
                ("at".into(), Value::I64(prior.system_time.0)),
                ("tx".into(), Value::I64(prior.tx_id.0)),
            ]))])),
        ]);
        let mut seed = TransactionBuffer::new(base.snapshot(), prior, Arc::clone(&memory))?;
        seed.put(relation.purge_table(owner), StructFields::from([("_id".into(), Value::I64(1))]), Interval::ALL)?;
        seed.put(table.clone(), bucket, Interval::ALL)?;
        seed.put(table.clone(), rtdb_query::purge_coverage_document(1), Interval::ALL)?;
        base.apply(&seed.stage()?)?;

        for with_coverage in [false, true] {
            let cut = context.query_context(base.snapshot(), key.system_time, "UTC", None)?;
            let update = rtdb_query::read_owned_purge_bucket(cut, owner, &relation, &uuid).await?.advance(&uuid, key)?;
            let arrow = update.arrow_document(&memory)?.expect("installed bucket keeps the canonical list layout");
            let mut baseline = OpenTransaction::new(base.snapshot(), key, &options, &context)?;
            let mut positioned = OpenTransaction::new(base.snapshot(), key, &options, &context)?;
            baseline.buffer.put(table.clone(), update.document(), Interval::ALL)?;
            let uuid_iid = positioned.iids(&table).of(&uuid);
            assert!(positioned.try_stage_control_put(&table, uuid_iid, Interval::ALL, arrow));
            if with_coverage {
                for transaction in [&mut baseline, &mut positioned] {
                    transaction.buffer.put(table.clone(), rtdb_query::purge_coverage_document(2), Interval::ALL)?;
                }
            }
            let baseline = baseline.buffer.stage()?;
            let positioned = positioned.buffer.stage()?;
            let expected = baseline.tables()[&table].batch().unwrap().arrow();
            let actual = positioned.tables()[&table].batch().unwrap().arrow();
            let encode = |batch: &RecordBatch| crate::ipc::encode(batch.schema_ref(), [batch], &memory);
            assert_eq!(encode(expected)?.as_slice(), encode(actual)?.as_slice());
        }
        Ok(())
    }

    #[test]
    fn a_tombstone_page_does_not_retain_a_reservation_per_row() -> Result<()> {
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let table = TableRef::new("public", "items");
        let base = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests())?;
        let memory = MemoryBudget::new(128 << 10);
        let page = tombstone_selection(vec![Some([1; 16]); 64], vec![None; 64], vec![None; 64]);
        let mut buffer = TransactionBuffer::new(base.snapshot(), key, Arc::clone(&memory))?;
        stage_mutation_tombstones(&mut buffer, &table, &page, MutationKind::Erase, key.system_time, &memory)?;
        assert_eq!(buffer.stage()?.tables()[&table].batch().unwrap().len(), 64);
        Ok(())
    }

    #[tokio::test]
    async fn receipt_retention_without_receipt_tables_skips_and_sees_what_the_transaction_snapshot_sees() -> Result<()> {
        let memory = MemoryBudget::new(1 << 26);
        let context = ResolveContext {
            footprint_grants: Default::default(), decision_clock: None, write_event_origins: false,
            owned_witness_scope: None, world_constraints: None, database: "xtdb".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            scan_accelerators: Default::default(), path_extension: None, cancellation: CancellationToken::new(),
            default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let key = TransactionKey { tx_id: TxId(64), system_time: Timestamp(10) };
        let items = TableRef::new("public", "items");
        let receipts = receipts_table();
        let tables = [
            items.clone(), receipts.clone(), crate::bounded_retry::bounded_receipts_table(),
            crate::replay_submission::replay_table(), TableRef::new("xt", rtdb_types::PLACED_ATTEMPT_OUTCOME_TABLE),
        ];
        let base = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests())?;
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(base.snapshot(), key, &options, &context)?;
        tx.buffer.put(items.clone(), StructFields::from([("_id".into(), Value::I64(1))]), Interval::new(Timestamp(10), Timestamp::MAX)?)?;
        for table in &tables { assert_eq!(tx.buffer.contains_table(table), tx.snapshot()?.contains_table(table), "{table:?}"); }
        assert!(tx.buffer.contains_table(&items) && !tx.buffer.contains_table(&receipts));

        let clock = tx.observe_retention_clock(Timestamp(10), None).await?;
        tx.retire_expired_receipts(clock).await?;
        tx.retire_placed_outcomes(clock).await?;
        assert!(tables[1..].iter().all(|table| !tx.buffer.has_pending_table(table)));

        tx.buffer.put(receipts.clone(), StructFields::from([("_id".into(), Value::Utf8("0/key".into()))]), Interval::new(Timestamp(0), Timestamp(5))?)?;
        for table in &tables { assert_eq!(tx.buffer.contains_table(table), tx.snapshot()?.contains_table(table), "{table:?}"); }
        tx.retire_expired_receipts(clock).await?;
        Ok(())
    }

    #[test]
    fn source_delete_pages_keep_the_valid_prefix_and_first_row_error() -> Result<()> {
        let memory = MemoryBudget::new(256 << 10);
        let context = ResolveContext {
            footprint_grants: Default::default(), decision_clock: None, write_event_origins: false,
            owned_witness_scope: None, world_constraints: None, database: "xtdb".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            scan_accelerators: Default::default(), path_extension: None, cancellation: CancellationToken::new(),
            default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let table = TableRef::new("public", "items");
        let base = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests())?;
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(base.snapshot(), key, &options, &context)?;
        tx.append_arrow_deletes(&table, (0u8..64).map(|id| Ok(EntityIdRef::Uuid([id; 16]))))?;

        let bad_page = (64u8..67).map(|id| {
            if id == 65 { Err(Anomaly::invalid_entity_id("Invalid source ID")) }
            else { Ok(EntityIdRef::Uuid([id; 16])) }
        });
        let hold = memory.reserve(memory.limit_bytes() - memory.used_bytes() - 1024)?;
        let error = tx.append_arrow_deletes(&table, bad_page.clone()).unwrap_err();
        assert_eq!(error.code, "rtdb/memory-budget-exceeded");
        drop(hold);
        let error = tx.append_arrow_deletes(&table, bad_page).unwrap_err();
        assert!(error.is(rtdb_types::AnomalyKind::InvalidEntityId));
        assert_eq!(error.code, "xtdb/invalid-id");

        let owned = OwnedRelation::new("items")?.table("owner");
        assert!(owned.is_owned_event_data());
        let error = tx.append_arrow_deletes(&owned, std::iter::once(Ok(EntityIdRef::Uuid([65; 16])))).unwrap_err();
        assert_eq!(error.code, "xtdb/forbidden-table");

        let cancelling_page = (65u8..68).map(|id| {
            if id == 66 { context.cancellation.cancel(); }
            Ok(EntityIdRef::Uuid([id; 16]))
        });
        let error = tx.append_arrow_deletes(&table, cancelling_page).unwrap_err();
        assert_eq!(error.code, "xtdb/transaction-cancelled");

        let writes = tx.buffer.stage()?;
        let events = writes.tables()[&table].batch().unwrap();
        assert_eq!(events.len(), 66);
        for id in 0..66u8 {
            let event = events.header(usize::from(id))?;
            assert_eq!(event.position.unwrap().ordinal, u64::from(id));
            assert_eq!(event.iid, EntityIdRef::Uuid([id; 16]).iid_in(&rtdb_types::LineageKeys::for_tests().table(&table)));
            assert_eq!(event.op, EventOp::Delete);
            assert_eq!(event.valid_time, Interval::new(key.system_time, Timestamp::MAX)?);
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_mutation_read_a_column_at_a_time_writes_the_events_a_row_by_row_read_does() {
        let memory = MemoryBudget::new(1 << 26);
        let resolve = ResolveContext { footprint_grants: Default::default(), decision_clock: None,
            write_event_origins: false,
            owned_witness_scope: None,
            world_constraints: None,
            database: "xtdb".into(), storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            scan_accelerators: Default::default(), path_extension: None,
            cancellation: CancellationToken::new(), default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let state = rtdb_index::PartitionState::empty(Default::default(), rtdb_types::LineageKeys::for_tests()).unwrap();
        let options = SubmitOptions::default();
        let system_time = Timestamp(1_000_000);
        let mut tx = OpenTransaction::new(state.value().snapshot(), TransactionKey { tx_id: TxId(0), system_time }, &options, &resolve).unwrap();
        let table = TableRef::new("public", "items");
        let instant = |micros: i64| Value::Timestamp { value: micros, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) };
        let cells: [(Value, Value, Value, Value, Value); 5] = [
            (Value::F64(f64::NAN), Value::Utf8("a".into()), Value::I64(1), instant(1_000), Value::DateDay(18_000)),
            (Value::F64(1.5), Value::Null, Value::Null, Value::Null, Value::Null),
            (Value::F64(-0.0), Value::Utf8(String::new()), Value::I64(3), instant(-1), Value::DateDay(-1)),
            (Value::Null, Value::Utf8("b".into()), Value::I64(200), instant(i64::MAX - 1), Value::DateDay(0)),
            (Value::F64(0.0), Value::Utf8("c".into()), Value::I64(-5), instant(0), Value::Null),
        ];
        for (id, (f, t, n, ts, d)) in cells.into_iter().enumerate() {
            let document = StructFields::from([("_id".into(), Value::I64(id as i64)), ("f".into(), f), ("t".into(), t), ("n".into(), n), ("ts".into(), ts), ("d".into(), d)]);
            let to = if id == 2 { Timestamp(5_000_000) } else { Timestamp::MAX };
            tx.buffer.put(table.clone(), document, Interval::new(Timestamp(id as i64 * 1000), to).unwrap()).unwrap();
        }
        let statements = [
            "UPDATE items SET f = f", "UPDATE items SET f = f * 1.01 WHERE n < 100", "UPDATE items SET t = t, ts = ts, d = d",
            "UPDATE items SET n = n + 1", "UPDATE items SET t = 'z' WHERE _id = 1", "UPDATE items SET d = d, f = 0.0 WHERE ts IS NOT NULL",
            "UPDATE items SET ts = NULL", "DELETE FROM items WHERE n = 1", "INSERT INTO copies SELECT * FROM items",
        ];
        let mut written = 0;
        for statement in statements {
            let context = || resolve.query_context(tx.snapshot().unwrap(), system_time, "UTC", None).unwrap();
            let (input, kind) = match rtdb_sql::prepare_tx(statement, &context().catalog, &Default::default()).unwrap() {
                rtdb_sql::Mutation::Put { input, .. } => (input, MutationKind::Put),
                rtdb_sql::Mutation::Delete { input, .. } => (input, MutationKind::Delete),
                _ => panic!("{statement} is a put or a delete"),
            };
            let query = PreparedQuery::new_in(input, &memory).unwrap();
            let target = if statement.starts_with("INSERT INTO copies") { TableRef::new("public", "copies") } else { table.clone() };
            let iids = tx.buffer.iids(&target);
            let expected = events_read_row_by_row(query.execute(context(), vec![]).await.unwrap(), kind, &iids, system_time).await;
            let mut cursor = query.execute_columns(context(), vec![]).await.unwrap();
            let mut actual = Vec::new();
            while let Some(batch) = cursor.next_batch().await.unwrap() {
                let page = match kind { MutationKind::Put => with_put_iids(&batch, &iids, &memory).unwrap().0, _ => batch };
                mutation_events(page.batch(), kind, system_time, |event| { actual.push(event); Ok(()) }).unwrap();
            }
            assert_eq!(format!("{actual:?}"), format!("{expected:?}"), "{statement}");
            written += actual.len();
        }
        assert!(written > 15, "the statements should write events, wrote {written}");
    }
}

/// A search index's name keys the object paths of its search files.
pub(crate) fn check_search_index_name(name: &str) -> Result<()> {
    if name.is_empty() || matches!(name, "." | "..") || name.contains(['/', '\\', '\0', '~']) {
        return Err(Anomaly::incorrect("xtdb/invalid-search-index-name", format!("Invalid search index name: {name}")));
    }
    Ok(())
}

fn check_ordered_index_name(name: &str) -> Result<()> {
    if name.is_empty() {
        return Err(Anomaly::incorrect("xtdb/invalid-index-name", "An ordered index name cannot be empty"));
    }
    Ok(())
}
