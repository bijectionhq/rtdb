use rtdb_types::transit_value::AnomalyTransitContext;
use rtdb_types::StructFields;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use async_trait::async_trait;
use arrow_array::{Array, ArrayRef, RecordBatch, cast::AsArray};
use arrow_schema::{DataType, Schema};
use rtdb_columnar::{ArrowCell, EntityIdRef, MemoryBudget, MemoryReservation, OwnedBatch};
use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_format::transit::{self, TransitValue as T};
use rtdb_index::{Snapshot, StagedWrite, TransactionBuffer};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryCursor, QueryOptions};
use rtdb_storage::cache::BufferPool;
use rtdb_types::{Anomaly, AnomalyCategory, EntityId, EventHeader, EventOp, Iid, Interval, LogicalType, PLACED_ATTEMPT_OUTCOME_TABLE, Result, ScalarType, SourcePosition, TableRef, TimeUnit, Timestamp, TransactionKey, TxId, Value, kernel::Pos};
use rtdb_format::PlacedAttempt;
use tokio_util::sync::CancellationToken;

use crate::bounded_retry::is_bounded_receipts_table;
use crate::control_order;
use crate::replay_submission::{ReplaySubmission, duplicate_replay, is_replay_table, replay_table};
use crate::resolve::{PredecessorHead, Resolve, ResolveInput, ResolveOutcome, ResolveRequest};
use crate::resolved_tx::{ResolvedInput, ResolvedTx};
use crate::source_failure::{self, SourceFailure};
use crate::system_time::{DEFAULT_SYSTEM_TIME_LEAD_MICROS, TimeReq, assign, time_refusal};
use crate::values::{BoundArgumentRow, IngestMode, plain_scalar_field};
use crate::writer::{TransactionWriter, WriteQueryCursor, WriteTransaction, WriterPublication, WriterResult};
use crate::{
    ArrowDocumentWrite, ArrowDocuments, SubmitOptions, TransactionResult, TxOp, overflow,
    UserMetadata,
    source::{Operation, SourceGuard, SourceTransaction, decode_arguments, is_reserved_write_schema, table_name},
};

mod mutation_plans;
#[cfg(test)]
use mutation_plans::MutationPlans;
mod resolution_candidate;
mod footprint_grant;
mod footprint_grant_state;
mod positioned_control;
pub use footprint_grant_state::FootprintGrantOptions;
mod retry;
mod retention;
mod sql_argument_table;

mod writer_batch;
pub use writer_batch::WriterBatch;
pub use retention::installed_receipt_time;
mod footprint;

pub const IDEMPOTENCY_GUARD_RESULT: &str = "rtdb/idempotency-guard";

pub trait TransactionAuthorization: Send + Sync {
    /// Rejects an absent principal or a principal without the reference superuser authority.
    fn check_role_membership(&self, database: &str, principal: Option<&str>) -> Result<()>;
}

#[derive(Clone)]
pub struct ResolveContext {
    pub footprint_grants: FootprintGrantOptions,
    pub decision_clock: Option<Arc<dyn crate::DecisionClock>>,
    pub write_event_origins: bool,
    pub owned_witness_scope: Option<rtdb_format::PlacedAttemptScope>,
    pub database: String,
    pub storage: Arc<BufferPool>,
    pub memory: Arc<MemoryBudget>,
    pub query_options: QueryOptions,
    pub scan_accelerators: Arc<[Arc<dyn rtdb_query::ScanAccelerator>]>,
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
    pub fn staged_rows(&self) -> Result<u64> { self.queue.iter().try_fold(0u64, |rows, tx| rows.checked_add(tx.writes().row_count()?).ok_or_else(overflow)) }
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
    pub fn resolving_snapshot(&self, durable: Snapshot) -> Result<Snapshot> {
        let writes = self.queue.iter().map(|tx| Arc::clone(tx.writes())).collect::<Vec<_>>();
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
        rtdb_types::boxed_with(self, |this| this.resolve_source_at(durable, at, position, log_time, request, context, writer)).await
            .map_err(Anomaly::from)
    }

    /// `at` is the log position reserved for the batch, which is its transaction id; `position` is where its request
    /// was read from the source log.
    async fn resolve_source_at(&mut self, durable: Snapshot, at: Pos, position: SourcePosition, log_time: Timestamp,
        request: SourceTransaction, context: &ResolveContext, writer: Option<WriterPublication<'_>>,
    ) -> std::result::Result<Arc<ResolvedTx>, SourceFailure> {
        let snapshot = self.resolving_snapshot(durable)?;
        let port: &dyn Resolve = &SqlResolve::new(context, &self.plans);
        let input = ResolveInput::Source { position, log_time, request, writer };
        let outcome = port.resolve(ResolveRequest { snapshot, at, predecessor: self.predecessor(), input }).await?;
        self.stage_resolved(outcome.resolved, outcome.receipt_time).map_err(SourceFailure::from)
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
        let key = resolved.result().tx_key();
        match control_order::source_order(
            resolved.placed_attempt().is_some(), position.0, self.resolved_head().map(|head| head.tx_id.0), key.tx_id.0,
        ) {
            control_order::SourceOrder::PlacedPositionMismatch =>
                return Err(Anomaly::fault("rtdb.tx/placed-attempt-position", "A placed attempt must match its transaction result")),
            control_order::SourceOrder::Nonadvancing =>
                return Err(Anomaly::fault("rtdb.tx/transaction-order", "Resolved transaction position does not advance its predecessor")),
            control_order::SourceOrder::Admitted => (),
        }
        if resolved.writes().tx_key() != key
            || key.system_time == Timestamp::MAX
            || !crate::system_time::advances(self.previous_system_time(), key.system_time.0)
        {
            return Err(Anomaly::fault("rtdb.tx/system-time", "Resolved transaction does not advance its predecessor's system time"));
        }
        let next_token_charge = resolved.external_token_buffer().map(|token| self.memory.reserve(token.capacity().checked_add(512).ok_or_else(overflow)?)).transpose()?;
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
        if let Some(token) = resolved.external_token_buffer() {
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
            ResolveInput::Source { position, log_time, request, writer } =>
                resolving.build_source(snapshot, at, position, log_time, request, writer).await?,
            ResolveInput::SourceAbort { position, log_time, attempt, reason, fenced } =>
                resolving.source_abort(snapshot, at, position, log_time, attempt, reason, fenced).await?,
            ResolveInput::External { position, now, system_time, token, writer } =>
                resolving.external(snapshot, at, position, now, system_time, token, writer).await?,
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
            tx.write_attempt_outcome(attempt, &result, log_time)?;
        }
        let input = attempt.map_or(ResolvedInput::Position(position), ResolvedInput::Placed);
        let resolved = ResolvedTx::new(tx.buffer.stage()?, result, input, None, &context.memory, context.write_event_origins)?;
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
        let has_source_controls = request.operations.iter().any(Operation::requires_source_order);
        let supplied_time = if refused_retry { Ok(None) } else { self.supplied_time(request.options.system_time, log_time, tx_id(at)?)? };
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
            Operation::Public(TxOp::FundedClockSlot { slot }) => Some(*slot),
            _ => None,
        });
        let slot_time = slot.map(|slot| {
            let mut count = 0;
            request.operations.retain(|operation| {
                let is_slot = matches!(operation, Operation::Public(TxOp::FundedClockSlot { .. }));
                count += usize::from(is_slot);
                !is_slot
            });
            if count != 1 || request.options.system_time.is_some() || request.guard.is_some()
                || request.idempotency_key().is_some() || attempt.is_none()
                || attempt.map(PlacedAttempt::scope) != context.owned_witness_scope
                || !request.operations.iter().any(|operation| matches!(operation,
                    Operation::Public(TxOp::FundedDeadline { .. })))
            {
                return Err(Anomaly::incorrect("rtdb.owned/invalid-clock-slot", "A clock slot requires a fresh placed transaction with a deadline"));
            }
            if !slot.funded || !request.operations.iter().any(|operation| matches!(operation,
                Operation::Public(TxOp::FundedDeadline { recheck_at_staging: true, log_before: Some(cutoff), .. })
                    if slot.reading.0.checked_add(1_000_000).is_some_and(|end| cutoff.before().0 <= end)
            )) {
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
        let operations = request.operations.as_slice();
        let staging_deadline = operations.iter().find_map(|operation| match operation {
            Operation::Public(TxOp::FundedDeadline { until, recheck_at_staging: true, log_before }) => Some((*until, *log_before)),
            _ => None,
        });
        let mut failed_op = None;
        let mut outcome = if let Some(error) = retry_error.or(supplied_time.err()).or(slot_time.err()) {
            Err(error)
        } else if has_source_controls && matches!(request.guard, Some(SourceGuard::Bounded(_))) {
            Err(Anomaly::incorrect("rtdb/idempotency-owned-scope", "Bounded application retry metadata is supported on ordinary transactions"))
        } else if staging_deadline.is_some() && (attempt.is_none() || attempt.map(PlacedAttempt::scope) != context.owned_witness_scope
            || request.guard.is_some() || request.idempotency_key().is_some()) {
            Err(Anomaly::incorrect("rtdb.owned/staging-deadline", "A staging deadline requires a fresh placed source attempt"))
        } else if let Some(replay) = replay && let Err(error) = tx.check_replay_marker(replay, receipt_time).await {
            Err(error)
        } else {
            let mut outcome = if has_source_controls {
                tx.check_source_controls(operations, attempt.map(PlacedAttempt::scope)).await
            } else {
                Ok(())
            };
            for (index, operation) in operations.iter().enumerate().take_while(|_| outcome.is_ok()) {
                context.check_cancelled()?;
                if let Err(error) = validate_document_operation(operation) {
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
            outcome.and_then(|()| match (replay, classic_receipt) {
                (Some(replay), _) => tx.write_replay_marker(replay),
                (None, Some((id, digest))) => tx.put_receipt(&id, &digest, receipt_time),
                (None, None) => Ok(()),
            })
        };
        let ss8_debit = operations.iter().find_map(|operation| match operation {
            Operation::Public(TxOp::FootprintGrant(crate::FootprintGrantOp::DebitOnConflict {
                work_key,
                work_age,
                limit,
            })) => Some((work_key.as_str(), *work_age, *limit)),
            _ => None,
        });
        let ss8_carried = operations.iter().find_map(|operation| match operation {
            Operation::Public(TxOp::FootprintGrant(crate::FootprintGrantOp::CarryGrant {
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
                .filter(|table| !footprint_grant_state::is_ss8_system_table(table))
                .map(|table| format!("{}.{}", table.schema, table.table))
                .collect();
            let writer_kind = if has_source_controls {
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
        let candidate = resolution_candidate::resolve_candidate(tx, None::<StagedWrite>, outcome);
        let (mut tx, result) = match candidate {
            Ok((original, _)) => (original, TransactionResult::Committed { tx_key: key }),
            Err(error) if error.is_caller_error() => {
                if let Some(observer) = &context.execution_observer { observer.record_error(rtdb_observe::ExecutionError::Transaction); }
                let mut tx = OpenTransaction::new(base.clone(), key, &request.options, context)?;
                tx.decision = decision;
                let result = TransactionResult::Aborted {
                    tx_key: key,
                    error: Some(crate::RetainedAnomaly::new(error, &context.memory)?),
                };
                (tx, result)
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
        if !has_source_controls { tx.retire_expired_receipts(clock).await?; }
        let input = attempt.map_or(ResolvedInput::Position(position), ResolvedInput::Placed);
        if result.committed() { tx.attempt.clock_slot = slot; }
        let mut resolved = tx.finish_source(result, input, log_time, clock).await?;
        if resolved.result().committed() && let Some((until, log_before)) = staging_deadline
            && let Err(error) = resolved.prepare_inline_replica(writer.as_ref(), until, log_before, &context.memory)
        {
            if !error.is_caller_error() { return Err(error.into()); }
            drop(resolved);
            if let Some(observer) = &context.execution_observer { observer.record_error(rtdb_observe::ExecutionError::Transaction); }
            let mut tx = OpenTransaction::new(base, key, &request.options, context)?;
            tx.decision = decision;
            let result = TransactionResult::Aborted { tx_key: key, error: Some(crate::RetainedAnomaly::new(error, &context.memory)?) };
            resolved = tx.finish_source(result, input, log_time, clock).await?;
        }
        context.check_cancelled()?;
        Ok((resolved, receipt_time))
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
        let resolved = ResolvedTx::new(tx.buffer.stage()?, result, input, token, &context.memory, context.write_event_origins)?;
        Ok((resolved, clock.time))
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

pub struct OpenTransaction<'a> {
    buffer: TransactionBuffer, options: &'a SubmitOptions, context: &'a ResolveContext, trace_parent: Option<rtdb_observe::SpanContext>,
    attempt: footprint::Attempt,
    decision: Option<crate::DecisionObservation>,
    terms_time: Timestamp,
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
        Self { buffer, options, context, trace_parent: None, attempt: Default::default(), decision: None, terms_time, plans: None }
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
        clock: retention::RetentionClock,
    ) -> Result<ResolvedTx> {
        let options = self.options;
        self.write_result(&result, options.user_metadata.as_ref(), Some(input.position()), Some(log_time), clock.time)?;
        if let ResolvedInput::Placed(attempt) = input {
            self.retire_placed_outcomes(clock).await?;
            self.write_attempt_outcome(attempt, &result, clock.time)?;
        }
        ResolvedTx::new(self.buffer.stage()?, result, input, None, &self.context.memory, self.context.write_event_origins)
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
        if let Ok(valid_time) = Interval::new(system_from, Timestamp::MAX)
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
    ) -> Result<()> {
        let key = self.tx_key();
        let document = StructFields::from([
            ("_id".into(), Value::Utf8(attempt.outcome_key())),
            ("committed".into(), Value::Bool(result.committed())),
            ("tx_id".into(), Value::I64(key.tx_id.0)),
            ("tx_system_time".into(), time_value(key.system_time)),
        ]);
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
                if TableRef::retired_owned_schema(&table.table.schema) { check_table(&table.table)?; }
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
        let span = match operation {
            Operation::Public(TxOp::Sql { sql, .. } | TxOp::SqlBytes { sql, .. }) => self.context.transaction_span(self.trace_parent, "xtdb.transaction.sql", &[("query.text", rtdb_observe::TraceValue::Text(sql))]),
            Operation::Public(TxOp::PatchDocs { table, .. } | TxOp::WriteArrowDocs { table, write: ArrowDocumentWrite::Patch, .. }) => self.context.transaction_span(self.trace_parent, "xtdb.transaction.patch-docs", &[("db", rtdb_observe::TraceValue::Text(&self.context.database)), ("schema", rtdb_observe::TraceValue::Text(&table.schema)), ("table", rtdb_observe::TraceValue::Text(&table.table))]),
            _ => None,
        };
        let parent = self.trace_parent;
        self.trace_parent = span.as_ref().map(|span| span.context()).or(parent);
        let result = rtdb_types::boxed_with(&mut *self, |this| this.apply_inner(operation)).await;
        self.trace_parent = parent;
        result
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
            Operation::Public(TxOp::FundedControl(control)) => {
                if let Some(document) = control.replacement() {
                    self.buffer.put(control.table(), document.clone(), interval(Timestamp(0), Timestamp::MAX)?)?;
                }
                Ok(())
            }
            Operation::Public(TxOp::FundedDeadline { .. } | TxOp::FundedClockSlot { .. } | TxOp::CheckDurableRange { .. }) => Ok(()),
            Operation::Public(TxOp::FootprintGrant(op)) => self.apply_ss8_grant_op(op).await,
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

    async fn put_documents(
        &mut self, table: &TableRef, documents: &crate::Documents, from: Option<Timestamp>, to: Option<Timestamp>,
        write: DocumentWrite,
    ) -> Result<()> {
        check_table(table)?;
        let documents = crate::source::owned_row_documents(documents, &self.context.memory)?;
        self.put_arrow_documents(table, &documents, from, to, matches!(write, DocumentWrite::Insert)).await
    }

    async fn check_source_controls(&self, operations: &[Operation], scope: Option<rtdb_format::PlacedAttemptScope>) -> Result<()> {
        let mut deadline = None;
        for operation in operations {
            if let Operation::Public(TxOp::FundedDeadline { until, .. }) = operation {
                if deadline.replace(*until).is_some() {
                    return Err(Anomaly::incorrect("rtdb.owned/duplicate-deadline", "A transaction may supply one deadline"));
                }
                if !crate::system_time::owned_deadline_is_live(self.decision_time().0, until.0) {
                    return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/expired", "The transaction reached its deadline before ordering"));
                }
            }
        }
        let base = self.buffer.base_snapshot();
        let context = self.context.query_context(
            base.clone(), self.tx_key().system_time, &self.options.default_tz, self.trace_parent,
        )?;
        crate::funded_control::check(&context, &base, operations, scope, self.attempt.clock_slot).await?;
        for operation in operations {
            let Operation::Public(TxOp::CheckDurableRange { relation, basis, scope: observed, frontier, until, region }) = operation else { continue; };
            let unavailable = || Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/range-witness-unavailable",
                "Durable range evidence is no longer admissible");
            let owner = self.options.user.as_deref().filter(|owner| !owner.is_empty()).ok_or_else(unavailable)?;
            if Some(*observed) != scope || Some(*observed) != self.context.owned_witness_scope
                || self.decision_time() >= *until || *frontier < 0 || basis.tx_id.0 < 0
                || base.tx_basis().is_none_or(|head| basis.tx_id > head.tx_id || basis.system_time > head.system_time
                    || (basis.tx_id == head.tx_id && basis.system_time != head.system_time))
            {
                return Err(unavailable());
            }
            let head = base.relation_event_frontier(&relation.table(owner))?;
            if head != *frontier {
                let exact = match region.as_deref() {
                    None => Ok(false),
                    Some(rtdb_fold::RangeEvidence::FixedPath(evidence)) =>
                        rtdb_query::verify_owned_fixed_range(&context, &base, owner, relation, *basis, *frontier, head, evidence).await,
                    Some(rtdb_fold::RangeEvidence::Entity { anchor, region }) =>
                        rtdb_query::verify_owned_entity_region(&context, &base, owner, relation, *basis, *frontier, head, *anchor, region).await,
                };
                require_unchanged_range(exact)?;
            }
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
                Some(MetadataErasureUnit::Table { table, id }) => Some((table.clone(), self.buffer.iids(table).of(id))),
                None => None,
            };
            let mut retained = StructFields::new();
            let keep = match linked {
                Some((table, iid)) if result.committed() => {
                    let linked = self.buffer.puts_metadata_unit(&table, iid, None)?;
                    if linked {
                        let erased_with = retention::metadata_erasure_key_parts(&table, iid, None);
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


fn receipts_table() -> TableRef { TableRef::new("xt", "idempotency_receipts") }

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

fn validate_document_operation(operation: &Operation) -> Result<()> {
    let put_columns = &["_id", "_fn", "_valid_from", "_valid_to"][..];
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
    if is_replay_table(table) || *table == receipts_table() || is_bounded_receipts_table(table) || footprint_grant_state::is_ss8_system_table(table) || TableRef::retired_owned_schema(&table.schema) {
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
#[derive(Clone, Copy)]
enum DocumentWrite { Insert, Put }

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
    if let Ok(Some(())) = mutation_tombstone_batch(batch, kind, system_time, memory)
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

pub(super) fn next_provisional_id(predecessor: Option<TransactionKey>) -> Result<i64> {
    predecessor.map_or(-1, |key| key.tx_id.0).checked_add(1).ok_or_else(overflow)
}

/// Only a completed evaluation that cannot show the range unchanged is a stale-range conflict.
fn require_unchanged_range(verified: Result<bool>) -> Result<()> {
    if verified? { return Ok(()); }
    Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/stale-range", "The observed owned relation changed before ordering"))
}

#[cfg(test)]
mod tests {
    use super::*;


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






    pub(super) struct NoRoleChecks;
    impl TransactionAuthorization for NoRoleChecks {
        fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { panic!("unexpected role check") }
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
        let open = || Arc::new(LocalStore::open(directory.path()).unwrap().with_catalog_ledger(StorageEpoch(0), rtdb_format::keys::is_compacted_primary_file));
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

            database: "xtdb".into(),
            storage: Arc::new(BufferPool::new(store, 1 << 20)),
            memory: Arc::clone(&memory),
            query_options: QueryOptions::default(),
            scan_accelerators: Default::default(),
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

            database: "xtdb".into(), storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory), query_options: QueryOptions { batch_rows: 1, ..Default::default() },
            scan_accelerators: Default::default(),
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

            database: "xtdb".into(), storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            scan_accelerators: Default::default(),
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
            let input = ResolveInput::Source { position: SourcePosition(0), log_time: Timestamp(1_000), request, writer: None };
            let predecessor = PredecessorHead { head: None, receipt_time: Some(None), staged: false, system_time_lead_micros: DEFAULT_SYSTEM_TIME_LEAD_MICROS };
            let outcome = port.resolve(ResolveRequest { snapshot: state.snapshot(), at: Pos(0), predecessor, input }).await.unwrap();
            assert!(outcome.resolved.result().committed(), "{:?}", outcome.resolved.result().error());
            let body = outcome.resolved.to_replica_body(&memory).unwrap();
            let rtdb_format::envelope::ReplicaBody::ResolvedTx(wire) = body.body() else { panic!("Expected a resolved transaction") };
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

            database: "xtdb".into(), storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory), query_options: QueryOptions { batch_rows: 1, ..Default::default() },
            scan_accelerators: Default::default(),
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
                owned_witness_scope: None, database: "xtdb".into(),
                storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
                memory: Arc::clone(&memory), query_options: QueryOptions::default(),
                scan_accelerators: Default::default(),cancellation: CancellationToken::new(),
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
            owned_witness_scope: None, database: "xtdb".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            scan_accelerators: Default::default(),cancellation: CancellationToken::new(),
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
            owned_witness_scope: None, database: "xtdb".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            scan_accelerators: Default::default(),cancellation: CancellationToken::new(),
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
            owned_witness_scope: None, database: "xtdb".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            scan_accelerators: Default::default(),cancellation: CancellationToken::new(),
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

        let owned = TableRef::new("rtdb_owned_v1", "items");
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

            database: "xtdb".into(), storage: Arc::new(BufferPool::new(Arc::new(rtdb_storage::MemoryStore::default()), 1 << 20)),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            scan_accelerators: Default::default(),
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
