use rtdb_types::transaction_api::submission::is_reserved_write_schema;
use rtdb_types::transit_value::AnomalyTransitContext;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use async_trait::async_trait;
use rtdb_columnar::OwnedBatch;
use rtdb_types::{MemoryBudget, MemoryReservation};
use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_format::transit::{self, TransitValue as T};
use rtdb_fold::live::TransactionBuffer;
use rtdb_fold::read::Read;
use rtdb_fold::live::StagedWrite;
use rtdb_fold::snapshot::Snapshot;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryCursor, QueryOptions};
use rtdb_keys::storage::cache::BufferPool;
use rtdb_types::{Anomaly, AnomalyCategory, Interval, Result, SourcePosition, TableRef, TimeUnit, Timestamp, TransactionKey, TxId, Value, kernel::Pos};
use rtdb_format::PlacedAttempt;
use tokio_util::sync::CancellationToken;

use rtdb_tx::bounded_retry::is_bounded_receipts_table;
use rtdb_tx::replay_submission::is_replay_table;
use rtdb_types::transaction_api::TransactionAuthorization;
use rtdb_types::transaction_api::FootprintGrantOptions;
use rtdb_tx::{PredecessorHead, Resolve, ResolveInput, ResolveOutcome, ResolveRequest, RECEIPT_WINDOW_MICROS, tx_id};
use rtdb_tx::resolved_tx::{ResolvedInput, ResolvedTx};
use rtdb_tx::source_failure::{self, SourceFailure};
use rtdb_tx::system_time::{DEFAULT_SYSTEM_TIME_LEAD_MICROS, TimeReq, assign, time_refusal};
use rtdb_tx::writer::{TransactionWriter, WriteQueryCursor, WriteTransaction, WriterPublication, WriterResult};
#[cfg(test)]
use rtdb_tx::TxResolver;
use rtdb_tx::{ArrowDocumentWrite, TxOp, overflow, source::{Operation, SourceGuard, SourceTransaction, decode_arguments, table_name}};
use rtdb_types::transaction_api::submission::SubmitOptions;
use rtdb_format::transaction_result::TransactionResult;

mod mutation_encoding;
mod mutation_plans;
use mutation_plans::MutationPlans;
mod resolution_candidate;
use rtdb_tx::footprint_grant;
mod footprint_grant_state;
use footprint_grant_state::TransactionGrants;
mod positioned_control;
mod retry;
mod retention;
mod transaction_documents;
use transaction_documents::{DocumentWrite, TransactionDocuments, validate_document_operation};
mod transaction_sql;
use transaction_sql::TransactionSql;

mod transaction_reads;
use transaction_reads::TransactionReads;
mod transaction_writes;
use transaction_writes::TransactionWrites;
mod writer_batch;
pub use writer_batch::WriterBatch;
pub use retention::installed_receipt_time;
use retention::TransactionReceipts;
mod footprint;

pub const IDEMPOTENCY_GUARD_RESULT: &str = "rtdb/idempotency-guard";

#[async_trait]
pub trait DecisionObserver: Send + Sync {
    async fn observe(&self) -> Result<rtdb_format::decision_clock::DecisionObservation>;
}

#[derive(Clone)]
pub struct ResolveContext {
    pub footprint_grants: FootprintGrantOptions,
    pub decision_clock: Option<Arc<dyn DecisionObserver>>,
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
    fn query_context(&self, read: Read, time: Timestamp, timezone: &str, parent: Option<rtdb_observe::SpanContext>) -> Result<Arc<QueryContext>> {
        let catalog = CatalogSnapshot::new(self.database.clone(), BTreeMap::from([(self.database.clone(), DatabaseSnapshot::from_read(read, Arc::clone(&self.storage), rtdb_query::open_source))]), true)?;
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

/// The SQL resolver behind the writer's [`Resolve`] port.
pub struct SqlResolve {
    context: ResolveContext,
    plans: Arc<MutationPlans>,
}

impl SqlResolve {
    pub fn new(context: ResolveContext) -> Self {
        let plans = MutationPlans::new(&context.memory);
        Self { context, plans }
    }
}

#[async_trait]
impl Resolve for SqlResolve {
    async fn resolve(&self, request: ResolveRequest<'_>) -> std::result::Result<ResolveOutcome, SourceFailure> {
        let ResolveRequest { read, at, predecessor, input } = request;
        let resolving = Resolving { context: &self.context, plans: &self.plans, predecessor };
        let (resolved, receipt_time) = match input {
            ResolveInput::Source { position, log_time, request, writer } =>
                resolving.build_source(read, at, position, log_time, request, writer).await?,
            ResolveInput::SourceAbort { position, log_time, attempt, reason, fenced } =>
                resolving.source_abort(read, at, position, log_time, attempt, reason, fenced).await?,
            ResolveInput::External { position, now, system_time, token, writer } =>
                resolving.external(read, at, position, now, system_time, token, writer).await?,
        };
        Ok(ResolveOutcome { resolved, receipt_time })
    }

    async fn head_receipt_time(&self, applied: Read, head: TransactionKey) -> Result<Option<Timestamp>> {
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

    async fn source_abort(&self, base: Read, at: Pos, position: SourcePosition, log_time: Timestamp, attempt: Option<PlacedAttempt>, reason: Anomaly, fenced: bool) -> Result<(ResolvedTx, Timestamp)> {
        let context = self.context;
        let _span = context.transaction_span(None, "xtdb.transaction", &[("operations.count", rtdb_observe::TraceValue::Unsigned(0))]);
        context.check_cancelled()?;
        let key = TransactionKey { tx_id: tx_id(at)?, system_time: self.smooth(log_time)? };
        let options = SubmitOptions { default_tz: context.default_tz.clone(), ..SubmitOptions::default() };
        let mut tx = OpenTransaction::new(base, key, &options, context)?;
        let error = rtdb_format::transaction_result::RetainedAnomaly::new(reason, &context.memory)?;
        let result = TransactionResult::Aborted { tx_key: key, error: Some(error) };
        let decision = tx.decision;
        let clock = tx.receipts().observe_retention_clock(log_time, self.latest_receipt_time(), decision).await?;
        let receipt_time = clock.time;
        if !fenced { tx.receipts().retire_expired_receipts(clock).await?; }
        let evidence = tx.clock_evidence();
        tx.receipts().write_result(&result, None, Some(position), Some(log_time), receipt_time, evidence)?;
        if let Some(attempt) = attempt {
            if !fenced { tx.receipts().retire_placed_outcomes(clock).await?; }
            tx.receipts().write_attempt_outcome(attempt, &result, log_time)?;
        }
        let input = attempt.map_or(ResolvedInput::Position(position), ResolvedInput::Placed);
        let resolved = ResolvedTx::new(tx.writes.buffer.stage()?, result, input, None, &context.memory, context.write_event_origins)?;
        Ok((resolved, receipt_time))
    }

    async fn build_source(
        &self,
        base: Read,
        at: Pos,
        position: SourcePosition,
        log_time: Timestamp,
        mut request: SourceTransaction,
        writer: Option<WriterPublication<'_>>,
    ) -> std::result::Result<(ResolvedTx, Timestamp), SourceFailure> {
        let context = self.context;
        let _sample = rtdb_observe::ExecutionSample::new(context.execution_observer.clone(), rtdb_observe::ExecutionTimer::TxOp);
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
            rtdb_tx::system_time::clock_slot_time(slot, self.resolved_head(), log_time, observed)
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
        tx.reads.trace_parent = span.as_ref().map(|span| span.context());
        tx.attempt.placed = attempt;
        let replay = match &request.guard {
            Some(SourceGuard::Replay(replay)) => Some(replay),
            _ => None,
        };
        let (clock, receipt) = match probe {
            Some((_, clock, receipt)) => (clock, receipt),
            None => (tx.receipts().observe_retention_clock(log_time, self.latest_receipt_time(), decision).await?,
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
        } else if let Some(replay) = replay && let Err(error) = tx.receipts().check_replay_marker(replay, receipt_time).await {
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
                    failed_op = source_failure::failed_operation(&tx.writes.buffer, operation, &error);
                    let error = match source_failure::document_write(operation) {
                        Some((table, _)) if !error.context.contains_key("table") => error.with_transit_context("table", &T::table_ref(table))?,
                        _ => error,
                    };
                    let error = if error.code == footprint_grant_state::ASSERT_FAILED {
                        match &request.guard {
                            Some(SourceGuard::Application(guard)) => {
                                let guard_time = rtdb_tx::guard_attribution::guard_time_at(index, guard.after_bootstrap, guard.submitted_at.0);
                                let error = error.with_context(IDEMPOTENCY_GUARD_RESULT, guard_time.map_or(false.into(), Into::into));
                                if let (Some(sample), Some(id)) = (guard_time, request.idempotency_key())
                                    && let Some(original) = tx.receipts().historical_guard_original(id, Timestamp(sample)).await?
                                {
                                    rtdb_tx::guard_attribution::with_historical_original(error, original)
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
                (Some(replay), _) => tx.receipts().write_replay_marker(replay),
                (None, Some((id, digest))) => tx.receipts().put_receipt(&id, &digest, receipt_time),
                (None, None) => Ok(()),
            })
        };
        let ss8_debit = operations.iter().find_map(|operation| match operation {
            Operation::Public(TxOp::FootprintGrant(rtdb_tx::FootprintGrantOp::DebitOnConflict {
                work_key,
                work_age,
                limit,
            })) => Some((work_key.as_str(), *work_age, *limit)),
            _ => None,
        });
        let ss8_carried = operations.iter().find_map(|operation| match operation {
            Operation::Public(TxOp::FootprintGrant(rtdb_tx::FootprintGrantOp::CarryGrant {
                work_key,
                writer_attempt,
                ..
            })) => Some((work_key.as_str(), *writer_attempt)),
            _ => None,
        });
        if outcome.is_ok() {
            let written_tables: BTreeSet<String> = tx.writes.buffer
                .pending_tables()
                .filter(|table| !footprint_grant_state::is_ss8_system_table(table))
                .map(|table| format!("{}.{}", table.schema, table.table))
                .collect();
            let writer_kind = if has_source_controls {
                footprint_grant::WriterKind::Flight
            } else {
                footprint_grant::WriterKind::Sql
            };
            outcome = tx.grants().check_ss8_writer_fence(writer_kind, &written_tables, ss8_carried).await;
            if outcome.is_ok() {
                if let Some((work_key, attempt)) = ss8_carried {
                    outcome = tx.grants().retire_ss8_work_on_commit(work_key, Some(attempt)).await;
                } else if let Some((work_key, _, _)) = ss8_debit {
                    outcome = tx.grants().retire_ss8_work_on_commit(work_key, None).await;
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
                    error: Some(rtdb_format::transaction_result::RetainedAnomaly::new(error, &context.memory)?),
                };
                (tx, result)
            }
            Err(error) => return Err(SourceFailure { error, operation: failed_op }),
        };
        if !result.committed()
            && result.error().is_some_and(footprint_grant_state::is_definite_occ_conflict)
            && let Some((work_key, work_age, limit)) = ss8_debit
        {
            tx.grants().record_ss8_occ_debit(work_key, work_age, limit).await?;
        }
        if let Some(receipt) = bounded_receipt { tx.receipts().write_bounded_receipt(receipt, receipt_time)?; }
        if !has_source_controls { tx.receipts().retire_expired_receipts(clock).await?; }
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
            let result = TransactionResult::Aborted { tx_key: key, error: Some(rtdb_format::transaction_result::RetainedAnomaly::new(error, &context.memory)?) };
            resolved = tx.finish_source(result, input, log_time, clock).await?;
        }
        context.check_cancelled()?;
        Ok((resolved, receipt_time))
    }

    async fn external(
        &self,
        base: Read,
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
                (TransactionResult::Aborted { tx_key: key, error: Some(rtdb_format::transaction_result::RetainedAnomaly::new(error, &context.memory)?) }, user_metadata)
            }
        };
        let decision = tx.decision;
        let clock = tx.receipts().observe_retention_clock(now, self.latest_receipt_time(), decision).await?;
        tx.receipts().retire_expired_receipts(clock).await?;
        let evidence = tx.clock_evidence();
        tx.receipts().write_result(&result, metadata.as_ref(), None, None, clock.time, evidence)?;
        context.check_cancelled()?;
        let input = ResolvedInput::Position(position);
        let resolved = ResolvedTx::new(tx.writes.buffer.stage()?, result, input, token, &context.memory, context.write_event_origins)?;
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

struct OpenTransaction<'a> {
    reads: TransactionReads<'a>,
    writes: TransactionWrites<'a>,
    attempt: footprint::Attempt,
    decision: Option<rtdb_format::decision_clock::DecisionObservation>,
    terms_time: Timestamp,
    /// The resolver's kept plans, where this transaction may reuse and keep them.
    plans: Option<Arc<mutation_plans::MutationPlans>>,
}
#[async_trait]
impl WriteTransaction for OpenTransaction<'_> {
    fn tx_key(&self) -> TransactionKey {
        self.writes.tx_key()
    }

    fn iids(&self, table: &TableRef) -> rtdb_types::TableIids {
        self.writes.iids(table)
    }

    fn append(&mut self, table: TableRef, event: StoredEvent) -> Result<()> {
        self.writes.append(table, event)
    }

    async fn execute_sql(&mut self, sql: &str, arguments: Option<&[Value]>) -> Result<()> {
        self.sql().execute_sql(sql, arguments).await
    }

    async fn open_query(&self, sql: &str, arguments: Vec<Value>) -> Result<Box<dyn WriteQueryCursor>> {
        let cursor = self.reads.open_query(&self.writes, self.decision_time(), sql, arguments).await?;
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
    fn new(base: Read, key: TransactionKey, options: &'a SubmitOptions, context: &'a ResolveContext) -> Result<Self> {
        let buffer = TransactionBuffer::new(base.snapshot().clone(), key, Arc::clone(&context.memory))?;
        Ok(Self::with_buffer(base, buffer, options, context))
    }

    fn with_buffer(base: Read, buffer: TransactionBuffer<Snapshot>, options: &'a SubmitOptions, context: &'a ResolveContext) -> Self {
        let terms_time = buffer.tx_key().system_time;
        Self {
            reads: TransactionReads::new(base, options, context),
            writes: TransactionWrites::new(buffer, context),
            attempt: Default::default(), decision: None, terms_time, plans: None,
        }
    }

    fn documents(&mut self) -> TransactionDocuments<'_, 'a> {
        TransactionDocuments::new(&mut self.writes, &self.reads)
    }

    fn sql(&mut self) -> TransactionSql<'_, 'a> {
        let decision_time = self.decision_time();
        TransactionSql::new(&mut self.writes, &self.reads, decision_time, self.plans.as_deref())
    }

    fn grants(&mut self) -> TransactionGrants<'_, 'a> {
        let decision_time = self.decision_time();
        TransactionGrants::new(&mut self.writes, &self.reads, decision_time)
    }

    fn receipts(&mut self) -> TransactionReceipts<'_, 'a> {
        let decision_time = self.decision_time();
        TransactionReceipts::new(&mut self.writes, &self.reads, decision_time)
    }

    fn clock_evidence(&self) -> Option<rtdb_tx::OrderedClockEvidence> {
        self.decision.map(|observation| rtdb_tx::OrderedClockEvidence { observation, slot: self.attempt.clock_slot })
    }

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
        let options = self.reads.options;
        let evidence = self.clock_evidence();
        self.receipts().write_result(&result, options.user_metadata.as_ref(), Some(input.position()), Some(log_time), clock.time, evidence)?;
        if let ResolvedInput::Placed(attempt) = input {
            self.receipts().retire_placed_outcomes(clock).await?;
            self.receipts().write_attempt_outcome(attempt, &result, clock.time)?;
        }
        ResolvedTx::new(self.writes.buffer.stage()?, result, input, None, &self.reads.context.memory, self.reads.context.write_event_origins)
    }

    async fn apply(&mut self, operation: &Operation) -> Result<()> {
        let span = match operation {
            Operation::Public(TxOp::Sql { sql, .. } | TxOp::SqlBytes { sql, .. }) => self.reads.context.transaction_span(self.reads.trace_parent, "xtdb.transaction.sql", &[("query.text", rtdb_observe::TraceValue::Text(sql))]),
            Operation::Public(TxOp::PatchDocs { table, .. } | TxOp::WriteArrowDocs { table, write: ArrowDocumentWrite::Patch, .. }) => self.reads.context.transaction_span(self.reads.trace_parent, "xtdb.transaction.patch-docs", &[("db", rtdb_observe::TraceValue::Text(&self.reads.context.database)), ("schema", rtdb_observe::TraceValue::Text(&table.schema)), ("table", rtdb_observe::TraceValue::Text(&table.table))]),
            _ => None,
        };
        let parent = self.reads.trace_parent;
        self.reads.trace_parent = span.as_ref().map(|span| span.context()).or(parent);
        let result = rtdb_types::boxed_with(&mut *self, |this| this.apply_inner(operation)).await;
        self.reads.trace_parent = parent;
        result
    }
    async fn apply_inner(&mut self, operation: &Operation) -> Result<()> {
        self.reads.context.check_cancelled()?;
        match operation {
            Operation::Public(TxOp::Sql { sql, args }) => match args {
                Some(arguments) => self.sql().execute_sql_arguments(sql, arguments).await,
                None => self.sql().execute_sql(sql, None).await,
            }.map_err(|error| error.with_context("sql", sql.as_str().into())),
            Operation::Public(TxOp::SqlBytes { sql, arg_bytes }) => {
                async {
                    if arg_bytes.as_slice().is_empty() { return self.sql().execute_sql(sql, None).await; }
                    let arguments = decode_arguments(arg_bytes.clone().into_bytes(), &self.reads.context.memory)?;
                    self.sql().execute_sql_arguments(sql, &arguments).await
                }.await.map_err(|error| error.with_context("sql", sql.as_str().into()))
            }
            Operation::Public(TxOp::PutArrowDocs { table, documents }) => self.documents().put_arrow_documents(table, documents, None, None, false).await,
            Operation::Public(TxOp::WriteArrowDocs { table, documents, write, valid_from, valid_to }) => match write {
                ArrowDocumentWrite::Put => self.documents().put_arrow_documents(table, documents, *valid_from, *valid_to, false).await,
                ArrowDocumentWrite::Insert => self.documents().put_arrow_documents(table, documents, *valid_from, *valid_to, true).await,
                ArrowDocumentWrite::Patch => self.sql().patch_arrow_documents(table, documents, *valid_from, *valid_to).await,
            },
            Operation::Public(TxOp::FundedControl(control)) => {
                if let Some(document) = control.replacement() {
                    self.writes.buffer.put(control.table(), document.clone(), interval(Timestamp(0), Timestamp::MAX)?)?;
                }
                Ok(())
            }
            Operation::Public(TxOp::FundedDeadline { .. } | TxOp::FundedClockSlot { .. } | TxOp::CheckDurableRange { .. }) => Ok(()),
            Operation::Public(TxOp::FootprintGrant(op)) => self.grants().apply_ss8_grant_op(op).await,
            Operation::Public(TxOp::InsertDocs { table, documents, valid_from, valid_to }) => self.documents().put_documents(table, documents, *valid_from, *valid_to, DocumentWrite::Insert).await,
            Operation::Public(TxOp::PutDocs { table, documents, valid_from, valid_to }) => self.documents().put_documents(table, documents, *valid_from, *valid_to, DocumentWrite::Put).await,
            Operation::Public(TxOp::DeleteDocs { table, ids, valid_from, valid_to }) => {
                check_table(table)?;
                if ids.ids().is_empty() { return Ok(()); }
                let interval = interval(valid_from.unwrap_or(self.writes.tx_key().system_time), valid_to.unwrap_or(Timestamp::MAX))?;
                for id in ids.ids() { self.writes.buffer.delete(table.clone(), id, interval)?; }
                Ok(())
            }
            Operation::Public(TxOp::EraseDocs { table, ids }) => {
                check_table(table)?;
                for id in ids.ids() {
                    self.writes.buffer.erase(table.clone(), id)?;
                    let iid = self.writes.buffer.iids(table).of(id);
                    self.receipts().retire_unit_metadata(table, iid, None).await?;
                }
                Ok(())
            }
            Operation::Public(TxOp::PatchDocs { table, documents, valid_from, valid_to }) => self.sql().patch_documents(table, documents, *valid_from, *valid_to).await,
            Operation::Removed(name) => Err(Anomaly::unsupported(if name == "xtql" { "xtdb/xtql-dml-removed" } else { "xtdb/tx-fns-removed" }, if name == "xtql" { "XTQL DML is no longer supported, as of 2.0.0-beta7. Please use SQL DML statements instead - see the release notes for more information." } else { "tx-fns are no longer supported, as of 2.0.0-beta7. Please use ASSERTs and SQL DML statements instead - see the release notes for more information." })),
        }
    }

    async fn check_source_controls(&self, operations: &[Operation], scope: Option<rtdb_format::PlacedAttemptScope>) -> Result<()> {
        let mut deadline = None;
        for operation in operations {
            if let Operation::Public(TxOp::FundedDeadline { until, .. }) = operation {
                if deadline.replace(*until).is_some() {
                    return Err(Anomaly::incorrect("rtdb.owned/duplicate-deadline", "A transaction may supply one deadline"));
                }
                if !rtdb_tx::system_time::owned_deadline_is_live(self.decision_time().0, until.0) {
                    return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/expired", "The transaction reached its deadline before ordering"));
                }
            }
        }
        let base = &self.reads.base;
        let context = self.reads.context.query_context(
            base.clone(), self.writes.tx_key().system_time, &self.reads.options.default_tz, self.reads.trace_parent,
        )?;
        crate::funded_control::check(&context, base.snapshot(), operations, scope, self.attempt.clock_slot).await?;
        for operation in operations {
            let Operation::Public(TxOp::CheckDurableRange { relation, basis, scope: observed, frontier, until, region }) = operation else { continue; };
            let unavailable = || Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/range-witness-unavailable",
                "Durable range evidence is no longer admissible");
            let owner = self.reads.options.user.as_deref().filter(|owner| !owner.is_empty()).ok_or_else(unavailable)?;
            if Some(*observed) != scope || Some(*observed) != self.reads.context.owned_witness_scope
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
                    Some(rtdb_types::range_evidence::RangeEvidence::FixedPath(evidence)) =>
                        rtdb_query::verify_owned_fixed_range(&context, &base, owner, relation, *basis, *frontier, head, evidence).await,
                    Some(rtdb_types::range_evidence::RangeEvidence::Entity { anchor, region }) =>
                        rtdb_query::verify_owned_entity_region(&context, &base, owner, relation, *basis, *frontier, head, *anchor, region).await,
                };
                require_unchanged_range(exact)?;
            }
        }
        Ok(())
    }
}

pub const HISTORICAL_KEYED_TRANSACTION_SQL: &str = "SELECT _id, system_time FROM xt.txs FOR ALL VALID_TIME WHERE committed = true AND system_time = (SELECT k._system_from FROM public.rtdb_idempotency_keys FOR SYSTEM_TIME AS OF ? FOR VALID_TIME FROM ? TO NULL AS k WHERE k._id = ? ORDER BY k._system_from DESC LIMIT 1)";

/// How long, from source-log admission, a receipt answers retries of its identity.
fn receipt_bucket(time: Timestamp) -> i64 { time.0.div_euclid(RECEIPT_WINDOW_MICROS) }
fn receipt_id(id: &str, bucket: i64) -> Value { Value::Utf8(format!("{bucket}/{id}")) }


fn receipts_table() -> TableRef { TableRef::new("xt", "idempotency_receipts") }

fn admit_sql_syntax(sql: &str, memory: &Arc<MemoryBudget>) -> Result<Arc<MemoryReservation>> {
    memory.reserve(rtdb_sql::statement_syntax_estimate(sql.len()).ok_or_else(overflow)?)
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
fn time_value(time: Timestamp) -> Value { Value::Timestamp { value: time.0, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) } }
fn tx_key_context(key: TransactionKey) -> Result<serde_json::Value> {
    transit::to_json_value(&T::Tagged { tag: "xtdb/tx-key".into(), representation: Box::new(T::Map(vec![
        (T::Keyword("tx-id".into()), T::Integer(key.tx_id.0)),
        (T::Keyword("system-time".into()), T::instant(key.system_time.into())?),
    ])) })
}

/// A batch's transaction id is the log position reserved for it.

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
    use rtdb_store::ObjectStore as _;
    use rtdb_columnar::EntityIdRef;
    use rtdb_types::{EventOp, Iid, StructFields};
    use rtdb_testkit::snapshot::over_bare_snapshot;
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
        store: Arc<dyn rtdb_keys::storage::catalog_authority::CatalogAuthority>,
        proposed_floor: rtdb_types::CatalogCut,
        cursor: Option<Box<dyn WriteQueryCursor>>,
    }

    #[async_trait]
    impl TransactionWriter for CapturingWriter {
        async fn write(&mut self, tx: &mut dyn WriteTransaction) -> Result<WriterResult> {
            assert!(self.store.advance_catalog_floor(self.proposed_floor).await?,
                "an active transaction registers no catalog and never holds the floor back");
            tx.execute_sql("INSERT INTO docs RECORDS {_id: 42}", None).await?;
            self.cursor = Some(tx.open_query("SELECT _id FROM docs", Vec::new()).await?);
            Ok(WriterResult::Committed { user_metadata: None })
        }
    }

    #[tokio::test]
    async fn transaction_resolution_registers_no_catalog_with_storage() {
        use rtdb_types::{CatalogCut, ReplicaPosition, StorageEpoch, StorageVersion};

        let directory = tempfile::tempdir().unwrap();
        let open = || Arc::new(rtdb_testkit::filesystem::open_catalog(directory.path(), StorageEpoch(0)).unwrap());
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
        let state = rtdb_fold::PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let cut = CatalogCut { through: ReplicaPosition(0), ..writer.proposed_floor };
        state.publish_catalog_cut(cut, rtdb_types::CatalogCheckpoint { boundary: cut.through, root: [1; 32] }).unwrap();
        let memory = MemoryBudget::new(1 << 24);
        let context = ResolveContext { footprint_grants: Default::default(), decision_clock: None,
            write_event_origins: false,
            owned_witness_scope: None,

            database: "xtdb".into(),
            storage: Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock)),
            memory: Arc::clone(&memory),
            query_options: QueryOptions::default(),
            scan_accelerators: Default::default(),
            cancellation: CancellationToken::new(),
            default_tz: "UTC".into(),
            authorization: Arc::new(NoRoleChecks),
            execution_observer: None,
            tracer: None,
        };

        let mut resolver = TxResolver::new(None, SourcePosition(0), None, &memory, Arc::new(SqlResolve::new(context))).unwrap();
        let outcome = resolver.resolve_external(over_bare_snapshot(state.snapshot()), resolver.next_position().unwrap(), Timestamp(100), None, None, &mut writer).await.unwrap();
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
        resolver.resolve_source(over_bare_snapshot(state.snapshot()), rtdb_types::kernel::Pos(1), SourcePosition(1), Timestamp(101), request).await
            .expect("a catalog older than the latest retirement is resolved without a storage admission");
        assert_eq!(tickets(), 0);
    }

    #[tokio::test]
    async fn a_resolver_keeps_only_plans_that_hold_no_transaction_memory() {
        let memory = MemoryBudget::new(1 << 26);
        let resolve = ResolveContext { footprint_grants: Default::default(), decision_clock: None,
            write_event_origins: false,
            owned_witness_scope: None,

            database: "xtdb".into(), storage: Arc::new(BufferPool::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock)),
            memory: Arc::clone(&memory), query_options: QueryOptions { batch_rows: 1, ..Default::default() },
            scan_accelerators: Default::default(),
            cancellation: CancellationToken::new(), default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let state = rtdb_fold::PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let port = Arc::new(SqlResolve::new(resolve));
        let mut resolver = TxResolver::new(None, SourcePosition(-1), None, &memory, port.clone()).unwrap();
        let mut position = 0;
        let mut resolve_sql = async |resolver: &mut TxResolver, sql: &str, args: Option<Vec<Value>>| {
            let args = args.map(|args| rtdb_tx::SqlArguments::from_rows(vec![args], &memory).unwrap());
            let request = SourceTransaction::new(vec![rtdb_tx::TxOp::Sql { sql: sql.into(), args }], SubmitOptions::default(), &memory).unwrap();
            let resolved = resolver.resolve_source(over_bare_snapshot(state.value().snapshot()), rtdb_types::kernel::Pos(u64::try_from(position).unwrap()), SourcePosition(position), Timestamp(100 + position), request).await.unwrap();
            assert!(resolved.result().committed(), "{sql}: {:?}", resolved.result().error());
            state.apply(resolved.writes()).unwrap();
            resolver.take_head().unwrap();
            position += 1;
        };
        resolve_sql(&mut resolver, "INSERT INTO docs (_id, v, name) VALUES (1, 1, 'one'), (2, 2, 'two')", None).await;
        let kept = port.plans.len();
        let update = "UPDATE docs SET v = v + 1 WHERE _id = ?";
        resolve_sql(&mut resolver, update, Some(vec![Value::I64(1)])).await;
        let mut successor = TxResolver::new(resolver.resolved_head(), resolver.source_position(), None, &memory, port.clone()).unwrap();
        successor.preserve_receipt_clock(&resolver);
        drop(resolver);
        assert!(port.plans.get(update).is_some());
        for id in [2, 1] { resolve_sql(&mut successor, update, Some(vec![Value::I64(id)])).await; }
        assert_eq!(port.plans.len(), kept + 1, "one statement run in three transactions is kept once");
        resolve_sql(&mut successor, "DELETE FROM docs WHERE name LIKE_REGEX 'x.z'", None).await;
        assert_eq!(port.plans.len(), kept + 2, "a pattern evaluated as an ordinary argument holds no memory");
        for _ in 0..2 { resolve_sql(&mut successor, "UPDATE docs SET name = REGEXP_REPLACE(name, 'o', '0') WHERE _id = 1", None).await; }
        let long = format!("UPDATE docs SET v = v + 1 WHERE _id = 2 /*{}*/", "x".repeat(MutationPlans::MAXIMUM_SQL_BYTES));
        resolve_sql(&mut successor, &long, None).await;
        assert_eq!(port.plans.len(), kept + 2, "a plan holding compiled regular-expression forms, or keyed by a long statement, is not kept");
    }

    struct FixedDecisionClock(rtdb_format::decision_clock::DecisionObservation);

    #[async_trait]
    impl DecisionObserver for FixedDecisionClock {
        async fn observe(&self) -> Result<rtdb_format::decision_clock::DecisionObservation> { Ok(self.0) }
    }

    #[tokio::test]
    async fn the_port_resolves_a_timed_transaction_to_the_same_bytes_from_the_same_request() {
        let memory = MemoryBudget::new(1 << 24);
        let observation = rtdb_format::decision_clock::DecisionObservation { domain: [7; 16], epoch: 1, sequence: 3, instant: Timestamp(950) };
        let context = ResolveContext { footprint_grants: Default::default(),
            decision_clock: Some(Arc::new(FixedDecisionClock(observation))),
            write_event_origins: false,
            owned_witness_scope: None,

            database: "xtdb".into(), storage: Arc::new(BufferPool::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock)),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            scan_accelerators: Default::default(),
            cancellation: CancellationToken::new(), default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let state = rtdb_fold::PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let port = SqlResolve::new(context);
        let resolve = async || {
            let options = SubmitOptions { system_time: Some(Timestamp(900)), ..SubmitOptions::default() };
            let operations = vec![rtdb_tx::TxOp::Sql { sql: "INSERT INTO docs RECORDS {_id: 1, v: 'one'}".into(), args: None }];
            let request = SourceTransaction::new(operations, options, &memory).unwrap();
            let input = ResolveInput::Source { position: SourcePosition(0), log_time: Timestamp(1_000), request, writer: None };
            let predecessor = PredecessorHead { head: None, receipt_time: Some(None), staged: false, system_time_lead_micros: DEFAULT_SYSTEM_TIME_LEAD_MICROS };
            let outcome = port.resolve(ResolveRequest { read: over_bare_snapshot(state.snapshot()), at: Pos(0), predecessor, input }).await.unwrap();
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

            database: "xtdb".into(), storage: Arc::new(BufferPool::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock)),
            memory: Arc::clone(&memory), query_options: QueryOptions { batch_rows: 1, ..Default::default() },
            scan_accelerators: Default::default(),
            cancellation: CancellationToken::new(), default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let state = rtdb_fold::PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(over_bare_snapshot(state.value().snapshot()), TransactionKey { tx_id: TxId(0), system_time: Timestamp(100) }, &options, &resolve).unwrap();
        let baseline = memory.used_bytes();

        let malformed = "DELETE FROM docs WHERE @";
        let syntax_bytes = rtdb_sql::statement_syntax_estimate(malformed.len()).unwrap();
        let lexical_error = rtdb_sql::parse_in(malformed, &memory).unwrap_err().with_context("sql", malformed.into());
        assert_eq!(lexical_error.code, "xtdb/sql-error");
        for (headroom, code) in [(syntax_bytes - 1, "rtdb/memory-budget-exceeded"), (syntax_bytes, "xtdb/sql-error")] {
            let held = memory.reserve(memory.limit_bytes() - baseline - headroom).unwrap();
            let error = tx.sql().execute_sql(malformed, None).await.unwrap_err();
            assert_eq!(error.code, code);
            assert_eq!(error.context["sql"], malformed);
            if headroom == syntax_bytes { assert_eq!(error, lexical_error); }
            assert_eq!(memory.used_bytes(), baseline + held.bytes());
        }

        let source = format!("ASSERT TRUE /*{}*/", "x".repeat(4096));
        let syntax_bytes = rtdb_sql::statement_syntax_estimate(source.len()).unwrap();
        let probe = MemoryBudget::new(1 << 20);
        let context = resolve.query_context(tx.reads.read(&tx.writes).unwrap(), tx.writes.tx_key().system_time, "UTC", None).unwrap();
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
        let error = tx.sql().execute_sql(&source, None).await.unwrap_err();
        let retained = baseline + short.bytes() + syntax_bytes;
        let expected = format!("Cannot reserve {plan_bytes} bytes from budget {} with {retained} retained", memory.limit_bytes());
        assert_eq!(error.code, "rtdb/memory-budget-exceeded");
        assert_eq!(error.message.as_deref(), Some(expected.as_str()));
        assert_eq!(error.context["sql"], source.as_str());
        assert_eq!(memory.used_bytes(), baseline + short.bytes());
        drop(short);

        let exact = memory.reserve(memory.limit_bytes() - baseline - headroom).unwrap();
        tx.sql().execute_sql(&source, None).await.unwrap();
        assert_eq!(memory.used_bytes(), baseline + exact.bytes());
        drop(exact);
        let missing = tx.sql().execute_sql("INSERT INTO docs (_id) VALUES (?)", None).await.unwrap_err();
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

    async fn query_rows(tx: &OpenTransaction<'_>, sql: &str) -> Result<Vec<Vec<Value>>> {
        let mut cursor = tx.reads.open_query(&tx.writes, tx.decision_time(), sql, Vec::new()).await?;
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
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock)),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            scan_accelerators: Default::default(),cancellation: CancellationToken::new(),
            default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let base = rtdb_fold::PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys())?;
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(over_bare_snapshot(base.snapshot()), key, &options, &context)?;
        tx.sql().execute_sql("INSERT INTO docs RECORDS {_id: 1, v: 1}, {_id: 'two', v: 2}", None).await?;
        tx.sql().execute_sql("PATCH INTO docs RECORDS {_id: 1, w: 3}, {_id: 3, w: 4}", None).await?;
        tx.sql().execute_sql("UPDATE docs SET v = 5 WHERE _id = 'two'", None).await?;

        let iids = tx.writes.iids(&TableRef::new("public", "docs"));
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

    #[tokio::test]
    async fn receipt_retention_without_receipt_tables_skips_and_sees_what_the_transaction_snapshot_sees() -> Result<()> {
        let memory = MemoryBudget::new(1 << 26);
        let context = ResolveContext {
            footprint_grants: Default::default(), decision_clock: None, write_event_origins: false,
            owned_witness_scope: None, database: "xtdb".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock)),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            scan_accelerators: Default::default(),cancellation: CancellationToken::new(),
            default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let key = TransactionKey { tx_id: TxId(64), system_time: Timestamp(10) };
        let items = TableRef::new("public", "items");
        let receipts = receipts_table();
        let tables = [
            items.clone(), receipts.clone(), rtdb_tx::bounded_retry::bounded_receipts_table(),
            rtdb_tx::replay_submission::replay_table(), TableRef::new("xt", rtdb_types::PLACED_ATTEMPT_OUTCOME_TABLE),
        ];
        let base = rtdb_fold::PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys())?;
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(over_bare_snapshot(base.snapshot()), key, &options, &context)?;
        tx.writes.buffer.put(items.clone(), StructFields::from([("_id".into(), Value::I64(1))]), Interval::new(Timestamp(10), Timestamp::MAX)?)?;
        for table in &tables { assert_eq!(tx.writes.buffer.contains_table(table), tx.writes.snapshot()?.contains_table(table), "{table:?}"); }
        assert!(tx.writes.buffer.contains_table(&items) && !tx.writes.buffer.contains_table(&receipts));

        let decision = tx.decision;
        let clock = tx.receipts().observe_retention_clock(Timestamp(10), None, decision).await?;
        tx.receipts().retire_expired_receipts(clock).await?;
        tx.receipts().retire_placed_outcomes(clock).await?;
        assert!(tables[1..].iter().all(|table| !tx.writes.buffer.has_pending_table(table)));

        tx.writes.buffer.put(receipts.clone(), StructFields::from([("_id".into(), Value::Utf8("0/key".into()))]), Interval::new(Timestamp(0), Timestamp(5))?)?;
        for table in &tables { assert_eq!(tx.writes.buffer.contains_table(table), tx.writes.snapshot()?.contains_table(table), "{table:?}"); }
        tx.receipts().retire_expired_receipts(clock).await?;
        Ok(())
    }

    #[test]
    fn source_delete_pages_keep_the_valid_prefix_and_first_row_error() -> Result<()> {
        let memory = MemoryBudget::new(256 << 10);
        let context = ResolveContext {
            footprint_grants: Default::default(), decision_clock: None, write_event_origins: false,
            owned_witness_scope: None, database: "xtdb".into(),
            storage: Arc::new(BufferPool::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock)),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            scan_accelerators: Default::default(),cancellation: CancellationToken::new(),
            default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
            execution_observer: None, tracer: None,
        };
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let table = TableRef::new("public", "items");
        let base = rtdb_fold::PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys())?;
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(over_bare_snapshot(base.snapshot()), key, &options, &context)?;
        tx.writes.append_arrow_deletes(&table, (0u8..64).map(|id| Ok(EntityIdRef::Uuid([id; 16]))))?;

        let bad_page = (64u8..67).map(|id| {
            if id == 65 { Err(Anomaly::invalid_entity_id("Invalid source ID")) }
            else { Ok(EntityIdRef::Uuid([id; 16])) }
        });
        let hold = memory.reserve(memory.limit_bytes() - memory.used_bytes() - 1024)?;
        let error = tx.writes.append_arrow_deletes(&table, bad_page.clone()).unwrap_err();
        assert_eq!(error.code, "rtdb/memory-budget-exceeded");
        drop(hold);
        let error = tx.writes.append_arrow_deletes(&table, bad_page).unwrap_err();
        assert!(error.is(rtdb_types::AnomalyKind::InvalidEntityId));
        assert_eq!(error.code, "xtdb/invalid-id");

        let owned = TableRef::new("rtdb_owned_v1", "items");
        let error = tx.writes.append_arrow_deletes(&owned, std::iter::once(Ok(EntityIdRef::Uuid([65; 16])))).unwrap_err();
        assert_eq!(error.code, "xtdb/forbidden-table");

        let cancelling_page = (65u8..68).map(|id| {
            if id == 66 { context.cancellation.cancel(); }
            Ok(EntityIdRef::Uuid([id; 16]))
        });
        let error = tx.writes.append_arrow_deletes(&table, cancelling_page).unwrap_err();
        assert_eq!(error.code, "xtdb/transaction-cancelled");

        let writes = tx.writes.buffer.stage()?;
        let events = writes.tables()[&table].batch().unwrap();
        assert_eq!(events.len(), 66);
        for id in 0..66u8 {
            let event = events.header(usize::from(id))?;
            assert_eq!(event.position.unwrap().ordinal, u64::from(id));
            assert_eq!(event.iid, EntityIdRef::Uuid([id; 16]).iid_in(&rtdb_testkit::keys::lineage_keys().table(&table)));
            assert_eq!(event.op, EventOp::Delete);
            assert_eq!(event.valid_time, Interval::new(key.system_time, Timestamp::MAX)?);
        }
        Ok(())
    }


}
