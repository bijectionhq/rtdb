use rtdb_fold_persisted::read::Read;
use rtdb_format::decision_clock::DecisionObservation;
use rtdb_tx::{RECEIPT_WINDOW_MICROS, bounded_retry::is_bounded_receipts_table, idempotency_window::advance_retry_clock, replay_submission::{ReplaySubmission, is_replay_table}, source::{SourceGuard, SourceTransaction}};
use {
    rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp, position::{TransactionKey, TxId}, value::Value},
    rtdb_budget::position::SourcePosition,
};

use super::{
    ResolveContext, footprint_grant_state::ASSERT_FAILED,
    transaction_reads::TransactionReads, transaction_writes::TransactionWrites,
};

mod lookup;
mod receipts;

fn receipt_bucket(time: Timestamp) -> i64 { time.0.div_euclid(RECEIPT_WINDOW_MICROS) }
fn receipt_id(id: &str, bucket: i64) -> Value { Value::Utf8(format!("{bucket}/{id}")) }

fn receipts_table() -> TableRef { TableRef::new("xt", "idempotency_receipts") }

#[derive(Clone, Copy)]
pub(super) struct RetentionClock {
    time: Timestamp,
    previous: Option<Timestamp>,
}

impl RetentionClock {
    fn observe(previous: Option<Timestamp>, appended: Timestamp) -> Self {
        Self { time: Timestamp(advance_retry_clock(previous.unwrap_or(appended).0, appended.0)), previous }
    }

    fn with_decision(
        previous: Option<Timestamp>,
        appended: Timestamp,
        decision: Option<DecisionObservation>,
    ) -> Self {
        decision.map_or_else(|| Self::observe(previous, appended),
            |sample| Self { time: sample.instant, previous })
    }

    pub(super) fn time(self) -> Timestamp { self.time }

    /// Whether the transaction at `version` sweeps expired receipts: every 64th version, and the first transaction of each
    /// second. A version is a transaction id, so at one stream this is the sweep of every 64th transaction id.
    // TODO(shard f1): take `Version` once f1 renames `TransactionKey::tx_id` to it; the `TxId` is the version until then.
    fn collect_at(self, version: TxId) -> bool {
        const SECOND: i64 = 1_000_000;
        version.0.rem_euclid(64) == 0
            || self.previous.is_some_and(|previous| previous.0.div_euclid(SECOND) < self.time.0.div_euclid(SECOND))
    }
}

struct BoundedReceipt {
    id: String,
    digest: String,
    cutoff: Timestamp,
}

enum ReceiptWrite {
    Classic { id: String, digest: String },
    Bounded(BoundedReceipt),
}

pub(super) struct RetryProbe {
    decision: Option<DecisionObservation>,
    clock: RetentionClock,
    receipt: Result<ReceiptWrite>,
}

impl RetryProbe {
    pub(super) fn refused(&self) -> bool { self.receipt.is_err() }

    pub(super) fn decision(&self) -> Option<DecisionObservation> { self.decision }
}

enum RetryAction<'a> {
    Unkeyed,
    Receipt(ReceiptWrite),
    Replay(&'a ReplaySubmission),
}

pub(super) struct AdmittedRetry<'a> {
    action: RetryAction<'a>,
    clock: RetentionClock,
}

impl AdmittedRetry<'_> {
    pub(super) fn check_scope(&self, has_source_controls: bool) -> Result<()> {
        if has_source_controls && matches!(&self.action, RetryAction::Receipt(ReceiptWrite::Bounded(_))) {
            return Err(Anomaly::incorrect("rtdb/idempotency-owned-scope", "Bounded application retry metadata is supported on ordinary transactions"));
        }
        Ok(())
    }
}

pub(super) enum ResultOrigin {
    Source { position: SourcePosition, appended: Timestamp },
    External,
}

pub(super) fn has_retry_identity(request: &SourceTransaction) -> bool {
    request.guard.is_some() || request.idempotency_key().is_some()
}

pub(super) fn is_receipt_table(table: &TableRef) -> bool {
    *table == receipts_table() || is_bounded_receipts_table(table) || is_replay_table(table)
}

pub(super) async fn head_receipt_time(context: &ResolveContext, applied: Read, head: TransactionKey) -> Result<Option<Timestamp>> {
    let query = context.query_context(applied, head.system_time, &context.default_tz, None)?;
    receipts::installed_receipt_time(query, head).await
}

pub(super) struct TransactionReceipts<'t, 'a> {
    writes: &'t mut TransactionWrites<'a>,
    reads: &'t TransactionReads<'a>,
    decision_time: Timestamp,
}

impl<'t, 'a> TransactionReceipts<'t, 'a> {
    pub(super) fn new(writes: &'t mut TransactionWrites<'a>, reads: &'t TransactionReads<'a>, decision_time: Timestamp) -> Self {
        Self { writes, reads, decision_time }
    }
}

impl TransactionReceipts<'_, '_> {
    pub(super) async fn admit_source<'a>(
        &self, request: &'a SourceTransaction, probe: Option<RetryProbe>, appended: Timestamp,
        previous: Option<Timestamp>, decision: Option<DecisionObservation>,
    ) -> Result<(RetentionClock, Result<AdmittedRetry<'a>>)> {
        if let Some(probe) = probe {
            let clock = probe.clock;
            return Ok((clock, probe.receipt.map(|receipt| AdmittedRetry { action: RetryAction::Receipt(receipt), clock })));
        }
        let clock = self.observe_retention_clock(appended, previous, decision).await?;
        let action = match &request.guard {
            Some(SourceGuard::Replay(replay)) => RetryAction::Replay(replay),
            _ => RetryAction::Unkeyed,
        };
        Ok((clock, Ok(AdmittedRetry { action, clock })))
    }

    pub(super) async fn check_replay(&self, retry: &AdmittedRetry<'_>) -> Result<()> {
        match &retry.action {
            RetryAction::Replay(replay) => self.check_replay_marker(replay, retry.clock.time()).await,
            _ => Ok(()),
        }
    }

    pub(super) fn stage_candidate_marker(&mut self, retry: &AdmittedRetry<'_>) -> Result<()> {
        match &retry.action {
            RetryAction::Replay(replay) => self.write_replay_marker(replay),
            RetryAction::Receipt(ReceiptWrite::Classic { id, digest }) => self.put_receipt(id, digest, retry.clock.time()),
            _ => Ok(()),
        }
    }

    /// A bounded identity records the selected result even after the candidate writes were discarded.
    pub(super) fn stage_outcome_receipt(&mut self, retry: AdmittedRetry<'_>) -> Result<()> {
        if let RetryAction::Receipt(ReceiptWrite::Bounded(receipt)) = retry.action {
            self.write_bounded_receipt(receipt, retry.clock.time())?;
        }
        Ok(())
    }

    pub(super) async fn attribute_guard_failure(&self, request: &SourceTransaction, index: usize, error: Anomaly) -> Result<Anomaly> {
        const IDEMPOTENCY_GUARD_RESULT: &str = "rtdb/idempotency-guard";

        if error.code != ASSERT_FAILED { return Ok(error); }
        match &request.guard {
            Some(SourceGuard::Application(guard)) => {
                use rtdb_tx::guard_attribution::{guard_time_at, with_historical_original};

                let guard_time = guard_time_at(index, guard.after_bootstrap, guard.submitted_at.0);
                let error = error.with_context(IDEMPOTENCY_GUARD_RESULT, guard_time.map_or(false.into(), Into::into));
                if let (Some(sample), Some(id)) = (guard_time, request.idempotency_key())
                    && let Some(original) = self.historical_guard_original(id, Timestamp(sample)).await?
                {
                    return Ok(with_historical_original(error, original));
                }
                Ok(error)
            }
            Some(SourceGuard::Replay(_) | SourceGuard::Bounded(_)) => Ok(error.with_context(IDEMPOTENCY_GUARD_RESULT, false.into())),
            None => Ok(error),
        }
    }
}

#[cfg(test)]
mod tests;
