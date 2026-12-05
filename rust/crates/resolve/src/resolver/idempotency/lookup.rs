use std::sync::Arc;

use rtdb_columnar::read_value;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_fold_persisted::read::Read;
use rtdb_query::{QueryContext, QueryCursor};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, logical::TimeUnit, timestamp::Timestamp, position::{TransactionKey, TxId}, value::Value};
use rtdb_format::PlacedAttemptScope;
use sha2::{Digest, Sha256};

use rtdb_tx::bounded_retry::{BoundedRetry, bounded_receipts_table, duplicate, retry_unverifiable};
use rtdb_tx::idempotency_window::{BoundedWindow, RetryBody, bounded_window, classify_retry_body};
use rtdb_tx::source::{SourceGuard, SourceTransaction};

use super::{BoundedReceipt, ReceiptWrite, RetentionClock, RetryProbe, receipt_bucket, receipt_id, receipts_table};
use super::receipts::installed_receipt_time;
use super::super::{ResolveContext, open_read_query, time_value, tx_key_context};

fn receipt_body(
    stored: Value,
    supplied: &str,
    error_code: &'static str,
) -> Result<RetryBody> {
    let matches = match stored {
        Value::Utf8(digest) => Some(digest == supplied),
        Value::Null | Value::Undefined => None,
        _ => {
            return Err(Anomaly::fault(
                error_code,
                "A retry receipt has an invalid body digest",
            ));
        }
    };
    Ok(classify_retry_body(matches))
}

struct RetryScope(String);

impl RetryScope {
    fn new(placed: Option<PlacedAttemptScope>) -> Self {
        let scope = placed.map_or_else(|| "classic".into(), |placed| {
            placed.history_fingerprint().iter().map(|byte| format!("{byte:02x}")).collect()
        });
        Self(scope)
    }

    fn receipt_id(&self, principal: Option<&str>, retry: BoundedRetry) -> String {
        let mut digest = Sha256::new();
        digest.update(b"rtdb/bounded-retry-id/v1\0");
        digest.update(self.0.as_bytes());
        digest.update(retry.nonce().as_bytes());
        digest.update(retry.cutoff().0.to_be_bytes());
        if let Some(principal) = principal {
            digest.update([1]);
            digest.update(principal.as_bytes());
        } else {
            digest.update([0]);
        }
        format!("receipt/v1/{:x}", digest.finalize())
    }
}

struct ReceiptLookup {
    snapshot: Snapshot,
    context: Arc<QueryContext>,
}

enum LookupKey<'a> {
    Bounded(BoundedRetry),
    Classic(&'a str),
}

impl RetryProbe {
    pub(in crate::resolver) async fn observe(
        base: &Read, context: &ResolveContext, request: &SourceTransaction, scope: Option<PlacedAttemptScope>,
        appended: Timestamp, previous: Option<Timestamp>, parent: Option<rtdb_observe::SpanContext>,
    ) -> Result<Option<Self>> {
        let key = match (&request.guard, request.idempotency_key()) {
            (Some(SourceGuard::Bounded(retry)), _) => LookupKey::Bounded(*retry),
            (None, Some(key)) => LookupKey::Classic(key),
            _ => return Ok(None),
        };
        let decision = match &context.decision_clock {
            Some(clock) => Some(clock.observe().await?),
            None => None,
        };
        let predecessor = base.tx_basis();
        let lookup = ReceiptLookup {
            snapshot: base.snapshot().clone(),
            context: context.query_context(
                base.clone(), predecessor.map_or(appended, |head| head.system_time), &request.options.default_tz, parent,
            )?,
        };
        let previous = match (previous, predecessor) {
            (Some(time), _) => Some(time),
            (None, Some(head)) => installed_receipt_time(Arc::clone(&lookup.context), head).await?,
            (None, None) => None,
        };
        let clock = RetentionClock::with_decision(previous, appended, decision);
        let receipt = lookup.admit(key, request, scope, clock.time()).await?;
        Ok(Some(Self { decision, clock, receipt }))
    }
}

impl ReceiptLookup {
    async fn admit(
        &self, key: LookupKey<'_>, request: &SourceTransaction, scope: Option<PlacedAttemptScope>, observed: Timestamp,
    ) -> Result<Result<ReceiptWrite>> {
        match key {
            LookupKey::Bounded(retry) =>
                Ok(self.admit_bounded_retry(&RetryScope::new(scope), request, retry, observed).await?
                    .map(ReceiptWrite::Bounded)),
            LookupKey::Classic(key) => {
                let digest = match request.body_digest() {
                    Ok(digest) => digest,
                    Err(error) if error.is_caller_error() => return Ok(Err(error)),
                    Err(error) => return Err(error),
                };
                let id = format!("{}\u{1f}{key}", request.options.user.as_deref().unwrap_or(""));
                Ok(self.receipt_outcome(&id, &digest, observed).await?
                    .map(|()| ReceiptWrite::Classic { id, digest }))
            }
        }
    }

    async fn open_query(&self, sql: &str, arguments: Vec<Value>) -> Result<QueryCursor> {
        open_read_query(Arc::clone(&self.context), sql, arguments).await
    }

    /// Looks up the definite retry outcome for the scoped identity.
    async fn receipt_outcome(
        &self,
        id: &str,
        digest: &str,
        log_time: Timestamp,
    ) -> Result<Result<()>> {
        if !self.snapshot.contains_table(&receipts_table()) { return Ok(Ok(())); }
        let bucket = receipt_bucket(log_time);
        let mut query = self.open_query(
            "SELECT digest, tx_id, tx_system_time FROM xt.idempotency_receipts FOR ALL VALID_TIME WHERE _id IN (?, ?) AND (_valid_to IS NULL OR _valid_to > ?) ORDER BY tx_system_time DESC LIMIT 1",
            vec![receipt_id(id, bucket), receipt_id(id, bucket - 1), time_value(log_time)],
        ).await?;
        while let Some(batch) = query.next_batch().await? {
            let batch = batch.batch();
            if batch.num_rows() == 0 { continue; }
            let cell = |index: usize| rtdb_columnar::read_value(batch.schema().field(index), batch.column(index).as_ref(), 0);
            let (Value::I64(tx_id), Value::Timestamp { value: system_time, .. }) = (cell(1)?, cell(2)?) else {
                return Err(Anomaly::fault("rtdb.tx/idempotency-receipt", "A retry receipt has no original transaction"));
            };
            let original = TransactionKey { tx_id: TxId(tx_id), system_time: Timestamp(system_time) };
            let error = match receipt_body(cell(0)?, digest, "rtdb.tx/idempotency-receipt")? {
                rtdb_tx::idempotency_window::RetryBody::Duplicate =>
                    Anomaly::incorrect("rtdb/idempotency-duplicate", "A transaction with this idempotency key already committed"),
                rtdb_tx::idempotency_window::RetryBody::Conflict =>
                    Anomaly::new(AnomalyCategory::Conflict, "rtdb/idempotency-conflict", "This idempotency key already committed a different transaction"),
                rtdb_tx::idempotency_window::RetryBody::Unverifiable => return Ok(Err(rtdb_tx::bounded_retry::retry_unverifiable(original.tx_id.0))),
            };
            return Ok(Err(error.with_context("original", tx_key_context(original)?)
                .with_context("original-tx-id", tx_id.into()).with_context("original-system-time-micros", system_time.into())));
        }
        Ok(Ok(()))
    }

    async fn admit_bounded_retry(
        &self,
        scope: &RetryScope,
        request: &SourceTransaction,
        retry: BoundedRetry,
        observed: Timestamp,
    ) -> Result<Result<BoundedReceipt>> {
        let cutoff = retry.cutoff();
        match bounded_window(observed.0, cutoff.0) {
            BoundedWindow::Expired => return Ok(Err(Anomaly::incorrect("rtdb/idempotency-expired", "The bounded retry identity reached its exclusive cutoff"))),
            BoundedWindow::TooLong => return Ok(Err(Anomaly::incorrect("rtdb/idempotency-window", "The bounded retry deadline is more than an hour after admission"))),
            BoundedWindow::Open => {}
        }
        let id = scope.receipt_id(request.options.user.as_deref(), retry);
        let digest = match request.body_digest() {
            Ok(digest) => digest,
            Err(error) if error.is_caller_error() => return Ok(Err(error)),
            Err(error) => return Err(error),
        };
        if self.snapshot.contains_table(&bounded_receipts_table()) {
            let mut query = self.open_query(
                "SELECT digest, tx_id, tx_system_time FROM xt.bounded_retry_receipts FOR ALL VALID_TIME WHERE _id = ?",
                vec![Value::Utf8(id.clone())],
            ).await?;
            while let Some(batch) = query.next_batch().await? {
                let batch = batch.batch();
                if batch.num_rows() == 0 { continue; }
                let cell = |index: usize| read_value(batch.schema().field(index), batch.column(index).as_ref(), 0);
                let (Value::I64(tx_id), Value::Timestamp { value: system_time, unit: TimeUnit::Microsecond, .. }) =
                    (cell(1)?, cell(2)?) else {
                        return Err(Anomaly::fault("rtdb.tx/bounded-retry-receipt", "A bounded retry receipt has no original transaction key"));
                    };
                let original = TransactionKey { tx_id: TxId(tx_id), system_time: Timestamp(system_time) };
                let error = match receipt_body(cell(0)?, &digest, "rtdb.tx/bounded-retry-receipt")? {
                    RetryBody::Duplicate => duplicate(original),
                    RetryBody::Conflict => Anomaly::new(
                        AnomalyCategory::Conflict, "rtdb/idempotency-conflict",
                        "This bounded retry identity already names another transaction",
                    ),
                    RetryBody::Unverifiable => retry_unverifiable(original.tx_id.0),
                };
                return Ok(Err(error));
            }
        }
        Ok(Ok(BoundedReceipt { id, digest, cutoff }))
    }
}
