use std::sync::Arc;

use rtdb_columnar::read_value;
use rtdb_index::{Snapshot, read::Read};
use rtdb_query::{QueryContext, QueryCursor};
use rtdb_types::{Anomaly, AnomalyCategory, Result, StructFields, TimeUnit, Timestamp, TransactionKey, TxId, Value};
use rtdb_format::PlacedAttemptScope;
use sha2::{Digest, Sha256};

use rtdb_tx::bounded_retry::{BoundedRetry, bounded_receipts_table, duplicate, retry_unverifiable};
use rtdb_tx::idempotency_window::{BoundedWindow, RetryBody, bounded_window, classify_retry_body};
use rtdb_tx::source::{SourceGuard, SourceTransaction};

use super::{OpenTransaction, ResolveContext, interval, open_read_query, receipt_bucket, receipt_id, receipts_table, time_value, tx_key_context};

pub(super) fn receipt_body(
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

pub(super) struct BoundedReceipt {
    id: String,
    digest: String,
    cutoff: Timestamp,
}

pub(super) struct ReceiptLookup {
    snapshot: Snapshot,
    pub(super) context: Arc<QueryContext>,
}

pub(super) enum ReceiptWrite {
    None,
    Classic { id: String, digest: String },
    Bounded(BoundedReceipt),
}

impl ReceiptLookup {
    pub(super) fn new(read: &Read, context: &ResolveContext, time: Timestamp, timezone: &str,
        parent: Option<rtdb_observe::SpanContext>,
    ) -> Result<Self> {
        Ok(Self {
            snapshot: read.snapshot().clone(),
            context: context.query_context(read.clone(), time, timezone, parent)?,
        })
    }

    pub(super) async fn admit(
        &self, request: &SourceTransaction, scope: Option<PlacedAttemptScope>, observed: Timestamp,
    ) -> Result<Result<ReceiptWrite>> {
        match (&request.guard, request.idempotency_key()) {
            (Some(SourceGuard::Bounded(retry)), _) =>
                Ok(self.admit_bounded_retry(&RetryScope::new(scope), request, *retry, observed).await?
                    .map(ReceiptWrite::Bounded)),
            (None, Some(key)) => {
                let digest = match request.body_digest() {
                    Ok(digest) => digest,
                    Err(error) if error.is_caller_error() => return Ok(Err(error)),
                    Err(error) => return Err(error),
                };
                let id = format!("{}\u{1f}{key}", request.options.user.as_deref().unwrap_or(""));
                Ok(self.receipt_outcome(&id, &digest, observed).await?
                    .map(|()| ReceiptWrite::Classic { id, digest }))
            }
            _ => Ok(Ok(ReceiptWrite::None)),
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

impl OpenTransaction<'_> {
    pub(super) fn write_bounded_receipt(&mut self, receipt: BoundedReceipt, observed: Timestamp) -> Result<()> {
        let key = self.writes.tx_key();
        let row = StructFields::from([
            ("_id".into(), Value::Utf8(receipt.id)),
            ("digest".into(), Value::Utf8(receipt.digest)),
            ("tx_id".into(), Value::I64(key.tx_id.0)),
            ("tx_system_time".into(), time_value(key.system_time)),
        ]);
        self.writes.buffer.put(bounded_receipts_table(), row, interval(observed, receipt.cutoff)?)
    }
}
