//! A session's writes to a placed Multi database: resolved at one tracked read of it, then decided by its writer as one
//! `rtdb.v1.Transact` guarded by that read's claim, through the path a client's `Transact` takes.

use std::collections::BTreeSet;
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use rtdb_cell::read_capture::DatabaseRead;
use rtdb_cell::read_progress::InflightBasis;
use rtdb_types::custody_release::CustodyGroupId;
use rtdb_query::ClaimReads;
use rtdb_sql::PreparedDml;
use rtdb_resolve::{ScheduledOperation, ScheduledWrite, WriteOperation};
use rtdb_cell::transaction::ResolvedEffects;
use rtdb_types::transaction_api::submission::SubmitOptions;
use rtdb_format::transaction_result::TransactionResult;
use rtdb_types::{Anomaly, AnomalyCategory, AnomalyKind, MemoryBudget, Result, Timestamp, rtdb_v1::{At, ClaimEvidence}};
use tokio_util::sync::CancellationToken;

use crate::{FirstAttempt, OpenWrite, OpenWriteBackend, QueryBasis, QueryCapture, QueryHead, ResolveAttempt, ResolvedWrite, RetryKey, TransactionCapture, complete_write};

use crate::cut::{QuerySource, Reads};

use crate::serving::{ServingAttachment, ServingDriver};

/// Supplies SQL resolution and the serving capability of a placed attachment.
#[async_trait]
pub trait PlacedWriteHost: ServingAttachment {
    type Batch: Send + Sync + 'static;

    fn require_writable(&self) -> Result<()>;
    fn memory(&self) -> &Arc<MemoryBudget>;
    fn fingerprint(&self, operations: &[WriteOperation], options: &SubmitOptions) -> Result<[u8; 32]>;
    fn open_batch(&self, read: DatabaseRead, now: Timestamp, options: SubmitOptions) -> Result<Self::Batch>;
    async fn apply_batch(batch: &mut Self::Batch, operation: ScheduledOperation<PreparedDml>) -> Result<()>;
    fn batch_read(batch: &Self::Batch) -> Result<PlacedBatchRead>;
    async fn materialize_batch(&self, batch: Self::Batch) -> Result<(ResolvedEffects, ClaimEvidence)>;
}

pub struct PlacedBatchRead {
    pub read: DatabaseRead,
    pub inflight: InflightBasis,
    pub current_time: Timestamp,
    pub claim_reads: Arc<ClaimReads>,
}

pub struct PlacedWrite<A: PlacedWriteHost> {
    attachment: Weak<A>,
    groups: BTreeSet<CustodyGroupId>,
    batch: A::Batch,
}

pub async fn open_placed_write<A: PlacedWriteHost>(database: &Arc<A>, options: SubmitOptions, now: Timestamp, cancellation: &CancellationToken) -> Result<OpenWrite<PlacedWrite<A>>> {
    let driver = database.serving_driver();
    let options = SubmitOptions { user_metadata: None, ..options };
    let (batch, groups) = open_batch(database.as_ref(), driver, options, now, cancellation).await?;
    Ok(OpenWrite::new(PlacedWrite { attachment: Arc::downgrade(database), groups, batch }))
}

#[async_trait]
impl<A: PlacedWriteHost> OpenWriteBackend for PlacedWrite<A> {
    type Capture = QueryCapture<A, QueryHead>;
    type Operation = ScheduledOperation<PreparedDml>;

    async fn apply(&mut self, operation: Self::Operation) -> Result<()> {
        A::apply_batch(&mut self.batch, operation).await
    }

    fn capture(&self, timezone: String) -> Result<QueryBasis<QueryCapture<A, QueryHead>>> {
        let PlacedBatchRead { read, inflight, current_time, claim_reads } = A::batch_read(&self.batch)?;
        let capture = TransactionCapture {
            attachment: self.attachment.clone(), read, inflight, groups: self.groups.clone(), current_time, claim_reads,
        };
        Ok(QueryBasis {
            snapshot: rtdb_types::TimeBasis::default(), current_time: capture.current_time.into(),
            capture: Some(QueryCapture::Transaction(Arc::new(capture))),
            resume_token: None, has_await_floor: false, snapshot_time: None, timezone,
        })
    }
}

/// Resolves `operations` against a linearizable read of `database`, or takes `open`'s resolution of them, and has its
/// writer decide them, again at a fresh read while the database changed in between and its client read nothing inside
/// the transaction.
/// Each attempt is keyed from the write's retry key and fingerprinted by the operations its client sent, so a client
/// resending them under the same idempotency key is answered the outcome of the attempt the writer decided rather
/// than applying them twice, and different operations under that key are refused.
pub async fn submit_placed_write<A: PlacedWriteHost>(
    database: &Arc<A>, operations: Vec<ScheduledOperation<PreparedDml>>, options: SubmitOptions, open: Option<OpenWrite<PlacedWrite<A>>>,
    now: impl Fn() -> Timestamp + Send + Sync, cancellation: &CancellationToken,
) -> Result<TransactionResult> {
    let driver = database.serving_driver();
    let writer = driver.writer().ok_or_else(no_writer)?;
    let retry = RetryKey::from_options(&options)?;
    let options = SubmitOptions { user_metadata: None, ..options };
    let operations: Vec<WriteOperation> = operations.into_iter().map(ScheduledOperation::into_operation).collect();
    let fingerprint = database.fingerprint(&operations, &options)?;
    let first = match open {
        Some(open) => open.resolve_first(|staged| async move {
            if !staged.attachment.upgrade().is_some_and(|attachment| Arc::ptr_eq(&attachment, database)) {
                return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/transaction-attachment",
                    "The database was attached again during the transaction"));
            }
            finish(database.as_ref(), staged.batch, cancellation).await
        }).await?,
        None => FirstAttempt::None,
    };
    let memory = database.memory();
    let mut fresh = FreshRead { database, driver, operations: &operations, options: &options, now: &now, cancellation };
    complete_write(writer, &retry, fingerprint, first, &mut fresh, memory, cancellation).await
}

struct FreshRead<'a, A, F> {
    database: &'a Arc<A>,
    driver: &'a dyn ServingDriver,
    operations: &'a [WriteOperation],
    options: &'a SubmitOptions,
    now: &'a F,
    cancellation: &'a CancellationToken,
}

#[async_trait]
impl<A: PlacedWriteHost, F: Fn() -> Timestamp + Send + Sync> ResolveAttempt for FreshRead<'_, A, F> {
    async fn resolve(&mut self) -> Result<ResolvedWrite> {
        let (mut batch, _) = open_batch(self.database.as_ref(), self.driver, self.options.clone(), (self.now)(), self.cancellation).await?;
        for operation in self.operations {
            A::apply_batch(&mut batch, ScheduledOperation::from(operation.clone())).await?;
        }
        finish(self.database.as_ref(), batch, self.cancellation).await
    }
}

async fn open_batch<A: PlacedWriteHost>(
    database: &A, driver: &dyn ServingDriver, options: SubmitOptions, now: Timestamp, cancellation: &CancellationToken,
) -> Result<(A::Batch, BTreeSet<CustodyGroupId>)> {
    let view = driver.query(QuerySource::new(At::Linearizable, Reads::Unknown), false, now, cancellation).await?;
    if view.custody_scan.is_some() {
        return Err(Anomaly::unsupported("rtdb.multi/session-custody", "A session write cannot resolve against custody-sealed rows"));
    }
    Ok((database.open_batch(view.snapshot, now, options)?, view.custody_groups))
}

/// Resolves the writes and seals their footprint at the cut they read.
async fn finish<A: PlacedWriteHost>(database: &A, batch: A::Batch, cancellation: &CancellationToken) -> Result<ResolvedWrite> {
    let (ops, evidence) = database.materialize_batch(batch).await?;
    let authority = database.serving_driver().read_tokens()
        .ok_or_else(|| Anomaly::fault("rtdb.multi/session-claim", "The serving driver has no claim authority"))?;
    let claim = cancellation.run_until_cancelled(authority.seal_claim(&evidence)).await
        .ok_or_else(|| Anomaly::new(AnomalyCategory::Interrupted, "rtdb/request-cancelled", "The request was cancelled"))??;
    Ok(ResolvedWrite { ops, claim })
}

fn no_writer() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/no-writer", "The attachment has no writer").with_kind(AnomalyKind::NoWriter)
}
