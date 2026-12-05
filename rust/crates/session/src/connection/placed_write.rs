//! A session's writes to a placed Multi database: resolved at one tracked read of it, then decided by its writer as one
//! `rtdb.v1.Transact` guarded by that read's claim, through the path a client's `Transact` takes.

use std::collections::BTreeSet;
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use rtdb_cell::database_handle::read_capture::DatabaseRead;
use rtdb_cell::database_handle::read_progress::InflightBasis;
use rtdb_fold_persisted::custody_release::CustodyGroupId;
use rtdb_keys::claim_reads::ClaimReads;
use rtdb_sql::PreparedDml;
use rtdb_tx::{scheduled_operation::{ScheduledOperation, ScheduledWrite}, values::TxOp};
use rtdb_cell::database_handle::transaction::ResolvedEffects;
use rtdb_tx::transaction_api::submission::SubmitOptions;
use rtdb_format::transaction_result::TransactionResult;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp},
    rtdb_budget::memory::MemoryBudget,
    rtdb_log::selection::At,
    rtdb_keys::claims::ClaimEvidence,
};
use tokio_util::sync::CancellationToken;

use crate::{connection::{FirstAttempt, OpenWrite, OpenWriteBackend, QueryBasis, ResolveAttempt, ResolvedWrite, RetryKey, complete_write}, QueryCapture, QueryHead, TransactionCapture};

use crate::cut::{QuerySource, Reads};

use crate::serving::{Attachment, ServingAttachment};

/// Supplies SQL resolution and the serving capability of a placed attachment.
#[async_trait]
pub trait PlacedWriteHost: ServingAttachment {
    type Batch: Send + Sync + 'static;

    fn require_writable(&self) -> Result<()>;
    fn memory(&self) -> &Arc<MemoryBudget>;
    fn fingerprint(&self, operations: &[TxOp], options: &SubmitOptions) -> Result<[u8; 32]>;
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
    let driver = database.serving();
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
            snapshot: rtdb_value::position::TimeBasis::default(), current_time: capture.current_time.into(),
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
    let driver = database.serving();
    let writer = driver.write();
    let retry = RetryKey::from_options(&options)?;
    let options = SubmitOptions { user_metadata: None, ..options };
    let operations: Vec<TxOp> = operations.into_iter().map(ScheduledOperation::into_operation).collect();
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
    complete_write(&writer, &retry, fingerprint, first, &mut fresh, memory, cancellation).await
}

struct FreshRead<'a, A, F> {
    database: &'a Arc<A>,
    driver: &'a Attachment,
    operations: &'a [TxOp],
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
    database: &A, driver: &Attachment, options: SubmitOptions, now: Timestamp, cancellation: &CancellationToken,
) -> Result<(A::Batch, BTreeSet<CustodyGroupId>)> {
    let view = driver.query().open(QuerySource::new(At::Linearizable, Reads::Unknown), false, now, cancellation).await?;
    if view.custody_scan.is_some() {
        return Err(Anomaly::unsupported("rtdb.multi/session-custody", "A session write cannot resolve against custody-sealed rows"));
    }
    Ok((database.open_batch(view.snapshot, now, options)?, view.custody_groups))
}

/// Resolves the writes and seals their footprint at the cut they read.
async fn finish<A: PlacedWriteHost>(database: &A, batch: A::Batch, cancellation: &CancellationToken) -> Result<ResolvedWrite> {
    let (ops, evidence) = database.materialize_batch(batch).await?;
    let authority = database.serving().read_tokens();
    let claim = cancellation.run_until_cancelled(authority.seal_claim(&evidence)).await
        .ok_or_else(|| Anomaly::new(AnomalyCategory::Interrupted, "rtdb/request-cancelled", "The request was cancelled"))??;
    Ok(ResolvedWrite { ops, claim })
}
