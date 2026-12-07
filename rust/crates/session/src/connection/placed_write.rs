//! A session's writes to a placed Multi database: resolved at one tracked read of it, then decided by its writer as one
//! `rtdb.v1.Transact` guarded by that read's claim, through the path a client's `Transact` takes.
//!
//! At N > 1 the read spans every shard at one version `v_r`, and the write resolves against all of it as one read: each
//! part serves the rows its shard owns, with the write's own writes over every part (SHARD-v1 §4, §6.2). The request is
//! anchored by the places its operations name ([`super::placed_route`]): at one of them where one shard owns them all,
//! so that shard's writer decides it alone; and where they span shards, at the shard that coordinates it as one
//! cross-shard transaction (§6). Either way the writer checks the write's claim, taken at `v_r`, against every shard it
//! read, at the version below its decision's, so the write commits only as it would have resolved there.

use std::collections::BTreeSet;
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use rtdb_cell::database_handle::read_capture::DatabaseRead;
use rtdb_cell::database_handle::read_progress::InflightBasis;
use rtdb_fold_persisted::custody_release::CustodyGroupId;
use rtdb_keys::claim_reads::ClaimReads;
use rtdb_sql::PreparedDml;
use rtdb_tx::{scheduled_operation::{ScheduledOperation, ScheduledWrite}, resolution::{ResolvedWrite, ShardBase}, values::TxOp};
use rtdb_value::id::Place;
use rtdb_cell::database_handle::transaction::ResolvedEffects;
use rtdb_tx::transaction_api::submission::SubmitOptions;
use rtdb_format::transaction_result::TransactionResult;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp},
    rtdb_budget::memory::MemoryBudget,
    rtdb_log::selection::At,
};
use tokio_util::sync::CancellationToken;

use crate::{connection::{FirstAttempt, OpenWrite, OpenWriteBackend, QueryBasis, ResolveAttempt, ClaimedWrite, RetryKey, complete_write}, QueryCapture, QueryHead, QueryView, TransactionCapture};
use rtdb_cell::database_handle::placement::Placement;

use super::placed_route::operation_places_in;

use crate::cut::{QuerySource, Reads};

use crate::serving::{Attachment, ServingAttachment};

/// Supplies SQL resolution and the serving capability of a placed attachment.
#[async_trait]
pub trait PlacedWriteHost: ServingAttachment {
    type Batch: Send + Sync + 'static;

    fn require_writable(&self) -> Result<()>;
    /// The database name the write's statements bind against.
    fn database_name(&self) -> &str;
    fn memory(&self) -> &Arc<MemoryBudget>;
    fn fingerprint(&self, operations: &[TxOp], options: &SubmitOptions) -> Result<[u8; 32]>;
    /// A batch resolving against `read`, a read of one shard.
    fn open_batch(&self, read: DatabaseRead, now: Timestamp, options: SubmitOptions) -> Result<Self::Batch>;
    /// A batch resolving against every part of a read across shards as one read (SHARD-v1 §4, §6.2).
    fn open_across(&self, shards: ShardBase, now: Timestamp, options: SubmitOptions) -> Result<Self::Batch>;
    async fn apply_batch(batch: &mut Self::Batch, operation: ScheduledOperation<PreparedDml>) -> Result<()>;
    /// What a read inside the write reads: across shards, every part with the batch's writes over it.
    fn batch_read(batch: &Self::Batch) -> Result<PlacedBatchRead>;
    async fn finish_batch(&self, batch: Self::Batch) -> Result<ResolvedWrite>;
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
    staged: Staged<A>,
}

/// A write's batch, and at N > 1 the places its operations named.
struct Staged<A: PlacedWriteHost> {
    batch: A::Batch,
    across: Option<Across>,
}

/// A write whose read spans every shard (SHARD-v1 §4).
struct Across {
    /// The read across every shard at one version, whose home part binds the write's statements.
    view: DatabaseRead,
    /// The places the write's operations named so far, by which its request is anchored; `None` once one named places
    /// it cannot bound.
    places: Option<BTreeSet<Place>>,
}

impl Across {
    /// Adds the places `operation` names: a move of a row across shards names its old place and its new one.
    fn name(&mut self, database: &str, operation: &TxOp, memory: &Arc<MemoryBudget>) -> Result<()> {
        let named = operation_places_in(database, &self.view, operation, memory)?;
        self.places = match (self.places.take(), named) {
            (Some(mut places), Some(named)) => {
                places.extend(named);
                Some(places)
            }
            _ => None,
        };
        Ok(())
    }

    /// The place the write's request is anchored at, by home's placement map in the write's read.
    fn anchor(&self) -> Place {
        self.view.shard_parts()
            .and_then(|parts| Placement::new(&parts.placement).anchor_write(self.places.as_ref()))
            .map_or(Place::Home, |route| route.anchor)
    }
}

pub async fn open_placed_write<A: PlacedWriteHost>(database: &Arc<A>, options: SubmitOptions, now: Timestamp, cancellation: &CancellationToken) -> Result<OpenWrite<PlacedWrite<A>>> {
    let driver = database.serving();
    let options = SubmitOptions { user_metadata: None, ..options };
    let (staged, groups) = open_batch(database.as_ref(), driver, options, now, cancellation).await?;
    Ok(OpenWrite::new(PlacedWrite { attachment: Arc::downgrade(database), groups, staged }))
}

#[async_trait]
impl<A: PlacedWriteHost> OpenWriteBackend for PlacedWrite<A> {
    type Capture = QueryCapture<A, QueryHead>;
    type Operation = ScheduledOperation<PreparedDml>;

    async fn apply(&mut self, operation: Self::Operation) -> Result<()> {
        if self.staged.across.is_none() {
            return A::apply_batch(&mut self.staged.batch, operation).await;
        }
        let database = self.attachment.upgrade().ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable,
            "rtdb.multi/transaction-attachment", "The database was detached during the transaction"))?;
        apply_staged(database.as_ref(), &mut self.staged, operation).await
    }

    fn capture(&self, timezone: String) -> Result<QueryBasis<QueryCapture<A, QueryHead>>> {
        let PlacedBatchRead { read, inflight, current_time, claim_reads } = A::batch_read(&self.staged.batch)?;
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
            finish(database.as_ref(), staged.staged, cancellation).await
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
    async fn resolve(&mut self) -> Result<ClaimedWrite> {
        let (mut staged, _) = open_batch(self.database.as_ref(), self.driver, self.options.clone(), (self.now)(), self.cancellation).await?;
        for operation in self.operations {
            apply_staged(self.database.as_ref(), &mut staged, ScheduledOperation::from(operation.clone())).await?;
        }
        finish(self.database.as_ref(), staged, self.cancellation).await
    }
}

/// Opens the write's batch at a linearizable read: at N > 1 one across every shard at one version, which the batch
/// reads as one.
async fn open_batch<A: PlacedWriteHost>(
    database: &A, driver: &Attachment, options: SubmitOptions, now: Timestamp, cancellation: &CancellationToken,
) -> Result<(Staged<A>, BTreeSet<CustodyGroupId>)> {
    let view = driver.query().open(QuerySource::new(At::Linearizable, Reads::Unknown), false, now, cancellation).await?;
    if view.custody_scan.is_some() {
        return Err(Anomaly::unsupported("rtdb.multi/session-custody", "A session write cannot resolve against custody-sealed rows"));
    }
    let across = view.snapshot.shard_parts().is_some()
        .then(|| Across { view: view.snapshot.clone(), places: Some(BTreeSet::new()) });
    let (batch, groups) = batch_at(database, view, now, options)?;
    Ok((Staged { batch, across }, groups))
}

/// The batch resolving against `view`'s read: at one shard against it, and across shards against every part of it as
/// one read.
fn batch_at<A: PlacedWriteHost>(database: &A, view: QueryView, now: Timestamp, options: SubmitOptions) -> Result<(A::Batch, BTreeSet<CustodyGroupId>)> {
    if let Some(shards) = view.snapshot.shard_base() {
        return Ok((database.open_across(shards, now, options)?, view.custody_groups));
    }
    Ok((database.open_batch(view.snapshot, now, options)?, view.custody_groups))
}

/// Applies `operation` to the write's batch; across shards, once the places it names are added to the write's.
async fn apply_staged<A: PlacedWriteHost>(database: &A, staged: &mut Staged<A>, operation: ScheduledOperation<PreparedDml>) -> Result<()> {
    if let Some(across) = &mut staged.across {
        across.name(database.database_name(), operation.operation(), database.memory())?;
    }
    A::apply_batch(&mut staged.batch, operation).await
}

/// Resolves the writes and seals their footprint at the cut they read. Across shards the request is anchored by the
/// places its operations named, so the writer routes it to the shard that decides it, alone or as a cross-shard
/// transaction's coordinator.
async fn finish<A: PlacedWriteHost>(database: &A, staged: Staged<A>, cancellation: &CancellationToken) -> Result<ClaimedWrite> {
    let Staged { batch, across } = staged;
    let anchor = across.as_ref().map_or(Place::Home, Across::anchor);
    let (effects, evidence) = database.finish_batch(batch).await?.into_parts();
    let ops = ResolvedEffects::from(effects).anchored_at(anchor);
    let authority = database.serving().read_tokens();
    let claim = cancellation.run_until_cancelled(authority.seal_claim(&evidence)).await
        .ok_or_else(|| Anomaly::new(AnomalyCategory::Interrupted, "rtdb/request-cancelled", "The request was cancelled"))??;
    Ok(ClaimedWrite { ops, claim })
}
