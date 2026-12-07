//! A session's writes to a placed Multi database: resolved at one tracked read of it, then decided by its writer as one
//! `rtdb.v1.Transact` guarded by that read's claim, through the path a client's `Transact` takes.
//!
//! At N > 1 the read spans every shard at one version, and the write resolves against the part of the one shard that
//! owns its places, anchored at one of them so the writer routes it there ([`super::placed_route`]). Its batch opens at
//! its first operation, once that operation names its places; a read inside the transaction before then reads every
//! shard, and its footprint joins the write's claim.

use std::collections::BTreeSet;
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use rtdb_cell::database_handle::read_capture::DatabaseRead;
use rtdb_cell::database_handle::read_progress::InflightBasis;
use rtdb_fold_persisted::custody_release::CustodyGroupId;
use rtdb_keys::claim_reads::ClaimReads;
use rtdb_sql::PreparedDml;
use rtdb_tx::{scheduled_operation::{ScheduledOperation, ScheduledWrite}, values::TxOp};
use rtdb_value::id::Place;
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
use super::placed_route::{WriteRoute, cross_shard, operation_route};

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
    batch: Staged<A>,
}

/// A write's batch, and at N > 1 the shard it resolves on.
enum Staged<A: PlacedWriteHost> {
    /// The batch resolving the write: at one shard against the whole read, and across shards against the part of the
    /// shard it was routed to.
    Open { batch: A::Batch, shards: Option<Routed> },
    /// A write across shards before an operation named its places.
    Unrouted(Pending),
}

/// A write routed to one shard of a read across shards.
struct Routed {
    /// The read across every shard at one version.
    view: DatabaseRead,
    route: WriteRoute,
}

/// A write across shards whose batch is not open yet.
struct Pending {
    view: DatabaseRead,
    now: Timestamp,
    options: SubmitOptions,
    /// What the transaction read before its batch opened: its claim covers it.
    reads: Arc<ClaimReads>,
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
        if let Staged::Open { batch, shards: None } = &mut self.batch {
            return A::apply_batch(batch, operation).await;
        }
        let database = self.attachment.upgrade().ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable,
            "rtdb.multi/transaction-attachment", "The database was detached during the transaction"))?;
        apply_staged(database.as_ref(), &mut self.batch, operation).await
    }

    fn capture(&self, timezone: String) -> Result<QueryBasis<QueryCapture<A, QueryHead>>> {
        let PlacedBatchRead { read, inflight, current_time, claim_reads } = staged_read(&self.batch)?;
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
            apply_staged(self.database.as_ref(), &mut batch, ScheduledOperation::from(operation.clone())).await?;
        }
        finish(self.database.as_ref(), batch, self.cancellation).await
    }
}

async fn open_batch<A: PlacedWriteHost>(
    database: &A, driver: &Attachment, options: SubmitOptions, now: Timestamp, cancellation: &CancellationToken,
) -> Result<(Staged<A>, BTreeSet<CustodyGroupId>)> {
    let view = driver.query().open(QuerySource::new(At::Linearizable, Reads::Unknown), false, now, cancellation).await?;
    if view.custody_scan.is_some() {
        return Err(Anomaly::unsupported("rtdb.multi/session-custody", "A session write cannot resolve against custody-sealed rows"));
    }
    // A write across shards resolves on the part of the shard its first operation routes it to: the host's
    // `open_batch` resolves against a whole read, so a read across shards reaches it one part at a time.
    if view.snapshot.shard_parts().is_some() {
        return Ok((Staged::Unrouted(Pending { view: view.snapshot, now, options, reads: Arc::default() }), view.custody_groups));
    }
    Ok((database.open_batch(view.snapshot, now, options)?, view.custody_groups))
        .map(|(batch, groups)| (Staged::Open { batch, shards: None }, groups))
}

/// Applies `operation` to the write's batch. Across shards the first operation opens the batch on the part of the
/// shard owning its places (home's where it names none), and every later one must name only that shard's places, or
/// none.
async fn apply_staged<A: PlacedWriteHost>(database: &A, staged: &mut Staged<A>, operation: ScheduledOperation<PreparedDml>) -> Result<()> {
    let opened = match staged {
        Staged::Unrouted(pending) => {
            let route = operation_route(database.database_name(), &pending.view, operation.operation())?.unwrap_or(WriteRoute::HOME);
            Some(open_routed(database, pending, route)?)
        }
        Staged::Open { shards: Some(routed), .. } => {
            let route = operation_route(database.database_name(), &routed.view, operation.operation())?;
            if route.is_some_and(|route| route.shard != routed.route.shard) {
                return Err(cross_shard());
            }
            None
        }
        Staged::Open { shards: None, .. } => None,
    };
    if let Some(opened) = opened {
        *staged = opened;
    }
    match staged {
        Staged::Open { batch, .. } => A::apply_batch(batch, operation).await,
        Staged::Unrouted(_) => Err(Anomaly::fault("rtdb.shard/write-unrouted", "A write applied an operation before it was routed")),
    }
}

/// The batch of a write across shards, routed by `route`: it resolves against that shard's part of the read, and
/// its claim covers what the transaction read before.
fn open_routed<A: PlacedWriteHost>(database: &A, pending: &Pending, route: WriteRoute) -> Result<Staged<A>> {
    let read = pending.view.shard_part(route.shard).ok_or_else(|| Anomaly::new(AnomalyCategory::Busy,
        rtdb_cell::database_handle::sharded_read::SHARD_INCOMPLETE, "The write's read holds no part of the shard owning its places")
        .with_context("shard", route.shard.0.into()))?;
    let batch = database.open_batch(read, pending.now, pending.options.clone())?;
    A::batch_read(&batch)?.claim_reads.record(pending.reads.footprint());
    Ok(Staged::Open { batch, shards: Some(Routed { view: pending.view.clone(), route }) })
}

/// What a read inside the write sees: its batch's read with its own writes, which across shards is the routed shard's
/// part beside every other shard's at the same version, or, before its batch opens, the read across shards itself.
fn staged_read<A: PlacedWriteHost>(staged: &Staged<A>) -> Result<PlacedBatchRead> {
    match staged {
        Staged::Open { batch, shards } => {
            let mut read = A::batch_read(batch)?;
            if let Some(routed) = shards {
                read.read = routed.view.clone().with_shard_part(routed.route.shard, read.read.into_engine_read())?;
            }
            Ok(read)
        }
        Staged::Unrouted(pending) => Ok(PlacedBatchRead {
            read: pending.view.clone(),
            inflight: InflightBasis::of(&pending.view),
            current_time: pending.now,
            claim_reads: Arc::clone(&pending.reads),
        }),
    }
}

/// Resolves the writes and seals their footprint at the cut they read. Across shards the request is anchored at a place
/// of the shard it resolved on, so the writer routes it there.
async fn finish<A: PlacedWriteHost>(database: &A, staged: Staged<A>, cancellation: &CancellationToken) -> Result<ResolvedWrite> {
    let (batch, anchor) = match staged {
        Staged::Open { batch, shards } => (batch, shards.map_or(Place::Home, |routed| routed.route.anchor)),
        // A write across shards that applied no operation resolves nothing, at home.
        Staged::Unrouted(pending) => match open_routed(database, &pending, WriteRoute::HOME)? {
            Staged::Open { batch, .. } => (batch, Place::Home),
            Staged::Unrouted(_) => return Err(Anomaly::fault("rtdb.shard/write-unrouted", "A routed write holds no batch")),
        },
    };
    let (ops, evidence) = database.materialize_batch(batch).await?;
    let ops = ops.anchored_at(anchor);
    let authority = database.serving().read_tokens();
    let claim = cancellation.run_until_cancelled(authority.seal_claim(&evidence)).await
        .ok_or_else(|| Anomaly::new(AnomalyCategory::Interrupted, "rtdb/request-cancelled", "The request was cancelled"))??;
    Ok(ResolvedWrite { ops, claim })
}
