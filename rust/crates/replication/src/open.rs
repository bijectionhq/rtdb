use std::sync::Arc;

use rtdb_columnar::MemoryBudget;
use rtdb_format::envelope::chained::{self, ChainedBody, ChainedReplicaFrame};
use rtdb_index::{
    LiveIndex, PartitionState, PartitionValue, TableCatalog,
    head::HeadState,
    catalog::{BoundedCatalog, PageCache, pages::TOP_PAGE_SEQ},
    fold_meta::FoldMeta,
};
use rtdb_storage::{object_store::ReadReservation, reclaim::names::legacy_incarnation};
use rtdb_trie::TrieConfig;
use rtdb_types::{
    Anomaly, ReplicaPosition, Result, SourcePosition, Term, TransactionKey, TxId,
    kernel::{Announce, Incarnation, ObjectName, ObjectRef, Pos},
};
use tokio_util::sync::CancellationToken;

use crate::logs::PartitionReplay;
use crate::{AppliedProgress, PartitionLogs, TermFence};

/// The newest `Announce` at or below the head when the database was opened, and where it was read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Announced {
    pub at: ReplicaPosition,
    pub term: Term,
    pub announce: Announce,
}

/// A database opened from its catalog root, ready to replay the retained log.
pub struct RecoveredPartition {
    pub partition: Arc<PartitionState>,
    pub catalog: Arc<BoundedCatalog>,
    pub announced: Option<Announced>,
    pub progress: AppliedProgress,
    pub fence: TermFence,
    replay_tail: Option<PreparedReplay>,
}

struct PreparedReplay {
    logs: Arc<PartitionLogs>,
    after: ReplicaPosition,
    tail: PartitionReplay,
}

impl RecoveredPartition {
    pub(crate) fn take_replay_tail(&mut self, logs: &Arc<PartitionLogs>, after: ReplicaPosition) -> Result<Option<PartitionReplay>> {
        let Some(prepared) = self.replay_tail.take() else { return Ok(None); };
        if !Arc::ptr_eq(&prepared.logs, logs) || prepared.after != after {
            return Err(invalid("The prepared replica cursor belongs to a different log or root"));
        }
        Ok(Some(prepared.tail))
    }

    /// Replay starts at the retained floor, which the leader trims through the previous announce.
    /// Transactions at or below the root's cut and kernel frames at or below its position are already in the root.
    pub(crate) fn replica_start(&self, logs: &PartitionLogs) -> Result<ReplicaPosition> {
        logs.replica_floor()
    }

    /// Selects initial source progress for the configured log epoch while retaining persisted identities.
    pub fn with_source_floor(mut self, source_floor: SourcePosition) -> Self {
        self.progress.source_position = self.progress.source_position.max(source_floor);
        self
    }
}

/// Every open, follower catch-up and promotion: the newest `Announce` at or below the head,
/// `BoundedCatalog::install` of its root, then a replay cursor over the retained log.
///
/// The log is trimmed through the previous announce, so the scan for the newest one reads at most two flush intervals.
pub async fn open_from_root(logs: &Arc<PartitionLogs>, incarnation: [u8; 16], cache: Arc<PageCache>, config: TrieConfig,
                            cancellation: &CancellationToken) -> Result<RecoveredPartition> {
    let work = async {
        let kernel = legacy_incarnation(uuid::Uuid::from_bytes(incarnation));
        let announced = newest_announce(logs, logs.memory()).await?;
        let catalog = Arc::new(match &announced {
            Some(announced) => BoundedCatalog::install(root_of(kernel, &announced.announce), logs.store(), cache).await?,
            None => BoundedCatalog::empty(kernel, TableCatalog::default().with_system_tables()?, logs.store(), cache),
        });
        let flushed = announced.as_ref().map(|announced| root_cut(&catalog, &announced.announce)).transpose()?;
        let meta = Arc::new(catalog.fold_meta()?.unwrap_or_else(|| FoldMeta::new(incarnation)));
        let head = HeadState::from_parts(catalog.as_ref().clone(), meta, LiveIndex::new(flushed, config))?;
        let partition = Arc::new(PartitionState::new(PartitionValue::loaded(
            head.snapshot.trie_catalog().clone(), catalog.table_catalog().as_ref().clone(), flushed, config)));
        partition.install_head(Arc::clone(&head.catalog), Arc::clone(&head.meta), Arc::clone(head.snapshot.trie_catalog_ref()));
        let progress = AppliedProgress {
            source_position: SourcePosition(i64::try_from(catalog.fold().intake_hw).map_err(|_| invalid("The intake watermark exceeds the source log"))?),
            tx_key: flushed,
            latest_result: None,
            external_token: None,
        };
        let fence = match &announced {
            Some(announced) => TermFence::from_boundary(announced.term, None)?,
            None => TermFence::from_boundary(Term(0), None)?,
        };
        let mut recovered = RecoveredPartition { partition, catalog, announced, progress, fence, replay_tail: None };
        let after = recovered.replica_start(logs)?;
        recovered.replay_tail = logs.recovery_tail(after).await?
            .map(|tail| PreparedReplay { logs: Arc::clone(logs), after, tail });
        Ok(recovered.with_source_floor(logs.source_floor()?))
    };
    cancellation.run_until_cancelled(work).await.ok_or_else(crate::progress::cancelled)?
}

/// The top page an announce names: the catalog incarnation's page for the announced position.
pub(crate) fn root_of(incarnation: Incarnation, announce: &Announce) -> ObjectRef {
    ObjectRef { name: ObjectName { incarnation, seq: TOP_PAGE_SEQ | announce.through.0 }, digest: announce.root }
}

/// The transaction the root's rows run through: default mode orders a transaction at its source position.
fn root_cut(catalog: &BoundedCatalog, announce: &Announce) -> Result<TransactionKey> {
    let tx_id = i64::try_from(catalog.fold().intake_hw).map_err(|_| invalid("The intake watermark exceeds the source log"))?;
    Ok(TransactionKey { tx_id: TxId(tx_id), system_time: announce.t_through })
}

async fn newest_announce(logs: &PartitionLogs, memory: &Arc<MemoryBudget>) -> Result<Option<Announced>> {
    let head = logs.latest_replica_position()?;
    let mut replay = logs.replica_replay(logs.replica_floor()?).await?;
    let mut newest = None;
    let mut read = logs.replica_floor()?;
    while read < head {
        let Some(next) = replay.poll_head(std::time::Duration::ZERO).await? else { break; };
        let reservation = memory.reserve(next.allocation_bound)?;
        let record = replay.read_head(next, ReadReservation::new(next.allocation_bound, reservation)).await?;
        read = ReplicaPosition::from_epoch_offset(logs.replica_epoch, record.metadata.offset.0)?;
        if chained::decode_header(&record.payload).is_err() { continue; }
        let frame = ChainedReplicaFrame::decode(record.payload.clone())?;
        if let ChainedBody::Announce(announce) = frame.body {
            newest = Some(Announced { at: read, term: frame.term, announce });
        }
    }
    Ok(newest)
}

/// The kernel position of a replica record.
pub(crate) fn kernel_position(position: ReplicaPosition, logs: &PartitionLogs) -> Result<Pos> {
    Pos::from_zero_based_offset(position.after_offset(logs.replica_epoch))
        .ok_or_else(|| invalid("The replica position precedes the log"))
}

fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::fault("rtdb.replication/invalid-root", message) }
