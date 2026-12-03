use std::sync::Arc;

use rtdb_columnar::MemoryBudget;
use rtdb_format::envelope::chained::{self, ChainedBody, ChainedReplicaFrame};
use rtdb_index::{PartitionState, catalog::{BoundedCatalog, PageCache}};
use rtdb_storage::object_store::ReadReservation;
use rtdb_trie::TrieConfig;
use rtdb_types::{Anomaly, ReplicaPosition, Result, SourcePosition, Term, kernel::{Announce, Pos}};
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

/// A database opened from its catalog root, ready to replay the log from `through + 1`.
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

    /// Replay starts after the announced position, or at the floor of an unannounced log.
    pub(crate) fn replica_start(&self, logs: &PartitionLogs) -> Result<ReplicaPosition> {
        match &self.announced {
            Some(announced) => announced_through(logs, &announced.announce),
            None => logs.replica_floor(),
        }
    }

    /// Selects initial source progress for the configured log epoch while retaining persisted identities.
    pub fn with_source_floor(mut self, source_floor: SourcePosition) -> Self {
        self.progress.source_position = self.progress.source_position.max(source_floor);
        self
    }
}

/// Every open, follower catch-up and promotion: the newest `Announce` at or below the head,
/// `BoundedCatalog::install` of its root, then a replay cursor from `through + 1`.
///
/// The log is trimmed through the previous announce, so the scan for the newest one reads at most two flush intervals.
pub async fn open_from_root(logs: &Arc<PartitionLogs>, cache: Arc<PageCache>, config: TrieConfig,
                            cancellation: &CancellationToken) -> Result<RecoveredPartition> {
    let work = async {
        let announced = newest_announce(logs, logs.memory()).await?;
        let catalog = Arc::new(match &announced {
            Some(announced) => BoundedCatalog::install(BoundedCatalog::top_ref(announced.announce.root), logs.store(), cache).await?,
            None => BoundedCatalog::empty(cache),
        });
        let partition = Arc::new(PartitionState::open(Arc::clone(&catalog), config)?);
        let progress = AppliedProgress {
            source_position: catalog.intake_hw(),
            tx_key: catalog.latest_completed_tx(),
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

/// Kernel positions count from 1 at replica offset 0, so replay resumes after offset `through - 1`.
fn announced_through(logs: &PartitionLogs, announce: &Announce) -> Result<ReplicaPosition> {
    let Pos(through) = announce.through;
    let offset = i64::try_from(through).map_err(|_| invalid("The announced position exceeds the replica log"))? - 1;
    ReplicaPosition::from_epoch_offset(logs.replica_epoch, offset)
}

/// The kernel position of a replica record.
pub(crate) fn kernel_position(position: ReplicaPosition, logs: &PartitionLogs) -> Result<Pos> {
    Pos::from_zero_based_offset(position.after_offset(logs.replica_epoch))
        .ok_or_else(|| invalid("The replica position precedes the log"))
}

fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::fault("rtdb.replication/invalid-root", message) }
