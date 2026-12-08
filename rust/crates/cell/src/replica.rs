//! Read-only `Replica` Active Object outside `rtdb-writer` (Pass E §3.4 Item 7, X6).
//!
//! Owns a passive [`rtdb_tx::follower::Follower`] on its own task, drives log catch-up,
//! and publishes an [`AppliedHead`] monitor via a `watch` channel for readers.
//! On promotion, [`ReplicaHandle::promote`] ends the replica task cleanly and returns
//! the `Follower` by value so the lifecycle Active Object can pass it into `Writer::open`.
//! Read-only nodes use this module without depending on `rtdb-writer`.

use std::sync::Arc;

use logkeeper_contract::Lsn;
use rtdb_fold_persisted::{head::HeadState, ledger::erase_ledger::ErasureReader};
use rtdb_tx::follower::Follower;
use rtdb_value::{
    coord::{Cut as Basis, WriterEpoch},
    error::{Anomaly, AnomalyCategory, Result},
};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::task::AbortOnDropHandle;

const REPLICA_CAPACITY: usize = 32;

/// Immutable snapshot published by [`Replica`] to its [`ReplicaWatch`] monitor.
#[derive(Clone)]
pub struct AppliedHead {
    pub position: Lsn,
    pub epoch: WriterEpoch,
    pub head: Option<HeadState>,
    pub fault: Option<Anomaly>,
}

impl AppliedHead {
    fn of(follower: &Follower, erasure: Option<&(Arc<ErasureReader>, u64)>) -> Self {
        let head = follower.head().map(|head| match erasure {
            Some((reader, ledger_bytes)) => {
                let head = head.with_lineage_erasures(reader.current());
                match reader.read_mark() {
                    Some(ledgers) => head.with_erasure_reader(Arc::clone(reader), ledgers, *ledger_bytes),
                    None => head,
                }
            }
            None => head.clone(),
        });
        Self {
            position: follower.position(),
            epoch: follower.epoch(),
            head,
            fault: follower.regressed().cloned(),
        }
    }
}

/// Passive Monitor Object observed by readers waiting for an applied head or position.
#[derive(Clone)]
pub struct ReplicaWatch {
    rx: watch::Receiver<AppliedHead>,
}

impl ReplicaWatch {
    /// Latest published [`AppliedHead`] without blocking the replica task.
    pub fn current(&self) -> AppliedHead {
        self.rx.borrow().clone()
    }

    /// Marks the currently published head as seen.
    pub fn mark_seen(&mut self) {
        let _ = self.rx.borrow_and_update();
    }

    /// Waits until the replica publishes a newer [`AppliedHead`].
    pub async fn changed(&mut self) -> Result<AppliedHead> {
        self.rx.changed().await.map_err(|_| replica_closed())?;
        Ok(self.rx.borrow().clone())
    }

    /// Waits until the replica has applied at least `target` (or surfaces a sticky fault).
    pub async fn wait_at_least(&mut self, target: Lsn) -> Result<AppliedHead> {
        let current = self.rx
            .wait_for(|state| state.position >= target || state.fault.is_some())
            .await
            .map_err(|_| replica_closed())?
            .clone();
        if let Some(fault) = current.fault {
            return Err(fault);
        }
        Ok(current)
    }
}

enum ReplicaCommand {
    CatchUpHead(oneshot::Sender<Result<HeadState>>),
    CatchUpTo {
        end: Lsn,
        reply: oneshot::Sender<Result<HeadState>>,
    },
    CatchUpProgress(oneshot::Sender<Result<(Basis, u64)>>),
    Promote(oneshot::Sender<Result<Follower>>),
}

/// Active Object driving a single database's passive [`Follower`].
pub struct Replica {
    follower: Follower,
    erasure: Option<(Arc<ErasureReader>, u64)>,
    applied: watch::Sender<AppliedHead>,
    commands: mpsc::Receiver<ReplicaCommand>,
}

impl Replica {
    fn snapshot(&self) -> AppliedHead {
        AppliedHead::of(&self.follower, self.erasure.as_ref())
    }

    async fn run(mut self) {
        while let Some(command) = self.commands.recv().await {
            match command {
                ReplicaCommand::CatchUpHead(reply) => {
                    let result = self.follower.catch_up_head().await.map(|_| ());
                    let snapshot = self.snapshot();
                    let head = result.and_then(|()| snapshot.head.clone().ok_or_else(replica_closed));
                    let _ = self.applied.send_replace(snapshot);
                    let _ = reply.send(head);
                }
                ReplicaCommand::CatchUpTo { end, reply } => {
                    let result = self.follower.catch_up_to(end).await.map(|_| ());
                    let snapshot = self.snapshot();
                    let head = result.and_then(|()| snapshot.head.clone().ok_or_else(replica_closed));
                    let _ = self.applied.send_replace(snapshot);
                    let _ = reply.send(head);
                }
                ReplicaCommand::CatchUpProgress(reply) => {
                    let result = async {
                        match self.follower.catch_up_head().await.map(|_| ()) {
                            Err(error) if error.code == "rtdb/writer-fenced" && self.follower.committed().is_some() => {}
                            other => { other?; }
                        }
                        let committed = self.follower.committed().ok_or_else(replica_closed)?;
                        let cut = committed.transactions.head().cut();
                        let pos = committed.stream.version(committed.head)?.0;
                        Ok((cut.basis, pos))
                    }.await;
                    let _ = self.applied.send_replace(self.snapshot());
                    let _ = reply.send(result);
                }
                ReplicaCommand::Promote(reply) => {
                    let _ = reply.send(Ok(self.follower));
                    return;
                }
            }
        }
    }
}

/// Passive handle to a running [`Replica`] Active Object.
#[derive(Clone)]
pub struct ReplicaHandle {
    commands: mpsc::Sender<ReplicaCommand>,
    applied: watch::Receiver<AppliedHead>,
    _task: Arc<AbortOnDropHandle<()>>,
}

impl ReplicaHandle {
    /// Spawns a [`Replica`] Active Object owning `follower`.
    pub fn spawn(follower: Follower) -> Self {
        Self::spawn_inner(follower, None)
    }

    /// Spawns a [`Replica`] Active Object owning `follower` and applying lineage erasure masking to published heads.
    pub fn spawn_masked(follower: Follower, erasure_reader: Arc<ErasureReader>, erase_ledger_bytes: u64) -> Self {
        Self::spawn_inner(follower, Some((erasure_reader, erase_ledger_bytes)))
    }

    fn spawn_inner(follower: Follower, erasure: Option<(Arc<ErasureReader>, u64)>) -> Self {
        let initial = AppliedHead::of(&follower, erasure.as_ref());
        let (applied_tx, applied_rx) = watch::channel(initial);
        let (commands_tx, commands_rx) = mpsc::channel(REPLICA_CAPACITY);
        let replica = Replica {
            follower,
            erasure,
            applied: applied_tx,
            commands: commands_rx,
        };
        let task = tokio::spawn(replica.run());
        Self {
            commands: commands_tx,
            applied: applied_rx,
            _task: Arc::new(AbortOnDropHandle::new(task)),
        }
    }

    /// Lock-free snapshot of the replica's latest published [`AppliedHead`].
    pub fn applied(&self) -> AppliedHead {
        self.applied.borrow().clone()
    }

    /// Creates a [`ReplicaWatch`] monitor for readers waiting on applied positions.
    pub fn watch(&self) -> ReplicaWatch {
        let mut rx = self.applied.clone();
        let _ = rx.borrow_and_update();
        ReplicaWatch { rx }
    }

    /// Asks the replica to catch up to the current log head and returns the new [`HeadState`].
    pub async fn catch_up_head(&self) -> Result<HeadState> {
        let (tx, rx) = oneshot::channel();
        self.commands.send(ReplicaCommand::CatchUpHead(tx)).await.map_err(|_| replica_closed())?;
        rx.await.map_err(|_| replica_closed())?
    }

    /// Asks the replica to catch up through `end` and returns the new [`HeadState`].
    pub async fn catch_up_to(&self, end: Lsn) -> Result<HeadState> {
        let (tx, rx) = oneshot::channel();
        self.commands.send(ReplicaCommand::CatchUpTo { end, reply: tx }).await.map_err(|_| replica_closed())?;
        rx.await.map_err(|_| replica_closed())?
    }

    /// Catches up the replica to the current log head, updates its published [`AppliedHead`],
    /// and returns the resulting writer head basis and stream version.
    pub async fn catch_up_progress(&self) -> Result<(Basis, u64)> {
        let (tx, rx) = oneshot::channel();
        self.commands.send(ReplicaCommand::CatchUpProgress(tx)).await.map_err(|_| replica_closed())?;
        rx.await.map_err(|_| replica_closed())?
    }

    /// Stops the replica task cleanly and moves its [`Follower`] out by value for promotion into a writer.
    pub async fn promote(self) -> Result<Follower> {
        let (tx, rx) = oneshot::channel();
        self.commands.send(ReplicaCommand::Promote(tx)).await.map_err(|_| replica_closed())?;
        rx.await.map_err(|_| replica_closed())?
    }
}

fn replica_closed() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/replica-closed", "The replica task ended")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_fold_persisted::{
        catalog::{NoSuccessors, PageCache, Successors, roots::{Catalogs, FollowedSuccessors, ForkBatchTime}},
        history::DbHead, meta::FoldMetaLimits,
    };
    use rtdb_log::segment_log::SegmentLog;
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_value::timestamp::Timestamp;
    use uuid::Uuid;

    use super::*;

    struct NoneFollowed;
    impl FollowedSuccessors for NoneFollowed {
        fn of(&self, _: &DbHead) -> Arc<dyn Successors> { Arc::new(NoSuccessors) }
    }

    struct BatchTimes;
    #[async_trait::async_trait]
    impl ForkBatchTime for BatchTimes {
        async fn batch_at(&self, head: &HeadState, storage: &Arc<BufferPool>, time: Timestamp) -> Result<u64> {
            rtdb_fold_persisted::persisted::batch_at(head, storage, time).await
        }
    }

    fn empty_follower() -> Follower {
        let memory = MemoryBudget::new(1 << 24);
        let catalogs = Catalogs {
            batch_times: Arc::new(BatchTimes),
            monotonic: rtdb_effects::system::monotonic(),
            store: Arc::new(rtdb_store::memory::MemoryStore::default()),
            cache: PageCache::new(memory.scope_with_limit(1 << 20)),
            memory,
            fold_meta_limits: FoldMetaLimits::default(),
            lineage_keys: rtdb_keys::memory::lineage_keys(),
            successors: Arc::new(NoneFollowed),
        };
        Follower::new(SegmentLog::new(Uuid::from_u128(9)), catalogs, Duration::from_secs(60))
    }

    #[tokio::test]
    async fn promote_ends_the_replica_and_returns_the_follower_by_value() {
        let handle = ReplicaHandle::spawn(empty_follower());
        let sibling = handle.clone();
        assert_eq!(handle.applied().position, Lsn(0));
        assert!(handle.applied().head.is_none());

        let follower = handle.promote().await.unwrap();
        assert_eq!(follower.position(), Lsn(0));

        let err = sibling.catch_up_head().await.unwrap_err();
        assert_eq!(err.code, "rtdb/replica-closed");
    }
}
