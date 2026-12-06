//! Fresh reads at N > 1 (SHARD-v1 §4, V5, CONVERGENCE R2.2 O-M1, E-FD1, O-B1).
//!
//! - **Completeness (V5).** Shard s is complete through `v` iff its stream holds a frame at or above `v`, or every
//!   version at or below `v` the sequencer granted it is in its stream or voided by an epoch fence. The stream case is
//!   local to the shard; the grant case is one query to home ([`ShardPort::completeness`]).
//! - **One shard.** A fresh read applies the one reader rule to the shard's stream (home's [`ShardPort::stream_round`],
//!   which only a current `(shard, epoch)` passes), then waits until every grant the shard requested before the read
//!   is committed or voided ([`ShardProgress`]). It answers at the shard's head, or at `max(head, basis)` once the shard
//!   is complete through the client's basis.
//! - **Several shards.** Each touched shard answers as above; `v_r` is the highest of their heads, and the read waits
//!   until every touched shard is complete through `v_r`. No sequencer hop names `v_r`.
//!
//! At N = 1 a read touches one shard, home, whose grants are the database writer's own reservations: nothing waits.

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use rtdb_format::log_record::shard::ShardId;
use rtdb_log::segment_log::Epoch;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, position::Version};
use tokio::sync::watch;

use super::port::ShardPort;

/// The code of the refusal of a fresh read whose shard was not complete through the read's version within the read's
/// patience: a shard whose writer died stays incomplete until home fences its epoch (V9).
pub const SHARD_INCOMPLETE: &str = "rtdb.shard/incomplete";
/// The code of the refusal of a fresh read on a shard whose writer has not applied every frame its stream holds: it
/// catches up before it answers.
pub const SHARD_FRESH_BEHIND: &str = "rtdb.shard/fresh-behind";

/// How long a fresh read waits for completeness by default: about one detection interval of a dead shard (§4).
pub const READ_PATIENCE: Duration = Duration::from_secs(10);

/// The first and the longest pause between two completeness queries.
const FIRST_PAUSE: Duration = Duration::from_millis(1);
const LONGEST_PAUSE: Duration = Duration::from_millis(50);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Progress {
    /// The highest version the writer's state has applied: its acknowledged head.
    applied: Version,
    /// The number of grant requests issued so far; each request is numbered by the count before it.
    issued: u64,
    /// The requests issued and not yet settled: committed, released, refused or voided.
    unsettled: BTreeSet<u64>,
}

/// A shard writer's progress as its fresh reads see it (a Monitor Object): its acknowledged head, and the grant
/// requests it has in flight. The writer updates it; any number of readers wait on it.
#[derive(Debug)]
pub struct ShardProgress {
    progress: watch::Sender<Progress>,
}

impl ShardProgress {
    pub fn new(applied: Version) -> Arc<Self> {
        Arc::new(Self { progress: watch::channel(Progress { applied, ..Progress::default() }).0 })
    }

    /// The writer's acknowledged head.
    pub fn applied(&self) -> Version { self.progress.borrow().applied }

    /// Records that the writer's state applied through `applied`.
    pub fn applied_through(&self, applied: Version) {
        self.progress.send_if_modified(|progress| {
            let moved = applied > progress.applied;
            progress.applied = progress.applied.max(applied);
            moved
        });
    }

    /// Records a grant request about to be sent, before it leaves the writer, so a read that begins while it is on the
    /// wire waits for it. The request settles when the returned guard drops.
    pub fn request(self: &Arc<Self>) -> GrantRequested {
        let mut ticket = 0;
        self.progress.send_modify(|progress| {
            ticket = progress.issued;
            progress.issued += 1;
            progress.unsettled.insert(ticket);
        });
        GrantRequested { progress: Arc::clone(self), ticket }
    }

    /// The number of grant requests issued so far: a read waits for every one below it.
    pub fn issued(&self) -> u64 { self.progress.borrow().issued }

    /// Waits until every grant request numbered below `issued` has settled.
    pub async fn settled(&self, issued: u64) {
        let mut progress = self.progress.subscribe();
        // The sender lives as long as `self`, so the wait ends only once the predicate holds.
        drop(progress.wait_for(|progress| progress.unsettled.first().is_none_or(|first| *first >= issued)).await);
    }
}

/// A grant request in flight: it settles when this guard drops, after the writer acknowledged, released or withdrew
/// what the grant decided.
#[must_use]
#[derive(Debug)]
pub struct GrantRequested {
    progress: Arc<ShardProgress>,
    ticket: u64,
}

impl Drop for GrantRequested {
    fn drop(&mut self) {
        let ticket = self.ticket;
        self.progress.progress.send_modify(|progress| { progress.unsettled.remove(&ticket); });
    }
}

/// The read side of one shard writer: what a fresh read on its places needs, cheap to clone and usable while the
/// writer runs a batch.
#[derive(Clone)]
pub struct ShardReader {
    shard: ShardId,
    epoch: u64,
    home_epoch: Epoch,
    port: Arc<dyn ShardPort>,
    progress: Arc<ShardProgress>,
    patience: Duration,
}

impl ShardReader {
    pub fn new(shard: ShardId, epoch: u64, home_epoch: Epoch, port: Arc<dyn ShardPort>, progress: Arc<ShardProgress>) -> Self {
        Self { shard, epoch, home_epoch, port, progress, patience: READ_PATIENCE }
    }

    /// This reader, waiting at most `patience` for completeness before refusing [`SHARD_INCOMPLETE`].
    pub fn with_patience(self, patience: Duration) -> Self { Self { patience, ..self } }

    pub fn shard(&self) -> ShardId { self.shard }

    /// V5: whether the shard is complete through `through`. The stream case is answered from the writer's own head;
    /// the grant case is one query to the sequencer.
    pub async fn complete(&self, through: Version) -> Result<bool> {
        // The writer's head is its stream's last applied frame, and the stream is version-monotone (V1).
        if self.progress.applied() >= through {
            return Ok(true);
        }
        self.port.completeness(self.shard, through).await
    }

    /// Waits until the shard is complete through `through` and its writer has applied every frame of its stream at or
    /// below it, or refuses [`SHARD_INCOMPLETE`] after the reader's patience.
    pub async fn await_complete(&self, through: Version) -> Result<()> {
        let poll = async {
            let mut pause = FIRST_PAUSE;
            while !self.complete(through).await? {
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(LONGEST_PAUSE);
            }
            Ok::<(), Anomaly>(())
        };
        let Ok(polled) = tokio::time::timeout(self.patience, poll).await else {
            return Err(Anomaly::new(AnomalyCategory::Busy, SHARD_INCOMPLETE,
                "A shard was not complete through the read's version in time")
                .with_context("shard", self.shard.0.into())
                .with_context("version", through.0.into()));
        };
        polled?;
        // Every frame of the stream at or below `through` was granted before completeness held, so its request was
        // issued before now: once those settle, the writer's head covers each one.
        self.progress.settled(self.progress.issued()).await;
        Ok(())
    }

    /// A fresh read on this one shard (SHARD-v1 §4): the version it answers at.
    ///
    /// Applies the one reader rule to the shard's stream, refusing `Stale` once the writer's `(shard, epoch)` or home
    /// epoch is no longer current, then waits until every grant the shard requested before the read is committed or
    /// voided (O-M1). It answers at the shard's head, or at `basis` once the shard is complete through it when the
    /// client's basis lies above the head.
    pub async fn fresh(&self, basis: Option<Version>) -> Result<Version> {
        let round = self.port.stream_round(self.shard, self.epoch, self.home_epoch).await?;
        // Counted after the round, so it covers every request sent before the read began and every frame the round saw.
        self.progress.settled(self.progress.issued()).await;
        let head = self.progress.applied();
        if round.head.is_some_and(|stream| stream > head) {
            return Err(Anomaly::new(AnomalyCategory::Busy, SHARD_FRESH_BEHIND,
                "The shard's writer has not applied every frame its stream holds")
                .with_context("shard", self.shard.0.into()));
        }
        match basis {
            Some(basis) if basis > head => {
                self.await_complete(basis).await?;
                Ok(basis)
            }
            _ => Ok(head),
        }
    }
}

/// A fresh read across several shards (SHARD-v1 §4, E-FD1): the version `v_r` every touched shard answers at.
///
/// Each shard answers [`ShardReader::fresh`]; `v_r` is the highest of their heads, or the client's `basis` when it is
/// higher, and the read waits until every touched shard is complete through `v_r` (V5). A read of one shard is
/// [`ShardReader::fresh`] itself, so at N = 1 nothing more is asked.
pub async fn fresh_across(readers: &[ShardReader], basis: Option<Version>) -> Result<Version> {
    match readers {
        [] => Err(Anomaly::incorrect("rtdb.shard/read-empty", "A read touches at least one shard")),
        [reader] => reader.fresh(basis).await,
        readers => {
            let heads = futures::future::try_join_all(readers.iter().map(|reader| reader.fresh(None))).await?;
            let v_r = heads.into_iter().chain(basis).max().unwrap_or(Version(0));
            futures::future::try_join_all(readers.iter().map(|reader| reader.await_complete(v_r))).await?;
            Ok(v_r)
        }
    }
}
