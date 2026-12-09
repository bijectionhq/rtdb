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

use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, atomic::{AtomicU64, Ordering}}, time::Duration};

use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::{head::HeadState, history::ShardPlacement};
use rtdb_value::coord::WriterEpoch;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, coord::Version};
use tokio::sync::watch;

use super::port::ShardPort;

/// The code of the refusal of a fresh read whose shard was not complete through the read's version within the read's
/// patience: a shard whose writer died stays incomplete until home fences its epoch (V9).
pub const SHARD_INCOMPLETE: &str = "rtdb.shard/incomplete";
/// The code of the refusal of a fresh read on a shard whose writer did not apply every frame its stream held at the
/// read within the read's patience.
pub const SHARD_FRESH_BEHIND: &str = "rtdb.shard/fresh-behind";

/// How long a fresh read waits for completeness by default: about one detection interval of a dead shard (§4).
pub const READ_PATIENCE: Duration = Duration::from_secs(10);

/// The first and the longest pause between two completeness queries.
const FIRST_PAUSE: Duration = Duration::from_millis(1);
const LONGEST_PAUSE: Duration = Duration::from_millis(50);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Progress {
    /// The highest version the writer's state has applied: its acknowledged head, a marker frame's included.
    applied: Version,
    /// The highest version of those that is not a marker's (SHARD-v1 §13 A7): the head a client sees, since a marker
    /// names no state of its own and a follower cannot prove another idle shard complete through it.
    real: Version,
    /// The number of grant requests issued so far; each request is numbered by the count before it.
    issued: u64,
    /// The requests issued and not yet settled: committed, released, refused or voided.
    unsettled: BTreeSet<u64>,
}

/// A shard writer's progress as its fresh reads see it (a Monitor Object): its acknowledged head, the state it applied
/// there, the grant requests it has in flight, and the epoch it writes under. The writer updates it; any number of
/// readers wait on it.
#[derive(Debug)]
pub struct ShardProgress {
    progress: watch::Sender<Progress>,
    /// The state the writer last applied, which the serving layer reads a fresh read from (SHARD-v1 §4).
    published: watch::Sender<Option<HeadState>>,
    /// The `(shard, epoch)` epoch the writer holds now: a self-recovery fence moves it, and every reader of the writer
    /// applies the one reader rule under it from then on (V9).
    epoch: AtomicU64,
}

impl ShardProgress {
    pub fn new(applied: Version, epoch: u64) -> Arc<Self> {
        Arc::new(Self {
            progress: watch::channel(Progress { applied, real: applied, ..Progress::default() }).0, published: watch::channel(None).0,
            epoch: AtomicU64::new(epoch),
        })
    }

    /// The epoch the writer holds now.
    pub fn epoch(&self) -> u64 { self.epoch.load(Ordering::Acquire) }

    /// Records that the writer holds `epoch` from now on: the epoch a fence of its own stream gave it.
    pub fn hold_epoch(&self, epoch: u64) { self.epoch.store(epoch, Ordering::Release); }

    /// The writer's acknowledged head.
    pub fn applied(&self) -> Version { self.progress.borrow().applied }

    /// The writer's acknowledged head and the last version of its stream at or below it that is not a marker's.
    pub fn applied_and_real(&self) -> (Version, Version) {
        let progress = self.progress.borrow();
        (progress.applied, progress.real)
    }

    /// The last version the writer applied that is not a marker's.
    pub fn real(&self) -> Version { self.progress.borrow().real }

    /// Publishes `head`, the state the writer applied through `applied`, of which `real` is the last version that is
    /// not a marker's, before the head moves: a read that sees the head at `applied` finds a state holding every frame
    /// at or below it.
    pub fn publish(&self, head: &HeadState, applied: Version, real: Version) {
        self.published.send_replace(Some(head.clone()));
        self.progress.send_if_modified(|progress| {
            let moved = applied > progress.applied || real > progress.real;
            progress.applied = progress.applied.max(applied);
            progress.real = progress.real.max(real).min(progress.applied);
            moved
        });
    }

    /// The state the writer last published, `None` before its first.
    pub fn head(&self) -> Option<HeadState> { self.published.borrow().clone() }

    /// Waits until the writer's acknowledged head moves above `seen`.
    pub async fn applied_after(&self, seen: Version) {
        let mut progress = self.progress.subscribe();
        // The sender lives as long as `self`, so the wait ends only once the predicate holds.
        drop(progress.wait_for(|progress| progress.applied > seen).await);
    }

    /// Waits until the writer's acknowledged head reaches `through`.
    pub async fn applied_through_at_least(&self, through: Version) {
        let mut progress = self.progress.subscribe();
        // The sender lives as long as `self`, so the wait ends only once the predicate holds.
        drop(progress.wait_for(|progress| progress.applied >= through).await);
    }

    /// Records that the writer's state applied through `applied`.
    pub fn applied_through(&self, applied: Version) {
        self.progress.send_if_modified(|progress| {
            let moved = applied > progress.applied;
            progress.applied = progress.applied.max(applied);
            progress.real = progress.real.max(progress.applied);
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
/// writer runs a batch. It reads the writer's epoch from the writer's progress at each read, so a reader taken before
/// the writer fenced its own stream reads under the fence's epoch, never under the fenced one (V9).
#[derive(Clone)]
pub struct ShardReader {
    shard: ShardId,
    home_epoch: WriterEpoch,
    port: Arc<dyn ShardPort>,
    progress: Arc<ShardProgress>,
    patience: Duration,
}

impl ShardReader {
    pub fn new(shard: ShardId, home_epoch: WriterEpoch, port: Arc<dyn ShardPort>, progress: Arc<ShardProgress>) -> Self {
        Self { shard, home_epoch, port, progress, patience: READ_PATIENCE }
    }

    /// This reader, waiting at most `patience` for completeness before refusing [`SHARD_INCOMPLETE`].
    pub fn with_patience(self, patience: Duration) -> Self { Self { patience, ..self } }

    pub fn shard(&self) -> ShardId { self.shard }

    /// The epoch the shard's writer holds now, which this reader's next round names.
    pub fn epoch(&self) -> u64 { self.progress.epoch() }

    /// The writer's acknowledged head: the last version of its stream its state applied, a marker frame's included.
    pub fn applied(&self) -> Version { self.progress.applied() }

    /// The last version of its stream the writer applied that is not a marker's (SHARD-v1 §13 A7).
    pub fn real(&self) -> Version { self.progress.real() }

    /// Whether `version` is a marker frame's: a version no client sees.
    pub fn is_marker(&self, version: Version) -> bool { self.port.is_marker(version) }

    /// Waits until the writer applies a version above `seen`: what wakes a change feed's long poll on this shard's
    /// progress (SHARD-v1 §4).
    pub async fn applied_after(&self, seen: Version) { self.progress.applied_after(seen).await }

    /// The state the shard's writer last published. Once [`ShardReader::fresh`] or [`ShardReader::await_complete`]
    /// answered a version, it holds every frame of the shard's stream at or below that version.
    pub fn head(&self) -> Option<HeadState> { self.progress.head() }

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
            // A frame home appended on the shard's behalf at or below `through`, a participant's copy of a cross-shard
            // decision (SHARD-v2 §4 X4, X5), is in its stream once it is complete, and its writer folds it as it next catches up.
            let stream = self.port.stream_round(self.shard, self.progress.epoch(), self.home_epoch).await?.head;
            if let Some(stream) = stream {
                self.progress.applied_through_at_least(stream.min(through)).await;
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
    /// voided (O-M1), until its writer applied every frame the round saw in its stream, and until no cross-shard
    /// transaction is open at or below the head it answers at (SHARD-v2 §4 X5: a read on a participant at or above `v`
    /// waits for the decision, and its copy lands in the stream, which its writer folds as it next catches up). The
    /// wait is the conservative form of X10: the read takes the decision from the participant's own stream. A shard not caught up within the reader's patience is refused
    /// [`SHARD_FRESH_BEHIND`]. It answers at the shard's head, or at `basis` once the shard is complete through it when
    /// the client's basis lies above the head.
    ///
    /// The version it answers at is never a marker's (SHARD-v1 §13 A7): a marker frame the shard's writer appended
    /// above its last real frame is the stream's head for completeness (V5), and names no state of its own, so the
    /// answer is the last real version at or below it. A client that asks a follower for that version finds every other
    /// shard complete through it from the log, which an idle shard's missing marker would never let it prove through a
    /// marker's version. A `basis` that is a marker's answers at the last real version below it.
    pub async fn fresh(&self, basis: Option<Version>) -> Result<Version> {
        let round = self.port.stream_round(self.shard, self.progress.epoch(), self.home_epoch).await?;
        // Counted after the round, so it covers every request sent before the read began and every frame the round saw.
        self.progress.settled(self.progress.issued()).await;
        let caught_up = async {
            let mut stream = round.head;
            let mut pause = FIRST_PAUSE;
            loop {
                if let Some(stream) = stream {
                    self.progress.applied_through_at_least(stream).await;
                }
                let (head, real) = self.progress.applied_and_real();
                if self.port.completeness(self.shard, head).await? {
                    return Ok::<Version, Anomaly>(real);
                }
                // A transaction is open at or below the head: its copy lands in the stream, above it.
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(LONGEST_PAUSE);
                stream = self.port.stream_round(self.shard, self.progress.epoch(), self.home_epoch).await?.head;
            }
        };
        let Ok(head) = tokio::time::timeout(self.patience, caught_up).await else {
            return Err(Anomaly::new(AnomalyCategory::Busy, SHARD_FRESH_BEHIND,
                "The shard's writer did not apply every frame its stream holds within the read's patience")
                .with_context("shard", self.shard.0.into()));
        };
        let head = head?;
        match basis {
            Some(basis) if basis > head => {
                self.await_complete(basis).await?;
                // The writer applied every frame of its stream at or below `basis`: a marker's is no state, so the
                // answer is its last real version, at or below the marker unless a later real frame landed since.
                Ok(if self.port.is_marker(basis) { head.max(self.progress.real()) } else { basis })
            }
            _ => Ok(head),
        }
    }
}

/// A fresh read across several shards (SHARD-v1 §4, E-FD1): the version `v_r` every touched shard answers at.
///
/// Each shard answers [`ShardReader::fresh`]; `v_r` is the highest of their heads, or the client's `basis` when it is
/// higher, and the read waits until every touched shard is complete through `v_r` (V5). It never answers above the
/// version every touched shard was checked complete through: a real frame a shard applies above it during the wait is
/// left out of the answer. A read of one shard is
/// [`ShardReader::fresh`] itself, so at N = 1 nothing more is asked.
pub async fn fresh_across(readers: &[ShardReader], basis: Option<Version>) -> Result<Version> {
    match readers {
        [] => Err(Anomaly::incorrect("rtdb.shard/read-empty", "A read touches at least one shard")),
        [reader] => reader.fresh(basis).await,
        readers => {
            let heads = futures::future::try_join_all(readers.iter().map(|reader| reader.fresh(None))).await?;
            // A basis that is a marker's names no state (SHARD-v1 §13 A7): the read waits for every shard to be complete
            // through it and answers at the last real version, never at the marker's.
            let marker = basis.filter(|basis| readers.iter().any(|reader| reader.is_marker(*basis)));
            let v_r = heads.into_iter().chain(basis.filter(|basis| Some(*basis) != marker)).max().unwrap_or(Version(0));
            let checked = marker.unwrap_or(v_r).max(v_r);
            futures::future::try_join_all(readers.iter().map(|reader| reader.await_complete(checked))).await?;
            // A shard may have applied a real frame above `checked` during the wait: no other shard was checked complete
            // through it, so only a real version at or below `checked` can be the answer (V5). Such a version is never a
            // marker's, and `v_r` is the floor.
            Ok(readers.iter().map(ShardReader::real).filter(|real| marker.is_some() && *real <= checked).fold(v_r, Version::max))
        }
    }
}

/// What the serving layer reads a database of shards through (SHARD-v1 §4), taken from its runtime between two of its
/// requests: each running shard's reader, the placement map home last applied, and the version each split receiver was
/// born at. It is a value: a split or merge afterwards leaves it as it was, and a read through a retired writer's
/// reader is refused `Stale` by the one reader rule.
#[derive(Clone)]
pub struct ShardReads {
    pub readers: BTreeMap<ShardId, ShardReader>,
    pub placement: ShardPlacement,
    /// The `Place` version of each receiver split off while this runtime ran; a shard missing here contributes to the
    /// change feed from version 0.
    pub born: BTreeMap<ShardId, Version>,
}

/// One shard's part of a fresh read: the state its writer published, which holds every frame of its stream at or
/// below the read's version, and may hold later ones.
#[derive(Clone, Debug)]
pub struct ShardHead {
    pub shard: ShardId,
    pub head: HeadState,
}

/// A fresh read of some shards at one version (SHARD-v1 §4).
#[derive(Clone, Debug)]
pub struct FreshRead {
    pub version: Version,
    pub heads: Vec<ShardHead>,
}

impl ShardReads {
    /// Every shard the placement map gives a range, and home: the shards a read no `PLACE BY` predicate bounds touches
    /// (SHARD-v1 §4). It comes from placement, never from the writers running here: a placed shard no writer runs for
    /// is still an owner of ranges the read touches, and [`ShardReads::fresh`] refuses it Busy
    /// ([`SHARD_INCOMPLETE`]) instead of answering short of it or moving a feed past versions it may still write.
    pub fn every_shard(&self) -> BTreeSet<ShardId> {
        std::iter::once(ShardId::HOME)
            .chain(self.placement.shards().filter(|shard| !self.placement.ranges_of(*shard).is_empty()))
            .collect()
    }

    /// The version `shard` was born at: it contributes to the change feed only above it.
    pub fn born(&self, shard: ShardId) -> Version { self.born.get(&shard).copied().unwrap_or(Version(0)) }

    /// The last version at or below `version` that is not an idle marker's (SHARD-v1 §13 A7): `version` itself unless a
    /// marker took it. No version a client sees is a marker's, so a basis that is one reads at this.
    pub fn real_below(&self, version: Version) -> Version {
        let Some(reader) = self.readers.values().next() else { return version };
        let mut real = version;
        while real.0 > 0 && reader.is_marker(real) {
            real = Version(real.0 - 1);
        }
        real
    }

    /// The version every one of `shards` has a frame of its stream at or above, an idle marker's included: the last
    /// version a follower can prove them all complete through from the log alone (V5). `Version(u64::MAX)` for no shard.
    pub fn provable_through(&self, shards: &BTreeSet<ShardId>) -> Version {
        // A shard no writer runs for here proves nothing: the follower's bound is 0, never the others' alone.
        if shards.iter().any(|shard| !self.readers.contains_key(shard)) {
            return Version(0);
        }
        shards.iter().filter_map(|shard| self.readers.get(shard)).map(ShardReader::applied).min().unwrap_or(Version(u64::MAX))
    }

    /// A fresh read of `shards` ([`fresh_across`]): the version every one answers at, and the state each published once
    /// it was complete through it. One shard is its own fresh read, which never waits on another. A shard no writer
    /// runs for here is refused [`SHARD_INCOMPLETE`] (Busy): its writer is being failed over or moved.
    pub async fn fresh(&self, shards: &BTreeSet<ShardId>, basis: Option<Version>) -> Result<FreshRead> {
        let readers = shards.iter().map(|shard| self.readers.get(shard).cloned().ok_or_else(|| not_running(*shard)))
            .collect::<Result<Vec<ShardReader>>>()?;
        let version = fresh_across(&readers, basis).await?;
        let heads = readers.iter().map(|reader| {
            let head = reader.head().ok_or_else(|| not_running(reader.shard()))?;
            Ok(ShardHead { shard: reader.shard(), head })
        }).collect::<Result<Vec<ShardHead>>>()?;
        Ok(FreshRead { version, heads })
    }
}

fn not_running(shard: ShardId) -> Anomaly {
    Anomaly::new(AnomalyCategory::Busy, SHARD_INCOMPLETE, "No writer of a shard the read touches serves here")
        .with_context("shard", shard.0.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_waiter_on_a_shard_s_progress_wakes_once_its_writer_applies_a_later_version() {
        let progress = ShardProgress::new(Version(3), 1);
        let waiter = tokio::spawn({
            let progress = Arc::clone(&progress);
            async move { progress.applied_after(Version(3)).await }
        });
        progress.applied_through(Version(3));
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished(), "the head it saw does not wake it");
        progress.applied_through(Version(5));
        tokio::time::timeout(Duration::from_secs(5), waiter).await.expect("a later version wakes it").unwrap();
        tokio::time::timeout(Duration::from_secs(5), progress.applied_after(Version(4))).await
            .expect("a head already above the one seen answers at once");
    }
}
