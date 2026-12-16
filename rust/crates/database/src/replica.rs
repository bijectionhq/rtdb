//! The `Replica` Active Object of a followed database, outside `rtdb-writer` (Pass E §3.4 Item 7, X6).
//!
//! A replica owns its database's passive [`rtdb_tx::follower::Follower`] on its own task and drives it itself: it waits
//! on the database's log for a record past the position it applied, folds the log through it, and publishes the
//! [`AppliedHead`] Monitor readers capture from, with the database's erase masks applied. No reader drives it, so a
//! followed head keeps pace with the log whether or not anyone reads it.
//!
//! A read addresses a follower by the least cut it must see ([`ReplicaHandle::admitted`]): the follower admits its
//! applied head once that head is at or above the cut, waiting a bounded time for it, and refuses `rtdb/basis-ahead`
//! (retryable) when it has not applied the cut by then; it never answers below the cut it was asked for. A database's
//! visibility history is part of the head the follower folds, so a follower serves every database a writer serves.
//!
//! A replica follows the one writer segment its read-only seat was opened on. Once a successor writer fences that
//! segment, or when it was opened on a parked database whose head names no segment, it follows no further and
//! publishes that it [ended](AppliedHead::ended): its holder opens the database afresh for the next read.
//!
//! On promotion, [`ReplicaHandle::promote`] ends the replica task and returns the `Follower` by value so the lifecycle
//! Active Object can pass it into `Writer::open`. Dropping every handle ends the task.

use std::sync::Arc;
use std::time::Duration;

use logkeeper_contract::Lsn;
use rtdb_effects::{Monotonic, Tick};
use rtdb_fold_persisted::head::HeadState;
use rtdb_log::segment_log::{AppliedWatch, SegmentLog};
use rtdb_tx::follower::Follower;
use rtdb_value::{
    coord::{Cut as Basis, WriterEpoch},
    error::{Anomaly, ConflictKind, Kind, Result},
};
use rtdb_writer::{
    FollowerSeed,
    runtime::{AuthenticatedOpening, FloorFrameRead, FollowedServices, ReadPipeline, VerifiedFloorFrames},
};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::task::AbortOnDropHandle;

const REPLICA_CAPACITY: usize = 32;
/// How long one wait on the log for a record past the applied position lasts before the replica waits again.
const LOG_POLL: Duration = Duration::from_secs(5);
/// How long the replica pauses after a transient catch-up failure before it reads the log again.
const RETRY_AFTER: Duration = Duration::from_millis(100);

/// Immutable snapshot published by the replica to its watchers.
#[derive(Clone)]
pub struct AppliedHead {
    pub position: Lsn,
    pub epoch: WriterEpoch,
    pub head: Option<HeadState>,
    pub fault: Option<Anomaly>,
    opening: Option<AuthenticatedOpening>,
    /// The replica follows no further: a successor writer fenced its segment, or its database was parked when it
    /// opened. Its head stays readable; a newer cut needs the database followed afresh.
    pub ended: bool,
}

impl AppliedHead {
    fn of(follower: &Follower, services: &FollowedServices, ended: bool) -> Self {
        let head = follower.committed()
            .map(|state| state.capture_basis(services.masked(state.transactions.head())))
            .transpose();
        let (head, mapping_fault) = match head {
            Ok(head) => (head, None),
            Err(fault) => (None, Some(fault)),
        };
        Self {
            position: follower.position(),
            epoch: follower.epoch(),
            head,
            fault: follower.regressed().cloned().or(mapping_fault),
            opening: AuthenticatedOpening::followed(follower),
            ended,
        }
    }

    /// The basis position of the applied head; zero before the follower loaded any root or record.
    pub fn cut_position(&self) -> u64 {
        self.head.as_ref().map_or(0, |head| head.applied_version().0)
    }

    /// Whether a read that must see `min_cut` may read this head: it has applied a cut at or above `min_cut`.
    pub fn admits(&self, min_cut: u64) -> bool {
        self.head.is_some() && self.cut_position() >= min_cut
    }
}

enum ReplicaCommand {
    Progress(oneshot::Sender<Result<(Basis, u64)>>),
    CutEvidence {
        position: u64,
        wait_acknowledged: bool,
        reply: oneshot::Sender<Result<Option<rtdb_log::sealed_frame::SealedFrame>>>,
    },
    Promote(oneshot::Sender<Follower>),
}

/// Active Object driving a single database's passive [`Follower`] over its log.
struct Replica {
    follower: Follower,
    services: Arc<FollowedServices>,
    monotonic: Arc<dyn Monotonic>,
    applied: watch::Sender<AppliedHead>,
    positions: watch::Sender<Lsn>,
    commands: mpsc::Receiver<ReplicaCommand>,
    ended: bool,
}

impl Replica {
    fn publish(&self) {
        let snapshot = AppliedHead::of(&self.follower, &self.services, self.ended);
        let applied = snapshot.position;
        self.positions.send_if_modified(|position| {
            let moved = *position != applied;
            *position = applied;
            moved
        });
        let _ = self.applied.send_replace(snapshot);
    }

    /// Follows the log until every handle is gone or the replica is promoted: each turn waits for a record past the
    /// applied position (or a command), folds the log to its head and publishes the result. A transient failure keeps
    /// the safe prefix and pauses before the next read; a regression latches and stops the following, never the
    /// commands.
    async fn run(mut self) {
        let mut retry_at: Option<Tick> = None;
        loop {
            let monotonic = Arc::clone(&self.monotonic);
            let following = self.follower.regressed().is_none() && !self.ended;
            let log = self.follower.db_log().clone();
            let applied = self.follower.position();
            let next_record = async move {
                if let Some(at) = retry_at {
                    monotonic.sleep_until(at).await;
                }
                let until = monotonic.now().saturating_add(LOG_POLL);
                log.wait_after(applied, until.into_tokio()).await
            };
            tokio::select! {
                biased;
                command = self.commands.recv() => match command {
                    None => return,
                    Some(ReplicaCommand::Promote(reply)) => {
                        let _ = reply.send(self.follower);
                        return;
                    }
                    Some(ReplicaCommand::Progress(reply)) => {
                        let result = self.progress().await;
                        self.publish();
                        let _ = reply.send(result);
                    }
                    Some(ReplicaCommand::CutEvidence { position, wait_acknowledged, reply }) => {
                        let result = self.services.archive.follower_cut_evidence(&self.follower, position, wait_acknowledged).await;
                        let _ = reply.send(result);
                    }
                },
                waited = next_record, if following => {
                    retry_at = None;
                    let caught_up = match waited {
                        Ok(()) => self.follower.catch_up_head().await.map(drop),
                        Err(error) => Err(error),
                    };
                    match caught_up {
                        Err(error) if error.is(&Kind::Conflict(ConflictKind::Fenced)) => self.ended = true,
                        Err(error) if self.follower.regressed().is_none() => {
                            tracing::debug!(code = %error.code.name, "The replica could not read its log; it reads again shortly");
                            retry_at = Some(self.monotonic.now().saturating_add(RETRY_AFTER));
                        }
                        _ => {}
                    }
                    self.publish();
                }
            }
        }
    }

    /// Catches up to the log head now and answers the writer head's basis and stream version. A fenced log still
    /// answers the prefix the follower holds: a successor's records are not this follower's to wait for.
    async fn progress(&mut self) -> Result<(Basis, u64)> {
        match self.follower.catch_up_head().await.map(drop) {
            Err(error) if error.is(&Kind::Conflict(ConflictKind::Fenced)) && self.follower.committed().is_some() => {}
            other => other?,
        }
        let committed = self.follower.committed().ok_or_else(replica_closed)?;
        let cut = committed.transactions.head().cut();
        let position = committed.stream.version(committed.head)?.0;
        Ok((cut.basis, position))
    }
}

/// Passive handle to a running replica Active Object; the replica ends when its last handle drops.
#[derive(Clone)]
pub struct ReplicaHandle {
    commands: mpsc::Sender<ReplicaCommand>,
    applied: watch::Receiver<AppliedHead>,
    positions: watch::Receiver<Lsn>,
    db_log: SegmentLog,
    services: Arc<FollowedServices>,
    monotonic: Arc<dyn Monotonic>,
    _task: Arc<AbortOnDropHandle<()>>,
}

impl ReplicaHandle {
    /// Spawns a replica Active Object owning the seed's follower, masking every head it publishes with the
    /// database's erase ledgers, and starts it following the log.
    pub fn spawn(seed: FollowerSeed, monotonic: Arc<dyn Monotonic>) -> Self {
        let FollowerSeed { follower, services } = seed;
        let ended = follower.db_log().seat().is_none();
        let initial = AppliedHead::of(&follower, &services, ended);
        let db_log = follower.db_log().clone();
        let (positions_tx, positions_rx) = watch::channel(initial.position);
        let (applied_tx, applied_rx) = watch::channel(initial);
        let (commands_tx, commands_rx) = mpsc::channel(REPLICA_CAPACITY);
        let replica = Replica {
            follower,
            services: Arc::clone(&services),
            monotonic: Arc::clone(&monotonic),
            applied: applied_tx,
            positions: positions_tx,
            commands: commands_rx,
            ended,
        };
        let task = tokio::spawn(replica.run());
        Self {
            commands: commands_tx,
            applied: applied_rx,
            positions: positions_rx,
            db_log,
            services,
            monotonic,
            _task: Arc::new(AbortOnDropHandle::new(task)),
        }
    }

    /// Lock-free snapshot of the replica's latest published [`AppliedHead`].
    pub fn applied(&self) -> AppliedHead {
        self.applied.borrow().clone()
    }


    pub(crate) fn runtime_opening(&self) -> Result<AuthenticatedOpening> {
        let applied = self.applied.borrow();
        if let Some(fault) = &applied.fault {
            return Err(fault.clone());
        }
        applied.opening.clone().ok_or_else(replica_unloaded)
    }

    /// The replica's applied head now, refused with its sticky fault once it latched one.
    pub fn head(&self) -> Result<HeadState> {
        let applied = self.applied();
        if let Some(fault) = applied.fault {
            return Err(fault);
        }
        applied.head.ok_or_else(replica_unloaded)
    }

    /// The applied head a read that must see `min_cut` reads: the replica's head once it has applied `min_cut`,
    /// waiting for it until `until`. Refused `rtdb/basis-ahead` when the replica has not applied `min_cut` by then, at
    /// once when it ended below `min_cut`, and with the replica's sticky fault once it latched one; never a head below
    /// `min_cut`.
    pub async fn admitted(&self, min_cut: u64, until: Tick) -> Result<HeadState> {
        let mut applied = self.applied.clone();
        let reached = async move {
            applied.wait_for(|state| state.fault.is_some() || state.ended || state.admits(min_cut)).await
                .map(|state| state.clone()).map_err(|_| replica_closed())
        };
        let state = tokio::select! {
            state = reached => state?,
            () = self.monotonic.sleep_until(until) => self.applied(),
        };
        if let Some(fault) = state.fault {
            return Err(fault);
        }
        if !state.admits(min_cut) {
            return Err(behind(min_cut, state.cut_position()));
        }
        state.head.ok_or_else(replica_unloaded)
    }

    /// Wakes a waiter when the replica applies a position it has not marked seen, or once the log holds a record past
    /// the applied position: the change feed's wait over a followed database.
    pub fn watch_applied(&self) -> AppliedWatch {
        let mut positions = self.positions.clone();
        let _ = positions.borrow_and_update();
        self.db_log.watch_applied(positions)
    }

    pub(crate) fn watch_head(&self) -> watch::Receiver<AppliedHead> {
        self.applied.clone()
    }

    /// Asks the replica to catch up to the log head now, and answers the writer head's basis and stream version.
    pub async fn progress(&self) -> Result<(Basis, u64)> {
        let (tx, rx) = oneshot::channel();
        self.commands.send(ReplicaCommand::Progress(tx)).await.map_err(|_| replica_closed())?;
        rx.await.map_err(|_| replica_closed())?
    }

    /// Reads the original Home frame for a cut already applied by this follower replica.
    pub async fn cut_evidence(&self, position: u64, wait_acknowledged: bool) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
        let (tx, rx) = oneshot::channel();
        self.commands.send(ReplicaCommand::CutEvidence { position, wait_acknowledged, reply: tx }).await.map_err(|_| replica_closed())?;
        rx.await.map_err(|_| replica_closed())?
    }

    /// Stops the replica task cleanly and moves its [`Follower`] out by value for promotion into a writer.
    pub async fn promote(self) -> Result<Follower> {
        let (tx, rx) = oneshot::channel();
        self.commands.send(ReplicaCommand::Promote(tx)).await.map_err(|_| replica_closed())?;
        rx.await.map_err(|_| replica_closed())
    }
}

pub(crate) fn replica_closed() -> Anomaly {
    Anomaly::from_code(crate::errors::REPLICA_CLOSED, "The replica task ended")
}

fn replica_unloaded() -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::FOLLOWER_UNAVAILABLE, "The follower has not loaded its database yet")
}

fn behind(min_cut: u64, applied: u64) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::BASIS_AHEAD, "The follower has not applied the cut the read must see")
        .with_context("min-cut", min_cut.into())
        .with_context("applied", applied.into())
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, future::ready};

    use futures::FutureExt;

    use super::*;
    use crate::read_progress::{READ_CUT_WAIT, ReadCutProgress};

    fn applied(position: u64, ended: bool) -> AppliedHead {
        AppliedHead {
            position: Lsn(position),
            epoch: WriterEpoch(1),
            head: None,
            fault: None,
            opening: None,
            ended,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_projected_statement_rechecks_its_cut_only_after_replica_progress() {
        let clock = rtdb_effects::system::monotonic();
        let (head, watch) = watch::channel(applied(0, false));
        let mut progress = ReadCutProgress::Replica(watch);
        let attempts = Cell::new(0);
        let projected = Cell::new(0);
        let mut admit = Box::pin(progress.admit(clock.as_ref(), READ_CUT_WAIT, || {
            attempts.set(attempts.get() + 1);
            let visible = projected.get();
            ready(if visible < 1 { Err(behind(1, visible)) } else { Ok(visible) })
        }));

        assert!(futures::poll!(&mut admit).is_pending());
        assert!(futures::poll!(&mut admit).is_pending());
        assert_eq!(attempts.get(), 1);

        head.send_replace(applied(1, false));
        assert!(futures::poll!(&mut admit).is_pending());
        assert_eq!(attempts.get(), 2);

        projected.set(1);
        head.send_replace(applied(2, false));
        assert_eq!(admit.await.unwrap(), 1);
        assert_eq!(attempts.get(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn a_projected_statement_keeps_its_original_deadline_across_progress() {
        let clock = rtdb_effects::system::monotonic();
        let started = tokio::time::Instant::now();
        let (head, watch) = watch::channel(applied(0, false));
        let mut progress = ReadCutProgress::Replica(watch);
        let attempts = Cell::new(0);
        let mut admit = Box::pin(progress.admit(clock.as_ref(), READ_CUT_WAIT, || {
            attempts.set(attempts.get() + 1);
            ready(Err::<(), _>(behind(1, 0)))
        }));
        assert!(futures::poll!(&mut admit).is_pending());

        let last_second = Duration::from_secs(1);
        tokio::time::advance(READ_CUT_WAIT - last_second).await;
        head.send_replace(applied(1, false));
        assert!(futures::poll!(&mut admit).is_pending());
        assert_eq!(attempts.get(), 2);

        let error = admit.await.unwrap_err();
        assert_eq!(error.code, behind(1, 0).code);
        assert_eq!(attempts.get(), 3);
        assert!(started.elapsed() < READ_CUT_WAIT + last_second);
    }

    #[tokio::test(start_paused = true)]
    async fn an_ended_replica_refuses_an_unapplied_statement_cut_without_waiting() {
        let clock = rtdb_effects::system::monotonic();
        let (head, watch) = watch::channel(applied(0, false));
        let mut progress = ReadCutProgress::Replica(watch);
        let mut admit = Box::pin(progress.admit(clock.as_ref(), READ_CUT_WAIT, || ready(Err::<(), _>(behind(1, 0)))));
        assert!(futures::poll!(&mut admit).is_pending());

        head.send_replace(applied(0, true));
        let error = (&mut admit).now_or_never().unwrap().unwrap_err();
        assert_eq!(error.code, behind(1, 0).code);
    }
}


pub(crate) struct FollowedRead {
    pub(crate) replica: ReplicaHandle,
}

impl FollowedRead {
    fn head(&self) -> Result<HeadState> {
        let applied = self.replica.applied();
        if let Some(fault) = applied.fault {
            return Err(fault);
        }
        let opening = applied.opening.ok_or_else(replica_unloaded)?;
        if opening.admits_placed_family() {
            return Err(Anomaly::from_code(Kind::Conflict(ConflictKind::GenerationEnded).code(),
                "The follower's catalog no longer admits the Home runtime"));
        }
        applied.head.ok_or_else(replica_unloaded)
    }
}

#[async_trait::async_trait]
impl FloorFrameRead for FollowedRead {
    async fn floor_frame(
        &self, log: &rtdb_log::DatabaseLog, head: &rtdb_log::scoped_head::HeadObservation,
        archive: Option<&rtdb_reclaim_ledger::seal_archive::Archive<'_>>, version: rtdb_value::coord::Version,
    ) -> Result<Option<rtdb_log::sealed_frame::SignedHomeBoundary>> {
        self.head()?;
        let frame = VerifiedFloorFrames.floor_frame(log, head, archive, version).await?;
        self.head()?;
        Ok(frame)
    }
}

#[async_trait::async_trait]
impl ReadPipeline for FollowedRead {
    async fn applied_head(&self) -> Result<HeadState> { self.head() }

}
