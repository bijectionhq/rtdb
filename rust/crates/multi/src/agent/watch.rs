//! Node-local timers. None decides authority: the head register does.
//!
//! * The writer tick (IDEAL L9): one task over a deadline queue ([`super::deadlines`]) holding each written database's
//!   next deadline, which visits only the databases due, most unflushed bytes first (§9 Q7). A visit parks a database
//!   nobody used for `park_after` and whose source committed nothing in it (`Hot{me} → Cold`; its `source` timer then
//!   polls upstream); self-seals one whose segment a member fenced, whose member was lost or whose segment nears its
//!   lifetime, onto fresh members (`CellLifecycle::reseal`); appends a `Beacon` that folds a keeper witness that waited β;
//!   runs a reclaim pass for a revoked custody group's key its writer failed to destroy; advances a Store closure scan
//!   its fold owes; and asks its job loop for a pass once its writer published a new root.
//!   A database is due within a step of an append, a use or a failed chore, β after its last append, at its park, and
//!   otherwise not at all: an idle database that parks on a timer is visited once, to park it.
//! * The certificate's renewal standing (SPEC P6): at `Expiring` every database moves to its `rank` successor and no
//!   wake is made until the standing returns to `Serving`; at `Expired` the node exits, since keepers refuse its key.

use std::sync::Arc;
use std::time::Duration;

use rtdb_db::AppliedWatch;
use rtdb_directory::Db;
use rtdb_identity::Standing;
use tokio_util::sync::{CancellationToken, DropGuard};

use super::Agent;
use super::deadlines::{Left, MIN_TICK, next_visit};
use rtdb_cell::peer::LineageDbId;

impl Agent {
    /// The writer tick, an Active Object: it chooses between cancellation, the earliest deadline and a database
    /// scheduled ahead of it ([`Agent::visit_soon`]), and visits the databases due.
    pub(crate) async fn run_writer_tick(self: Arc<Self>, cancellation: CancellationToken) {
        loop {
            let next = self.holdings.lock().next_due();
            let due_at = async move {
                match next {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                () = self.rescheduled.notified() => continue,
                () = due_at => {}
            }
            let due = self.holdings.lock().take_due(tokio::time::Instant::now());
            for db_id in self.storm_order(due) {
                if cancellation.is_cancelled() || self.exit.is_cancelled() { return; }
                self.visit(db_id).await;
            }
        }
    }

    /// `due`, most unflushed bytes first (§9 Q7).
    fn storm_order(&self, mut due: Vec<LineageDbId>) -> Vec<LineageDbId> {
        due.sort_by_cached_key(|db_id| {
            (std::cmp::Reverse(self.cell.writer(Db(db_id.0)).map_or(0, |writer| writer.unflushed_bytes())), *db_id)
        });
        due
    }

    /// The writer tick's step: how soon after an append, a use or a failed chore a database is visited.
    fn tick(&self) -> Duration { writer_tick(self.options.reseal_every, self.options.witness_beacon_every) }

    /// Brings `db_id`'s visit forward to within a tick: a splice or call on it ended, or it appended.
    pub(crate) fn visit_soon(&self, db_id: LineageDbId) {
        let at = tokio::time::Instant::now() + self.tick();
        if self.holdings.lock().schedule(db_id, at) {
            self.rescheduled.notify_one();
        }
    }

    fn appended(&self, db_id: LineageDbId) {
        if let Some(tenancy) = self.holdings.lock().get_mut(&db_id) {
            tenancy.appended = Some(tokio::time::Instant::now());
        }
        self.visit_soon(db_id);
    }

    /// Reports each record `db_id` applies to the writer tick, whoever wrote it: a client, its source or a job. A
    /// passive forwarder: it waits on the one watch, and the tenancy's guard stops it.
    pub(crate) fn watch_appends(&self, db_id: LineageDbId, mut applied: AppliedWatch) -> DropGuard {
        let stop = CancellationToken::new();
        let (agent, stopped) = (self.me.clone(), stop.clone());
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = stopped.cancelled() => return,
                    changed = applied.local_changed() => if changed.is_err() { return },
                }
                let Some(agent) = agent.upgrade() else { return };
                agent.appended(db_id);
            }
        });
        stop.drop_guard()
    }

    /// One visit to a database due: park it if idle, then its chores, then its next deadline. A database this node no
    /// longer holds is not scheduled again.
    ///
    /// An append whose outcome Logkeeper could not settle (`Unknown(Append)`, a post-send `Fenced` among them), or one
    /// refused `Expired` that the seat's own roll in place (`SeatWriter::append`) did not clear, leaves the writer's
    /// capability needing a reseal (`SeatWriter::needs_reseal`): the call's [`super::InUse`] reseals at once, and the
    /// reseal's recovered end decides what landed; a writer busy under its lock then, which reads as not needing a
    /// reseal, is caught by the visit its use scheduled. A segment that nears its lifetime, or loses a member, while its
    /// database is idle is caught by the next append, whose refusal rolls it, or by the park.
    async fn visit(&self, db_id: LineageDbId) {
        let db = Db(db_id.0);
        if let Some(after) = self.options.park_after && self.idle_for(db_id, after) {
            if let Err(error) = self.park(db_id).await {
                tracing::warn!(%db_id, code = %error.code, "Parking failed; the holding keeps serving");
            }
            if self.holdings.lock().get(&db_id).is_none() { return; }
        }
        let again = self.chores(db).await | self.plan_jobs(db_id);
        let now = tokio::time::Instant::now();
        let left = {
            let holdings = self.holdings.lock();
            let Some(tenancy) = holdings.get(&db_id) else { return };
            Left {
                again,
                appended: tenancy.appended,
                park: self.options.park_after.filter(|_| tenancy.in_use == 0).map(|after| {
                    let due = tenancy.last_used + after;
                    // Due, yet not parked: its source is still committing, or the park failed.
                    if due <= now { now + after / 4 } else { due }
                }),
            }
        };
        let at = next_visit(now, left, self.tick(), self.options.witness_beacon_every, self.options.quiet_visit_every);
        if self.holdings.lock().schedule(db_id, at) {
            self.rescheduled.notify_one();
        }
    }

    /// Asks `db_id`'s job loop for a pass once its writer published a root it has not asked at: planning reads the
    /// root's catalog, so only a flush cut, and the publications it carries, offers new work. Answers whether the
    /// database was busy under its lock, so a visit soon looks again.
    fn plan_jobs(&self, db_id: LineageDbId) -> bool {
        let Some((serving, planned)) = self.holdings.lock().get(&db_id).map(|tenancy| (Arc::clone(&tenancy.serving), tenancy.planned)) else {
            return false;
        };
        let Ok(database) = serving.database().try_lock() else { return true };
        let root = database.flush_read().job_root().map(|root| (root.through, root.digest));
        drop(database);
        if root != planned
            && let Some(tenancy) = self.holdings.lock().get_mut(&db_id)
        {
            tenancy.planned = root;
            tenancy.jobs.notify_one();
        }
        false
    }

    /// Whether `db_id` is unused for `after` and its source committed nothing in it.
    fn idle_for(&self, db_id: LineageDbId, after: Duration) -> bool {
        self.holdings.lock().get(&db_id).is_some_and(|tenancy| {
            tenancy.in_use == 0 && tenancy.last_used.elapsed() >= after && tenancy.serving.source_quiet_for(after)
        })
    }

    /// The writer's chores: its self-seal, its witness beacon, its reclaim pass and its Store closure scan. Answers
    /// whether it wants another visit within a tick: a chore failed, or more may be owed. A failure is logged and never
    /// stops the others: a `Fenced` beacon leaves `needs_reseal` set, and the next visit reseals.
    async fn chores(&self, db: Db) -> bool {
        let mut again = false;
        if self.cell.writer(db).is_some_and(|writer| writer.needs_reseal()) {
            self.reseal(db).await;
            again |= self.cell.writer(db).is_some_and(|writer| writer.needs_reseal());
        }
        let Some(writer) = self.cell.writer(db) else { return again };
        if writer.witness_beacon_due(self.options.witness_beacon_every)
            && let Err(error) = writer.witness_beacon().await
        {
            tracing::warn!(%db, code = %error.code, "A witness beacon failed; the next visit looks again");
            again = true;
        }
        if writer.reclaim_due()
            && let Err(error) = writer.reclaim().await
        {
            tracing::warn!(%db, code = %error.code, "A revoked custody group's key is still not destroyed; the next visit retries");
            again = true;
        }
        match writer.scan_store_closure().await {
            Ok(advanced) => again |= advanced,
            Err(error) => {
                tracing::warn!(%db, code = %error.code, "A Store closure scan could not advance; the next visit retries");
                again = true;
            }
        }
        again
    }

    /// Follows the identity's renewal standing. `wake_verdict`, `take_over` and `seal_handoff` refuse to seal while the standing may not hold.
    pub(crate) async fn run_standing(self: Arc<Self>, cancellation: CancellationToken) {
        let mut standing = self.standing.clone();
        loop {
            let current = *standing.borrow_and_update();
            match current {
                Standing::Serving { .. } | Standing::Overdue { .. } => {}
                Standing::Expiring { .. } => {
                    tracing::error!("The node certificate is due to expire unrenewed; handing off every holding");
                    self.move_all().await;
                }
                Standing::Expired => {
                    tracing::error!("The node certificate expired; the node exits");
                    self.exit.cancel();
                    return;
                }
            }
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = self.exit.cancelled() => return,
                changed = standing.changed() => if changed.is_err() { return },
            }
        }
    }
}

/// The writer tick's step: `reseal_every`, or β when shorter; never under [`MIN_TICK`].
fn writer_tick(reseal_every: Duration, beta: Duration) -> Duration { reseal_every.min(beta).max(MIN_TICK) }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_writer_tick_step_is_at_most_beta() {
        let second = Duration::from_secs(1);
        assert_eq!(writer_tick(second, second), second);
        assert_eq!(writer_tick(second, Duration::from_millis(250)), Duration::from_millis(250));
        assert_eq!(writer_tick(Duration::from_millis(200), second), Duration::from_millis(200));
        assert_eq!(writer_tick(second, Duration::ZERO), Duration::from_millis(100));
    }
}
