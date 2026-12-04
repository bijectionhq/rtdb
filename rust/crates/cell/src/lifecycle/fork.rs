use std::time::Duration;

use rtdb_store::directory::Db;
use rtdb_store::directory::registers::due::DueKind;
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use logkeeper_contract::WriteError;
use rtdb_log::write_error;
use crate::decide::{self, Outcome, Place, check_window, unended};
use crate::seam::{ChildWindow, ForkAt, ForkPoint};

use super::{CellLifecycle, unknown};

impl CellLifecycle {
    /// Fork `parent → child` at `as_of_micros`, or at the head: `fork` timer, then storage's edge and root (which wakes
    /// or flushes the parent when the cut is above its newest root, §9 Q15), then `Cold{ForkRoot}`, then the name,
    /// then the edge closes.
    /// The child is born keeping `window` resolved over the parent's.
    pub async fn fork(&self, parent: &str, child: &str, as_of_micros: Option<i64>, window: ChildWindow) -> Result<Outcome> {
        self.fork_as(parent, child, ForkAt::as_of(as_of_micros), window, None).await
    }

    async fn fork_root(&self, parent_db: Db, db: Db, from: ForkAt, window: ChildWindow) -> Result<ForkPoint> {
        let writer = self.writer(parent_db).ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/fork", "The parent's writer is not here"))?;
        writer.fork_root(db, from, window).await
    }

    /// [`CellLifecycle::fork`] to the child database `planned`, when the caller chose its id before acting, as
    /// [`CellLifecycle::create_as`]: a repeat finds the child its earlier attempt made and binds it, rather than fork
    /// again.
    pub async fn fork_as(&self, parent: &str, child: &str, from: ForkAt, window: ChildWindow, planned: Option<Db>) -> Result<Outcome> {
        rtdb_types::lineage::validate_deployment_name(child)?;
        // The depth limit is storage's: `fork_cold` refuses `rtdb/fork-depth` when the child would exceed it.
        let (parent_db, _) = match self.bound(parent).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok(outcome),
        };
        let db = planned.unwrap_or_else(|| Db(uuid::Uuid::new_v4()));
        if planned.is_some() && let Some(done) = self.planned_done(child, db).await? { return Ok(done); }
        // Step 1: an abandoned fork ends by this timer, and its edge closes by the second.
        let timer = self.timer(DueKind::Fork, db, self.options.timing.bind);
        self.arm(&timer, Some(child)).await?;
        let edge = self.timer(DueKind::ForkEdge, db, self.options.timing.bind);
        self.arm(&edge, Some(&parent_db.to_string())).await?;
        // A planned child whose head an earlier attempt created: only its name is left (steps 5 and 6). Its edge closes
        // by the `fork_edge` timer that attempt armed.
        if planned.is_some() && let Some(existing) = self.head(db).await? {
            let existing = unended(child, existing)?;
            self.bind(child, db).await?;
            if decide::ended_before_bind(self.head(db).await?.as_ref(), existing.version) {
                self.unbind(child, db).await?;
                return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/lifecycle-conflict", format!("{child}: the fork ended before its name bound; retry")));
            }
            self.clear(&timer).await;
            return Ok(Outcome::Created { db });
        }
        // Steps 2 to 4: the edge before the root, the root reaching the cut. The child's basis names the parent's parked
        // root, or the root an awake parent's head continues, whose writer keeps writing while it flushes the root the
        // child inherits.
        let point = {
            let turn = self.turn(parent_db);
            let _turn = turn.lock().await;
            let Some(current) = self.head(parent_db).await? else { return Err(unknown(parent)) };
            match decide::place(&current, self.options.me) {
                Place::Ended { .. } => return Ok(Outcome::Gone),
                Place::Writer(writer) => return Ok(Outcome::Redirect { writer }),
                Place::Here => {
                    if !self.held.lock().contains_key(&parent_db) { self.wake_locked(parent_db, false).await?; }
                    // The parent's writer rolls in place inside `fork_root` when it must, and stays this node's writer.
                    self.fork_root(parent_db, db, from, window).await?
                }
                Place::Parked { .. } => self.storage.cold_fork_root(parent_db, db, from, window).await?,
            }
        };
        // Step 5: the child's head. On any refusal from here the edge is closed; the timer ends a head left unbound.
        let settled = self.settle_child(child, db, point).await;
        match self.storage.close_fork_edge(parent_db, db).await {
            Ok(()) => self.clear(&edge).await,
            Err(error) => tracing::warn!(target: "rtdb_multi::cell", %db, code = %error.code, "A settled fork's edge stays open until its timer"),
        }
        settled?;
        self.clear(&timer).await;
        Ok(Outcome::Created { db })
    }

    /// Fork steps 5 and 6: the child's `Cold{ForkRoot}` head, adopted on the point's `RootBasis::Fork`, its name, and
    /// the adopt's head re-check.
    async fn settle_child(&self, child: &str, db: Db, point: ForkPoint) -> Result<()> {
        let created = match self.db_log(db).adopt_fork(point.fork_root, point.basis).await {
            Ok(created) => created,
            // The create-only adopt may have landed with its answer lost: the head it left, if any, is this one's.
            Err(error @ WriteError::Unknown(_)) => {
                self.head(db).await?.ok_or_else(|| write_error(error))?
            }
            Err(error) => return Err(write_error(error)),
        };
        self.bind(child, db).await?;
        if decide::ended_before_bind(self.head(db).await?.as_ref(), created.version) {
            self.unbind(child, db).await?;
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/lifecycle-conflict", format!("{child}: the fork ended before its name bound; retry")));
        }
        Ok(())
    }

    /// Fork with a history window: `window`, checked against the child's tier first, else the parent's window at the
    /// fork point; either way at most the child's tier's cap. The child is born keeping it ([`ChildWindow`]): a fork
    /// either exists with its window or does not exist.
    pub async fn fork_windowed(&self, parent: &str, child: &str, as_of_micros: Option<i64>, window: Option<Duration>) -> Result<Outcome> {
        self.fork_windowed_as(parent, child, ForkAt::as_of(as_of_micros), window, None).await
    }

    /// [`CellLifecycle::fork_windowed`] to the child database `planned` ([`CellLifecycle::fork_as`]).
    pub async fn fork_windowed_as(&self, parent: &str, child: &str, from: ForkAt, window: Option<Duration>, planned: Option<Db>) -> Result<Outcome> {
        let tier = self.tier(child).await?;
        if let Some(window) = window { check_window(tier, window)?; }
        self.fork_as(parent, child, from, ChildWindow { asked: window, cap: tier.max_history_window() }, planned).await
    }

    /// The exact seal of the batch holding `parent`'s cut at `position`, with its segment genesis: as the keepers hold it
    /// (`DatabaseLog::seal_holding`), or, for a parked parent whose segment is dropped, the seal its committed
    /// checkpoint carries when that batch holds the cut ([`CellLifecycle::parked_seal_at`]). `None` at position zero,
    /// which no batch holds, and at an older cut inside a dropped segment, which nothing anchors after the drop
    /// (SEALREC-v1).
    pub async fn cut_seal(&self, parent: &str, position: u64) -> Result<Option<rtdb_log::WriterSeal>> {
        if position == 0 { return Ok(None); }
        let Ok((db, _)) = self.bound(parent).await? else { return Ok(None) };
        let at = logkeeper_contract::Lsn(position);
        if let Some((genesis, seal)) = self.db_log(db).seal_holding(at).await.map_err(rtdb_log::log_error)? {
            return Ok(Some(rtdb_log::WriterSeal { genesis, seal: Some(seal) }));
        }
        let Some(head) = self.head(db).await? else { return Ok(None) };
        self.parked_seal_at(db, &head.value, at).await
    }

    /// The system time of `parent`'s cut at `position`, which a fork there read: its last batch at or below `position`,
    /// `None` at position zero. A batch at or below a fork's position stays, so a retry re-driven after the parent moved
    /// on reads the same time.
    pub async fn cut_time(&self, parent: &str, position: u64) -> Result<Option<i64>> {
        if position == 0 { return Ok(None); }
        let unreadable = || Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/cut-time", format!("{parent}'s cut at {position} is not readable here; retry"));
        let Ok((db, _)) = self.bound(parent).await? else { return Err(unreadable()) };
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let Some(current) = self.head(db).await? else { return Err(unknown(parent)) };
        match decide::place(&current, self.options.me) {
            Place::Here => {
                if !self.held.lock().contains_key(&db) { self.wake_locked(db, false).await?; }
                self.writer(db).ok_or_else(unreadable)?.cut_time(position).await
            }
            Place::Parked { .. } => self.storage.cold_cut_time(db, position).await,
            Place::Writer(_) | Place::Ended { .. } => Err(unreadable()),
        }
    }
}
