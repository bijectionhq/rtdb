use std::time::Duration;

use rtdb_store::register::{Db, Millis};
use crate::due_queue::{DueKind, DueMarker};
use rtdb_value::coord::TerminalCut;
use rtdb_store::directory::registers::terminal::{TerminalRecord};
use rtdb_value::error::{Anomaly, AnomalyCategory, CUT_RETIRED, CUT_UNSEALABLE, Result};
use rtdb_history::lineage::ForkFilter;

use logkeeper_contract::{Lsn, WriteError};
use rtdb_log::{log_error, restorable_floor::RestorableFloor, write_error};
use crate::decide::{self, Outcome, Place, check_window, unended};
use crate::seam::{ChildWindow, ForkAt, ForkPoint, ForkSelection};

use super::{CellLifecycle, unknown};

impl CellLifecycle {
    /// Fork `parent → child` at `as_of_micros`, or at the head: `fork` timer, then storage's edge and root (which wakes
    /// or flushes the parent when the cut is above its newest root, §9 Q15), then `Cold{ForkRoot}`, then the name,
    /// then the edge closes.
    /// The child is born keeping `window` resolved over the parent's.
    pub async fn fork(&self, parent: &str, child: &str, as_of_micros: Option<i64>, window: ChildWindow) -> Result<Outcome> {
        self.fork_as(parent, child, ForkAt::as_of(as_of_micros), window, None).await
    }

    async fn fork_root(
        &self, parent_db: Db, db: Db, from: ForkAt, window: ChildWindow, selection: Option<ForkSelection>,
        staging: Option<rtdb_store::fork_upload::staging::WritingForkStaging>,
    ) -> Result<ForkPoint> {
        let writer = self.writer(parent_db).ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/fork", "The parent's writer is not here"))?;
        writer.forks.fork_root(db, from, window, selection, staging).await
    }

    /// [`CellLifecycle::fork`] to the child database `planned`, when the caller chose its id before acting, as
    /// [`CellLifecycle::create_as`]: a repeat finds the child its earlier attempt made and binds it, rather than fork
    /// again.
    pub async fn fork_as(&self, parent: &str, child: &str, from: ForkAt, window: ChildWindow, planned: Option<Db>) -> Result<Outcome> {
        self.fork_routed_as(parent, child, from, window, planned, false).await
    }

    pub(crate) async fn fork_routed_as(
        &self, parent: &str, child: &str, from: ForkAt, window: ChildWindow, planned: Option<Db>,
        claim_route: bool,
    ) -> Result<Outcome> {
        crate::DatabaseName::parse(child)?;
        // The depth limit is storage's: `fork_cold` refuses `rtdb/fork-depth` when the child would exceed it.
        let (parent_db, _) = match self.bound(parent).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok(outcome),
        };
        self.registers.control_records().require_rebuildable(self.cell(), parent_db).await?;
        let db = planned.unwrap_or_else(|| Db(uuid::Uuid::new_v4()));
        if planned.is_some() && let Some(done) = self.planned_done(child, db).await? {
            self.bind(child, db, claim_route).await?;
            return Ok(done);
        }
        // Step 1: an abandoned fork ends by this timer, and its edge closes by the second.
        let timer = self.timer(DueKind::Fork, db, self.options.timing.bind);
        self.arm(&timer, Some(child)).await?;
        let edge = self.timer(DueKind::ForkEdge, db, self.options.timing.bind);
        self.arm(&edge, Some(&parent_db.to_string())).await?;
        // A planned child whose head an earlier attempt created: only its name is left (steps 5 and 6). Its edge closes
        // by the `fork_edge` timer that attempt armed.
        if planned.is_some() && let Some(existing) = self.head(db).await? {
            let existing = unended(child, existing)?;
            self.bind(child, db, claim_route).await?;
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
                    self.fork_root(parent_db, db, from, window, None, None).await?
                }
                Place::Parked { .. } => self.storage.forks.cold_fork_root(parent_db, db, from, window, None, None).await?,
            }
        };
        // Step 5: the child's head. On any refusal from here the edge is closed; the timer ends a head left unbound.
        let settled = self.settle_child(child, db, point, claim_route).await;
        match self.storage.forks.close_fork_edge(parent_db, db).await {
            Ok(()) => self.clear(&edge).await,
            Err(error) => tracing::warn!(target: "rtdb_multi::cell", %db, code = %error.code, "A settled fork's edge stays open until its timer"),
        }
        settled?;
        self.clear(&timer).await;
        Ok(Outcome::Created { db })
    }

    pub async fn prepare_fork(
        &self, parent: Db, child: Db, cut: TerminalCut, evidence: &[u8], window: ChildWindow, expires_at: Millis,
        filter: Option<ForkFilter>,
    ) -> Result<Outcome> {
        if parent == child {
            return Err(Anomaly::incorrect("rtdb.multi/fork", "A fork requires a distinct child database"));
        }
        self.registers.control_records().require_rebuildable(self.cell(), parent).await?;
        let selection = filter.map(|filter| {
            super::admit_fork_filter(&filter)?;
            let time_micros = cut.time_micros.ok_or_else(|| Anomaly::incorrect("rtdb.multi/fork-evidence", "A filtered fork requires an exact cut time"))?;
            Ok::<_, Anomaly>(ForkSelection { filter, position: cut.position, time_micros })
        }).transpose()?;
        let _child_turn = self.hold_turn(child).await;
        if self.registers.control_records().fork_disposition(&self.options.pool, child).await?.is_some_and(|state| {
            matches!(state.value, crate::records::ForkDisposition::Discarding { .. }
                | crate::records::ForkDisposition::Discarded { .. })
        }) {
            return Err(Anomaly::gone("Discard owns the reserved fork"));
        }
        let db_name = child.to_string();
        if let Some(existing) = self.head(child).await? {
            let existing = unended(&db_name, existing)?;
            let log = self.db_log(child);
            let published = match log.scoped_heads.as_ref() {
                Some(registers) => registers.fork_birth(&log.db).await.map_err(rtdb_log::log_anomaly)?,
                None => None,
            };
            let same_birth = if let Some(published) = published {
                let same_cut = published.branch().is_some_and(|point| {
                    point.cut.basis.database.0 == parent.0.into_bytes()
                        && point.cut.basis.version.0 == cut.position && point.time_micros() == cut.time_micros
                        && point.filter.is_some() == selection.is_some()
                });
                if same_cut && let Some(selection) = &selection {
                    self.storage.forks.prepared_filtered_fork(parent, child, selection).await?.is_some()
                } else {
                    same_cut
                }
            } else if let Some(selection) = &selection {
                self.storage.forks.prepared_filtered_fork(parent, child, selection).await?.is_some()
            } else if let Some(cold) = rtdb_fold_persisted::placed_roots::ColdImage::of_cold_head(&existing.value)
                && let rtdb_fold_persisted::placed_roots::ColdRoot::Fork(fork) = cold.decode()?
                && let rtdb_fold_persisted::placed_roots::ForkCut::Exact { position, time, .. } = fork.cut
            {
                fork.parent == parent.0 && position == cut.position && Some(time.0) == cut.time_micros
                    && fork.filtered.is_none()
            } else {
                matches!(self.storage.forks.child_birth(parent, child).await?,
                    rtdb_unit_store::crypt::lineage::ChildBirth::Forked { at, as_of } if at == cut.position
                        && as_of.is_none_or(|time| Some(time) == cut.time_micros))
            };
            return if same_birth { Ok(Outcome::Created { db: child }) } else {
                Err(Anomaly::new(AnomalyCategory::Forbidden, decide::CLAIMED_ID_TAKEN, "The child id already belongs to another birth"))
            };
        }

        if let Some(selection) = &selection
            && let Some(point) = self.storage.forks.prepared_filtered_fork(parent, child, selection).await?
        {
            let adopted = self.adopt_child(child, point).await?;
            unended(&db_name, adopted)?;
            if let Err(error) = self.storage.forks.close_fork_edge(parent, child).await {
                tracing::warn!(target: "rtdb_multi::cell", %child, code = %error.code, "A settled fork's edge stays open until its timer");
            }
            return Ok(Outcome::Created { db: child });
        }

        let _parent_turn = self.hold_turn(parent).await;
        let parent_name = parent.to_string();
        let parent_log = self.db_log(parent);
        let observed = match parent_log.observe_head().await {
            Ok(observed) => observed,
            Err(logkeeper_contract::Refusal::NotFound) => return Err(unknown(&parent_name)),
            Err(error) => return Err(log_error(error)),
        };
        let current = observed.head.clone();
        let place = decide::place(&current, self.options.me);
        match &place {
            Place::Ended { .. } => {
                if !self.retained_terminal_cut(parent, &current, cut).await? {
                    return Ok(Outcome::Gone);
                }
            }
            Place::Writer(writer) => return Ok(Outcome::Redirect { writer: *writer }),
            Place::Here | Place::Parked { .. } => {}
        }
        if let Some(mark) = observed.undone_restore(&parent_log.db, cut.position).map_err(log_error)? {
            let cap_time = (mark.position > 0 && mark.cap != rtdb_value::timestamp::Timestamp::MIN).then_some(mark.cap.0);
            return Err(Anomaly::cut_undone(*parent.0.as_bytes(), mark.at, mark.position, cap_time));
        }
        let unavailable = || Anomaly::incorrect("rtdb.multi/fork-evidence", "The evidence does not anchor the parent's exact cut");
        let asked = rtdb_log::writer_seal::WriterSeal::decode(evidence).ok_or_else(unavailable)?;
        let at = self.parent_cut_lsn(parent, &current.value, cut.position).await?;
        let exact = if matches!(place, Place::Ended { .. }) {
            match self.kept_fork_seal(parent, at).await? {
                Some(exact) => exact,
                None if at == current.value.recorded() => self.parked_seal_at(parent, &current.value, at)
                    .await?.ok_or_else(unavailable)?,
                None => return Err(unavailable()),
            }
        } else {
            match self.cut_seal_for(parent, at).await? {
                Some(exact) => exact,
                None => self.kept_fork_seal(parent, at).await?.ok_or_else(unavailable)?,
            }
        };
        let header = exact.genesis.header();
        if exact.genesis != asked.genesis
            || !matches!((exact.seal, asked.seal), (Some(exact), Some(asked))
                if exact.holds(at)
                    && asked.verifies_batch(&header)
                    && exact.reseals(&asked))
        {
            return Err(unavailable());
        }
        let time = match place {
            Place::Here => {
                if self.writer(parent).is_none() { self.wake_locked(parent, false).await?; }
                self.writer(parent).ok_or_else(|| unknown(&parent_name))?.restore.cut_time(cut.position).await?
            }
            _ => self.storage.parked.cold_cut_time(parent, cut.position).await?,
        };
        if time != cut.time_micros {
            return Err(unavailable());
        }
        let timer = DueMarker::of_db(self.options.pool.clone(), expires_at, DueKind::Fork, child);
        self.arm(&timer, None).await?;
        let edge = self.timer(DueKind::ForkEdge, child, self.options.timing.bind);
        self.arm(&edge, Some(&parent_name)).await?;
        let from = cut.time_micros.map_or(ForkAt::Position(cut.position), |time_micros| {
            ForkAt::Exact { position: cut.position, time_micros }
        });
        let point = self.write_fork_staging(child, |staging| async move {
            match place {
                Place::Here => self.fork_root(parent, child, from, window, selection, Some(staging)).await,
                _ => self.storage.forks.cold_fork_root(parent, child, from, window, selection, Some(staging)).await,
            }
        }).await?;
        let adopted = self.adopt_child(child, point).await;
        if self.storage.forks.close_fork_edge(parent, child).await.is_ok() {
            self.clear(&edge).await;
        }
        unended(&db_name, adopted?)?;
        Ok(Outcome::Created { db: child })
    }

    async fn retained_terminal_cut(
        &self, parent: Db, head: &logkeeper_contract::Versioned<logkeeper_contract::Head>, cut: TerminalCut,
    ) -> Result<bool> {
        let logkeeper_contract::Head::End { end, .. } = &head.value else { return Ok(false); };
        let terminals = self.registers.shared().terminals();
        let Some(record) = terminals.terminal(&self.options.cell, parent).await?.map(|record| record.value) else {
            return Ok(false);
        };
        if record.pool != self.options.pool {
            return Ok(false);
        }
        if matches!(&record.record, TerminalRecord::Deciding(decision)
            if decision.retain_for > 0 && decision.matches_head(&head.value))
        {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/terminal-undecided",
                "The parent's terminal retention is still settling; retry the fork"));
        }
        let Some(until) = record.retain_until.filter(|_| record.record.replay().is_some_and(|decision| decision.matches_head(&head.value))) else {
            return Ok(false);
        };
        let (lower, upper) = self.fork_time().await?;
        if lower >= until.0 {
            return Ok(false);
        }
        if upper >= until.0 {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/terminal-retention",
                "Keeper time overlaps the parent's terminal retention deadline; retry the fork"));
        }
        let at = self.parent_cut_lsn(parent, &head.value, cut.position).await?;
        let floor = RestorableFloor::from_head(head).map_err(log_error)?;
        if at.0 < floor.position {
            return Err(Anomaly::new(AnomalyCategory::NotFound, CUT_RETIRED, "The fork cut is below the sealed parent's restorable floor"));
        }
        if at > *end {
            return Err(Anomaly::new(AnomalyCategory::NotFound, CUT_UNSEALABLE, "The fork cut is past the parent's terminal end"));
        }
        Ok(true)
    }

    pub(crate) async fn read_fork_birth(&self, child: Db) -> Result<Option<Vec<u8>>> {
        let log = self.db_log(child);
        let Some(head) = self.head(child).await? else { return Ok(None); };
        log.fork_birth_evidence(&head.value).await?.map(|birth| birth.encode()).transpose()
    }

    pub(crate) async fn confirm_fork_birth(&self, child: Db) -> Result<Option<Vec<u8>>> {
        if self.db_log(child).scoped_heads.is_some()
            && let Some(birth) = self.read_fork_birth(child).await?
        {
            return Ok(Some(birth));
        }
        self.wake(child, false).await?;
        self.read_fork_birth(child).await
    }

    pub(crate) async fn attach_fork(&self, name: &str, db: Db) -> Result<Outcome> {
        let _turn = self.hold_turn(db).await;
        let current = self.head(db).await?.ok_or_else(|| unknown(name))?;
        let current = unended(name, current)?;
        self.bind(name, db, true).await?;
        if decide::ended_before_bind(self.head(db).await?.as_ref(), current.version) {
            self.unbind(name, db).await?;
            return Ok(Outcome::Gone);
        }
        Ok(Outcome::Created { db })
    }

    /// Fork steps 5 and 6: the child's `Cold{ForkRoot}` head, adopted on the point's `RootBasis::Fork`, its name, and
    /// the adopt's head re-check.
    async fn settle_child(&self, child: &str, db: Db, point: ForkPoint, claim_route: bool) -> Result<()> {
        let created = self.adopt_child(db, point).await?;
        self.bind(child, db, claim_route).await?;
        if decide::ended_before_bind(self.head(db).await?.as_ref(), created.version) {
            self.unbind(child, db).await?;
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/lifecycle-conflict", format!("{child}: the fork ended before its name bound; retry")));
        }
        Ok(())
    }

    async fn adopt_child(&self, db: Db, point: ForkPoint) -> Result<logkeeper_contract::Versioned<logkeeper_contract::Head>> {
        Ok(match self.db_log(db).adopt_fork(point.fork_root.clone(), point.basis.clone()).await {
            Ok(created) => created,
            // The create-only adopt may have landed with its answer lost: the head it left, if any, is this one's.
            Err(error @ WriteError::Unknown(_)) => {
                self.head(db).await?.ok_or_else(|| write_error(error))?
            }
            Err(error @ WriteError::Definite(logkeeper_contract::Refusal::Exists)) => {
                self.head(db).await?.filter(|head| matches!(&head.value, logkeeper_contract::Head::Cold(logkeeper_contract::ColdImage { root, basis, .. })
                    if *root == point.fork_root && *basis == point.basis)).ok_or_else(|| write_error(error))?
            }
            Err(error) => return Err(write_error(error)),
        })
    }

    /// Fork with a history window: `window`, checked against the child's tier first, else the parent's window at the
    /// fork point; either way at most the child's tier's cap. The child is born keeping it ([`ChildWindow`]): a fork
    /// either exists with its window or does not exist.
    pub async fn fork_windowed(&self, parent: &str, child: &str, as_of_micros: Option<i64>, window: Option<Duration>) -> Result<Outcome> {
        self.fork_windowed_as(parent, child, ForkAt::as_of(as_of_micros), window, None).await
    }

    /// [`CellLifecycle::fork_windowed`] to the child database `planned` ([`CellLifecycle::fork_as`]).
    pub async fn fork_windowed_as(&self, parent: &str, child: &str, from: ForkAt, window: Option<Duration>, planned: Option<Db>) -> Result<Outcome> {
        let policy = self.history_policy();
        if let Some(window) = window { check_window(policy, window)?; }
        self.fork_as(parent, child, from, ChildWindow { asked: window, cap: policy.max_window }, planned).await
    }

    /// The exact seal of the batch holding `parent`'s cut at `position`, with its segment genesis: as the keepers hold it
    /// (`DatabaseLog::seal_holding`), or, for a parked parent whose segment is dropped, the seal its committed
    /// checkpoint carries when that batch holds the cut ([`CellLifecycle::parked_seal_at`]). `None` at position zero,
    /// which no batch holds, and at an older cut inside a dropped segment, which nothing anchors after the drop
    /// (SEALREC-v1).
    pub async fn cut_seal(&self, parent: &str, position: u64) -> Result<Option<rtdb_log::writer_seal::WriterSeal>> {
        if position == 0 { return Ok(None); }
        let Ok((db, _)) = self.bound(parent).await? else { return Ok(None) };
        let Some(head) = self.head(db).await? else { return Ok(None) };
        let at = self.parent_cut_lsn(db, &head.value, position).await?;
        self.cut_seal_for(db, at).await
    }

    /// The exact seal of the batch holding `db`'s record `at`.
    async fn cut_seal_for(&self, db: Db, at: Lsn) -> Result<Option<rtdb_log::writer_seal::WriterSeal>> {
        if let Some((genesis, seal)) = self.db_log(db).seal_holding(at).await.map_err(rtdb_log::log_error)? {
            return Ok(Some(rtdb_log::writer_seal::WriterSeal { genesis, seal: Some(seal) }));
        }
        let Some(head) = self.head(db).await? else { return Ok(None) };
        if let Some(seal) = self.parked_seal_at(db, &head.value, at).await? {
            return Ok(Some(seal));
        }
        self.kept_fork_seal(db, at).await
    }

    /// The seal an archived segment pack keeps for the batch holding `db`'s record `at`.
    pub(crate) async fn kept_fork_seal(&self, db: Db, at: Lsn) -> Result<Option<rtdb_log::writer_seal::WriterSeal>> {
        match &self.storage.fork_seals {
            Some(seals) => seals.kept_fork_seal(db, at).await,
            None => Ok(None),
        }
    }

    /// The system time of `parent`'s cut at `position`, including the restore cap at a marker.
    /// Position zero has no time.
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
                self.writer(db).ok_or_else(unreadable)?.restore.cut_time(position).await
            }
            Place::Parked { .. } => self.storage.parked.cold_cut_time(db, position).await,
            Place::Writer(_) | Place::Ended { .. } => Err(unreadable()),
        }
    }
}

#[cfg(test)]
mod admission_tests {
    use rtdb_history::lineage::{ForkFilter, ForkFilterEntry};

    #[test]
    fn cell_admits_at_most_sixty_four_canonical_entries() {
        let entries: Vec<_> = (0..=64u8)
            .map(|i| ForkFilterEntry::new(
                rtdb_value::id::TableRef::new("app", "rows"), rtdb_format::place::Selector::Family(vec![b'f', i + 1]), None,
            ).unwrap())
            .collect();
        let admitted = ForkFilter::new(entries[..64].to_vec()).unwrap();
        assert!(super::super::admit_fork_filter(&admitted).is_ok());
        let oversized = ForkFilter::new(entries).unwrap();
        assert_eq!(super::super::admit_fork_filter(&oversized).unwrap_err().code, "rtdb/fork-range");
        assert_eq!(ForkFilter::from_split_bytes(&oversized.split_bytes().unwrap()).unwrap(), oversized);
    }
}
