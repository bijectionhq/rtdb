use std::time::Duration;

use logkeeper_contract::{Head, HeadVersion, Refusal, SegmentRef};
use rtdb_store::directory::{Db};
use rtdb_identity::Clock as _;
use crate::registers::due::DueKind;
use rtdb_store::directory::registers::dropped::{DropOrigin, DropRecord};
use rtdb_log::{log_error, write_error};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};

use crate::decide::{self, Outcome, Place};
use crate::timers::{awake_marker, disposal_marker, drop_expiry_marker, fresh_nonce};

use super::{CellLifecycle, ended};

impl CellLifecycle {
    /// Drop: `dispose` timer, then `seal(End)`, then the name `Dropped`. Disposal follows from the timer.
    pub async fn drop_name(&self, name: &str) -> Result<Outcome> {
        self.drop_binding(name, None, false, &DropOrigin::default()).await
    }

    /// The control plane's explicit drop of a quarantined database, which can retain log segments.
    pub async fn drop_quarantined(&self, name: &str, db: Db) -> Result<Outcome> {
        self.drop_binding(name, Some(db), true, &DropOrigin::default()).await
    }

    /// Drops the exact database admitted by the control process.
    pub(crate) async fn drop_bound(&self, name: &str, db: Db, origin: &DropOrigin) -> Result<Outcome> {
        self.drop_binding(name, Some(db), false, origin).await
    }

    async fn drop_binding(&self, name: &str, expected: Option<Db>, drop_quarantine: bool, origin: &DropOrigin) -> Result<Outcome> {
        let (db, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok(outcome),
        };
        if expected.is_some_and(|expected| expected != db) {
            return Ok(Outcome::Gone);
        }
        match self.end_database(db, drop_quarantine, origin).await? {
            Outcome::Done => {}
            other => return Ok(other),
        }
        // Step 3: a request that finds `End` before this answers `Gone`.
        self.unbind(name, db).await?;
        Ok(Outcome::Done)
    }

    /// Drop steps 1 and 2 for `db`, whatever names it: the `dispose` timer, then `seal(End)`, then the `dispose` timer
    /// again under a new key, and the first one goes.
    ///
    /// The first marker covers a crash right after the seal (timer before decision), but it can fire before the seal, or
    /// after a drop that never seals (a redirect to the writer, a refusal, a client that gave up). A timer never seals,
    /// so the runner clears a `dispose` marker whose head is not yet `End` without acting. The marker armed after the
    /// seal is what drives disposal: a drop is acknowledged only after it is durable, and a drop that crashed between
    /// its seal and that arm is not acknowledged, and its retry arms again (the name still binds the database).
    pub async fn end(&self, db: Db) -> Result<Outcome> {
        self.end_database(db, false, &DropOrigin::default()).await
    }

    pub(super) async fn end_database(&self, db: Db, drop_quarantine: bool, origin: &DropOrigin) -> Result<Outcome> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let log = self.db_log(db);
        let (current, epoch) = match log.head_with_epoch().await {
            Ok(head) => head,
            Err(Refusal::NotFound) => return Ok(Outcome::Done),
            Err(error) => return Err(log_error(error)),
        };
        super::checked(&log, &current.value)?;
        if let Some(writer_epoch) = origin.scope_epoch {
            let admission = self.admission(db).await?;
            if let Err(error) = admission.require_drop_scope(&log.db, epoch, writer_epoch) {
                // A retry can find the Cold head its own drop parked before sealing End.
                if error.code == rtdb_value::error::GONE
                    || !matches!(&current.value, Head::Cold(..) | Head::End { .. })
                    || !self.registers.shared().drops().dropped(&self.options.pool, db).await?.is_some_and(|record| record.origin == *origin)
                {
                    return Err(error);
                }
            }
        }
        // Step 1: before the decision.
        let before = self.timer(DueKind::Dispose, db, Duration::ZERO);
        self.arm(&before, None).await?;
        // Step 2: End first.
        let quarantined = self.registers.shared().quarantines().quarantine(&self.options.cell, db).await?
            .is_some_and(|record| record.active());
        if quarantined && !drop_quarantine {
            return Err(rtdb_store::directory::registers::quarantine::quarantined(db));
        }
        if quarantined
            && let Some(segment) = current.value.segment()
        {
            self.end_quarantined(db, current.version, &segment, origin).await?;
        } else {
            match self.end_via_park(db, current, origin).await? {
                Outcome::Done => {}
                other => return Ok(other),
            }
        }
        // After the decision: the database's disposal marker, of its own key, which a runner that read the head before
        // the seal cannot clear. Then the first goes, so one marker drives disposal.
        self.arm(&disposal_marker(&self.options.pool, db), None).await?;
        self.clear(&before).await;
        Ok(Outcome::Done)
    }

    async fn end_quarantined(&self, db: Db, version: HeadVersion, segment: &SegmentRef, origin: &DropOrigin) -> Result<()> {
        // The fence's end is terminal authority only. Waking or parking here would fold the quarantined suffix.
        let fence = self.own.maintenance.fence(segment).await.map_err(write_error)?;
        let (end, _, true) = fence.check(segment, self.own.verifier.as_ref()).map_err(log_error)? else {
            return Err(log_error(logkeeper_contract::Refusal::InvalidFence));
        };
        self.record_drop_with_origin(db, origin, None).await?;
        ended(self.seal(db, version, decide::end(end)).await?)?;
        self.drop_writer(db).await;
        Ok(())
    }

    async fn end_via_park(&self, db: Db, current: logkeeper_contract::Versioned<Head>, origin: &DropOrigin) -> Result<Outcome> {
        match decide::place(&current, self.options.me) {
            // A `seal_terminal` decision's `End` is disposed of only after its drop: its terminal register moves
            // `Sealed → Dropped` here, which `LogEnded::read` then admits. A drop's own `End` needs nothing more.
            Place::Ended { moved: None } if matches!(&current.value, Head::End { cause: logkeeper_contract::EndCause::Terminal { memo, .. }, .. } if !memo.is_empty())
                || matches!(&current.value, Head::End { cause: logkeeper_contract::EndCause::Split { .. }, .. }) =>
            {
                let terminals = self.registers.shared().terminals();
                if terminals.terminal_dropped(&self.options.cell, db).await?.is_none() {
                    let kept = terminals.terminal(&self.options.cell, db).await?
                        .filter(|kept| kept.value.record.replay().is_some_and(|decision| decision.matches_head(&current.value)))
                        .ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb/terminal-undecided",
                            "The terminal decision is still settling; retry the drop"))?;
                    self.record_drop_with_origin(db, origin, kept.value.retain_until).await?;
                    terminals.drop_terminal(&self.options.cell, db).await?
                        .ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb/terminal-undecided", "The terminal decision is still settling; retry the drop"))?;
                }
            }
            Place::Ended { .. } => {}
            Place::Writer(writer) => return Ok(Outcome::Redirect { writer }),
            Place::Here => {
                if !self.held.lock().contains_key(&db) {
                    self.wake_locked(db, false).await?;
                }
                // Every `End`'s basis is a checkpoint (IDEAL §0.2), so a `Hot` head ends from a root exact at its
                // recovered end: park first (storage's `park_cold` and `seal_parked`), then end the parked head
                // terminally at that root's `through`, as a pool move does.
                self.record_drop_with_origin(db, origin, None).await?;
                let parked = self.park_locked(db).await?;
                let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, .. }, .. }) = parked.value else {
                    return Err(Anomaly::fault("rtdb.multi/drop", "A park installed a head that is not Cold"));
                };
                ended(self.seal(db, parked.version, decide::end(through)).await?)?;
            }
            Place::Parked { version, .. } => {
                // A backstop before the decision: a parked database has no `awake` marker (the park cleared them), so
                // nothing would read the `End` if this crashed between the seal and the disposal marker below and the
                // drop were never retried. An `awake` marker on a `Cold` head settles without waking it, and on the
                // `End` runs the disposal backstop (`DueTimers::backstop_disposal`). If the drop never seals and the
                // database is woken later, it is one more cover of that writer, under the wake's own window key.
                self.arm(&awake_marker(&self.options.pool, db, self.clock.unix_millis(), self.options.timing.awake), None).await?;
                self.record_drop_with_origin(db, origin, None).await?;
                ended(self.seal(db, version, decide::end(current.value.recorded())).await?)?;
            }
        }
        Ok(Outcome::Done)
    }

    /// Records `db`'s drop before its seal. An earlier drop's record stands.
    pub(crate) async fn record_drop(&self, db: Db) -> Result<DropRecord> {
        self.record_drop_with_origin(db, &DropOrigin::default(), None).await
    }

    async fn record_drop_with_origin(&self, db: Db, origin: &DropOrigin, retain_until: Option<Timestamp>) -> Result<DropRecord> {
        let recorded = match self.registers.shared().drops().dropped(&self.options.pool, db).await? {
            Some(recorded) => recorded,
            None => {
                let nonce = fresh_nonce();
                let witnessed = self.own.clock.witness(&self.own.scope, nonce).await.map_err(log_error)?;
                let time = witnessed.check(&self.own.scope.cell, &nonce, self.own.verifier.as_ref()).map_err(|error| {
                    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/witness-unchecked",
                        format!("The keepers' time witness for {db}'s drop does not check ({error}); retry"))
                })?;
                let bound = i64::try_from(rtdb_fold_persisted::meta::LEGAL_ERASURE_BOUND.as_micros()).unwrap_or(i64::MAX);
                let effective = retain_until.map_or(time.lo, |until| time.lo.max(until.0));
                let record = DropRecord { unreadable_by_micros: effective.saturating_add(bound), origin: origin.clone() };
                self.registers.shared().drops().record_drop(&self.options.pool, db, &record).await?
            }
        };
        self.arm(&drop_expiry_marker(&self.options.pool, db, &recorded), None).await?;
        Ok(recorded)
    }
}
