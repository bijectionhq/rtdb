use logkeeper_contract::Head;
use rtdb_writer::Roll;
use rtdb_store::directory::Db;
use rtdb_store::directory::registers::suspension::WriterAdmission;
use rtdb_identity::Clock as _;
use rtdb_log::log_error;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use crate::decide::{self, Outcome, Place, Reseal, Wake, WakeRefused, loss_undeclared};
use crate::timers::awake_marker;

use super::CellLifecycle;

impl CellLifecycle {
    /// Wake (`Cold → Hot{me}`), or, with `failover`, take over from a writer silent for `q` (`Hot → Hot{me}`).
    ///
    /// Each attempt reads the database's suspension register after the head and before its seal: a seal that wins at
    /// the version read was not preceded by any other, so a suspension written before it is in what this read found,
    /// and the writer installed admits no commit while the database is suspended, under an epoch above the suspended one.
    ///
    /// The `awake` timer is created before the CAS (timer before decision): if this node dies after winning, the timer
    /// finds the database `Hot` with a silent writer and fails it over. A losing CAS leaves only that timer, which
    /// finds another writer or a parked head and settles.
    pub async fn wake(&self, db: Db, failover: bool) -> Result<Outcome> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        self.wake_locked(db, failover).await
    }

    /// Wakes a parked or failed-over database specifically for an ordered erase under the erase authority.
    /// Installs an erase-only writer when a suspension holds.
    pub async fn wake_for_erasure(&self, db: Db, failover: bool) -> Result<Outcome> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        self.wake_for_erasure_locked(db, failover).await
    }

    pub(super) async fn wake_locked(&self, db: Db, failover: bool) -> Result<Outcome> {
        self.wake_with_admission(db, failover, |_, _| Ok(())).await
    }

    pub(super) async fn wake_for_erasure_locked(&self, db: Db, failover: bool) -> Result<Outcome> {
        self.wake_matching(db, failover, |_, _| Ok(()), None, true).await
    }

    pub(super) async fn wake_with_admission(
        &self, db: Db, failover: bool, require: fn(WriterAdmission, &logkeeper_contract::DbRef) -> Result<()>,
    ) -> Result<Outcome> {
        self.wake_matching(db, failover, require, None, false).await
    }

    pub(super) async fn wake_parked_version(&self, db: Db, version: u64) -> Result<Outcome> {
        self.wake_matching(db, false, |_, _| Ok(()), Some(version), false).await
    }

    async fn wake_matching(
        &self, db: Db, failover: bool, require: fn(WriterAdmission, &logkeeper_contract::DbRef) -> Result<()>,
        parked_version: Option<u64>, allow_suspended_parked: bool,
    ) -> Result<Outcome> {
        self.registers.shared().quarantines().require_clear(&self.options.cell, db).await?;
        if let Some(writer) = self.writer(db) {
            if decide::keeps_writer(failover, writer.seat.withdrawn()) {
                return Ok(Outcome::Writing { db });
            }
            self.drop_writer(db).await;
        }
        for _ in 0..4 {
            let Some((current, epoch)) = self.scoped_head(db).await? else { return Ok(Outcome::Gone) };
            if parked_version.is_some_and(|version| epoch != version || !matches!(current.value, Head::Cold(..))) {
                return Ok(Outcome::Done);
            }
            if matches!(current.value, Head::End { cause: logkeeper_contract::EndCause::Split { .. }, .. }) {
                return Err(Anomaly::ended());
            }
            let place = decide::place(&current, self.options.me);
            if let Wake::Answer(outcome) = decide::wake(&place, failover) {
                return Ok(outcome);
            }
            if let Place::Parked { root, .. } = &place
                && !self.storage.loss.may_serve(db, root).await?
            {
                return Err(loss_undeclared(db));
            }
            let parked = matches!(place, Place::Parked { .. });
            let require = |admission: WriterAdmission, db_ref: &logkeeper_contract::DbRef| -> Result<()> {
                require(admission, db_ref)?;
                if parked && !allow_suspended_parked {
                    admission.require_unsuspended(db_ref)?;
                }
                Ok(())
            };
            self.registers.shared().quarantines().require_clear(&self.options.cell, db).await?;
            let admission = self.admission(db).await?;
            require(admission, &self.db_log(db).db)?;
            match self.seal_me(db, &current).await? {
                Ok(sealed) => return self.install(db, sealed, current.value, admission).await,
                Err(error) => match decide::wake_refused(&error, &place, self.options.me) {
                    WakeRefused::Again => continue,
                    WakeRefused::Answer(outcome) => return Ok(outcome),
                    WakeRefused::Fail => return Err(log_error(error)),
                },
            }
        }
        Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/wake-contended", format!("{db}'s head kept moving; retry")))
    }

    /// The writer's roll (SPEC r4 §3.3; storage's `SeatStatus::needs_reseal`), checked on every writer tick and after
    /// an append error. Returns whether it rolled.
    ///
    /// A writer whose segment is unfenced, due by its lifetime or record count or degraded by a lost member, is still
    /// the writer: it rolls in place (`seam::SeatWriter::roll`), keeping its seat and every append in flight.
    ///
    /// A fenced reseal never rolls in place, since another writer may hold authority. When a member fenced this node's
    /// segment of `db` (a failed fencer's partial fence, an append refused `Fenced`), or an append's outcome was unknown,
    /// the writer seals onward by teardown:
    /// 1. withdraw the writer of the old segment, taking its capability to write the segment out of its database
    ///    (`seam::SeatWriter::withdraw`), once every append in flight returned;
    /// 2. `Withdrawn::reseal(store)`: the capability fences its own segment, recovers its end, and CASes
    ///    `Hot{S, me} → Hot{S′, me}`, consuming itself and returning the new segment's;
    /// 3. open a fresh writer on the returned `Won` (`open_writer`), and re-arm what its fold owes.
    ///
    /// An append whose outcome was unknown (`Unknown(Append)`, a post-send `Fenced` among them) is settled there: the
    /// recovered end decides whether it landed, and the client's retry under its key answers from the receipt or
    /// appends it on the new segment, never "not applied".
    ///
    /// A failure after step 1, or a roll in place whose fence went out and failed, leaves the head `Hot{me}` with no
    /// writer here, which the next request self-seals through a wake, or the `awake` timer fails over.
    pub async fn reseal(&self, db: Db) -> Result<bool> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        self.reseal_locked(db).await
    }

    /// [`Self::reseal`], calling `reopening` under the turn once it will seal onward by teardown a writer it keeps here,
    /// and holding what that returns until the reseal ends: the agent's reopen of the database's serving attachment.
    /// A roll in place reopens nothing.
    pub async fn reseal_reopening<G>(&self, db: Db, reopening: impl FnOnce() -> G) -> Result<bool> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        self.resealing(db, reopening).await
    }

    pub(super) async fn reseal_locked(&self, db: Db) -> Result<bool> {
        self.resealing(db, || ()).await
    }

    async fn resealing<G>(&self, db: Db, reopening: impl FnOnce() -> G) -> Result<bool> {
        self.registers.shared().quarantines().require_clear(&self.options.cell, db).await?;
        let Some(writer) = self.writer(db) else { return Ok(false) };
        self.read_rolled_or_warn(db, writer.suspension.as_ref()).await;
        match decide::reseal(writer.seat.needs_reseal(), writer.seat.withdrawn()) {
            Reseal::Keep => return Ok(false),
            Reseal::Drop => {
                self.drop_writer(db).await;
                return Ok(false);
            }
            Reseal::Reseal => {}
        }
        // Timer before decision: a roll's CAS, in place or by teardown, installs a segment of this node.
        let awake = awake_marker(&self.options.pool, db, self.clock.unix_millis(), self.options.timing.awake);
        self.arm(&awake, None).await?;
        match writer.seat.roll().await? {
            Roll::InPlace(_) => {
                self.read_rolled_or_warn(db, writer.suspension.as_ref()).await;
                return Ok(true);
            }
            Roll::NotDue => return Ok(false),
            Roll::Lost => {
                self.drop_writer(db).await;
                return Ok(false);
            }
            Roll::Fenced => {}
        }
        let _reopen = reopening();
        let withdrawn = writer.seat.withdraw().await;
        self.drop_writer(db).await;
        // No capability to reseal with (an adapter handoff took it, or an earlier withdrawal): the head stays `Hot{me}`
        // with no writer here, which the next request seals onward through a wake, or the `awake` timer fails over.
        let Some(withdrawn) = withdrawn? else { return Ok(false) };
        let admission = self.admission(db).await?;
        let (version, writer) = self.storage.seat.reseal_writer(db, withdrawn, admission).await?;
        self.adopt_writer(db, version, writer).await?;
        Ok(true)
    }

    /// [`Self::read_rolled`]; a failure leaves the segment unread until the next tick reads it.
    async fn read_rolled_or_warn(&self, db: Db, writer: &dyn crate::seam::SuspensionWriter) {
        if let Err(error) = self.read_rolled(db, writer).await {
            tracing::warn!(target: "rtdb_multi::cell", %db, code = %error.code, "A suspended writer's rolled segment was not read");
        }
    }
}
