use logkeeper_contract::{Head, Refusal, WriteError};
use rtdb_store::directory::{Db, Pool};
use crate::registers::due::{DueKind, DueMarker};
use crate::registers::name::NameRecord;
use rtdb_log::{deadline::RowDeadlineHead, log_error, restorable_floor::RestorableFloor, scoped_head::RecordedCut, write_error};
use rtdb_log::log_address;
use rtdb_value::error::{Anomaly, Result};

use crate::decide::{self, Outcome, Place};
use crate::pool_id;

use super::{CellLifecycle, checked, ended};

impl CellLifecycle {
    /// Pool move, in `A` (steps 1 and 2): flush as a park does, then `End{root, successor: B}`. From here every `A`
    /// node answers `Elsewhere{B}`; a `B` node adopts the head ([`CellLifecycle::adopt_moved`]).
    pub async fn move_out(&self, name: &str, to: &Pool) -> Result<Outcome> {
        if *to == self.options.pool { return Ok(Outcome::Done); }
        let (db, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok(outcome),
        };
        self.move_db_out(db, to).await
    }

    /// [`CellLifecycle::move_out`] for `db`, whatever names it.
    pub async fn move_db_out(&self, db: Db, to: &Pool) -> Result<Outcome> {
        if *to == self.options.pool { return Ok(Outcome::Done); }
        let successor = log_address::successor_ref(pool_id(to)?, db.0);
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let Some(current) = self.head(db).await? else { return Ok(Outcome::Gone) };
        match decide::place(&current, self.options.me) {
            Place::Ended { moved: Some(pool) } => return Ok(Outcome::Elsewhere { pool }),
            Place::Ended { moved: None } => return Ok(Outcome::Gone),
            Place::Writer(writer) => return Ok(Outcome::Redirect { writer }),
            Place::Here => {
                if !self.held.lock().contains_key(&db) {
                    self.wake_locked(db, false).await?;
                }
                // Park first (storage's park_cold and seal_parked: a root exact at the recovered end), then end the
                // parked head with that root: one more CAS, on the same path as a cold database's move.
                let parked = self.park_locked(db).await?;
                let Head::Cold(..) = parked.value else {
                    return Err(Anomaly::fault("rtdb.multi/move", "A park installed a head that is not Cold"));
                };
                self.require_suspension_verified(db, parked.value.recorded().0).await?;
                self.move_deadlines_out(db, to).await?;
                ended(self.seal(db, parked.version, decide::moved_out(successor)).await?)?;
            }
            Place::Parked { version, .. } => {
                self.require_suspension_verified(db, current.value.recorded().0).await?;
                self.move_deadlines_out(db, to).await?;
                ended(self.seal(db, version, decide::moved_out(successor)).await?)?;
            }
        }
        Ok(Outcome::Elsewhere { pool: to.clone() })
    }

    async fn require_suspension_verified(&self, db: Db, recorded: u64) -> Result<()> {
        use rtdb_store::directory::registers::suspension::SuspensionRecord;
        if let Some(SuspensionRecord::Suspended { verified_through, non_erase_at: None, .. }) =
            self.registers.shared().suspensions().suspension(&self.options.cell, db).await?.map(|record| record.value)
            && verified_through < recorded
        {
            return Err(Anomaly::new(
                rtdb_value::error::AnomalyCategory::Unavailable, super::SUSPENSION_UNREAD,
                format!("{db}: the records between the suspension's verified head {verified_through} and its head at {recorded} were not read; retry"),
            ));
        }
        Ok(())
    }

    /// Pool move, in `B` (steps 3 and 4): read `A`'s `End`, create `head/<B>/<db> = Cold{root, through: end}` from it
    /// alone, and bind the name in `B`. Idempotent: a repeat finds both done.
    ///
    /// The `End` is checked ([`checked`]) before anything is adopted: `A`'s register took it by a CAS that cannot
    /// inspect it, so a forged certificate is refused `rtdb/fence-certificate` here, before `B` has a head or a name.
    /// The adopt carries the `End`'s chain and certificate on, and `B`'s log checks them again.
    pub async fn adopt_moved(&self, name: &str, from: &Pool, db: Db) -> Result<Outcome> {
        let from_log = self.logs.pools.of(from)?.database(db.0);
        let old = from_log.observe_head().await.map_err(log_error)?;
        checked(&from_log, &old.head.value)?;
        let moved = decide::moved_in(old.head.value.clone(), db, from, &self.options.pool)?;
        // Timers before the decision: what the database owes was armed in `A`, whose runners settle a sweep or pin
        // expiry on its `End` without acting, so it is owed here, at the time it was due.
        for marker in self.registers.timers().markers_of(from, &db.to_string()).await? {
            if !decide::owed_after_move(marker.kind) { continue; }
            self.registers.timers().copy_to(&marker, &self.options.pool).await?;
        }
        self.adopt_deadlines(db, from).await?;
        self.arm(&DueMarker::of_db(self.options.pool.clone(), 0, DueKind::Source, db), None).await?;
        let log = self.db_log(db);
        if self.head(db).await?.is_none() {
            let through = moved.cut.through.0;
            let time = if through == 0 { None } else { self.storage.parked.cold_cut_time(db, through).await? };
            let cut = RecordedCut::adopted(time, old.cut.frame_digest);
            let RowDeadlineHead::Moving(roots) = RowDeadlineHead::from_head(&old.head).map_err(log_error)? else {
                return Err(log_error(Refusal::InvalidBasis));
            };
            if roots != Default::default() && log.scoped_heads.is_none() {
                return Err(log_error(Refusal::Unreachable));
            }
            let origin = if log.scoped_heads.is_some() {
                let floor = RestorableFloor::from_head(&old.head).map_err(log_error)?;
                if floor.position > 0 {
                    let witness = self.kept_fork_seal(db, logkeeper_contract::Lsn(floor.position)).await?.ok_or_else(|| {
                        Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.adapter/seal-unavailable",
                            "The moved floor's Exact seal is unavailable")
                    })?;
                    if !witness.genesis.db.same_database(&log.db)
                        || !witness.seal.is_some_and(|seal| seal.holds(logkeeper_contract::Lsn(floor.position))
                            && rtdb_log::writer_seal::VerifiedSeal::verify(&witness.genesis, &seal).is_ok())
                    {
                        return Err(log_error(Refusal::InvalidBasis));
                    }
                }
                self.storage.birth.birth_origin(db).await?
            } else { None };
            crate::timers::row_deadlines::stage_move(
                &self.registers, from, &self.options.pool, db, roots, self.options.node.as_str(),
            ).await?;
            match log.adopt_moved(moved, &old, cut, origin).await {
                Ok(_) | Err(WriteError::Definite(Refusal::Exists)) => {}
                // The create-only put may have landed: a head there now is this adoption's, or a repeat's.
                Err(error @ WriteError::Unknown(_)) => if self.head(db).await?.is_none() { return Err(write_error(error)) },
                Err(error) => return Err(write_error(error)),
            }
        }
        self.bind(name, db, None).await?;
        Ok(Outcome::Done)
    }

    /// Pool move, in `A` (step 6, after control moved the route): `Bound{db} → Moved{B}`.
    pub async fn mark_moved(&self, name: &str, to: &Pool) -> Result<Outcome> {
        if let Some(observed) = self.registers.names().name(&self.options.pool, name).await?
            && let Some(db) = observed.value.serving()
        {
            self.registers.names().put_name(&self.options.pool, name, Some(&observed), &NameRecord::Moved { db, pool: to.clone() }).await?;
        }
        Ok(Outcome::Done)
    }
}
