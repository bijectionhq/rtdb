//! The acts a database's own writer runs (Pass C §3.2, §3.3): a history-window or census-register edit, and the restore points read on the writer.
//!
//! Each runs under the database's single turn. A database this node serves runs the act on its serving writer and
//! stays served: the writer reports at commit. A parked one is seated for the act (the wake's seal and seat
//! report), and parked again through the park plan right after it, so the park's cover and exact report carry
//! whatever the act changed. A transient seat has no attached serving region.

#[path = "on_writer_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod on_writer_step;

use on_writer_step::{self as step, Failure, Reason, Refusal, Seat, Wake};
use std::future::Future;
use std::time::Duration;

use rtdb_cell_records::standing::errors::STANDING_STATE;
use rtdb_value::census::CensusRegister;
use rtdb_store::register::{Db, Pool};
use rtdb_value::coord::Version;
use rtdb_value::error::{Anomaly, Result};

use super::{LifecycleActs, SealOutcome, WriterSeat};
use rtdb_cell_membership::outcome::Outcome;
use rtdb_cell_records::restore_points::RestorePoints;
use crate::seat::SeatKind;
use rtdb_cell_records::records::LifecycleOutcome;
use crate::residency::Tenancy;
use rtdb_cell_records::standing::Standing;

fn wake_answer(outcome: Outcome) -> Wake<Pool> {
    match outcome {
        Outcome::Writing { .. } => Wake::Writing,
        Outcome::Redirect { .. } => Wake::Redirect,
        Outcome::Elsewhere { pool } => Wake::Elsewhere(pool),
        Outcome::Gone => Wake::Gone,
        Outcome::Done | Outcome::Created { .. } => Wake::Unexpected,
    }
}

fn not_writing_here(db: Db, refusal: Refusal<Pool>) -> Anomaly {
    let code = match step::reason(&refusal) {
        Reason::NotHeld => rtdb_database::errors::DATABASE_NOT_HELD,
        Reason::Standing => STANDING_STATE,
        Reason::WakeAnswer => rtdb_cell_records::errors::WAKE_ANSWER,
    };
    let message = match refusal {
        Refusal::NotHeld(None) => format!("{db}: another node writes it; its writer acts on it"),
        Refusal::NotHeld(Some(pool)) => format!("{db} lives in pool {pool}; a node of that pool acts on it"),
        Refusal::Ended => format!("{db} has ended"),
        Refusal::NoWriter => format!("{db}: a wake answered no writer and no route"),
    };
    Anomaly::from_code(code, message)
}

fn after_act(db: Db, failure: Failure<Anomaly>) -> Anomaly {
    match failure {
        Failure::Act(error) => error,
        Failure::Park(error) => error.with_prior_use_unknown(),
        Failure::Quarantined => Anomaly::from_code(rtdb_writer::errors::WRITER_QUARANTINED,
            format!("{db}'s writer equivocated while parking after an act on it; database quarantined"))
            .with_prior_use_unknown(),
    }
}

impl LifecycleActs {
    /// An admitted history-window edit: pass B's `Record::HistoryWindow` appended on the writer.
    pub async fn edit_history_window(&self, db: Db, window: Duration) -> Result<LifecycleOutcome> {
        self.on_writer(db, |_| self.heads.append_history_window(db, window)).await?;
        Ok(LifecycleOutcome::HistoryWindowEdited { database: db, window_secs: window.as_secs() })
    }

    /// An admitted census-register edit, on the writer.
    pub async fn edit_census_register(&self, db: Db, declaration: CensusRegister) -> Result<LifecycleOutcome> {
        self.on_writer(db, |_| self.heads.edit_census_register(db, declaration)).await?;
        Ok(LifecycleOutcome::CensusRegisterEdited { database: db })
    }

    /// `db`'s readable floor and restorable range: the range needs the folded head and its batch times, which
    /// only an open database reads, so a parked one is seated to answer.
    pub async fn restore_points(&self, db: Db) -> Result<RestorePoints> {
        self.on_writer(db, |_| self.heads.restore_points(db)).await
    }

    /// Runs `act` on `db`'s writer under the turn, seating a parked database for it and parking it again after.
    async fn on_writer<T, F, Fut>(&self, db: Db, act: F) -> Result<T>
    where
        F: FnOnce(WriterSeat) -> Fut + Send,
        Fut: Future<Output = Result<T>> + Send,
        T: Send,
    {
        let tenancy = self.residency.tenancy(db);
        let acted = {
            let _turn = tenancy.lock_turn().await;
            self.on_writer_locked(db, &tenancy, act).await
        };

        acted
    }

    pub(super) async fn on_writer_locked<T, F, Fut>(&self, db: Db, tenancy: &Tenancy, act: F) -> Result<T>
    where
        F: FnOnce(WriterSeat) -> Fut + Send,
        Fut: Future<Output = Result<T>> + Send,
        T: Send,
    {
        self.settle_incident(db, tenancy).await?;
        let (_, _, standing) = self.heads.read_standing(db).await?;
        standing.require_not_resuming()?;
        if step::needs_hygiene(tenancy.held()) {
            self.heads.run_hygiene(db).await?;
        }
        match step::seat_after_hygiene(tenancy.held(), matches!(standing, Standing::Ended(_))) {
            Seat::Serving => return act(WriterSeat::Serving).await,
            Seat::Ended => return Err(not_writing_here(db, Refusal::Ended)),
            Seat::Wake => {}
        }
        let _permit = self.residency.admit_wake(db)?;
        let answer = self.wake_locked(db, tenancy, &super::WakeBasis::Ordinary, SeatKind::Serving, None).await?;
        step::wake_result(wake_answer(answer)).map_err(|refusal| not_writing_here(db, refusal))?;
        let acted = act(WriterSeat::Transient).await;
        let parked = self.park_locked(db, tenancy).await;
        let unserved = parked.as_ref().err().map(|_| self.residency.has_unserved_seat(db));
        if step::release_after_park(unserved) {
            self.release_locked(db, tenancy).await;
        }
        let result = step::park_result(parked.map(|seal| match seal {
            SealOutcome::Sealed { .. } => true,
            SealOutcome::Equivocated(_) => false,
        }));
        step::finish(acted, result).map_err(|failure| after_act(db, failure))
    }

    /// Releases `db` under the database's turn only if its writer is still held without a serving attachment.
    pub(crate) async fn release_unserved(&self, db: Db) {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        if self.residency.has_unserved_seat(db) {
            self.release_locked(db, &tenancy).await;
        }
    }
}
