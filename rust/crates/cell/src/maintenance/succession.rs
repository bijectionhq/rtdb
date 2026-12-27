//! Carry database maintenance across birth and pool movement.
use super::due_queue::{DueMarker, DueKind};
use rtdb_history::succession::{Succession, Timers, timers};
use rtdb_log::DatabaseLog;
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, Result};
use crate::maintenance::database_dues::DatabaseDue;
use super::{due_store::DueStore, selected_move::SelectedMove};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod succession_w46_step;

/// What a database owes at its birth, as its own head and rows tell it.
pub struct OwedAtBirth {
    /// It is still parked and can hold a row that expires, and no writer has named the first one.
    pub expiring_rows: bool,
    pub index_stages: Vec<rtdb_domain::typed_tables::IndexActivation>,
}

/// Arms every timer that a database born by `succession` takes over ([`rtdb_history::succession`]).
pub async fn arm_newborn(
    registers: &DueStore, pool: &Pool, log: &DatabaseLog, succession: Succession, owed: &OwedAtBirth, armed_by: &str,
) -> Result<()> {
    let Timers { first_expiry, index_stages,
        report: _, // the birth reports it, or the first writer does
        follow_up: _, // the fire of the predecessor's own timer passes it on
    } = timers(succession);
    arm_newborn_dues(registers, pool, log, (first_expiry, index_stages), owed, armed_by).await
}

async fn arm_newborn_dues(
    registers: &DueStore, pool: &Pool, log: &DatabaseLog, (first_expiry, index_stages): (bool, bool),
    owed: &OwedAtBirth, armed_by: &str,
) -> Result<()> {
    let db = Db(log.database());
    let cell = Cell::new(log.db.cell.as_str());
    let mut dues = Vec::new();
    let (wake, stages) = succession_w46_step::at_birth(first_expiry, index_stages, owed.expiring_rows, &owed.index_stages);
    // Which row expires first is known once a writer read the rows. So it is woken once, and its park names the next time.
    if wake { dues.push(DatabaseDue::now(pool, db, DueKind::RowExpiry, armed_by)); }
    if let Some(stages) = stages {
        for expiry in stages {
            let payload = index_payload(expiry)?;
            dues.push(DatabaseDue::named(DueMarker::index_activation(pool.clone(), db, expiry), armed_by, payload));
        }
    }
    if let Some(batch) = succession_w46_step::pending(&dues) {
        registers.arm_database_dues(&cell, db, Some(pool), batch).await?;
    }
    Ok(())
}

/// Empties the source of a published move. This node is the source's: it reads and clears only its own pool's queue, and asks
/// the destination for what the head does not name ([`DueStore::arm_database_dues`]).
///
/// The order is: arm in the destination, check the move, remove by the generation that was read. A caller that was
/// suspended fails the check, so it removes nothing of a later stay (`RTDB.Erase.MovedCopies.Handover`). What it asked for
/// went to the pool that the route names, which arms only its own work, so nothing is to be taken back there.
///
/// The route names the destination by now, so later arms go there. One that read the route before writes here, and it
/// reads the route again after that. So this ends once a read of the subject finds nothing.
pub async fn retire_move(registers: &DueStore, cell: &Cell, guard: &SelectedMove<'_>) -> Result<()> {
    let db = guard.database();
    let timers = registers.timers();
    loop {
        let left = timers.left_dues(guard.source(), db).await?;
        let Some(left) = succession_w46_step::pending(&left) else { break };
        let dues: Vec<DatabaseDue> = left.iter().map(|left| left.due.clone()).collect();
        if registers.arm_database_dues(cell, db, None, &dues).await? != *guard.destination() {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::MOVE_CONFLICT, format!("The route of {db} left the pool of this move")));
        }
        guard.check().await?;
        timers.clear_left(left).await?;
    }
    guard.check().await
}

/// What the adopted head and the catalog under it owe.
pub struct OwedAtMove {
    /// The set of the newest root, as a report of the parked database has it.
    pub set: rtdb_history::attachment::due::DueSet,
    pub index_stages: Vec<rtdb_domain::typed_tables::IndexActivation>,
}

pub async fn stage_move(
    registers: &DueStore, guard: &SelectedMove<'_>, owed: &OwedAtMove, armed_by: &str,
) -> Result<()> {
    let db = guard.database();
    let to = guard.destination();
    let timers = registers.timers();
    let timers = &timers;
    for due in crate::maintenance::due::due_commit(&owed.set) {
        timers.arm_at_move(&DueMarker::of_db(to.clone(), due.at, due.kind, db), armed_by, None, guard).await?;
    }
    for expiry in &owed.index_stages {
        let payload = index_payload(expiry)?;
        timers.arm_at_move(&DueMarker::index_activation(to.clone(), db, expiry), armed_by, Some(&payload), guard).await?;
    }
    guard.check().await
}

fn index_payload(expiry: &rtdb_domain::typed_tables::IndexActivation) -> Result<String> {
    serde_json::to_string(expiry)
        .map_err(|error| Anomaly::from_code(rtdb_cell_registers::errors::DUE_EXECUTOR, error.to_string()))
}
