//! A pool move that the standing of its database still selects.
//!
//! The control record of a move says who ordered it, and it stays true after the move is finished. So it cannot say
//! whether the copies of a pool still belong to this move. The standing can: `finish_move` takes the move off it in the write
//! that ends the move, and no other move gets the same id.

#[path = "selected_move_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod selected_move_step;

use rtdb_cell_registers::{pool_logs::ScopedLog, records::{ControlRecords, MoveGuard}};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use crate::observed::{LogPlace, Observed};

/// Whether the log of the database, read now, is in the destination and its standing selects one move.
#[async_trait::async_trait]
pub trait MoveHead: Send + Sync {
    async fn selects(&self) -> Result<bool>;
}

/// The standing of `db`, and its log as the destination has it.
pub struct AdoptedHead<'a> {
    pub records: &'a ControlRecords,
    pub cell: &'a Cell,
    /// The destination's.
    pub log: &'a ScopedLog,
    pub db: Db,
    pub id: Uuid,
}

#[async_trait::async_trait]
impl MoveHead for AdoptedHead<'_> {
    async fn selects(&self) -> Result<bool> {
        let Some(observed) = Observed::read(self.records, self.cell, self.log, self.db).await? else { return Ok(false) };
        if observed.log == LogPlace::Absent { return Ok(false); }
        let moving = observed.record.value.moving().map(|moving| (moving.id().as_u128(), ()));
        Ok(selected_move_step::names_move(moving, self.id.as_u128()))
    }
}

/// The authority to change the copies of a database's dues in the two pools of one move.
///
/// A caller reads the write it is about to remove, then calls [`Self::check`], and then removes exactly that write. The
/// source's copies go before the move is finished, and a pool gets new copies only after it adopted the log again. So what
/// was read before a successful check is a copy that this move leaves behind, however late the removal lands
/// (`RTDB.Erase.MovedCopies.a_finisher_takes_only_what_its_move_left`).
pub struct SelectedMove<'a> {
    guard: &'a MoveGuard<'a>,
    head: &'a dyn MoveHead,
}

impl<'a> SelectedMove<'a> {
    pub fn new(guard: &'a MoveGuard<'a>, head: &'a dyn MoveHead) -> Self { Self { guard, head } }

    /// Refuses once the standing no longer selects this move, or the route no longer admits it.
    pub async fn check(&self) -> Result<()> {
        self.guard.check().await?;
        if self.head.selects().await? { return Ok(()); }
        Err(Anomaly::from_code(rtdb_cell_registers::errors::MOVE_CONFLICT,
            format!("The standing of {} no longer selects this move", self.guard.database())))
    }

    pub fn database(&self) -> Db { self.guard.database() }

    pub fn source(&self) -> &'a Pool { self.guard.source() }

    pub fn destination(&self) -> &'a Pool { self.guard.destination() }
}
