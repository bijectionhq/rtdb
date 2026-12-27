//! A pool move that the head of its database still selects.
//!
//! The control record of a move says who ordered it, and it stays true after the move is finished. So it cannot say
//! whether the copies of a pool still belong to this move. The head can: `finish_move` takes the move off it in the write
//! that ends the move, and no other move gets the same id.

#[path = "selected_move_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod selected_move_step;

use rtdb_cell_registers::records::MoveGuard;
use rtdb_log::{DatabaseLog, log_error};
use rtdb_store::register::{Db, Pool};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

/// Whether the database's head, read now, is in the destination and selects one move.
#[async_trait::async_trait]
pub trait MoveHead: Send + Sync {
    async fn selects(&self) -> Result<bool>;
}

/// The head behind the destination's log.
pub struct AdoptedHead<'a> {
    log: &'a DatabaseLog,
    id: Uuid,
}

impl<'a> AdoptedHead<'a> {
    /// `log` is the destination's, and `id` the move's keeper id.
    pub fn new(log: &'a DatabaseLog, id: Uuid) -> Self { Self { log, id } }
}

#[async_trait::async_trait]
impl MoveHead for AdoptedHead<'_> {
    async fn selects(&self) -> Result<bool> {
        // No head is ever deleted, so one that is not found says nothing about the move.
        let head = self.log.head().await.map_err(log_error)?;
        if !self.log.holds_pool(&head) { return Ok(false); }
        let control = self.log.move_control(&head).await.map_err(log_error)?;
        Ok(selected_move_step::names_move(control.map(|(id, body)| (id.as_u128(), body)), self.id.as_u128()))
    }
}

/// The authority to change the copies of a database's dues in the two pools of one move.
///
/// A caller reads the write it is about to remove, then calls [`Self::check`], and then removes exactly that write. The
/// source's copies go before the move is finished, and a pool gets new copies only after it adopted the head again. So what
/// was read before a successful check is a copy that this move leaves behind, however late the removal lands
/// (`RTDB.Erase.MovedCopies.a_finisher_takes_only_what_its_move_left`).
pub struct SelectedMove<'a> {
    guard: &'a MoveGuard<'a>,
    head: &'a dyn MoveHead,
}

impl<'a> SelectedMove<'a> {
    pub fn new(guard: &'a MoveGuard<'a>, head: &'a dyn MoveHead) -> Self { Self { guard, head } }

    /// Refuses once the head no longer selects this move, or the route no longer admits it.
    pub async fn check(&self) -> Result<()> {
        self.guard.check().await?;
        if self.head.selects().await? { return Ok(()); }
        Err(Anomaly::from_code(rtdb_cell_registers::errors::MOVE_CONFLICT,
            format!("The head of {} no longer selects this move", self.guard.database())))
    }

    pub fn database(&self) -> Db { self.guard.database() }

    pub fn source(&self) -> &'a Pool { self.guard.source() }

    pub fn destination(&self) -> &'a Pool { self.guard.destination() }
}
