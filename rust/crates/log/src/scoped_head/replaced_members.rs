//! The last question to the members of a segment that a declared loss gives up.
//!
//! A declared loss can end the log at the recorded end of the segment before the lost one, without a root. The operator's
//! statement then covers members that did not answer. The cell asks them before it sends the seal, but the seal waits out
//! the lost writer's lease, and a member can come back in that time. So the register asks every member once more, after the
//! End was judged and right before its conditional write. Any answer that the member is still there outranks the statement.
//!
//! An answer that arrives after the question timed out, or a member that comes back between its silence and the write, is
//! not seen. No order of a question and a write in two places closes that.

#[path = "replaced_members_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replaced_members_step;

use std::sync::{Arc, Mutex};

use logkeeper::RegisterError;
use logkeeper_contract::HeadRecord;
use rtdb_domain::placement::DbRef;

use super::ScopedHeadRegisters;
use crate::database_scope::{DatabaseLog, refuting_keeper};

/// The handles whose End is on its way to the register. A handle holds the port to the keepers of its own pool, which the
/// registers do not.
#[derive(Default)]
pub(super) struct LossAskers {
    next_id: u64,
    bound: Vec<(u64, DatabaseLog)>,
}

/// Releases the handle when dropped, so it stays bound no longer than its seal runs.
pub(crate) struct LossAskerGuard {
    askers: Arc<Mutex<LossAskers>>,
    id: u64,
}

impl Drop for LossAskerGuard {
    fn drop(&mut self) {
        let mut askers = self.askers.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        askers.bound.retain(|(id, _)| replaced_members_step::keep_binding(*id, self.id));
    }
}

impl ScopedHeadRegisters {
    pub(crate) fn bind_loss_asker(&self, log: DatabaseLog) -> LossAskerGuard {
        let mut askers = self.loss_askers.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        // A live guard can outlast wraparound. The vector cannot hold every u64, so some id is free.
        let mut id = replaced_members_step::next_binding(askers.next_id);
        while askers.bound.iter().any(|(held, _)| !replaced_members_step::keep_binding(*held, id)) {
            id = replaced_members_step::next_binding(id);
        }
        askers.next_id = id;
        askers.bound.push((id, log));
        LossAskerGuard { askers: Arc::clone(&self.loss_askers), id }
    }

    fn loss_asker(&self, db: &DbRef) -> Option<DatabaseLog> {
        let askers = self.loss_askers.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut end = askers.bound.len();
        while let Some(at) = replaced_members_step::previous_binding(end) {
            let (_, log) = &askers.bound[at];
            let bound = &log.db;
            if replaced_members_step::can_ask(bound.cell == db.cell, bound.pool.domain == db.pool.domain,
                bound.pool.name == db.pool.name, bound.db.as_u128(), db.db.as_u128()) {
                return Some(log.clone());
            }
            end = at;
        }
        None
    }

    /// Refuses `next` if it ends the log without a root and a member of the segment that it gives up answers now. Silence
    /// was judged under the statement before the seal. Every refusal here is definite: nothing was written.
    pub(super) async fn refuse_an_answering_member(&self, next: &HeadRecord) -> Result<(), RegisterError> {
        let Some(given_up) = next.head.unrooted_segment() else { return Ok(()) };
        let db = crate::log_address::database(&next.log_ref).map_err(|_| super::malformed())?;
        let log = self.loss_asker(&db).ok_or_else(|| RegisterError::Refused {
            code: crate::errors::REFUSED_UNAVAILABLE.name.to_owned(),
            detail: "No handle can ask the keepers of the segment that this End gives up".into(),
        })?;
        let owing = log.inspect_members(&given_up.log_ref, given_up.id(), given_up.members.as_slice(), given_up.issued_ms())
            .await.map_err(|refusal| RegisterError::Refused {
                code: crate::errors::LOG_SCOPE.name.to_owned(),
                detail: format!("The keepers of the segment that this End gives up cannot be asked: {refusal:?}"),
            })?.owing;
        let answering: Vec<_> = owing.iter().filter_map(|owing| refuting_keeper(owing.member.keeper.0, owing.answered))
            .map(|keeper| format!("{keeper:032x}")).collect();
        if answering.is_empty() { return Ok(()); }
        Err(RegisterError::Refused {
            code: crate::errors::LOSS_REFUTED.name.to_owned(),
            detail: format!(
                "Keeper {} of the segment before the lost one came back while the loss was sealed and may hold its records, so \
                 that segment is not lost, whatever the declaration says. Nothing was declared. Let the keeper finish its start \
                 and declare the loss again under a new retry key: the records are then recovered from it", answering.join(", "),
            ),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[test]
    fn wrapping_the_handle_counter_never_unbinds_another_seal() {
        crate::scoped_head::tests::with_scoped_cell(async |cell| {
            let (log, registers) = cell.scoped_handle(1);
            let pool = crate::PoolLog::new(log, cell.verifier(), crate::CellLimits::TEST_DEFAULT, cell.scope());
            let first = pool.database(Uuid::from_u128(1));
            let second = pool.database(Uuid::from_u128(2));
            registers.loss_askers.lock().unwrap().next_id = u64::MAX;
            let zero = registers.bind_loss_asker(first.clone());
            let one = registers.bind_loss_asker(first.clone());
            registers.loss_askers.lock().unwrap().next_id = u64::MAX;
            let two = registers.bind_loss_asker(second.clone());
            assert_eq!((zero.id, one.id, two.id), (0, 1, 2));
            drop(zero);
            assert!(registers.loss_asker(&first.db).is_some());
            drop(one);
            assert!(registers.loss_asker(&first.db).is_none());
            assert!(registers.loss_asker(&second.db).is_some());
            drop(two);
            assert!(registers.loss_asker(&second.db).is_none());
        });
    }
}
