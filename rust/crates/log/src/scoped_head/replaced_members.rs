//! The last question to the members of a segment that a declared loss gives up.
//!
//! A declared loss can end the log at the recorded end of the segment before the lost one, without a root. The operator's
//! statement then covers members that did not answer. The cell asks them before it sends the seal, but the seal waits out
//! the lost writer's lease, and a member can come back in that time. So the register asks every member once more, after the
//! End was judged and right before its conditional write. Any answer that the member is still there outranks the statement.
//!
//! An answer that arrives after the question timed out, or a member that comes back between its silence and the write, is
//! not seen. No order of a question and a write in two places closes that.

use std::sync::{Arc, Mutex};

use logkeeper::RegisterError;
use logkeeper_contract::{DbRef, HeadRecord};

use super::ScopedHeadRegisters;
use crate::database_scope::{DatabaseLog, keeper_release::header_issued_ms};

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
        askers.bound.retain(|(id, _)| *id != self.id);
    }
}

impl ScopedHeadRegisters {
    pub(crate) fn bind_loss_asker(&self, log: DatabaseLog) -> LossAskerGuard {
        let mut askers = self.loss_askers.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        askers.next_id = askers.next_id.wrapping_add(1);
        let id = askers.next_id;
        askers.bound.push((id, log));
        LossAskerGuard { askers: Arc::clone(&self.loss_askers), id }
    }

    fn loss_asker(&self, db: &DbRef) -> Option<DatabaseLog> {
        let askers = self.loss_askers.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        askers.bound.iter().rev().find(|(_, log)| log.db == *db).map(|(_, log)| log.clone())
    }

    /// Refuses `next` if it ends the log without a root and a member of the segment that it gives up answers now. Silence
    /// was judged under the statement before the seal. Every refusal here is definite: nothing was written.
    pub(super) async fn refuse_an_answering_member(&self, next: &HeadRecord) -> Result<(), RegisterError> {
        let Some(given_up) = next.head.unrooted_segment() else { return Ok(()) };
        let log = self.loss_asker(&next.db).ok_or_else(|| RegisterError::Refused {
            code: crate::errors::REFUSED_UNAVAILABLE.name.to_owned(),
            detail: "No handle can ask the keepers of the segment that this End gives up".into(),
        })?;
        let owing = log.members_not_empty(&given_up.db, given_up.id(), given_up.members.as_slice(), header_issued_ms(given_up))
            .await.map_err(|refusal| RegisterError::Refused {
                code: crate::errors::LOG_SCOPE.name.to_owned(),
                detail: format!("The keepers of the segment that this End gives up cannot be asked: {refusal:?}"),
            })?;
        let answering: Vec<_> = owing.iter().filter(|owing| owing.answered)
            .map(|owing| format!("{:032x}", owing.member.keeper.0)).collect();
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
