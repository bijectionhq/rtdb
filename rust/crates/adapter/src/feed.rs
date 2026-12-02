use rtdb_fold::changes::{self, Basis, GroupAdmission, Page, Retained};

use crate::proto::{Empty, Refusal, refusal};

/// Admit one reserved interval from a serving snapshot.
/// The caller supplies authorized group admission and the head that describes
/// the supplied snapshot. A fault or refusal carries no partial page.
pub fn admit_changes<'a, G>(
    history: Retained<'a, G>,
    head: &crate::proto::Cut,
    after: u64,
    through: u64,
    admit: impl FnMut(Basis, &G) -> GroupAdmission,
) -> Result<Page<'a, G>, refusal::Reason> {
    let floor = history.trimmed_through.max(history.history_floor);
    changes::changes(history, after, through, head.position, admit).map_err(|error| match error {
        changes::Refusal::CursorExpired => {
            refusal::Reason::CursorExpired(refusal::CursorExpired { floor })
        }
        changes::Refusal::Regressed => refusal::Reason::Unindexed(Empty {}),
        changes::Refusal::IncompleteHistory => refusal::Reason::IncompleteHistory(Empty {}),
        changes::Refusal::ErasedUnderView => refusal::Reason::ErasedUnderView(Empty {}),
        changes::Refusal::Withheld => refusal::Reason::Withheld(Empty {}),
    })
}

pub(crate) fn refusal(reason: refusal::Reason) -> Refusal {
    Refusal {
        reason: Some(reason),
    }
}
