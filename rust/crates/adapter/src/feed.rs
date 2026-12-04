use rtdb_fold::changes;

use crate::proto::{Empty, Refusal, refusal};

mod projection;
mod selected;

pub use projection::FeedValue;
pub use selected::{FeedPage, poll_changes, select_changes};

fn change_refusal(error: changes::Refusal, floor: u64) -> refusal::Reason {
    match error {
        changes::Refusal::CursorExpired => {
            refusal::Reason::CursorExpired(refusal::CursorExpired { floor, restores: None })
        }
        changes::Refusal::Regressed => refusal::Reason::Unindexed(Empty {}),
        changes::Refusal::IncompleteHistory => refusal::Reason::IncompleteHistory(Empty {}),
        changes::Refusal::ErasedUnderView => refusal::Reason::ErasedUnderView(Empty {}),
        changes::Refusal::Withheld => refusal::Reason::Withheld(Empty {}),
    }
}

pub(crate) fn refusal(reason: refusal::Reason) -> Refusal {
    Refusal {
        reason: Some(reason),
        recorded_cut: None,
    }
}
