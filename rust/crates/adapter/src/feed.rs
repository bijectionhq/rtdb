use rtdb_fold::changes;

use crate::proto::{Empty, Refusal, refusal};

mod projection;
mod selected;

pub use projection::FeedValue;
pub use selected::{FeedPage, poll_changes, select_changes};

/// The refusal of a selection from retained history. A cursor below `floor` learns its position alone: this history
/// holds neither the batch time there nor the restores below it.
fn change_refusal(error: changes::Refusal, database: &[u8], floor: u64) -> refusal::Reason {
    match error {
        changes::Refusal::CursorExpired => refusal::Reason::CursorExpired(refusal::CursorExpired {
            floor: Some(crate::proto::Cut { database_id: bytes::Bytes::copy_from_slice(database), position: floor, time_micros: None }),
            restores: None,
        }),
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
