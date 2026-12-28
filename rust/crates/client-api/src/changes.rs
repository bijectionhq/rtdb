//! Events, positions and outcomes of a change stream.
//! [`crate::Database::changes`] follows one selection. [`crate::InterestStream`] follows several at one cursor.

pub use rtdb_typed_model::changes::{
    ChangeAction, ChangeCursor, ChangeGroup, ChangeLimits, ChangeReceipt, ChangeTransition, Changes, ExpiredFeed,
    FeedEnd, LastRestore, RangeCompleteness, ReceiptedChange, Replaced, RowChange, WhyEnded,
};

/// Combine overlapping selections within a whole commit.
pub mod whole {
    pub use rtdb_typed_model::changes::whole::coalesce;
}
