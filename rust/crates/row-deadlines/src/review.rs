//! The independent review of stored row-deadline copies after erasure.

use std::{future::Future, pin::Pin};
use rtdb_erase_ledger::settled::NamedDeadlines;
use rtdb_value::error::Result;
use uuid::Uuid;

pub trait DeadlineReviews: Send + Sync {
    /// Clears the pool's stored copies of `database`'s ended row deadlines, which hold row keys, and answers what
    /// is left. `basis` is the history the database still answers from with the places of the rows its erase ended, or
    /// the record that nothing reads it again.
    /// A reporter that arms no row deadline stores no copy.
    fn clear_ended_row_deadlines<'a>(
        &'a self, cell: &'a str, database: Uuid, log: Option<&'a rtdb_log::DatabaseLog>, basis: rtdb_log::deadline::CopyBasis<&'a crate::ErasedPlaces>,
        memory: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Pin<Box<dyn Future<Output = Result<rtdb_log::deadline::ReviewedCopies>> + Send + 'a>>;

    /// Whether the database of `log` has a deadline of a row that `erased` names. One without a head is not known. A reporter
    /// that reads no deadline index can't tell, so it refuses.
    fn holds_deadline_of<'a>(
        &'a self, _cell: &'a str, _log: &'a rtdb_log::DatabaseLog, _erased: &'a crate::ErasedRows,
        _memory: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Pin<Box<dyn Future<Output = Result<NamedDeadlines>> + Send + 'a>> {
        Box::pin(async { Err(rtdb_log::log_error(rtdb_log::physical::Refusal::Busy)) })
    }
}
