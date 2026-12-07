use rtdb_budget::kernel::DatabaseId as HistoryDatabaseId;

/// The record covered by a placed erase receipt can precede its terminal by one position.
pub(super) fn receipt_positions(position: u64) -> [u64; 2] {
    [position, position.saturating_sub(1)]
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LedgerEntry {
    Recorded(u64),
    Write(u64),
    MissingNotice,
}

pub fn ledger_entry(position: u64, written: &[u64], owed: Option<u64>) -> LedgerEntry {
    let positions = receipt_positions(position);
    if let Some(at) = positions.into_iter().find(|at| written.contains(at)) {
        LedgerEntry::Recorded(at)
    } else if let Some(at) = owed.filter(|at| positions.contains(at)) {
        LedgerEntry::Write(at)
    } else {
        LedgerEntry::MissingNotice
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecordEraseRefusal {
    WrongPosition,
    InvalidReceipt,
    Unmasked,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecordedErase {
    pub database: HistoryDatabaseId,
    pub at: u64,
    pub ledger_at: u64,
    pub masked_through: u64,
}

pub fn admit_erase_recorded(
    database: HistoryDatabaseId,
    at: u64,
    ledger_at: u64,
    masked_through: u64,
    pending: Option<(u64, Option<crate::erase::settlement::Erasure>)>,
) -> Result<RecordedErase, RecordEraseRefusal> {
    use crate::erase::settlement::Erasure;

    match pending {
        Some((position, Some(Erasure::Pending))) if position == at => {
            if !receipt_positions(at).contains(&ledger_at) || masked_through < ledger_at {
                return Err(RecordEraseRefusal::Unmasked);
            }
            Ok(RecordedErase { database, at, ledger_at, masked_through })
        }
        Some((position, _)) if position == at => Err(RecordEraseRefusal::InvalidReceipt),
        _ => Err(RecordEraseRefusal::WrongPosition),
    }
}
