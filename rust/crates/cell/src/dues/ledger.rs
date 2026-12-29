use rtdb_value::error::Result;

/// What the ledger says of the erase that a follow-up belongs to.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum LedgerSays<T> {
    Entry(T),
    /// The ledger that was read shows no such erase. That proves nothing about what the erase owes.
    Unshown,
    /// The erase was settled in whole, so it owes nothing more.
    Retired,
}

/// Reads the answer of [`rtdb_erase_ledger::erase_ledger::written_entry`].
pub(crate) fn ledger_says<T>(read: Result<Option<T>>) -> Result<LedgerSays<T>> {
    match read {
        Ok(Some(entry)) => Ok(LedgerSays::Entry(entry)),
        Ok(None) => Ok(LedgerSays::Unshown),
        Err(error) if error.code == rtdb_erase_ledger::errors::ERASE_RETIRED => Ok(LedgerSays::Retired),
        Err(error) => Err(error),
    }
}
