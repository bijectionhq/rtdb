#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ledger_step;

pub(crate) use ledger_step::LedgerSays;

/// Reads the answer of [`rtdb_erase_ledger::erase_ledger::written_entry`].
pub(crate) fn ledger_says<T>(
    read: rtdb_value::error::Result<Option<T>>,
) -> rtdb_value::error::Result<LedgerSays<T>> {
    ledger_step::ledger_answer(read, &rtdb_erase_ledger::errors::ERASE_RETIRED)
}
