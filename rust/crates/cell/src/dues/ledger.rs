#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the ledger says of the erase that a follow-up belongs to.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum LedgerSays<T> {
    Entry(T),
    /// The ledger that was read shows no such erase. That proves nothing about what the erase owes.
    Unshown,
    /// The erase was settled in whole, so it owes nothing more.
    Retired,
}

/// Reads the answer of [`rtdb_erase_ledger::erase_ledger::written_entry`].
pub(crate) fn ledger_says<T>(
    read: rtdb_value::error::Result<Option<T>>,
) -> rtdb_value::error::Result<LedgerSays<T>> {
    ledger_answer(read.map_err(|error| {
        let retired = error.code == rtdb_erase_ledger::errors::ERASE_RETIRED;
        (error, retired)
    }))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    read matches Ok(Some(entry)) ==> out == Ok(LedgerSays::Entry(entry)),
    read == Ok(None) ==> out == Ok(LedgerSays::Unshown),
    read matches Err((error, retired)) ==> if retired {
        out == Ok(LedgerSays::Retired)
    } else {
        out == Err(error)
    },
))]
fn ledger_answer<T, E>(read: Result<Option<T>, (E, bool)>) -> Result<LedgerSays<T>, E> {
    match read {
        Ok(Some(entry)) => Ok(LedgerSays::Entry(entry)),
        Ok(None) => Ok(LedgerSays::Unshown),
        Err((_, true)) => Ok(LedgerSays::Retired),
        Err((error, false)) => Err(error),
    }
}
