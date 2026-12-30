//! Only the exact retirement code settles an erase whose entry could not be read.

use rtdb_value::error::{Code, Result};
#[cfg(verus_keep_ghost)]
use rtdb_value::error::one_code;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the ledger says of the erase that a follow-up belongs to.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum LedgerSays<T> {
    Entry(T),
    /// The ledger that was read shows no such erase. That proves nothing about what the erase owes.
    Unshown,
    /// The erase was settled in whole, so it owes nothing more.
    Retired,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    read matches Ok(Some(entry)) ==> out == Ok(LedgerSays::Entry(entry)),
    read == Ok(None) ==> out == Ok(LedgerSays::Unshown),
    read matches Err(error) ==> if one_code(error.code, *retired) {
        out == Ok(LedgerSays::Retired)
    } else {
        out == Err(error)
    },
))]
pub(crate) fn ledger_answer<T>(read: Result<Option<T>>, retired: &Code) -> Result<LedgerSays<T>> {
    match read {
        Ok(Some(entry)) => Ok(LedgerSays::Entry(entry)),
        Ok(None) => Ok(LedgerSays::Unshown),
        Err(error) => {
            if error.code.is(retired) { Ok(LedgerSays::Retired) } else { Err(error) }
        }
    }
}
