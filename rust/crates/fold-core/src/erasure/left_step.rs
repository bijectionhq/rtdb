//! What masks answer to "which rows did these erases name?", where they left the rows of some erases in the ledger.
//!
//! Verus area `settled_erases`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The rows that the masks hold, or an entry that the question is about and whose rows they left out. `left` is such an entry,
/// and `None` only where there is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> left is None,
        out matches Ok(rows) ==> rows == held,
        out matches Err(entry) ==> left == Some(entry),
))]
pub fn answered<L, R>(left: Option<L>, held: R) -> Result<R, L> {
    match left {
        Some(entry) => Err(entry),
        None => Ok(held),
    }
}
