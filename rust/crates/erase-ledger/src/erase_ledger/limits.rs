//! How full an erase ledger may become, and by when the units that an erase closed are removed.
//!
//! Verus area `erase_limits`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one subject costs a database that reads its chain's ledgers (`rtdb_fold_core::erasure::Held`). A row or a version stands
/// in the ledger as read, in the masks merged from the chain and, in a fork, in the masks bound to its own history. Each copy
/// is a map entry of at most 56 bytes, and the copies share one allocation of about 80 bytes that names the row's ledger
/// entries. An entry, a closed unit and an erase of the family stand in the ledger as read and in the merged masks, in entries
/// of at most 80 bytes. The nodes of a map are taken as 70 percent full, which keys without an order fill on average.
pub const SUBJECT_BYTES: u64 = 192;

/// How full `subjects` make the ledgers of a chain that new erases may fill to `limit` bytes. The limit stops a new erase
/// alone. Every read goes on above it, and so does an entry that resolves an ancestor's erase: a fork reads the ledgers of its
/// ancestors, whose erases it can neither refuse nor foresee.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq, PartialOrd, Ord))]
pub enum LedgerRoom {
    Free,
    /// Past half of the limit: the operator is told, and erases still pass.
    Filling,
    /// Past the limit: no new erase is recorded.
    Full,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn charged(subjects: nat) -> nat { if subjects * SUBJECT_BYTES <= u64::MAX { (subjects * SUBJECT_BYTES) as nat } else { u64::MAX as nat } }

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LedgerRoom {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Full <==> charged(subjects as nat) > limit,
            out is Free <==> charged(subjects as nat) <= limit / 2,
    ))]
    pub fn of(subjects: usize, limit: u64) -> Self {
        let bytes = (subjects as u64).saturating_mul(SUBJECT_BYTES);
        if bytes > limit { Self::Full } else if bytes > limit / 2 { Self::Filling } else { Self::Free }
    }
}

/// By when the units of an erase are removed. `earlier` says that its legal deadline `erase_by` runs from before the commit,
/// and `window` is the end of the whole window from the commit on, `None` past the timestamp range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= erase_by,
        out == erase_by || (earlier && window == Some(out)),
        earlier ==> (window matches Some(window) ==> out >= window),
))]
pub(super) fn removal_due(erase_by: i64, earlier: bool, window: Option<i64>) -> i64 {
    match window {
        Some(window) => if earlier && window > erase_by { window } else { erase_by },
        None => erase_by,
    }
}
