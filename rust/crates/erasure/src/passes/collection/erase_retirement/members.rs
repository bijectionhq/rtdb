//! What the review closes at each database of the family before the entry of an erase may leave the ledger.
//!
//! A new fork takes the rows of its parent up to its cut, and it learns of an erase from the ledger of the issuer. So once the
//! entry has left, no fork may be born at or below the last version that its parent shares with the issuer up to the erase.
//!
//! Verus area `retired_members`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What becomes of new forks of one database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Closing {
    /// None is born below this version any more.
    Fence(u64),
    /// Its disposal is settled, so none is born at all.
    Gone,
    /// It shares no known version with the issuer and has not ended, so nothing says which of its forks are free of the erase.
    Waits,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a fork at `cut` can still be born.
pub(super) open spec fn admits(closing: Closing, cut: u64) -> bool {
    match closing { Closing::Fence(floor) => cut >= floor, Closing::Gone => false, Closing::Waits => true }
}

}

/// The last version that a database shares with the issuer up to the erase. It shares `through` with a database that shares
/// `held` with the issuer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= through && out <= held,
    out == through || out == held,
))]
pub(super) fn shared(through: u64, held: u64) -> u64 { if through < held { through } else { held } }

/// What the review does at a database that shares the versions through `shared` with the issuer, `None` where it shares none that
/// is known. No history has the last number, so a floor there refuses every fork.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Closing::Fence(floor) => shared matches Some(through) && floor == (if through < u64::MAX { through + 1 } else { through as int }),
    Closing::Gone => shared is None && ended,
    Closing::Waits => shared is None && !ended,
}))]
pub(super) fn closing(shared: Option<u64>, ended: bool) -> Closing {
    match shared {
        Some(through) => Closing::Fence(if through < u64::MAX { through + 1 } else { through }),
        None => if ended { Closing::Gone } else { Closing::Waits },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fork_off_a_shared_prefix_is_fenced_and_later_history_stays_free() {
        assert_eq!(closing(Some(shared(5, 9)), false), Closing::Fence(6));
        assert_eq!(closing(Some(shared(12, 9)), true), Closing::Fence(10));
        assert_eq!(closing(None, true), Closing::Gone);
        assert_eq!(closing(None, false), Closing::Waits);
    }
}
