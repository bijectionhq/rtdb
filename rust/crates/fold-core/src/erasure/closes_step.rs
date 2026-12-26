//! What masks say of a unit whose erase may have left them.
//!
//! An erase that left its ledger left its units in runs outside the memory. The masks hold the filter of those runs, and a
//! filter only says "no" for certain. So there is a third answer, and nobody can take it for a "no".
//!
//! Verus area `closed_units`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an erase of the chain closed a unit, as far as memory says.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Closes {
    Closed,
    Open,
    /// Only the runs know, or the runs that would know are not open.
    Ask,
}

/// Within one ledger the through positions determine which retired prefixes have complete coverage.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left == right),
))]
// lean-link: run_coverage = RTDB.Erase.ClosedUnits.sameCoverage
pub(super) fn same_coverage(left: u64, right: u64) -> bool {
    left == right
}

/// What a lookup may do with the open runs of one ledger.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RunLookup {
    Stale,
    Skip,
    Read,
}

/// A filter can rule out a unit only if its runs cover every retired entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Stale <==> through < retired,
        out is Skip <==> through >= retired && !admits,
        out is Read <==> through >= retired && admits,
))]
pub(super) fn run_lookup(retired: u64, through: u64, admits: bool) -> RunLookup {
    if through < retired {
        RunLookup::Stale
    } else if admits {
        RunLookup::Read
    } else {
        RunLookup::Skip
    }
}

/// Whether the runs of a ledger that retired its entries through `retired` have to be asked. `runs` are the open ones: the last
/// entry that they hold, and whether their filters admit the unit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match runs { Some((through, admits)) => through < retired || admits, None => true },
))]
// lean-link: run_coverage = RTDB.Erase.ClosedUnits.needsLookup
pub fn asks(retired: u64, runs: Option<(u64, bool)>) -> bool {
    match runs {
        Some((through, admits)) => match run_lookup(retired, through, admits) {
            RunLookup::Stale => true,
            RunLookup::Read => true,
            RunLookup::Skip => false,
        },
        None => true,
    }
}

/// The answer for a unit that memory names (`held`) or does not, where a ledger of the chain `asks` its runs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Closed <==> held,
        out is Open <==> !held && !asks,
        out is Ask <==> !held && asks,
))]
pub fn closes(held: bool, asks: bool) -> Closes {
    if held { Closes::Closed } else if asks { Closes::Ask } else { Closes::Open }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_negative_filter_cannot_cover_a_later_retirement() {
        assert!(same_coverage(u64::MAX, u64::MAX));
        assert!(!same_coverage(0, u64::MAX));
        assert!(!same_coverage(u64::MAX, 0));
        assert!(asks(u64::MAX, Some((0, false))));
        assert!(!asks(u64::MAX, Some((u64::MAX, false))));
        assert_eq!(closes(false, asks(0, None)), Closes::Ask);
        assert_eq!(closes(false, asks(1, Some((1, true)))), Closes::Ask);
        assert_eq!(closes(true, asks(1, None)), Closes::Closed);
    }
}
