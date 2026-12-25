//! Whether the evidence by which a receipt discharged a member database still stands when the erase retires.
//!
//! Verus area `standing_discharge`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a receipt archived of one member. `at` is the erase position whose job recorded it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Archived {
    Covered { through: u64 },
    Disposed { at: u64, end: u64 },
    Rewritten { at: u64 },
    Clear { at: u64 },
}

/// The strongest completed claim that names the member: a rewrite counts before a pass that found it clear.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Claim { Rewritten, Clear }

/// What the job at `at` shows of the member now.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Shown {
    pub(crate) at: u64,
    pub(crate) covered: Option<u64>,
    /// The end of its log, where its disposal settled.
    pub(crate) disposed: Option<u64>,
    pub(crate) claim: Option<Claim>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn stands(archived: Archived, shown: Shown) -> bool {
    match shown.covered {
        None => false,
        Some(covered) => match archived {
            Archived::Covered { through } => through <= covered,
            Archived::Disposed { at, end } => at == shown.at && shown.disposed == Some(end),
            Archived::Rewritten { at } => at == shown.at && shown.claim == Some(Claim::Rewritten),
            Archived::Clear { at } => at == shown.at && shown.claim is Some,
        },
    }
}

}

/// Whether the job still shows what was archived. A later pass of the job can rewrite a member that an earlier one found
/// clear. Its completed claim says as much, so the archived one stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stands(archived, shown)))]
pub(crate) fn still_stands(archived: Archived, shown: Shown) -> bool {
    let Some(covered) = shown.covered else { return false };
    match archived {
        Archived::Covered { through } => through <= covered,
        Archived::Disposed { at, end } => match shown.disposed {
            Some(settled) => at == shown.at && end == settled,
            None => false,
        },
        Archived::Rewritten { at } => match shown.claim {
            Some(Claim::Rewritten) => at == shown.at,
            Some(Claim::Clear) | None => false,
        },
        Archived::Clear { at } => match shown.claim {
            Some(Claim::Rewritten) | Some(Claim::Clear) => at == shown.at,
            None => false,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BARE: Shown = Shown { at: 12, covered: Some(9), disposed: None, claim: None };

    #[test]
    fn coverage_alone_shows_only_coverage() {
        assert!(still_stands(Archived::Covered { through: 9 }, BARE));
        assert!(!still_stands(Archived::Covered { through: 10 }, BARE));
        for archived in [Archived::Disposed { at: 12, end: 4 }, Archived::Rewritten { at: 12 }, Archived::Clear { at: 12 }] {
            assert!(!still_stands(archived, BARE), "{archived:?}");
        }
    }

    #[test]
    fn a_claim_stands_at_its_own_position_and_a_rewrite_stands_for_a_clear_one() {
        let shown = |claim| Shown { claim: Some(claim), ..BARE };
        assert!(still_stands(Archived::Clear { at: 12 }, shown(Claim::Clear)));
        assert!(still_stands(Archived::Clear { at: 12 }, shown(Claim::Rewritten)));
        assert!(still_stands(Archived::Rewritten { at: 12 }, shown(Claim::Rewritten)));
        assert!(!still_stands(Archived::Rewritten { at: 12 }, shown(Claim::Clear)));
        assert!(!still_stands(Archived::Clear { at: 13 }, shown(Claim::Clear)));
        assert!(!still_stands(Archived::Rewritten { at: 13 }, shown(Claim::Rewritten)));
        assert!(!still_stands(Archived::Clear { at: 12 }, Shown { covered: None, ..shown(Claim::Clear) }));
    }

    #[test]
    fn a_disposal_stands_at_its_position_with_its_end() {
        let shown = Shown { disposed: Some(4), ..BARE };
        assert!(still_stands(Archived::Disposed { at: 12, end: 4 }, shown));
        assert!(!still_stands(Archived::Disposed { at: 12, end: 5 }, shown));
        assert!(!still_stands(Archived::Disposed { at: 13, end: 4 }, shown));
    }
}
