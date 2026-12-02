#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum Decision {
    Apply,
    Skip,
    Gap,
    Regressed,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum ClaimDecision {
    Eligible,
    Inert,
    Duplicate,
    Gap,
    Regressed,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn expected_decision(cut: u64, at: u64, extends_tip: bool, matches_overlap: Option<bool>)
    -> Decision {
    if at == 0 || (at <= cut && matches_overlap == Some(false)) {
        Decision::Regressed
    } else if at <= cut {
        Decision::Skip
    } else if cut as int + 1 < at as int {
        Decision::Gap
    } else if extends_tip {
        Decision::Apply
    } else {
        Decision::Regressed
    }
}

pub open spec fn expected_claim(cut: u64, at: u64, extends_tip: bool, matches_overlap: Option<bool>)
    -> ClaimDecision {
    match expected_decision(cut, at, true, matches_overlap) {
        Decision::Apply => if extends_tip { ClaimDecision::Eligible } else { ClaimDecision::Inert },
        Decision::Skip => ClaimDecision::Duplicate,
        Decision::Gap => ClaimDecision::Gap,
        Decision::Regressed => ClaimDecision::Regressed,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == expected_decision(cut, at, extends_tip, matches_overlap),
))]
pub fn classify(cut: u64, at: u64, extends_tip: bool, matches_overlap: Option<bool>) -> Decision {
    if at == 0 {
        return Decision::Regressed;
    }

    if at <= cut {
        return match matches_overlap {
            Some(false) => Decision::Regressed,
            _ => Decision::Skip,
        };
    }

    if at - cut > 1 {
        return Decision::Gap;
    }

    if extends_tip {
        Decision::Apply
    } else {
        Decision::Regressed
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == expected_claim(cut, at, extends_tip, matches_overlap),
))]
pub fn classify_claim(
    cut: u64,
    at: u64,
    extends_tip: bool,
    matches_overlap: Option<bool>,
) -> ClaimDecision {
    match classify(cut, at, true, matches_overlap) {
        Decision::Apply if extends_tip => ClaimDecision::Eligible,
        Decision::Apply => ClaimDecision::Inert,
        Decision::Skip => ClaimDecision::Duplicate,
        Decision::Gap => ClaimDecision::Gap,
        Decision::Regressed => ClaimDecision::Regressed,
    }
}
