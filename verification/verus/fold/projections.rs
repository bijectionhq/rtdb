use crate::{
    cursor_decision::{ClaimDecision, Decision, expected_claim, expected_decision},
    ready::{Readiness, expected_readiness},
};
use vstd::prelude::*;

verus! {

pub open spec fn readiness_code(
    cut: u64, head: u64, linearizable: bool, sealed_mine: Option<u64>, target: u64, writer: bool,
) -> nat {
    if linearizable && head < cut {
        0
    } else if writer && sealed_mine == Some(cut) {
        1
    } else if linearizable && cut == head {
        2
    } else if cut < target {
        3
    } else {
        4
    }
}

pub open spec fn decision_code(
    cut: u64, at: u64, extends_tip: bool, matches_overlap: Option<bool>,
) -> nat {
    if at == 0 || (at <= cut && matches_overlap == Some(false)) {
        3
    } else if at <= cut {
        1
    } else if cut as int + 1 < at as int {
        2
    } else if extends_tip {
        0
    } else {
        3
    }
}

pub open spec fn claim_code(cut: u64, at: u64, extends_tip: bool, matches_overlap: Option<bool>) -> nat {
    let decision = decision_code(cut, at, true, matches_overlap);
    if decision == 0 {
        if extends_tip { 0 } else { 1 }
    } else {
        decision + 1
    }
}

pub proof fn readiness_code_commutes(
    cut: u64, head: u64, linearizable: bool, sealed_mine: Option<u64>, target: u64, writer: bool,
)
    ensures readiness_code(cut, head, linearizable, sealed_mine, target, writer) ==
        match expected_readiness(cut, head, linearizable, sealed_mine, target, writer) {
            Readiness::Regressed => 0nat,
            Readiness::Writable(_) => 1nat,
            Readiness::Fresh(_) => 2nat,
            Readiness::Replaying { .. } => 3nat,
            Readiness::AtCut(_) => 4nat,
        },
{}

pub proof fn decision_code_commutes(
    cut: u64, at: u64, extends_tip: bool, matches_overlap: Option<bool>,
)
    ensures decision_code(cut, at, extends_tip, matches_overlap) ==
        match expected_decision(cut, at, extends_tip, matches_overlap) {
            Decision::Apply => 0nat,
            Decision::Skip => 1nat,
            Decision::Gap => 2nat,
            Decision::Regressed => 3nat,
        },
{}

pub proof fn claim_code_commutes(
    cut: u64, at: u64, extends_tip: bool, matches_overlap: Option<bool>,
)
    ensures claim_code(cut, at, extends_tip, matches_overlap) ==
        match expected_claim(cut, at, extends_tip, matches_overlap) {
            ClaimDecision::Eligible => 0nat,
            ClaimDecision::Inert => 1nat,
            ClaimDecision::Duplicate => 2nat,
            ClaimDecision::Gap => 3nat,
            ClaimDecision::Regressed => 4nat,
        },
{
    decision_code_commutes(cut, at, true, matches_overlap);
}

}
