use crate::ready::{Readiness, expected_readiness};
use vstd::prelude::*;

verus! {

// lean-link: fold = RTDB.Recovery.Readiness.readiness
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

}
