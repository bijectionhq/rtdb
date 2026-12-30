//! When the opening of an operator starts a node of the analysis.
//!
//! `verification/verus/w41_c07_steps` mounts this file and `rust/crates/query` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// An operator that reports for itself has one node, and only where somebody asked for evidence.
pub(super) open spec fn starts(held: bool, reports: bool, evidence: bool) -> bool { !held && reports && evidence }

}

/// Whether an operator starts a node of its own. A plan that is analyzed has `held` one for it already.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> starts(held, reports, evidence)))]
pub(super) fn starts_node(held: bool, reports: bool, evidence: bool) -> bool {
    !held && reports && evidence
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_reporting_operator_without_a_node_starts_one() {
        assert!(starts_node(false, true, true));
        assert!(!starts_node(true, true, true) && !starts_node(false, false, true) && !starts_node(false, true, false));
    }
}
