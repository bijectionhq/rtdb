//! Where the served log of an ended node may end. `verification/verus/ended_node` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// This node's seal installed the head, so the replay went right below its `base`.
/// Only an operator's statement can release a claim that the replay still found open.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if own && (!open || given_up) && base > 0 { Some((base - 1) as u64) } else { None }),
))]
pub fn covered_end(own: bool, base: u64, open: bool, given_up: bool) -> Option<u64> {
    let owed = open && !given_up;
    if own && !owed && base > 0 { Some(base - 1) } else { None }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_statement_releases_an_open_claim_but_cannot_replace_a_seal() {
        assert_eq!(covered_end(true, 1, false, false), Some(0));
        assert_eq!(covered_end(true, 9, true, false), None);
        assert_eq!(covered_end(true, 9, true, true), Some(8));
        assert_eq!(covered_end(false, 9, true, true), None);
        assert_eq!(covered_end(true, 0, true, true), None);
    }
}
