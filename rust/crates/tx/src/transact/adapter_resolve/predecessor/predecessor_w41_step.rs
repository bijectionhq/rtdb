//! Which blocks of an instant series an edit is judged against.
//!
//! `verification/verus/w41_c07_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A block that a later commit wrote says nothing of the labels that stand at the cut.
pub(super) open spec fn asked(created: u64, through: u64, overlaps: bool) -> bool { created <= through && overlaps }

}

/// Whether the samples of a block can refuse an edit at the cut `through`: it stood by then, and its time `overlaps` the edit's.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> asked(created, through, overlaps)))]
pub(super) fn is_asked(created: u64, through: u64, overlaps: bool) -> bool {
    created <= through && overlaps
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_block_counts_from_the_commit_that_wrote_it() {
        assert!(is_asked(4, 4, true) && is_asked(3, 4, true));
        assert!(!is_asked(5, 4, true) && !is_asked(3, 4, false));
    }
}
