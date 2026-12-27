//! What the staging of one group added, and whether its time counts.
//!
//! `verification/verus/w41_c07_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What was added between two readings. A lower second reading added nothing.
pub(super) open spec fn growth(before: int, after: int) -> int {
    if after > before { after - before } else { 0 }
}

/// A decision without a staged write says nothing of the time that a write takes.
pub(super) open spec fn counts(added: int) -> bool { added > 0 }

}

/// The unpublished bytes that a group added. A landing in between can lower them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == growth(before as int, after as int)))]
pub(super) fn grown(before: u64, after: u64) -> u64 {
    if after > before { after - before } else { 0 }
}

/// How many writes a group staged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == growth(before as int, after as int)))]
pub(super) fn staged_more(before: usize, after: usize) -> usize {
    if after > before { after - before } else { 0 }
}

/// Whether the time of the decision is a sample of what one operation costs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> counts(added as int)))]
pub(super) fn samples_decision(added: usize) -> bool {
    added > 0
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_group_that_adds_nothing_is_no_sample() {
        assert_eq!((grown(3, 10), grown(10, 3), grown(4, 4)), (7, 0, 0));
        assert!(samples_decision(staged_more(1, 2)));
        assert!(!samples_decision(staged_more(2, 2)) && !samples_decision(staged_more(2, 1)));
    }
}
