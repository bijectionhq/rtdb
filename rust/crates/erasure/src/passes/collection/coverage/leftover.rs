//! Whether a root of a lost database is left past the point where its successor starts.
//!
//! Such a root holds commits that the lost tail of the log held, and it can be their only copy. While nobody has decided about
//! the legal holds on the loss, nothing that it reads may go.
//!
//! Verus area `generation_gaps`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether one of the positions `roots` lies past `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == exists|i: int| 0 <= i < roots@.len() && end < #[trigger] roots@[i],
))]
pub(super) fn any_past(end: u64, roots: &[u64]) -> bool {
    let mut read = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            read <= roots@.len(),
            forall|i: int| 0 <= i < read ==> #[trigger] roots@[i] <= end,
        decreases roots@.len() - read,
    ))]
    while read < roots.len() {
        if roots[read] > end { return true; }
        read += 1;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::any_past;

    #[test]
    fn only_a_root_past_the_end_is_left() {
        assert!(!any_past(5, &[]) && !any_past(5, &[0, 5]));
        assert!(any_past(5, &[6]) && any_past(5, &[9, 1]) && any_past(5, &[1, 9]));
    }
}
