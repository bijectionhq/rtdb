//! Which live range a feed page reads next, and when it has read them all.
//!
//! A page has caught up only where no live range is left that did not report its end, however the ranges split, merged or
//! moved while the page was read. `verification/verus/whole_walk` mounts this file.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The first of `count` ranges that `ended` does not hold of. `None` says that it holds of every one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|at: usize| at < count ==> #[trigger] ended.requires((at,)),
    ensures match out {
        Some(open) => open < count && ended.ensures((open,), false)
            && forall|at: usize| at < open ==> #[trigger] ended.ensures((at,), true),
        None => forall|at: usize| at < count ==> #[trigger] ended.ensures((at,), true),
    },
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
pub(crate) fn first_open<F: Fn(usize) -> bool>(count: usize, ended: F) -> Option<usize> {
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= count,
            forall|slot: usize| slot < count ==> #[trigger] ended.requires((slot,)),
            forall|slot: usize| slot < at ==> #[trigger] ended.ensures((slot,), true),
        decreases count - at,
    ))]
    while at < count {
        if !ended(at) { return Some(at); }
        at += 1;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::first_open;

    #[test]
    fn a_page_goes_on_until_every_range_reported_its_end() {
        let ended = [true, false, true, false];
        assert_eq!(first_open(4, |at| ended[at]), Some(1));
        assert_eq!(first_open(4, |at| at != 3), Some(3), "the last range counts too");
        assert_eq!(first_open(4, |_| true), None);
        assert_eq!(first_open(0, |_| false), None);
    }
}
