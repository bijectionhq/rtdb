//! After which relationship of a join a conjunct is tested.
//!
//! The Verus area is `typed_steps`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the conjuncts of one predicate stand, in the order in which they are written.
pub(super) struct Stages {
    /// The first stage after every join step that can fail.
    pub(super) least: usize,
    /// The stage after the whole join.
    pub(super) last: usize,
    /// An earlier conjunct can fail.
    pub(super) failing: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Stages {
    /// The stage of the next conjunct, whose columns exist from `ready` on. A conjunct that can fail and each one after it wait
    /// for the whole join, so no later conjunct hides an error of an earlier one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires ready <= old(self).last, old(self).least <= old(self).last,
        ensures
            final(self).least == old(self).least,
            final(self).last == old(self).last,
            final(self).failing == (old(self).failing || can_fail),
            ready <= out <= final(self).last,
            old(self).least <= out,
            final(self).failing ==> out == final(self).last,
            !final(self).failing ==> out == ready || out == old(self).least,
    ))]
    pub(super) fn next(&mut self, ready: usize, can_fail: bool) -> usize {
        if can_fail { self.failing = true; }
        if self.failing {
            self.last
        } else if ready < self.least {
            self.least
        } else {
            ready
        }
    }
}
