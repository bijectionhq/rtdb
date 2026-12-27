//! After which relationship of a join a conjunct is tested.
//!
//! The Verus area is `typed_steps`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a conjunct can stand.
pub(super) struct Stages {
    /// The first stage after every join step that can fail.
    pub(super) least: usize,
    /// The stage after the whole join.
    pub(super) last: usize,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Stages {
    /// The stage of a conjunct whose columns exist from `ready` on. One that can fail waits for the whole join: a later step can
    /// leave its tuple out, and a conjunct that is not true lets its failure go. Those that wait are tested as one condition.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires ready <= self.last, self.least <= self.last,
        ensures
            ready <= out <= self.last,
            self.least <= out,
            can_fail ==> out == self.last,
            !can_fail ==> out == ready || out == self.least,
    ))]
    pub(super) fn next(&self, ready: usize, can_fail: bool) -> usize {
        if can_fail {
            self.last
        } else if ready < self.least {
            self.least
        } else {
            ready
        }
    }
}
