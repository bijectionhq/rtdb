//! Who sweeps the expired receipts, and what a new sweeper goes on with. Verus area `sweep_tenure`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The tenure that a claim writes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Tenure {
    pub(crate) epoch: u64,
    /// Whether the place and the end of the sweep before it still count.
    pub(crate) goes_on: bool,
}

/// The tenure after the one that stands. What another authority swept says nothing, so the sweep begins again. `None` where
/// no number is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> held == Some(u64::MAX),
    out matches Some(next) ==> next.epoch == (match held { Some(epoch) => epoch as int, None => 0 }) + 1,
    out matches Some(next) ==> next.goes_on == same_authority,
))]
pub(crate) fn next_tenure(held: Option<u64>, same_authority: bool) -> Option<Tenure> {
    let epoch = match held { Some(epoch) => epoch, None => 0 };
    if epoch == u64::MAX { None } else { Some(Tenure { epoch: epoch + 1, goes_on: same_authority }) }
}

/// Whether nothing is left to sweep up to `through`: no pass is under way, and this authority swept that far.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !passing && same_authority && (swept matches Some(done) && done >= through),
))]
pub(crate) fn is_swept(passing: bool, same_authority: bool, swept: Option<i64>, through: i64) -> bool {
    match swept {
        Some(done) => !passing && same_authority && done >= through,
        None => false,
    }
}

/// Whether a pass that reached its end is followed by another at once: it left a row unjudged, or its bound was passed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> unjudged || through > bound))]
pub(crate) fn sweeps_again(unjudged: bool, bound: i64, through: i64) -> bool {
    unjudged || through > bound
}
