//! What a job says of its next pass, and whether it rests before it.
//!
//! `verification/verus/w25_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::cadence::CadenceNews;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What ends the rest of a job.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Due {
    Pass,
    /// No pass will be due any more, and the job ends.
    Over,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Due <==> due is Pass,
        out is Over <==> due is Over,
))]
pub(super) fn news_of(due: Due) -> CadenceNews {
    match due {
        Due::Pass => CadenceNews::Due,
        Due::Over => CadenceNews::Over,
    }
}

/// Whether a rest goes before the next pass. Only the first pass can be due at once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == !*old(at_once),
        !*final(at_once),
))]
pub(super) fn rests_first(at_once: &mut bool) -> bool {
    let rests = !*at_once;
    *at_once = false;
    rests
}
