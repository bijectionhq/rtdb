//! What a fresh read does with a round that its applied prefix does not hold, and which pool a grant names.
//!
//! `verification/verus/w29_c16_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::confirm_step::{Confirm, ReadThrough, Round};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a reader does not answer at the head that a round returned.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unanswered {
    /// The database is awake, and the reader has not applied its log through the head.
    Unapplied,
    /// The database is parked at a root that the reader did not open.
    Parked,
}

/// A grant without a pool holds in each pool. `same` says whether the pool that it names is the writer's.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same == Some(false))))]
pub(super) fn names_other_pool(same: Option<bool>) -> bool {
    match same {
        Some(same) => !same,
        None => false,
    }
}

/// The position to apply the log through before the reader asks again. A parked head has no log to apply.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (*step is CatchUp && round is Hot),
        out matches Some(target) ==> target == round.head(),
))]
pub(super) fn catch_up_target(step: &Confirm, round: Round) -> Option<u64> {
    match (step, round) {
        (Confirm::CatchUp, Round::Hot { target }) => Some(target),
        _ => None,
    }
}

/// A reader answers only what was confirmed. The kind of the head says why it does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        step matches Confirm::Answer(read) ==> out == Ok::<ReadThrough, Unanswered>(read),
        !(step is Answer) ==> out is Err,
        out matches Err(why) ==> (why is Parked) == (round is Cold),
))]
pub(super) fn reader_answer(step: Confirm, round: Round) -> Result<ReadThrough, Unanswered> {
    match step {
        Confirm::Answer(read) => Ok(read),
        Confirm::CatchUp | Confirm::Uncommitted | Confirm::Superseded | Confirm::Parked => match round {
            Round::Hot { .. } => Err(Unanswered::Unapplied),
            Round::Cold { .. } => Err(Unanswered::Parked),
        },
    }
}
