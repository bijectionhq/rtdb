//! A stage belongs to its ordinal, while a begun bound belongs to its seed.

use crate::decision_w50_step::{Failure, forgotten};
use crate::judge_w50_step::{same_stage, seed_position, timely};
use vstd::prelude::*;

verus! {

proof fn moved_index_keeps_generation(held: u32, ordinal: usize, seed: u64, position: u64)
    requires held as int != ordinal as int,
    ensures
        !same_stage(true, true, held, ordinal),
        seed_position(Some(seed), position) == seed,
{
}

proof fn retry_never_forgets_a_reservation(failure: Failure)
    requires forgotten(failure),
    ensures failure != Failure::Reservation && failure != Failure::MissingEvidence,
{
}

proof fn filtering_needs_a_ready_partition(parts: usize, ready: bool)
    requires eligible(parts, ready),
    ensures parts >= 1, ready,
{
}

proof fn erase_stays_timely(requested: Option<i64>, earlier: i64, later: i64)
    requires timely(requested, earlier), earlier <= later,
    ensures timely(requested, later),
{
}

}
