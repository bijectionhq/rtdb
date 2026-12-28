//! A stage belongs to its ordinal, while a begun bound belongs to its seed.

use crate::decision_w50_step::{Failure, forgotten};
use crate::judge_w50_step::{admits_scope, same_stage, seed_position};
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

proof fn enlarging_a_scope_preserves_root_admission(ancestor: bool, keys: usize, more: usize)
    requires admits_scope(ancestor, keys), keys <= more,
    ensures admits_scope(ancestor, more), !admits_scope(true, more), !admits_scope(ancestor, 0),
{
}

}
