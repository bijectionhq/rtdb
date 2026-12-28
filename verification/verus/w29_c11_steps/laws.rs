//! Commit proofs, move admission and parallel decision waves.

use crate::commit_proof_step::{fits, grade, left};
use crate::decisions_w29_step::{least, room, takes};
use crate::movement_w29_step::{joins, stands};
use vstd::prelude::*;

verus! {

/// The links of a proof and those inside its votes stay under one limit together.
proof fn both_paths_share_one_limit(most: usize, used: usize, links: usize)
    requires fits(links, left(most, used)),
    ensures links + used <= most,
{
}

/// Votes over the limit leave no room even for an empty path.
proof fn votes_over_the_limit_prove_nothing(most: usize, used: usize, links: usize)
    requires used > most,
    ensures !fits(links, left(most, used)),
{
}

/// A keeper quorum is claimed only from votes that reach the position, and votes never support a weaker answer.
proof fn votes_answer_as_a_quorum_or_not_at_all(shown: Option<bool>, votes: bool)
    ensures
        grade(shown, votes, 2u8, 1u8, 0u8) == Some(2u8) <==> votes && shown == Some(true),
        votes ==> grade(shown, votes, 2u8, 1u8, 0u8) is None || grade(shown, votes, 2u8, 1u8, 0u8) == Some(2u8),
{
}

/// No Move joins a pool to itself, and none fences a writer whose head names no segment.
proof fn a_move_needs_two_pools_and_a_segment(same_database: bool, same_epoch: bool, named: bool)
    ensures !joins(same_database, true), !stands(same_epoch, None, named),
{
}

/// A wave that takes a member keeps the whole pipeline within its limit.
proof fn a_wave_never_overfills_the_pipeline(most: usize, in_flight: usize, places: usize, members: usize, eligible: bool)
    requires room(most, in_flight) == Some(places), takes(members, places, eligible),
    ensures places >= least(), in_flight + members + 1 <= most,
{
}

}
