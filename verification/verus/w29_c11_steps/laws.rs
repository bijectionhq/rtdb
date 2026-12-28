//! Commit proofs, move admission and parallel decision waves.

use crate::commit_proof_step::{fits, left, packet};
use crate::decisions_w29_step::{least, room, takes};
use crate::field::{a_take_splits, be_number, taken};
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

/// An append proof is its length, its genesis, its seal and its votes, one behind the other, and no byte is passed over.
proof fn a_packet_is_read_to_its_last_byte(bytes: Seq<u8>, width: int)
    ensures packet(bytes, width) matches Some((genesis, seal, votes)) ==>
        bytes == bytes.take(4) + genesis + seal + votes && seal.len() == width,
{
    if let Some((length, behind)) = taken(bytes, 4) {
        a_take_splits(bytes, 4);
        if let Some((genesis, rest)) = taken(behind, be_number(length) as int) {
            a_take_splits(behind, be_number(length) as int);
            a_take_splits(rest, width);
            if let Some((seal, votes)) = taken(rest, width) {
                assert(bytes =~= length + genesis + seal + votes);
            }
        }
    }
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
