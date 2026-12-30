//! A retry may skip an owed packet only when the archive accounts for every record in it.

use crate::kept_packets_step::{
    archive_frontier, covered, evict, frame_position, holds, needs_index, owed_through, record_count,
    remaining, retain_commit,
};
use vstd::prelude::*;

verus! {

fn counted_frames_map_to_packet_positions(first: u64, last: u64, index: usize) -> (at: Option<u64>)
    requires first <= last, last - first < u64::MAX,
    ensures
        at.is_some() <==> first as int + index as int <= last,
        at matches Some(position) ==> holds(first, last, position) && position - first == index as int,
{
    if (index as u64) < record_count(first, last) {
        Some(frame_position(first, index))
    } else {
        None
    }
}

fn eviction_is_needed_only_for_a_combined_excess(limit: usize, incoming: usize, held: usize) -> (decision: Option<bool>)
    ensures
        decision.is_none() <==> incoming > limit,
        decision matches Some(remove) ==> (remove <==> held as int + incoming as int > limit),
{
    match remaining(limit, incoming) {
        None => None,
        Some(available) => Some(evict(held, available)),
    }
}

fn a_skipped_packet_is_accounted_for(
    first: u64, last: u64, retired: u64, start: u64, end: u64, at: Ghost<u64>,
) -> (needed: bool)
    requires first <= at@ <= last,
    ensures !needed ==> at@ <= retired || holds(start, end, at@),
{
    needs_index(last, retired, covered(first, last, start, end))
}

fn eviction_preserves_an_owed_proof(last: u64, archived: u64, through: u64) -> (kept: bool)
    ensures archived < last <= through ==> kept,
{
    owed_through(last, archived, through) && retain_commit(false, last, archived)
}

fn publication_discharges_the_packet(last: u64, archived: u64, through: u64) -> (owed: bool)
    ensures !owed,
{
    owed_through(last, archive_frontier(archived, last), through)
}

}
