//! A retry may skip an owed packet only when the archive accounts for every record in it.

use crate::kept_packets_step::{archive_frontier, covered, holds, needs_index, owed_through, retain_commit};
use vstd::prelude::*;

verus! {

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
