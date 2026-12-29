//! Composition of the production steps at storage, visibility and acknowledgement boundaries.

use crate::{kept_packets_step as packets, key_home_step as home, pool_domain_step as pool, transaction_reads_step as reads};
use vstd::prelude::*;

verus! {

proof fn the_two_registers_have_different_envelopes(pool_record: bool)
    ensures pool::envelope(pool_record) != pool::envelope(!pool_record),
{
}

proof fn recovery_uses_the_replica_region<B, K>(objects: B, primary: B, replica: B, key: K, backup: K)
    ensures home::recovery(objects, home::routed(primary, replica, key, backup)) == (objects, backup),
{
}

proof fn checking_both_buckets_cannot_make_one_name_sufficient(name: Seq<char>, versioned: Option<bool>)
    requires home::safe_bucket(versioned),
    ensures !home::separate(name, name), versioned == Some(false),
{
}

proof fn eviction_is_exactly_the_excess(limit: usize, held: usize, incoming: usize, room: usize)
    requires packets::room(limit, incoming) == Some(room),
    ensures room < held <==> held + incoming > limit,
{
}

proof fn a_pack_holds_every_position_of_a_covered_packet(start: u64, end: u64, first: u64, last: u64, at: u64)
    requires packets::holds(start, end, first), packets::holds(start, end, last), packets::holds(first, last, at),
    ensures packets::holds(start, end, at),
{
}

proof fn a_point_scan_reports_its_cursor<C, T, E>(claims: Option<C>, cursor: T)
    ensures
        reads::routed(true, claims) == reads::IntervalRead::Scan(claims),
        reads::finished::<T, E>(Ok(cursor)) == Ok(Some(cursor)),
{
}

}
