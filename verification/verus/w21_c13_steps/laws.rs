//! Composition laws for the six production step modules.

use crate::{genesis_step, routing_step, sphere_step, lineage_step, request_step, memory_step};
use vstd::prelude::*;

verus! {

proof fn a_conflicting_birth_cannot_be_selected(id: bool, name: bool, access: bool, statement: bool, db: u128)
    requires !id || !name || !access || !statement,
    ensures genesis_step::selected(
        genesis_step::identifies(id, name) && genesis_step::terms(access, statement), db,
    ) is None,
{
}

proof fn only_unfinished_declarations_can_resume(db: u128, created: bool)
    ensures (genesis_step::unfinished(created, db) == Ok(db)) <==> !created,
{
}

proof fn a_retry_cannot_adopt_another_origin(birth: genesis_step::Birth, created: bool, pool: u128)
    requires genesis_step::genesis(birth),
        genesis_step::selected(genesis_step::unfinished(created, pool) is Ok, pool) is Some,
    ensures !created && !birth.provisioned && !birth.forked && !birth.successor,
        birth.same_name && birth.standalone && birth.same_access && birth.same_statement,
{
}

proof fn later_observations_cannot_revive_expired_routes(at: i64, now: i64, later: i64, ttl: i64)
    requires now <= later, !routing_step::usable(routing_step::age(now, at), ttl),
    ensures !routing_step::usable(routing_step::age(later, at), ttl),
{
}

proof fn only_the_first_lookup_can_refresh(completed: usize, next: usize)
    requires routing_step::attempt(completed), next == completed + 1,
    ensures routing_step::attempt(next) <==> (completed == 0),
{
}

proof fn reversing_the_arc_keeps_the_projection_test(zero: bool, start: bool, end: bool)
    ensures (sphere_step::projects(zero) && sphere_step::inside(start, end))
        <==> (sphere_step::projects(zero) && sphere_step::inside(end, start)),
{
}

proof fn missing_place_evidence_covers_every_matching_row(home: bool, placed: bool)
    requires lineage_step::row(home, placed),
    ensures lineage_step::reaches(None) && lineage_step::reaches(Some(home || placed)),
{
}

proof fn placed_bytes_skip_exactly_the_locality_prefix(i: int)
    ensures (0 <= i < 12) <==> (4 <= lineage_step::placed_at(i) < 16),
{
}

fn resolution_key_width(part: u64) -> (extra: usize)
    ensures 53 + extra == if part == 0 { 53int } else { 61int },
{
    request_step::resolution_suffix(request_step::resolution_part(part))
}

fn resolution_parts_are_distinct(left: u64, right: u64) -> (parts: (Option<u64>, Option<u64>))
    ensures
        (parts.0 == parts.1) <==> left == right,
        parts.0 is None <==> left == 0,
        parts.1 is None <==> right == 0,
{
    (request_step::resolution_part(left), request_step::resolution_part(right))
}

proof fn traversal_ends_exactly_after_the_last_unit(at: usize, count: usize)
    requires memory_step::slot(at as int, count) == Some(at),
    ensures (memory_step::slot(at + 1, count) is None) <==> (at + 1 == count),
{
}

proof fn restaging_keeps_the_certified_seal(source: [u8; 32], first: [u8; 32], last: [u8; 32])
    ensures memory_step::seals(memory_step::seals(source, first).0, last)
        == memory_step::seals(source, last),
{
}

}
