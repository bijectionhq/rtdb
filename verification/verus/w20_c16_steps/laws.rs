//! Laws for composing the decisions made at the six call sites.

use vstd::prelude::*;

verus! {


proof fn taking_a_resolved_batch_cannot_emit_twice<T>(rows: T)
    ensures scan_parts_step::emitted(Some(rows)),
        !scan_parts_step::emitted(None::<T>),
{
}

proof fn one_more_part_prevents_exhaustion(count: usize)
    requires count < usize::MAX,
    ensures !scan_parts_step::drained((count + 1) as usize),
{
}

proof fn a_larger_cache_preserves_headroom(small: u64, large: u64, used: u64)
    requires small <= large,
    ensures resources_step::available(small, used) <= resources_step::available(large, used),
{
}

proof fn sampling_time_never_goes_back(first: u128, second: u128)
    requires first <= second,
    ensures resources_step::clock(first) <= resources_step::clock(second),
{
}

proof fn an_unbounded_patch_is_not_empty()
    ensures dml_step::bound(true) < dml_step::bound(false),
{
}

proof fn a_cast_cannot_hide_clock_arguments(arity: usize, zoned: bool, precision: bool)
    requires arity > 0,
    ensures !dml_step::transparent(zoned, precision, dml_step::clock_call(true, arity)),
{
}

proof fn a_live_endpoint_preempts_its_static_copy(eligible: bool, seen: bool)
    requires runtime_step::include_uri(eligible, seen),
    ensures !runtime_step::include_uri(true, seen || eligible),
{
}

proof fn a_recorded_failure_is_final(interrupted: bool)
    ensures !runtime_step::records_failure(true, interrupted),
{
}

proof fn schema_search_can_group_fallbacks(explicit: Option<i32>, system: Option<i32>, public_oid: Option<i32>)
    ensures pg_catalog_step::preferred(explicit, pg_catalog_step::preferred(system, public_oid))
        == pg_catalog_step::preferred(pg_catalog_step::preferred(explicit, system), public_oid),
{
}

proof fn a_visible_system_relation_wins(system: i32, public_oid: Option<i32>)
    ensures pg_catalog_step::preferred(Some(system), public_oid) == Some(system),
        pg_catalog_step::visible(true, public_oid is Some),
{
}

}
