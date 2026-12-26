//! Composition of the production steps at their callers' boundaries.

use vstd::prelude::*;

verus! {

proof fn a_published_identity_is_reused(id: u128, saved: u128)
    requires zone_peers_step::publication::<u128, ()>(id, Ok(())) == Ok(saved),
    ensures zone_peers_step::recovery(Some(Some(saved))) == zone_peers_step::Lifetime::Reuse(id),
{
}


proof fn the_fallback_follows_every_registered_key(keys: usize, count: usize)
    requires incidents_step::slots(keys) == Some(count),
    ensures count > 0, incidents_step::last(count) == keys,
{
}

proof fn registration_overhead_is_part_of_the_charge(count: usize, size: usize, bytes: usize, total: usize)
    requires
        incidents_step::storage(count, size) == Some(bytes),
        incidents_step::charged(bytes) == Some(total),
    ensures total == count * size + 256,
{
}

proof fn each_wall_reading_keeps_its_label(names: (u8, u8), gap: (i64, i64))
    ensures keeper_premises_step::ordered(
        keeper_premises_step::reading(true, names, gap),
        keeper_premises_step::reading(false, names, gap),
    ) == seq![(names.0, gap.0), (names.1, gap.1)],
{
}

proof fn a_bad_cell_is_never_an_immutable_key(same: bool)
    ensures
        declared_key_step::evidence(declared_key_step::accepted(same, false))
            == Err(declared_key_step::Violation::Invalid(declared_key_step::Invalid::Cell)),
        declared_key_step::evidence(declared_key_step::accepted(same, true)) == Ok(()) <==> same,
{
}



}
