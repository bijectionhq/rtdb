//! Consequences of composing the production decisions.

use vstd::prelude::*;

verus! {



proof fn a_missing_head_is_an_answer_but_not_a_page()
    ensures
        reads_step::checked(reads_step::head(reads_step::Reply::<u64, u64, u64>::Head(None))) == Ok(None),
        reads_step::checked(reads_step::page(reads_step::Reply::<u64, u64, u64>::Head(None))) == Err(()),
{
}

proof fn only_one_reader_accepts_a_hold(holds: Option<u64>)
    ensures
        reads_step::checked(reads_step::holds(reads_step::Reply::<u64, u64, u64>::LossHolds(holds))) == Ok(holds),
        reads_step::checked(reads_step::head(reads_step::Reply::<u64, u64, u64>::LossHolds(holds))) == Err(()),
        reads_step::checked(reads_step::page(reads_step::Reply::<u64, u64, u64>::LossHolds(holds))) == Err(()),
{
}

proof fn repeating_a_label_preserves_the_mask(mask: u64, first: u8)
    ensures
        zone_map_step::combined(zone_map_step::combined(mask, zone_map_step::bit_at(zone_map_step::position(first))),
            zone_map_step::bit_at(zone_map_step::position(first)))
            == zone_map_step::combined(mask, zone_map_step::bit_at(zone_map_step::position(first))),
{
    let bit = zone_map_step::bit_at(zone_map_step::position(first));
    assert(((mask | bit) | bit) == (mask | bit)) by (bit_vector);
}

proof fn numeric_and_temporal_overflow_share_only_the_range_class()
    ensures
        errors_step::number(false) == errors_step::time(false),
        errors_step::number(true) != errors_step::time(false),
        errors_step::time(true) == errors_step::allocation(false),
        errors_step::json(true) != errors_step::allocation(true),
{
}

proof fn moving_keeps_the_old_floor_even_with_a_deadline_store(witness: i64, store: u64)
    ensures
        parked_floor_step::permitted(true, witness) is InForce,
        parked_floor_step::source(false, Some(store)) == Some(store),
        parked_floor_step::source(true, Some(store)) is None,
{
}

proof fn reaction_lookup_never_names_a_fired_root(slots: u64)
    ensures
        parked_floor_step::roots(slots).0 == Some(slots),
        parked_floor_step::roots(slots).1 is None,
{
}

proof fn both_enrollment_rows_have_distinct_selectors()
    ensures
        duty_step::row(0) != duty_step::row(1),
        duty_step::required(duty_step::row(0), duty_step::Missing::Enrollment) == Ok(0u32),
        duty_step::required(duty_step::row(1), duty_step::Missing::Enrollment) == Ok(1u32),
{
}

proof fn missing_address_and_bad_wake_key_stay_distinct()
    ensures duty_step::required::<u64>(None, duty_step::Missing::Address)
        != duty_step::required::<u64>(None, duty_step::Missing::WakeKey),
{
}

}
