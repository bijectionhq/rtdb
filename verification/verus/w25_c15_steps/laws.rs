//! Consequences of composing the production decisions.

use crate::{wakeup_step, errors_step, lex, limits, parked_floor_step, range, reads_step, zone_map_step};
use vstd::prelude::*;

verus! {

fn raw_overflow_wins_even_with_two_bounds(index: usize, lower: &[u8], upper: &[u8]) -> (out: range::Check)
    requires index + lower@.len() + upper@.len() > 1024,
    ensures out is Coarsen,
{
    range::range_check(index, Some(lower), Some(upper))
}

fn unbounded_range_still_needs_measurement(index: usize, encoded: usize)
    requires index <= 1024,
{
    let check = range::range_check(index, None, None);
    assert(check is Measure);
    let too_large = range::encoded_too_large(Some(encoded));
    assert(too_large == (encoded > 1024));
}

fn equal_bounds_survive_but_reversed_bounds_do_not(index: usize, lower: &[u8], upper: &[u8])
    requires index + lower@.len() + upper@.len() <= 1024,
{
    let check = range::range_check(index, Some(lower), Some(upper));
    assert((check is Coarsen) == lex::precedes(upper@, lower@));
    proof {
        if lower@ == upper@ {
            lex::before_is_precedes(upper@, lower@);
            lex::order(upper@, lower@);
            assert(check is Measure);
        }
    }
}

fn a_missing_measurement_never_certifies_the_final_footprint() {
    let oversized = range::encoded_too_large(None);
    let fits = limits::footprint_fits(None);
    assert(!oversized && !fits);
}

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
        wakeup_step::row(0) != wakeup_step::row(1),
        wakeup_step::required(wakeup_step::row(0), wakeup_step::Missing::Enrollment) == Ok(0u32),
        wakeup_step::required(wakeup_step::row(1), wakeup_step::Missing::Enrollment) == Ok(1u32),
{
}

proof fn missing_address_and_bad_wake_key_stay_distinct()
    ensures wakeup_step::required::<u64>(None, wakeup_step::Missing::Address)
        != wakeup_step::required::<u64>(None, wakeup_step::Missing::WakeKey),
{
}

}
