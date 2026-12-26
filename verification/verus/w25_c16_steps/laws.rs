//! Composition across observations, transitions and the values disclosed by callers.

use crate::{
    admission_step as admission, continuation_step::{self as page, Event},
    held_units_step as units, parking_step as park, pool_relay_step as relay, verified_step as cut,
};
use vstd::prelude::*;

verus! {

proof fn busy_erase_has_the_same_cause_as_overtaking<T>(erase: T, retire: T, restore: T, stale: T)
    ensures
        page::cause(Event::Busy(true), erase, retire, restore, stale)
            == page::cause(Event::Erase, erase, retire, restore, stale),
        page::cause(Event::Busy(false), erase, retire, restore, stale) is None,
{
}

proof fn only_erasure_maps_to_the_erase_cause(event: Event)
    ensures page::cause(event, 1u8, 2u8, 3u8, 4u8) == Some(1u8) <==> page::erased(event),
{
}

proof fn a_replacement_or_missing_seat_cannot_be_parked(held: Option<bool>)
    requires held != Some(true),
    ensures !park::selected(held),
{
}

proof fn releasing_a_failed_park_requires_a_fresh_unserved_seat(failed: bool, unserved: bool)
    ensures park::relinquish(if failed { Some(unserved) } else { None })
        <==> (failed && !park::served(unserved)),
{
}

proof fn quarantine_stops_both_admission_and_park(database: u128, quarantined: bool)
    ensures park::may_read(quarantined) <==> (admission::blocked(quarantined, database) is None),
{
}

proof fn fresh_admission_can_read_the_standing(database: u128)
    ensures
        admission::blocked(admission::fresh().1, database) is None,
        park::may_read(admission::fresh().1),
        admission::fresh().0 == 0,
{
}

proof fn every_issued_position_is_contiguous(before: u64, position: u64)
    ensures cut::next(before) == Some(position) <==> cut::adjacent(before, position),
{
}

proof fn an_insertion_point_never_pairs_with_a_live_bucket(slot: usize, end: Option<i64>)
    ensures cut::paired(cut::selected(Err(slot)), end) is None,
{
}

proof fn two_misses_charge_one_row_even_when_the_sample_is_full(rows: u64, limit: usize)
    ensures
        units::destination(false, limit, limit) is None,
        units::destination(true, limit, limit) == Some(true),
        units::counted(rows, units::affected(units::affected(false, true), true)) == rows + 1,
{
}

proof fn the_order_of_units_does_not_change_the_row_charge(rows: u64, a: bool, b: bool)
    ensures units::counted(rows, units::affected(a, b)) == units::counted(rows, units::affected(b, a)),
{
}

proof fn an_owner_feed_cannot_name_a_family_route(
    path: Seq<u8>, feeds: (Seq<u8>, Seq<u8>), private: (Seq<u8>, Seq<u8>), exchanges: (Seq<u8>, Seq<u8>),
)
    requires relay::separate(feeds, private), relay::separate(feeds, exchanges), relay::member(path, feeds),
    ensures !relay::member(path, private), !relay::member(path, exchanges),
{
}

proof fn separation_is_symmetric(a: (Seq<u8>, Seq<u8>), b: (Seq<u8>, Seq<u8>))
    ensures relay::separate(a, b) <==> relay::separate(b, a),
{
}

}
