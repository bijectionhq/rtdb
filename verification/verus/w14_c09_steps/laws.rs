//! Composition across subscription, value, admission, record message, SQL statement and keyed lane decisions.

use crate::{admission_step, family_step, lanes_step, subscription_step, transaction_sql_step, value_step};
use crate::physical::{DateUnit, PhysicalDate, encode};
use vstd::prelude::*;

verus! {

proof fn funded_sizes_agree(first: Option<usize>, second: Option<usize>, total: int)
    requires value_step::funded(first, total), value_step::funded(second, total),
    ensures first == second,
{
}

proof fn retained_events_cover_their_slots(bytes: usize, encoded: usize, capacity: usize, entry: usize)
    requires value_step::funded(Some(bytes), capacity as int * entry as int),
    ensures
        subscription_step::charge(encoded, capacity, entry) >= bytes,
        encoded > 0 ==> subscription_step::charge(encoded, capacity, entry) > bytes,
{
}

proof fn null_components_have_one_size(len: usize, absent: usize, present: usize)
    ensures value_step::packed(len, len, absent, present) == len as int * absent as int,
{
    assert((len - len) * present as int == 0) by (nonlinear_arith);
}

proof fn one_day_holds_a_time(first: i64, second: i64, millis: i64)
    requires value_step::day_holds(first, millis), value_step::day_holds(second, millis),
    ensures first == second,
{
}

/// Date64 covers every Date32 day, and the UTC reader recovers the original day in either epoch.
fn stored_calendar_day(days: i64) {
    let narrow = encode(days, DateUnit::Day);
    let wide = encode(days, DateUnit::Millisecond);
    assert(narrow is Some ==> wide is Some);
    if let Some(PhysicalDate::Day(value)) = narrow {
        assert(value == days);
    }
    if let Some(PhysicalDate::Millisecond(value)) = wide {
        let day = value_step::utc_day(value);
        assert(day == days);
    }
}

proof fn successor_is_another_key(start: Seq<u8>, at: int, end: Seq<u8>)
    requires subscription_step::succeeds(start, at, end),
    ensures end != start, end.len() <= start.len(), end[at] > start[at],
{
}

proof fn narrower_numbers_fit_wider_types(out: Option<int>, value: int)
    requires family_step::narrowed(out, value, i8::MIN as int, i8::MAX as int), out is Some,
    ensures family_step::narrowed(out, value, i16::MIN as int, i16::MAX as int),
{
}

proof fn stored_nulls_name_what_absent_ones_leave_out(cell: transaction_sql_step::CellState)
    requires
        transaction_sql_step::named(cell, transaction_sql_step::RecordNulls::Stored)
            != transaction_sql_step::named(cell, transaction_sql_step::RecordNulls::Absent),
    ensures
        cell is Null,
        transaction_sql_step::named(cell, transaction_sql_step::RecordNulls::Unstated) is None,
{
}

proof fn admission_needs_both_checks<E>(checked: Result<(), E>, passes: bool)
    ensures
        admission_step::gated(checked, passes) is Ok <==> (checked is Ok && passes),
        checked matches Err(refused) ==> admission_step::gated(checked, passes) == Err::<(), Option<E>>(Some(refused)),
{
}

proof fn finished_search_stays_finished(held: Option<u64>, after: u64, floor: u64)
    requires !lanes_step::above(held, floor),
    ensures !lanes_step::above(Some(lanes_step::lowest(held, after)), floor),
{
}

proof fn hold_ignores_the_order_of_lanes(held: Option<u64>, first: u64, second: u64)
    ensures
        lanes_step::lowest(Some(lanes_step::lowest(held, first)), second)
            == lanes_step::lowest(Some(lanes_step::lowest(held, second)), first),
{
}

fn single_record_names_each_defined_field(null: bool, records: usize)
    requires records <= 1,
{
    let nulls = transaction_sql_step::unmarked_nulls(records);
    let cell = transaction_sql_step::stored_cell(null);
    let said = transaction_sql_step::field_named(cell, nulls);
    assert(said == Some(true));
}

fn hold_at_the_floor_ends_the_search(held: Option<u64>, floor: u64, waiting: usize) {
    let lowest = lanes_step::lower_hold(held, floor);
    let above = lanes_step::above_floor(Some(lowest), floor);
    let more = lanes_step::search_on(above, waiting);
    assert(!more);
}

fn date_round_trip(millisecond: bool, day: i32, millis: i32)
    requires day != millis,
{
    let code = family_step::date_code(millisecond, day, millis);
    let said = family_step::date_said(code, day, millis);
    assert(said == Some(millisecond));
}

fn started_lane_of_a_waiting_place(stored: Option<u64>, pending: bool) {
    let waits = lanes_step::waits_here(pending, Some(true));
    let start = lanes_step::lane_start(stored, waits);
    assert((start is Lost) <==> (pending && stored is None));
}

} // verus!
