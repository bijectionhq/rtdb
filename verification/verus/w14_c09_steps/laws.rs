//! Composition across subscription, value, admission, record message, SQL statement and keyed lane decisions.

use crate::{admission_step, family_step, subscription_step, transaction_sql_step, value_step};
use crate::civil_date::CivilDate;
use crate::physical::{CalendarDate, DateUnit, PhysicalDate, encode};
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

/// CalendarValue passes the stored day and requested unit to the physical encoder.
fn requested_calendar_storage(civil: CivilDate, unit: DateUnit) {
    let date = CalendarDate::new(civil, unit);
    let stored = encode(date.date().epoch_day(), date.unit());
    let ghost days = civil.day_spec();
    match unit {
        DateUnit::Day => {
            assert((stored is Some) <==> (i32::MIN <= days <= i32::MAX));
            assert(stored matches Some(value) ==> value == PhysicalDate::Day(days as i32));
        },
        DateUnit::Millisecond => {
            let ghost millis = days * 86_400_000;
            assert((stored is Some) <==> (i64::MIN <= millis <= i64::MAX));
            assert(stored matches Some(value) ==> value == PhysicalDate::Millisecond(millis as i64));
        },
    }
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

fn single_record_names_each_defined_field(null: bool, records: usize)
    requires records <= 1,
{
    let nulls = transaction_sql_step::unmarked_nulls(records);
    let cell = transaction_sql_step::stored_cell(null);
    let said = transaction_sql_step::field_named(cell, nulls);
    assert(said == Some(true));
}

fn date_round_trip(millisecond: bool, day: i32, millis: i32)
    requires day != millis,
{
    let code = family_step::date_code(millisecond, day, millis);
    let said = family_step::date_said(code, day, millis);
    assert(said == Some(millisecond));
}

} // verus!
