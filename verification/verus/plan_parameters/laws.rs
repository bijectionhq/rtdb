use crate::parameter_step::{Input, bind_value, covers_slots};
use crate::patch_step::{DateLiteral, date_literal, timestamp_parts};
use vstd::prelude::*;

verus! {

/// Every value past the last declared slot survives binding, including an explicit absence.
fn untyped_tail<T>(slots: usize, values: usize, index: usize, input: Input<T>, null: T) -> (out: Option<T>)
    requires slots <= index < values,
    ensures out == match input {
        Input::Nullish(v) => Some(v),
        Input::Temporal(v) => Some(v),
        Input::Other(v) => Some(v),
    },
{
    if covers_slots(slots, values) { bind_value(None, input, null) } else { None }
}

/// A wide date admitted as milliseconds still splits at midnight of the original day.
fn wide_dates_start_at_midnight(day: i64) -> (out: Option<(i64, u32)>)
    ensures
        out is Some <==> (!(i32::MIN <= day <= i32::MAX)
            && i64::MIN <= day * 86_400_000 <= i64::MAX),
        out matches Some(parts) ==> parts.0 == day * 86_400 && parts.1 == 0,
{
    match date_literal(day, 86_400_000) {
        Some(DateLiteral::Millis(ticks)) => timestamp_parts((ticks as i128) * 1_000_000),
        _ => None,
    }
}

}
