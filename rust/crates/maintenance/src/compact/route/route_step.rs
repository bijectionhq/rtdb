//! Which day and which calendar period the recency of a row belongs to, and where the period after it begins.
//!
//! `verification/verus/w36_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A calendar period of whole months.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Span {
    Month,
    Quarter,
    Year,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `day` is the last one that begins before the instant `micros`.
pub open spec fn begins_before(day: int, micros: int) -> bool {
    86_400_000_000 * day < micros <= 86_400_000_000 * (day + 1)
}

/// The first month of the period that holds `month`.
pub open spec fn first(span: Span, month: int) -> int {
    match span {
        Span::Month => month,
        Span::Quarter => 3 * ((month - 1) / 3) + 1,
        Span::Year => 1,
    }
}

pub open spec fn length(span: Span) -> int {
    match span {
        Span::Month => 1,
        Span::Quarter => 3,
        Span::Year => 12,
    }
}

}

/// The last day that begins before an instant. Midnight belongs to the day that it ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures begins_before(out as int, micros as int)))]
pub(super) fn day_before(micros: i64) -> i64 {
    if micros > 0 {
        ((micros - 1) as u64 / 86_400_000_000) as i64
    } else {
        let back = (-(micros as i128)) as u64;
        -((back / 86_400_000_000) as i64) - 1
    }
}

/// How many days after a day of the week, where Monday is 1, the next Monday comes. A Monday is not its own next one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 8 - weekday))]
pub(super) fn days_to_monday(weekday: u32) -> i64 {
    8 - weekday as i64
}

/// The month that the period of `month` begins with.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures 1 <= month <= 12 ==> out == first(span, month as int)))]
pub(super) fn first_month(span: Span, month: u32) -> u32 {
    match span {
        Span::Month => month,
        Span::Quarter => {
            if month <= 3 { 1 } else if month <= 6 { 4 } else if month <= 9 { 7 } else { 10 }
        }
        Span::Year => 1,
    }
}

/// How many months a period lasts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == length(span)))]
pub(super) fn span_months(span: Span) -> i64 {
    match span {
        Span::Month => 1,
        Span::Quarter => 3,
        Span::Year => 12,
    }
}
