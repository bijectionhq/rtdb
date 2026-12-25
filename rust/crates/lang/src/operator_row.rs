//! `left op right` over the values of one row.
//!
//! [`compute`] reads the kinds of two values, asks the table of [`crate::operator_type`] and computes whole numbers,
//! durations and intervals itself. What it gives has the kind that the table gives and is the exact result; a result that
//! its type is too short for is refused and never cut. Floats, decimals, moved timestamps and the days between two dates it
//! leaves to its caller, with the type to give. [`quotient_column`] names the column that `/` and `%` fill directly.
//! `verification/verus/operator_row` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::column_type::ColumnKind;
use rtdb_value::coercion::Width;
use rtdb_value::division::{self, quotient, remainder};
use rtdb_value::held::Held;
use rtdb_value::logical::TimeUnit;

use crate::common_type::Number;
use crate::integer_result::{common_width, result_width};
use crate::operator_type::{Arithmetic, Computation, Kind, Operator, Span, operator_of};

#[cfg(verus_keep_ghost)]
use crate::operator_type::{number_result, result, takes};
#[cfg(verus_keep_ghost)]
use rtdb_value::coercion::{fits, most};
#[cfg(verus_keep_ghost)]
use rtdb_value::division::{quotient_of, remainder_of, size};
#[cfg(verus_keep_ghost)]
use rtdb_value::held::{Shown, shown};
#[cfg(verus_keep_ghost)]
use rtdb_value::logical::units;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A value that an operator of a row computed.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Computed {
    Integer { width: Width, value: i64 },
    Duration { value: i64, unit: TimeUnit },
    Months(i32),
    Days { days: i32, millis: i32 },
    Micro { months: i32, days: i32, nanos: i64 },
    Nano { months: i32, days: i32, nanos: i64 },
}

/// What the caller computes.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Elsewhere {
    Floats,
    Decimals,
    /// A timestamp, or the midnight of a date, moved by a duration or an interval.
    Moved,
    BetweenDates,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Outcome {
    Done(Computed),
    Elsewhere { by: Elsewhere, gives: Kind },
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Fault {
    /// The table has no such operator for these types.
    NoOperator,
    ByZero,
    /// No type of the result holds it.
    Overflow,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn width_of(bits: u8) -> Option<Width> {
    if bits == 8 {
        Some(Width::W8)
    } else if bits == 16 {
        Some(Width::W16)
    } else if bits == 32 {
        Some(Width::W32)
    } else if bits == 64 {
        Some(Width::W64)
    } else {
        None
    }
}

/// The kind of a value, or none for a value that no operator takes.
pub open spec fn kind_shown(head: Shown) -> Option<Kind> {
    match head {
        Shown::Signed(bits, _) => match width_of(bits) {
            Some(width) => Some(Kind::Number(Number::Signed(width))),
            None => None,
        },
        Shown::Unsigned(bits, _) => match width_of(bits) {
            Some(width) => Some(Kind::Number(Number::Unsigned(width))),
            None => None,
        },
        Shown::Float(bits, _) => if bits == 16 {
            Some(Kind::Number(Number::Half))
        } else if bits == 32 {
            Some(Kind::Number(Number::Real))
        } else if bits == 64 {
            Some(Kind::Number(Number::Double))
        } else {
            None
        },
        Shown::Decimal(_, precision, scale, bit_width) => Some(Kind::Number(Number::Decimal { precision, scale, bit_width })),
        Shown::Date(_, _) | Shown::DateDay(_) | Shown::DateMilli(_) => Some(Kind::Date),
        Shown::Time(_, unit, _) => Some(Kind::Time(unit)),
        Shown::Timestamp(_, unit, zone) => Some(Kind::Timestamp { unit, zoned: zone is Some }),
        Shown::Duration(_, unit) => Some(Kind::Duration(unit)),
        Shown::IntervalYearMonth(_) => Some(Kind::Interval(Span::Months)),
        Shown::IntervalDayTime(_, _) => Some(Kind::Interval(Span::Days)),
        Shown::IntervalMonthDayMicro(_, _, _) => Some(Kind::Interval(Span::Micro)),
        Shown::IntervalMonthDayNano(_, _, _) => Some(Kind::Interval(Span::Nano)),
        _ => None,
    }
}

/// The value that a computed one is stored as.
pub open spec fn seen(computed: Computed) -> Shown {
    match computed {
        Computed::Integer { width, value } => Shown::Signed(match width {
            Width::W8 => 8u8,
            Width::W16 => 16u8,
            Width::W32 => 32u8,
            Width::W64 => 64u8,
        }, value),
        Computed::Duration { value, unit } => Shown::Duration(value, unit),
        Computed::Months(months) => Shown::IntervalYearMonth(months),
        Computed::Days { days, millis } => Shown::IntervalDayTime(days, millis),
        Computed::Micro { months, days, nanos } => Shown::IntervalMonthDayMicro(months, days, nanos),
        Computed::Nano { months, days, nanos } => Shown::IntervalMonthDayNano(months, days, nanos),
    }
}

/// The type that the table gives `left op right`.
pub open spec fn planned(op: Arithmetic, left: Shown, right: Shown) -> Option<Kind> {
    match (kind_shown(left), kind_shown(right)) {
        (Some(one), Some(other)) => result(op, one, other),
        _ => None,
    }
}

/// `out` has the kind that the table gives. An integer that its planned type is too short for has a longer one, and holds
/// its number there.
pub open spec fn agrees(op: Arithmetic, left: Shown, right: Shown, out: Shown) -> bool {
    match (planned(op, left, right), kind_shown(out), out) {
        (Some(Kind::Number(Number::Signed(plan))), Some(Kind::Number(Number::Signed(width))), Shown::Signed(_, value)) =>
            most(plan) <= most(width) && fits(value as int, width) && (fits(value as int, plan) ==> width == plan),
        (Some(gives), Some(kind), _) => kind == gives,
        _ => false,
    }
}

pub open spec fn whole_of(head: Shown) -> Option<int> {
    match head {
        Shown::Signed(_, value) => Some(value as int),
        Shown::Unsigned(_, value) => Some(value as int),
        _ => None,
    }
}

/// The ticks of a value that counts them, and their unit.
pub open spec fn ticks_of(head: Shown) -> Option<(int, TimeUnit)> {
    match head {
        Shown::Time(value, unit, _) => Some((value as int, unit)),
        Shown::Timestamp(value, unit, _) => Some((value as int, unit)),
        Shown::Duration(value, unit) => Some((value as int, unit)),
        _ => None,
    }
}

/// The months, days and nanoseconds of an interval.
pub open spec fn parts_of(head: Shown) -> Option<(int, int, int)> {
    match head {
        Shown::IntervalYearMonth(months) => Some((months as int, 0, 0)),
        Shown::IntervalDayTime(days, millis) => Some((0, days as int, millis * 1_000_000)),
        Shown::IntervalMonthDayMicro(months, days, nanos) => Some((months as int, days as int, nanos as int)),
        Shown::IntervalMonthDayNano(months, days, nanos) => Some((months as int, days as int, nanos as int)),
        _ => None,
    }
}

pub open spec fn whole_result(op: Arithmetic, left: int, right: int) -> int {
    match op {
        Arithmetic::Add => left + right,
        Arithmetic::Subtract => left - right,
        Arithmetic::Multiply => left * right,
        Arithmetic::Divide => quotient_of(left, right),
        Arithmetic::Remainder => remainder_of(left, right),
    }
}

pub open spec fn sum(op: Arithmetic, left: int, right: int) -> int {
    if op is Subtract { left - right } else { left + right }
}

/// How many ticks of `to` one tick of the coarser unit `from` has.
pub open spec fn steps_of(from: TimeUnit, to: TimeUnit) -> int { units(to) / units(from) }

/// A coarser unit has a whole number of ticks in a finer one.
pub proof fn the_steps_between_units()
    ensures
        steps_of(TimeUnit::Second, TimeUnit::Second) == 1,
        steps_of(TimeUnit::Second, TimeUnit::Millisecond) == 1_000,
        steps_of(TimeUnit::Second, TimeUnit::Microsecond) == 1_000_000,
        steps_of(TimeUnit::Second, TimeUnit::Nanosecond) == 1_000_000_000,
        steps_of(TimeUnit::Millisecond, TimeUnit::Millisecond) == 1,
        steps_of(TimeUnit::Millisecond, TimeUnit::Microsecond) == 1_000,
        steps_of(TimeUnit::Millisecond, TimeUnit::Nanosecond) == 1_000_000,
        steps_of(TimeUnit::Microsecond, TimeUnit::Microsecond) == 1,
        steps_of(TimeUnit::Microsecond, TimeUnit::Nanosecond) == 1_000,
        steps_of(TimeUnit::Nanosecond, TimeUnit::Nanosecond) == 1,
{
}

/// `out` is `left` with each of its parts taken `factor` times.
pub open spec fn times(left: Shown, factor: int, out: Shown) -> bool {
    match (left, out) {
        (Shown::Duration(value, unit), Shown::Duration(product, kept)) => kept == unit && product == value * factor,
        (Shown::IntervalYearMonth(months), Shown::IntervalYearMonth(product)) => product == months * factor,
        (Shown::IntervalDayTime(days, millis), Shown::IntervalDayTime(by_days, by_millis)) =>
            by_days == days * factor && by_millis == millis * factor,
        (Shown::IntervalMonthDayMicro(months, days, nanos), Shown::IntervalMonthDayMicro(by_months, by_days, by_nanos)) =>
            by_months == months * factor && by_days == days * factor && by_nanos == nanos * factor,
        (Shown::IntervalMonthDayNano(months, days, nanos), Shown::IntervalMonthDayNano(by_months, by_days, by_nanos)) =>
            by_months == months * factor && by_days == days * factor && by_nanos == nanos * factor,
        _ => false,
    }
}

/// Each part of `left` taken `factor` times fits where it is held.
pub open spec fn times_fit(left: Shown, factor: int) -> bool {
    match left {
        Shown::Duration(value, _) => fits(value * factor, Width::W64),
        Shown::IntervalYearMonth(months) => fits(months * factor, Width::W32),
        Shown::IntervalDayTime(days, millis) => fits(days * factor, Width::W32) && fits(millis * factor, Width::W32),
        Shown::IntervalMonthDayMicro(months, days, nanos) =>
            fits(months * factor, Width::W32) && fits(days * factor, Width::W32) && fits(nanos * factor, Width::W64),
        Shown::IntervalMonthDayNano(months, days, nanos) =>
            fits(months * factor, Width::W32) && fits(days * factor, Width::W32) && fits(nanos * factor, Width::W64),
        _ => false,
    }
}

/// The exact result of `left op right` fits a type that the table can give for it.
pub open spec fn result_fits(op: Arithmetic, left: Shown, right: Shown) -> bool {
    match (whole_of(left), whole_of(right)) {
        (Some(one), Some(other)) => fits(whole_result(op, one, other), Width::W64),
        (Some(factor), None) => times_fit(right, factor),
        (None, Some(factor)) => times_fit(left, factor),
        (None, None) => match (planned(op, left, right), ticks_of(left), ticks_of(right)) {
            (Some(Kind::Duration(unit)), Some(one), Some(other)) =>
                fits(sum(op, one.0 * steps_of(one.1, unit), other.0 * steps_of(other.1, unit)), Width::W64),
            _ => match (parts_of(left), parts_of(right)) {
                (Some(one), Some(other)) => fits(sum(op, one.0, other.0), Width::W32)
                    && fits(sum(op, one.1, other.1), Width::W32) && fits(sum(op, one.2, other.2), Width::W64),
                _ => false,
            },
        },
    }
}

/// `out` is the exact result of `left op right`.
pub open spec fn exact(op: Arithmetic, left: Shown, right: Shown, out: Shown) -> bool {
    match (whole_of(left), whole_of(right)) {
        (Some(one), Some(other)) => whole_of(out) == Some(whole_result(op, one, other)),
        (Some(factor), None) => times(right, factor, out),
        (None, Some(factor)) => times(left, factor, out),
        (None, None) => match (ticks_of(left), ticks_of(right), out) {
            (Some(one), Some(other), Shown::Duration(value, unit)) =>
                value == sum(op, one.0 * steps_of(one.1, unit), other.0 * steps_of(other.1, unit)),
            _ => match (parts_of(left), parts_of(right), parts_of(out)) {
                (Some(one), Some(other), Some(both)) =>
                    both.0 == sum(op, one.0, other.0) && both.1 == sum(op, one.1, other.1) && both.2 == sum(op, one.2, other.2),
                _ => false,
            },
        },
    }
}

/// The computation that the caller is asked for takes these kinds.
pub open spec fn left_to(by: Elsewhere, op: Arithmetic, left: Kind, right: Kind) -> bool {
    match by {
        Elsewhere::Floats => takes(Computation::Floats, op, left, right),
        Elsewhere::Decimals => takes(Computation::Decimals, op, left, right),
        Elsewhere::Moved => takes(Computation::MovedTimestamp, op, left, right) || takes(Computation::MovedDate, op, left, right),
        Elsewhere::BetweenDates => takes(Computation::BetweenDates, op, left, right),
    }
}

/// The type of the column that holds numbers of this type. A decimal's column is named by its own rule.
pub open spec fn column_of(number: Number) -> Option<ColumnKind> {
    match number {
        Number::Signed(Width::W8) => Some(ColumnKind::Int8),
        Number::Signed(Width::W16) => Some(ColumnKind::Int16),
        Number::Signed(Width::W32) => Some(ColumnKind::Int32),
        Number::Signed(Width::W64) => Some(ColumnKind::Int64),
        Number::Unsigned(Width::W8) => Some(ColumnKind::UInt8),
        Number::Unsigned(Width::W16) => Some(ColumnKind::UInt16),
        Number::Unsigned(Width::W32) => Some(ColumnKind::UInt32),
        Number::Unsigned(Width::W64) => Some(ColumnKind::UInt64),
        Number::Half => Some(ColumnKind::Float16),
        Number::Real => Some(ColumnKind::Float32),
        Number::Double => Some(ColumnKind::Float64),
        Number::Decimal { .. } => None,
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == width_of(bits)))]
fn width(bits: u8) -> Option<Width> {
    match bits {
        8 => Some(Width::W8),
        16 => Some(Width::W16),
        32 => Some(Width::W32),
        64 => Some(Width::W64),
        _ => None,
    }
}

/// The kind of a value, or none for a value that no operator takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kind_shown(shown(held))))]
pub fn kind_held(held: Held<'_>) -> Option<Kind> {
    match held {
        Held::Signed { bits, .. } => match width(bits) {
            Some(width) => Some(Kind::Number(Number::Signed(width))),
            None => None,
        },
        Held::Unsigned { bits, .. } => match width(bits) {
            Some(width) => Some(Kind::Number(Number::Unsigned(width))),
            None => None,
        },
        Held::Float { bits, .. } => match bits {
            16 => Some(Kind::Number(Number::Half)),
            32 => Some(Kind::Number(Number::Real)),
            64 => Some(Kind::Number(Number::Double)),
            _ => None,
        },
        Held::Decimal { precision, scale, bits, .. } => Some(Kind::Number(Number::Decimal { precision, scale, bit_width: bits })),
        Held::Date { .. } | Held::DateDay(_) | Held::DateMilli(_) => Some(Kind::Date),
        Held::Time { unit, .. } => Some(Kind::Time(unit)),
        Held::Timestamp { unit, zone, .. } => Some(Kind::Timestamp { unit, zoned: zone.is_some() }),
        Held::Duration { unit, .. } => Some(Kind::Duration(unit)),
        Held::IntervalYearMonth(_) => Some(Kind::Interval(Span::Months)),
        Held::IntervalDayTime { .. } => Some(Kind::Interval(Span::Days)),
        Held::IntervalMonthDayMicro { .. } => Some(Kind::Interval(Span::Micro)),
        Held::IntervalMonthDayNano { .. } => Some(Kind::Interval(Span::Nano)),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> whole_of(shown(held)) is Some,
    out matches Some(value) ==> whole_of(shown(held)) == Some(value as int),
    out matches Some(value) ==> -0x8000_0000_0000_0000 <= value <= 0xffff_ffff_ffff_ffff,
))]
fn whole_held(held: Held<'_>) -> Option<i128> {
    match held {
        Held::Signed { value, .. } => Some(value as i128),
        Held::Unsigned { value, .. } => Some(value as i128),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> ticks_of(shown(held)) is Some,
    out matches Some(ticks) ==> ticks_of(shown(held)) == Some((ticks.0 as int, ticks.1)),
))]
fn ticks_held(held: Held<'_>) -> Option<(i64, TimeUnit)> {
    match held {
        Held::Time { value, unit, .. } => Some((value, unit)),
        Held::Timestamp { value, unit, .. } => Some((value, unit)),
        Held::Duration { value, unit } => Some((value, unit)),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> parts_of(shown(held)) is Some,
    out matches Some(parts) ==> parts_of(shown(held)) == Some((parts.0 as int, parts.1 as int, parts.2 as int)),
))]
fn parts_held(held: Held<'_>) -> Option<(i32, i32, i64)> {
    match held {
        Held::IntervalYearMonth(months) => Some((months, 0, 0)),
        Held::IntervalDayTime { days, millis } => Some((0, days, (millis as i64) * 1_000_000)),
        Held::IntervalMonthDayMicro { months, days, nanos } => Some((months, days, nanos)),
        Held::IntervalMonthDayNano { months, days, nanos } => Some((months, days, nanos)),
        _ => None,
    }
}

/// The number as 64 bits, or none where it does not fit there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> !fits(value as int, Width::W64),
    out matches Some(kept) ==> kept == value,
))]
fn long(value: i128) -> Option<i64> {
    if -0x8000_0000_0000_0000 <= value && value <= 0x7fff_ffff_ffff_ffff { Some(value as i64) } else { None }
}

/// The number as 32 bits, or none where it does not fit there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> !fits(value as int, Width::W32),
    out matches Some(kept) ==> kept == value,
))]
fn short(value: i128) -> Option<i32> {
    if -0x8000_0000 <= value && value <= 0x7fff_ffff { Some(value as i32) } else { None }
}

/// The width that an integer counts with. An unsigned one counts as a BIGINT.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    kind matches Kind::Number(Number::Signed(width)) ==> out == width,
    !(kind matches Kind::Number(Number::Signed(_))) ==> out is W64,
))]
fn counted_width(kind: Kind) -> Width {
    match kind {
        Kind::Number(Number::Signed(width)) => width,
        _ => Width::W64,
    }
}

/// `left op right` over whole numbers. The result has the longer of the two types, or INTEGER or BIGINT where that is
/// too short.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(computed) ==> computed is Integer,
    out matches Ok(Computed::Integer { width, value }) ==> value == whole_result(op, left as int, right as int)
        && fits(value as int, width) && most(widths.0) <= most(width) && most(widths.1) <= most(width)
        && (fits(value as int, widths.0) || fits(value as int, widths.1) ==> width == widths.0 || width == widths.1),
    out matches Err(why) ==> !(why is NoOperator),
    out matches Err(Fault::ByZero) ==> (op is Divide || op is Remainder) && right == 0,
    out matches Err(Fault::Overflow) ==> !fits(whole_result(op, left as int, right as int), Width::W64),
))]
fn integers(op: Arithmetic, left: i128, right: i128, widths: (Width, Width)) -> Result<Computed, Fault> {
    let computed = match op {
        Arithmetic::Add => left.checked_add(right),
        Arithmetic::Subtract => left.checked_sub(right),
        Arithmetic::Multiply => left.checked_mul(right),
        Arithmetic::Divide => match quotient(left, right) {
            Ok(whole) => Some(whole),
            Err(division::Refusal::ByZero) => return Err(Fault::ByZero),
            Err(division::Refusal::Overflow) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(size(left as int) == 0x8000_0000_0000_0000_0000_0000_0000_0000 && size(right as int) == 1);
                    assert(quotient_of(left as int, right as int) == 0x8000_0000_0000_0000_0000_0000_0000_0000);
                };
                None
            }
        },
        Arithmetic::Remainder => match remainder(left, right) {
            Ok(rest) => Some(rest),
            Err(_) => return Err(Fault::ByZero),
        },
    };
    let value = match computed {
        Some(value) => value,
        None => return Err(Fault::Overflow),
    };
    match (result_width(widths.0, widths.1, value), long(value)) {
        (Ok(width), Some(value)) => Ok(Computed::Integer { width, value }),
        _ => Err(Fault::Overflow),
    }
}

/// How many ticks of `to` one tick of the coarser unit `from` has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires units(from) <= units(to),
    ensures out == steps_of(from, to), 1 <= out <= 1_000_000_000,
))]
fn steps(from: TimeUnit, to: TimeUnit) -> i128 {
    #[cfg(verus_keep_ghost)]
    proof! { the_steps_between_units(); };
    match (from, to) {
        (TimeUnit::Second, TimeUnit::Millisecond)
        | (TimeUnit::Millisecond, TimeUnit::Microsecond)
        | (TimeUnit::Microsecond, TimeUnit::Nanosecond) => 1_000,
        (TimeUnit::Second, TimeUnit::Microsecond) | (TimeUnit::Millisecond, TimeUnit::Nanosecond) => 1_000_000,
        (TimeUnit::Second, TimeUnit::Nanosecond) => 1_000_000_000,
        _ => 1,
    }
}

/// The sum or the difference of two counts of ticks, in a unit that holds each tick of both. None where the count of that
/// unit is past BIGINT.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires units(left.1) <= units(unit), units(right.1) <= units(unit),
    ensures
        out matches Some(value) ==> value == sum(op, left.0 * steps_of(left.1, unit), right.0 * steps_of(right.1, unit)),
        out is None ==> !fits(sum(op, left.0 * steps_of(left.1, unit), right.0 * steps_of(right.1, unit)), Width::W64),
))]
fn ticks(op: Arithmetic, left: (i64, TimeUnit), right: (i64, TimeUnit), unit: TimeUnit) -> Option<i64> {
    let (each, other) = (steps(left.1, unit), steps(right.1, unit));
    #[cfg(verus_keep_ghost)]
    proof! {
        let bound = 0x8000_0000_0000_0000 * 1_000_000_000;
        assert(-bound <= left.0 * each <= bound) by (nonlinear_arith)
            requires 1 <= each <= 1_000_000_000, -0x8000_0000_0000_0000 <= left.0 <= 0x8000_0000_0000_0000,
                bound == 0x8000_0000_0000_0000 * 1_000_000_000;
        assert(-bound <= right.0 * other <= bound) by (nonlinear_arith)
            requires 1 <= other <= 1_000_000_000, -0x8000_0000_0000_0000 <= right.0 <= 0x8000_0000_0000_0000,
                bound == 0x8000_0000_0000_0000 * 1_000_000_000;
    };
    let (left, right) = ((left.0 as i128) * each, (right.0 as i128) * other);
    long(match op {
        Arithmetic::Subtract => left - right,
        _ => left + right,
    })
}

/// The sum or the difference of the parts of two intervals, as an interval of `span`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        !(span is Days),
        span is Months ==> left.1 == 0 && left.2 == 0 && right.1 == 0 && right.2 == 0,
    ensures
        out matches Ok(computed) ==> kind_shown(seen(computed)) == Some(Kind::Interval(span))
            && parts_of(seen(computed)) == Some((
                sum(op, left.0 as int, right.0 as int), sum(op, left.1 as int, right.1 as int), sum(op, left.2 as int, right.2 as int),
            )),
        out matches Err(why) ==> why is Overflow && (!fits(sum(op, left.0 as int, right.0 as int), Width::W32)
            || !fits(sum(op, left.1 as int, right.1 as int), Width::W32)
            || !fits(sum(op, left.2 as int, right.2 as int), Width::W64)),
))]
fn intervals(op: Arithmetic, left: (i32, i32, i64), right: (i32, i32, i64), span: Span) -> Result<Computed, Fault> {
    let parts = match op {
        Arithmetic::Subtract => (left.0.checked_sub(right.0), left.1.checked_sub(right.1), left.2.checked_sub(right.2)),
        _ => (left.0.checked_add(right.0), left.1.checked_add(right.1), left.2.checked_add(right.2)),
    };
    let (months, days, nanos) = match parts {
        (Some(months), Some(days), Some(nanos)) => (months, days, nanos),
        _ => return Err(Fault::Overflow),
    };
    match span {
        Span::Months => Ok(Computed::Months(months)),
        Span::Nano => Ok(Computed::Nano { months, days, nanos }),
        Span::Days | Span::Micro => Ok(Computed::Micro { months, days, nanos }),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(product) ==> product == part * factor,
    out matches Err(why) ==> why is Overflow && !fits(part * factor, Width::W64),
))]
fn long_times(part: i64, factor: i128) -> Result<i64, Fault> {
    match (part as i128).checked_mul(factor) {
        Some(product) => match long(product) {
            Some(product) => Ok(product),
            None => Err(Fault::Overflow),
        },
        None => Err(Fault::Overflow),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(product) ==> product == part * factor,
    out matches Err(why) ==> why is Overflow && !fits(part * factor, Width::W32),
))]
fn short_times(part: i32, factor: i128) -> Result<i32, Fault> {
    match (part as i128).checked_mul(factor) {
        Some(product) => match short(product) {
            Some(product) => Ok(product),
            None => Err(Fault::Overflow),
        },
        None => Err(Fault::Overflow),
    }
}

/// A duration or an interval with each of its parts taken `factor` times. Its type stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(computed) ==> times(shown(held), factor as int, seen(computed)),
    out matches Err(why) ==> !(why is ByZero),
    out matches Err(Fault::Overflow) ==> !times_fit(shown(held), factor as int),
    out matches Err(Fault::NoOperator) ==> !(shown(held) is Duration) && parts_of(shown(held)) is None,
))]
pub fn scale(held: Held<'_>, factor: i128) -> Result<Computed, Fault> {
    match held {
        Held::Duration { value, unit } => match long_times(value, factor) {
            Ok(value) => Ok(Computed::Duration { value, unit }),
            Err(why) => Err(why),
        },
        Held::IntervalYearMonth(months) => match short_times(months, factor) {
            Ok(months) => Ok(Computed::Months(months)),
            Err(why) => Err(why),
        },
        Held::IntervalDayTime { days, millis } => match (short_times(days, factor), short_times(millis, factor)) {
            (Ok(days), Ok(millis)) => Ok(Computed::Days { days, millis }),
            _ => Err(Fault::Overflow),
        },
        Held::IntervalMonthDayMicro { months, days, nanos } =>
            match (short_times(months, factor), short_times(days, factor), long_times(nanos, factor)) {
                (Ok(months), Ok(days), Ok(nanos)) => Ok(Computed::Micro { months, days, nanos }),
                _ => Err(Fault::Overflow),
            },
        Held::IntervalMonthDayNano { months, days, nanos } =>
            match (short_times(months, factor), short_times(days, factor), long_times(nanos, factor)) {
                (Ok(months), Ok(days), Ok(nanos)) => Ok(Computed::Nano { months, days, nanos }),
                _ => Err(Fault::Overflow),
            },
        _ => Err(Fault::NoOperator),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match computed { Ok(value) => Ok::<Outcome, Fault>(Outcome::Done(value)), Err(why) => Err(why) }),
))]
fn done(computed: Result<Computed, Fault>) -> Result<Outcome, Fault> {
    match computed {
        Ok(value) => Ok(Outcome::Done(value)),
        Err(why) => Err(why),
    }
}

/// `left op right` for two values that are not NULL.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(Outcome::Done(computed)) ==> agrees(op, shown(left), shown(right), seen(computed)),
    out matches Ok(Outcome::Done(computed)) ==> exact(op, shown(left), shown(right), seen(computed)),
    out matches Ok(Outcome::Elsewhere { by, gives }) ==> planned(op, shown(left), shown(right)) == Some(gives)
        && left_to(by, op, kind_shown(shown(left))->0, kind_shown(shown(right))->0),
    out matches Err(Fault::NoOperator) ==> planned(op, shown(left), shown(right)) is None,
    out matches Err(Fault::ByZero) ==> (op is Divide || op is Remainder) && whole_of(shown(right)) == Some(0int),
    // Without a planned type only two numbers overflow: no decimal is long enough for their result.
    out matches Err(Fault::Overflow) ==> if planned(op, shown(left), shown(right)) is None {
        kind_shown(shown(left)) matches Some(Kind::Number(_)) && kind_shown(shown(right)) matches Some(Kind::Number(_))
    } else {
        !result_fits(op, shown(left), shown(right))
    },
))]
pub fn compute(op: Arithmetic, left: Held<'_>, right: Held<'_>) -> Result<Outcome, Fault> {
    let (one, other) = match (kind_held(left), kind_held(right)) {
        (Some(one), Some(other)) => (one, other),
        _ => return Err(Fault::NoOperator),
    };
    let Operator { computation, gives } = match operator_of(op, one, other) {
        Some(operator) => operator,
        // Two numbers whose result no decimal holds.
        None => return Err(match (one, other) {
            (Kind::Number(_), Kind::Number(_)) => Fault::Overflow,
            _ => Fault::NoOperator,
        }),
    };
    match computation {
        Computation::Integers => match (whole_held(left), whole_held(right)) {
            (Some(a), Some(b)) => done(integers(op, a, b, (counted_width(one), counted_width(other)))),
            _ => Err(Fault::NoOperator),
        },
        Computation::BetweenTimestamps | Computation::BetweenTimes | Computation::Durations =>
            match (ticks_held(left), ticks_held(right), gives) {
                (Some(a), Some(b), Kind::Duration(unit)) => match ticks(op, a, b, unit) {
                    Some(value) => Ok(Outcome::Done(Computed::Duration { value, unit })),
                    None => Err(Fault::Overflow),
                },
                _ => Err(Fault::NoOperator),
            },
        Computation::Intervals => match (parts_held(left), parts_held(right), gives) {
            (Some(a), Some(b), Kind::Interval(span)) => done(intervals(op, a, b, span)),
            _ => Err(Fault::NoOperator),
        },
        Computation::ScaledDuration | Computation::ScaledInterval => match (whole_held(left), whole_held(right)) {
            (Some(factor), None) => done(scale(right, factor)),
            (None, Some(factor)) => done(scale(left, factor)),
            _ => Err(Fault::NoOperator),
        },
        Computation::Floats => Ok(Outcome::Elsewhere { by: Elsewhere::Floats, gives }),
        Computation::Decimals => Ok(Outcome::Elsewhere { by: Elsewhere::Decimals, gives }),
        Computation::MovedTimestamp | Computation::MovedDate => Ok(Outcome::Elsewhere { by: Elsewhere::Moved, gives }),
        Computation::BetweenDates => Ok(Outcome::Elsewhere { by: Elsewhere::BetweenDates, gives }),
    }
}

/// The column that `/` and `%` fill directly over two columns of these numbers. Over integers it has the type of the
/// table, and beside a float the type of the plan. A plan that is no single float, such as the union of REAL and DOUBLE,
/// leaves it to the table, as the rows do.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    left is Signed && right is Signed ==> forall|op: Arithmetic|
        (#[trigger] number_result(op, left, right)) is Some && column_of(number_result(op, left, right)->0) == Some(out),
    !(left is Signed && right is Signed) && (plan == Some(Number::Real) || plan == Some(Number::Double)) ==>
        column_of(plan->0) == Some(out),
    !(left is Signed && right is Signed) && !(plan == Some(Number::Real) || plan == Some(Number::Double)) ==>
        (number_result(Arithmetic::Divide, left, right) == Some(Number::Real) ==> out == ColumnKind::Float32)
        && (number_result(Arithmetic::Divide, left, right) == Some(Number::Double) ==> out == ColumnKind::Float64),
))]
pub fn quotient_column(left: Number, right: Number, plan: Option<Number>) -> ColumnKind {
    match (left, right) {
        (Number::Signed(left), Number::Signed(right)) => match common_width(left, right) {
            Width::W8 => ColumnKind::Int8,
            Width::W16 => ColumnKind::Int16,
            Width::W32 => ColumnKind::Int32,
            Width::W64 => ColumnKind::Int64,
        },
        _ => match plan {
            Some(Number::Real) => ColumnKind::Float32,
            Some(Number::Double) => ColumnKind::Float64,
            _ => match operator_of(Arithmetic::Divide, Kind::Number(left), Kind::Number(right)) {
                Some(Operator { gives: Kind::Number(Number::Real), .. }) => ColumnKind::Float32,
                _ => ColumnKind::Float64,
            },
        },
    }
}
