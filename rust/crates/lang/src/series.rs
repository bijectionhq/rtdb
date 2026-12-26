//! The typed arguments and bounded progression shared by scalar and table series.

use std::mem::size_of;

use rtdb_budget::allocation::AllocationScope;
use rtdb_value::{
    calendar::CivilDate,
    error::{Anomaly, Result},
    logical::{IntervalUnit, LogicalType, ScalarType, TimeUnit},
    value::Value,
    zone::ZoneId,
};

use crate::date_shift::{series_point, series_ticks, series_unit};
use crate::series_args_step::{Argument, inclusive_flag, operands, scratch_total, typed_operands};
use crate::series_step::{self, ZoneChoice};
use crate::{EvalContext, errors::{self, overflow}, series_members::{
    CalendarStep, ClockStep, Direction, Uncounted, calendar_step, clock_step, direction,
}};

fn mismatch() -> Anomaly {
    Anomaly::from_code(
        errors::FUNCTION_TYPE_MISMATCH,
        "GENERATE_SERIES does not admit these argument types",
    )
}

pub(crate) fn result_type(arguments: &[LogicalType]) -> Result<LogicalType> {
    let default_step = LogicalType::Scalar(ScalarType::I64);
    let default_inclusive = LogicalType::Scalar(ScalarType::Bool);
    let (first, last, step, inclusive) = operands(arguments, &default_step, &default_inclusive).ok_or_else(mismatch)?;
    let mut result = LogicalType::Nothing;
    for start in first.legs() {
        for end in last.legs() {
            for stride in step.legs() {
                for flag in inclusive.legs() {
                    let output = series_type(&start, &end, &stride, &flag)?;
                    result = result.join(&output);
                }
            }
        }
    }
    Ok(result)
}

fn series_type(
    start: &LogicalType,
    end: &LogicalType,
    stride: &LogicalType,
    inclusive: &LogicalType,
) -> Result<LogicalType> {
    let [start, end, stride] = [start, end, stride].map(|ty| match ty {
        LogicalType::Null => Argument::Null,
        LogicalType::Scalar(scalar) => Argument::Present(scalar),
        _ => Argument::Mismatch,
    });
    let flag = match inclusive {
        LogicalType::Null => Argument::Null,
        LogicalType::Scalar(ScalarType::Bool) => Argument::Present(()),
        _ => Argument::Mismatch,
    };
    match typed_operands(start, end, stride, flag) {
        Argument::Null => Ok(LogicalType::Null),
        Argument::Mismatch => Err(mismatch()),
        Argument::Present((start, end, stride)) => Ok(LogicalType::list(LogicalType::Scalar(element(start, end, stride)?))),
    }
}

fn element(start: &ScalarType, end: &ScalarType, stride: &ScalarType) -> Result<ScalarType> {
    use ScalarType as S;

    let signed = |ty: &S| matches!(ty, S::I8 | S::I16 | S::I32 | S::I64);
    if series_step::signed_series(signed(start), signed(end), signed(stride)) {
        return Ok(S::I64);
    }
    let stride_unit = match stride {
        S::Interval(IntervalUnit::YearMonth) => TimeUnit::Second,
        S::Interval(IntervalUnit::DayTime) => TimeUnit::Millisecond,
        S::IntervalMonthDayMicro => TimeUnit::Microsecond,
        S::Interval(IntervalUnit::MonthDayNano) => TimeUnit::Nanosecond,
        _ => return Err(mismatch()),
    };
    if matches!(start, S::DateDay) && matches!(end, S::DateDay) {
        return Ok(if *stride == S::Interval(IntervalUnit::YearMonth) {
            S::DateDay
        } else {
            S::Timestamp {
                unit: stride_unit,
                timezone: None,
            }
        });
    }
    let (
        S::Timestamp {
            unit: start_unit,
            timezone: start_zone,
        },
        S::Timestamp {
            unit: end_unit,
            timezone: end_zone,
        },
    ) = (start, end)
    else {
        return Err(mismatch());
    };
    let timezone = match series_step::series_zone(start_zone.is_some(), end_zone.is_some(), start_zone == end_zone) {
        ZoneChoice::Incompatible => return Err(mismatch()),
        ZoneChoice::Utc => Some("UTC".into()),
        ZoneChoice::Keep => start_zone.clone(),
    };
    let unit = series_unit(*start_unit, *end_unit, stride_unit);
    Ok(S::Timestamp { unit, timezone })
}

pub use crate::series_members::IntegerSeries;

pub enum Series {
    Null,
    Integer(IntegerSeries),
    Temporal(TemporalSeries),
}

/// Prepare one series from evaluated arguments. A two-argument series has unit stride.
pub fn prepare(arguments: &[Value], scope: &AllocationScope) -> Result<Series> {
    let default_step = Value::I64(1);
    let default_inclusive = Value::Bool(false);
    let (start, end, step, flag) = operands(arguments, &default_step, &default_inclusive).ok_or_else(mismatch)?;
    let flag = match flag {
        Value::Bool(inclusive) => Argument::Present(*inclusive),
        Value::Null | Value::Undefined => Argument::Null,
        _ => Argument::Mismatch,
    };
    let absent = |value: &Value| matches!(value, Value::Null | Value::Undefined);
    let inclusive = match inclusive_flag(flag, absent(start), absent(end), absent(step)) {
        Argument::Null => return Ok(Series::Null),
        Argument::Mismatch => return Err(mismatch()),
        Argument::Present(flag) => flag,
    };
    let signed = |value: &Value| match *value {
        Value::I8(value) => Some(i64::from(value)),
        Value::I16(value) => Some(i64::from(value)),
        Value::I32(value) => Some(i64::from(value)),
        Value::I64(value) => Some(value),
        _ => None,
    };
    if let (Some(start), Some(end), Some(step)) = (signed(start), signed(end), signed(step)) {
        return IntegerSeries::new(start, end, step, inclusive).map(Series::Integer).map_err(|why| match why {
            Uncounted::NoStep => Anomaly::from_code(errors::DIVISION_BY_ZERO, "data exception - division by zero"),
            Uncounted::TooMany => overflow(),
        });
    }
    let bound = [start, end, step]
        .into_iter()
        .try_fold(512usize, |bytes, value| scratch_total(bytes, value.retained_bytes()?).ok_or_else(overflow))?;
    let scratch = scope.scratch();
    scratch.reserve(bound)?;
    let types = [start, end, step].map(Value::logical_type);
    let [
        LogicalType::Scalar(start_type),
        LogicalType::Scalar(end_type),
        LogicalType::Scalar(step_type),
    ] = &types
    else {
        return Err(mismatch());
    };
    let stride = Stride::of(step).ok_or_else(mismatch)?;
    let position = match element(start_type, end_type, step_type)? {
        ScalarType::DateDay => Position::Date {
            current: start.date_days().ok_or_else(overflow)?,
            end: end.date_days().ok_or_else(overflow)?,
            months: stride.months,
        },
        ScalarType::Timestamp { unit, timezone } => {
            let current = timestamp(start, unit)?;
            let end = timestamp(end, unit)?;
            let zone = timezone.as_deref().map(ZoneId::parse).transpose()?;
            scope.reserve(timezone.as_ref().map_or(0, String::capacity))?;
            Position::Timestamp {
                current,
                end,
                stride,
                unit,
                zone,
                timezone,
            }
        }
        _ => return Err(mismatch()),
    };
    let direction = direction(stride.months, stride.days, stride.nanos)
        .ok_or_else(|| Anomaly::from_code(errors::DIVISION_BY_ZERO, "A series stride may not be zero"))?;
    Ok(Series::Temporal(TemporalSeries {
        position,
        direction,
        inclusive,
        emitted: 0,
        finished: false,
    }))
}

#[derive(Clone, Copy)]
struct Stride {
    months: i32,
    days: i32,
    nanos: i64,
}

impl Stride {
    fn of(value: &Value) -> Option<Self> {
        Some(match *value {
            Value::IntervalYearMonth(months) => Self {
                months,
                days: 0,
                nanos: 0,
            },
            Value::IntervalDayTime { days, milliseconds } => Self {
                months: 0,
                days,
                nanos: series_step::millis_to_nanos(milliseconds),
            },
            Value::IntervalMonthDayMicro {
                months,
                days,
                nanoseconds,
            }
            | Value::IntervalMonthDayNano {
                months,
                days,
                nanoseconds,
            } => Self {
                months,
                days,
                nanos: nanoseconds,
            },
            _ => return None,
        })
    }
}

type Point = (i64, i64);

enum Position {
    Date {
        current: i64,
        end: i64,
        months: i32,
    },
    Timestamp {
        current: Point,
        end: Point,
        stride: Stride,
        unit: TimeUnit,
        zone: Option<ZoneId>,
        timezone: Option<String>,
    },
}

pub struct TemporalSeries {
    position: Position,
    direction: Direction,
    inclusive: bool,
    emitted: usize,
    finished: bool,
}

impl TemporalSeries {
    /// A calendar series must take each calendar step in order.
    pub fn next_value(&mut self, scope: &AllocationScope) -> Result<Option<Value>> {
        let (at, end) = match &self.position {
            Position::Date { current, end, .. } => ((*current, 0), (*end, 0)),
            Position::Timestamp { current, end, .. } => (*current, *end),
        };
        let (count, last) = match calendar_step(self.direction, at, end, self.inclusive, self.emitted, self.finished) {
            CalendarStep::Done => return Ok(None),
            CalendarStep::TooMany => return Err(overflow()),
            CalendarStep::Emit { count, last } => (count, last),
        };
        self.finished = last;
        self.emitted = count;
        let result = match &mut self.position {
            Position::Date {
                current, months, ..
            } => {
                let original = *current;
                if !last {
                    *current = CivilDate::from_epoch_day(original)?
                        .plus_months(i64::from(*months))?
                        .epoch_day();
                }
                Value::DateDay(i32::try_from(original).map_err(|_| overflow())?)
            }
            Position::Timestamp {
                current,
                stride,
                unit,
                zone,
                timezone,
                ..
            } => {
                let value = series_ticks(*current, *unit).ok_or_else(overflow)?;
                if !last {
                    let second = current.0;
                    let stepped = if series_step::move_calendar(stride.months, stride.days) {
                        zone.unwrap_or_else(ZoneId::utc).moved(second, i64::from(stride.months), i64::from(stride.days))?
                    } else {
                        second
                    };
                    *current = match clock_step(self.direction, *current, stepped, stride.nanos) {
                        ClockStep::Overflow => return Err(overflow()),
                        ClockStep::WrongDirection => return Err(mismatch()),
                        ClockStep::Move(next) => next,
                    };
                }
                scope.reserve(timezone.as_ref().map_or(0, String::len))?;
                Value::timestamp(value, *unit, timezone.clone())?
            }
        };
        Ok(Some(result))
    }
}

fn timestamp(value: &Value, date_unit: TimeUnit) -> Result<Point> {
    let (value, unit) = match value {
        Value::Timestamp { value, unit, .. } => (*value, *unit),
        date => (
            date_unit.midnight_ticks(date.date_days().ok_or_else(overflow)?)?,
            date_unit,
        ),
    };
    Ok(series_point(value, unit))
}

pub(crate) fn materialize(arguments: &[Value], context: &EvalContext<'_>) -> Result<Value> {
    let mut values = Vec::new();
    match prepare(arguments, context.allocation)? {
        Series::Null => return Ok(Value::Null),
        Series::Integer(series) => {
            context.reserve(series_step::reservation_bytes(series.row_count(), size_of::<Value>()).ok_or_else(overflow)?)?;
            values
                .try_reserve_exact(series.row_count())
                .map_err(|_| overflow())?;
            for index in 0..series.row_count() {
                if series_step::check_due(index) {
                    context.check_cancelled()?;
                }
                values.push(Value::I64(series.at(index)));
            }
        }
        Series::Temporal(mut series) => {
            while let Some(value) = series.next_value(context.allocation)? {
                let additional = series_step::additional_slots(values.len(), values.capacity());
                if additional != 0 {
                    context.reserve(series_step::reservation_bytes(additional, size_of::<Value>()).ok_or_else(overflow)?)?;
                    values
                        .try_reserve_exact(additional)
                        .map_err(|_| overflow())?;
                }
                if series_step::check_due(values.len()) {
                    context.check_cancelled()?;
                }
                values.push(value);
            }
        }
    }
    Ok(Value::list(values))
}

pub(crate) fn cardinality(arguments: &[Value], context: &EvalContext<'_>) -> Result<Value> {
    match prepare(arguments, context.allocation)? {
        Series::Null => Ok(Value::Null),
        Series::Integer(series) => Ok(Value::I32(series.cardinality())),
        Series::Temporal(_) => Err(mismatch()),
    }
}

pub(crate) fn nth(arguments: &[Value], context: &EvalContext<'_>) -> Result<Value> {
    let (index, arguments) = arguments.split_last().ok_or_else(mismatch)?;
    match prepare(arguments, context.allocation)? {
        Series::Null => Ok(Value::Null),
        Series::Integer(series) => match index {
            Value::Null | Value::Undefined => Ok(Value::Null),
            value => {
                let index = rtdb_value::numeric::integer(value).ok_or_else(mismatch)?;
                Ok(series.lookup(index).map_or(Value::Null, Value::I64))
            }
        },
        Series::Temporal(_) => Err(mismatch()),
    }
}
