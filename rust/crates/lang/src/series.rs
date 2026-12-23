//! The typed arguments and bounded progression shared by scalar and table series.

use std::{cmp::Ordering, mem::size_of};

use rtdb_budget::allocation::AllocationScope;
use rtdb_value::{
    calendar::CivilDate,
    error::{Anomaly, Result},
    errors::OVERFLOW_ERROR,
    logical::{IntervalUnit, LogicalType, ScalarType, TimeUnit},
    value::Value,
    zone::{FixedOffset, ZoneId},
};

use crate::{EvalContext, errors};

const MAX_ITEMS: usize = i32::MAX as usize;

fn overflow() -> Anomaly {
    Anomaly::from_code(OVERFLOW_ERROR, "data exception - overflow error")
}

fn mismatch() -> Anomaly {
    Anomaly::from_code(
        errors::FUNCTION_TYPE_MISMATCH,
        "GENERATE_SERIES does not admit these argument types",
    )
}

pub(crate) fn result_type(arguments: &[LogicalType]) -> Result<LogicalType> {
    let ([first, last] | [first, last, _] | [first, last, _, _]) = arguments else {
        return Err(mismatch());
    };
    let default_step = LogicalType::Scalar(ScalarType::I64);
    let default_inclusive = LogicalType::Scalar(ScalarType::Bool);
    let step = arguments.get(2).unwrap_or(&default_step);
    let inclusive = arguments.get(3).unwrap_or(&default_inclusive);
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
    if [start, end, stride, inclusive].contains(&&LogicalType::Null) {
        return Ok(LogicalType::Null);
    }
    let (
        LogicalType::Scalar(start),
        LogicalType::Scalar(end),
        LogicalType::Scalar(stride),
        LogicalType::Scalar(ScalarType::Bool),
    ) = (start, end, stride, inclusive)
    else {
        return Err(mismatch());
    };
    Ok(LogicalType::list(LogicalType::Scalar(element(
        start, end, stride,
    )?)))
}

fn element(start: &ScalarType, end: &ScalarType, stride: &ScalarType) -> Result<ScalarType> {
    use ScalarType as S;

    if [start, end, stride]
        .into_iter()
        .all(|ty| matches!(ty, S::I8 | S::I16 | S::I32 | S::I64))
    {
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
    if start_zone.is_some() != end_zone.is_some() {
        return Err(mismatch());
    }
    let unit = [*end_unit, stride_unit].into_iter().fold(*start_unit, |finest, unit| {
        if unit.units_per_second() > finest.units_per_second() { unit } else { finest }
    });
    let timezone = if start_zone == end_zone {
        start_zone.clone()
    } else {
        Some("UTC".into())
    };
    Ok(S::Timestamp { unit, timezone })
}

#[derive(Clone, Copy)]
pub struct IntegerSeries {
    start: i64,
    step: i64,
    len: usize,
}

impl IntegerSeries {
    fn new(start: i64, end: i64, step: i64, inclusive: bool) -> Result<Self> {
        if step == 0 {
            return Err(Anomaly::from_code(
                errors::DIVISION_BY_ZERO,
                "data exception - division by zero",
            ));
        }
        let distance = (i128::from(end) - i128::from(start)) * i128::from(step.signum());
        let stride = i128::from(step).abs();
        let count = if distance < 0 {
            0
        } else if inclusive {
            distance / stride + 1
        } else {
            (distance + stride - 1) / stride
        };
        let len = usize::try_from(count)
            .ok()
            .filter(|len| *len <= MAX_ITEMS)
            .ok_or_else(overflow)?;
        Ok(Self { start, step, len })
    }

    pub fn row_count(self) -> usize {
        self.len
    }

    pub fn at(self, index: usize) -> i64 {
        assert!(index < self.len);
        // Each value lies between the endpoints, so arithmetic modulo 2^64 gives it exactly.
        self.start.wrapping_add(self.step.wrapping_mul(index as i64))
    }
}

pub enum Series {
    Null,
    Integer(IntegerSeries),
    Temporal(TemporalSeries),
}

/// Prepare one series from evaluated arguments. A two-argument series has unit stride.
pub fn prepare(arguments: &[Value], scope: &AllocationScope) -> Result<Series> {
    let [start, end, rest @ ..] = arguments else {
        return Err(mismatch());
    };
    let (step, inclusive) = match rest {
        [] => (&Value::I64(1), false),
        [step] => (step, false),
        [step, Value::Bool(inclusive)] => (step, *inclusive),
        [_, Value::Null | Value::Undefined] => return Ok(Series::Null),
        _ => return Err(mismatch()),
    };
    if [start, end, step]
        .into_iter()
        .any(|value| matches!(value, Value::Null | Value::Undefined))
    {
        return Ok(Series::Null);
    }
    let signed = |value: &Value| match *value {
        Value::I8(value) => Some(i64::from(value)),
        Value::I16(value) => Some(i64::from(value)),
        Value::I32(value) => Some(i64::from(value)),
        Value::I64(value) => Some(value),
        _ => None,
    };
    if let (Some(start), Some(end), Some(step)) = (signed(start), signed(end), signed(step)) {
        return IntegerSeries::new(start, end, step, inclusive).map(Series::Integer);
    }
    let bound = [start, end, step]
        .into_iter()
        .try_fold(512usize, |bytes, value| {
            bytes
                .checked_add(value.retained_bytes()?)
                .ok_or_else(overflow)
        })?;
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
    let direction = [
        i64::from(stride.months),
        i64::from(stride.days),
        stride.nanos,
    ]
    .into_iter()
    .find(|&part| part != 0)
    .ok_or_else(|| Anomaly::from_code(errors::DIVISION_BY_ZERO, "A series stride may not be zero"))?
    .cmp(&0);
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
                nanos: i64::from(milliseconds) * 1_000_000,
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
    direction: Ordering,
    inclusive: bool,
    emitted: usize,
    finished: bool,
}

impl TemporalSeries {
    /// A calendar series must take each calendar step in order.
    pub fn next_value(&mut self, scope: &AllocationScope) -> Result<Option<Value>> {
        let ordering = match &self.position {
            Position::Date { current, end, .. } => current.cmp(end),
            Position::Timestamp { current, end, .. } => current.cmp(end),
        };
        if self.finished || ordering == self.direction || (!self.inclusive && ordering.is_eq()) {
            return Ok(None);
        }
        if self.emitted >= MAX_ITEMS {
            return Err(overflow());
        }
        let last = ordering.is_eq();
        self.finished = last;
        self.emitted += 1;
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
                let (second, nano) = *current;
                let value = second
                    .checked_mul(unit.units_per_second())
                    .and_then(|ticks| {
                        ticks.checked_add(nano / (1_000_000_000 / unit.units_per_second()))
                    })
                    .ok_or_else(overflow)?;
                if !last {
                    let stepped = if stride.months != 0 || stride.days != 0 {
                        calendar_step(second, *stride, *zone)?
                    } else {
                        second
                    };
                    let nano = nano + stride.nanos.rem_euclid(1_000_000_000);
                    let next = (
                        stepped
                            .checked_add(stride.nanos.div_euclid(1_000_000_000))
                            .and_then(|second| second.checked_add(nano / 1_000_000_000))
                            .ok_or_else(overflow)?,
                        nano % 1_000_000_000,
                    );
                    if next.cmp(current) != self.direction {
                        return Err(mismatch());
                    }
                    *current = next;
                }
                scope.reserve(timezone.as_ref().map_or(0, String::len))?;
                Value::Timestamp {
                    value,
                    unit: *unit,
                    timezone: timezone.clone(),
                }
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
    Ok((
        value.div_euclid(unit.units_per_second()),
        value.rem_euclid(unit.units_per_second()) * (1_000_000_000 / unit.units_per_second()),
    ))
}

fn calendar_step(second: i64, stride: Stride, zone: Option<ZoneId>) -> Result<i64> {
    let offset = zone
        .map(|zone| zone.offset_at(second))
        .transpose()?
        .unwrap_or(FixedOffset::UTC);
    let local = second
        .checked_add(i64::from(offset.seconds()))
        .ok_or_else(overflow)?;
    let date = CivilDate::from_epoch_day(local.div_euclid(86_400))?
        .plus_months(i64::from(stride.months))?
        .plus_days(i64::from(stride.days))?;
    let local = date
        .epoch_day()
        .checked_mul(86_400)
        .and_then(|day| day.checked_add(local.rem_euclid(86_400)))
        .ok_or_else(overflow)?;
    match zone {
        Some(zone) => local
            .checked_sub(i64::from(
                zone.offset_for_local(local, Some(offset))?.seconds(),
            ))
            .ok_or_else(overflow),
        None => Ok(local),
    }
}

pub(crate) fn materialize(arguments: &[Value], context: &EvalContext<'_>) -> Result<Value> {
    let mut values = Vec::new();
    match prepare(arguments, context.allocation)? {
        Series::Null => return Ok(Value::Null),
        Series::Integer(series) => {
            context.reserve(
                series
                    .row_count()
                    .checked_mul(size_of::<Value>())
                    .ok_or_else(overflow)?,
            )?;
            values
                .try_reserve_exact(series.row_count())
                .map_err(|_| overflow())?;
            for index in 0..series.row_count() {
                if index % 1024 == 0 {
                    context.check_cancelled()?;
                }
                values.push(Value::I64(series.at(index)));
            }
        }
        Series::Temporal(mut series) => {
            while let Some(value) = series.next_value(context.allocation)? {
                if values.len() == values.capacity() {
                    let additional = values.capacity().max(16).min(MAX_ITEMS - values.len());
                    context.reserve(
                        additional
                            .checked_mul(size_of::<Value>())
                            .ok_or_else(overflow)?,
                    )?;
                    values
                        .try_reserve_exact(additional)
                        .map_err(|_| overflow())?;
                }
                if values.len() % 1024 == 0 {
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
        Series::Integer(series) => Ok(Value::I32(series.row_count() as i32)),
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
                Ok(usize::try_from(index)
                    .ok()
                    .filter(|index| *index < series.row_count())
                    .map_or(Value::Null, |index| Value::I64(series.at(index))))
            }
        },
        Series::Temporal(_) => Err(mismatch()),
    }
}
