//! The typed arguments and bounded progression shared by scalar and table series.

#[cfg(feature = "eval")]
use std::mem::size_of;

use rtdb_budget::allocation::AllocationScope;
use {rtdb_storage_encoding::{
    calendar::CivilDate,
    logical::{IntervalUnit, LogicalType, ScalarType, TimeUnit},
    value::Value,
    zone::ZoneId,
}, rtdb_value::error::{Anomaly, Result}};

use crate::date_shift::{series_point, series_ticks};
use crate::series_args_step::{Argument, SeriesRoute, SeriesValue, operands, scratch_total, series_route, typed_operands};
use crate::series_step;
#[cfg(feature = "eval")]
use crate::EvalContext;
use crate::{errors::{self, overflow}, series_members::{
    CalendarCursor, CalendarStep, ClockStep, Uncounted, clock_step, direction,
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
            result = join_series_strides(result, &start, &end, step, inclusive)?;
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
    let [start, end, stride] = [start, end, stride].map(scalar_argument);
    let flag = flag_type(inclusive);
    match typed_operands(start, end, stride, flag) {
        Argument::Null => Ok(LogicalType::Null),
        Argument::Mismatch => Err(mismatch()),
        Argument::Present((start, end, stride)) => Ok(LogicalType::list(LogicalType::Scalar(element(start, end, stride)?))),
    }
}

fn series_input(ty: &ScalarType) -> crate::series_args_step::SeriesInput<'_> {
    use ScalarType as S;
    use crate::series_args_step::SeriesInput as I;
    match ty {
        S::I8 | S::I16 | S::I32 | S::I64 => I::Signed,
        S::DateDay => I::Date,
        S::Timestamp { unit, timezone } => I::Timestamp(*unit, timezone.as_deref()),
        _ => interval_input(ty),
    }
}

fn interval_input(ty: &ScalarType) -> crate::series_args_step::SeriesInput<'_> {
    use ScalarType as S;
    use crate::series_args_step::SeriesInput as I;
    match ty {
        S::Interval(IntervalUnit::YearMonth) => I::YearMonth,
        S::Interval(IntervalUnit::DayTime) => I::DayTime,
        S::IntervalMonthDayMicro => I::MonthDayMicro,
        S::Interval(IntervalUnit::MonthDayNano) => I::MonthDayNano,
        _ => I::Other,
    }
}

fn element(start: &ScalarType, end: &ScalarType, stride: &ScalarType) -> Result<ScalarType> {
    use ScalarType as S;
    use crate::series_args_step::{Member, member};
    let [a, b, step] = [start, end, stride].map(series_input);
    match member(a, b, step) {
        Member::Integer => Ok(S::I64),
        Member::Date => Ok(S::DateDay),
        Member::Timestamp(unit, zone) => Ok(S::Timestamp { unit, timezone: zone.map(str::to_owned) }),
        Member::Mismatch => Err(mismatch()),
    }
}

pub use crate::series_members::IntegerSeries;

pub enum Series {
    Null,
    Integer(IntegerSeries),
    Temporal(TemporalSeries),
}

fn series_value(value: &Value) -> SeriesValue {
    match *value {
        Value::Null | Value::Undefined => SeriesValue::Absent,
        _ => signed_operand(value).map_or(SeriesValue::Other, SeriesValue::Signed),
    }
}

/// Prepare one series from evaluated arguments. A two-argument series has unit stride.
pub fn prepare(arguments: &[Value], scope: &AllocationScope) -> Result<Series> {
    let default_step = Value::I64(1);
    let default_inclusive = Value::Bool(false);
    let (start, end, step, flag) = operands(arguments, &default_step, &default_inclusive).ok_or_else(mismatch)?;
    let flag = series_flag(flag);
    match series_route(series_value(start), series_value(end), series_value(step), flag) {
        SeriesRoute::Null => Ok(Series::Null),
        SeriesRoute::BadFlag => Err(mismatch()),
        SeriesRoute::Integer { start, end, step, inclusive } => {
            IntegerSeries::new(start, end, step, inclusive).map(Series::Integer).map_err(count_error)
        }
        SeriesRoute::CheckTemporal { inclusive } => prepare_temporal(start, end, step, inclusive, scope),
    }
}

fn prepare_temporal(start: &Value, end: &Value, step: &Value, inclusive: bool, scope: &AllocationScope) -> Result<Series> {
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
    let output = element(start_type, end_type, step_type)?;
    let position = initial_position(start, end, stride, output, scope)?;
    let direction = direction(stride.months, stride.days, stride.nanos)
        .ok_or_else(|| Anomaly::from_code(errors::DIVISION_BY_ZERO, "A series stride may not be zero"))?;
    Ok(Series::Temporal(TemporalSeries {
        position,
        cursor: CalendarCursor::begin(direction, inclusive),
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
            Value::IntervalYearMonth(months) => Self { months, days: 0, nanos: 0 },
            Value::IntervalDayTime { days, milliseconds } => Self {
                months: 0, days, nanos: series_step::millis_to_nanos(milliseconds),
            },
            Value::IntervalMonthDayMicro { months, days, nanoseconds }
            | Value::IntervalMonthDayNano { months, days, nanoseconds } => Self { months, days, nanos: nanoseconds },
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
    cursor: CalendarCursor,
}

impl TemporalSeries {
    /// A calendar series must take each calendar step in order.
    pub fn next_value(&mut self, scope: &AllocationScope) -> Result<Option<Value>> {
        let (at, end) = match &self.position {
            Position::Date { current, end, .. } => ((*current, 0), (*end, 0)),
            Position::Timestamp { current, end, .. } => (*current, *end),
        };
        let last = match self.cursor.take(at, end) {
            CalendarStep::Done => return Ok(None),
            CalendarStep::TooMany => return Err(overflow()),
            CalendarStep::Emit { last, .. } => last,
        };
        self.position.emit(last, self.cursor.way, scope).map(Some)
    }
}

impl Position {
    fn emit(&mut self, last: bool, way: crate::series_members::Direction, scope: &AllocationScope) -> Result<Value> {
        let result = match self {
            Position::Date { current, months, .. } => emit_date(current, *months, last)?,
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
                    *current = advance_timestamp(way, *current, stride, *zone)?;
                }
                scope.reserve(timezone.as_ref().map_or(0, String::len))?;
                Value::timestamp(value, *unit, timezone.clone())?
            }
        };
        Ok(result)
    }
}

fn advance_timestamp(way: crate::series_members::Direction, current: Point, stride: &Stride, zone: Option<ZoneId>) -> Result<Point> {
    let stepped = move_calendar(current.0, stride, zone)?;
    match clock_step(way, current, stepped, stride.nanos) {
        ClockStep::Overflow => Err(overflow()),
        ClockStep::WrongDirection => Err(mismatch()),
        ClockStep::Move(next) => Ok(next),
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

#[cfg(feature = "eval")]
fn reserve_slots(values: &mut Vec<Value>, additional: usize, context: &EvalContext<'_>) -> Result<()> {
    context.reserve(series_step::reservation_bytes(additional, size_of::<Value>()).ok_or_else(overflow)?)?;
    values.try_reserve_exact(additional).map_err(|_| overflow())
}

#[cfg(feature = "eval")]
fn append_temporal(values: &mut Vec<Value>, series: &mut TemporalSeries, context: &EvalContext<'_>) -> Result<()> {
    while let Some(value) = series.next_value(context.allocation)? {
        let additional = series_step::additional_slots(values.len(), values.capacity());
        if additional != 0 { reserve_slots(values, additional, context)?; }
        if series_step::check_due(values.len()) {
            context.check_cancelled()?;
        }
        values.push(value);
    }
    Ok(())
}

#[cfg(feature = "eval")]
pub(crate) fn materialize(arguments: &[Value], context: &EvalContext<'_>) -> Result<Value> {
    let mut values = Vec::new();
    match prepare(arguments, context.allocation)? {
        Series::Null => return Ok(Value::Null),
        Series::Integer(series) => append_integer(&mut values, series, context)?,
        Series::Temporal(mut series) => {
            append_temporal(&mut values, &mut series, context)?;
        }
    }
    Ok(Value::list(values))
}

#[cfg(feature = "eval")]
pub(crate) fn cardinality(arguments: &[Value], context: &EvalContext<'_>) -> Result<Value> {
    match prepare(arguments, context.allocation)? {
        Series::Null => Ok(Value::Null),
        Series::Integer(series) => Ok(Value::I32(series.cardinality())),
        Series::Temporal(_) => Err(mismatch()),
    }
}

#[cfg(feature = "eval")]
pub(crate) fn nth(arguments: &[Value], context: &EvalContext<'_>) -> Result<Value> {
    let (index, arguments) = arguments.split_last().ok_or_else(mismatch)?;
    match prepare(arguments, context.allocation)? {
        Series::Null => Ok(Value::Null),
        Series::Integer(series) => integer_at(series, index),
        Series::Temporal(_) => Err(mismatch()),
    }
}

fn join_series_strides(mut result: LogicalType, start: &LogicalType, end: &LogicalType, step: &LogicalType, inclusive: &LogicalType) -> Result<LogicalType> {
    for stride in step.legs() {
        for flag in inclusive.legs() {
            result = result.join(&series_type(start, end, &stride, &flag)?);
        }
    }
    Ok(result)
}

fn scalar_argument(ty: &LogicalType) -> Argument<&ScalarType> {
    match ty {
        LogicalType::Null => Argument::Null,
        LogicalType::Scalar(scalar) => Argument::Present(scalar),
        _ => Argument::Mismatch,
    }
}

fn series_flag(flag: &Value) -> Argument<bool> {
    match flag {
        Value::Bool(inclusive) => Argument::Present(*inclusive),
        Value::Null | Value::Undefined => Argument::Null,
        _ => Argument::Mismatch,
    }
}

fn initial_position(start: &Value, end: &Value, stride: Stride, output: ScalarType, scope: &AllocationScope) -> Result<Position> {
    let position = match output {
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
            Position::Timestamp { current, end, stride, unit, zone, timezone }
        }
        _ => return Err(mismatch()),
    };
    Ok(position)
}

fn emit_date(current: &mut i64, months: i32, last: bool) -> Result<Value> {
    let original = *current;
    if !last {
        *current = CivilDate::from_epoch_day(original)?.plus_months(i64::from(months))?.epoch_day();
    }
    Ok(Value::DateDay(i32::try_from(original).map_err(|_| overflow())?))
}

fn move_calendar(second: i64, stride: &Stride, zone: Option<ZoneId>) -> Result<i64> {
    if series_step::move_calendar(stride.months, stride.days) {
        zone.unwrap_or_else(ZoneId::utc).moved(second, i64::from(stride.months), i64::from(stride.days))
    } else {
        Ok(second)
    }
}

#[cfg(feature = "eval")]
fn append_integer(values: &mut Vec<Value>, series: IntegerSeries, context: &EvalContext<'_>) -> Result<()> {
    reserve_slots(values, series.row_count(), context)?;
    for index in 0..series.row_count() {
        if series_step::check_due(index) {
            context.check_cancelled()?;
        }
        values.push(Value::I64(series.at(index)));
    }
    Ok(())
}

#[cfg(feature = "eval")]
fn integer_at(series: IntegerSeries, index: &Value) -> Result<Value> {
    match index {
        Value::Null | Value::Undefined => Ok(Value::Null),
        value => {
            let index = rtdb_storage_encoding::numeric::integer(value).ok_or_else(mismatch)?;
            Ok(series.lookup(index).map_or(Value::Null, Value::I64))
        }
    }
}

fn signed_operand(value: &Value) -> Option<i64> {
    match *value {
        Value::I8(n) => Some(i64::from(n)),
        Value::I16(n) => Some(i64::from(n)),
        Value::I32(n) => Some(i64::from(n)),
        Value::I64(n) => Some(n),
        _ => None,
    }
}

fn flag_type(inclusive: &LogicalType) -> Argument<()> {
    match inclusive {
        LogicalType::Null => Argument::Null,
        LogicalType::Scalar(ScalarType::Bool) => Argument::Present(()),
        _ => Argument::Mismatch,
    }
}

fn count_error(why: Uncounted) -> Anomaly {
    match why {
        Uncounted::NoStep => Anomaly::from_code(errors::DIVISION_BY_ZERO, "data exception - division by zero"),
        Uncounted::TooMany => overflow(),
    }
}
