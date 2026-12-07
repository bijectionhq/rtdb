//! Pure value-level query-language helpers: timezone/timestamp conversion, scalar casts,
//! SQL equality via `rtdb_value::order::OrderKey`, decimal arithmetic helpers, Arrow cell
//! formatting, and explicit BM25 corpus scorers.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, PrimitiveArray, UnionArray,
    cast::AsArray,
    types::{
        Float16Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
        TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
        TimestampSecondType,
    },
};
use arrow_schema::{DataType, Field, TimeUnit as ArrowUnit, UnionMode};
use num_bigint::{BigInt, Sign};
use num_traits::Zero;
use rtdb_budget::{
    allocation::AllocationScope,
    memory::{MemoryBudget, MemoryReservation},
};
use rtdb_columnar::ArrowCell;
use rtdb_text::{Corpus, Query, Scorer, Statistics};
use rtdb_value::{
    calendar::{CivilDate, CivilDateTime},
    decimal_text::DecimalValue,
    error::{Anomaly, Result},
    instant_text::Instant,
    list_value::{ListValue, ListView},
    logical::{ListKind, LogicalType, ScalarType, TimeUnit},
    numeric::integer,
    order::OrderKey,
    sql_time::{parse_query_clock, parse_timestamp},
    timestamp::Timestamp,
    value::Value,
    zone::ZoneId,
};

use crate::{
    CastPlan, CastTarget, ComputeDispatch, EmptyCatalogNames, EvalContext, FunctionCatalog,
    NeverCancelled, Resolved, Selected, StatementInstant, UnsupportedEntropy,
};

fn overflow() -> Anomaly {
    Anomaly::incorrect(
        "xtdb.expression/overflow-error",
        "Arithmetic or size overflow",
    )
}

fn parse_zone(timezone: &str) -> Result<ZoneId> {
    ZoneId::parse(timezone)
}

/// Validates and canonicalizes an IANA or fixed-offset timezone string.
pub fn normalize_timezone(timezone: &str) -> Result<String> {
    Ok(parse_zone(timezone)?.to_string())
}

/// Converts a temporal or text [`Value`] into a microsecond [`Timestamp`] in `timezone`.
pub fn timestamp_micros(value: &Value, timezone: &str) -> Result<Timestamp> {
    match value {
        Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) => {
            query_clock_instant(value, timezone)?.as_micros()
        }
        Value::Timestamp {
            value,
            unit,
            timezone: Some(_),
        } => unit.timestamp_micros(*value),
        Value::Timestamp {
            value,
            unit,
            timezone: None,
        } => {
            let instant = query_clock_instant(
                &Value::Timestamp {
                    value: *value,
                    unit: *unit,
                    timezone: None,
                },
                timezone,
            )?;
            instant.as_micros()
        }
        Value::Utf8(text) => parse_timestamp(text, timezone),
        _ => Err(Anomaly::incorrect(
            "xtdb.expression/function-type-mismatch",
            "Expected a date, timestamp, or temporal string",
        )),
    }
}

/// Resolves a query clock without narrowing its fractional precision.
pub fn query_clock_instant(value: &Value, timezone: &str) -> Result<Instant> {
    if let Some(days) = value.date_days() {
        return parse_zone(timezone)?
            .resolve_local(CivilDateTime::midnight(CivilDate::from_epoch_day(days)?), None);
    }
    match value {
        Value::Timestamp {
            value,
            unit,
            timezone: source_zone,
        } => {
            let hz = unit.units_per_second();
            let seconds = value.div_euclid(hz);
            let nanos = (value.rem_euclid(hz) * (1_000_000_000 / hz)) as u32;
            if source_zone.is_some() {
                Instant::new(seconds, nanos)
            } else {
                let local = CivilDateTime::from_epoch_second(seconds, nanos)?;
                parse_zone(timezone)?.resolve_local(local, None)
            }
        }
        Value::Utf8(text) => parse_query_clock(text, timezone),
        _ => Err(Anomaly::incorrect(
            "xtdb.expression/function-type-mismatch",
            "Expected a date, timestamp, or temporal string",
        )),
    }
}

/// Converts an epoch day count to raw timestamp ticks in `unit`, respecting `zoned` and `timezone`.
pub fn cast_date_timestamp_ticks(
    days: i64,
    unit: TimeUnit,
    zoned: bool,
    timezone: &str,
) -> Result<i64> {
    let seconds = if zoned {
        parse_zone(timezone)?.start_of_day(CivilDate::from_epoch_day(days)?)?
    } else {
        days.checked_mul(86_400).ok_or_else(overflow)?
    };
    seconds.checked_mul(unit.units_per_second()).ok_or_else(overflow)
}

fn rescale_units(value: i64, source: TimeUnit, target: TimeUnit) -> Result<i64> {
    let scaled = (i128::from(value) * i128::from(target.units_per_second()))
        .div_euclid(i128::from(source.units_per_second()));
    i64::try_from(scaled).map_err(|_| overflow())
}

/// Casts a selected plain text or timestamp Arrow cell to raw storage ticks of a declared timestamp.
pub fn cast_bound_timestamp(
    cell: ArrowCell<'_>,
    unit: TimeUnit,
    zoned: bool,
    timezone: &str,
) -> Result<Option<i64>> {
    if !cell.field.metadata().is_empty() || cell.array.is_null(cell.row) {
        return Ok(None);
    }
    let DataType::Timestamp(source_unit, zone) = cell.field.data_type() else {
        return cell
            .utf8()
            .map(|text| {
                let instant = parse_query_clock(text, timezone)?;
                let hz = unit.units_per_second();
                let ticks = i128::from(instant.seconds()) * i128::from(hz)
                    + i128::from(instant.nanos()) * i128::from(hz) / 1_000_000_000;
                i64::try_from(ticks).map_err(|_| overflow())
            })
            .transpose();
    };
    let (raw, source) = match source_unit {
        ArrowUnit::Second => (
            cell.array
                .as_primitive::<TimestampSecondType>()
                .value(cell.row),
            TimeUnit::Second,
        ),
        ArrowUnit::Millisecond => (
            cell.array
                .as_primitive::<TimestampMillisecondType>()
                .value(cell.row),
            TimeUnit::Millisecond,
        ),
        ArrowUnit::Microsecond => (
            cell.array
                .as_primitive::<TimestampMicrosecondType>()
                .value(cell.row),
            TimeUnit::Microsecond,
        ),
        ArrowUnit::Nanosecond => (
            cell.array
                .as_primitive::<TimestampNanosecondType>()
                .value(cell.row),
            TimeUnit::Nanosecond,
        ),
    };
    if source == unit && zone.is_some() == zoned {
        return Ok(Some(raw));
    }
    if zone.is_some() == zoned {
        return rescale_units(raw, source, unit).map(Some);
    }
    let value = Value::Timestamp {
        value: raw,
        unit: source,
        timezone: zone.as_ref().map(|z| z.to_string()),
    };
    let target = LogicalType::Scalar(ScalarType::Timestamp {
        unit,
        timezone: zoned.then(|| timezone.to_owned()),
    });
    match cast(&value, &target, timezone)? {
        Value::Timestamp { value, .. } => Ok(Some(value)),
        _ => Err(overflow()),
    }
}

/// Casts a single [`Value`] to `target` in `timezone` using the unified [`CastPlan`] service.
pub fn cast(value: &Value, target: &LogicalType, timezone: &str) -> Result<Value> {
    if matches!(value, Value::Null | Value::Undefined) {
        return Ok(Value::Null);
    }
    let zone = parse_zone(timezone)?;
    let target = target.unencoded();
    let inner = match &target {
        LogicalType::Maybe(inner) => inner.as_ref(),
        other => other,
    };
    let cast_target = match inner {
        LogicalType::Scalar(ScalarType::Decimal {
            precision,
            scale,
            bit_width,
        }) => CastTarget::Decimal {
            precision: *precision,
            scale: *scale,
            bit_width: *bit_width,
        },
        LogicalType::Scalar(ScalarType::Timestamp { unit, timezone }) => CastTarget::Timestamp {
            unit: *unit,
            timezone: timezone.clone(),
            precision: None,
        },
        LogicalType::Scalar(ScalarType::Time { unit, .. }) => CastTarget::Time {
            unit: *unit,
            precision: None,
        },
        LogicalType::Scalar(ScalarType::RegClass) => CastTarget::RegClass,
        LogicalType::Scalar(ScalarType::RegProc) => CastTarget::RegProc,
        LogicalType::Scalar(ScalarType::Oid) => CastTarget::Oid,
        other => CastTarget::Logical(other.clone()),
    };
    let plan = CastPlan::plan(&value.logical_type(), &cast_target)?;
    let budget = MemoryBudget::new(64 << 20);
    let scope = AllocationScope::new(&budget)?;
    let path: [String; 0] = [];
    let ctx = EvalContext {
        timezone: zone,
        statement_instant: StatementInstant::pinned(Instant::default()),
        entropy: &UnsupportedEntropy,
        budget: &budget,
        allocation: &scope,
        cancellation: &NeverCancelled,
        names: &EmptyCatalogNames,
        principal: "",
        database: "",
        search_path: &path,
        server_version: "",
    };
    plan.apply_value(value, &ctx)
}

/// Returns the converted float child and its observed element type for a one-row Arrow list binding.
pub fn cast_bound_float_list(
    cell: ArrowCell<'_>,
    target: &LogicalType,
    allocation: &AllocationScope,
    backing: Option<&Arc<MemoryReservation>>,
) -> Result<Option<(LogicalType, ArrayRef, bool)>> {
    let target = match target {
        LogicalType::Maybe(target) => target.as_ref(),
        target => target,
    };
    let LogicalType::List {
        kind: ListKind::List,
        element,
    } = target
    else {
        return Ok(None);
    };
    let target_scalar = match plain_type(element.as_ref()) {
        LogicalType::Scalar(scalar @ (ScalarType::F32 | ScalarType::F64)) => scalar.clone(),
        _ => return Ok(None),
    };
    if !matches!(
        cell.sequence_kind(),
        Some(ListKind::List | ListKind::FixedSizeList(_))
    ) || cell.is_null()?
    {
        return Ok(None);
    }
    let Some((field, values, range)) = cell.sequence_range() else {
        return Ok(None);
    };
    let values = values.slice(range.start, range.len());
    let Some(source) = source_float_scalar(field, values.as_ref()) else {
        return Ok(None);
    };
    if source.is_empty() {
        return Ok(None);
    }
    let (data_type, width) = if target_scalar == ScalarType::F32 {
        (DataType::Float32, 4usize)
    } else {
        (DataType::Float64, 8usize)
    };
    let payload = values.len().checked_mul(width).ok_or_else(overflow)?;
    let validity = values.len().div_ceil(8);
    let visible = if values.null_count() == 0 {
        payload
    } else {
        payload.checked_add(validity).ok_or_else(overflow)?
    };
    let shared = values.data_type() == &data_type
        && backing.is_some_and(|lease| {
            lease.bytes().max(values.get_buffer_memory_size())
                <= visible.saturating_mul(2).saturating_add(4096)
        });
    let array: ArrayRef = if shared {
        allocation.reserve(256)?;
        match target_scalar {
            ScalarType::F32 => Arc::new(primitive_view::<Float32Type>(values.as_ref())),
            _ => Arc::new(primitive_view::<Float64Type>(values.as_ref())),
        }
    } else {
        allocation.reserve(payload.checked_add(validity + 256).ok_or_else(overflow)?)?;
        match target_scalar {
            ScalarType::F32 => Arc::new(convert_float::<Float32Type>(values.as_ref(), |n| n as f32)),
            _ => Arc::new(convert_float::<Float64Type>(values.as_ref(), |n| n)),
        }
    };
    let element_ty = LogicalType::Scalar(target_scalar);
    let element_ty = if array.null_count() == 0 {
        element_ty
    } else {
        element_ty.maybe()
    };
    Ok(Some((element_ty, array, shared)))
}

fn plain_type(ty: &LogicalType) -> &LogicalType {
    match ty {
        LogicalType::RunEndEncoded { value, .. } => plain_type(value),
        _ => ty,
    }
}

fn absent_child(child: &dyn Array, row: usize) -> bool {
    child.data_type() == &DataType::Null || child.is_null(row)
}

fn source_float_scalar(field: &Field, values: &dyn Array) -> Option<Vec<ScalarType>> {
    if !field.metadata().is_empty() {
        return None;
    }
    let scalar = |ty: &DataType| {
        Some(match ty {
            DataType::Int8 => ScalarType::I8,
            DataType::Int16 => ScalarType::I16,
            DataType::Int32 => ScalarType::I32,
            DataType::Int64 => ScalarType::I64,
            DataType::Float16 => ScalarType::F16,
            DataType::Float32 => ScalarType::F32,
            DataType::Float64 => ScalarType::F64,
            _ => return None,
        })
    };
    match values.data_type() {
        _ if ListValue::supports_float_union(values.data_type()) => {
            let union = values.as_any().downcast_ref::<UnionArray>()?;
            let mut seen = Vec::with_capacity(2);
            for row in 0..union.len() {
                let child = union.child(union.type_id(row));
                if absent_child(child.as_ref(), union.value_offset(row)) {
                    continue;
                }
                let ty = scalar(child.data_type())?;
                if !seen.contains(&ty) {
                    seen.push(ty);
                }
            }
            Some(seen)
        }
        ty => {
            let scalar = scalar(ty)?;
            Some(if values.null_count() == values.len() {
                Vec::new()
            } else {
                vec![scalar]
            })
        }
    }
}

fn primitive_view<T: ArrowPrimitiveType>(values: &dyn Array) -> PrimitiveArray<T> {
    let values = values.as_primitive::<T>();
    let nulls = (values.null_count() != 0)
        .then(|| values.nulls().expect("nullable primitive").clone());
    PrimitiveArray::new(values.values().clone(), nulls)
}

fn convert_float<T: ArrowPrimitiveType>(
    values: &dyn Array,
    through: impl Fn(f64) -> T::Native,
) -> PrimitiveArray<T> {
    fn each<S: ArrowPrimitiveType, T: ArrowPrimitiveType>(
        values: &dyn Array,
        cast: impl Fn(S::Native) -> T::Native,
    ) -> PrimitiveArray<T> {
        values
            .as_primitive::<S>()
            .iter()
            .map(|value| value.map(&cast))
            .collect()
    }
    let same = |child: &dyn Array, row: usize| {
        (child.data_type() == &T::DATA_TYPE).then(|| child.as_primitive::<T>().value(row))
    };
    match values.data_type() {
        ty if *ty == T::DATA_TYPE => each::<T, T>(values, |number| number),
        DataType::Int8 => each::<Int8Type, T>(values, |number| through(f64::from(number))),
        DataType::Int16 => each::<Int16Type, T>(values, |number| through(f64::from(number))),
        DataType::Int32 => each::<Int32Type, T>(values, |number| through(f64::from(number))),
        DataType::Int64 => each::<Int64Type, T>(values, |number| through(number as f64)),
        DataType::Float16 => each::<Float16Type, T>(values, |number| through(number.to_f64())),
        DataType::Float32 => each::<Float32Type, T>(values, |number| through(f64::from(number))),
        DataType::Float64 => each::<Float64Type, T>(values, &through),
        _ => {
            let union = values
                .as_any()
                .downcast_ref::<UnionArray>()
                .expect("float union source");
            let view = ListView::Union(union);
            (0..union.len())
                .map(|row| {
                    let child = union.child(union.type_id(row));
                    let offset = union.value_offset(row);
                    if absent_child(child.as_ref(), offset) {
                        return None;
                    }
                    same(child.as_ref(), offset).or_else(|| view.float_component(row).map(&through))
                })
                .collect()
        }
    }
}

/// Three-valued SQL equality in UTC via `rtdb_value::order::OrderKey`.
pub fn sql_eq(
    left: &Value,
    right: &Value,
    allocation: &AllocationScope,
) -> Result<Option<bool>> {
    sql_eq_in_timezone(left, right, "UTC", allocation)
}

/// Three-valued SQL equality in `timezone` via `rtdb_value::order::OrderKey`.
pub fn sql_eq_in_timezone(
    left: &Value,
    right: &Value,
    timezone: &str,
    _allocation: &AllocationScope,
) -> Result<Option<bool>> {
    if matches!(left, Value::Null | Value::Undefined)
        || matches!(right, Value::Null | Value::Undefined)
    {
        return Ok(None);
    }
    let zone = parse_zone(timezone)?;
    let ka = OrderKey::from_value(left, zone.clone())?;
    let kb = OrderKey::from_value(right, zone)?;
    Ok(ka.sql_eq(&kb))
}

/// Null-safe SQL equality (`IS NOT DISTINCT FROM`) in UTC.
pub fn null_eq(left: &Value, right: &Value, allocation: &AllocationScope) -> Result<bool> {
    null_eq_in_timezone(left, right, "UTC", allocation)
}

/// Null-safe SQL equality (`IS NOT DISTINCT FROM`) in `timezone`.
pub fn null_eq_in_timezone(
    left: &Value,
    right: &Value,
    timezone: &str,
    allocation: &AllocationScope,
) -> Result<bool> {
    let ln = matches!(left, Value::Null | Value::Undefined);
    let rn = matches!(right, Value::Null | Value::Undefined);
    if ln || rn {
        return Ok(ln && rn);
    }
    Ok(sql_eq_in_timezone(left, right, timezone, allocation)? == Some(true))
}

fn coefficient(value: &DecimalValue) -> BigInt {
    BigInt::from_signed_bytes_be(&value.unscaled)
}

fn digits(value: &BigInt) -> usize {
    value.to_str_radix(10).trim_start_matches('-').len()
}

fn power10(exponent: i64) -> Result<BigInt> {
    Ok(BigInt::from(10u8).pow(u32::try_from(exponent).map_err(|_| overflow())?))
}

fn physical_digits(bit_width: u16) -> Result<usize> {
    match bit_width {
        32 => Ok(10),
        64 => Ok(19),
        128 => Ok(39),
        256 => Ok(77),
        _ => Err(overflow()),
    }
}

fn store_coefficient(
    value: BigInt,
    precision: i32,
    scale: i32,
    bit_width: u16,
) -> Result<DecimalValue> {
    physical_digits(bit_width)?;
    let bytes = value.to_signed_bytes_be();
    let width = usize::from(bit_width / 8);
    if bytes.len() > width {
        return Err(overflow());
    }
    let mut padded = vec![if value.sign() == Sign::Minus { 0xff } else { 0 }; width - bytes.len()];
    padded.extend(bytes);
    DecimalValue::new(padded, precision, scale, bit_width)
}

fn align(value: BigInt, shift: i64, maximum: usize) -> Result<BigInt> {
    if value.is_zero() {
        return Ok(value);
    }
    if digits(&value) as i64 + shift > maximum as i64 {
        return Err(overflow());
    }
    Ok(value * power10(shift)?)
}

/// Infers 32/128 or 64/256 precision/width from decimal coefficient digits.
pub fn infer_decimal(value: &DecimalValue) -> Result<DecimalValue> {
    physical_digits(value.bit_width)?;
    if value.unscaled.len() != usize::from(value.bit_width / 8) {
        return Err(overflow());
    }
    let coeff = coefficient(value);
    let count = digits(&coeff);
    let (precision, bit_width) = match count {
        0..=32 => (32, 128),
        33..=64 => (64, 256),
        _ => return Err(Anomaly::unsupported("", format!("Unsupported precision: {count}"))),
    };
    store_coefficient(coeff, precision, value.scale, bit_width)
}

/// Accumulates one decimal cell into an aggregate sum without losing precision.
pub fn decimal_sum(
    previous: Option<&DecimalValue>,
    input: Option<&DecimalValue>,
    precision: i32,
    scale: i32,
    bit_width: u16,
) -> Result<DecimalValue> {
    let maximum = physical_digits(bit_width)?;
    for value in [previous, input].into_iter().flatten() {
        physical_digits(value.bit_width)?;
        if value.unscaled.len() != usize::from(value.bit_width / 8) {
            return Err(overflow());
        }
    }
    if previous.is_some_and(|value| {
        value.precision != precision || value.scale != scale || value.bit_width != bit_width
    }) {
        return Err(overflow());
    }
    let left = previous.map(coefficient).unwrap_or_default();
    let right = input.map(coefficient).unwrap_or_default();
    let input_scale = input.map_or(0, |value| value.scale);
    let result_scale = scale.max(input_scale);
    let maximum = maximum.max(digits(&left)).max(digits(&right)) + 1;
    let result = align(left, i64::from(result_scale) - i64::from(scale), maximum)?
        + align(right, i64::from(result_scale) - i64::from(input_scale), maximum)?;
    store_coefficient(result, precision, scale, bit_width)
}

/// Rounds a decimal to binary64, retaining signed underflow and IEEE infinities.
pub fn decimal_to_f64(value: &DecimalValue) -> f64 {
    rtdb_value::decimal_float::decimal_bytes_to_f64(&value.unscaled, value.scale)
}

/// Formats an ordinary Arrow string or floating-point list with SQL `str` semantics.
pub fn arrow_text(cell: ArrowCell<'_>, allocation: &AllocationScope) -> Result<Option<String>> {
    if let Some(text) = cell.utf8() {
        allocation.reserve(
            text.len()
                .checked_mul(4)
                .and_then(|bytes| bytes.checked_add(4096))
                .ok_or_else(overflow)?,
        )?;
        return Ok(Some(text.to_owned()));
    }
    let Some((view, range)) = cell.float_list_span() else {
        return Ok(None);
    };
    let width = match view {
        ListView::F32(_) => 4usize,
        ListView::F64(_) => 8usize,
        ListView::Union(array)
            if matches!(
                array.data_type(),
                DataType::Union(fields, UnionMode::Dense)
                    if fields
                        .iter()
                        .all(|(_, field)| field.data_type() != &DataType::Null || field.is_nullable())
            ) =>
        {
            16usize
        }
        _ => return Ok(None),
    };
    let bytes = range
        .len()
        .checked_mul(4096 + 64 * (std::mem::size_of::<Value>() + width))
        .and_then(|bytes| bytes.checked_add(8192))
        .ok_or_else(overflow)?;
    allocation.reserve(bytes)?;
    let single = |value: f32| rtdb_value::float_text::java_f32_text(value);
    let double = |value: f64| rtdb_value::float_text::java_f64_text(value);
    let mut output = String::from("[");
    let mut first = true;
    for row in range {
        if !first {
            output.push(' ');
        }
        first = false;
        let part = match view {
            ListView::F32(array) => array.is_valid(row).then(|| single(array.value(row))),
            ListView::F64(array) => array.is_valid(row).then(|| double(array.value(row))),
            ListView::Union(array) => {
                let leg = array.child(array.type_id(row));
                let offset = array.value_offset(row);
                if leg.is_null(offset) {
                    None
                } else {
                    match leg.data_type() {
                        DataType::Float32 => {
                            Some(single(leg.as_primitive::<Float32Type>().value(offset)))
                        }
                        DataType::Float64 => {
                            Some(double(leg.as_primitive::<Float64Type>().value(offset)))
                        }
                        _ => None,
                    }
                }
            }
            _ => unreachable!(),
        };
        match part {
            Some(text) => output.push_str(&text),
            None => output.push_str("nil"),
        }
    }
    output.push(']');
    Ok(Some(output))
}

/// Evaluates three-valued SQL truth to a filter boolean (`true` only for `Value::Bool(true)`).
pub fn is_true(value: &Value) -> Result<bool> {
    match value {
        Value::Bool(value) => Ok(*value),
        Value::Null | Value::Undefined => Ok(false),
        _ => Err(Anomaly::incorrect(
            "xtdb.expression/function-type-mismatch",
            "Boolean predicate requires a boolean value",
        )),
    }
}

/// Builds an explicit-corpus BM25 [`Scorer`] from validated statistics values.
pub fn search_corpus_scorer(
    query: Query,
    documents: &Value,
    tokens: &Value,
    frequencies: &Value,
) -> Result<Scorer> {
    let invalid = || {
        Anomaly::incorrect(
            "rtdb.lang/invalid-search-corpus",
            "Search statistics require nonnegative counts and one document frequency per search term",
        )
    };
    let count = |value: &Value| {
        integer(value)
            .and_then(|value| u64::try_from(value).ok())
            .ok_or_else(invalid)
    };
    let Value::List(list) = frequencies else {
        return Err(invalid());
    };
    let documents = count(documents)?;
    let tokens = count(tokens)?;
    if list.len() != query.terms().len() {
        return Err(invalid());
    }
    let frequencies = query
        .terms()
        .iter()
        .zip(list.iter())
        .map(|(term, value)| {
            let frequency = count(value.as_ref())?;
            if frequency > documents || frequency > tokens {
                return Err(invalid());
            }
            Ok((term.clone(), frequency))
        })
        .collect::<Result<_>>()?;
    let corpus = Corpus {
        documents,
        tokens,
        frequencies,
    };
    Ok(Scorer::new(query, Statistics::Supplied(&corpus)))
}

/// Evaluates a single built-in scalar callable by canonical name against `args` under `ctx`.
pub fn scalar_call(name: &str, args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let catalog = FunctionCatalog::shared_builtins();
    let lower = name.to_ascii_lowercase().replace('-', "_");
    let Some(Resolved::Scalar(id)) = catalog.resolve(&lower) else {
        return Err(Anomaly::incorrect(
            "xtdb/unknown-function",
            format!("Unknown scalar function '{name}'"),
        ));
    };
    let arg_types: Vec<LogicalType> = args.iter().map(Value::logical_type).collect();
    let Selected::Compute {
        dispatch,
        result_type,
    } = catalog.select_scalar(id, &arg_types)?
    else {
        return Err(Anomaly::fault(
            "rtdb.lang/effect-in-scalar-call",
            format!("Callable '{name}' is an effect and cannot be invoked synchronously"),
        ));
    };
    let handle = match dispatch {
        ComputeDispatch::Single(h) => h,
        ComputeDispatch::PerLeg(legs) => legs
            .first()
            .map(|(_, h)| *h)
            .ok_or_else(|| Anomaly::fault("rtdb.lang/empty-dispatch", "Empty PerLeg dispatch"))?,
    };
    catalog
        .compute_overload(handle)?
        .kernel
        .eval_row(args, &result_type, ctx)
}

/// Pre-normalized vector for repeated cosine-distance scoring across batch rows.
pub struct CosineVector {
    components: Vec<f64>,
    squared: f64,
}

impl CosineVector {
    pub fn prepare<'a>(
        values: impl Iterator<Item = &'a Value> + Clone,
        dimensions: usize,
    ) -> Result<Self> {
        Self::prepare_components(
            values.map(|v| {
                rtdb_value::numeric::number(v)
                    .filter(|n| n.is_finite())
                    .ok_or_else(|| {
                        Anomaly::incorrect(
                            "rtdb.vector/component",
                            "Vector components must be finite numbers",
                        )
                    })
            }),
            dimensions,
        )
    }

    pub fn prepare_value(value: &Value) -> Result<Self> {
        let view = match value {
            Value::List(_) | Value::FixedSizeList(_) => value.list_view().unwrap(),
            _ => {
                return Err(Anomaly::incorrect(
                    "rtdb.vector/type",
                    "Cosine distance requires numeric lists",
                ));
            }
        };
        Self::prepare_components(
            (0..view.len()).map(|index| {
                let item = view.get(index).unwrap();
                rtdb_value::numeric::number(item.as_ref())
                    .filter(|n| n.is_finite())
                    .ok_or_else(|| {
                        Anomaly::incorrect(
                            "rtdb.vector/component",
                            "Vector components must be finite numbers",
                        )
                    })
            }),
            view.len(),
        )
    }

    pub fn prepare_components(
        values: impl Iterator<Item = Result<f64>>,
        dimensions: usize,
    ) -> Result<Self> {
        let mut scale = 0.0_f64;
        let mut components = Vec::with_capacity(dimensions);
        for value in values {
            let value = value?;
            if !value.is_finite() {
                return Err(Anomaly::incorrect(
                    "rtdb.vector/component",
                    "Vector components must be finite numbers",
                ));
            }
            scale = scale.max(value.abs());
            components.push(value);
        }
        if scale == 0.0 {
            return Err(Anomaly::incorrect(
                "rtdb.vector/zero-norm",
                "Cosine distance requires a nonzero vector",
            ));
        }
        let mut squared = 0.0;
        for value in &mut components {
            *value /= scale;
            squared += *value * *value;
        }
        Ok(Self {
            components,
            squared,
        })
    }

    pub fn dimensions(&self) -> usize {
        self.components.len()
    }

    pub fn score(&self, values: impl ExactSizeIterator<Item = f64> + Clone) -> Option<f64> {
        if values.len() != self.dimensions() {
            return None;
        }
        let scale = values.clone().try_fold(0.0_f64, |scale, value| {
            value.is_finite().then(|| scale.max(value.abs()))
        })?;
        if scale == 0.0 {
            return None;
        }
        let mut dot = 0.0;
        let mut squared = 0.0;
        for (value, prepared) in values.zip(&self.components) {
            let value = value / scale;
            dot += value * prepared;
            squared += value * value;
        }
        let similarity = dot / (squared * self.squared).sqrt();
        Some(1.0 - similarity.clamp(-1.0, 1.0))
    }
}
