use std::fmt::Display;

use arrow_array::{
    BooleanArray, PrimitiveArray,
    types::{Float64Type, Int8Type, Int16Type, Int32Type, Int64Type},
};
use rtdb_columnar::{ChargedColumn, FundedColumnBuilder, FundedStringBuilder};
use {rtdb_storage_encoding::{
    coercion::{Width, narrowed},
    calendar::{CivilDate, CivilDateTime, DateUnit, MILLIS_PER_DAY},
    cut_tick::{Cut, cut_tick},
    decimal_float::decimal_bytes_to_f64,
    decimal_text::{decimal_text, hexadecimal_digit},
    id::Keyword,
    instant_text::Instant,
    logical::{LogicalType, ScalarType, TimeUnit},
    numeric::{integer, number, real},
    temporal_text,
    value::Value,
    zone::ZoneId,
}, rtdb_scalar::decimal_shape::DecimalShape, rtdb_value::error::{Anomaly, Result}};
use super::{CastPlan, cast_err, kind_of, kind_of_target, cast_to_target};

use crate::lift::check_row;
use crate::arrow_kernel::{ArrowInput, NumericInput, SignedInput, filled_column, primitive_column};
use crate::cast_step::{self, ArrowIntCastKind, TimestampZoneStep};
use crate::cast_table::{Cast, Kind, cast_of};
use crate::context::EvalContext;
use crate::errors::overflow;
use crate::kernel::Operand;
use crate::types::{CastTarget, CastTimezone, SqlInteger};
use crate::decimal::{decimal_at, decimal_from_text};

impl CastPlan {
    /// Applies this cast plan to one [`Value`] under `ctx`.
    pub fn apply_value(&self, value: &Value, ctx: &EvalContext<'_>) -> Result<Value> {
        apply_cast_value(value, &self.target, ctx)
    }

    fn arrow_int_kind(target: &ScalarType) -> ArrowIntCastKind {
        match target {
            ScalarType::I8 => cast_step::classify_arrow_int_cast(8, true),
            ScalarType::I16 => cast_step::classify_arrow_int_cast(16, true),
            ScalarType::I32 => cast_step::classify_arrow_int_cast(32, true),
            ScalarType::I64 => cast_step::classify_arrow_int_cast(64, true),
            _ => cast_step::classify_arrow_int_cast(0, false),
        }
    }

    fn try_apply_arrow_signed(target: &ScalarType, operand: Operand<'_>, len: usize, ctx: &EvalContext<'_>) -> Result<Option<ChargedColumn>> {
        SignedInput::new(operand).map_or(Ok(None), |input| Self::signed_column(target, input, len, ctx))
    }

    fn signed_column(target: &ScalarType, input: SignedInput<'_>, len: usize, ctx: &EvalContext<'_>) -> Result<Option<ChargedColumn>> {
        let checked = |row, width| input.get(row).map(|v| narrowed(v.into(), width).map_err(Anomaly::from)).transpose();
        match Self::arrow_int_kind(target) {
            ArrowIntCastKind::I8 => primitive_column::<Int8Type>(len, ctx, |row| Ok(checked(row, Width::W8)?.map(|v| v as i8))).map(Some),
            ArrowIntCastKind::I16 => primitive_column::<Int16Type>(len, ctx, |row| Ok(checked(row, Width::W16)?.map(|v| v as i16))).map(Some),
            ArrowIntCastKind::I32 => primitive_column::<Int32Type>(len, ctx, |row| Ok(checked(row, Width::W32)?.map(|v| v as i32))).map(Some),
            ArrowIntCastKind::I64 => primitive_column::<Int64Type>(len, ctx, |row| Ok(input.get(row))).map(Some),
            ArrowIntCastKind::Unsupported => Ok(None),
        }
    }

    fn arrow_scalar_target(&self) -> Option<ScalarType> {
        match &self.target {
            CastTarget::Logical(LogicalType::Scalar(target)) => Some(target.clone()),
            CastTarget::SqlInteger(integer) => Some(integer.scalar_type()),
            CastTarget::SqlText => Some(ScalarType::Utf8),
            _ => None,
        }
    }

    fn eligible_arrow_target(&self, operand: Operand<'_>) -> Option<ScalarType> {
        let target = self.arrow_scalar_target();
        let (column, plain) = match operand {
            Operand::Column { field, .. } => (true, field.metadata().is_empty()),
            _ => (false, false),
        };
        let eligible = cast_step::arrow_cast_eligible(target.is_some(), column, plain);
        target.filter(|_| eligible)
    }

    /// Applies a direct Arrow cast where the physical source and SQL cast agree.
    pub fn try_apply_arrow(
        &self,
        operand: Operand<'_>,
        len: usize,
        ctx: &EvalContext<'_>,
    ) -> Result<Option<ChargedColumn>> {
        let Some(target) = self.eligible_arrow_target(operand) else { return Ok(None); };
        match (target, &self.target) {
            (ScalarType::Utf8, CastTarget::SqlText) => sql_text_column(operand, len, ctx),
            (ScalarType::Utf8, _) => numeric_text_column(operand, len, ctx),
            (ScalarType::F64, _) => NumericInput::new(operand)
                .map(|input| primitive_column::<Float64Type>(len, ctx, |row| Ok(input.get(row)))).transpose(),
            (target, _) => Self::try_apply_arrow_signed(&target, operand, len, ctx),
        }
    }

}

fn display_column<V: Display>(
    len: usize,
    ctx: &EvalContext<'_>,
    cell: impl Fn(usize) -> Option<V>,
) -> Result<ChargedColumn> {
    // One temporary display string at a time, including fixed-point notation for subnormal floats.
    let _scratch = ctx.budget.reserve(400)?;
    filled_column(len, ctx, |credit| {
        let mut output = FundedStringBuilder::new(credit);
        for row in 0..len {
            check_row(row, ctx)?;
            output.append_option(cell(row).map(|value| value.to_string()))?;
        }
        output.finish()
    })
}

/// The text that SQL gives a floating value.
struct SqlFloat<F>(F);

impl<F: Copy + Display + Into<f64>> Display for SqlFloat<F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let value: f64 = self.0.into();
        if value.is_infinite() {
            return f.write_str(if value > 0.0 { "Infinity" } else { "-Infinity" });
        }
        self.0.fmt(f)
    }
}

/// The text that SQL gives an infinity, and nothing for any other value.
pub(crate) fn sql_infinity_text(value: &Value) -> Option<String> {
    match value {
        Value::F32(number) if number.is_infinite() => Some(SqlFloat(*number).to_string()),
        Value::F64(number) if number.is_infinite() => Some(SqlFloat(*number).to_string()),
        _ => None,
    }
}

fn sql_text_column(operand: Operand<'_>, len: usize, ctx: &EvalContext<'_>) -> Result<Option<ChargedColumn>> {
    match NumericInput::new(operand) {
        Some(NumericInput::F32(input)) => {
            display_column(len, ctx, |row| input.get(row, PrimitiveArray::value).map(SqlFloat)).map(Some)
        }
        Some(NumericInput::F64(input)) => {
            display_column(len, ctx, |row| input.get(row, PrimitiveArray::value).map(SqlFloat)).map(Some)
        }
        _ => numeric_text_column(operand, len, ctx),
    }
}

fn numeric_text_column(operand: Operand<'_>, len: usize, ctx: &EvalContext<'_>) -> Result<Option<ChargedColumn>> {
    if let Some(input) = NumericInput::new(operand) {
        return match input {
            NumericInput::Integer(input) => display_column(len, ctx, |row| input.get(row)),
            NumericInput::F32(input) => display_column(len, ctx, |row| input.get(row, PrimitiveArray::value)),
            NumericInput::F64(input) => display_column(len, ctx, |row| input.get(row, PrimitiveArray::value)),
        }.map(Some);
    }
    ArrowInput::<BooleanArray, bool>::new(operand, |_| None).map(|input| {
        display_column(len, ctx, |row| input.get(row, BooleanArray::value))
    }).transpose()
}

fn integer_width_value(value: &Value) -> Option<Width> {
    use Value as S;
    Some(match value {
        S::I8(_) | S::U8(_) => Width::W8,
        S::I16(_) | S::U16(_) => Width::W16,
        S::I32(_) | S::U32(_) => Width::W32,
        S::I64(_) | S::U64(_) => Width::W64,
        _ => return None,
    })
}

fn kind_of_numeric_value(value: &Value) -> Option<Kind> {
    use Value as S;
    Some(match value {
        S::F16(_) => Kind::HalfFloat,
        S::F32(_) | S::F64(_) => Kind::Float,
        S::Decimal(_) => Kind::Decimal,
        other => return integer_width_value(other).map(|width| {
            crate::cast_table::integer_kind(width, matches!(other, S::I8(_) | S::I16(_) | S::I32(_) | S::I64(_)))
        }),
    })
}

fn kind_of_id_value(value: &Value) -> Option<Kind> {
    Some(match value {
        Value::Keyword(_) => Kind::Keyword,
        Value::Uuid(_) => Kind::Uuid,
        Value::Uri(_) => Kind::Uri,
        Value::Oid(_) | Value::RegClass(_) | Value::RegProc(_) => Kind::Object,
        _ => return None,
    })
}

fn kind_of_temporal_or_id_value(value: &Value) -> Option<Kind> {
    Some(match value {
        Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) => Kind::Date,
        Value::Timestamp { .. } => Kind::Timestamp,
        Value::Time { .. } => Kind::Time,
        other => return span_of_value(other).or_else(|| kind_of_id_value(other)),
    })
}

fn span_of_value(value: &Value) -> Option<Kind> {
    crate::cast_table::span_kind(
        matches!(value, Value::Duration { .. }),
        matches!(value, Value::IntervalYearMonth(_) | Value::IntervalDayTime { .. }
            | Value::IntervalMonthDayNano { .. } | Value::IntervalMonthDayMicro { .. }),
    )
}

/// The kind of a value, as [`kind_of`] gives it for the type of the value. A list or a record has none.
fn kind_of_value(value: &Value) -> Option<Kind> {
    match value {
        Value::Bool(_) => Some(Kind::Bool),
        Value::Utf8(_) => Some(Kind::Text),
        Value::Binary(_) => Some(Kind::Binary),
        Value::FixedSizeBinary(_) => Some(Kind::FixedBinary),
        other => kind_of_numeric_value(other).or_else(|| kind_of_temporal_or_id_value(other)),
    }
}

/// Refuses a value for which `table` has no cast to `to`.
fn check_cast(value: &Value, to: Kind, table: impl Fn(Kind) -> Cast) -> Result<()> {
    match kind_of_value(value).map(table) {
        Some(Cast::Checked | Cast::Total) => Ok(()),
        Some(Cast::Missing) | None => Err(no_cast(to)),
    }
}

fn no_cast_temporal_or_id(to: Kind) -> &'static str {
    match to {
        Kind::Date => "Cannot cast value to date",
        Kind::Timestamp => "Cannot cast value to timestamp",
        Kind::Time => "Cannot cast value to time",
        other => no_cast_span_or_id(other),
    }
}

fn no_cast_span_or_id(to: Kind) -> &'static str {
    match to {
        Kind::Duration => "Cannot cast this value to a duration",
        Kind::Interval => "Cannot cast this value to an interval",
        Kind::Keyword => "Cannot cast value to keyword",
        Kind::Uuid => "Cannot cast value to UUID",
        _ => "Cannot cast value to URI",
    }
}

fn no_cast(to: Kind) -> Anomaly {
    cast_err(match to {
        Kind::Bool => "Cannot cast value to boolean",
        Kind::Signed(_) | Kind::Unsigned(_) | Kind::Object => "Cannot cast value to integer",
        Kind::HalfFloat | Kind::Float => "Cannot cast value to float",
        Kind::Decimal => "Cannot cast value to decimal",
        other => no_cast_bytes_or_temporal(other),
    })
}

fn no_cast_bytes_or_temporal(to: Kind) -> &'static str {
    match to {
        Kind::Text => "Cannot cast value to text",
        Kind::Binary | Kind::FixedBinary => "Cannot cast value to binary",
        other => no_cast_temporal_or_id(other),
    }
}

fn short_signed_common_value(value: &Value, target: &LogicalType, actual: &LogicalType) -> Option<Value> {
    let LogicalType::Scalar(short) = target else { return None; };
    let number = cast_step::signed_common_integer(
        crate::is_signed_integer(target), crate::is_signed_integer(actual), integer(value),
    )?;
    Some(match rtdb_storage_encoding::numeric::integer_value(number, short) {
        Ok(converted) => converted,
        Err(_) => value.clone(),
    })
}

/// `value` in the common type of the arguments that it was picked from. A value that this type holds already, or a type
/// that only the rows decide, changes nothing. An integer past a common integer type stays the number it is: arithmetic is exact
/// up to BIGINT, and the type is judged where the value leaves the expression.
pub(crate) fn in_common_type(value: &Value, common: &LogicalType, ctx: &EvalContext<'_>) -> Result<Value> {
    let common = common.unencoded();
    let actual = value.logical_type();
    if cast_step::in_common_type_identity(common == LogicalType::Nothing, common == actual, common.join(&actual) == common) {
        return Ok(value.clone());
    }
    let target = match common { LogicalType::Maybe(inner) => *inner, common => common };
    if let Some(short) = short_signed_common_value(value, &target, &actual) { return Ok(short); }
    apply_cast_value(value, &CastTarget::fixed(target), ctx)
}

fn cast_to_duration_value(value: &Value, unit: TimeUnit, precision: Option<i64>) -> Result<Value> {
    let (nanos, precision) = duration_input(value, precision)?;
    let quantum = match precision {
        Some(precision) => i128::from(cast_step::fraction_unit(crate::fractional_precision(precision, false)?).1),
        None => 1,
    };
    let nanos_per_tick = 1_000_000_000 / i128::from(unit.units_per_second());
    let ticks = nanos / quantum * quantum / nanos_per_tick;
    Ok(Value::Duration { value: i64::try_from(ticks).map_err(|_| overflow())?, unit })
}

fn duration_input(value: &Value, precision: Option<i64>) -> Result<(i128, Option<i64>)> {
    Ok(match value {
        Value::Duration { value, unit } => (temporal_text::nanos(*value, *unit), None),
        Value::F32(seconds) => (duration_seconds(*seconds)?, None),
        Value::F64(seconds) => (duration_seconds(*seconds)?, None),
        Value::Utf8(text) => (duration_text(text)?, precision),
        _ => return Err(no_cast(Kind::Duration)),
    })
}

fn duration_to_default_interval(ticks: i64, unit: TimeUnit) -> Result<Value> {
    let nanos = i64::try_from(rtdb_storage_encoding::temporal_text::nanos(ticks, unit)).map_err(|_| overflow())?;
    if matches!(unit, TimeUnit::Nanosecond) {
        Ok(Value::IntervalMonthDayNano { months: 0, days: 0, nanoseconds: nanos })
    } else {
        Ok(Value::IntervalMonthDayMicro { months: 0, days: 0, nanoseconds: nanos })
    }
}

fn interval_literal_error(message: Option<&str>) -> Anomaly {
    cast_err(message.unwrap_or("Invalid interval literal"))
}

fn cast_to_interval_default(value: &Value, ctx: &EvalContext<'_>) -> Result<Value> {
    match value {
        Value::IntervalYearMonth(_) | Value::IntervalDayTime { .. } | Value::IntervalMonthDayMicro { .. } | Value::IntervalMonthDayNano { .. } => Ok(value.clone()),
        Value::Utf8(s) => rtdb_storage_encoding::temporal_text::parse_interval_literal(s).map_err(|error| {
            if error.is_overflow() { overflow() } else { interval_literal_error(error.message()) }
        }),
        Value::Duration { value: ticks, unit } => duration_to_default_interval(*ticks, *unit),
        _ => cast_to_scalar(value, &ScalarType::IntervalMonthDayMicro, ctx),
    }
}

fn cast_to_list_target(value: &Value, target: &CastTarget, element: &CastTarget, ctx: &EvalContext<'_>) -> Result<Value> {
    if let Value::Utf8(text) = value {
        target.validate_source(&value.logical_type())?;
        return cast_list_literal(text, element, ctx);
    }
    let Some(view) = value.list_view() else { return Err(cast_err("Expected list value for list cast")); };
    let mut items = Vec::with_capacity(view.len());
    for item in view.iter() { items.push(apply_cast_value(item.as_ref(), element, ctx)?); }
    Ok(Value::list(items))
}

fn cast_list_literal(text: &str, element: &CastTarget, ctx: &EvalContext<'_>) -> Result<Value> {
    let mut items = Vec::new();
    rtdb_storage_encoding::array_text::visit_array(text, |item| {
        let item = item.map_or(Value::Null, |text| Value::Utf8(text.into_owned()));
        items.push(apply_cast_value(&item, element, ctx)?);
        Ok(())
    })?;
    Ok(Value::list(items))
}

fn cast_timestamp_target(value: &Value, unit: TimeUnit, timezone: &CastTimezone, precision: Option<i64>, ctx: &EvalContext<'_>) -> Result<Value> {
    let zone_owned: Option<String> = match timezone {
        CastTimezone::Local => None,
        CastTimezone::Session => Some(ctx.timezone.to_string()),
        CastTimezone::Explicit(z) => Some(z.clone()),
    };
    cast_to_timestamp(value, unit, zone_owned.as_deref(), precision, ctx)
}

fn apply_temporal_or_interval_cast(value: &Value, target: &CastTarget, ctx: &EvalContext<'_>) -> Result<Value> {
    match target {
        CastTarget::Timestamp { unit, timezone, precision } => cast_timestamp_target(value, *unit, timezone, *precision, ctx),
        CastTarget::Time { unit, precision } => cast_to_time(value, *unit, *precision, ctx),
        CastTarget::Duration { unit, precision } => cast_to_duration_value(value, *unit, *precision),
        other => apply_interval_cast(value, other, ctx),
    }
}

fn apply_interval_cast(value: &Value, target: &CastTarget, ctx: &EvalContext<'_>) -> Result<Value> {
    match target {
        CastTarget::Interval(qualifier) => crate::interval_cast::cast(value, qualifier, ctx),
        CastTarget::DeferredInterval(qualifier) => crate::interval_cast::cast(value, &qualifier.resolve(&value.logical_type())?, ctx),
        CastTarget::IntervalDefault => cast_to_interval_default(value, ctx),
        other => apply_logical_or_sql_cast(value, other, ctx),
    }
}

fn apply_with_temporal_precision(value: &Value, target: &CastTarget, precision: &crate::DeferredPrecision, ctx: &EvalContext<'_>) -> Result<Value> {
    let source = value.logical_type();
    target.validate_source(&source)?;
    if target.consumes_temporal_precision(&source) {
        crate::fractional_precision(precision.planning()?, false)?;
        let digits = cast_step::temporal_precision_clamped(precision.execution()?);
        apply_cast_value(value, &target.with_precision(digits)?, ctx)
    } else {
        apply_cast_value(value, target, ctx)
    }
}

fn apply_sql_target_cast(value: &Value, target: &CastTarget, ctx: &EvalContext<'_>) -> Result<Value> {
    match target {
        CastTarget::SqlInteger(integer) => cast_to_sql_integer(value, *integer),
        CastTarget::SqlReal => rtdb_storage_encoding::numeric::sql_real(value).map(Value::F32),
        CastTarget::SqlText => sql_infinity_text(value).map_or_else(|| cast_to_text(value, ctx).map(Value::Utf8), |t| Ok(Value::Utf8(t))),
        other => apply_precision_cast(value, other, ctx),
    }
}

fn apply_precision_cast(value: &Value, target: &CastTarget, ctx: &EvalContext<'_>) -> Result<Value> {
    match target {
        CastTarget::SqlTemporal { target, digits } => cut_fraction(apply_cast_value(value, target, ctx)?, *digits),
        CastTarget::WithTemporalPrecision { target, precision } => apply_with_temporal_precision(value, target, precision, ctx),
        _ => Err(cast_err("Unsupported cast target")),
    }
}

fn apply_logical_or_sql_cast(value: &Value, target: &CastTarget, ctx: &EvalContext<'_>) -> Result<Value> {
    match target {
        CastTarget::List(element) => cast_to_list_target(value, target, element, ctx),
        CastTarget::Logical(ty) => cast_to_logical(value, ty, ctx),
        CastTarget::ExplicitLogical(ty) => { target.validate_source(&value.logical_type())?; cast_to_logical(value, &ty.unencoded(), ctx) }
        other => apply_sql_target_cast(value, other, ctx),
    }
}

fn apply_decimal_default(value: &Value) -> Result<Value> {
    match value {
        Value::Decimal(_) => Ok(value.clone()),
        _ => cast_to_decimal(value, DecimalShape { precision: 64, scale: 9, bit_width: 256 }),
    }
}

fn apply_oid_or_decimal_cast(value: &Value, target: &CastTarget, ctx: &EvalContext<'_>) -> Result<Value> {
    match target {
        CastTarget::RegClass => cast_to_regclass(value, ctx),
        CastTarget::RegProc => cast_to_regproc(value, ctx),
        CastTarget::Oid => cast_to_oid(value),
        other => apply_decimal_cast(value, other, ctx),
    }
}

fn apply_decimal_cast(value: &Value, target: &CastTarget, ctx: &EvalContext<'_>) -> Result<Value> {
    match target {
        CastTarget::DecimalDefault => apply_decimal_default(value),
        CastTarget::Decimal { precision, scale, bit_width } => cast_to_decimal(value, DecimalShape { precision: *precision, scale: *scale, bit_width: *bit_width }),
        other => apply_temporal_or_interval_cast(value, other, ctx),
    }
}

fn apply_cast_value(value: &Value, target: &CastTarget, ctx: &EvalContext<'_>) -> Result<Value> {
    if matches!(value, Value::Null | Value::Undefined) { return Ok(Value::Null); }
    if let Some(to) = kind_of_target(target) { check_cast(value, to, |from| cast_to_target(from, to, target))?; }
    apply_oid_or_decimal_cast(value, target, ctx)
}

fn cast_to_list_logical(value: &Value, element: &LogicalType, ctx: &EvalContext<'_>) -> Result<Value> {
    let Some(view) = value.list_view() else { return Err(cast_err("Expected list value for list cast")); };
    let mut items = Vec::with_capacity(view.len());
    for item in view.iter() { items.push(cast_to_logical(item.as_ref(), element, ctx)?); }
    Ok(Value::list(items))
}

fn cast_to_logical(value: &Value, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<Value> {
    match ty {
        LogicalType::Null | LogicalType::Nothing => Ok(Value::Null),
        LogicalType::Maybe(inner) => cast_to_logical(value, inner, ctx),
        LogicalType::Scalar(scalar) => {
            let to = kind_of(scalar);
            check_cast(value, to, |from| cast_of(from, to))?;
            cast_to_scalar(value, scalar, ctx)
        }
        other => cast_to_composite(value, other, ctx),
    }
}

fn cast_to_composite(value: &Value, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<Value> {
    match ty {
        LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::List, element } => cast_to_list_logical(value, element, ctx),
        LogicalType::Struct(_) | LogicalType::List { .. } if value.logical_type() == *ty => Ok(value.clone()),
        other => Err(cast_err(format!("Unsupported cast target {other:?}"))),
    }
}

fn cast_hex(text: &str) -> Result<Vec<u8>> {
    let error = |message: String| cast_err(message);
    let len = text.encode_utf16().count();
    if !cast_step::hex_length_valid(len) {
        return Err(error(format!("Odd number of characters {len}.")));
    }
    let digit = |(index, unit): (usize, u16)| {
        char::from_u32(u32::from(unit)).and_then(hexadecimal_digit).ok_or_else(|| {
            error(format!("Illegal hexadecimal character 0x{:02X} at index {index}.", unit as u8))
        })
    };
    let mut bytes = Vec::with_capacity(len / 2);
    let mut units = text.encode_utf16().enumerate();
    while let Some(high) = units.next() {
        let high = digit(high)?;
        let low = digit(units.next().ok_or_else(|| error(format!("Odd number of characters {len}.")))?)?;
        bytes.push(cast_step::hex_byte_from_nibbles(high, low));
    }
    Ok(bytes)
}

fn cast_to_binary(value: &Value) -> Result<Value> {
    match value {
        Value::Binary(b) | Value::FixedSizeBinary(b) => Ok(Value::Binary(b.clone())),
        Value::Utf8(s) => cast_hex(s).map(Value::Binary),
        Value::Uuid(u) => Ok(Value::Binary(u.to_vec())),
        _ => Err(no_cast(Kind::Binary)),
    }
}

fn cast_to_uuid(value: &Value) -> Result<Value> {
    match value {
        Value::Uuid(u) => Ok(Value::Uuid(*u)),
        Value::Utf8(s) => uuid::Uuid::parse_str(s.trim()).map(|u| Value::Uuid(*u.as_bytes())).map_err(|_| cast_err(format!("Invalid UUID text: {s}"))),
        Value::Binary(b) | Value::FixedSizeBinary(b) => uuid::Uuid::from_slice(b).map(|u| Value::Uuid(*u.as_bytes())).map_err(|_| cast_err("Cannot cast value to UUID")),
        _ => Err(no_cast(Kind::Uuid)),
    }
}

fn cast_to_uri_or_keyword(value: &Value, is_uri: bool) -> Result<Value> {
    match (is_uri, value) {
        (true, Value::Uri(_)) | (false, Value::Keyword(_)) => Ok(value.clone()),
        (true, Value::Utf8(text)) => {
            rtdb_storage_encoding::uri::UriParts::parse(text)?;
            Ok(Value::Uri(text.clone()))
        }
        (false, Value::Utf8(text)) => Keyword::parse(text).map(Value::Keyword),
        (uri, _) => Err(no_cast(if uri { Kind::Uri } else { Kind::Keyword })),
    }
}

fn cast_to_unsigned_scalar(value: &Value, scalar: &ScalarType) -> Option<Result<Value>> {
    use ScalarType as S;
    Some(match scalar {
        S::U8 => cast_to_i128(value).and_then(|v| u8::try_from(v).map(Value::U8).map_err(|_| overflow())),
        S::U16 => cast_to_i128(value).and_then(|v| u16::try_from(v).map(Value::U16).map_err(|_| overflow())),
        S::U32 => cast_to_i128(value).and_then(|v| u32::try_from(v).map(Value::U32).map_err(|_| overflow())),
        S::U64 => cast_to_i128(value).and_then(|v| u64::try_from(v).map(Value::U64).map_err(|_| overflow())),
        _ => return None,
    })
}

fn cast_to_id_or_other_scalar(value: &Value, scalar: &ScalarType, ctx: &EvalContext<'_>) -> Result<Value> {
    use ScalarType as S;
    match scalar {
        S::Oid => cast_to_oid(value),
        S::RegClass => cast_to_regclass(value, ctx),
        S::RegProc => cast_to_regproc(value, ctx),
        S::Duration(unit) => apply_cast_value(value, &CastTarget::Duration { unit: *unit, precision: None }, ctx),
        other => identical_scalar(value, other),
    }
}

fn identical_scalar(value: &Value, scalar: &ScalarType) -> Result<Value> {
    match scalar {
        other if value.logical_type() == LogicalType::Scalar(other.clone()) => Ok(value.clone()),
        other => Err(cast_err(format!("Unsupported scalar cast target {other:?}"))),
    }
}

fn cast_to_temporal_or_id_scalar(value: &Value, scalar: &ScalarType, ctx: &EvalContext<'_>) -> Result<Value> {
    use ScalarType as S;
    match scalar {
        S::DateDay | S::DateMilli => cast_to_date(value, matches!(scalar, S::DateMilli), ctx),
        S::Timestamp { unit, timezone } => cast_to_timestamp(value, *unit, timezone.as_deref(), None, ctx),
        S::Time { unit, .. } => cast_to_time(value, *unit, None, ctx),
        other => cast_to_named_scalar(value, other, ctx),
    }
}

fn cast_to_named_scalar(value: &Value, scalar: &ScalarType, ctx: &EvalContext<'_>) -> Result<Value> {
    use ScalarType as S;
    match scalar {
        S::Uuid => cast_to_uuid(value),
        S::Uri => cast_to_uri_or_keyword(value, true),
        S::Keyword => cast_to_uri_or_keyword(value, false),
        other => cast_to_id_or_other_scalar(value, other, ctx),
    }
}

fn cast_to_float_or_decimal(value: &Value, scalar: &ScalarType) -> Option<Result<Value>> {
    use ScalarType as S;
    Some(match scalar {
        S::F32 | S::F64 => cast_float(value, scalar),
        S::Decimal { precision, scale, bit_width } => cast_to_decimal(value, DecimalShape { precision: *precision, scale: *scale, bit_width: *bit_width }),
        _ => return None,
    })
}

fn cast_float(value: &Value, scalar: &ScalarType) -> Result<Value> {
    use cast_step::FloatRoute;
    let route = cast_step::float_route(matches!(value, Value::Utf8(_)), matches!(scalar, ScalarType::F32));
    match route {
        FloatRoute::Parse => rtdb_storage_encoding::numeric::cast_number(value, scalar),
        FloatRoute::Real => real(value).map(Value::F32).ok_or_else(|| no_cast(Kind::Float)),
        FloatRoute::Double => cast_to_f64(value).map(Value::F64),
    }
}

fn cast_to_scalar(value: &Value, scalar: &ScalarType, ctx: &EvalContext<'_>) -> Result<Value> {
    let numeric = cast_to_unsigned_scalar(value, scalar).or_else(|| cast_to_float_or_decimal(value, scalar));
    if let Some(result) = numeric { return result; }
    cast_to_basic_scalar(value, scalar, ctx)
}

fn cast_to_basic_scalar(value: &Value, scalar: &ScalarType, ctx: &EvalContext<'_>) -> Result<Value> {
    use ScalarType as S;
    match scalar {
        S::Bool => cast_to_bool(value),
        S::I8 | S::I16 | S::I32 | S::I64 => cast_to_i128(value).and_then(|n| rtdb_storage_encoding::numeric::integer_value(n, scalar)),
        S::Utf8 => cast_to_text(value, ctx).map(Value::Utf8),
        S::Binary => cast_to_binary(value),
        other => cast_to_temporal_or_id_scalar(value, other, ctx),
    }
}

fn cast_to_bool(value: &Value) -> Result<Value> {
    match value {
        Value::Bool(b) => Ok(Value::Bool(*b)),
        Value::Utf8(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "t" | "1" | "yes" | "y" | "on" => Ok(Value::Bool(true)),
            "false" | "f" | "0" | "no" | "n" | "off" => Ok(Value::Bool(false)),
            _ => Err(cast_err(format!("Invalid boolean text: {s}"))),
        },
        _ => integer(value).map(cast_step::integer_truth).map(Value::Bool).ok_or_else(|| no_cast(Kind::Bool)),
    }
}

fn cast_to_i128(value: &Value) -> Result<i128> {
    match value {
        Value::Bool(b) => Ok(i128::from(*b)),
        Value::Oid(o) | Value::RegClass(o) | Value::RegProc(o) => Ok(i128::from(*o)),
        Value::Utf8(s) => s.trim().parse::<i128>().map_err(|_| cast_err(format!("Invalid integer text: {s}"))),
        other => numeric_integer(other),
    }
}

fn numeric_integer(value: &Value) -> Result<i128> {
    match value {
        Value::F32(f) => rtdb_storage_encoding::numeric::float_integer(f64::from(*f)),
        Value::F64(f) => rtdb_storage_encoding::numeric::float_integer(*f),
        Value::Decimal(d) => rtdb_storage_encoding::numeric::decimal_integer(d),
        _ => integer(value).ok_or_else(|| no_cast(Kind::Signed(Width::W64))),
    }
}

/// The nearest integer, whose range is judged after the rounding.
fn cast_to_sql_integer(value: &Value, integer: SqlInteger) -> Result<Value> {
    let nearest = match value {
        Value::F32(number) => rtdb_storage_encoding::numeric::nearest_float_integer(f64::from(*number))?,
        Value::F64(number) => rtdb_storage_encoding::numeric::nearest_float_integer(*number)?,
        Value::Decimal(number) => rtdb_storage_encoding::numeric::nearest_decimal_integer(number)?,
        _ => cast_to_i128(value)?,
    };
    rtdb_storage_encoding::numeric::integer_value(nearest, &integer.scalar_type())
}

fn cast_to_f64(value: &Value) -> Result<f64> {
    if let Some(n) = number(value) {
        return Ok(n);
    }
    match value {
        Value::Decimal(d) => Ok(decimal_bytes_to_f64(&d.unscaled, d.scale)),
        _ => Err(no_cast(Kind::Float)),
    }
}

fn cast_scalar_to_decimal(value: &Value, shape: DecimalShape) -> Result<rtdb_storage_encoding::decimal_text::DecimalValue> {
    match value {
        Value::Decimal(d) => decimal_at(&d.unscaled, d.scale, shape),
        Value::Utf8(s) => decimal_from_text(s.trim(), shape),
        other => decimal_from_number(other, shape),
    }
}

fn decimal_from_number(value: &Value, shape: DecimalShape) -> Result<rtdb_storage_encoding::decimal_text::DecimalValue> {
    match value {
        Value::F32(f) if f.is_finite() => decimal_from_text(&f.to_string(), shape),
        Value::F64(f) if f.is_finite() => decimal_from_text(&f.to_string(), shape),
        _ => integer(value).ok_or_else(|| no_cast(Kind::Decimal))
            .and_then(|n| decimal_at(&n.to_be_bytes(), 0, shape)),
    }
}

/// The nearest decimal of the type, a half away from zero, or an overflow where the type does not hold it.
fn cast_to_decimal(value: &Value, shape: DecimalShape) -> Result<Value> {
    if !cast_step::decimal_precision_valid(shape.precision) { return Err(cast_err("Decimal cast precision must be positive")); }
    if let Value::Decimal(d) = value
        && cast_step::decimal_shape_matches(d.precision, d.scale, d.bit_width, shape.precision, shape.scale, shape.bit_width)
    {
        return Ok(value.clone());
    }
    cast_scalar_to_decimal(value, shape).map(Value::Decimal)
}

/// The coefficient and scale of the shortest decimal that reads back as a finite float.
pub(crate) fn shortest_decimal(value: impl std::fmt::LowerExp) -> Option<(i128, i32)> {
    let text = format!("{value:e}");
    let (digits, exponent) = text.split_once('e')?;
    let places = digits.split_once('.').map_or(0, |(_, fraction)| fraction.len());
    let coefficient = digits.replace('.', "").parse().ok()?;
    Some((coefficient, decimal_scale(places, exponent)?))
}

fn decimal_scale(places: usize, exponent: &str) -> Option<i32> {
    let places = i32::try_from(places).ok()?;
    places.checked_sub(exponent.parse::<i32>().ok()?)
}

/// The nanosecond nearest to a number of seconds, read as its decimal: the double 2.01 lies just below 2.01.
fn duration_seconds(seconds: impl std::fmt::LowerExp) -> Result<i128> {
    shortest_decimal(seconds)
        .and_then(|(digits, scale)| rtdb_scalar::whole_part::nearest_whole(digits, scale - 9))
        .ok_or_else(overflow)
}

fn duration_text(text: &str) -> Result<i128> {
    match temporal_text::DurationLiteral::parse(text) {
        Ok(duration) => Ok(duration.nanoseconds()),
        Err(error) => temporal_text::parse_fixed_duration_interval(text)
            .map_err(|interval| cast_err(interval.message().unwrap_or(&error))),
    }
}

pub(crate) fn cast_to_text(value: &Value, ctx: &EvalContext<'_>) -> Result<String> {
    text_form(value, ctx)?.ok_or_else(|| no_cast(Kind::Text))
}

fn plain_unsigned_text(value: &Value) -> Option<String> {
    Some(match value {
        Value::U8(value) => value.to_string(),
        Value::U16(value) => value.to_string(),
        Value::U32(value) => value.to_string(),
        Value::U64(value) => value.to_string(),
        _ => return None,
    })
}

/// The text of a kind whose every value has one. They are the kinds with a total cast to text ([`cast_of`]).
fn plain_text(value: &Value) -> Option<String> {
    Some(match value {
        Value::Utf8(text) => text.clone(),
        Value::Bool(value) => value.to_string(),
        Value::I8(_) | Value::I16(_) | Value::I32(_) | Value::I64(_) => integer(value)?.to_string(),
        other => return plain_unsigned_text(other),
    })
}

fn catalog_name_text(value: &Value, ctx: &EvalContext<'_>) -> Result<Option<String>> {
    let (oid, name) = match value {
        Value::RegClass(oid) => (oid, ctx.names.format_regclass(*oid)?),
        Value::RegProc(oid) => (oid, ctx.names.format_regproc(*oid)?),
        _ => return Ok(None),
    };
    Ok(Some(match name {
        Some(text) => text,
        None => oid.to_string(),
    }))
}

fn temporal_or_catalog_text(value: &Value, ctx: &EvalContext<'_>) -> Result<Option<String>> {
    Ok(Some(match value {
        Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) => {
            temporal_text::date(value.date_days().ok_or_else(|| cast_err("Date has no epoch day"))?)?
        }
        Value::Timestamp { value, unit, timezone, .. } => {
            let zone_str = timezone.as_ref().map(|_| ctx.timezone.to_string());
            temporal_text::timestamp(temporal_text::nanos(*value, *unit), zone_str.as_deref())?
        }
        Value::Time { value, unit, .. } => temporal_text::time(temporal_text::nanos(*value, *unit))?,
        _ => return catalog_name_text(value, ctx),
    }))
}

/// The text a value is cast to, or `None` for a kind that no cast takes to text.
pub(crate) fn text_form(value: &Value, ctx: &EvalContext<'_>) -> Result<Option<String>> {
    let rendered = plain_text(value).or_else(|| named_text(value)).or_else(|| fractional_text(value));
    if let Some(text) = rendered { return Ok(Some(text)); }
    Ok(Some(match value {
        Value::Binary(bytes) | Value::FixedSizeBinary(bytes) => format!(r"\x{}", rtdb_storage_encoding::ordered_hex::hex_bytes(bytes)),
        other => return temporal_or_catalog_text(other, ctx),
    }))
}

fn fractional_text(value: &Value) -> Option<String> {
    match value {
        Value::F32(v) => Some(v.to_string()),
        Value::F64(v) => Some(v.to_string()),
        Value::Decimal(d) => Some(decimal_text(d)),
        _ => None,
    }
}

fn named_text(value: &Value) -> Option<String> {
    Some(match value {
        Value::Uuid(value) => uuid::Uuid::from_bytes(*value).to_string(),
        Value::Uri(u) => u.clone(),
        Value::Keyword(k) => k.as_str().to_owned(),
        Value::Oid(o) => o.to_string(),
        _ => return None,
    })
}

fn local_clock(ticks: i64, unit: TimeUnit, zoned: bool, ctx: &EvalContext<'_>) -> Result<CivilDateTime> {
    let per_sec = unit.units_per_second();
    let secs = ticks.div_euclid(per_sec);
    let nanos = (ticks.rem_euclid(per_sec) * (1_000_000_000 / per_sec)) as u32;
    if zoned {
        Ok(ctx.timezone.local_datetime(Instant::new(secs, nanos)?)?)
    } else {
        Ok(CivilDateTime::from_epoch_second(secs, nanos)?)
    }
}

fn cast_to_date(value: &Value, millis: bool, ctx: &EvalContext<'_>) -> Result<Value> {
    let day = match value {
        Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) => {
            value.date_days().ok_or_else(|| cast_err("Invalid date value"))?
        }
        Value::Timestamp { value, unit, timezone, .. } => {
            local_clock(*value, *unit, timezone.is_some(), ctx)?.date().epoch_day()
        }
        Value::Utf8(s) => CivilDate::parse_iso(s.trim())
            .map_err(|error| invalid_temporal_string(s, "date", error))?.epoch_day(),
        _ => return Err(no_cast(Kind::Date)),
    };
    date_value(day, millis)
}

fn date_value(day: i64, millis: bool) -> Result<Value> {
    if millis {
        Ok(Value::DateMilli(cast_step::date_millis_checked(day, MILLIS_PER_DAY).ok_or_else(overflow)?))
    } else {
        Ok(Value::calendar_date(CivilDate::from_epoch_day(day)?, DateUnit::Day))
    }
}

pub(crate) fn date_timestamp_ticks(days: i64, unit: TimeUnit, zone: Option<&ZoneId>) -> Result<i64> {
    let date = CivilDate::from_epoch_day(days)?;
    match zone {
        Some(zone) => zone.start_of_day(date)?.checked_mul(unit.units_per_second()).ok_or_else(overflow),
        None => unit.midnight_ticks(days),
    }
}

fn tick_rank(unit: TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

/// The tick of `to` that holds a tick of `from`, before the epoch too.
pub(crate) fn timestamp_ticks(ticks: i64, from: TimeUnit, to: TimeUnit) -> Result<i64> {
    if cast_step::timestamp_rescale_coarsens(tick_rank(to), tick_rank(from)) {
        Ok(ticks.div_euclid(from.units_per_second() / to.units_per_second()))
    } else {
        from.rescale_ticks(ticks, to)
    }
}

/// The tick of `to` at which `zone` reads the local time that `ticks` of `from` state.
pub(crate) fn local_timestamp_ticks(ticks: i64, from: TimeUnit, to: TimeUnit, zone: &ZoneId) -> Result<i64> {
    let second = from.units_per_second();
    let nanos = (ticks.rem_euclid(second) * (1_000_000_000 / second)) as u32;
    let local = CivilDateTime::from_epoch_second(ticks.div_euclid(second), nanos)?;
    instant_timestamp_ticks(zone.resolve_local(local, None)?, to)
}

fn instant_timestamp_ticks(instant: Instant, unit: TimeUnit) -> Result<i64> {
    let per_sec = unit.units_per_second();
    let sub = i64::from(instant.nanos()) / (1_000_000_000 / per_sec);
    cast_step::instant_ticks_checked(instant.seconds(), per_sec, sub).ok_or_else(overflow)
}

pub(crate) fn text_timestamp_ticks(text: &str, unit: TimeUnit, zone: Option<&ZoneId>) -> Result<i64> {
    let zoned = zone.is_some();
    let nanos = rtdb_storage_encoding::sql_time::parse_sql_timestamp_cast(text.trim(), zoned).map_err(|error| {
        if zoned && error.code == rtdb_value::errors::INVALID_TIMESTAMP {
            invalid_temporal_string(text, "timestamp-tz", error)
        } else {
            error
        }
    })?;
    let nanos_per_tick = 1_000_000_000 / i128::from(unit.units_per_second());
    i64::try_from(nanos.div_euclid(nanos_per_tick)).map_err(|_| overflow())
}

fn invalid_temporal_string(text: &str, kind: &str, cause: Anomaly) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_TEMPORAL_STRING,
        cause.message.unwrap_or_else(|| format!("Invalid {kind} text")))
        .with_context("s", text.into())
        .with_context("date-type", kind.into())
}

fn cast_to_timestamp(
    value: &Value,
    unit: TimeUnit,
    target_tz: Option<&str>,
    precision: Option<i64>,
    ctx: &EvalContext<'_>,
) -> Result<Value> {
    let zone = target_tz.map(|_| &ctx.timezone);
    let ticks = match value {
        Value::Timestamp { value: v, unit: src_unit, timezone: src_tz, .. } => {
            let route = cast_step::classify_timestamp_zone_cast(src_tz.is_some(), target_tz.is_some());
            convert_timestamp(*v, *src_unit, unit, route, ctx)?
        }
        Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) => {
            let days = value.date_days().ok_or_else(|| cast_err("Invalid date"))?;
            date_timestamp_ticks(days, unit, zone)?
        }
        Value::Utf8(s) => truncate_fraction(text_timestamp_ticks(s, unit, zone)?, unit, precision)?,
        _ => return Err(no_cast(Kind::Timestamp)),
    };
    Value::timestamp(ticks, unit, target_tz.map(ToOwned::to_owned))
}

fn convert_timestamp(
    ticks: i64, from: TimeUnit, to: TimeUnit, route: TimestampZoneStep, ctx: &EvalContext<'_>,
) -> Result<i64> {
    match route {
        TimestampZoneStep::Rescale => timestamp_ticks(ticks, from, to),
        TimestampZoneStep::LocalToZoned => local_timestamp_ticks(ticks, from, to, &ctx.timezone),
        TimestampZoneStep::ZonedToLocal => {
            let local = local_clock(ticks, from, true, ctx)?;
            let per_sec = to.units_per_second();
            let sub = i64::from(local.nano()) / (1_000_000_000 / per_sec);
            cast_step::instant_ticks_checked(local.epoch_second(), per_sec, sub).ok_or_else(overflow)
        }
    }
}

fn truncate_fraction(ticks: i64, unit: TimeUnit, precision: Option<i64>) -> Result<i64> {
    let Some(precision) = precision else { return Ok(ticks) };
    cut_tick(ticks, tick(unit, precision)?, Cut::Before).ok_or_else(overflow)
}

/// The ticks of `unit` in one step of a fraction with `digits` digits, 1 where the unit is no finer than the step.
fn tick(unit: TimeUnit, digits: i64) -> Result<i64> {
    let (divisor, _) = cast_step::fraction_unit(crate::fractional_precision(digits, false)?);
    Ok(cast_step::tick_step_size(unit.units_per_second(), divisor))
}

/// Cuts a temporal value off at `digits` digits of a second: an instant and a time to the tick before, a duration toward zero.
fn cut_fraction(value: Value, digits: u32) -> Result<Value> {
    let precision = Some(i64::from(digits));
    Ok(match value {
        Value::Timestamp { value, unit, timezone, .. } => Value::timestamp(truncate_fraction(value, unit, precision)?, unit, timezone)?,
        Value::Time { value, unit, bit_width } => Value::Time { value: truncate_fraction(value, unit, precision)?, unit, bit_width },
        Value::Duration { value, unit } =>
            Value::Duration { value: cut_tick(value, tick(unit, i64::from(digits))?, Cut::TowardZero).ok_or_else(overflow)?, unit },
        other => other,
    })
}

fn clock_width(unit: TimeUnit) -> u8 {
    cast_step::time_unit_bit_width(matches!(unit, TimeUnit::Second | TimeUnit::Millisecond))
}

fn cast_to_time(value: &Value, unit: TimeUnit, precision: Option<i64>, ctx: &EvalContext<'_>) -> Result<Value> {
    let bit_width = clock_width(unit);
    let ticks = match value {
        Value::Time { value: v, unit: src_unit, .. } => src_unit.rescale_ticks(*v, unit)?,
        Value::Timestamp { value: v, unit: src_unit, timezone, .. } => {
            let local = local_clock(*v, *src_unit, timezone.is_some(), ctx)?;
            let day_secs = local.epoch_second().rem_euclid(86_400);
            let per_sec = unit.units_per_second();
            day_secs * per_sec + i64::from(local.nano()) / (1_000_000_000 / per_sec)
        }
        Value::Utf8(text) => {
            let nanos = rtdb_storage_encoding::calendar::parse_iso_local_time(text.trim())?;
            let per_tick = (1_000_000_000 / unit.units_per_second()) as u64;
            truncate_fraction((nanos / per_tick) as i64, unit, precision)?
        }
        _ => return Err(no_cast(Kind::Time)),
    };
    Ok(Value::Time { value: ticks, unit, bit_width })
}

fn cast_to_oid(value: &Value) -> Result<Value> {
    match value {
        Value::Oid(o) | Value::RegClass(o) | Value::RegProc(o) => Ok(Value::Oid(*o)),
        _ => {
            let n = cast_to_i128(value)?;
            let o = i32::try_from(n).map_err(|_| overflow())?;
            Ok(Value::Oid(o))
        }
    }
}

fn cast_to_regclass(value: &Value, ctx: &EvalContext<'_>) -> Result<Value> {
    match value {
        Value::RegClass(o) | Value::Oid(o) => Ok(Value::RegClass(*o)),
        Value::Utf8(name) => {
            let oid = ctx
                .names
                .resolve_regclass(name, ctx.search_path)?
                .ok_or_else(|| {
                    Anomaly::from_code(crate::errors::UNKNOWN_RELATION, format!("relation \"{name}\" does not exist"))
                })?;
            Ok(Value::RegClass(oid))
        }
        _ => {
            let n = cast_to_i128(value)?;
            let o = i32::try_from(n).map_err(|_| overflow())?;
            Ok(Value::RegClass(o))
        }
    }
}

fn cast_to_regproc(value: &Value, ctx: &EvalContext<'_>) -> Result<Value> {
    match value {
        Value::RegProc(o) | Value::Oid(o) => Ok(Value::RegProc(*o)),
        Value::Utf8(name) => {
            let oid = ctx
                .names
                .resolve_regproc(name, ctx.search_path)?
                .ok_or_else(|| {
                    Anomaly::from_code(crate::errors::UNKNOWN_PROCEDURE, format!("function \"{name}\" does not exist"))
                })?;
            Ok(Value::RegProc(oid))
        }
        _ => {
            let n = cast_to_i128(value)?;
            let o = i32::try_from(n).map_err(|_| overflow())?;
            Ok(Value::RegProc(o))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Volatility;

    #[test]
    fn a_timestamp_cast_takes_the_coarser_tick_that_holds_it() {
        use TimeUnit::{Microsecond, Millisecond, Nanosecond, Second};
        for (ticks, from, to, expected) in [
            (-1, Nanosecond, Microsecond, -1), (-1_999, Nanosecond, Microsecond, -2), (-2_000, Nanosecond, Microsecond, -2),
            (1_999, Nanosecond, Microsecond, 1), (-1, Microsecond, Second, -1), (-1, Millisecond, Nanosecond, -1_000_000),
        ] {
            for zone in [None, Some("UTC")] {
                let zone = zone.map(str::to_owned);
                let value = Value::timestamp(ticks, from, zone.clone()).unwrap();
                let target = LogicalType::Scalar(ScalarType::Timestamp { unit: to, timezone: zone.clone() });
                assert_eq!(crate::cast(&value, &target, "UTC").unwrap(), Value::timestamp(expected, to, zone).unwrap());
            }
        }
        assert!(timestamp_ticks(i64::MAX, Second, Millisecond).is_err());
    }

    #[test]
    fn a_cast_to_real_rounds_the_exact_number_once() {
        let real = LogicalType::Scalar(ScalarType::F32);
        let bigint = (1i64 << 60) + (1 << 36) + 1;
        let above = ((1u64 << 60) + (1 << 37)) as f32;
        assert_eq!(crate::cast(&Value::I64(bigint), &real, "UTC").unwrap(), Value::F32(above));
        let list = crate::cast(&Value::list(vec![Value::I64(bigint), Value::Null]), &LogicalType::list(real.clone().maybe()), "UTC");
        assert_eq!(list.unwrap(), Value::list(vec![Value::F32(above), Value::Null]));
        let decimal = crate::cast(&Value::Utf8("1.000000059604644775390625000001".into()),
            &LogicalType::Scalar(ScalarType::Decimal { precision: 38, scale: 30, bit_width: 128 }), "UTC").unwrap();
        assert_eq!(crate::cast(&decimal, &real, "UTC").unwrap(), Value::F32(1.0 + f32::EPSILON));
        assert!(crate::cast(&Value::Bool(true), &real, "UTC").is_err());
    }

    #[test]
    fn a_cast_that_the_table_calls_total_refuses_no_value_and_a_missing_one_refuses_each() {
        use rtdb_storage_encoding::logical::IntervalUnit;
        let values = [
            Value::Bool(true), Value::I8(i8::MIN), Value::I16(i16::MIN), Value::I32(i32::MAX), Value::I64(i64::MIN),
            Value::U8(u8::MAX), Value::U16(u16::MAX), Value::U32(u32::MAX), Value::U64(u64::MAX), Value::F16(0), Value::F32(1.0),
            Value::F64(1.0), Value::Utf8("x".into()), Value::Binary(vec![1; 16]), Value::FixedSizeBinary(vec![1; 16]),
            Value::DateDay(1), Value::timestamp(1, TimeUnit::Second, None).unwrap(), Value::Time { value: 1, unit: TimeUnit::Second, bit_width: 32 },
            Value::Duration { value: 1, unit: TimeUnit::Second }, Value::IntervalYearMonth(1), Value::Uuid([1; 16]),
            Value::Uri("a:b".into()), Value::Oid(-1), Value::RegClass(i32::MAX),
        ];
        let targets = [
            ScalarType::Bool, ScalarType::I8, ScalarType::I16, ScalarType::I32, ScalarType::I64, ScalarType::U8, ScalarType::U16,
            ScalarType::U32, ScalarType::U64, ScalarType::F16, ScalarType::F64, ScalarType::Decimal { precision: 38, scale: 0, bit_width: 128 },
            ScalarType::Utf8, ScalarType::Binary, ScalarType::FixedSizeBinary(16), ScalarType::DateDay,
            ScalarType::Timestamp { unit: TimeUnit::Second, timezone: None }, ScalarType::Time { unit: TimeUnit::Second, bit_width: 32 },
            ScalarType::Duration(TimeUnit::Second), ScalarType::Interval(IntervalUnit::YearMonth), ScalarType::Uuid, ScalarType::Uri, ScalarType::Oid,
        ];
        for value in &values {
            let LogicalType::Scalar(from) = value.logical_type() else { panic!("{value:?} is a scalar") };
            assert_eq!(kind_of_value(value), Some(kind_of(&from)), "{value:?}");
            for to in &targets {
                let answer = crate::cast_target(value, &CastTarget::Logical(LogicalType::Scalar(to.clone())), "UTC");
                match cast_of(kind_of(&from), kind_of(to)) {
                    Cast::Total => assert!(answer.is_ok(), "{value:?} to {to:?}: {answer:?}"),
                    Cast::Missing => assert_eq!(answer.unwrap_err().code, crate::errors::CAST_ERROR, "{value:?} to {to:?}"),
                    Cast::Checked => {}
                }
            }
        }
    }

    /// (Unrun.)
    #[test]
    fn a_planned_integer_bounds_no_row_below_bigint() {
        use ScalarType as S;
        let total = |from: S, to: S| {
            let from = LogicalType::Scalar(from);
            CastPlan::plan(&from, &CastTarget::Logical(LogicalType::Scalar(to))).unwrap().is_total_for(&from)
        };
        for (from, to) in [(S::I32, S::I64), (S::I16, S::I64), (S::U32, S::I64), (S::I64, S::I64), (S::I32, S::Utf8), (S::Bool, S::I16)] {
            assert!(total(from.clone(), to.clone()), "{from:?} to {to:?}");
        }
        for (from, to) in [(S::I32, S::I32), (S::I16, S::I32), (S::I8, S::I8), (S::U8, S::I16), (S::U64, S::I64)] {
            assert!(!total(from.clone(), to.clone()), "{from:?} to {to:?}");
        }
    }

    #[test]
    fn a_nullable_element_of_a_list_is_cast_like_one_that_is_not() {
        use rtdb_storage_encoding::logical::IntervalUnit;
        let duration = |value, unit| Value::Duration { value, unit };
        for (value, expected, element) in [
            (duration(2, TimeUnit::Second), duration(2_000_000, TimeUnit::Microsecond), ScalarType::Duration(TimeUnit::Microsecond)),
            (Value::IntervalYearMonth(3), Value::IntervalYearMonth(3), ScalarType::Interval(IntervalUnit::YearMonth)),
        ] {
            let target = LogicalType::list(LogicalType::Scalar(element).maybe());
            let cast = crate::cast(&Value::list(vec![value, Value::Null]), &target, "UTC").unwrap();
            assert_eq!(cast, Value::list(vec![expected, Value::Null]));
        }
        let months = LogicalType::list(LogicalType::Scalar(ScalarType::Interval(IntervalUnit::YearMonth)).maybe());
        assert!(crate::cast(&Value::list(vec![Value::I64(3)]), &months, "UTC").is_err());
    }

    #[test]
    fn list_cast_plans_nullable_float_elements() {
        let f32_type = LogicalType::Scalar(ScalarType::F32);
        let source = LogicalType::list(f32_type.clone());
        let target = LogicalType::list(f32_type.maybe());
        let plan = CastPlan::plan(&source, &CastTarget::fixed(target.clone())).unwrap();

        assert_eq!(plan.result_type(), &target);
        assert_eq!(plan.volatility(), Volatility::Immutable);
    }

    #[test]
    fn cast_plan_classifies_zone_free_as_immutable_and_zone_or_catalog_as_stable() {
        let int_to_text = CastPlan::plan(
            &LogicalType::Scalar(ScalarType::I64),
            &CastTarget::Logical(LogicalType::Scalar(ScalarType::Utf8)),
        )
        .unwrap();
        assert_eq!(int_to_text.volatility(), Volatility::Immutable);

        let text_to_tstz = CastPlan::plan(
            &LogicalType::Scalar(ScalarType::Utf8),
            &CastTarget::Timestamp {
                unit: TimeUnit::Microsecond,
                timezone: CastTimezone::Explicit("UTC".into()),
                precision: None,
            },
        )
        .unwrap();
        assert_eq!(text_to_tstz.volatility(), Volatility::Stable);

        let text_to_regclass = CastPlan::plan(
            &LogicalType::Scalar(ScalarType::Utf8),
            &CastTarget::RegClass,
        )
        .unwrap();
        assert_eq!(text_to_regclass.volatility(), Volatility::Stable);
    }
}
