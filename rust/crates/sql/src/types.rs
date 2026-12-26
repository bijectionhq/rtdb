use rtdb_sql_syntax::ast;
use rtdb_value::{
    error::Result,
    logical::{LogicalType, ScalarType, TimeUnit},
    value::Value,
};

use crate::bind::{error, grammar_rejected, identifiers, unsupported};
use crate::sql_step::{self, NumericShape, TemporalUnit};

/// This exact token following a minus forms the smallest i64 before ordinary integer parsing.
pub(crate) const MIN_I64_MAGNITUDE: &str = "9223372036854775808";

pub(crate) fn cast_target(data_type: &ast::DataType, timezone: Option<&str>) -> Result<rtdb_plan::CastTarget> {
    use ast::DataType as D;
    match data_type {
        D::Decimal { precision, scale } => {
            use sql_step::DecimalCast;
            match sql_step::decimal_cast(*precision, *scale) {
                DecimalCast::NegativeScale => Err(error("SQL decimal scale must be unsigned")),
                DecimalCast::UnsupportedPrecision(p) => Err(rtdb_value::error::Anomaly::from_code(
                    rtdb_lang::errors::UNSUPPORTED_PRECISION, format!("Unsupported precision: {p}"),
                )),
                DecimalCast::Accepted(p) => rtdb_plan::CastTarget::decimal(p, *scale),
            }
        }
        D::Array(element) => Ok(rtdb_plan::CastTarget::List(Box::new(cast_target(element, timezone)?))),
        D::Time { precision, with_time_zone } => {
            use rtdb_plan::CastTimezone;
            let digits = fraction_digits(*precision)?;
            let unit = precision_unit(*precision);
            let target = if *with_time_zone {
                let tz = timezone.map_or(CastTimezone::Session, |zone| CastTimezone::Explicit(zone.into()));
                rtdb_plan::CastTarget::Timestamp { unit, timezone: tz, precision: None }
            } else {
                rtdb_plan::CastTarget::Time { unit, precision: None }
            };
            Ok(rtdb_plan::CastTarget::sql_temporal(target, digits))
        }
        D::Timestamp { precision, with_time_zone, .. } => {
            use rtdb_plan::CastTimezone;
            let digits = fraction_digits(*precision)?;
            let tz = if *with_time_zone {
                timezone.map_or(CastTimezone::Session, |zone| CastTimezone::Explicit(zone.into()))
            } else {
                CastTimezone::Local
            };
            let target = rtdb_plan::CastTarget::Timestamp { unit: precision_unit(*precision), timezone: tz, precision: None };
            Ok(rtdb_plan::CastTarget::sql_temporal(target, digits))
        }
        D::Duration(precision) => {
            let digits = fraction_digits(*precision)?;
            let target = rtdb_plan::CastTarget::Duration { unit: precision_unit(*precision), precision: None };
            Ok(rtdb_plan::CastTarget::sql_temporal(target, digits))
        }
        D::Interval { leading, trailing, precision } => {
            use rtdb_plan::{IntervalField as F, IntervalQualifier};
            let Some(start) = leading else {
                return Ok(rtdb_plan::CastTarget::IntervalDefault);
            };
            let start = interval_field(*start)?;
            let end = trailing.map(interval_field).transpose()?;
            if !sql_step::interval_precision_allowed(precision.is_some(), start == F::Second, end == Some(F::Second)) {
                return Err(error("Interval precision requires a SECOND field"));
            }
            Ok(rtdb_plan::CastTarget::Interval(IntervalQualifier {
                start,
                end,
                leading_precision: Some(2),
                fractional_precision: Some(
                    precision
                        .map(|p| i64::try_from(p).map_err(error))
                        .transpose()?
                        .unwrap_or(6),
                ),
            }))
        }
        other => Ok(rtdb_plan::CastTarget::sql(self::data_type(other)?)),
    }
}

pub(crate) fn interval_field(field: ast::DateTimeField) -> Result<rtdb_plan::IntervalField> {
    use ast::DateTimeField as A;
    use rtdb_plan::IntervalField as F;
    Ok(match field {
        A::Year => F::Year,
        A::Month => F::Month,
        A::Day => F::Day,
        A::Hour => F::Hour,
        A::Minute => F::Minute,
        A::Second => F::Second,
        other => return Err(error(format!("Unsupported interval field: {other:?}"))),
    })
}

pub(crate) fn extract_field_name(field: ast::DateTimeField) -> Result<&'static str> {
    use ast::DateTimeField as A;
    Ok(match field {
        A::Year => "YEAR",
        A::Month => "MONTH",
        A::Day => "DAY",
        A::Hour => "HOUR",
        A::Minute => "MINUTE",
        A::Second => "SECOND",
        A::TimezoneHour => "TIMEZONE_HOUR",
        A::TimezoneMinute => "TIMEZONE_MINUTE",
        A::Dow => "DOW",
        A::Isodow => "ISODOW",
        A::Doy => "DOY",
        A::Week => "WEEK",
        A::Quarter => "QUARTER",
        A::Epoch => "EPOCH",
        _ => return Err(error("Unsupported EXTRACT field syntax")),
    })
}

/// The digits of a second that a temporal type names, refused beyond nine whatever the source is.
fn fraction_digits(precision: Option<u64>) -> Result<Option<u32>> {
    precision.map(|digits| rtdb_plan::fractional_precision(i64::try_from(digits).unwrap_or(i64::MAX), false)).transpose()
}

fn precision_unit(precision: Option<u64>) -> TimeUnit {
    match sql_step::cast_precision_unit(precision) {
        TemporalUnit::Nanosecond => TimeUnit::Nanosecond,
        TemporalUnit::Microsecond => TimeUnit::Microsecond,
    }
}

pub(crate) fn data_type(data_type: &ast::DataType) -> Result<LogicalType> {
    use ast::DataType as D;
    let scalar = match data_type {
        D::Bool => ScalarType::Bool,
        D::SmallInt => ScalarType::I16,
        D::Int => ScalarType::I32,
        D::BigInt => ScalarType::I64,
        D::Real | D::Float(_) => ScalarType::F32,
        D::Double => ScalarType::F64,
        D::Decimal { precision, scale } => decimal_type(*precision, *scale)?,
        D::Char | D::Varchar | D::Text | D::BpChar | D::Name => ScalarType::Utf8,
        D::Bytea => ScalarType::Binary,
        D::Uuid => ScalarType::Uuid,
        D::Uri => ScalarType::Uri,
        D::Keyword => ScalarType::Keyword,
        D::Oid => ScalarType::Oid,
        D::RegClass => ScalarType::RegClass,
        D::RegProc => ScalarType::RegProc,
        D::Date => ScalarType::DateDay,
        D::Time { precision, with_time_zone } => {
            if *with_time_zone {
                return Err(unsupported("TIME WITH TIME ZONE cast"));
            }
            ScalarType::Time { unit: time_unit(*precision)?, bit_width: 64 }
        }
        D::Timestamp { precision, with_time_zone, .. } => ScalarType::Timestamp {
            unit: time_unit(*precision)?,
            timezone: with_time_zone.then(|| "UTC".to_owned()),
        },
        D::Duration(precision) => ScalarType::Duration(time_unit(*precision)?),
        D::Array(element) => return Ok(LogicalType::list(self::data_type(element)?)),
        D::Custom(name) => {
            let names = identifiers(name);
            let [name] = names.as_slice() else {
                return Err(grammar_rejected("A qualified cast type"));
            };
            match name.normalized().as_str() {
                "bpchar" | "name" => ScalarType::Utf8,
                "row" => return Err(unsupported("Cast type: row")),
                other => return Err(grammar_rejected(format!("Cast type {other}"))),
            }
        }
        D::Interval { .. } | D::TstzRange => return Err(unsupported(format!("Cast type: {data_type:?}"))),
    };
    scalar.validate()?;
    Ok(LogicalType::Scalar(scalar))
}

fn decimal_type(precision: Option<u64>, scale: Option<i64>) -> Result<ScalarType> {
    if let Some((precision, scale, bit_width)) = sql_step::sql_decimal_spec(precision, scale) {
        return Ok(ScalarType::Decimal { precision, scale, bit_width });
    }
    if let Some(p) = precision && p > 64 {
        return Err(rtdb_value::error::Anomaly::from_code(rtdb_lang::errors::UNSUPPORTED_PRECISION, format!("Unsupported precision: {p}")));
    }
    if scale.is_some_and(|s| s < 0) {
        return Err(error("SQL decimal scale must be unsigned"));
    }
    Err(error("SQL decimal scale exceeds i32 range"))
}

fn time_unit(precision: Option<u64>) -> Result<TimeUnit> {
    match sql_step::temporal_precision_unit(precision) {
        None => Err(error("Temporal precision cannot exceed nine digits")),
        Some(TemporalUnit::Nanosecond) => Ok(TimeUnit::Nanosecond),
        Some(TemporalUnit::Microsecond) => Ok(TimeUnit::Microsecond),
    }
}

pub(crate) fn literal(value: &ast::Literal) -> Result<Value> {
    Ok(match value {
        ast::Literal::Null => Value::Null,
        ast::Literal::Bool(value) => Value::Bool(*value),
        ast::Literal::Number(value) => match numeric_shape(value) {
            NumericShape::MissingDigits => return Err(grammar_rejected(format!("Numeric literal {value}"))),
            NumericShape::Float => Value::F64(value.parse().map_err(error)?),
            NumericShape::Integer => {
                Value::I64(value.parse().map_err(|_| error(format!("Cannot parse integer: {value}")))?)
            }
        },
        ast::Literal::String(value) => Value::Utf8(value.clone()),
        other => return Err(grammar_rejected(format!("Literal {other:?}"))),
    })
}

pub(crate) fn numeric_shape(value: &str) -> NumericShape {
    sql_step::numeric_shape(
        value.starts_with('.'),
        value.ends_with('.'),
        value.contains(".e") || value.contains(".E"),
        value.contains(['.', 'e', 'E']),
    )
}

#[cfg(test)]
#[test]
fn numeric_markers_and_missing_digits_are_never_ordinals() {
    for number in [".5", "1.", "1.e2", "1.E2"] {
        assert_eq!(numeric_shape(number), NumericShape::MissingDigits);
    }
    for number in ["0.5", "1e2", "1E-2"] {
        assert_eq!(numeric_shape(number), NumericShape::Float);
    }
    assert_eq!(numeric_shape("17"), NumericShape::Integer);
}
