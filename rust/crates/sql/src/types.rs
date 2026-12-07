use rtdb_sql_syntax::ast;
use rtdb_value::{
    error::Result,
    logical::{LogicalType, ScalarType, TimeUnit},
    value::Value,
};

use crate::bind::{error, grammar_rejected, identifiers, unsupported};

pub(crate) fn cast_target(data_type: &ast::DataType, timezone: Option<&str>) -> Result<rtdb_plan::CastTarget> {
    use ast::DataType as D;
    match data_type {
        D::Decimal { precision, scale } => {
            if scale.is_some_and(|scale| scale < 0) {
                return Err(error("SQL decimal scale must be unsigned"));
            }
            let precision = precision
                .map(|precision| {
                    if precision > 64 {
                        return Err(rtdb_value::error::Anomaly::incorrect(
                            "xtdb.expression/unsupported-precision",
                            format!("Unsupported precision: {precision}"),
                        ));
                    }
                    Ok(precision as i64)
                })
                .transpose()?;
            rtdb_plan::CastTarget::decimal(precision, *scale)
        }
        D::Array(element) => Ok(rtdb_plan::CastTarget::List(Box::new(cast_target(element, timezone)?))),
        D::Time { precision, with_time_zone } => {
            use rtdb_plan::{CastTimezone, TemporalCast, TemporalKind};
            let kind = if *with_time_zone {
                TemporalKind::TimestampZone(
                    timezone.map_or(CastTimezone::Session, |zone| CastTimezone::Explicit(zone.into())),
                )
            } else {
                TemporalKind::Time
            };
            Ok(rtdb_plan::CastTarget::Temporal(TemporalCast {
                kind,
                unit: precision_unit(*precision),
                precision: precision.map(|p| i64::try_from(p).map_err(error)).transpose()?,
            }))
        }
        D::Timestamp { precision, with_time_zone, .. } => {
            use rtdb_plan::{CastTimezone, TemporalCast, TemporalKind};
            let kind = if *with_time_zone {
                TemporalKind::TimestampZone(
                    timezone.map_or(CastTimezone::Session, |zone| CastTimezone::Explicit(zone.into())),
                )
            } else {
                TemporalKind::TimestampLocal
            };
            Ok(rtdb_plan::CastTarget::Temporal(TemporalCast {
                kind,
                unit: precision_unit(*precision),
                precision: precision.map(|p| i64::try_from(p).map_err(error)).transpose()?,
            }))
        }
        D::Duration(precision) => {
            use rtdb_plan::{TemporalCast, TemporalKind};
            Ok(rtdb_plan::CastTarget::Temporal(TemporalCast {
                kind: TemporalKind::Duration,
                unit: precision_unit(*precision),
                precision: precision.map(|p| i64::try_from(p).map_err(error)).transpose()?,
            }))
        }
        D::Interval { leading, trailing, precision } => {
            use rtdb_plan::{IntervalField as F, IntervalQualifier};
            let Some(start) = leading else {
                return Ok(rtdb_plan::CastTarget::IntervalDefault);
            };
            let start = interval_field(*start)?;
            let end = trailing.map(interval_field).transpose()?;
            if precision.is_some() && start != F::Second && end != Some(F::Second) {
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
        other => Ok(rtdb_plan::CastTarget::fixed(self::data_type(other)?)),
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

fn precision_unit(precision: Option<u64>) -> TimeUnit {
    if precision.is_some_and(|precision| precision > 6) {
        TimeUnit::Nanosecond
    } else {
        TimeUnit::Microsecond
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
            if names.len() != 1 {
                return Err(grammar_rejected("A qualified cast type"));
            }
            match names[0].normalized().as_str() {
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
    let (precision, scale) = match (precision, scale) {
        (None, None) => (64, 9),
        (Some(p), None) => (p, 0),
        (Some(p), Some(s)) => (p, s),
        (None, Some(s)) => (64, s),
    };
    if precision > 64 {
        return Err(rtdb_value::error::Anomaly::incorrect(
            "xtdb.expression/unsupported-precision",
            format!("Unsupported precision: {precision}"),
        ));
    }
    if scale < 0 {
        return Err(error("SQL decimal scale must be unsigned"));
    }
    Ok(ScalarType::Decimal {
        precision: precision as i32,
        scale: i32::try_from(scale).map_err(error)?,
        bit_width: if precision <= 32 { 128 } else { 256 },
    })
}

fn time_unit(precision: Option<u64>) -> Result<TimeUnit> {
    match precision {
        Some(10..) => Err(error("Temporal precision cannot exceed nine digits")),
        Some(7..=9) => Ok(TimeUnit::Nanosecond),
        _ => Ok(TimeUnit::Microsecond),
    }
}

pub(crate) fn literal(value: &ast::Literal) -> Result<Value> {
    Ok(match value {
        ast::Literal::Null => Value::Null,
        ast::Literal::Bool(value) => Value::Bool(*value),
        ast::Literal::Number(value)
            if value.starts_with('.') || value.ends_with('.') || value.contains(".e") || value.contains(".E") =>
        {
            return Err(grammar_rejected(format!("Numeric literal {value}")));
        }
        ast::Literal::Number(value) if value.contains(['.', 'e', 'E']) => Value::F64(value.parse().map_err(error)?),
        ast::Literal::Number(value) => {
            Value::I64(value.parse().map_err(|_| error(format!("Cannot parse integer: {value}")))?)
        }
        ast::Literal::String(value) => Value::Utf8(value.clone()),
        other => return Err(grammar_rejected(format!("Literal {other:?}"))),
    })
}
