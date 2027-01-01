use rtdb_sql_syntax::ast;
use {rtdb_value::error::Result, rtdb_storage_encoding::{
    logical::{LogicalType, ScalarType, TimeUnit},
    value::Value,
}};

use crate::errors::{error, grammar_rejected, identifiers, unsupported};
use crate::sql_step::{self, NumericShape, TemporalSyntax, TemporalUnit};

pub(crate) fn ordinal(expr: &ast::Expr) -> Result<Option<usize>> {
    let ast::ExprKind::Literal(ast::Literal::Number(number)) = &expr.kind else { return Ok(None) };
    let Some(digits) = sql_step::ordinal_digits(numeric_shape(number), number) else { return Ok(None) };
    let invalid = || error("SQL column positions start at one");
    let position = digits.parse::<usize>().map_err(|_| invalid())?;
    crate::bind_step::ordinal_one_based_to_zero_based(position).map(Some).ok_or_else(invalid)
}

pub(crate) fn cast_target(data_type: &ast::DataType, timezone: Option<&str>) -> Result<rtdb_plan::CastTarget> {
    use ast::DataType as D;
    match data_type {
        D::Decimal { precision, scale } => decimal_target(*precision, *scale),
        D::Array(element) => Ok(rtdb_plan::CastTarget::List(Box::new(cast_target(element, timezone)?))),
        D::Interval { leading, trailing, precision } => interval_target(*leading, *trailing, *precision),
        other => scalar_target(other, timezone),
    }
}

fn scalar_target(data_type: &ast::DataType, timezone: Option<&str>) -> Result<rtdb_plan::CastTarget> {
    match temporal_syntax(data_type) {
        Some((syntax, precision)) => temporal_target(syntax, precision, timezone),
        None => self::data_type(data_type).map(rtdb_plan::CastTarget::sql),
    }
}

fn decimal_target(precision: Option<u64>, scale: Option<i64>) -> Result<rtdb_plan::CastTarget> {
    use sql_step::DecimalCast;
    match sql_step::decimal_cast(precision, scale) {
        DecimalCast::NegativeScale => Err(error("SQL decimal scale must be unsigned")),
        DecimalCast::UnsupportedPrecision(p) => Err(rtdb_value::error::Anomaly::from_code(
            rtdb_lang::errors::UNSUPPORTED_PRECISION, format!("Unsupported precision: {p}"),
        )),
        DecimalCast::Accepted(p) => rtdb_plan::CastTarget::decimal(p, scale),
    }
}

fn temporal_target(syntax: TemporalSyntax, precision: Option<u64>, timezone: Option<&str>) -> Result<rtdb_plan::CastTarget> {
    use rtdb_plan::{CastTarget, CastTimezone};
    let digits = fraction_digits(precision)?;
    let (target, unit) = sql_step::temporal_target(syntax, precision, timezone);
    let unit = precision_unit(unit);
    let timestamp = |timezone| CastTarget::Timestamp { unit, timezone, precision: None };
    let target = sql_step::cast_storage(
        target,
        CastTarget::Time { unit, precision: None },
        CastTarget::Duration { unit, precision: None },
        timestamp(CastTimezone::Local),
        timestamp(CastTimezone::Session),
        |zone| timestamp(CastTimezone::Explicit(zone.into())),
    );
    Ok(CastTarget::sql_temporal(target, digits))
}

fn interval_target(
    leading: Option<ast::DateTimeField>, trailing: Option<ast::DateTimeField>, precision: Option<u64>,
) -> Result<rtdb_plan::CastTarget> {
    use rtdb_plan::{IntervalField as F, IntervalQualifier};
    let Some(start) = leading else {
        return Ok(rtdb_plan::CastTarget::IntervalDefault);
    };
    let start = interval_field(start)?;
    let end = trailing.map(interval_field).transpose()?;
    let digits = sql_step::interval_digits(precision, start == F::Second, end == Some(F::Second))
        .ok_or_else(|| error("Interval precision requires a SECOND field"))?;
    Ok(rtdb_plan::CastTarget::Interval(IntervalQualifier {
        start,
        end,
        leading_precision: Some(2),
        fractional_precision: Some(i64::try_from(digits).map_err(error)?),
    }))
}

pub(crate) fn interval_field(field: ast::DateTimeField) -> Result<rtdb_plan::IntervalField> {
    sql_step::qualifier_field(field).ok_or_else(|| error(format!("Unsupported interval field: {field:?}")))
}

pub(crate) fn extract_field_name(field: ast::DateTimeField) -> Result<&'static str> {
    sql_step::extract_name(field).ok_or_else(|| error("Unsupported EXTRACT field syntax"))
}

/// The digits of a second that a temporal type names, refused beyond nine whatever the source is.
fn fraction_digits(precision: Option<u64>) -> Result<Option<u32>> {
    precision.map(|digits| rtdb_plan::fractional_precision(i64::try_from(digits).unwrap_or(i64::MAX), false)).transpose()
}

fn precision_unit(unit: TemporalUnit) -> TimeUnit {
    match unit {
        TemporalUnit::Nanosecond => TimeUnit::Nanosecond,
        TemporalUnit::Microsecond => TimeUnit::Microsecond,
    }
}

pub(crate) fn data_type(data_type: &ast::DataType) -> Result<LogicalType> {
    use ast::DataType as D;
    let scalar = match data_type {
        D::Array(element) => return Ok(LogicalType::list(self::data_type(element)?)),
        D::Custom(name) => custom_scalar(name)?,
        D::Char | D::Varchar | D::Text | D::BpChar | D::Name => ScalarType::Utf8,
        D::Bool | D::SmallInt | D::Int | D::BigInt | D::Real | D::Float(_) | D::Double | D::Decimal { .. }
        | D::Bytea | D::Uuid | D::Uri | D::Keyword
        | D::Oid | D::RegClass | D::RegProc | D::Date | D::Time { .. } | D::Timestamp { .. }
        | D::Duration(_) | D::Interval { .. } | D::TstzRange => builtin_scalar(data_type)?,
    };
    scalar.validate()?;
    Ok(LogicalType::Scalar(scalar))
}

fn custom_scalar(name: &ast::ObjectName) -> Result<ScalarType> {
    use sql_step::CustomType;
    let word = sql_step::type_name_step(&identifiers(name)).map(|one| one.normalized());
    match sql_step::custom_type(word.as_deref()) {
        CustomType::Text => Ok(ScalarType::Utf8),
        CustomType::Row => Err(unsupported("Cast type: row")),
        CustomType::Qualified => Err(grammar_rejected("A qualified cast type")),
        CustomType::Unknown(other) => Err(grammar_rejected(format!("Cast type {other}"))),
    }
}

fn builtin_scalar(data_type: &ast::DataType) -> Result<ScalarType> {
    use ast::DataType as D;
    Ok(match data_type {
        D::SmallInt => ScalarType::I16,
        D::Int => ScalarType::I32,
        D::BigInt => ScalarType::I64,
        other => return real_scalar(other),
    })
}

fn real_scalar(data_type: &ast::DataType) -> Result<ScalarType> {
    use ast::DataType as D;
    Ok(match data_type {
        D::Real => ScalarType::F32,
        D::Float(precision) => float_type(*precision)?,
        D::Double => ScalarType::F64,
        D::Decimal { precision, scale } => decimal_type(*precision, *scale)?,
        other => return non_numeric_scalar(other),
    })
}

fn non_numeric_scalar(data_type: &ast::DataType) -> Result<ScalarType> {
    use ast::DataType as D;
    Ok(match data_type {
        D::Bool => ScalarType::Bool,
        D::Bytea => ScalarType::Binary,
        other => return identifier_scalar(other),
    })
}

fn identifier_scalar(data_type: &ast::DataType) -> Result<ScalarType> {
    use ast::DataType as D;
    Ok(match data_type {
        D::Uuid => ScalarType::Uuid,
        D::Uri => ScalarType::Uri,
        D::Keyword => ScalarType::Keyword,
        other => return catalog_scalar(other),
    })
}

fn catalog_scalar(data_type: &ast::DataType) -> Result<ScalarType> {
    use ast::DataType as D;
    Ok(match data_type {
        D::Oid => ScalarType::Oid,
        D::RegClass => ScalarType::RegClass,
        D::RegProc => ScalarType::RegProc,
        other => return temporal_scalar(other),
    })
}

fn temporal_syntax(data_type: &ast::DataType) -> Option<(TemporalSyntax, Option<u64>)> {
    use ast::DataType as D;
    match data_type {
        D::Time { precision, with_time_zone } => Some((TemporalSyntax::Time(*with_time_zone), *precision)),
        D::Timestamp { precision, with_time_zone, .. } => Some((TemporalSyntax::Timestamp(*with_time_zone), *precision)),
        D::Duration(precision) => Some((TemporalSyntax::Duration, *precision)),
        _ => None,
    }
}

fn temporal_scalar(data_type: &ast::DataType) -> Result<ScalarType> {
    if matches!(data_type, ast::DataType::Date) { return Ok(ScalarType::DateDay); }
    let (syntax, precision) = temporal_syntax(data_type)
        .ok_or_else(|| unsupported(format!("Cast type: {data_type:?}")))?;
    temporal_type(syntax, precision)
}

fn float_type(precision: Option<u64>) -> Result<ScalarType> {
    use sql_step::FloatWidth;
    match sql_step::float_width(precision) {
        Ok(FloatWidth::Single) => Ok(ScalarType::F32),
        Ok(FloatWidth::Double) => Ok(ScalarType::F64),
        Err(p) => Err(rtdb_value::error::Anomaly::from_code(
            rtdb_lang::errors::UNSUPPORTED_PRECISION,
            format!("Unsupported precision: {p}"),
        )),
    }
}

fn decimal_type(precision: Option<u64>, scale: Option<i64>) -> Result<ScalarType> {
    use sql_step::DecimalIssue;
    match sql_step::sql_decimal_spec(precision, scale) {
        Ok((precision, scale, bit_width)) => Ok(ScalarType::Decimal { precision, scale, bit_width }),
        Err(DecimalIssue::Precision(p)) => Err(rtdb_value::error::Anomaly::from_code(
            rtdb_lang::errors::UNSUPPORTED_PRECISION, format!("Unsupported precision: {p}"),
        )),
        Err(DecimalIssue::NegativeScale) => Err(error("SQL decimal scale must be unsigned")),
        Err(DecimalIssue::ScaleOverflow) => Err(error("SQL decimal scale exceeds i32 range")),
    }
}

fn temporal_type(syntax: TemporalSyntax, precision: Option<u64>) -> Result<ScalarType> {
    use sql_step::{DeclarationIssue, TemporalStorage};
    let declaration = sql_step::declared_temporal(syntax, precision);
    let storage = sql_step::temporal_storage(declaration).map_err(|issue| match issue {
        DeclarationIssue::ZonedTime => unsupported("TIME WITH TIME ZONE cast"),
        DeclarationIssue::Precision => error("Temporal precision cannot exceed nine digits"),
    })?;
    Ok(match storage {
        TemporalStorage::Time(unit) => ScalarType::Time { unit: precision_unit(unit), bit_width: 64 },
        TemporalStorage::Timestamp(unit, zone) => ScalarType::Timestamp { unit: precision_unit(unit), timezone: zone.map(str::to_owned) },
        TemporalStorage::Duration(unit) => ScalarType::Duration(precision_unit(unit)),
    })
}

pub(crate) fn literal(value: &ast::Literal) -> Result<Value> {
    Ok(match value {
        ast::Literal::Null => Value::Null,
        ast::Literal::Bool(value) => Value::Bool(*value),
        ast::Literal::Number(value) => return numeric_literal(value),
        ast::Literal::String(value) => Value::Utf8(value.clone()),
        other => return Err(grammar_rejected(format!("Literal {other:?}"))),
    })
}

fn numeric_literal(value: &str) -> Result<Value> {
    sql_step::parse_numeric(
        numeric_shape(value),
        || value.parse().map(Value::I64).map_err(|_| error(format!("Cannot parse integer: {value}"))),
        || value.parse().map(Value::F64).map_err(error),
        || Err(grammar_rejected(format!("Numeric literal {value}"))),
    )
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
mod tests {
    use super::*;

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

    #[test]
    fn float_precision_selects_ieee_width_and_rejects_out_of_range() {
        assert_eq!(data_type(&ast::DataType::Float(None)).unwrap(), LogicalType::Scalar(ScalarType::F64));
        for p in [1, 24] {
            assert_eq!(data_type(&ast::DataType::Float(Some(p))).unwrap(), LogicalType::Scalar(ScalarType::F32), "FLOAT({p})");
        }
        for p in [25, 53] {
            assert_eq!(data_type(&ast::DataType::Float(Some(p))).unwrap(), LogicalType::Scalar(ScalarType::F64), "FLOAT({p})");
        }
        for p in [0, 54, 999] {
            assert_eq!(
                data_type(&ast::DataType::Float(Some(p))).unwrap_err().code,
                rtdb_lang::errors::UNSUPPORTED_PRECISION,
                "FLOAT({p})",
            );
        }
    }
}
