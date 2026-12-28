use std::collections::BTreeMap;

use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::logical::{ListKind, LogicalType, ScalarType, TimeUnit}};

use crate::generated::rtdb::format::cols as pb;
use pb::vec_type::Type;

#[path = "columns_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod columns_step;
use columns_step::{Shape, Simple, Stored, Unstored};

pub fn logical_type(column: &pb::ColumnMeta) -> Result<LogicalType> {
    type_from_proto(column.r#type.as_deref().ok_or_else(|| invalid("No column type recorded"))?)
}

pub fn column_from_type(ty: &LogicalType, hll: Option<Vec<u8>>) -> Result<pb::ColumnMeta> {
    Ok(pb::ColumnMeta { r#type: Some(Box::new(type_to_proto(ty)?)), hll })
}

pub fn type_from_proto(ty: &pb::VecType) -> Result<LogicalType> {
    let result = match ty.r#type.as_ref().ok_or_else(|| invalid("No vector type recorded"))? {
        Type::Simple(tag) => simple_type(*tag)?,
        kind @ (Type::FixedSizeBinary(_) | Type::Decimal(_) | Type::Timestamp(_) | Type::Date(_) | Type::Time(_) | Type::Duration(_)
            | Type::Interval(_)) => scalar(scalar_from_proto(kind)?),
        kind @ (Type::List(_) | Type::Set(_) | Type::TstzRange(_) | Type::FixedSizeList(_) | Type::Map(_)) => list_from_proto(kind)?,
        Type::Struct(record) => LogicalType::Struct(record.children.iter().map(|(name, column)| Ok((name.clone(), logical_type(column)?))).collect::<Result<_>>()?),
        Type::Maybe(maybe) => nullable_from_proto(maybe)?,
        Type::Poly(poly) => union_from_proto(poly)?,
    };
    result.validate()?;
    Ok(result)
}

fn simple_type(tag: i32) -> Result<LogicalType> {
    match columns_step::simple_of(tag) {
        Some(Simple::Nothing) => Ok(LogicalType::Nothing),
        Some(Simple::Null) => Ok(LogicalType::Null),
        Some(Simple::Scalar(value)) => Ok(scalar(value)),
        None => Err(invalid(format!("Unknown scalar type: {tag}"))),
    }
}

fn scalar_from_proto(kind: &Type) -> Result<ScalarType> {
    match kind {
        Type::FixedSizeBinary(width) => Ok(ScalarType::FixedSizeBinary(*width)),
        Type::Decimal(decimal) => decimal_from_proto(decimal),
        Type::Timestamp(time) => Ok(ScalarType::Timestamp {
            unit: decode_unit(said(time.unit, "A timestamp type lost its unit")?)?, timezone: time.timezone.clone(),
        }),
        Type::Date(date) => date_from_proto(said(date.unit, "A date type lost its unit")?),
        Type::Time(time) => time_from_proto(time),
        Type::Duration(unit) => Ok(ScalarType::Duration(decode_unit(*unit)?)),
        Type::Interval(interval) => interval_from_proto(said(interval.unit, "An interval type lost its unit")?),
        _ => Err(invalid("The recorded type is no scalar")),
    }
}

fn decimal_from_proto(decimal: &pb::Decimal) -> Result<ScalarType> {
    Ok(ScalarType::Decimal {
        precision: said(decimal.precision, "A decimal type lost its precision")?,
        scale: said(decimal.scale, "A decimal type lost its scale")?,
        bit_width: u16::try_from(said(decimal.bit_width, "A decimal type lost its width")?).map_err(invalid)?,
    })
}

fn time_from_proto(time: &pb::Time) -> Result<ScalarType> {
    Ok(ScalarType::Time {
        unit: decode_unit(said(time.unit, "A time type lost its unit")?)?,
        bit_width: u8::try_from(said(time.bit_width, "A time type lost its width")?).map_err(invalid)?,
    })
}

fn date_from_proto(unit: i32) -> Result<ScalarType> {
    columns_step::date_of(unit).ok_or_else(|| invalid(format!("Unknown date unit: {unit}")))
}

fn interval_from_proto(unit: i32) -> Result<ScalarType> {
    columns_step::interval_of(unit).ok_or_else(|| invalid(format!("Unknown interval unit: {unit}")))
}

fn list_from_proto(kind: &Type) -> Result<LogicalType> {
    match kind {
        Type::List(list) => list_type(ListKind::List, list.el.as_deref()),
        Type::Set(list) => list_type(ListKind::Set, list.el.as_deref()),
        Type::TstzRange(list) => list_type(ListKind::TimestampTzRange, list.el.as_deref()),
        Type::FixedSizeList(list) => list_type(ListKind::FixedSizeList(said(list.size, "A list type lost its size")?), list.el.as_deref()),
        Type::Map(map) => list_type(ListKind::Map { sorted: said(map.keys_sorted, "A map type lost the order of its keys")? }, map.el.as_deref()),
        _ => Err(invalid("The recorded type is no list")),
    }
}

fn nullable_from_proto(maybe: &pb::Maybe) -> Result<LogicalType> {
    let mono = type_from_proto(maybe.mono.as_deref().ok_or_else(|| invalid("Nullable type has no monomorphic value"))?)?;
    if !columns_step::nullable_holds(shape(&mono)) {
        return Err(invalid("Nullable type requires a monomorphic value"));
    }
    Ok(LogicalType::Maybe(Box::new(mono)))
}

fn union_from_proto(poly: &pb::Poly) -> Result<LogicalType> {
    let legs = poly.legs.iter().map(type_from_proto).collect::<Result<Vec<_>>>()?;
    if !legs.iter().all(|leg| columns_step::union_holds(shape(leg))) {
        return Err(invalid("Union contains a non-monomorphic leg"));
    }
    Ok(LogicalType::from_legs(legs))
}

fn shape(ty: &LogicalType) -> Shape {
    match ty {
        LogicalType::Null => Shape::Null,
        LogicalType::Scalar(_) | LogicalType::List { .. } | LogicalType::Struct(_) => Shape::Monomorphic,
        LogicalType::Nothing | LogicalType::Maybe(_) | LogicalType::Union(_) | LogicalType::RunEndEncoded { .. } => Shape::Other,
    }
}

fn said<T>(field: Option<T>, lost: &'static str) -> Result<T> { field.ok_or_else(|| invalid(lost)) }

fn scalar(value: ScalarType) -> LogicalType { LogicalType::Scalar(value) }

fn list_type(kind: ListKind, child: Option<&pb::ColumnMeta>) -> Result<LogicalType> {
    Ok(LogicalType::List { kind, element: Box::new(logical_type(child.ok_or_else(|| invalid("List has no element metadata"))?)?) })
}

pub fn type_to_proto(ty: &LogicalType) -> Result<pb::VecType> {
    ty.validate()?;
    let unencoded = ty.as_unencoded();
    let encoded = match unencoded.as_ref() {
        LogicalType::Nothing => Type::Simple(0),
        LogicalType::Null => Type::Simple(1),
        LogicalType::Scalar(value) => scalar_to_proto(value)?,
        LogicalType::List { kind, element } => list_to_proto(kind, Some(Box::new(column_from_type(element, None)?))),
        LogicalType::Struct(fields) => Type::Struct(Box::new(pb::Struct {
            children: fields.iter().map(|(name, ty)| Ok((name.clone(), column_from_type(ty, None)?))).collect::<Result<BTreeMap<_, _>>>()?,
        })),
        LogicalType::Maybe(mono) => Type::Maybe(Box::new(pb::Maybe { mono: Some(Box::new(type_to_proto(mono)?)) })),
        LogicalType::Union(legs) => Type::Poly(Box::new(pb::Poly { legs: legs_to_proto(legs.iter())? })),
        LogicalType::RunEndEncoded { .. } => return Err(invalid("Column type retains a physical encoding after normalization")),
    };
    Ok(pb::VecType { r#type: Some(encoded) })
}

fn list_to_proto(kind: &ListKind, el: Option<Box<pb::ColumnMeta>>) -> Type {
    match kind {
        ListKind::List => Type::List(Box::new(pb::Listy { el })),
        ListKind::Set => Type::Set(Box::new(pb::Listy { el })),
        ListKind::TimestampTzRange => Type::TstzRange(Box::new(pb::Listy { el })),
        ListKind::FixedSizeList(size) => Type::FixedSizeList(Box::new(pb::FixedSizeList { size: Some(*size), el })),
        ListKind::Map { sorted } => Type::Map(Box::new(pb::MapType { keys_sorted: Some(*sorted), el })),
    }
}

/// The legs of a union in the order of their names, so that one type has one form.
fn legs_to_proto<'a>(legs: impl Iterator<Item = &'a LogicalType>) -> Result<Vec<pb::VecType>> {
    let mut legs = legs.map(|leg| Ok((rtdb_columnar::leg_name(leg)?, type_to_proto(leg)?))).collect::<Result<Vec<_>>>()?;
    legs.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(legs.into_iter().map(|(_, ty)| ty).collect())
}

fn scalar_to_proto(value: &ScalarType) -> Result<Type> {
    Ok(match columns_step::stored(value).map_err(unstored)? {
        Stored::Simple(tag) => Type::Simple(tag),
        Stored::FixedSizeBinary(width) => Type::FixedSizeBinary(width),
        Stored::Decimal { precision, scale, bit_width } =>
            Type::Decimal(Box::new(pb::Decimal { precision: Some(precision), scale: Some(scale), bit_width: Some(bit_width) })),
        Stored::Timestamp { unit, timezone } => Type::Timestamp(Box::new(pb::Timestamp { unit: Some(unit), timezone: timezone.clone() })),
        Stored::Date(unit) => Type::Date(Box::new(pb::Date { unit: Some(unit) })),
        Stored::Time { unit, bit_width } => Type::Time(Box::new(pb::Time { unit: Some(unit), bit_width: Some(bit_width) })),
        Stored::Duration(unit) => Type::Duration(unit),
        Stored::Interval(unit) => Type::Interval(Box::new(pb::Interval { unit: Some(unit) })),
    })
}

fn unstored(why: Unstored) -> Anomaly {
    match why {
        Unstored::Unsigned => Anomaly::from_code(crate::errors::COL_META_UNSIGNED_INT, "unsigned ints"),
        Unstored::HalfFloat => Anomaly::from_code(crate::errors::COL_META_FLOAT_PRECISION, "float precision HALF"),
    }
}

fn decode_unit(unit: i32) -> Result<TimeUnit> {
    columns_step::unit_of(unit).ok_or_else(|| invalid(format!("Unknown time unit: {unit}")))
}

fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::COL_META_TYPE, message.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_type_that_lost_a_part_is_refused() {
        let without_scale = pb::Decimal { precision: Some(10), scale: None, bit_width: Some(128) };
        assert!(type_from_proto(&pb::VecType { r#type: Some(Type::Decimal(Box::new(without_scale))) }).is_err());
        let without_unit = pb::Timestamp { unit: None, timezone: None };
        assert!(type_from_proto(&pb::VecType { r#type: Some(Type::Timestamp(Box::new(without_unit))) }).is_err());
    }

    #[test]
    fn unsupported_scalar_metadata_preserves_the_reference_error_branch() {
        for scalar in [ScalarType::U8, ScalarType::U16, ScalarType::U32, ScalarType::U64, ScalarType::F16] {
            let (code, message) = if scalar == ScalarType::F16 { ("rtdb.format/col-meta-float-precision", "float precision HALF") } else { ("rtdb.format/col-meta-unsigned-int", "unsigned ints") };
            for ty in [LogicalType::Scalar(scalar.clone()), LogicalType::list(LogicalType::Scalar(scalar.clone()))] {
                let error = type_to_proto(&ty).unwrap_err();
                assert_eq!(error.category(), rtdb_value::error::AnomalyCategory::Unsupported);
                assert_eq!(error.code.name, code);
                assert_eq!(error.message.as_deref(), Some(message));
            }
        }
    }

    #[test]
    fn every_stored_scalar_type_reads_back() {
        use rtdb_storage_encoding::logical::IntervalUnit;

        let units = [TimeUnit::Second, TimeUnit::Millisecond, TimeUnit::Microsecond, TimeUnit::Nanosecond];
        let mut scalars = vec![
            ScalarType::Bool, ScalarType::I8, ScalarType::I16, ScalarType::I32, ScalarType::I64, ScalarType::F32, ScalarType::F64,
            ScalarType::Utf8, ScalarType::Binary, ScalarType::Keyword, ScalarType::Uri, ScalarType::Uuid, ScalarType::Oid,
            ScalarType::RegClass, ScalarType::RegProc, ScalarType::FixedSizeBinary(16),
            ScalarType::Decimal { precision: 10, scale: 2, bit_width: 128 }, ScalarType::DateDay, ScalarType::DateMilli,
            ScalarType::Interval(IntervalUnit::YearMonth), ScalarType::Interval(IntervalUnit::DayTime),
            ScalarType::Interval(IntervalUnit::MonthDayNano), ScalarType::IntervalMonthDayMicro,
        ];
        scalars.extend(units.map(ScalarType::Duration));
        scalars.extend(units.map(|unit| ScalarType::Timestamp { unit, timezone: Some("UTC".into()) }));
        for scalar in scalars {
            let ty = LogicalType::Scalar(scalar);
            assert_eq!(type_from_proto(&type_to_proto(&ty).unwrap()).unwrap(), ty);
        }
    }

    #[test]
    fn removed_transit_scalar_type_tag_is_refused() {
        let error = type_from_proto(&pb::VecType { r#type: Some(Type::Simple(12)) }).unwrap_err();
        assert_eq!(error.code.name, "rtdb.format/col-meta-type");
    }
}
