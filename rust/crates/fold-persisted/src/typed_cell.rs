//! The stored cell of a typed value and its type, shared by the writer and by the reads that take a table's columns from its
//! definition.

use rtdb_typed::model::{ColumnType, EXPIRES, Value};
use rtdb_value::{
    decimal_text::DecimalValue, error::Result, list_value::ListValue,
    logical::{ListKind, LogicalType, ScalarType, TimeUnit}, ordered::StructFields, value::Value as Stored,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod layout;
#[path = "typed_cell_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod typed_cell_step;
use typed_cell_step as step;

pub const LONGITUDE: &str = "lon";
pub const LATITUDE: &str = "lat";
const UTC: &str = "UTC";

pub fn timestamp(micros: i64) -> Stored { Stored::instant(micros, TimeUnit::Microsecond, UTC) }

/// The end that a stored version of a typed row has. `Err` holds a cell that is no instant.
pub fn end_of(cells: &StructFields<Stored>) -> std::result::Result<Option<i64>, &Stored> {
    match cells.get(EXPIRES) {
        None | Some(Stored::Null | Stored::Undefined) => Ok(None),
        Some(cell) => step::told_end(cell, micros(cell)),
    }
}

/// The digest of the span that a stored version of a typed row has ([`rtdb_typed::model::SPAN`]).
pub fn span_of(cells: &StructFields<Stored>) -> Option<[u8; 32]> {
    match cells.get(rtdb_typed::model::SPAN) {
        Some(Stored::Binary(span)) => Some(rtdb_typed::seek::span_digest(span)),
        _ => None,
    }
}

pub fn micros(stored: &Stored) -> Option<i64> {
    match stored {
        Stored::Timestamp { value, unit, .. } => step::ticks(unit.rescale_ticks(*value, TimeUnit::Microsecond)),
        _ => None,
    }
}

fn stored_primitive(value: &Value) -> Option<Stored> {
    Some(match value {
        Value::Null => Stored::Null,
        Value::Bool(value) => Stored::Bool(*value),
        Value::Int64(value) => Stored::I64(*value),
        Value::Float64(value) => Stored::F64(value.0),
        Value::Utf8(value) => Stored::Utf8(value.clone()),
        Value::Binary(value) | Value::Id(value) | Value::Geometry(value) => Stored::Binary(value.clone()),
        Value::Timestamp(value) => timestamp(*value),
        Value::Decimal { .. } | Value::Vector(_) | Value::Point { .. } | Value::List(_) | Value::Struct(_) => return None,
    })
}

/// The stored cell of a non-null value.
pub fn stored(value: &Value) -> Result<Stored> {
    if let Some(cell) = stored_primitive(value) { return Ok(cell); }
    Ok(match value {
        Value::Decimal { scale, unscaled } => {
            let (precision, scale, bit_width) = layout::decimal_shape(*scale);
            Stored::Decimal(DecimalValue::new(unscaled.to_be_bytes().to_vec(), precision, scale, bit_width)?)
        }
        Value::Vector(values) => Stored::List(ListValue::try_from_cells(values.iter().map(|value| Ok(Stored::F32(value.0))))?),
        Value::Point { lon, lat } => Stored::Struct(StructFields::from([(LONGITUDE.to_owned(), Stored::F64(lon.0)), (LATITUDE.to_owned(), Stored::F64(lat.0))])),
        Value::List(values) => Stored::List(ListValue::try_from_cells(values.iter().map(stored))?),
        Value::Struct(fields) => Stored::Struct(fields.iter().filter(|(_, value)| layout::keep_struct_field(value.is_null()))
            .map(|(name, value)| Ok((name.clone(), stored(value)?))).collect::<Result<_>>()?),
        Value::Null | Value::Bool(_) | Value::Int64(_) | Value::Float64(_) | Value::Utf8(_)
        | Value::Binary(_) | Value::Id(_) | Value::Geometry(_) | Value::Timestamp(_) => Stored::Null,
    })
}

fn stored_scalar_type(ty: &ColumnType) -> Option<ScalarType> {
    Some(match ty {
        ColumnType::Bool => ScalarType::Bool,
        ColumnType::Int64 => ScalarType::I64,
        ColumnType::Float64 => ScalarType::F64,
        ColumnType::Utf8 => ScalarType::Utf8,
        ColumnType::Binary | ColumnType::Id | ColumnType::Geometry => ScalarType::Binary,
        ColumnType::Timestamp => ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some(UTC.into()) },
        ColumnType::Decimal { scale, .. } => {
            let (precision, scale, bit_width) = layout::decimal_shape(*scale);
            ScalarType::Decimal { precision, scale, bit_width }
        }
        ColumnType::Vector { .. } | ColumnType::List(_) | ColumnType::Point | ColumnType::Struct(_) => return None,
    })
}

/// The type of every cell that [`stored`] gives for a value of the declared type `ty`.
pub fn stored_type(ty: &ColumnType) -> LogicalType {
    if let Some(scalar) = stored_scalar_type(ty) { return LogicalType::Scalar(scalar); }
    let list = |element| LogicalType::List { kind: ListKind::List, element: Box::new(element) };
    match ty {
        ColumnType::Vector { .. } => list(LogicalType::Scalar(ScalarType::F32)),
        ColumnType::List(item) => list(stored_type(item)),
        ColumnType::Point => LogicalType::Struct(
            [LONGITUDE, LATITUDE].into_iter().map(|name| (name.to_owned(), LogicalType::Scalar(ScalarType::F64))).collect(),
        ),
        ColumnType::Struct(fields) => LogicalType::Struct(fields.iter().map(|field| {
            let ty = stored_type(&field.ty);
            (field.name.clone(), if field.nullable { ty.maybe() } else { ty })
        }).collect()),
        ColumnType::Bool | ColumnType::Int64 | ColumnType::Float64 | ColumnType::Utf8 | ColumnType::Binary
        | ColumnType::Id | ColumnType::Geometry | ColumnType::Timestamp | ColumnType::Decimal { .. } => LogicalType::Null,
    }
}

#[cfg(test)]
mod tests {
    use rtdb_typed::model::{F32, F64, FieldType};

    use super::*;

    #[test]
    fn a_stored_type_holds_the_type_of_each_cell_of_its_values() {
        let field = |name: &str, nullable| FieldType { name: name.into(), ty: ColumnType::Int64, nullable };
        let list = || ColumnType::List(Box::new(ColumnType::Utf8));
        for (ty, value, whole) in [
            (ColumnType::Bool, Value::Bool(true), true),
            (ColumnType::Int64, Value::Int64(1), true),
            (ColumnType::Float64, Value::Float64(F64(1.5)), true),
            (ColumnType::Utf8, Value::Utf8("a".into()), true),
            (ColumnType::Binary, Value::Binary(vec![1]), true),
            (ColumnType::Id, Value::Id(vec![1]), true),
            (ColumnType::Timestamp, Value::Timestamp(1), true),
            (ColumnType::Decimal { precision: 5, scale: 2 }, Value::Decimal { scale: 2, unscaled: 125 }, true),
            (ColumnType::Vector { dims: 1 }, Value::Vector(vec![F32(1.0)]), true),
            (ColumnType::Point, Value::Point { lon: F64(1.0), lat: F64(2.0) }, true),
            (list(), Value::List(vec![Value::Utf8("a".into())]), true),
            (list(), Value::List(vec![]), false),
            (ColumnType::Struct(vec![field("a", false), field("b", false)]), Value::Struct([("a".into(), Value::Int64(1)), ("b".into(), Value::Int64(2))].into()), true),
            (ColumnType::Struct(vec![field("a", false), field("b", true)]), Value::Struct([("a".into(), Value::Int64(1))].into()), false),
        ] {
            let (declared, cell) = (stored_type(&ty), stored(&value).unwrap().logical_type());
            assert_eq!(declared.join(&cell), declared, "{ty:?}");
            assert_eq!(declared == cell, whole, "{ty:?}");
        }
    }
}
