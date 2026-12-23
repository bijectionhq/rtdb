//! The stored cell of a typed value, shared by the writer and by the reads that show a definition's backfill.

use rtdb_typed::model::{MAX_DECIMAL_PRECISION, Value};
use rtdb_value::{
    decimal_text::DecimalValue, error::Result, list_value::ListValue, logical::TimeUnit, ordered::StructFields, value::Value as Stored,
};

pub const LONGITUDE: &str = "lon";
pub const LATITUDE: &str = "lat";
const UTC: &str = "UTC";

pub fn timestamp(micros: i64) -> Stored { Stored::Timestamp { value: micros, unit: TimeUnit::Microsecond, timezone: Some(UTC.into()) } }

/// The stored cell of a non-null value.
pub fn stored(value: &Value) -> Result<Stored> {
    Ok(match value {
        Value::Null => Stored::Null,
        Value::Bool(value) => Stored::Bool(*value),
        Value::Int64(value) => Stored::I64(*value),
        Value::Float64(value) => Stored::F64(value.0),
        Value::Decimal { scale, unscaled } => Stored::Decimal(DecimalValue::new(
            unscaled.to_be_bytes().to_vec(), i32::from(MAX_DECIMAL_PRECISION), i32::from(*scale), 128,
        )?),
        Value::Utf8(value) => Stored::Utf8(value.clone()),
        Value::Binary(value) | Value::Id(value) | Value::Geometry(value) => Stored::Binary(value.clone()),
        Value::Timestamp(value) => timestamp(*value),
        Value::Vector(values) => Stored::List(ListValue::try_from_cells(values.iter().map(|value| Ok(Stored::F32(value.0))))?),
        Value::Point { lon, lat } => Stored::Struct(StructFields::from([(LONGITUDE.to_owned(), Stored::F64(lon.0)), (LATITUDE.to_owned(), Stored::F64(lat.0))])),
        Value::List(values) => Stored::List(ListValue::try_from_cells(values.iter().map(stored))?),
        Value::Struct(fields) => Stored::Struct(fields.iter().filter(|(_, value)| !value.is_null())
            .map(|(name, value)| Ok((name.clone(), stored(value)?))).collect::<Result<_>>()?),
    })
}
