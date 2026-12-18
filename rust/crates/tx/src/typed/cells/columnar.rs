//! Reads typed cells from an event page in place, including the selected legs of compacted columns.

use arrow_array::{
    BooleanArray, FixedSizeBinaryArray, Float32Array, Float64Array, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
};
use arrow_schema::{DataType, TimeUnit as ArrowTimeUnit};
use rtdb_columnar::{ArrowCell, EXTENSION_NAME_KEY};
use rtdb_format::{SystemColumn, event::EventRef};
use rtdb_typed::model::{ColumnType, EXPIRES, F32, F64, TableName, UNITS, Value};
use rtdb_value::{coord::Cut as Basis, error::Result, logical::{ListKind, TimeUnit}};

use super::common::{LATITUDE, LONGITUDE, decimal_value, invalid, type_mismatch};

fn cell<'a>(event: &EventRef<'a>, name: &str) -> Option<ArrowCell<'a>> {
    let (field, array, row) = event.put_column(name)?;
    Some(ArrowCell { field, array, row })
}

pub fn event_binary<'a>(event: &EventRef<'a>, name: &str) -> Option<&'a [u8]> {
    cell(event, name)?.binary()
}

pub fn event_visibility_label<'a>(event: &EventRef<'a>, name: &str) -> Option<&'a [u8]> {
    let cell = cell(event, name)?.physical().ok()?;
    if cell.field.metadata().contains_key(EXTENSION_NAME_KEY) || cell.array.is_null(cell.row) { return None; }
    match cell.field.data_type() {
        DataType::FixedSizeBinary(_) => Some(cell.array.as_any().downcast_ref::<FixedSizeBinaryArray>()?.value(cell.row)),
        _ => cell.binary(),
    }.filter(|label| !label.is_empty())
}

pub fn event_written_basis(event: &EventRef<'_>) -> Option<Basis> {
    Basis::from_bytes(event_binary(event, SystemColumn::WrittenBasis.name())?).ok()
}

pub(crate) fn event_written_position(event: &EventRef<'_>) -> Option<u64> {
    event_written_basis(event).map(|basis| basis.position())
}

pub(crate) fn event_units<'a>(
    event: &EventRef<'a>, table: &'a TableName,
) -> Result<impl Iterator<Item = Result<&'a [u8]>> + 'a> {
    let list = match cell(event, UNITS) {
        Some(cell) if !cell.is_undefined()? => Some(cell.list()
            .ok_or_else(|| invalid(format!("A row of {table} holds units that are not a list")))?),
        _ => None,
    };
    Ok(list.into_iter().flatten().map(move |cell| {
        cell.binary().ok_or_else(|| invalid(format!("A row of {table} holds a unit that is not binary")))
    }))
}

pub(super) fn event_expiry(event: &EventRef<'_>) -> Result<Option<i64>> {
    match cell(event, EXPIRES) {
        Some(cell) if !cell.is_null()? => timestamp_micros(cell).map(Some)
            .ok_or_else(|| invalid("A stored expiry is not a timestamp")),
        _ => Ok(None),
    }
}

pub(super) fn event_column_value(event: &EventRef<'_>, name: &str, ty: &ColumnType) -> Result<Value> {
    cell(event, name).map_or(Ok(Value::Null), |cell| value(ty, cell))
}

fn timestamp_micros(cell: ArrowCell<'_>) -> Option<i64> {
    let ArrowCell { field, array, row } = cell.physical().ok()?;
    if field.metadata().contains_key(EXTENSION_NAME_KEY) || array.is_null(row) { return None; }
    let (unit, ticks) = match field.data_type() {
        DataType::Timestamp(ArrowTimeUnit::Second, _) =>
            (TimeUnit::Second, array.as_any().downcast_ref::<TimestampSecondArray>()?.value(row)),
        DataType::Timestamp(ArrowTimeUnit::Millisecond, _) =>
            (TimeUnit::Millisecond, array.as_any().downcast_ref::<TimestampMillisecondArray>()?.value(row)),
        DataType::Timestamp(ArrowTimeUnit::Microsecond, _) =>
            (TimeUnit::Microsecond, array.as_any().downcast_ref::<TimestampMicrosecondArray>()?.value(row)),
        DataType::Timestamp(ArrowTimeUnit::Nanosecond, _) =>
            (TimeUnit::Nanosecond, array.as_any().downcast_ref::<TimestampNanosecondArray>()?.value(row)),
        _ => return None,
    };
    unit.rescale_ticks(ticks, TimeUnit::Microsecond).ok()
}

fn float64(cell: ArrowCell<'_>) -> Option<f64> {
    let cell = cell.physical().ok()?;
    if cell.field.metadata().contains_key(EXTENSION_NAME_KEY) || cell.array.is_null(cell.row) { return None; }
    if let Some(array) = cell.array.as_any().downcast_ref::<Float64Array>() {
        return Some(array.value(cell.row));
    }
    cell.array.as_any().downcast_ref::<Float32Array>().map(|array| f64::from(array.value(cell.row)))
}

fn value(ty: &ColumnType, cell: ArrowCell<'_>) -> Result<Value> {
    let cell = cell.physical()?;
    if cell.is_null()? { return Ok(Value::Null); }
    let mismatch = || type_mismatch(ty);
    Ok(match ty {
        ColumnType::Bool if !cell.field.metadata().contains_key(EXTENSION_NAME_KEY) => {
            Value::Bool(cell.array.as_any().downcast_ref::<BooleanArray>().ok_or_else(mismatch)?.value(cell.row))
        }
        ColumnType::Int64 => Value::Int64(cell.int64().ok_or_else(mismatch)?),
        ColumnType::Float64 => Value::Float64(F64(float64(cell).ok_or_else(mismatch)?)),
        ColumnType::Decimal { .. } => {
            let (params, bytes) = cell.decimal_coefficient()?.filter(|(params, _)| params.bit_width == 128)
                .ok_or_else(mismatch)?;
            decimal_value(ty, params.scale, i128::from_be_bytes(*bytes.last_chunk::<16>().expect("a 32-byte coefficient")))?
        }
        ColumnType::Utf8 => Value::Utf8(cell.utf8().ok_or_else(mismatch)?.to_owned()),
        ColumnType::Binary => Value::Binary(cell.binary().ok_or_else(mismatch)?.to_vec()),
        ColumnType::Id => Value::Id(cell.binary().ok_or_else(mismatch)?.to_vec()),
        ColumnType::Geometry => Value::Geometry(cell.binary().ok_or_else(mismatch)?.to_vec()),
        ColumnType::Timestamp => Value::Timestamp(timestamp_micros(cell).ok_or_else(mismatch)?),
        ColumnType::Vector { .. } if matches!(cell.sequence_kind(), Some(ListKind::List | ListKind::FixedSizeList(_))) => {
            Value::Vector(cell.sequence().ok_or_else(mismatch)?.map(|element| {
                float64(element).map(|value| F32(value as f32)).ok_or_else(mismatch)
            }).collect::<Result<_>>()?)
        }
        ColumnType::Point => {
            let coordinate = |name| cell.structure().and_then(|mut fields| fields.find(|field| field.field.name() == name))
                .and_then(float64).map(F64).ok_or_else(mismatch);
            let (lon, lat) = (coordinate(LONGITUDE)?, coordinate(LATITUDE)?);
            Value::Point { lon, lat }
        }
        ColumnType::List(item) => Value::List(cell.list().ok_or_else(mismatch)?
            .map(|child| value(item, child)).collect::<Result<_>>()?),
        ColumnType::Struct(fields) => {
            let children = cell.structure().ok_or_else(mismatch)?;
            Value::Struct(children.filter_map(|child| {
                let field = fields.iter().find(|field| &field.name == child.field.name())?;
                Some(value(&field.ty, child).map(|value| (field.name.clone(), value)))
            }).collect::<Result<_>>()?)
        }
        ColumnType::Bool | ColumnType::Vector { .. } => return Err(mismatch()),
    })
}
