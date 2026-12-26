//! Reads typed cells from an event page in place, including the selected legs of compacted columns.

#[path = "columnar_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod columnar_step;
use columnar_step as step;

use arrow_array::{BooleanArray, FixedSizeBinaryArray, Float32Array, Float64Array};
use arrow_schema::DataType;
use rtdb_columnar::{ArrowCell, EXTENSION_NAME_KEY};
use rtdb_format::{SystemColumn, event::EventRef};
use rtdb_typed::model::{ColumnType, F32, F64, FieldType, TableName, UNITS, Value};
use rtdb_value::{coord::Cut as Basis, error::Result, logical::ListKind};

use rtdb_fold_persisted::typed_cell::{LATITUDE, LONGITUDE};

use super::common::{decimal_value, invalid, type_mismatch};

fn cell<'a>(event: &EventRef<'a>, name: &str) -> Option<ArrowCell<'a>> {
    let (field, array, row) = event.put_column(name)?;
    Some(ArrowCell { field, array, row })
}

pub fn event_binary<'a>(event: &EventRef<'a>, name: &str) -> Option<&'a [u8]> {
    cell(event, name)?.binary()
}

fn plain(cell: ArrowCell<'_>) -> Option<ArrowCell<'_>> {
    step::plain(cell.field.metadata().contains_key(EXTENSION_NAME_KEY), cell)
}

fn plain_value(cell: ArrowCell<'_>) -> Option<ArrowCell<'_>> {
    let cell = plain(cell.physical().ok()?)?;
    step::non_null(cell.array.is_null(cell.row), cell)
}

pub fn event_visibility_label<'a>(event: &EventRef<'a>, name: &str) -> Option<&'a [u8]> {
    let cell = plain_value(cell(event, name)?)?;
    match cell.field.data_type() {
        DataType::FixedSizeBinary(_) => Some(cell.array.as_any().downcast_ref::<FixedSizeBinaryArray>()?.value(cell.row)),
        _ => cell.binary(),
    }.filter(|label| step::visible_label(label.len()))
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
    let Some(units) = cell(event, UNITS) else { return unit_values(None, table); };
    unit_values(step::units_column(units.is_undefined()?, units), table)
}

fn unit_values<'a>(
    units: Option<ArrowCell<'a>>, table: &'a TableName,
) -> Result<impl Iterator<Item = Result<&'a [u8]>> + 'a> {
    let list = units.map(|cell| cell.list()
        .ok_or_else(|| invalid(format!("A row of {table} holds units that are not a list")))).transpose()?;
    Ok(list.into_iter().flatten().map(move |cell| {
        cell.binary().ok_or_else(|| invalid(format!("A row of {table} holds a unit that is not binary")))
    }))
}

/// The end of the version in `event`.
pub fn event_expiry(event: &EventRef<'_>) -> Result<Option<i64>> {
    rtdb_fold_persisted::expiry_entries::event_end(event)
        .map_err(|refused| refused.unwrap_or_else(|| invalid("A stored expiry is not a timestamp")))
}

pub(super) fn event_column_value(event: &EventRef<'_>, name: &str, ty: &ColumnType) -> Result<Value> {
    step::column_or_null(cell(event, name).map(|cell| value(ty, cell)), Value::Null)
}

fn float64(cell: ArrowCell<'_>) -> Option<f64> {
    let cell = plain_value(cell)?;
    if let Some(array) = cell.array.as_any().downcast_ref::<Float64Array>() {
        return Some(array.value(cell.row));
    }
    cell.array.as_any().downcast_ref::<Float32Array>().map(|array| f64::from(array.value(cell.row)))
}

fn value(ty: &ColumnType, cell: ArrowCell<'_>) -> Result<Value> {
    let cell = cell.physical()?;
    let Some(cell) = step::non_null(cell.is_null()?, cell) else { return Ok(Value::Null); };
    let mismatch = || type_mismatch(ty);
    match ty {
        ColumnType::Bool => {
            let cell = plain(cell).ok_or_else(mismatch)?;
            Ok(Value::Bool(cell.array.as_any().downcast_ref::<BooleanArray>().ok_or_else(mismatch)?.value(cell.row)))
        }
        ColumnType::Decimal { .. } => decimal(ty, cell),
        ColumnType::Vector { .. } => vector(ty, cell),
        ColumnType::Point => point(ty, cell),
        ColumnType::List(item) => Ok(Value::List(cell.list().ok_or_else(mismatch)?
            .map(|child| value(item, child)).collect::<Result<_>>()?)),
        ColumnType::Struct(fields) => structure(ty, fields, cell),
        ColumnType::Int64 | ColumnType::Float64 | ColumnType::Utf8 | ColumnType::Binary
        | ColumnType::Id | ColumnType::Geometry | ColumnType::Timestamp => scalar(ty, cell),
    }
}

fn structure(ty: &ColumnType, fields: &[FieldType], cell: ArrowCell<'_>) -> Result<Value> {
    let children = cell.structure().ok_or_else(|| type_mismatch(ty))?;
    Ok(Value::Struct(children.filter_map(|child| {
        let field = fields.iter().find(|field| &field.name == child.field.name())?;
        Some(value(&field.ty, child).map(|value| (field.name.clone(), value)))
    }).collect::<Result<_>>()?))
}

fn decimal(ty: &ColumnType, cell: ArrowCell<'_>) -> Result<Value> {
    let (params, bytes) = cell.decimal_coefficient()?.filter(|(params, _)| step::decimal_width(params.bit_width))
        .ok_or_else(|| type_mismatch(ty))?;
    decimal_value(ty, params.scale, i128::from_be_bytes(step::coefficient(&bytes)))
}

fn scalar(ty: &ColumnType, cell: ArrowCell<'_>) -> Result<Value> {
    let mismatch = || type_mismatch(ty);
    Ok(match ty {
        ColumnType::Int64 => Value::Int64(cell.int64().ok_or_else(mismatch)?),
        ColumnType::Float64 => Value::Float64(F64(float64(cell).ok_or_else(mismatch)?)),
        ColumnType::Utf8 => Value::Utf8(cell.utf8().ok_or_else(mismatch)?.to_owned()),
        ColumnType::Binary => Value::Binary(cell.binary().ok_or_else(mismatch)?.to_vec()),
        ColumnType::Id => Value::Id(cell.binary().ok_or_else(mismatch)?.to_vec()),
        ColumnType::Geometry => Value::Geometry(cell.binary().ok_or_else(mismatch)?.to_vec()),
        ColumnType::Timestamp => Value::Timestamp(cell.timestamp_micros().ok_or_else(mismatch)?),
        ColumnType::Bool | ColumnType::Decimal { .. } | ColumnType::Vector { .. } | ColumnType::Point
        | ColumnType::List(_) | ColumnType::Struct(_) => return Err(mismatch()),
    })
}

fn vector(ty: &ColumnType, cell: ArrowCell<'_>) -> Result<Value> {
    let kind = cell.sequence_kind();
    if !step::vector_layout(matches!(kind, Some(ListKind::List)), matches!(kind, Some(ListKind::FixedSizeList(_)))) {
        return Err(type_mismatch(ty));
    }
    let mismatch = || type_mismatch(ty);
    Ok(Value::Vector(cell.sequence().ok_or_else(mismatch)?.map(|element| {
        float64(element).map(|value| F32(value as f32)).ok_or_else(mismatch)
    }).collect::<Result<_>>()?))
}

fn point(ty: &ColumnType, cell: ArrowCell<'_>) -> Result<Value> {
    let coordinate = |name| cell.structure().and_then(|mut fields| fields.find(|field| field.field.name() == name))
        .and_then(float64).map(F64).ok_or_else(|| type_mismatch(ty));
    Ok(Value::Point { lon: coordinate(LONGITUDE)?, lat: coordinate(LATITUDE)? })
}
