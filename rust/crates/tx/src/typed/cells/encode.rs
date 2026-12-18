//! Encodes the authored typed values into the durable event document layout.

use std::sync::Arc;

use arrow_array::{Array, NullArray};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, Fields, TimeUnit};
use rtdb_budget::{
    credit::{Credit, try_funded_vec_with_capacity, try_push},
    memory::MemoryBudget,
};
use rtdb_columnar::{
    FundedAllocation, FundedBinaryBuilder, FundedBitmapBuilder, FundedBooleanBuilder, FundedBufferBuilder,
    FundedColumn, FundedColumnBuilder, FundedDecimal128Builder, FundedFloat32Builder, FundedFloat64Builder,
    FundedInt64Builder, FundedStringBuilder, FundedTimestampMicrosecondBuilder,
};
use rtdb_format::SystemColumn;
use rtdb_typed::model::{EXPIRES, ID, MAX_DECIMAL_PRECISION, PLACE, Row, UNITS, Value, WRITTEN_COLUMN};
use rtdb_value::{coord::Cut as Basis, error::Result, ordered::OrderedSet};

use super::common::{LATITUDE, LONGITUDE, UTC, invalid};

pub(crate) fn document(row: &Row, key: &[u8], basis: Basis, memory: &Arc<MemoryBudget>) -> Result<FundedColumn> {
    let credit = Credit::with_chunk(memory, 0);
    let mut fields = Vec::with_capacity(row.columns.len() + 5);
    let mut columns = Vec::with_capacity(fields.capacity());
    let mut add = |name: &str, column: FundedColumn| {
        fields.push(field(name, &column));
        columns.push(column);
    };
    if let Some(expires) = row.expires {
        add(EXPIRES, timestamps([Some(expires)].into_iter(), &credit)?);
    }
    add(PLACE, binaries([Some(row.place.as_slice())].into_iter(), &credit)?);
    let units = if row.units.is_empty() { nulls(0)? } else {
        binaries(row.units.iter().map(|unit| Some(unit.as_slice())), &credit)?
    };
    add(UNITS, list(units, [0, row.units.len()], None, &credit)?);
    for (name, value) in &row.columns {
        if name != WRITTEN_COLUMN && !value.is_null() {
            add(name, values(&[Some(value)], &credit)?);
        }
    }
    add(ID, binaries([Some(key)].into_iter(), &credit)?);
    add(SystemColumn::WrittenBasis.name(), binaries([Some(basis.to_bytes().as_slice())].into_iter(), &credit)?);
    let document = FundedColumn::from_struct(Fields::from(fields), columns, None, 1)?;
    credit.flush_unused();
    Ok(document)
}

fn field(name: &str, column: &FundedColumn) -> Arc<Field> {
    let array = column.array();
    Arc::new(Field::new(name, array.data_type().clone(), array.logical_null_count() != 0))
}

fn nulls(len: usize) -> Result<FundedColumn> {
    FundedColumn::bufferless(Arc::new(NullArray::new(len)))
}

fn binaries<'a>(values: impl ExactSizeIterator<Item = Option<&'a [u8]>>, credit: &Credit) -> Result<FundedColumn> {
    let mut builder = FundedBinaryBuilder::with_capacity(credit, values.len(), 0)?;
    for value in values { builder.append_option(value)?; }
    builder.finish()
}

fn timestamps(values: impl ExactSizeIterator<Item = Option<i64>>, credit: &Credit) -> Result<FundedColumn> {
    let mut builder = FundedTimestampMicrosecondBuilder::with_capacity(credit, values.len())?
        .with_data_type(DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into())));
    for value in values { builder.append_option(value)?; }
    builder.finish()
}

type Validity = Option<(NullBuffer, Option<Arc<FundedAllocation>>)>;

fn list(
    child: FundedColumn, offsets: impl IntoIterator<Item = usize>, validity: Validity, credit: &Credit,
) -> Result<FundedColumn> {
    let field = field("$data$", &child);
    let mut positions = FundedBufferBuilder::<i32>::new(credit);
    for offset in offsets {
        positions.append(i32::try_from(offset).map_err(|_| invalid("A stored list exceeds the Arrow offset limit"))?)?;
    }
    let (offsets, owner) = positions.finish_scalar();
    FundedColumn::from_list(field, (OffsetBuffer::new(offsets), owner), child, validity)
}

fn values(cells: &[Option<&Value>], credit: &Credit) -> Result<FundedColumn> {
    let kind = cells.iter().flatten().find(|value| !value.is_null()).copied();
    let cells = cells.iter().map(|cell| cell.filter(|value| !value.is_null()));
    let mismatch = || invalid("A typed column changed type within a stored list");
    macro_rules! typed {
        ($pattern:pat $(if $guard:expr)? => $value:expr) => {
            cells.clone().map(|cell| match cell {
                Some($pattern) $(if $guard)? => Ok(Some($value)),
                None => Ok(None),
                Some(_) => Err(mismatch()),
            })
        };
    }
    macro_rules! scalar {
        ($builder:ident, $pattern:pat => $value:expr) => {{
            let mut array = $builder::with_capacity(credit, cells.len())?;
            for cell in typed!($pattern => $value) { array.append_option(cell?)?; }
            array.finish()
        }};
    }
    match kind {
        None | Some(Value::Null) => nulls(cells.len()),
        Some(Value::Bool(_)) => scalar!(FundedBooleanBuilder, Value::Bool(value) => *value),
        Some(Value::Int64(_)) => scalar!(FundedInt64Builder, Value::Int64(value) => *value),
        Some(Value::Float64(_)) => scalar!(FundedFloat64Builder, Value::Float64(value) => value.0),
        Some(Value::Decimal { scale, .. }) => {
            let data_type = DataType::Decimal128(MAX_DECIMAL_PRECISION, i8::try_from(*scale).map_err(|_| mismatch())?);
            let mut builder = FundedDecimal128Builder::with_capacity(credit, cells.len())?.with_data_type(data_type);
            for cell in typed!(Value::Decimal { scale: actual, unscaled } if actual == scale => *unscaled) {
                builder.append_option(cell?)?;
            }
            builder.finish()
        }
        Some(Value::Utf8(_)) => {
            let mut array = FundedStringBuilder::with_capacity(credit, cells.len(), 0)?;
            for cell in typed!(Value::Utf8(value) => value.as_str()) { array.append_option(cell?)?; }
            array.finish()
        }
        Some(Value::Binary(_) | Value::Id(_) | Value::Geometry(_)) => {
            let mut array = FundedBinaryBuilder::with_capacity(credit, cells.len(), 0)?;
            for cell in typed!(Value::Binary(value) | Value::Id(value) | Value::Geometry(value) => value.as_slice()) {
                array.append_option(cell?)?;
            }
            array.finish()
        }
        Some(Value::Timestamp(_)) => {
            let mut array = FundedTimestampMicrosecondBuilder::with_capacity(credit, cells.len())?
                .with_data_type(DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into())));
            for cell in typed!(Value::Timestamp(value) => *value) { array.append_option(cell?)?; }
            array.finish()
        }
        Some(Value::Vector(_)) => {
            let mut child = FundedFloat32Builder::new(credit);
            let mut offsets = try_funded_vec_with_capacity(cells.len() + 1, credit.allocator())?;
            try_push(&mut offsets, 0)?;
            for entries in typed!(Value::Vector(entries) => entries) {
                if let Some(entries) = entries? {
                    for component in entries { child.append_value(component.0)?; }
                }
                try_push(&mut offsets, child.len())?;
            }
            let child = if child.is_empty() { nulls(0)? } else { child.finish()? };
            list(child, offsets.iter().copied(), validity(cells, credit)?, credit)
        }
        Some(Value::List(_)) => {
            let mut children = try_funded_vec_with_capacity(0, credit.allocator())?;
            let mut offsets = try_funded_vec_with_capacity(cells.len() + 1, credit.allocator())?;
            try_push(&mut offsets, 0)?;
            for entries in typed!(Value::List(entries) => entries) {
                if let Some(entries) = entries? {
                    for child in entries { try_push(&mut children, Some(child))?; }
                }
                try_push(&mut offsets, children.len())?;
            }
            let children = values(&children, credit)?;
            list(children, offsets.iter().copied(), validity(cells, credit)?, credit)
        }
        Some(Value::Point { .. }) => {
            let mut lon = FundedFloat64Builder::with_capacity(credit, cells.len())?;
            let mut lat = FundedFloat64Builder::with_capacity(credit, cells.len())?;
            for coords in typed!(Value::Point { lon, lat } => (lon.0, lat.0)) {
                let coords = coords?;
                lon.append_option(coords.map(|(lon, _)| lon))?;
                lat.append_option(coords.map(|(_, lat)| lat))?;
            }
            let (lon, lat) = (lon.finish()?, lat.finish()?);
            FundedColumn::from_struct(Fields::from(vec![field(LONGITUDE, &lon), field(LATITUDE, &lat)]),
                vec![lon, lat], validity(cells.clone(), credit)?, cells.len())
        }
        Some(Value::Struct(_)) => {
            let mut names = OrderedSet::new();
            for object in typed!(Value::Struct(fields) => fields) {
                if let Some(object) = object? {
                    names.extend(object.iter().filter(|(_, value)| !value.is_null()).map(|(name, _)| name));
                }
            }
            let mut fields = Vec::with_capacity(names.len());
            let mut columns = Vec::with_capacity(names.len());
            let mut children = try_funded_vec_with_capacity(cells.len(), credit.allocator())?;
            for name in names {
                children.clear();
                for object in typed!(Value::Struct(fields) => fields) {
                    try_push(&mut children, object?.and_then(|object| object.get(name)))?;
                }
                let column = values(&children, credit)?;
                fields.push(field(name, &column));
                columns.push(column);
            }
            FundedColumn::from_struct(Fields::from(fields), columns, validity(cells.clone(), credit)?, cells.len())
        }
    }
}

fn validity<'a>(cells: impl ExactSizeIterator<Item = Option<&'a Value>>, credit: &Credit) -> Result<Validity> {
    let mut bits = FundedBitmapBuilder::with_capacity(credit, cells.len())?;
    for cell in cells { bits.append(cell.is_some())?; }
    let (nulls, owner) = bits.finish_null_buffer();
    Ok(nulls.map(|nulls| (nulls, owner)))
}
