//! Columnar Arrow IPC wire codecs for `Answer.Groups`, `Answer.Fused` and `Query.Staged`.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, FixedSizeBinaryArray, Float64Array, ListArray,
    NullArray, RecordBatch, StringArray, TimestampMicrosecondArray, UInt32Array, UInt64Array,
    builder::{BinaryBuilder, ListBuilder, UInt32Builder},
};
use arrow_array::cast::AsArray;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use prost::Message as _;
use rtdb_typed::{
    model::{
        self, ColumnType, EXPIRES, F64, FieldType, ID, PLACE, Row, TableName, UNITS, VALID_FROM,
        VALID_TO, ValidTime, Value,
    },
    query::{FusedHit, Group, MAX_FUSE_WINDOW, MAX_STAGED_BYTES, MAX_STAGED_EDITS, ReadFootprint, Staged},
    read::AdapterOrigin,
};
use tonic::Status;

use super::{invalid, proto, rows};

const WIRE_VALUE_TAG: &str = "wire_value";
const GROUPS_KEY_COUNT_META: &str = "rtdb.groups.keys";
const GROUPS_MEASURE_COUNT_META: &str = "rtdb.groups.measures";

const TABLE_SCHEMA_COL: &str = "_table_schema";
const TABLE_NAME_COL: &str = "_table_name";
const RANKS_COL: &str = "_ranks";
const RETRACT_COL: &str = "_retract";

const FUSED_SYSTEM_COLS: [&str; 12] = [
    TABLE_SCHEMA_COL,
    TABLE_NAME_COL,
    ID,
    PLACE,
    UNITS,
    VALID_FROM,
    VALID_TO,
    EXPIRES,
    rows::SCORE,
    RANKS_COL,
    rows::ORIGIN,
    rows::ORIGIN_DATABASE,
];

const STAGED_SYSTEM_COLS: [&str; 7] = [ID, PLACE, RETRACT_COL, UNITS, VALID_FROM, VALID_TO, EXPIRES];

fn utc_timestamp_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
}

fn units_field() -> Field {
    Field::new(
        UNITS,
        DataType::List(Arc::new(Field::new("item", DataType::Binary, false))),
        false,
    )
}

fn build_units_array<'a>(rows_units: impl Iterator<Item = &'a BTreeSet<Vec<u8>>>) -> ArrayRef {
    let mut builder = ListBuilder::new(BinaryBuilder::new())
        .with_field(Arc::new(Field::new("item", DataType::Binary, false)));
    for units in rows_units {
        for unit in units {
            builder.values().append_value(unit);
        }
        builder.append(true);
    }
    Arc::new(builder.finish())
}

fn infer_common_type(values: &[&Value]) -> Option<ColumnType> {
    let first = values.iter().copied().find(|value| !value.is_null())?;
    let ty = match first {
        Value::Null => return None,
        Value::Bool(_) => ColumnType::Bool,
        Value::Int64(_) => ColumnType::Int64,
        Value::Float64(_) => ColumnType::Float64,
        Value::Decimal { scale, .. } => {
            ColumnType::decimal(u32::from(model::MAX_DECIMAL_PRECISION), u32::from(*scale))?
        }
        Value::Utf8(_) => ColumnType::Utf8,
        Value::Binary(_) => ColumnType::Binary,
        Value::Timestamp(_) => ColumnType::Timestamp,
        Value::Id(_) => ColumnType::Id,
        Value::Vector(vector) => ColumnType::Vector {
            dims: u16::try_from(vector.len()).ok()?,
        },
        Value::Point { .. } => ColumnType::Point,
        Value::Geometry(_) => ColumnType::Geometry,
        Value::List(_) => {
            let mut items = Vec::new();
            for value in values {
                match value {
                    Value::Null => {}
                    Value::List(list) => items.extend(list.iter()),
                    _ => return None,
                }
            }
            let elem_ty = infer_common_type(&items).unwrap_or(ColumnType::Binary);
            ColumnType::List(Box::new(elem_ty))
        }
        Value::Struct(_) => {
            let mut members = BTreeMap::<&str, Vec<&Value>>::new();
            for value in values {
                match value {
                    Value::Null => {}
                    Value::Struct(fields) => {
                        for (name, field) in fields {
                            members.entry(name).or_default().push(field);
                        }
                    }
                    _ => return None,
                }
            }
            let mut struct_fields = Vec::with_capacity(members.len());
            for (name, field_values) in members {
                if !model::declared_identifier(name) {
                    return None;
                }
                let ty = infer_common_type(&field_values).unwrap_or(ColumnType::Binary);
                struct_fields.push(FieldType {
                    name: name.to_owned(),
                    ty,
                    nullable: true,
                });
            }
            ColumnType::Struct(struct_fields)
        }
    };
    if values
        .iter()
        .all(|value| value.is_null() || ty.admits(value))
    {
        Some(ty)
    } else {
        None
    }
}

fn encode_dynamic_column(name: &str, values: &[&Value]) -> Result<(Field, ArrayRef), Status> {
    if values.iter().all(|v| v.is_null()) {
        return Ok((
            Field::new(name, DataType::Null, true),
            Arc::new(NullArray::new(values.len())),
        ));
    }
    if let Some(ty) = infer_common_type(values)
        && ty.valid()
        && let Ok(array) = rows::build(&ty, values)
    {
        return Ok((rows::field(name, &ty, true), array));
    }
    let field = Field::new(name, DataType::Binary, true)
        .with_metadata([(rows::TYPED_KEY.to_owned(), WIRE_VALUE_TAG.to_owned())].into());
    let mut builder = BinaryBuilder::with_capacity(values.len(), values.len() * 16);
    for value in values {
        if value.is_null() {
            builder.append_null();
        } else {
            let encoded = super::value_to_wire(value).encode_to_vec();
            builder.append_value(encoded);
        }
    }
    Ok((field, Arc::new(builder.finish())))
}

/// Arrow validity records presence for sparse images. If a column carries
/// explicit nulls, encode those as present TypedValue::Null cells.
fn encode_sparse_column(name: &str, values: &[Option<&Value>]) -> Result<(Field, ArrayRef), Status> {
    if !values.iter().any(|value| matches!(value, Some(Value::Null))) {
        let values: Vec<_> = values.iter().map(|value| value.unwrap_or(&Value::Null)).collect();
        return encode_dynamic_column(name, &values);
    }
    let field = Field::new(name, DataType::Binary, true)
        .with_metadata([(rows::TYPED_KEY.to_owned(), WIRE_VALUE_TAG.to_owned())].into());
    let mut builder = BinaryBuilder::with_capacity(values.len(), values.len() * 16);
    for value in values {
        match value {
            Some(value) => builder.append_value(super::value_to_wire(value).encode_to_vec()),
            None => builder.append_null(),
        }
    }
    Ok((field, Arc::new(builder.finish())))
}

enum DynamicColumnDecoder {
    AllNull,
    WireValue,
    Typed(ColumnType),
}

impl DynamicColumnDecoder {
    fn from_field(field: &Field) -> Result<Self, Status> {
        if field.data_type() == &DataType::Null {
            return Ok(Self::AllNull);
        }
        if field.metadata().get(rows::TYPED_KEY).map(String::as_str) == Some(WIRE_VALUE_TAG) {
            if field.data_type() != &DataType::Binary {
                return Err(invalid("wire_value Arrow column must be Binary"));
            }
            return Ok(Self::WireValue);
        }
        Ok(Self::Typed(rows::column_type(field)?))
    }

    fn decode_at(&self, array: &dyn Array, index: usize) -> Result<Value, Status> {
        if array.is_null(index) {
            return Ok(Value::Null);
        }
        match self {
            Self::AllNull => Ok(Value::Null),
            Self::WireValue => {
                let bin = array
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .ok_or_else(|| invalid("wire_value Arrow column must be Binary"))?;
                let wire = proto::TypedValue::decode(bin.value(index))
                    .map_err(|_| invalid("invalid encoded typed value in Arrow IPC column"))?;
                super::value(Some(&wire))
            }
            Self::Typed(ty) => rows::value_at(ty, array, index),
        }
    }
}

type SparseColumn = (usize, String, DynamicColumnDecoder);

fn sparse_columns(schema: &Schema, system: &[&str]) -> Result<Vec<SparseColumn>, Status> {
    let mut names = BTreeSet::new();
    let mut columns = Vec::new();
    for (idx, field) in schema.fields().iter().enumerate() {
        if !names.insert(field.name()) {
            return Err(invalid("duplicate typed row column"));
        }
        if !system.contains(&field.name().as_str()) {
            columns.push((idx, field.name().clone(), DynamicColumnDecoder::from_field(field)?));
        }
    }
    Ok(columns)
}

fn sparse_row(batch: &RecordBatch, row: usize, columns: &[SparseColumn]) -> Result<BTreeMap<String, Value>, Status> {
    let mut values = BTreeMap::new();
    for (idx, name, decoder) in columns {
        let array = batch.column(*idx);
        if array.is_valid(row) {
            values.insert(name.clone(), decoder.decode_at(array.as_ref(), row)?);
        }
    }
    Ok(values)
}

fn col_as<'a, A: Array + 'static>(
    batch: &'a RecordBatch,
    name: &str,
    msg: &'static str,
) -> Result<&'a A, Status> {
    batch
        .column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<A>())
        .ok_or_else(|| invalid(msg))
}

// =================================================================================================
// 1. Answer.Groups
// =================================================================================================

/// Encodes grouped aggregate rows as an Arrow IPC stream. Returns `Ok(None)` when `groups` is
/// empty or jagged (non-uniform key/measure arity).
pub(super) fn encode_groups(groups: &[Group], memory: Option<&Arc<MemoryBudget>>) -> Result<Option<Bytes>, Status> {
    let Some(first) = groups.first() else {
        return Ok(None);
    };
    let key_len = first.key.len();
    let measure_len = first.measures.len();
    if groups
        .iter()
        .any(|g| g.key.len() != key_len || g.measures.len() != measure_len)
    {
        return Ok(None);
    }
    let mut fields = Vec::with_capacity(key_len + measure_len);
    let mut columns = Vec::with_capacity(key_len + measure_len);

    for k in 0..key_len {
        let Some(values) = groups.iter().map(|g| g.key.get(k)).collect::<Option<Vec<&Value>>>() else {
            return Ok(None);
        };
        let (field, col) = encode_dynamic_column(&format!("k{k}"), &values)?;
        fields.push(field);
        columns.push(col);
    }
    for m in 0..measure_len {
        let Some(values) = groups.iter().map(|g| g.measures.get(m)).collect::<Option<Vec<&Value>>>() else {
            return Ok(None);
        };
        let (field, col) = encode_dynamic_column(&format!("m{m}"), &values)?;
        fields.push(field);
        columns.push(col);
    }

    let mut metadata = std::collections::HashMap::new();
    metadata.insert(GROUPS_KEY_COUNT_META.to_owned(), key_len.to_string());
    metadata.insert(GROUPS_MEASURE_COUNT_META.to_owned(), measure_len.to_string());
    let schema = Arc::new(Schema::new_with_metadata(fields, metadata));
    let batch = RecordBatch::try_new(schema, columns)
        .map_err(|_| invalid("grouped rows do not form an Arrow batch"))?;
    rows::encode_built(&batch, memory).map(Some)
}

/// Decodes an Arrow IPC stream of grouped aggregate rows.
pub(super) fn decode_groups(bytes: &[u8]) -> Result<Vec<Group>, Status> {
    let mut remaining = bytes;
    let reader = rows::open(&mut remaining, "groups arrow_ipc is not an Arrow IPC stream")?;
    let schema = reader.schema();
    let key_len: usize = schema
        .metadata()
        .get(GROUPS_KEY_COUNT_META)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| invalid("groups arrow_ipc lacks key count metadata"))?;
    let measure_len: usize = schema
        .metadata()
        .get(GROUPS_MEASURE_COUNT_META)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| invalid("groups arrow_ipc lacks measure count metadata"))?;
    if schema.fields().len() != key_len.saturating_add(measure_len) {
        return Err(invalid("groups arrow_ipc column count does not match metadata"));
    }
    let decoders: Vec<DynamicColumnDecoder> = schema
        .fields()
        .iter()
        .map(|f| DynamicColumnDecoder::from_field(f))
        .collect::<Result<_, _>>()?;

    let mut groups = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|error| rows::unread("groups arrow_ipc is not an Arrow IPC stream", &error))?;
        // A group has a key of its own, so rows without a single stored value are at most one group.
        if batch.num_rows() > 1 && batch.columns().iter().all(|column| column.data_type() == &DataType::Null) {
            return Err(invalid("groups arrow_ipc repeats a group"));
        }
        for row in 0..batch.num_rows() {
            let mut key = Vec::with_capacity(key_len);
            let mut measures = Vec::with_capacity(measure_len);
            for (c, (decoder, column)) in decoders.iter().zip(batch.columns()).enumerate() {
                let value = decoder.decode_at(column.as_ref(), row)?;
                if c < key_len { key.push(value) } else { measures.push(value) }
            }
            groups.push(Group { key, measures });
        }
    }
    rows::require_end(remaining)?;
    Ok(groups)
}

// =================================================================================================
// 2. Answer.Fused
// =================================================================================================

/// Encodes fused ranked hits into a columnar Arrow IPC stream.
pub(super) fn encode_fused_hits(
    hits: &[(FusedHit<(Row, AdapterOrigin)>, F64)], memory: Option<&Arc<MemoryBudget>>,
) -> Result<Bytes, Status> {
    if hits.is_empty() {
        return Ok(Bytes::new());
    }
    let mut data_names = BTreeSet::new();
    for (hit, _) in hits {
        for name in hit.row.0.columns.keys() {
            data_names.insert(name.as_str());
        }
    }

    let mut fields = Vec::with_capacity(FUSED_SYSTEM_COLS.len() + data_names.len());
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(fields.capacity());

    fields.push(Field::new(TABLE_SCHEMA_COL, DataType::Utf8, false));
    columns.push(Arc::new(
        hits.iter()
            .map(|(h, _)| Some(h.table.schema.as_str()))
            .collect::<StringArray>(),
    ));

    fields.push(Field::new(TABLE_NAME_COL, DataType::Utf8, false));
    columns.push(Arc::new(
        hits.iter()
            .map(|(h, _)| Some(h.table.name.as_str()))
            .collect::<StringArray>(),
    ));

    fields.push(Field::new(ID, DataType::Binary, false));
    columns.push(Arc::new(
        hits.iter()
            .map(|(h, _)| Some(h.row.0.id.as_slice()))
            .collect::<BinaryArray>(),
    ));

    fields.push(Field::new(PLACE, DataType::Binary, false));
    columns.push(Arc::new(
        hits.iter()
            .map(|(h, _)| Some(h.row.0.place.as_slice()))
            .collect::<BinaryArray>(),
    ));

    fields.push(units_field());
    columns.push(build_units_array(hits.iter().map(|(h, _)| &h.row.0.units)));

    fields.push(Field::new(VALID_FROM, utc_timestamp_type(), false));
    columns.push(rows::timestamps(
        hits.iter().map(|(h, _)| Some(h.row.0.valid.from)),
    ));

    fields.push(Field::new(VALID_TO, utc_timestamp_type(), true));
    columns.push(rows::timestamps(hits.iter().map(|(h, _)| h.row.0.valid.to)));

    fields.push(Field::new(EXPIRES, utc_timestamp_type(), true));
    columns.push(rows::timestamps(hits.iter().map(|(h, _)| h.row.0.expires)));

    fields.push(Field::new(rows::SCORE, DataType::Float64, false));
    columns.push(Arc::new(
        hits.iter().map(|(_, s)| s.0).collect::<Float64Array>(),
    ));

    let rank_item_field = Arc::new(Field::new("item", DataType::UInt32, true));
    fields.push(Field::new(
        RANKS_COL,
        DataType::List(Arc::clone(&rank_item_field)),
        false,
    ));
    let mut ranks_builder = ListBuilder::new(UInt32Builder::new()).with_field(rank_item_field);
    for (hit, _) in hits {
        for rank in &hit.ranks {
            ranks_builder.values().append_option(*rank);
        }
        ranks_builder.append(true);
    }
    columns.push(Arc::new(ranks_builder.finish()));

    fields.push(Field::new(rows::ORIGIN, DataType::UInt64, false));
    columns.push(Arc::new(
        hits.iter()
            .map(|(h, _)| match h.row.1 {
                AdapterOrigin::Committed { position, .. } => position,
                AdapterOrigin::Staged => 0,
            })
            .collect::<UInt64Array>(),
    ));

    fields.push(Field::new(
        rows::ORIGIN_DATABASE,
        DataType::FixedSizeBinary(16),
        true,
    ));
    columns.push(Arc::new(
        FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            hits.iter().map(|(h, _)| match h.row.1 {
                AdapterOrigin::Committed { database, .. } => database,
                AdapterOrigin::Staged => None,
            }),
            16,
        )
        .map_err(|_| invalid("an origin database is not sixteen bytes"))?,
    ));

    for name in data_names {
        let values: Vec<_> = hits.iter().map(|(h, _)| h.row.0.columns.get(name)).collect();
        let (field, col) = encode_sparse_column(name, &values)?;
        fields.push(field);
        columns.push(col);
    }

    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema, columns)
        .map_err(|_| invalid("fused hits do not form an Arrow batch"))?;
    rows::encode_built(&batch, memory)
}

/// Decodes fused ranked hits from an Arrow IPC stream with all fusion invariants enforced.
pub(super) fn decode_fused_hits<D>(
    bytes: &[u8],
    footprints: &[ReadFootprint<D>],
) -> Result<Vec<(FusedHit<(Row, AdapterOrigin)>, F64)>, Status> {
    let mut remaining = bytes;
    let reader = rows::open(&mut remaining, "fused arrow_ipc is not an Arrow IPC stream")?;
    let schema = reader.schema();

    let data_cols = sparse_columns(&schema, &FUSED_SYSTEM_COLS)?;

    let mut out = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|error| rows::unread("fused arrow_ipc is not an Arrow IPC stream", &error))?;
        let schemas = col_as::<StringArray>(&batch, TABLE_SCHEMA_COL, "fused hit lacks table schema")?;
        let names = col_as::<StringArray>(&batch, TABLE_NAME_COL, "fused hit lacks table name")?;
        let ids = col_as::<BinaryArray>(&batch, ID, "fused hit lacks id")?;
        let places = col_as::<BinaryArray>(&batch, PLACE, "fused hit lacks place")?;
        let units = col_as::<ListArray>(&batch, UNITS, "fused hit lacks units")?;
        let valid_from =
            col_as::<TimestampMicrosecondArray>(&batch, VALID_FROM, "fused hit lacks valid_from")?;
        let valid_to = batch
            .column_by_name(VALID_TO)
            .map(|c| {
                c.as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .ok_or_else(|| invalid("fused hit valid_to is not a microsecond timestamp"))
            })
            .transpose()?;
        let expires = batch
            .column_by_name(EXPIRES)
            .map(|c| {
                c.as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .ok_or_else(|| invalid("fused hit expires is not a microsecond timestamp"))
            })
            .transpose()?;
        let scores = col_as::<Float64Array>(&batch, rows::SCORE, "fused hit lacks score")?;
        let ranks_col = col_as::<ListArray>(&batch, RANKS_COL, "fused hit lacks ranks")?;
        let origins = col_as::<UInt64Array>(&batch, rows::ORIGIN, "fused hit lacks origin")?;
        let origin_dbs = col_as::<FixedSizeBinaryArray>(
            &batch,
            rows::ORIGIN_DATABASE,
            "fused hit lacks origin_database",
        )?;

        for row in 0..batch.num_rows() {
            if schemas.is_null(row)
                || names.is_null(row)
                || ids.is_null(row)
                || places.is_null(row)
                || scores.is_null(row)
                || ranks_col.is_null(row)
                || origins.is_null(row)
            {
                return Err(invalid("a fused hit lacks a required system column"));
            }
            let table = TableName::new(schemas.value(row), names.value(row))
                .ok_or_else(|| invalid("a typed table is app.<name> or sys.<name>"))?;
            let score = scores.value(row);

            let rank_slice = ranks_col.value(row);
            let rank_u32 = rank_slice
                .as_any()
                .downcast_ref::<UInt32Array>()
                .ok_or_else(|| invalid("fused hit ranks are not uint32"))?;
            let ranks: Vec<Option<u32>> = (0..rank_u32.len())
                .map(|i| (!rank_u32.is_null(i)).then(|| rank_u32.value(i)))
                .collect();

            if ranks.len() != footprints.len()
                || ranks.iter().all(Option::is_none)
                || ranks.iter().zip(footprints).any(|(rank, component)| {
                    rank.is_some_and(|rank| {
                        !(1..=MAX_FUSE_WINDOW).contains(&rank) || component.table != table
                    })
                })
                || !score.is_finite()
                || score < 0.0
            {
                return Err(invalid(
                    "a fused hit needs a finite score and one slot per component rank",
                ));
            }

            let origin_pos = origins.value(row);
            let origin_database: Option<[u8; 16]> = if origin_dbs.is_null(row) {
                None
            } else {
                Some(
                    origin_dbs
                        .value(row)
                        .try_into()
                        .map_err(|_| invalid("a read origin database must hold sixteen bytes"))?,
                )
            };
            if origin_pos == 0 && origin_database.is_some() {
                return Err(invalid("a staged read row cannot name an origin database"));
            }
            let origin = match origin_pos {
                0 => AdapterOrigin::Staged,
                position => AdapterOrigin::Committed {
                    database: origin_database,
                    position,
                },
            };

            let vf = if valid_from.is_null(row) {
                i64::MIN
            } else {
                valid_from.value(row)
            };
            let vt = valid_to.and_then(|c| (!c.is_null(row)).then(|| c.value(row)));
            let valid = ValidTime::new(vf, vt)
                .ok_or_else(|| invalid("an empty typed valid-time range"))?;
            let exp = expires.and_then(|c| (!c.is_null(row)).then(|| c.value(row)));

            let columns = sparse_row(&batch, row, &data_cols)?;

            let decoded_row = Row {
                id: ids.value(row).to_vec(),
                place: places.value(row).to_vec(),
                units: rtdb_typed::submit::columnar::row_units(units, row).map_err(invalid)?,
                valid,
                expires: exp,
                columns,
            };
            out.push((
                FusedHit {
                    table,
                    row: (decoded_row, origin),
                    ranks,
                },
                F64(score),
            ));
        }
    }
    rows::require_end(remaining)?;
    Ok(out)
}

// =================================================================================================
// 3. Query.Staged
// =================================================================================================

/// Encodes a non-empty [`Staged`] overlay into a single columnar Arrow IPC stream.
pub(super) fn encode_staged(staged: &Staged) -> Result<Bytes, Status> {
    if staged.is_empty() {
        return Ok(Bytes::new());
    }
    let entries: Vec<((&[u8], &[u8]), Option<&Row>)> = staged.changes().collect();
    let mut data_names = BTreeSet::new();
    for (_, row) in &entries {
        if let Some(row) = row {
            for name in row.columns.keys() {
                data_names.insert(name.as_str());
            }
        }
    }

    let mut fields = Vec::with_capacity(STAGED_SYSTEM_COLS.len() + data_names.len());
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(fields.capacity());

    fields.push(Field::new(ID, DataType::Binary, false));
    columns.push(Arc::new(
        entries
            .iter()
            .map(|((_, id), _)| Some(*id))
            .collect::<BinaryArray>(),
    ));

    fields.push(Field::new(PLACE, DataType::Binary, false));
    columns.push(Arc::new(
        entries
            .iter()
            .map(|((place, _), _)| Some(*place))
            .collect::<BinaryArray>(),
    ));

    fields.push(Field::new(RETRACT_COL, DataType::Boolean, false));
    columns.push(Arc::new(
        entries
            .iter()
            .map(|(_, row)| Some(row.is_none()))
            .collect::<BooleanArray>(),
    ));

    let empty_units = BTreeSet::new();
    fields.push(units_field());
    columns.push(build_units_array(entries.iter().map(|(_, row)| {
        row.map_or(&empty_units, |r| &r.units)
    })));

    fields.push(Field::new(VALID_FROM, utc_timestamp_type(), true));
    columns.push(rows::timestamps(
        entries.iter().map(|(_, row)| row.map(|r| r.valid.from)),
    ));

    fields.push(Field::new(VALID_TO, utc_timestamp_type(), true));
    columns.push(rows::timestamps(
        entries.iter().map(|(_, row)| row.and_then(|r| r.valid.to)),
    ));

    fields.push(Field::new(EXPIRES, utc_timestamp_type(), true));
    columns.push(rows::timestamps(
        entries.iter().map(|(_, row)| row.and_then(|r| r.expires)),
    ));

    for name in data_names {
        let values: Vec<_> = entries.iter().map(|(_, row)| row.and_then(|r| r.columns.get(name))).collect();
        let (field, col) = encode_sparse_column(name, &values)?;
        fields.push(field);
        columns.push(col);
    }

    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema, columns)
        .map_err(|_| invalid("staged edits do not form an Arrow batch"))?;
    rows::encode_built(&batch, None)
}

const STAGED_LIMIT: &str = "staged overlays exceed the read's edit or byte limit";

/// What the values of a column cost an overlay at the least: a byte and the column's name for each, and the bytes of texts.
/// The charge of [`Staged::new`] is no smaller, but it counts no null of a list, for which the limit leaves room.
fn overlay_weight(name: &str, column: &dyn Array) -> usize {
    let each = name.len().saturating_add(1);
    let present = column.len().saturating_sub(column.null_count());
    let inner = match column.data_type() {
        DataType::Utf8 => bytes_between(column.as_string::<i32>().value_offsets()),
        DataType::Binary => bytes_between(column.as_binary::<i32>().value_offsets()),
        DataType::List(_) => list_weight(column.as_list::<i32>().values().as_ref()),
        DataType::FixedSizeList(..) => present.saturating_mul(usize::try_from(column.as_fixed_size_list().value_length()).unwrap_or(0)),
        DataType::Struct(fields) => fields.iter().zip(column.as_struct().columns())
            .fold(0, |sum, (field, child)| sum.saturating_add(overlay_weight(field.name(), child.as_ref()))),
        _ => 0,
    };
    present.saturating_mul(each).saturating_add(inner)
}

/// The items of a list have no name, and a null among them is a value too.
fn list_weight(items: &dyn Array) -> usize { overlay_weight("", items).saturating_add(items.null_count()) }

fn bytes_between(offsets: &[i32]) -> usize {
    offsets.first().zip(offsets.last()).map_or(0, |(first, last)| usize::try_from(last.saturating_sub(*first)).unwrap_or(0))
}

fn batch_weight(batch: &RecordBatch, held: usize) -> usize {
    batch.schema_ref().fields().iter().zip(batch.columns())
        .fold(held, |held, (field, column)| held.saturating_add(overlay_weight(field.name(), column.as_ref())))
}

/// `held` and the weight of the overlay in `bytes`, up to where [`decode_staged`] refuses it.
pub(super) fn staged_weight(bytes: &[u8], held: usize) -> usize {
    if bytes.is_empty() || bytes.len() > MAX_STAGED_BYTES || held > 2 * MAX_STAGED_BYTES { return held; }
    let mut remaining = bytes;
    let Ok(reader) = rows::open(&mut remaining, "staged arrow_ipc is not an Arrow IPC stream") else { return held; };
    let mut held = held;
    for batch in reader {
        let Ok(batch) = batch else { break; };
        held = batch_weight(&batch, held);
        if held > 2 * MAX_STAGED_BYTES { break; }
    }
    held
}

/// Decodes a columnar Arrow IPC stream into `(Staged, edit_count)`. `held` is the weight of the overlays of the read so far, for
/// which one limit stands.
pub(super) fn decode_staged(bytes: &[u8], held: &mut usize) -> Result<(Staged, usize), Status> {
    if bytes.len() > MAX_STAGED_BYTES { return Err(invalid(STAGED_LIMIT)); }
    let mut remaining = bytes;
    let reader = rows::open(&mut remaining, "staged arrow_ipc is not an Arrow IPC stream")?;
    let schema = reader.schema();

    let data_cols = sparse_columns(&schema, &STAGED_SYSTEM_COLS)?;

    let mut additions = Vec::new();
    let mut retractions = Vec::new();
    let mut edit_count = 0usize;

    for batch in reader {
        let batch = batch.map_err(|error| rows::unread("staged arrow_ipc is not an Arrow IPC stream", &error))?;
        // Asked before a value is built: one bit of a list of booleans is a whole value in memory.
        *held = batch_weight(&batch, *held);
        if batch.num_rows() > MAX_STAGED_EDITS.saturating_sub(edit_count) || *held > 2 * MAX_STAGED_BYTES {
            return Err(invalid(STAGED_LIMIT));
        }
        let ids = col_as::<BinaryArray>(&batch, ID, "staged edit lacks id")?;
        let places = col_as::<BinaryArray>(&batch, PLACE, "staged edit lacks place")?;
        let retracts = col_as::<BooleanArray>(&batch, RETRACT_COL, "staged edit lacks _retract")?;
        let units = col_as::<ListArray>(&batch, UNITS, "staged edit lacks units")?;
        let valid_from = batch
            .column_by_name(VALID_FROM)
            .map(|c| {
                c.as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .ok_or_else(|| invalid("staged valid_from is not a microsecond timestamp"))
            })
            .transpose()?;
        let valid_to = batch
            .column_by_name(VALID_TO)
            .map(|c| {
                c.as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .ok_or_else(|| invalid("staged valid_to is not a microsecond timestamp"))
            })
            .transpose()?;
        let expires = batch
            .column_by_name(EXPIRES)
            .map(|c| {
                c.as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .ok_or_else(|| invalid("staged expires is not a microsecond timestamp"))
            })
            .transpose()?;

        for row in 0..batch.num_rows() {
            if ids.is_null(row) || places.is_null(row) || retracts.is_null(row) {
                return Err(invalid("a staged edit lacks its id, place, or retract flag"));
            }
            edit_count = edit_count.saturating_add(1);
            if retracts.value(row) {
                retractions.push((places.value(row).to_vec(), ids.value(row).to_vec()));
                continue;
            }
            let vf = valid_from
                .and_then(|c| (!c.is_null(row)).then(|| c.value(row)))
                .unwrap_or(i64::MIN);
            let vt = valid_to.and_then(|c| (!c.is_null(row)).then(|| c.value(row)));
            let valid = ValidTime::new(vf, vt)
                .ok_or_else(|| invalid("an empty typed valid-time range"))?;
            let exp = expires.and_then(|c| (!c.is_null(row)).then(|| c.value(row)));

            let columns = sparse_row(&batch, row, &data_cols)?;
            additions.push(Row {
                id: ids.value(row).to_vec(),
                place: places.value(row).to_vec(),
                units: rtdb_typed::submit::columnar::row_units(units, row).map_err(invalid)?,
                valid,
                expires: exp,
                columns,
            });
        }
    }

    rows::require_end(remaining)?;
    let staged = Staged::new(additions, retractions).map_err(crate::status::invalid_request_status)?;
    Ok((staged, edit_count))
}
