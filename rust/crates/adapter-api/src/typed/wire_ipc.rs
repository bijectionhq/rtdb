//! Columnar Arrow IPC wire codecs for `Answer.Groups`, `Answer.Fused` and `Query.Staged`.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, FixedSizeBinaryArray, Float64Array, ListArray,
    NullArray, RecordBatch, StringArray, TimestampMicrosecondArray, UInt32Array, UInt64Array,
    builder::{BinaryBuilder, ListBuilder, UInt32Builder},
};
use arrow_array::cast::AsArray;
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use prost::Message as _;
use rtdb_typed_model::{
    model::{
        self, ColumnType, EXPIRES, F64, FieldType, ID, PLACE, Row, TableName, UNITS, VALID_FROM, VALID_TO, ValidTime,
        Value,
    },
    query::{FusedHit, Group, MAX_FUSE_WINDOW, MAX_STAGED_BYTES, MAX_STAGED_EDITS, ReadFootprint, Staged},
    read::AdapterOrigin,
};
use rtdb_wire::status::Status;

use super::{invalid, proto, rows};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod wire_ipc_step;
use wire_ipc_step::{
    ColumnForm, bounded_product, bounded_sum, column_form, committed_at, fixed_items, hit_admitted, lacks_any, offset_bytes,
    origin_agrees, origin_word, overlay_too_large, rank_admitted, repeats_group, rest_of, valid_start, value_charge,
};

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
    let ty = type_after(first, values)?;
    values
        .iter()
        .all(|value| value.is_null() || ty.admits(value))
        .then_some(ty)
}

/// The type that `first` gives to `values`. A value that has members takes theirs from all the others too.
fn type_after(first: &Value, values: &[&Value]) -> Option<ColumnType> {
    match first {
        Value::Decimal { scale, .. } => {
            ColumnType::decimal(u32::from(model::MAX_DECIMAL_PRECISION), u32::from(*scale))
        }
        Value::Vector(vector) => vector_type(vector.len()),
        Value::Point { .. } => Some(ColumnType::Point),
        Value::Geometry(_) => Some(ColumnType::Geometry),
        Value::List(_) => list_type(values),
        Value::Struct(_) => struct_type(values),
        _ => plain_type(first),
    }
}

/// No column holds a vector whose length passes `u16`.
fn vector_type(len: usize) -> Option<ColumnType> {
    let dims = u16::try_from(len).ok()?;
    Some(ColumnType::Vector { dims })
}

/// The type of a scalar that needs nothing but its variant.
fn plain_type(value: &Value) -> Option<ColumnType> {
    match value {
        Value::Bool(_) => Some(ColumnType::Bool),
        Value::Int64(_) => Some(ColumnType::Int64),
        Value::Float64(_) => Some(ColumnType::Float64),
        Value::Utf8(_) => Some(ColumnType::Utf8),
        Value::Binary(_) => Some(ColumnType::Binary),
        Value::Timestamp(_) => Some(ColumnType::Timestamp),
        Value::Id(_) => Some(ColumnType::Id),
        Value::Null | Value::Decimal { .. } | Value::Vector(_) | Value::Point { .. } | Value::Geometry(_)
        | Value::List(_) | Value::Struct(_) => None,
    }
}

fn list_type(values: &[&Value]) -> Option<ColumnType> {
    let mut items = Vec::new();
    for value in values {
        match value {
            Value::Null => {}
            Value::List(list) => items.extend(list.iter()),
            _ => return None,
        }
    }
    Some(ColumnType::List(Box::new(member_type(&items))))
}

fn struct_type(values: &[&Value]) -> Option<ColumnType> {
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
    if !members.keys().all(|name| model::declared_identifier(name)) {
        return None;
    }
    let fields = members
        .into_iter()
        .map(|(name, values)| FieldType { name: name.to_owned(), ty: member_type(&values), nullable: true })
        .collect();
    Some(ColumnType::Struct(fields))
}

/// Members without one type in common have the type of bytes.
fn member_type(values: &[&Value]) -> ColumnType {
    infer_common_type(values).unwrap_or(ColumnType::Binary)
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
    Ok(encode_wire_column(name, values.iter().map(|value| (!value.is_null()).then_some(*value))))
}

/// A column of encoded messages. It is null where there is no value.
fn encode_wire_column<'a>(name: &str, values: impl ExactSizeIterator<Item = Option<&'a Value>>) -> (Field, ArrayRef) {
    let field = Field::new(name, DataType::Binary, true)
        .with_metadata([(rows::TYPED_KEY.to_owned(), WIRE_VALUE_TAG.to_owned())].into());
    let mut builder = BinaryBuilder::with_capacity(values.len(), values.len() * 16);
    for value in values {
        match value {
            Some(value) => builder.append_value(super::value_to_wire(value).encode_to_vec()),
            None => builder.append_null(),
        }
    }
    (field, Arc::new(builder.finish()))
}

/// Arrow validity records presence for sparse images. If a column carries
/// explicit nulls, encode those as present TypedValue::Null cells.
fn encode_sparse_column(name: &str, values: &[Option<&Value>]) -> Result<(Field, ArrayRef), Status> {
    if !values.iter().any(|value| matches!(value, Some(Value::Null))) {
        let values: Vec<_> = values.iter().map(|value| value.unwrap_or(&Value::Null)).collect();
        return encode_dynamic_column(name, &values);
    }
    Ok(encode_wire_column(name, values.iter().copied()))
}

/// The columns of one batch, in their order.
#[derive(Default)]
struct Columns {
    fields: Vec<Field>,
    arrays: Vec<ArrayRef>,
}

impl Columns {
    fn push(&mut self, (field, array): (Field, ArrayRef)) {
        self.fields.push(field);
        self.arrays.push(array);
    }

    fn required(&mut self, name: &str, ty: DataType, array: ArrayRef) {
        self.push((Field::new(name, ty, false), array));
    }

    fn optional(&mut self, name: &str, ty: DataType, array: ArrayRef) {
        self.push((Field::new(name, ty, true), array));
    }

    /// The columns of the rows themselves. A row without a column is null there.
    fn sparse(&mut self, images: &[Option<&Row>]) -> Result<(), Status> {
        let names: BTreeSet<&str> = images.iter().flatten().flat_map(|row| row.columns.keys()).map(String::as_str).collect();
        for name in names {
            let values: Vec<_> = images.iter().map(|row| row.and_then(|row| row.columns.get(name))).collect();
            self.push(encode_sparse_column(name, &values)?);
        }
        Ok(())
    }

    fn batch(self, metadata: HashMap<String, String>, unformed: &'static str) -> Result<RecordBatch, Status> {
        let schema = Arc::new(Schema::new_with_metadata(self.fields, metadata));
        RecordBatch::try_new(schema, self.arrays).map_err(|_| invalid(unformed))
    }
}

enum DynamicColumnDecoder {
    AllNull,
    WireValue,
    Typed(ColumnType),
}

impl DynamicColumnDecoder {
    fn from_field(field: &Field) -> Result<Self, Status> {
        let tag = field.metadata().get(rows::TYPED_KEY).map(String::as_str);
        let ty = field.data_type();
        match column_form(ty == &DataType::Null, tag == Some(WIRE_VALUE_TAG), ty == &DataType::Binary) {
            ColumnForm::AllNull => Ok(Self::AllNull),
            ColumnForm::WireValue => Ok(Self::WireValue),
            ColumnForm::Malformed => Err(invalid("wire_value Arrow column must be Binary")),
            ColumnForm::Typed => Ok(Self::Typed(rows::column_type(field)?)),
        }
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

fn micros_of<'a>(
    batch: &'a RecordBatch, name: &str, msg: &'static str,
) -> Result<Option<&'a TimestampMicrosecondArray>, Status> {
    batch
        .column_by_name(name)
        .map(|c| c.as_any().downcast_ref::<TimestampMicrosecondArray>().ok_or_else(|| invalid(msg)))
        .transpose()
}

fn micros_at(column: Option<&TimestampMicrosecondArray>, row: usize) -> Option<i64> {
    column.and_then(|c| (!c.is_null(row)).then(|| c.value(row)))
}

/// The columns that hold a row image, beside those of its table.
struct ImageColumns<'a> {
    ids: &'a BinaryArray,
    places: &'a BinaryArray,
    units: &'a ListArray,
    from: Option<&'a TimestampMicrosecondArray>,
    to: Option<&'a TimestampMicrosecondArray>,
    expires: Option<&'a TimestampMicrosecondArray>,
}

impl ImageColumns<'_> {
    fn row(&self, batch: &RecordBatch, row: usize, data: &[SparseColumn]) -> Result<Row, Status> {
        let valid = ValidTime::new(valid_start(micros_at(self.from, row)), micros_at(self.to, row))
            .ok_or_else(|| invalid("an empty typed valid-time range"))?;
        let columns = sparse_row(batch, row, data)?;
        Ok(Row {
            id: self.ids.value(row).to_vec(),
            place: self.places.value(row).to_vec(),
            units: rtdb_typed_model::submit::columnar::row_units(self.units, row).map_err(invalid)?,
            valid,
            expires: micros_at(self.expires, row),
            columns,
        })
    }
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
    let (keys, measures) = (first.key.len(), first.measures.len());
    if groups
        .iter()
        .any(|g| g.key.len() != keys || g.measures.len() != measures)
    {
        return Ok(None);
    }
    let mut columns = Columns::default();
    group_columns(&mut columns, 'k', keys, groups, |group| &group.key)?;
    group_columns(&mut columns, 'm', measures, groups, |group| &group.measures)?;
    let counts = [(GROUPS_KEY_COUNT_META, keys), (GROUPS_MEASURE_COUNT_META, measures)];
    let metadata = counts.map(|(name, count)| (name.to_owned(), count.to_string())).into();
    let batch = columns.batch(metadata, "grouped rows do not form an Arrow batch")?;
    rows::encode_built(&batch, memory).map(Some)
}

/// One column for each of the `width` values that every group has in `part`.
fn group_columns(
    columns: &mut Columns, prefix: char, width: usize, groups: &[Group], part: impl Fn(&Group) -> &[Value],
) -> Result<(), Status> {
    for at in 0..width {
        let values: Vec<&Value> = groups.iter().filter_map(|group| part(group).get(at)).collect();
        columns.push(encode_dynamic_column(&format!("{prefix}{at}"), &values)?);
    }
    Ok(())
}

/// Decodes an Arrow IPC stream of grouped aggregate rows.
pub(super) fn decode_groups(bytes: &[u8]) -> Result<Vec<Group>, Status> {
    let mut remaining = bytes;
    let reader = rows::open(&mut remaining, "groups arrow_ipc is not an Arrow IPC stream")?;
    let schema = reader.schema();
    let keys = declared_count(&schema, GROUPS_KEY_COUNT_META, "groups arrow_ipc lacks key count metadata")?;
    let measures = declared_count(&schema, GROUPS_MEASURE_COUNT_META, "groups arrow_ipc lacks measure count metadata")?;
    if schema.fields().len() != bounded_sum(keys, measures) {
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
        let valueless = batch.columns().iter().all(|column| column.data_type() == &DataType::Null);
        if repeats_group(batch.num_rows(), valueless) {
            return Err(invalid("groups arrow_ipc repeats a group"));
        }
        for row in 0..batch.num_rows() {
            groups.push(decode_group(&batch, row, &decoders, keys)?);
        }
    }
    rows::require_end(remaining)?;
    Ok(groups)
}

fn declared_count(schema: &Schema, name: &str, absent: &'static str) -> Result<usize, Status> {
    schema.metadata().get(name).and_then(|count| count.parse().ok()).ok_or_else(|| invalid(absent))
}

/// One group: its first `keys` values are its key, and the rest its measures.
fn decode_group(batch: &RecordBatch, row: usize, decoders: &[DynamicColumnDecoder], keys: usize) -> Result<Group, Status> {
    let mut key = decoders
        .iter()
        .zip(batch.columns())
        .map(|(decoder, column)| decoder.decode_at(column.as_ref(), row))
        .collect::<Result<Vec<_>, _>>()?;
    let measures = key.split_off(keys);
    Ok(Group { key, measures })
}

// =================================================================================================
// 2. Answer.Fused
// =================================================================================================

/// A fused hit with its score.
type ScoredHit = (FusedHit<(Row, AdapterOrigin)>, F64);

/// Encodes fused ranked hits into a columnar Arrow IPC stream.
pub(super) fn encode_fused_hits(
    hits: &[ScoredHit], memory: Option<&Arc<MemoryBudget>>,
) -> Result<Bytes, Status> {
    if hits.is_empty() {
        return Ok(Bytes::new());
    }
    let mut columns = Columns::default();
    push_hit_images(&mut columns, hits);
    push_ranks(&mut columns, hits);
    push_origins(&mut columns, hits)?;
    let row_images: Vec<_> = images(hits).map(Some).collect();
    columns.sparse(&row_images)?;
    let batch = columns.batch(HashMap::new(), "fused hits do not form an Arrow batch")?;
    rows::encode_built(&batch, memory)
}

fn images(hits: &[ScoredHit]) -> impl Iterator<Item = &Row> { hits.iter().map(|(h, _)| &h.row.0) }

fn push_hit_images(columns: &mut Columns, hits: &[ScoredHit]) {
    let schemas: StringArray = hits.iter().map(|(h, _)| Some(h.table.schema.as_str())).collect();
    columns.required(TABLE_SCHEMA_COL, DataType::Utf8, Arc::new(schemas));
    let names: StringArray = hits.iter().map(|(h, _)| Some(h.table.name.as_str())).collect();
    columns.required(TABLE_NAME_COL, DataType::Utf8, Arc::new(names));
    let ids: BinaryArray = images(hits).map(|row| Some(row.id.as_slice())).collect();
    columns.required(ID, DataType::Binary, Arc::new(ids));
    let places: BinaryArray = images(hits).map(|row| Some(row.place.as_slice())).collect();
    columns.required(PLACE, DataType::Binary, Arc::new(places));
    columns.push((units_field(), build_units_array(images(hits).map(|row| &row.units))));
    columns.required(VALID_FROM, utc_timestamp_type(), rows::timestamps(images(hits).map(|row| Some(row.valid.from))));
    columns.optional(VALID_TO, utc_timestamp_type(), rows::timestamps(images(hits).map(|row| row.valid.to)));
    columns.optional(EXPIRES, utc_timestamp_type(), rows::timestamps(images(hits).map(|row| row.expires)));
}

fn push_ranks(columns: &mut Columns, hits: &[ScoredHit]) {
    let scores: Float64Array = hits.iter().map(|(_, score)| score.0).collect();
    columns.required(rows::SCORE, DataType::Float64, Arc::new(scores));
    let item = Arc::new(Field::new("item", DataType::UInt32, true));
    let mut ranks = ListBuilder::new(UInt32Builder::new()).with_field(Arc::clone(&item));
    for (hit, _) in hits {
        for rank in &hit.ranks {
            ranks.values().append_option(*rank);
        }
        ranks.append(true);
    }
    columns.required(RANKS_COL, DataType::List(item), Arc::new(ranks.finish()));
}

fn committed_position(origin: AdapterOrigin) -> Option<u64> {
    match origin {
        AdapterOrigin::Committed { position, .. } => Some(position),
        AdapterOrigin::Staged => None,
    }
}

fn origin_database(origin: AdapterOrigin) -> Option<[u8; 16]> {
    match origin {
        AdapterOrigin::Committed { database, .. } => database,
        AdapterOrigin::Staged => None,
    }
}

fn push_origins(columns: &mut Columns, hits: &[ScoredHit]) -> Result<(), Status> {
    let positions: UInt64Array = hits.iter().map(|(h, _)| origin_word(committed_position(h.row.1))).collect();
    columns.required(rows::ORIGIN, DataType::UInt64, Arc::new(positions));
    let databases = hits.iter().map(|(h, _)| origin_database(h.row.1));
    let databases = FixedSizeBinaryArray::try_from_sparse_iter_with_size(databases, 16)
        .map_err(|_| invalid("an origin database is not sixteen bytes"))?;
    columns.optional(rows::ORIGIN_DATABASE, DataType::FixedSizeBinary(16), Arc::new(databases));
    Ok(())
}

/// Decodes fused ranked hits from an Arrow IPC stream with all fusion invariants enforced.
pub(super) fn decode_fused_hits<D>(
    bytes: &[u8],
    footprints: &[ReadFootprint<D>],
) -> Result<Vec<ScoredHit>, Status> {
    let mut remaining = bytes;
    let reader = rows::open(&mut remaining, "fused arrow_ipc is not an Arrow IPC stream")?;
    let schema = reader.schema();

    let data_cols = sparse_columns(&schema, &FUSED_SYSTEM_COLS)?;

    let mut out = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|error| rows::unread("fused arrow_ipc is not an Arrow IPC stream", &error))?;
        let columns = FusedColumns::of(&batch)?;
        for row in 0..batch.num_rows() {
            out.push(columns.hit(&batch, row, footprints, &data_cols)?);
        }
    }
    rows::require_end(remaining)?;
    Ok(out)
}

/// The system columns of a batch of fused hits.
struct FusedColumns<'a> {
    schemas: &'a StringArray,
    names: &'a StringArray,
    image: ImageColumns<'a>,
    scores: &'a Float64Array,
    ranks: &'a ListArray,
    origins: &'a UInt64Array,
    origin_dbs: &'a FixedSizeBinaryArray,
}

impl<'a> FusedColumns<'a> {
    fn of(batch: &'a RecordBatch) -> Result<Self, Status> {
        Ok(Self {
            schemas: col_as(batch, TABLE_SCHEMA_COL, "fused hit lacks table schema")?,
            names: col_as(batch, TABLE_NAME_COL, "fused hit lacks table name")?,
            image: ImageColumns {
                ids: col_as(batch, ID, "fused hit lacks id")?,
                places: col_as(batch, PLACE, "fused hit lacks place")?,
                units: col_as(batch, UNITS, "fused hit lacks units")?,
                from: Some(col_as(batch, VALID_FROM, "fused hit lacks valid_from")?),
                to: micros_of(batch, VALID_TO, "fused hit valid_to is not a microsecond timestamp")?,
                expires: micros_of(batch, EXPIRES, "fused hit expires is not a microsecond timestamp")?,
            },
            scores: col_as(batch, rows::SCORE, "fused hit lacks score")?,
            ranks: col_as(batch, RANKS_COL, "fused hit lacks ranks")?,
            origins: col_as(batch, rows::ORIGIN, "fused hit lacks origin")?,
            origin_dbs: col_as(batch, rows::ORIGIN_DATABASE, "fused hit lacks origin_database")?,
        })
    }

    fn lacks_required(&self, row: usize) -> bool {
        lacks_any(&[
            self.schemas.is_null(row),
            self.names.is_null(row),
            self.image.ids.is_null(row),
            self.image.places.is_null(row),
            self.scores.is_null(row),
            self.ranks.is_null(row),
            self.origins.is_null(row),
        ])
    }

    fn ranks_at(&self, row: usize) -> Result<Vec<Option<u32>>, Status> {
        let slots = self.ranks.value(row);
        let slots = slots
            .as_any()
            .downcast_ref::<UInt32Array>()
            .ok_or_else(|| invalid("fused hit ranks are not uint32"))?;
        Ok(slots.iter().collect())
    }

    fn origin_at(&self, row: usize) -> Result<AdapterOrigin, Status> {
        let position = self.origins.value(row);
        let database: Option<[u8; 16]> = (!self.origin_dbs.is_null(row))
            .then(|| self.origin_dbs.value(row).try_into())
            .transpose()
            .map_err(|_| invalid("a read origin database must hold sixteen bytes"))?;
        if !origin_agrees(position, database.is_some()) {
            return Err(invalid("a staged read row cannot name an origin database"));
        }
        Ok(match committed_at(position) {
            None => AdapterOrigin::Staged,
            Some(position) => AdapterOrigin::Committed { database, position },
        })
    }

    fn hit<D>(
        &self, batch: &RecordBatch, row: usize, footprints: &[ReadFootprint<D>], data: &[SparseColumn],
    ) -> Result<ScoredHit, Status> {
        if self.lacks_required(row) {
            return Err(invalid("a fused hit lacks a required system column"));
        }
        let table = TableName::new(self.schemas.value(row), self.names.value(row))
            .ok_or_else(|| invalid("a typed table is app.<name> or sys.<name>"))?;
        let score = self.scores.value(row);
        let ranks = self.ranks_at(row)?;
        let found = ranks.iter().any(Option::is_some);
        let admitted = ranks
            .iter()
            .zip(footprints)
            .all(|(rank, component)| rank_admitted(*rank, component.table == table, MAX_FUSE_WINDOW));
        if !hit_admitted(ranks.len(), footprints.len(), found, admitted, score.is_finite(), score < 0.0) {
            return Err(invalid("a fused hit needs a finite score and one slot per component rank"));
        }
        let origin = self.origin_at(row)?;
        let image = self.image.row(batch, row, data)?;
        Ok((FusedHit { table, row: (image, origin), ranks }, F64(score)))
    }
}

// =================================================================================================
// 3. Query.Staged
// =================================================================================================

/// The place and the id of an edited row, and its image unless the edit retracts it.
type StagedEdit<'a> = ((&'a [u8], &'a [u8]), Option<&'a Row>);

/// Encodes a non-empty [`Staged`] overlay into a single columnar Arrow IPC stream.
pub(super) fn encode_staged(staged: &Staged) -> Result<Bytes, Status> {
    if staged.is_empty() {
        return Ok(Bytes::new());
    }
    let entries: Vec<StagedEdit<'_>> = staged.changes().collect();
    let images: Vec<_> = entries.iter().map(|(_, row)| *row).collect();
    let mut columns = Columns::default();
    push_edits(&mut columns, &entries);
    push_edit_spans(&mut columns, &images);
    columns.sparse(&images)?;
    let batch = columns.batch(HashMap::new(), "staged edits do not form an Arrow batch")?;
    rows::encode_built(&batch, None)
}

fn push_edits(columns: &mut Columns, entries: &[StagedEdit<'_>]) {
    let ids: BinaryArray = entries.iter().map(|((_, id), _)| Some(*id)).collect();
    columns.required(ID, DataType::Binary, Arc::new(ids));
    let places: BinaryArray = entries.iter().map(|((place, _), _)| Some(*place)).collect();
    columns.required(PLACE, DataType::Binary, Arc::new(places));
    let retracts: BooleanArray = entries.iter().map(|(_, row)| Some(row.is_none())).collect();
    columns.required(RETRACT_COL, DataType::Boolean, Arc::new(retracts));
}

fn push_edit_spans(columns: &mut Columns, images: &[Option<&Row>]) {
    let none = BTreeSet::new();
    let units = build_units_array(images.iter().map(|row| row.map_or(&none, |row| &row.units)));
    columns.push((units_field(), units));
    let from = rows::timestamps(images.iter().map(|row| row.map(|row| row.valid.from)));
    columns.optional(VALID_FROM, utc_timestamp_type(), from);
    let to = rows::timestamps(images.iter().map(|row| row.and_then(|row| row.valid.to)));
    columns.optional(VALID_TO, utc_timestamp_type(), to);
    let expires = rows::timestamps(images.iter().map(|row| row.and_then(|row| row.expires)));
    columns.optional(EXPIRES, utc_timestamp_type(), expires);
}

const STAGED_LIMIT: &str = "staged overlays exceed the read's edit or byte limit";

/// What the values of a column cost an overlay at the least: a byte and the column's name for each, and the bytes of texts.
/// The charge of [`Staged::new`] is no smaller, but it counts no null of a list, for which the limit leaves room.
fn overlay_weight(name: &str, column: &dyn Array) -> usize {
    let present = rest_of(column.len(), column.null_count());
    let inner = match column.data_type() {
        DataType::Utf8 => bytes_between(column.as_string::<i32>().value_offsets()),
        DataType::Binary => bytes_between(column.as_binary::<i32>().value_offsets()),
        DataType::List(_) => list_weight(column.as_list::<i32>().values().as_ref()),
        DataType::FixedSizeList(..) => bounded_product(present, fixed_items(column.as_fixed_size_list().value_length())),
        DataType::Struct(fields) => weight_of_all(0, fields, column.as_struct().columns()),
        _ => 0,
    };
    value_charge(present, name.len(), inner)
}

/// What the columns cost together with what is `held` already.
fn weight_of_all(held: usize, fields: &Fields, columns: &[ArrayRef]) -> usize {
    fields.iter().zip(columns)
        .fold(held, |held, (field, column)| bounded_sum(held, overlay_weight(field.name(), column.as_ref())))
}

/// The items of a list have no name, and a null among them is a value too.
fn list_weight(items: &dyn Array) -> usize { bounded_sum(overlay_weight("", items), items.null_count()) }

fn bytes_between(offsets: &[i32]) -> usize {
    offsets.first().zip(offsets.last()).map_or(0, |(first, last)| offset_bytes(*first, *last))
}

/// Decodes a columnar Arrow IPC stream into `(Staged, edit_count)`.
pub(super) fn decode_staged(bytes: &[u8]) -> Result<(Staged, usize), Status> {
    if bytes.len() > MAX_STAGED_BYTES { return Err(invalid(STAGED_LIMIT)); }
    let mut remaining = bytes;
    let reader = rows::open(&mut remaining, "staged arrow_ipc is not an Arrow IPC stream")?;
    let schema = reader.schema();

    let data_cols = sparse_columns(&schema, &STAGED_SYSTEM_COLS)?;

    let mut edits = StagedEdits::default();
    let mut held = 0usize;

    for batch in reader {
        let batch = batch.map_err(|error| rows::unread("staged arrow_ipc is not an Arrow IPC stream", &error))?;
        // Asked before a value is built: one bit of a list of booleans is a whole value in memory.
        held = weight_of_all(held, batch.schema_ref().fields(), batch.columns());
        if overlay_too_large(batch.num_rows(), edits.count, MAX_STAGED_EDITS, held, MAX_STAGED_BYTES) {
            return Err(invalid(STAGED_LIMIT));
        }
        edits.read(&batch, &data_cols)?;
    }

    rows::require_end(remaining)?;
    let staged = Staged::new(edits.additions, edits.retractions).map_err(crate::status::invalid_request_status)?;
    Ok((staged, edits.count))
}

/// The edits of the batches that were read so far.
#[derive(Default)]
struct StagedEdits {
    additions: Vec<Row>,
    /// The place and the id of each retracted row.
    retractions: Vec<(Vec<u8>, Vec<u8>)>,
    count: usize,
}

impl StagedEdits {
    fn read(&mut self, batch: &RecordBatch, data: &[SparseColumn]) -> Result<(), Status> {
        let ids = col_as::<BinaryArray>(batch, ID, "staged edit lacks id")?;
        let places = col_as::<BinaryArray>(batch, PLACE, "staged edit lacks place")?;
        let retracts = col_as::<BooleanArray>(batch, RETRACT_COL, "staged edit lacks _retract")?;
        let image = ImageColumns {
            ids,
            places,
            units: col_as(batch, UNITS, "staged edit lacks units")?,
            from: micros_of(batch, VALID_FROM, "staged valid_from is not a microsecond timestamp")?,
            to: micros_of(batch, VALID_TO, "staged valid_to is not a microsecond timestamp")?,
            expires: micros_of(batch, EXPIRES, "staged expires is not a microsecond timestamp")?,
        };
        for row in 0..batch.num_rows() {
            if lacks_any(&[ids.is_null(row), places.is_null(row), retracts.is_null(row)]) {
                return Err(invalid("a staged edit lacks its id, place, or retract flag"));
            }
            self.count = bounded_sum(self.count, 1);
            if retracts.value(row) {
                self.retractions.push((places.value(row).to_vec(), ids.value(row).to_vec()));
            } else {
                self.additions.push(image.row(batch, row, data)?);
            }
        }
        Ok(())
    }
}
