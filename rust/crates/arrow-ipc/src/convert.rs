// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Utilities for converting between IPC types and native Arrow types

#![forbid(unsafe_code)]

use arrow_buffer::Buffer;
use arrow_schema::*;
use core::panic;
use flatbuffers::{FlatBufferBuilder, ForwardsUOffset, UnionWIPOffset, Vector, WIPOffset};
use std::fmt::{Debug, Formatter};
use std::sync::Arc;

use crate::type_rules;
use crate::dictionary::DictionaryTracker;
use crate::{CONTINUATION_MARKER, Extent, KeyValue, Message};
use DataType::*;

/// Low level Arrow [Schema] to IPC bytes converter
///
/// See also [`fb_to_schema`] for the reverse operation
///
/// # Example
/// ```
/// # use rtdb_arrow_ipc::convert::{fb_to_schema, IpcSchemaEncoder};
/// # use rtdb_arrow_ipc::root_as_schema;
/// # use rtdb_arrow_ipc::writer::DictionaryTracker;
/// # use arrow_schema::{DataType, Field, Schema};
/// // given an arrow schema to serialize
/// let schema = Schema::new(vec![
///    Field::new("a", DataType::Int32, false),
/// ]);
///
/// // Use a dictionary tracker to track dictionary id if needed
///  let mut dictionary_tracker = DictionaryTracker::new(true);
/// // create a FlatBuffersBuilder that contains the encoded bytes
///  let fb = IpcSchemaEncoder::new()
///    .with_dictionary_tracker(&mut dictionary_tracker)
///    .schema_to_fb(&schema);
///
/// // the bytes are in `fb.finished_data()`
/// let ipc_bytes = fb.finished_data();
///
///  // convert the IPC bytes back to an Arrow schema
///  let ipc_schema = root_as_schema(ipc_bytes).unwrap();
///  let schema2 = fb_to_schema(ipc_schema);
/// assert_eq!(schema, schema2);
/// ```
#[derive(Debug)]
pub struct IpcSchemaEncoder<'a> {
    dictionary_tracker: Option<&'a mut DictionaryTracker>,
}

impl Default for IpcSchemaEncoder<'_> {
    fn default() -> Self {
        Self::new()
    }
}

impl<'a> IpcSchemaEncoder<'a> {
    /// Create a new schema encoder
    pub fn new() -> IpcSchemaEncoder<'a> {
        IpcSchemaEncoder {
            dictionary_tracker: None,
        }
    }

    /// Specify a dictionary tracker to use
    pub fn with_dictionary_tracker(
        mut self,
        dictionary_tracker: &'a mut DictionaryTracker,
    ) -> Self {
        self.dictionary_tracker = Some(dictionary_tracker);
        self
    }

    /// Serialize a schema in IPC format, returning a completed [`FlatBufferBuilder`]
    ///
    /// Note: Call [`FlatBufferBuilder::finished_data`] to get the serialized bytes
    pub fn schema_to_fb<'b>(&mut self, schema: &Schema) -> FlatBufferBuilder<'b> {
        let mut fbb = FlatBufferBuilder::new();

        let root = self.schema_to_fb_offset(&mut fbb, schema);

        fbb.finish(root, None);

        fbb
    }

    /// Serialize a schema to an in progress [`FlatBufferBuilder`], returning the in progress offset.
    pub fn schema_to_fb_offset<'b>(
        &mut self,
        fbb: &mut FlatBufferBuilder<'b>,
        schema: &Schema,
    ) -> WIPOffset<crate::Schema<'b>> {
        let fields = schema
            .fields()
            .iter()
            .map(|field| build_field(fbb, &mut self.dictionary_tracker, field))
            .collect::<Vec<_>>();
        let fb_field_list = fbb.create_vector(&fields);

        let fb_metadata_list = stated_metadata(fbb, schema.metadata());

        let mut builder = crate::SchemaBuilder::new(fbb);
        builder.add_fields(fb_field_list);
        if let Some(fb_metadata_list) = fb_metadata_list {
            builder.add_custom_metadata(fb_metadata_list);
        }
        builder.finish()
    }
}

/// Push a key-value metadata into a FlatBufferBuilder and return [WIPOffset]
pub fn metadata_to_fb<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    metadata: &Metadata,
) -> WIPOffset<Vector<'a, ForwardsUOffset<KeyValue<'a>>>> {
    let custom_metadata = metadata
        .iter()
        .map(|(k, v)| {
            let fb_key_name = fbb.create_string(k);
            let fb_val_name = fbb.create_string(v);

            let mut kv_builder = crate::KeyValueBuilder::new(fbb);
            kv_builder.add_key(fb_key_name);
            kv_builder.add_value(fb_val_name);
            kv_builder.finish()
        })
        .collect::<Vec<_>>();
    fbb.create_vector(&custom_metadata)
}

/// The vector of `metadata`, which a message leaves out where there is none.
pub(crate) fn stated_metadata<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    metadata: &Metadata,
) -> Option<WIPOffset<Vector<'a, ForwardsUOffset<KeyValue<'a>>>>> {
    (!metadata.is_empty()).then(|| metadata_to_fb(fbb, metadata))
}

/// The pairs of a metadata vector that state both their key and their value.
pub(crate) fn key_values<'a>(
    stated: Option<crate::r#gen::TableVector<'a, KeyValue<'a>>>,
) -> impl Iterator<Item = (String, String)> + 'a {
    stated.into_iter().flatten().filter_map(|pair| Some((pair.key()?.to_string(), pair.value()?.to_string())))
}

/// Adds a [Schema] to a flatbuffer and returns the offset
pub fn schema_to_fb_offset<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    schema: &Schema,
) -> WIPOffset<crate::Schema<'a>> {
    IpcSchemaEncoder::new().schema_to_fb_offset(fbb, schema)
}

/// Convert an IPC Field to Arrow Field
impl From<crate::Field<'_>> for Field {
    fn from(field: crate::Field) -> Field {
        let (name, data_type) = (field.name().unwrap_or_default(), get_data_type(field));
        let arrow_field = match field.dictionary() {
            #[allow(deprecated)]
            Some(dictionary) => {
                Field::new_dict(name, data_type, field.nullable(), dictionary.id(), dictionary.isOrdered())
            }
            None => Field::new(name, data_type, field.nullable()),
        };
        arrow_field.with_metadata(key_values(field.custom_metadata()).collect::<Metadata>())
    }
}

/// Deserialize an ipc [crate::Schema`] from flat buffers to an arrow [Schema].
pub fn fb_to_schema(fb: crate::Schema) -> Schema {
    let big_endian = fb.endianness() == crate::Endianness::Big;
    let fields = fb.fields().unwrap().iter().map(|field| native_field(field, big_endian)).collect::<Vec<Field>>();
    Schema::new_with_metadata(fields, key_values(fb.custom_metadata()).collect::<Metadata>())
}

fn native_field(field: crate::Field, big_endian: bool) -> Field {
    if big_endian && field.type_type() == crate::Type::Decimal {
        unimplemented!("Big Endian is not supported for Decimal!")
    }
    field.into()
}

/// RTDB: [`fb_to_schema`] of a schema that is not trusted yet. A schema that states no type that this crate knows, or the byte
/// order of another machine, is an error, where the conversion itself would assert or read the numbers reversed.
///
/// A decimal whose precision or scale does not fit into a byte is refused as well.
pub fn checked_schema(fb: crate::Schema) -> Result<Schema, ArrowError> {
    if !fb.endianness().equals_to_target_endianness() {
        return Err(ArrowError::IpcError(
            "the endianness of the source system does not match the endianness of the target system.".to_string(),
        ));
    }
    let fields = fb.fields().ok_or_else(|| unknown("has no list of fields"))?;
    fields.iter().try_for_each(check_field)?;
    Ok(fb_to_schema(fb))
}

fn unknown(what: impl std::fmt::Display) -> ArrowError {
    ArrowError::SchemaError(format!("Arrow schema {what}"))
}

/// Refuses a field that [`get_data_type`] would assert on, or whose arrays could not be built.
fn check_field(field: crate::Field) -> Result<(), ArrowError> {
    check_index(field)
        .and_then(|()| type_rules::stated_type(&stated(field)))
        .and_then(|()| check_children(field))
        .map_err(|what| unknown(format_args!("states {what} for field {}", field.name().unwrap_or_default())))?;
    field.children().into_iter().flatten().try_for_each(check_field)
}

/// What a field states of its type. Each accessor gives the parameters of its own type alone.
fn stated(field: crate::Field) -> type_rules::Stated {
    type_rules::Stated {
        tag: field.type_type().0,
        children: child_count(field),
        integer_bits: field.type_as_int().map(|int| int.bitWidth()),
        binary_width: field.type_as_fixed_size_binary().map(|binary| binary.byteWidth()),
        precision: field.type_as_floating_point().map(|float| float.precision().0),
        date: field.type_as_date().map(|date| date.unit().0),
        time: field.type_as_time().map(|time| (time.bitWidth(), time.unit().0)),
        timestamp: field.type_as_timestamp().map(|timestamp| timestamp.unit().0),
        interval: field.type_as_interval().map(|interval| interval.unit().0),
        duration: field.type_as_duration().map(|duration| duration.unit().0),
        list_size: field.type_as_fixed_size_list().map(|list| list.listSize()),
        map: field.type_as_map().is_some(),
        decimal: field.type_as_decimal().map(|decimal| (decimal.bitWidth(), decimal.precision(), decimal.scale())),
        union_mode: field.type_as_union().map(|union| union.mode().0),
    }
}

fn child_count(field: crate::Field) -> usize {
    field.children().map_or(0, |children| children.len())
}

fn first_child<'a>(field: crate::Field<'a>) -> Option<crate::Field<'a>> {
    field.children().and_then(|children| children.iter().next())
}

fn check_index(field: crate::Field) -> Result<(), &'static str> {
    match field.dictionary().and_then(|dictionary| dictionary.indexType()) {
        Some(index) => type_rules::hold(type_rules::integer(index.bitWidth()), "dictionary indices of an unknown width"),
        None => Ok(()),
    }
}

/// Refuses children that the type of their parent cannot have.
fn check_children(field: crate::Field) -> Result<(), &'static str> {
    match field.type_type() {
        crate::Type::RunEndEncoded => check_run_ends(field),
        crate::Type::Map => check_entries(field),
        crate::Type::Union => check_legs(field),
        _ => Ok(()),
    }
}

fn check_run_ends(field: crate::Field) -> Result<(), &'static str> {
    let ends = first_child(field).filter(|ends| ends.dictionary().is_none()).and_then(|ends| ends.type_as_int());
    let known = ends.is_some_and(|ends| type_rules::run_ends(ends.bitWidth(), ends.is_signed()));
    type_rules::hold(known, "run ends of an unknown type")
}

fn check_entries(field: crate::Field) -> Result<(), &'static str> {
    let Some(entries) = first_child(field) else { return Err("map entries that are no pair") };
    type_rules::map_entries(
        entries.dictionary().is_some(),
        entries.type_type() == crate::Type::Struct_,
        child_count(entries),
        entries.nullable(),
        first_child(entries).is_some_and(|key| key.nullable()),
    )
}

fn check_legs(field: crate::Field) -> Result<(), &'static str> {
    let children = child_count(field);
    let named = match field.type_as_union().and_then(|union| union.typeIds()) {
        None => type_rules::numbered_legs(children),
        Some(ids) => type_rules::leg_ids(&ids.iter().collect::<Vec<i32>>(), children),
    };
    type_rules::hold(named, "union ids that do not name each leg once")
}

/// Try deserialize flat buffer format bytes into a schema
pub fn try_schema_from_flatbuffer_bytes(bytes: &[u8]) -> Result<Schema, ArrowError> {
    if let Ok(ipc) = crate::root_as_message(bytes) {
        if let Some(schema) = ipc.header_as_schema() {
            checked_schema(schema)
        } else {
            Err(ArrowError::ParseError(
                "Unable to get head as schema".to_string(),
            ))
        }
    } else {
        Err(ArrowError::ParseError(
            "Unable to get root as message".to_string(),
        ))
    }
}

/// Try deserialize the IPC format bytes into a schema
pub fn try_schema_from_ipc_buffer(buffer: &[u8]) -> Result<Schema, ArrowError> {
    // There are two protocol types: https://issues.apache.org/jira/browse/ARROW-6313
    // The original protocol is:
    //   4 bytes - the byte length of the payload
    //   a flatbuffer Message whose header is the Schema
    // The latest version of protocol is:
    // The schema of the dataset in its IPC form:
    //   4 bytes - an optional IPC_CONTINUATION_TOKEN prefix
    //   4 bytes - the byte length of the payload
    //   a flatbuffer Message whose header is the Schema
    let (stated, buffer) = encapsulated(buffer)?;
    let held = buffer.len();
    match crate::message_extent(stated, held) {
        Extent::Held => {}
        Extent::Negative => return Err(ArrowError::ParseError(format!(
            "The encapsulated message's reported length is negative ({stated})"
        ))),
        Extent::Short => return Err(ArrowError::ParseError(format!(
            "The buffer length ({held}) is less than the encapsulated message's reported length ({stated})"
        ))),
    }

    let msg = crate::root_as_message(buffer)
        .map_err(|err| ArrowError::ParseError(format!("Unable to get root as message: {err:?}")))?;
    let ipc_schema = msg.header_as_schema().ok_or_else(|| {
        ArrowError::ParseError("Unable to convert flight info to a schema".to_string())
    })?;
    checked_schema(ipc_schema)
}

/// The length that the framing of a message states, and the bytes behind it.
fn encapsulated(buffer: &[u8]) -> Result<(i32, &[u8]), ArrowError> {
    let Some((word, rest)) = buffer.split_first_chunk::<4>() else {
        return Err(ArrowError::ParseError(
            "The buffer length is less than 4 and missing the continuation marker or length of buffer".to_string()
        ));
    };
    if *word != CONTINUATION_MARKER { return Ok((i32::from_le_bytes(*word), rest)); }
    match rest.split_first_chunk::<4>() {
        Some((length, rest)) => Ok((i32::from_le_bytes(*length), rest)),
        None => Err(ArrowError::ParseError(
            "The buffer length is less than 8 and missing the length of buffer".to_string(),
        )),
    }
}

/// Get the Arrow data type from the flatbuffer Field table
pub(crate) fn get_data_type(field: crate::Field) -> DataType {
    match field.dictionary() {
        Some(dictionary) => Dictionary(Box::new(index_type(dictionary)), Box::new(value_type(field))),
        None => value_type(field),
    }
}

/// RTDB: indices whose type is left out are signed 32-bit integers, as the format says.
fn index_type(dictionary: crate::DictionaryEncoding) -> DataType {
    let stated = dictionary.indexType().map(|int| (int.bitWidth(), int.is_signed()));
    let (bits, signed) = crate::dictionary_index(stated);
    let Some(index) = integer_type(bits, signed) else { panic!("Unexpected bitwidth and signed") };
    index
}

/// The type of the values of a field, whose dictionary is looked at apart.
fn value_type(field: crate::Field) -> DataType {
    let stated = number_type(field)
        .or_else(|| text_type(field))
        .or_else(|| binary_type(field))
        .or_else(|| clock_type(field))
        .or_else(|| fixed_type(field))
        .or_else(|| list_type(field))
        .or_else(|| composite_type(field));
    let Some(data_type) = stated else { unimplemented!("Type {:?} not supported", field.type_type()) };
    data_type
}

fn number_type(field: crate::Field) -> Option<DataType> {
    match field.type_type() {
        crate::Type::Null => Some(Null),
        crate::Type::Bool => Some(Boolean),
        crate::Type::Int => Some(stated_integer(field.type_as_int().unwrap())),
        crate::Type::FloatingPoint => Some(float_type(field.type_as_floating_point().unwrap().precision())),
        _ => None,
    }
}

fn stated_integer(int: crate::Int) -> DataType {
    let (bits, signed) = (int.bitWidth(), int.is_signed());
    let Some(data_type) = integer_type(bits, signed) else {
        panic!("Int type with bit width of {bits} and signed of {signed} not supported")
    };
    data_type
}

fn integer_type(bits: i32, signed: bool) -> Option<DataType> {
    integer_pair(bits).map(|(with_sign, without)| if signed { with_sign } else { without })
}

/// The signed and the unsigned integer of `bits` bits.
fn integer_pair(bits: i32) -> Option<(DataType, DataType)> {
    match bits {
        8 => Some((Int8, UInt8)),
        16 => Some((Int16, UInt16)),
        32 => Some((Int32, UInt32)),
        64 => Some((Int64, UInt64)),
        _ => None,
    }
}

fn float_type(precision: crate::Precision) -> DataType {
    match precision {
        crate::Precision::HALF => Float16,
        crate::Precision::SINGLE => Float32,
        crate::Precision::DOUBLE => Float64,
        z => panic!("FloatingPoint type with precision of {z:?} not supported"),
    }
}

fn text_type(field: crate::Field) -> Option<DataType> {
    match field.type_type() {
        crate::Type::Utf8 => Some(Utf8),
        crate::Type::Utf8View => Some(Utf8View),
        crate::Type::LargeUtf8 => Some(LargeUtf8),
        _ => None,
    }
}

fn binary_type(field: crate::Field) -> Option<DataType> {
    match field.type_type() {
        crate::Type::Binary => Some(Binary),
        crate::Type::BinaryView => Some(BinaryView),
        crate::Type::LargeBinary => Some(LargeBinary),
        _ => None,
    }
}

fn clock_type(field: crate::Field) -> Option<DataType> {
    match field.type_type() {
        crate::Type::Date => Some(date_type(field.type_as_date().unwrap().unit())),
        crate::Type::Time => Some(time_type(field.type_as_time().unwrap())),
        crate::Type::Timestamp => Some(timestamp_type(field.type_as_timestamp().unwrap())),
        crate::Type::Duration => Some(Duration(time_unit(field.type_as_duration().unwrap().unit()))),
        _ => None,
    }
}

fn date_type(unit: crate::DateUnit) -> DataType {
    match unit {
        crate::DateUnit::DAY => Date32,
        crate::DateUnit::MILLISECOND => Date64,
        z => panic!("Date type with unit of {z:?} not supported"),
    }
}

fn time_type(time: crate::Time) -> DataType {
    let (bits, unit) = (time.bitWidth(), time.unit());
    if !type_rules::time_of_day(bits, unit.0) {
        panic!("Time type with bit width of {bits} and unit of {unit:?} not supported")
    }
    if bits == 32 { Time32(time_unit(unit)) } else { Time64(time_unit(unit)) }
}

fn timestamp_type(timestamp: crate::Timestamp) -> DataType {
    Timestamp(time_unit(timestamp.unit()), timestamp.timezone().map(|tz| tz.into()))
}

fn time_unit(unit: crate::TimeUnit) -> TimeUnit {
    match unit {
        crate::TimeUnit::SECOND => TimeUnit::Second,
        crate::TimeUnit::MILLISECOND => TimeUnit::Millisecond,
        crate::TimeUnit::MICROSECOND => TimeUnit::Microsecond,
        crate::TimeUnit::NANOSECOND => TimeUnit::Nanosecond,
        z => panic!("Time unit {z:?} not supported"),
    }
}

fn fixed_type(field: crate::Field) -> Option<DataType> {
    match field.type_type() {
        crate::Type::Interval => Some(Interval(interval_unit(field.type_as_interval().unwrap().unit()))),
        crate::Type::Decimal => Some(decimal_type(field.type_as_decimal().unwrap())),
        crate::Type::FixedSizeBinary => Some(FixedSizeBinary(field.type_as_fixed_size_binary().unwrap().byteWidth())),
        crate::Type::FixedSizeList => {
            Some(FixedSizeList(only_child(field), field.type_as_fixed_size_list().unwrap().listSize()))
        }
        _ => None,
    }
}

fn interval_unit(unit: crate::IntervalUnit) -> IntervalUnit {
    match unit {
        crate::IntervalUnit::YEAR_MONTH => IntervalUnit::YearMonth,
        crate::IntervalUnit::DAY_TIME => IntervalUnit::DayTime,
        crate::IntervalUnit::MONTH_DAY_NANO => IntervalUnit::MonthDayNano,
        z => panic!("Interval type with unit of {z:?} unsupported"),
    }
}

fn decimal_type(decimal: crate::Decimal) -> DataType {
    let precision: u8 = decimal.precision().try_into().unwrap();
    let scale: i8 = decimal.scale().try_into().unwrap();
    match decimal.bitWidth() {
        32 => Decimal32(precision, scale),
        64 => Decimal64(precision, scale),
        128 => Decimal128(precision, scale),
        256 => Decimal256(precision, scale),
        bits => panic!("Unexpected decimal bit width {bits}"),
    }
}

fn list_type(field: crate::Field) -> Option<DataType> {
    match field.type_type() {
        crate::Type::List => Some(List(only_child(field))),
        crate::Type::LargeList => Some(LargeList(only_child(field))),
        crate::Type::ListView => Some(ListView(only_child(field))),
        crate::Type::LargeListView => Some(LargeListView(only_child(field))),
        _ => None,
    }
}

fn composite_type(field: crate::Field) -> Option<DataType> {
    match field.type_type() {
        crate::Type::Struct_ => Some(Struct(field.children().into_iter().flatten().map(Field::from).collect())),
        crate::Type::RunEndEncoded => Some(run_type(field)),
        crate::Type::Map => Some(Map(only_child(field), field.type_as_map().unwrap().keysSorted())),
        crate::Type::Union => Some(union_type(field)),
        _ => None,
    }
}

fn only_child(field: crate::Field) -> FieldRef {
    let children = field.children().unwrap();
    if children.len() != 1 { panic!("expect a {:?} to have one child", field.type_type()) }
    Arc::new(children.get(0).into())
}

fn run_type(field: crate::Field) -> DataType {
    let children = field.children().unwrap();
    if children.len() != 2 {
        panic!("RunEndEncoded type should have exactly two children. Found {}", children.len())
    }
    RunEndEncoded(Arc::new(children.get(0).into()), Arc::new(children.get(1).into()))
}

fn union_type(field: crate::Field) -> DataType {
    let union = field.type_as_union().unwrap();
    let fields = field.children().into_iter().flatten().map(Field::from).collect::<Vec<_>>();
    let fields = match union.typeIds() {
        None => UnionFields::from_fields(fields),
        Some(ids) => UnionFields::try_new(ids.iter().map(|i| i as i8), fields).expect("invalid union field"),
    };
    Union(fields, union_mode(union.mode()))
}

fn union_mode(mode: crate::UnionMode) -> UnionMode {
    match mode {
        crate::UnionMode::Dense => UnionMode::Dense,
        crate::UnionMode::Sparse => UnionMode::Sparse,
        mode => panic!("Unexpected union mode: {mode:?}"),
    }
}

/// The fields of the children that the arrays of a type have, in the order in which a message states them. The values of a
/// dictionary are no child: they come in a message of their own.
pub(crate) fn child_fields(data_type: &DataType) -> Vec<&Field> {
    match data_type {
        List(child) | LargeList(child) | ListView(child) | LargeListView(child) | FixedSizeList(child, _) | Map(child, _) => vec![&**child],
        Struct(fields) => fields.iter().map(|field| &**field).collect(),
        RunEndEncoded(run_ends, values) => vec![&**run_ends, &**values],
        Union(fields, _) => fields.iter().map(|(_, field)| &**field).collect(),
        Null | Boolean | Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64 | Float16 | Float32 | Float64 | Date32 | Date64
        | Timestamp(_, _) | Time32(_) | Time64(_) | Duration(_) | Interval(_) | Binary | FixedSizeBinary(_) | LargeBinary | BinaryView | Utf8
        | LargeUtf8 | Utf8View | Dictionary(_, _) | Decimal32(_, _) | Decimal64(_, _) | Decimal128(_, _) | Decimal256(_, _) => Vec::new(),
    }
}

pub(crate) struct FBFieldType<'b> {
    pub(crate) type_type: crate::Type,
    pub(crate) type_: WIPOffset<UnionWIPOffset>,
    pub(crate) children: WIPOffset<Vector<'b, ForwardsUOffset<crate::Field<'b>>>>,
}

/// Create an IPC Field from an Arrow Field
pub(crate) fn build_field<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    dictionary_tracker: &mut Option<&mut DictionaryTracker>,
    field: &Field,
) -> WIPOffset<crate::Field<'a>> {
    let fb_metadata = stated_metadata(fbb, field.metadata());
    let fb_field_name = fbb.create_string(field.name().as_str());
    let field_type = get_fb_field_type(field.data_type(), dictionary_tracker, fbb);
    let fb_dictionary = stated_dictionary(field, dictionary_tracker, fbb);

    let mut field_builder = crate::FieldBuilder::new(fbb);
    field_builder.add_name(fb_field_name);
    if let Some(dictionary) = fb_dictionary {
        field_builder.add_dictionary(dictionary)
    }
    field_builder.add_type_type(field_type.type_type);
    field_builder.add_nullable(field.is_nullable());
    field_builder.add_children(field_type.children);
    field_builder.add_type_(field_type.type_);
    if let Some(fb_metadata) = fb_metadata {
        field_builder.add_custom_metadata(fb_metadata);
    }
    field_builder.finish()
}

/// The encoding of a dictionary field under the next id. Any other field has none.
fn stated_dictionary<'a>(
    field: &Field,
    dictionary_tracker: &mut Option<&mut DictionaryTracker>,
    fbb: &mut FlatBufferBuilder<'a>,
) -> Option<WIPOffset<crate::DictionaryEncoding<'a>>> {
    let Dictionary(index_type, _) = field.data_type() else { return None };
    let Some(tracker) = dictionary_tracker else { panic!("IPC must no longer be used without dictionary tracker") };
    let ordered = field.dict_is_ordered().expect("All Dictionary types have `dict_is_ordered`");
    Some(get_fb_dictionary(index_type, tracker.next_dict_id(), ordered, fbb))
}

/// The type of a field whose children are finished. Some IPC implementations expect an empty list of children, and not a null
/// value.
fn field_type<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    type_type: crate::Type,
    type_: WIPOffset<UnionWIPOffset>,
    children: &[WIPOffset<crate::Field<'a>>],
) -> FBFieldType<'a> {
    FBFieldType { type_type, type_, children: fbb.create_vector(children) }
}

/// Get the IPC type of a data type
pub(crate) fn get_fb_field_type<'a>(
    data_type: &DataType,
    dictionary_tracker: &mut Option<&mut DictionaryTracker>,
    fbb: &mut FlatBufferBuilder<'a>,
) -> FBFieldType<'a> {
    let stated = plain_to_fb(data_type, fbb)
        .or_else(|| integer_to_fb(data_type, fbb))
        .or_else(|| float_to_fb(data_type, fbb))
        .or_else(|| text_to_fb(data_type, fbb))
        .or_else(|| binary_to_fb(data_type, fbb))
        .or_else(|| clock_to_fb(data_type, fbb))
        .or_else(|| span_to_fb(data_type, fbb))
        .or_else(|| decimal_to_fb(data_type, fbb))
        .or_else(|| list_to_fb(data_type, dictionary_tracker, fbb))
        .or_else(|| wrapper_to_fb(data_type, dictionary_tracker, fbb))
        .or_else(|| composite_to_fb(data_type, dictionary_tracker, fbb));
    let Some(field_type) = stated else { unreachable!("Type {data_type} has no IPC type") };
    field_type
}

fn plain_to_fb<'a>(data_type: &DataType, fbb: &mut FlatBufferBuilder<'a>) -> Option<FBFieldType<'a>> {
    let (type_type, type_) = match data_type {
        Null => (crate::Type::Null, crate::NullBuilder::new(fbb).finish().as_union_value()),
        Boolean => (crate::Type::Bool, crate::BoolBuilder::new(fbb).finish().as_union_value()),
        _ => return None,
    };
    Some(field_type(fbb, type_type, type_, &[]))
}

/// The bits of an integer type, and whether it has a sign.
fn integer_shape(data_type: &DataType) -> Option<(i32, bool)> {
    let bits = match data_type {
        Int8 | UInt8 => 8,
        Int16 | UInt16 => 16,
        Int32 | UInt32 => 32,
        Int64 | UInt64 => 64,
        _ => return None,
    };
    Some((bits, data_type.is_signed_integer()))
}

fn integer_to_fb<'a>(data_type: &DataType, fbb: &mut FlatBufferBuilder<'a>) -> Option<FBFieldType<'a>> {
    let (bits, signed) = integer_shape(data_type)?;
    let children = fbb.create_vector::<WIPOffset<crate::Field>>(&[]);
    let mut builder = crate::IntBuilder::new(fbb);
    builder.add_is_signed(signed);
    builder.add_bitWidth(bits);
    Some(FBFieldType { type_type: crate::Type::Int, type_: builder.finish().as_union_value(), children })
}

fn float_to_fb<'a>(data_type: &DataType, fbb: &mut FlatBufferBuilder<'a>) -> Option<FBFieldType<'a>> {
    let precision = match data_type {
        Float16 => crate::Precision::HALF,
        Float32 => crate::Precision::SINGLE,
        Float64 => crate::Precision::DOUBLE,
        _ => return None,
    };
    let children = fbb.create_vector::<WIPOffset<crate::Field>>(&[]);
    let mut builder = crate::FloatingPointBuilder::new(fbb);
    builder.add_precision(precision);
    Some(FBFieldType { type_type: crate::Type::FloatingPoint, type_: builder.finish().as_union_value(), children })
}

fn text_to_fb<'a>(data_type: &DataType, fbb: &mut FlatBufferBuilder<'a>) -> Option<FBFieldType<'a>> {
    let (type_type, type_) = match data_type {
        Utf8 => (crate::Type::Utf8, crate::Utf8Builder::new(fbb).finish().as_union_value()),
        LargeUtf8 => (crate::Type::LargeUtf8, crate::LargeUtf8Builder::new(fbb).finish().as_union_value()),
        Utf8View => (crate::Type::Utf8View, crate::Utf8ViewBuilder::new(fbb).finish().as_union_value()),
        _ => return None,
    };
    Some(field_type(fbb, type_type, type_, &[]))
}

fn binary_to_fb<'a>(data_type: &DataType, fbb: &mut FlatBufferBuilder<'a>) -> Option<FBFieldType<'a>> {
    let (type_type, type_) = match data_type {
        Binary => (crate::Type::Binary, crate::BinaryBuilder::new(fbb).finish().as_union_value()),
        LargeBinary => (crate::Type::LargeBinary, crate::LargeBinaryBuilder::new(fbb).finish().as_union_value()),
        BinaryView => (crate::Type::BinaryView, crate::BinaryViewBuilder::new(fbb).finish().as_union_value()),
        FixedSizeBinary(len) => (crate::Type::FixedSizeBinary, fixed_binary_to_fb(*len, fbb)),
        _ => return None,
    };
    Some(field_type(fbb, type_type, type_, &[]))
}

fn fixed_binary_to_fb(len: i32, fbb: &mut FlatBufferBuilder) -> WIPOffset<UnionWIPOffset> {
    let mut builder = crate::FixedSizeBinaryBuilder::new(fbb);
    builder.add_byteWidth(len);
    builder.finish().as_union_value()
}

fn clock_to_fb<'a>(data_type: &DataType, fbb: &mut FlatBufferBuilder<'a>) -> Option<FBFieldType<'a>> {
    let (type_type, type_) = match data_type {
        Date32 => (crate::Type::Date, date_to_fb(crate::DateUnit::DAY, fbb)),
        Date64 => (crate::Type::Date, date_to_fb(crate::DateUnit::MILLISECOND, fbb)),
        Time32(unit) | Time64(unit) => (crate::Type::Time, time_to_fb(unit, fbb)),
        Timestamp(unit, tz) => (crate::Type::Timestamp, timestamp_to_fb(unit, tz.as_deref(), fbb)),
        _ => return None,
    };
    Some(field_type(fbb, type_type, type_, &[]))
}

fn date_to_fb(unit: crate::DateUnit, fbb: &mut FlatBufferBuilder) -> WIPOffset<UnionWIPOffset> {
    let mut builder = crate::DateBuilder::new(fbb);
    builder.add_unit(unit);
    builder.finish().as_union_value()
}

fn time_unit_to_fb(unit: &TimeUnit) -> crate::TimeUnit {
    match unit {
        TimeUnit::Second => crate::TimeUnit::SECOND,
        TimeUnit::Millisecond => crate::TimeUnit::MILLISECOND,
        TimeUnit::Microsecond => crate::TimeUnit::MICROSECOND,
        TimeUnit::Nanosecond => crate::TimeUnit::NANOSECOND,
    }
}

fn time_to_fb(unit: &TimeUnit, fbb: &mut FlatBufferBuilder) -> WIPOffset<UnionWIPOffset> {
    let unit = time_unit_to_fb(unit);
    let mut builder = crate::TimeBuilder::new(fbb);
    builder.add_bitWidth(type_rules::time_bits(unit.0));
    builder.add_unit(unit);
    builder.finish().as_union_value()
}

fn timestamp_to_fb(unit: &TimeUnit, timezone: Option<&str>, fbb: &mut FlatBufferBuilder) -> WIPOffset<UnionWIPOffset> {
    let timezone = timezone.unwrap_or_default();
    let name = fbb.create_string(timezone);
    let mut builder = crate::TimestampBuilder::new(fbb);
    builder.add_unit(time_unit_to_fb(unit));
    if !timezone.is_empty() {
        builder.add_timezone(name);
    }
    builder.finish().as_union_value()
}

fn span_to_fb<'a>(data_type: &DataType, fbb: &mut FlatBufferBuilder<'a>) -> Option<FBFieldType<'a>> {
    let (type_type, type_) = match data_type {
        Interval(unit) => (crate::Type::Interval, interval_to_fb(unit, fbb)),
        Duration(unit) => (crate::Type::Duration, duration_to_fb(unit, fbb)),
        _ => return None,
    };
    Some(field_type(fbb, type_type, type_, &[]))
}

fn interval_to_fb(unit: &IntervalUnit, fbb: &mut FlatBufferBuilder) -> WIPOffset<UnionWIPOffset> {
    let mut builder = crate::IntervalBuilder::new(fbb);
    builder.add_unit(match unit {
        IntervalUnit::YearMonth => crate::IntervalUnit::YEAR_MONTH,
        IntervalUnit::DayTime => crate::IntervalUnit::DAY_TIME,
        IntervalUnit::MonthDayNano => crate::IntervalUnit::MONTH_DAY_NANO,
    });
    builder.finish().as_union_value()
}

fn duration_to_fb(unit: &TimeUnit, fbb: &mut FlatBufferBuilder) -> WIPOffset<UnionWIPOffset> {
    let mut builder = crate::DurationBuilder::new(fbb);
    builder.add_unit(time_unit_to_fb(unit));
    builder.finish().as_union_value()
}

/// The bits, the precision and the scale of a decimal type.
fn decimal_shape(data_type: &DataType) -> Option<(i32, u8, i8)> {
    match data_type {
        Decimal32(precision, scale) => Some((32, *precision, *scale)),
        Decimal64(precision, scale) => Some((64, *precision, *scale)),
        Decimal128(precision, scale) => Some((128, *precision, *scale)),
        Decimal256(precision, scale) => Some((256, *precision, *scale)),
        _ => None,
    }
}

fn decimal_to_fb<'a>(data_type: &DataType, fbb: &mut FlatBufferBuilder<'a>) -> Option<FBFieldType<'a>> {
    let (bits, precision, scale) = decimal_shape(data_type)?;
    let mut builder = crate::DecimalBuilder::new(fbb);
    builder.add_precision(i32::from(precision));
    builder.add_scale(i32::from(scale));
    builder.add_bitWidth(bits);
    let type_ = builder.finish().as_union_value();
    Some(field_type(fbb, crate::Type::Decimal, type_, &[]))
}

fn list_to_fb<'a>(
    data_type: &DataType,
    dictionary_tracker: &mut Option<&mut DictionaryTracker>,
    fbb: &mut FlatBufferBuilder<'a>,
) -> Option<FBFieldType<'a>> {
    let (List(child) | ListView(child) | LargeList(child) | LargeListView(child)) = data_type else { return None };
    let child = build_field(fbb, dictionary_tracker, child);
    let (type_type, type_) = match data_type {
        List(_) => (crate::Type::List, crate::ListBuilder::new(fbb).finish().as_union_value()),
        ListView(_) => (crate::Type::ListView, crate::ListViewBuilder::new(fbb).finish().as_union_value()),
        LargeList(_) => (crate::Type::LargeList, crate::LargeListBuilder::new(fbb).finish().as_union_value()),
        _ => (crate::Type::LargeListView, crate::LargeListViewBuilder::new(fbb).finish().as_union_value()),
    };
    Some(field_type(fbb, type_type, type_, &[child]))
}

/// The types that state something of their own beside one child.
fn wrapper_to_fb<'a>(
    data_type: &DataType,
    dictionary_tracker: &mut Option<&mut DictionaryTracker>,
    fbb: &mut FlatBufferBuilder<'a>,
) -> Option<FBFieldType<'a>> {
    match data_type {
        FixedSizeList(child, len) => {
            let child = build_field(fbb, dictionary_tracker, child);
            let mut builder = crate::FixedSizeListBuilder::new(fbb);
            builder.add_listSize(*len);
            let type_ = builder.finish().as_union_value();
            Some(field_type(fbb, crate::Type::FixedSizeList, type_, &[child]))
        }
        Map(child, keys_sorted) => {
            let child = build_field(fbb, dictionary_tracker, child);
            let mut builder = crate::MapBuilder::new(fbb);
            builder.add_keysSorted(*keys_sorted);
            let type_ = builder.finish().as_union_value();
            Some(field_type(fbb, crate::Type::Map, type_, &[child]))
        }
        // The dictionary is a logical construct here: `stated_dictionary` has taken the type of its indices.
        Dictionary(_, values) => Some(get_fb_field_type(values, dictionary_tracker, fbb)),
        _ => None,
    }
}

fn composite_to_fb<'a>(
    data_type: &DataType,
    dictionary_tracker: &mut Option<&mut DictionaryTracker>,
    fbb: &mut FlatBufferBuilder<'a>,
) -> Option<FBFieldType<'a>> {
    let (Struct(_) | RunEndEncoded(_, _) | Union(_, _)) = data_type else { return None };
    let children = child_fields(data_type)
        .into_iter()
        .map(|child| build_field(fbb, dictionary_tracker, child))
        .collect::<Vec<_>>();
    let (type_type, type_) = match data_type {
        Union(fields, mode) => (crate::Type::Union, union_to_fb(fields, mode, fbb)),
        RunEndEncoded(_, _) => (crate::Type::RunEndEncoded, crate::RunEndEncodedBuilder::new(fbb).finish().as_union_value()),
        _ => (crate::Type::Struct_, crate::Struct_Builder::new(fbb).finish().as_union_value()),
    };
    Some(field_type(fbb, type_type, type_, &children))
}

fn union_to_fb(fields: &UnionFields, mode: &UnionMode, fbb: &mut FlatBufferBuilder) -> WIPOffset<UnionWIPOffset> {
    let type_ids = fbb.create_vector(&fields.iter().map(|(id, _)| i32::from(id)).collect::<Vec<_>>());
    let mut builder = crate::UnionBuilder::new(fbb);
    builder.add_mode(match mode {
        UnionMode::Sparse => crate::UnionMode::Sparse,
        UnionMode::Dense => crate::UnionMode::Dense,
    });
    builder.add_typeIds(type_ids);
    builder.finish().as_union_value()
}

/// Create an IPC dictionary encoding
pub(crate) fn get_fb_dictionary<'a>(
    index_type: &DataType,
    dict_id: i64,
    dict_is_ordered: bool,
    fbb: &mut FlatBufferBuilder<'a>,
) -> WIPOffset<crate::DictionaryEncoding<'a>> {
    // We assume that the dictionary index type (as an integer) has already been
    // validated elsewhere, and can safely assume we are dealing with integers
    let mut index_builder = crate::IntBuilder::new(fbb);

    if let Some((bits, signed)) = integer_shape(index_type) {
        index_builder.add_is_signed(signed);
        index_builder.add_bitWidth(bits);
    }

    let index_builder = index_builder.finish();

    let mut builder = crate::DictionaryEncodingBuilder::new(fbb);
    builder.add_id(dict_id);
    builder.add_indexType(index_builder);
    builder.add_isOrdered(dict_is_ordered);

    builder.finish()
}

/// An owned container for a validated [`Message`]
///
/// Keep the root position returned by [`crate::root_as_message`] together with
/// the immutable bytes it verified.
/// Each borrow reuses that position in the same buffer.
#[derive(Clone)]
pub struct MessageBuffer {
    buf: Buffer,
    loc: usize,
}

impl Debug for MessageBuffer {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        self.as_ref().fmt(f)
    }
}

impl MessageBuffer {
    /// Try to create a [`MessageBuffer`] from the provided [`Buffer`]
    pub fn try_new(buf: Buffer) -> Result<Self, ArrowError> {
        let message = crate::root_as_message(&buf).map_err(|err| {
            ArrowError::ParseError(format!("Unable to get root as message: {err:?}"))
        })?;
        let loc = message.table().loc();
        Ok(Self { buf, loc })
    }

    pub(crate) fn verified_root(&self) -> (&[u8], usize) {
        (&self.buf, self.loc)
    }

    /// Return the [`Message`]
    #[inline]
    pub fn as_ref(&self) -> Message<'_> {
        Message::from_buffer(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retained_message_uses_the_verified_slice_origin_after_cloning() {
        let mut builder = FlatBufferBuilder::new();
        let header = crate::Schema::create(&mut builder, &Default::default());
        let message = Message::create(&mut builder, &crate::MessageArgs {
            header_type: crate::MessageHeader::Schema,
            header: Some(header.as_union_value()),
            bodyLength: 42,
            ..Default::default()
        });
        builder.finish(message, None);
        let mut bytes = vec![0xff; 8];
        bytes.extend_from_slice(builder.finished_data());
        let buf = Buffer::from(bytes).slice(8);
        let origin = buf.as_ptr();
        let loc = crate::root_as_message(&buf).unwrap().table().loc();
        let retained = MessageBuffer::try_new(buf).unwrap();
        let cloned = retained.clone();
        drop(retained);
        let message = cloned.as_ref();
        assert_eq!(message.table().buf().as_ptr(), origin);
        assert_eq!(message.table().loc(), loc);
        assert_eq!(message.bodyLength(), 42);
        assert!(message.header_as_schema().is_some());
    }

    #[test]
    fn message_reads_a_following_vtable_only_within_its_declared_extent() {
        let bytes = [
            4u8, 0, 0, 0,
            0xf8, 0xff, 0xff, 0xff, 4, 0, 0, 0,
            6, 0, 8, 0, 4, 0,
            4, 0,
        ];
        let message = crate::root_as_message(&bytes).unwrap();
        let vtable = message.table().vtable();
        assert!(std::ptr::eq(vtable.as_bytes(), &bytes[12..18]));
        assert_eq!(vtable.num_fields(), 1);
        assert_eq!(vtable.object_inline_num_bytes(), 8);
        assert_eq!(vtable.get(crate::Message::VT_VERSION), 4);
        assert_eq!(vtable.get(crate::Message::VT_HEADER_TYPE), 0);
        assert_eq!(vtable.get(u16::MAX), 0);
        assert_eq!(message.version(), crate::MetadataVersion::V5);
        assert_eq!(message.header_type(), crate::MessageHeader::NONE);
        let retained = MessageBuffer::try_new(Buffer::from(bytes.to_vec())).unwrap();
        assert_eq!(retained.as_ref().version(), message.version());
        assert!(crate::root_as_message(&bytes[..17]).is_err());
    }

    #[test]
    fn empty_message_requires_both_vtable_words_and_room_for_the_signed_offset() {
        let empty = [8u8, 0, 0, 0, 4, 0, 4, 0, 4, 0, 0, 0];
        let message = crate::root_as_message(&empty).unwrap();
        assert_eq!(message.table().vtable().num_fields(), 0);
        assert_eq!(message.table().vtable().object_inline_num_bytes(), 4);
        for (vtable_bytes, object_bytes) in [(0, 4), (2, 4), (4, 0), (4, 3)] {
            let mut bytes = empty;
            bytes[4] = vtable_bytes;
            bytes[6] = object_bytes;
            assert!(crate::root_as_message(&bytes).is_err());
            assert!(MessageBuffer::try_new(Buffer::from(bytes.to_vec())).is_err());
        }
    }

    #[test]
    fn field_dispatch_requires_a_matching_tag_even_for_a_readable_table() {
        let mut builder = FlatBufferBuilder::new();
        let absent = crate::Field::create(&mut builder, &Default::default());
        let int = crate::Int::create(&mut builder, &crate::IntArgs { bitWidth: 32, is_signed: true });
        let unknown = crate::Field::create(&mut builder, &crate::FieldArgs {
            type_type: crate::Type(255),
            type_: Some(int.as_union_value()),
            ..Default::default()
        });
        let known = crate::Field::create(&mut builder, &crate::FieldArgs {
            type_type: crate::Type::Int,
            type_: Some(int.as_union_value()),
            ..Default::default()
        });
        let fields = builder.create_vector(&[absent, unknown, known]);
        let schema = crate::Schema::create(&mut builder, &crate::SchemaArgs {
            fields: Some(fields),
            ..Default::default()
        });
        builder.finish(schema, None);

        let fields = crate::root_as_schema(builder.finished_data()).unwrap().fields().unwrap();
        assert!(fields.get(0).type_().is_none());
        assert!(fields.get(0).type_as_int().is_none());
        let unknown_table = fields.get(1).type_().unwrap();
        let known_table = fields.get(2).type_().unwrap();
        assert!(std::ptr::eq(unknown_table.buf(), builder.finished_data()));
        assert!(std::ptr::eq(known_table.buf(), builder.finished_data()));
        assert_eq!(unknown_table.loc(), known_table.loc());
        assert!(fields.get(1).type_as_int().is_none());
        assert!(fields.get(2).type_as_decimal().is_none());
        assert_eq!(fields.get(2).type_as_int().unwrap().bitWidth(), 32);
    }

    #[test]
    fn dictionary_dispatch_verifies_the_nested_record_batch() {
        let mut builder = FlatBufferBuilder::new();
        let batch = crate::RecordBatch::create(&mut builder, &crate::RecordBatchArgs {
            length: 3,
            ..Default::default()
        });
        let dictionary = crate::DictionaryBatch::create(&mut builder, &crate::DictionaryBatchArgs {
            id: 17,
            data: Some(batch),
            isDelta: true,
        });
        let message = crate::Message::create(&mut builder, &crate::MessageArgs {
            header_type: crate::MessageHeader::DictionaryBatch,
            header: Some(dictionary.as_union_value()),
            ..Default::default()
        });
        builder.finish(message, None);

        let mut bytes = builder.finished_data().to_vec();
        let message = crate::root_as_message(&bytes).unwrap();
        assert!(message.header_as_record_batch().is_none());
        let dictionary = message.header_as_dictionary_batch().unwrap();
        assert_eq!(dictionary.id(), 17);
        assert!(dictionary.isDelta());
        assert_eq!(dictionary.data().unwrap().length(), 3);

        let table = message.header().unwrap();
        let slot = table.loc() + usize::from(table.vtable().get(crate::DictionaryBatch::VT_DATA));
        bytes[slot..slot + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(crate::root_as_message(&bytes).is_err());
        assert!(MessageBuffer::try_new(Buffer::from(bytes)).is_err());
    }

    #[test]
    fn dense_tensor_dispatch_preserves_the_verified_value_table() {
        let data = crate::Buffer::new(0, 12);
        let mut builder = FlatBufferBuilder::new();
        let dim = crate::TensorDim::create(&mut builder, &crate::TensorDimArgs { size: 3, name: None });
        let shape = builder.create_vector(&[dim]);
        let value = crate::FixedSizeBinary::create(&mut builder, &crate::FixedSizeBinaryArgs { byteWidth: 4 });
        let tensor = crate::Tensor::create(&mut builder, &crate::TensorArgs {
            type_type: crate::Type::FixedSizeBinary,
            type_: Some(value.as_union_value()),
            shape: Some(shape),
            strides: None,
            data: Some(&data),
        });
        let message = crate::Message::create(&mut builder, &crate::MessageArgs {
            header_type: crate::MessageHeader::Tensor,
            header: Some(tensor.as_union_value()),
            bodyLength: 12,
            ..Default::default()
        });
        builder.finish(message, None);

        let message = crate::root_as_message(builder.finished_data()).unwrap();
        assert!(message.header_as_sparse_tensor().is_none());
        let tensor = message.header_as_tensor().unwrap();
        assert_eq!(tensor.data(), &data);
        assert!(tensor.type_as_int().is_none());
        assert_eq!(tensor.type_as_fixed_size_binary().unwrap().byteWidth(), 4);
    }

    #[test]
    fn sparse_tensor_dispatch_distinguishes_header_value_and_index_tables() {
        let data = crate::Buffer::new(8, 2);
        let indices = crate::Buffer::new(0, 8);
        let mut builder = FlatBufferBuilder::new();
        let dim = crate::TensorDim::create(&mut builder, &crate::TensorDimArgs { size: 3, name: None });
        let shape = builder.create_vector(&[dim]);
        let value = crate::Int::create(&mut builder, &crate::IntArgs { bitWidth: 16, is_signed: true });
        let index = crate::Int::create(&mut builder, &crate::IntArgs { bitWidth: 64, is_signed: true });
        let coo = crate::SparseTensorIndexCOO::create(&mut builder, &crate::SparseTensorIndexCOOArgs {
            indicesType: Some(index),
            indicesBuffer: Some(&indices),
            ..Default::default()
        });
        let tensor = crate::SparseTensor::create(&mut builder, &crate::SparseTensorArgs {
            type_type: crate::Type::Int,
            type_: Some(value.as_union_value()),
            shape: Some(shape),
            non_zero_length: 1,
            sparseIndex_type: crate::SparseTensorIndex::SparseTensorIndexCOO,
            sparseIndex: Some(coo.as_union_value()),
            data: Some(&data),
        });
        let message = crate::Message::create(&mut builder, &crate::MessageArgs {
            header_type: crate::MessageHeader::SparseTensor,
            header: Some(tensor.as_union_value()),
            bodyLength: 10,
            ..Default::default()
        });
        builder.finish(message, None);

        let message = crate::root_as_message(builder.finished_data()).unwrap();
        assert!(message.header_as_tensor().is_none());
        let tensor = message.header_as_sparse_tensor().unwrap();
        assert_eq!(tensor.data(), &data);
        assert!(tensor.type_as_bool().is_none());
        assert_eq!(tensor.type_as_int().unwrap().bitWidth(), 16);
        assert!(tensor.sparseIndex_as_sparse_matrix_index_csx().is_none());
        let coo = tensor.sparseIndex_as_sparse_tensor_index_coo().unwrap();
        assert_eq!(coo.indicesType().bitWidth(), 64);
        assert_eq!(coo.indicesBuffer(), &indices);
    }

    #[test]
    fn compressed_matrix_borrows_distinct_pointer_index_and_value_buffers() {
        let pointers = crate::Buffer::new(0, 12);
        let indices = crate::Buffer::new(16, 4);
        let data = crate::Buffer::new(24, 4);
        let mut builder = FlatBufferBuilder::new();
        let dim = crate::TensorDim::create(&mut builder, &crate::TensorDimArgs { size: 2, name: None });
        let shape = builder.create_vector(&[dim, dim]);
        let int = crate::Int::create(&mut builder, &crate::IntArgs { bitWidth: 32, is_signed: true });
        let csx = crate::SparseMatrixIndexCSX::create(&mut builder, &crate::SparseMatrixIndexCSXArgs {
            indptrType: Some(int),
            indptrBuffer: Some(&pointers),
            indicesType: Some(int),
            indicesBuffer: Some(&indices),
            ..Default::default()
        });
        let tensor = crate::SparseTensor::create(&mut builder, &crate::SparseTensorArgs {
            type_type: crate::Type::Int,
            type_: Some(int.as_union_value()),
            shape: Some(shape),
            non_zero_length: 1,
            sparseIndex_type: crate::SparseTensorIndex::SparseMatrixIndexCSX,
            sparseIndex: Some(csx.as_union_value()),
            data: Some(&data),
        });
        builder.finish(tensor, None);

        let bytes = builder.finished_data();
        let tensor = crate::root_as_sparse_tensor(bytes).unwrap();
        let csx = tensor.sparseIndex_as_sparse_matrix_index_csx().unwrap();
        assert_eq!(csx.indptrType(), tensor.type_as_int().unwrap());
        assert_eq!(csx.indicesType(), csx.indptrType());
        assert_eq!(csx.indptrBuffer(), &pointers);
        assert_eq!(csx.indicesBuffer(), &indices);
        assert_eq!(tensor.data(), &data);
        for buffer in [csx.indptrBuffer(), csx.indicesBuffer(), tensor.data()] {
            assert!(bytes.as_ptr_range().contains(&buffer.0.as_ptr()));
        }
    }

    #[test]
    fn unknown_union_tag_still_requires_a_valid_table() {
        let mut builder = FlatBufferBuilder::new();
        let header = crate::Schema::create(&mut builder, &Default::default());
        let message = crate::Message::create(&mut builder, &crate::MessageArgs {
            header_type: crate::MessageHeader(255),
            header: Some(header.as_union_value()),
            ..Default::default()
        });
        builder.finish(message, None);
        let mut bytes = builder.finished_data().to_vec();
        let message = crate::root_as_message(&bytes).unwrap();
        assert!(message.header().is_some());
        assert!(message.header_as_schema().is_none());
        let retained = MessageBuffer::try_new(Buffer::from(bytes.clone())).unwrap();
        assert_eq!(retained.as_ref().header_type(), message.header_type());
        assert!(retained.as_ref().header().is_some());
        let mut short = bytes.clone();
        let header = message.header().unwrap();
        let vtable = header.vtable().as_bytes().as_ptr().addr() - bytes.as_ptr().addr();
        short[vtable..vtable + 2].copy_from_slice(&2u16.to_le_bytes());
        assert!(crate::root_as_message(&short).is_err());
        assert!(MessageBuffer::try_new(Buffer::from(short)).is_err());
        let table = message.table();
        let slot = table.loc() + usize::from(table.vtable().get(crate::Message::VT_HEADER));
        bytes[slot..slot + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(crate::root_as_message(&bytes).is_err());
        assert!(MessageBuffer::try_new(Buffer::from(bytes)).is_err());
    }

    /// RTDB: a schema that names no type is an error, and one whose dictionary leaves its indices out has 32-bit ones.
    #[test]
    fn a_schema_that_names_no_type_is_refused() {
        type Built = (crate::Type, Option<WIPOffset<UnionWIPOffset>>);
        fn read(build: impl for<'a> Fn(&mut FlatBufferBuilder<'a>) -> Built, children: usize, endianness: crate::Endianness, indices: Option<Option<i32>>) -> Result<Schema, ArrowError> {
            let mut fbb = FlatBufferBuilder::new();
            let children = (0..children).map(|_| {
                let int = crate::Int::create(&mut fbb, &crate::IntArgs { bitWidth: 32, is_signed: true });
                crate::Field::create(&mut fbb, &crate::FieldArgs {
                    type_type: crate::Type::Int, type_: Some(int.as_union_value()), ..Default::default()
                })
            }).collect::<Vec<_>>();
            let children = fbb.create_vector(&children);
            let (type_type, type_) = build(&mut fbb);
            let dictionary = indices.map(|bits| {
                let index_type = bits.map(|bitWidth| crate::Int::create(&mut fbb, &crate::IntArgs { bitWidth, is_signed: true }));
                crate::DictionaryEncoding::create(&mut fbb, &crate::DictionaryEncodingArgs { indexType: index_type, ..Default::default() })
            });
            let field = crate::Field::create(&mut fbb, &crate::FieldArgs {
                type_type, type_, children: Some(children), dictionary, ..Default::default()
            });
            let fields = fbb.create_vector(&[field]);
            let schema = crate::Schema::create(&mut fbb, &crate::SchemaArgs { endianness, fields: Some(fields), ..Default::default() });
            fbb.finish(schema, None);
            checked_schema(crate::root_as_schema(fbb.finished_data()).unwrap())
        }
        let little = crate::Endianness::Little;
        let int = |bits| move |fbb: &mut FlatBufferBuilder<'_>| {
            (crate::Type::Int, Some(crate::Int::create(fbb, &crate::IntArgs { bitWidth: bits, is_signed: true }).as_union_value()))
        };
        let list = |fbb: &mut FlatBufferBuilder<'_>| (crate::Type::List, Some(crate::List::create(fbb, &crate::ListArgs {}).as_union_value()));
        let binary = |width| move |fbb: &mut FlatBufferBuilder<'_>| {
            let args = crate::FixedSizeBinaryArgs { byteWidth: width };
            (crate::Type::FixedSizeBinary, Some(crate::FixedSizeBinary::create(fbb, &args).as_union_value()))
        };
        let map = |fbb: &mut FlatBufferBuilder<'_>| (crate::Type::Map, Some(crate::Map::create(fbb, &crate::MapArgs::default()).as_union_value()));

        assert!(read(int(32), 0, little, None).is_ok() && read(list, 1, little, None).is_ok() && read(binary(16), 0, little, None).is_ok());
        assert!(read(int(7), 0, little, None).is_err());
        assert!(read(int(32), 0, crate::Endianness::Big, None).is_err());
        assert!(read(list, 0, little, None).is_err() && read(list, 2, little, None).is_err());
        assert!(read(binary(-1), 0, little, None).is_err());
        // The entries of this map are integers.
        assert!(read(map, 1, little, None).is_err());
        assert!(read(int(64), 0, little, Some(Some(7))).is_err());
        let implied = read(int(64), 0, little, Some(None)).unwrap();
        assert_eq!(implied.field(0).data_type(), &Dictionary(Box::new(Int32), Box::new(Int64)));
    }

    #[test]
    fn map_entries_and_keys_must_be_non_nullable_even_without_rows() {
        for (entries_nullable, key_nullable) in [(false, false), (true, false), (false, true)] {
            let fields = vec![Field::new("key", DataType::Int32, key_nullable), Field::new("value", DataType::Utf8, true)];
            let entries = Field::new_struct("entries", fields, entries_nullable);
            let schema = Schema::new(vec![Field::new("map", DataType::Map(Arc::new(entries), false), true)]);
            let encoded = IpcSchemaEncoder::new().schema_to_fb(&schema);
            let decoded = checked_schema(crate::root_as_schema(encoded.finished_data()).unwrap());
            assert_eq!(decoded.is_ok(), !entries_nullable && !key_nullable);
        }
    }

    #[test]
    fn convert_schema_round_trip() {
        let md: Metadata = [("Key".to_string(), "value".to_string())]
            .iter()
            .cloned()
            .collect();
        let field_md: Metadata = [("k".to_string(), "v".to_string())]
            .iter()
            .cloned()
            .collect();
        let schema = Schema::new_with_metadata(
            vec![
                Field::new("uint8", DataType::UInt8, false).with_metadata(field_md),
                Field::new("uint16", DataType::UInt16, true),
                Field::new("uint32", DataType::UInt32, false),
                Field::new("uint64", DataType::UInt64, true),
                Field::new("int8", DataType::Int8, true),
                Field::new("int16", DataType::Int16, false),
                Field::new("int32", DataType::Int32, true),
                Field::new("int64", DataType::Int64, false),
                Field::new("float16", DataType::Float16, true),
                Field::new("float32", DataType::Float32, false),
                Field::new("float64", DataType::Float64, true),
                Field::new("null", DataType::Null, false),
                Field::new("bool", DataType::Boolean, false),
                Field::new("date32", DataType::Date32, false),
                Field::new("date64", DataType::Date64, true),
                Field::new("time32[s]", DataType::Time32(TimeUnit::Second), true),
                Field::new("time32[ms]", DataType::Time32(TimeUnit::Millisecond), false),
                Field::new("time64[us]", DataType::Time64(TimeUnit::Microsecond), false),
                Field::new("time64[ns]", DataType::Time64(TimeUnit::Nanosecond), true),
                Field::new(
                    "timestamp[s]",
                    DataType::Timestamp(TimeUnit::Second, None),
                    false,
                ),
                Field::new(
                    "timestamp[ms]",
                    DataType::Timestamp(TimeUnit::Millisecond, None),
                    true,
                ),
                Field::new(
                    "timestamp[us]",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("Africa/Johannesburg".into())),
                    false,
                ),
                Field::new(
                    "timestamp[ns]",
                    DataType::Timestamp(TimeUnit::Nanosecond, None),
                    true,
                ),
                Field::new(
                    "interval[ym]",
                    DataType::Interval(IntervalUnit::YearMonth),
                    true,
                ),
                Field::new(
                    "interval[dt]",
                    DataType::Interval(IntervalUnit::DayTime),
                    true,
                ),
                Field::new(
                    "interval[mdn]",
                    DataType::Interval(IntervalUnit::MonthDayNano),
                    true,
                ),
                Field::new("utf8", DataType::Utf8, false),
                Field::new("utf8_view", DataType::Utf8View, false),
                Field::new("binary", DataType::Binary, false),
                Field::new("binary_view", DataType::BinaryView, false),
                Field::new_list(
                    "list[u8]",
                    Field::new_list_field(DataType::UInt8, false),
                    true,
                ),
                Field::new_fixed_size_list(
                    "fixed_size_list[u8]",
                    Field::new_list_field(DataType::UInt8, false),
                    2,
                    true,
                ),
                Field::new_list(
                    "list[struct<float32, int32, bool>]",
                    Field::new_struct(
                        "struct",
                        vec![
                            Field::new("float32", UInt8, false),
                            Field::new("int32", Int32, true),
                            Field::new("bool", Boolean, true),
                        ],
                        true,
                    ),
                    false,
                ),
                Field::new_struct(
                    "struct<dictionary<int32, utf8>>",
                    vec![Field::new(
                        "dictionary<int32, utf8>",
                        Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                        false,
                    )],
                    false,
                ),
                Field::new_struct(
                    "struct<int64, list[struct<date32, list[struct<>]>]>",
                    vec![
                        Field::new("int64", DataType::Int64, true),
                        Field::new_list(
                            "list[struct<date32, list[struct<>]>]",
                            Field::new_struct(
                                "struct",
                                vec![
                                    Field::new("date32", DataType::Date32, true),
                                    Field::new_list(
                                        "list[struct<>]",
                                        Field::new(
                                            "struct",
                                            DataType::Struct(Fields::empty()),
                                            false,
                                        ),
                                        false,
                                    ),
                                ],
                                false,
                            ),
                            false,
                        ),
                    ],
                    false,
                ),
                Field::new_union(
                    "union<int64, list[union<date32, list[union<>]>]>",
                    vec![0, 1],
                    vec![
                        Field::new("int64", DataType::Int64, true),
                        Field::new_list(
                            "list[union<date32, list[union<>]>]",
                            Field::new_union(
                                "union<date32, list[union<>]>",
                                vec![0, 1],
                                vec![
                                    Field::new("date32", DataType::Date32, true),
                                    Field::new_list(
                                        "list[union<>]",
                                        Field::new(
                                            "union",
                                            DataType::Union(
                                                UnionFields::empty(),
                                                UnionMode::Sparse,
                                            ),
                                            false,
                                        ),
                                        false,
                                    ),
                                ],
                                UnionMode::Dense,
                            ),
                            false,
                        ),
                    ],
                    UnionMode::Sparse,
                ),
                Field::new("struct<>", DataType::Struct(Fields::empty()), true),
                Field::new(
                    "union<>",
                    DataType::Union(UnionFields::empty(), UnionMode::Dense),
                    true,
                ),
                Field::new(
                    "union<>",
                    DataType::Union(UnionFields::empty(), UnionMode::Sparse),
                    true,
                ),
                Field::new(
                    "union<int32, utf8>",
                    DataType::Union(
                        UnionFields::try_new(
                            vec![2, 3], // non-default type ids
                            vec![
                                Field::new("int32", DataType::Int32, true),
                                Field::new("utf8", DataType::Utf8, true),
                            ],
                        )
                        .unwrap(),
                        UnionMode::Dense,
                    ),
                    true,
                ),
                #[allow(deprecated)]
                Field::new_dict(
                    "dictionary<int32, utf8>",
                    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                    true,
                    123,
                    true,
                ),
                #[allow(deprecated)]
                Field::new_dict(
                    "dictionary<uint8, uint32>",
                    DataType::Dictionary(Box::new(DataType::UInt8), Box::new(DataType::UInt32)),
                    true,
                    123,
                    true,
                ),
                Field::new("decimal<usize, usize>", DataType::Decimal128(10, 6), false),
            ],
            md,
        );

        let mut dictionary_tracker = DictionaryTracker::new(true);
        let fb = IpcSchemaEncoder::new()
            .with_dictionary_tracker(&mut dictionary_tracker)
            .schema_to_fb(&schema);

        // read back fields
        let ipc = crate::root_as_schema(fb.finished_data()).unwrap();
        let schema2 = fb_to_schema(ipc);
        assert_eq!(schema, schema2);
    }

    #[test]
    fn schema_from_bytes() {
        // Bytes of a schema generated via following python code, using pyarrow 10.0.1:
        //
        // import pyarrow as pa
        // schema = pa.schema([pa.field('field1', pa.uint32(), nullable=False)])
        // sink = pa.BufferOutputStream()
        // with pa.ipc.new_stream(sink, schema) as writer:
        //     pass
        // # stripping continuation & length prefix & suffix bytes to get only schema bytes
        // [x for x in sink.getvalue().to_pybytes()][8:-8]
        let bytes: Vec<u8> = vec![
            16, 0, 0, 0, 0, 0, 10, 0, 12, 0, 6, 0, 5, 0, 8, 0, 10, 0, 0, 0, 0, 1, 4, 0, 12, 0, 0,
            0, 8, 0, 8, 0, 0, 0, 4, 0, 8, 0, 0, 0, 4, 0, 0, 0, 1, 0, 0, 0, 20, 0, 0, 0, 16, 0, 20,
            0, 8, 0, 0, 0, 7, 0, 12, 0, 0, 0, 16, 0, 16, 0, 0, 0, 0, 0, 0, 2, 16, 0, 0, 0, 32, 0,
            0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 6, 0, 0, 0, 102, 105, 101, 108, 100, 49, 0, 0, 0, 0, 6,
            0, 8, 0, 4, 0, 6, 0, 0, 0, 32, 0, 0, 0,
        ];
        let ipc = crate::root_as_message(&bytes).unwrap();
        let schema = ipc.header_as_schema().unwrap();

        // generate same message with Rust
        let data_gen = crate::writer::IpcDataGenerator::default();
        let mut dictionary_tracker = DictionaryTracker::new(true);
        let arrow_schema = Schema::new(vec![Field::new("field1", DataType::UInt32, false)]);
        let bytes = data_gen
            .schema_to_bytes_with_dictionary_tracker(
                &arrow_schema,
                &mut dictionary_tracker,
                &crate::writer::IpcWriteOptions::default(),
            )
            .ipc_message;

        let ipc2 = crate::root_as_message(&bytes).unwrap();
        let schema2 = ipc2.header_as_schema().unwrap();

        // can't compare schema directly as it compares the underlying bytes, which can differ
        assert!(schema.custom_metadata().is_none());
        assert!(schema2.custom_metadata().is_none());
        assert_eq!(schema.endianness(), schema2.endianness());
        assert!(schema.features().is_none());
        assert!(schema2.features().is_none());
        assert_eq!(fb_to_schema(schema), fb_to_schema(schema2));

        assert_eq!(ipc.version(), ipc2.version());
        assert_eq!(ipc.header_type(), ipc2.header_type());
        assert_eq!(ipc.bodyLength(), ipc2.bodyLength());
        assert!(ipc.custom_metadata().is_none());
        assert!(ipc2.custom_metadata().is_none());
    }
}
