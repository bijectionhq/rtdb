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
use crate::{CONTINUATION_MARKER, KeyValue, Message};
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

        let fb_metadata_list =
            (!schema.metadata().is_empty()).then(|| metadata_to_fb(fbb, schema.metadata()));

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
        let arrow_field = if let Some(dictionary) = field.dictionary() {
            #[allow(deprecated)]
            Field::new_dict(
                field.name().unwrap_or_default(),
                get_data_type(field, true),
                field.nullable(),
                dictionary.id(),
                dictionary.isOrdered(),
            )
        } else {
            Field::new(
                field.name().unwrap_or_default(),
                get_data_type(field, true),
                field.nullable(),
            )
        };

        let mut metadata_map = Metadata::new();
        if let Some(list) = field.custom_metadata() {
            for kv in list {
                if let (Some(k), Some(v)) = (kv.key(), kv.value()) {
                    metadata_map.insert(k.to_string(), v.to_string());
                }
            }
        }

        arrow_field.with_metadata(metadata_map)
    }
}

/// Deserialize an ipc [crate::Schema`] from flat buffers to an arrow [Schema].
pub fn fb_to_schema(fb: crate::Schema) -> Schema {
    let mut fields: Vec<Field> = vec![];
    let c_fields = fb.fields().unwrap();
    let len = c_fields.len();
    for i in 0..len {
        let c_field: crate::Field = c_fields.get(i);
        match c_field.type_type() {
            crate::Type::Decimal if fb.endianness() == crate::Endianness::Big => {
                unimplemented!("Big Endian is not supported for Decimal!")
            }
            _ => (),
        };
        fields.push(c_field.into());
    }

    let mut metadata = Metadata::new();
    if let Some(md_fields) = fb.custom_metadata() {
        let len = md_fields.len();
        for i in 0..len {
            let kv = md_fields.get(i);
            let k_str = kv.key();
            let v_str = kv.value();
            if let Some(k) = k_str {
                if let Some(v) = v_str {
                    metadata.insert(k.to_string(), v.to_string());
                }
            }
        }
    }
    Schema::new_with_metadata(fields, metadata)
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
    let refuse = |what: &str| unknown(format_args!("states {what} for field {}", field.name().unwrap_or_default()));
    let holds = |held: bool, what: &str| if held { Ok(()) } else { Err(refuse(what)) };
    let children = field.children().map_or(0, |children| children.len());
    let count = |wanted: usize| holds(children == wanted, "a type with another number of children than it has");
    let absent = || refuse("a type without its parameters");

    if let Some(index) = field.dictionary().and_then(|dictionary| dictionary.indexType()) {
        holds(type_rules::integer(index.bitWidth()), "dictionary indices of an unknown width")?;
    }
    match field.type_type() {
        crate::Type::Null | crate::Type::Bool | crate::Type::Binary | crate::Type::BinaryView | crate::Type::LargeBinary
        | crate::Type::Utf8 | crate::Type::Utf8View | crate::Type::LargeUtf8 | crate::Type::Struct_ => {}
        crate::Type::Int => {
            holds(type_rules::integer(field.type_as_int().ok_or_else(absent)?.bitWidth()), "an integer of an unknown width")?;
        }
        crate::Type::FixedSizeBinary => {
            let width = field.type_as_fixed_size_binary().ok_or_else(absent)?.byteWidth();
            holds(type_rules::fixed_size(width), "a negative width")?;
        }
        crate::Type::FloatingPoint => {
            let precision = field.type_as_floating_point().ok_or_else(absent)?.precision();
            holds(type_rules::known(precision.0, 3), "an unknown precision")?;
        }
        crate::Type::Date => {
            holds(type_rules::known(field.type_as_date().ok_or_else(absent)?.unit().0, 2), "an unknown unit")?;
        }
        crate::Type::Time => {
            let time = field.type_as_time().ok_or_else(absent)?;
            holds(type_rules::time_of_day(time.bitWidth(), time.unit().0), "an unknown time of day")?;
        }
        crate::Type::Timestamp => {
            holds(type_rules::known(field.type_as_timestamp().ok_or_else(absent)?.unit().0, 4), "an unknown unit")?;
        }
        crate::Type::Interval => {
            holds(type_rules::known(field.type_as_interval().ok_or_else(absent)?.unit().0, 3), "an unknown unit")?;
        }
        crate::Type::Duration => {
            holds(type_rules::known(field.type_as_duration().ok_or_else(absent)?.unit().0, 4), "an unknown unit")?;
        }
        crate::Type::List | crate::Type::LargeList | crate::Type::ListView | crate::Type::LargeListView => count(1)?,
        crate::Type::FixedSizeList => {
            count(1)?;
            let size = field.type_as_fixed_size_list().ok_or_else(absent)?.listSize();
            holds(type_rules::fixed_size(size), "a negative list size")?;
        }
        crate::Type::RunEndEncoded => {
            count(2)?;
            let ends = field.children().filter(|children| !children.is_empty()).map(|children| children.get(0));
            let ends = ends.filter(|ends| ends.dictionary().is_none()).and_then(|ends| ends.type_as_int());
            holds(ends.is_some_and(|ends| type_rules::run_ends(ends.bitWidth(), ends.is_signed())), "run ends of an unknown type")?;
        }
        crate::Type::Map => {
            count(1)?;
            field.type_as_map().ok_or_else(absent)?;
            let entries = field.children().ok_or_else(absent)?.get(0);
            let pair = entries.dictionary().is_none()
                && entries.type_type() == crate::Type::Struct_
                && entries.children().is_some_and(|children| children.len() == 2);
            holds(pair, "map entries that are no pair")?;
            holds(!entries.nullable(), "nullable map entries")?;
            holds(!entries.children().ok_or_else(absent)?.get(0).nullable(), "nullable map keys")?;
        }
        crate::Type::Decimal => {
            let decimal = field.type_as_decimal().ok_or_else(absent)?;
            holds(type_rules::decimal(decimal.bitWidth(), decimal.precision(), decimal.scale()), "an unknown decimal")?;
        }
        crate::Type::Union => {
            let union = field.type_as_union().ok_or_else(absent)?;
            holds(type_rules::known(union.mode().0, 2), "an unknown union mode")?;
            let named = match union.typeIds() {
                None => type_rules::numbered_legs(children),
                Some(ids) => type_rules::leg_ids(&ids.iter().collect::<Vec<i32>>(), children),
            };
            holds(named, "union ids that do not name each leg once")?;
        }
        _ => return Err(refuse("an unknown type")),
    }
    field.children().into_iter().flatten().try_for_each(check_field)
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
    if buffer.len() < 4 {
        return Err(ArrowError::ParseError(
            "The buffer length is less than 4 and missing the continuation marker or length of buffer".to_string()
        ));
    }

    let (len, buffer) = if buffer[..4] == CONTINUATION_MARKER {
        if buffer.len() < 8 {
            return Err(ArrowError::ParseError(
                "The buffer length is less than 8 and missing the length of buffer".to_string(),
            ));
        }
        buffer[4..].split_at(4)
    } else {
        buffer.split_at(4)
    };

    let len = <i32>::from_le_bytes(len.try_into().unwrap());
    if len < 0 {
        return Err(ArrowError::ParseError(format!(
            "The encapsulated message's reported length is negative ({len})"
        )));
    }

    if buffer.len() < len as usize {
        let actual_len = buffer.len();
        return Err(ArrowError::ParseError(format!(
            "The buffer length ({actual_len}) is less than the encapsulated message's reported length ({len})"
        )));
    }

    let msg = crate::root_as_message(buffer)
        .map_err(|err| ArrowError::ParseError(format!("Unable to get root as message: {err:?}")))?;
    let ipc_schema = msg.header_as_schema().ok_or_else(|| {
        ArrowError::ParseError("Unable to convert flight info to a schema".to_string())
    })?;
    checked_schema(ipc_schema)
}

/// Get the Arrow data type from the flatbuffer Field table
pub(crate) fn get_data_type(field: crate::Field, may_be_dictionary: bool) -> DataType {
    if let Some(dictionary) = field.dictionary() {
        if may_be_dictionary {
            // RTDB: indices whose type is left out are signed 32-bit integers, as the format says.
            let index = crate::dictionary_index(
                dictionary.indexType().map(|int| (int.bitWidth(), int.is_signed())),
            );
            let index_type = match index {
                (8, true) => DataType::Int8,
                (8, false) => DataType::UInt8,
                (16, true) => DataType::Int16,
                (16, false) => DataType::UInt16,
                (32, true) => DataType::Int32,
                (32, false) => DataType::UInt32,
                (64, true) => DataType::Int64,
                (64, false) => DataType::UInt64,
                _ => panic!("Unexpected bitwidth and signed"),
            };
            return DataType::Dictionary(
                Box::new(index_type),
                Box::new(get_data_type(field, false)),
            );
        }
    }

    match field.type_type() {
        crate::Type::Null => DataType::Null,
        crate::Type::Bool => DataType::Boolean,
        crate::Type::Int => {
            let int = field.type_as_int().unwrap();
            match (int.bitWidth(), int.is_signed()) {
                (8, true) => DataType::Int8,
                (8, false) => DataType::UInt8,
                (16, true) => DataType::Int16,
                (16, false) => DataType::UInt16,
                (32, true) => DataType::Int32,
                (32, false) => DataType::UInt32,
                (64, true) => DataType::Int64,
                (64, false) => DataType::UInt64,
                z => panic!(
                    "Int type with bit width of {} and signed of {} not supported",
                    z.0, z.1
                ),
            }
        }
        crate::Type::Binary => DataType::Binary,
        crate::Type::BinaryView => DataType::BinaryView,
        crate::Type::LargeBinary => DataType::LargeBinary,
        crate::Type::Utf8 => DataType::Utf8,
        crate::Type::Utf8View => DataType::Utf8View,
        crate::Type::LargeUtf8 => DataType::LargeUtf8,
        crate::Type::FixedSizeBinary => {
            let fsb = field.type_as_fixed_size_binary().unwrap();
            DataType::FixedSizeBinary(fsb.byteWidth())
        }
        crate::Type::FloatingPoint => {
            let float = field.type_as_floating_point().unwrap();
            match float.precision() {
                crate::Precision::HALF => DataType::Float16,
                crate::Precision::SINGLE => DataType::Float32,
                crate::Precision::DOUBLE => DataType::Float64,
                z => panic!("FloatingPoint type with precision of {z:?} not supported"),
            }
        }
        crate::Type::Date => {
            let date = field.type_as_date().unwrap();
            match date.unit() {
                crate::DateUnit::DAY => DataType::Date32,
                crate::DateUnit::MILLISECOND => DataType::Date64,
                z => panic!("Date type with unit of {z:?} not supported"),
            }
        }
        crate::Type::Time => {
            let time = field.type_as_time().unwrap();
            match (time.bitWidth(), time.unit()) {
                (32, crate::TimeUnit::SECOND) => DataType::Time32(TimeUnit::Second),
                (32, crate::TimeUnit::MILLISECOND) => DataType::Time32(TimeUnit::Millisecond),
                (64, crate::TimeUnit::MICROSECOND) => DataType::Time64(TimeUnit::Microsecond),
                (64, crate::TimeUnit::NANOSECOND) => DataType::Time64(TimeUnit::Nanosecond),
                z => panic!(
                    "Time type with bit width of {} and unit of {:?} not supported",
                    z.0, z.1
                ),
            }
        }
        crate::Type::Timestamp => {
            let timestamp = field.type_as_timestamp().unwrap();
            let timezone: Option<_> = timestamp.timezone().map(|tz| tz.into());
            match timestamp.unit() {
                crate::TimeUnit::SECOND => DataType::Timestamp(TimeUnit::Second, timezone),
                crate::TimeUnit::MILLISECOND => {
                    DataType::Timestamp(TimeUnit::Millisecond, timezone)
                }
                crate::TimeUnit::MICROSECOND => {
                    DataType::Timestamp(TimeUnit::Microsecond, timezone)
                }
                crate::TimeUnit::NANOSECOND => DataType::Timestamp(TimeUnit::Nanosecond, timezone),
                z => panic!("Timestamp type with unit of {z:?} not supported"),
            }
        }
        crate::Type::Interval => {
            let interval = field.type_as_interval().unwrap();
            match interval.unit() {
                crate::IntervalUnit::YEAR_MONTH => DataType::Interval(IntervalUnit::YearMonth),
                crate::IntervalUnit::DAY_TIME => DataType::Interval(IntervalUnit::DayTime),
                crate::IntervalUnit::MONTH_DAY_NANO => {
                    DataType::Interval(IntervalUnit::MonthDayNano)
                }
                z => panic!("Interval type with unit of {z:?} unsupported"),
            }
        }
        crate::Type::Duration => {
            let duration = field.type_as_duration().unwrap();
            match duration.unit() {
                crate::TimeUnit::SECOND => DataType::Duration(TimeUnit::Second),
                crate::TimeUnit::MILLISECOND => DataType::Duration(TimeUnit::Millisecond),
                crate::TimeUnit::MICROSECOND => DataType::Duration(TimeUnit::Microsecond),
                crate::TimeUnit::NANOSECOND => DataType::Duration(TimeUnit::Nanosecond),
                z => panic!("Duration type with unit of {z:?} unsupported"),
            }
        }
        crate::Type::List => {
            let children = field.children().unwrap();
            if children.len() != 1 {
                panic!("expect a list to have one child")
            }
            DataType::List(Arc::new(children.get(0).into()))
        }
        crate::Type::LargeList => {
            let children = field.children().unwrap();
            if children.len() != 1 {
                panic!("expect a large list to have one child")
            }
            DataType::LargeList(Arc::new(children.get(0).into()))
        }
        crate::Type::ListView => {
            let children = field.children().unwrap();
            if children.len() != 1 {
                panic!("expect a listview to have one child")
            }
            DataType::ListView(Arc::new(children.get(0).into()))
        }
        crate::Type::LargeListView => {
            let children = field.children().unwrap();
            if children.len() != 1 {
                panic!("expect a large listview to have one child")
            }
            DataType::LargeListView(Arc::new(children.get(0).into()))
        }
        crate::Type::FixedSizeList => {
            let children = field.children().unwrap();
            if children.len() != 1 {
                panic!("expect a list to have one child")
            }
            let fsl = field.type_as_fixed_size_list().unwrap();
            DataType::FixedSizeList(Arc::new(children.get(0).into()), fsl.listSize())
        }
        crate::Type::Struct_ => {
            let fields = match field.children() {
                Some(children) => children.iter().map(Field::from).collect(),
                None => Fields::empty(),
            };
            DataType::Struct(fields)
        }
        crate::Type::RunEndEncoded => {
            let children = field.children().unwrap();
            if children.len() != 2 {
                panic!(
                    "RunEndEncoded type should have exactly two children. Found {}",
                    children.len()
                )
            }
            let run_ends_field = children.get(0).into();
            let values_field = children.get(1).into();
            DataType::RunEndEncoded(Arc::new(run_ends_field), Arc::new(values_field))
        }
        crate::Type::Map => {
            let map = field.type_as_map().unwrap();
            let children = field.children().unwrap();
            if children.len() != 1 {
                panic!("expect a map to have one child")
            }
            DataType::Map(Arc::new(children.get(0).into()), map.keysSorted())
        }
        crate::Type::Decimal => {
            let fsb = field.type_as_decimal().unwrap();
            let bit_width = fsb.bitWidth();
            let precision: u8 = fsb.precision().try_into().unwrap();
            let scale: i8 = fsb.scale().try_into().unwrap();
            match bit_width {
                32 => DataType::Decimal32(precision, scale),
                64 => DataType::Decimal64(precision, scale),
                128 => DataType::Decimal128(precision, scale),
                256 => DataType::Decimal256(precision, scale),
                _ => panic!("Unexpected decimal bit width {bit_width}"),
            }
        }
        crate::Type::Union => {
            let union = field.type_as_union().unwrap();

            let union_mode = match union.mode() {
                crate::UnionMode::Dense => UnionMode::Dense,
                crate::UnionMode::Sparse => UnionMode::Sparse,
                mode => panic!("Unexpected union mode: {mode:?}"),
            };

            let mut fields = vec![];
            if let Some(children) = field.children() {
                for i in 0..children.len() {
                    fields.push(Field::from(children.get(i)));
                }
            };

            let fields = match union.typeIds() {
                None => UnionFields::from_fields(fields),
                Some(ids) => UnionFields::try_new(ids.iter().map(|i| i as i8), fields)
                    .expect("invalid union field"),
            };

            DataType::Union(fields, union_mode)
        }
        t => unimplemented!("Type {:?} not supported", t),
    }
}

pub(crate) struct FBFieldType<'b> {
    pub(crate) type_type: crate::Type,
    pub(crate) type_: WIPOffset<UnionWIPOffset>,
    pub(crate) children: Option<WIPOffset<Vector<'b, ForwardsUOffset<crate::Field<'b>>>>>,
}

/// Create an IPC Field from an Arrow Field
pub(crate) fn build_field<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    dictionary_tracker: &mut Option<&mut DictionaryTracker>,
    field: &Field,
) -> WIPOffset<crate::Field<'a>> {
    // Optional custom metadata.
    let mut fb_metadata = None;
    if !field.metadata().is_empty() {
        fb_metadata = Some(metadata_to_fb(fbb, field.metadata()));
    };

    let fb_field_name = fbb.create_string(field.name().as_str());
    let field_type = get_fb_field_type(field.data_type(), dictionary_tracker, fbb);

    let fb_dictionary = if let Dictionary(index_type, _) = field.data_type() {
        match dictionary_tracker {
            Some(tracker) => Some(get_fb_dictionary(
                index_type,
                tracker.next_dict_id(),
                field
                    .dict_is_ordered()
                    .expect("All Dictionary types have `dict_is_ordered`"),
                fbb,
            )),
            None => panic!("IPC must no longer be used without dictionary tracker"),
        }
    } else {
        None
    };

    let mut field_builder = crate::FieldBuilder::new(fbb);
    field_builder.add_name(fb_field_name);
    if let Some(dictionary) = fb_dictionary {
        field_builder.add_dictionary(dictionary)
    }
    field_builder.add_type_type(field_type.type_type);
    field_builder.add_nullable(field.is_nullable());
    match field_type.children {
        None => {}
        Some(children) => field_builder.add_children(children),
    };
    field_builder.add_type_(field_type.type_);

    if let Some(fb_metadata) = fb_metadata {
        field_builder.add_custom_metadata(fb_metadata);
    }

    field_builder.finish()
}

/// Get the IPC type of a data type
pub(crate) fn get_fb_field_type<'a>(
    data_type: &DataType,
    dictionary_tracker: &mut Option<&mut DictionaryTracker>,
    fbb: &mut FlatBufferBuilder<'a>,
) -> FBFieldType<'a> {
    // some IPC implementations expect an empty list for child data, instead of a null value.
    // An empty field list is thus returned for primitive types
    let empty_fields: Vec<WIPOffset<crate::Field>> = vec![];
    match data_type {
        Null => FBFieldType {
            type_type: crate::Type::Null,
            type_: crate::NullBuilder::new(fbb).finish().as_union_value(),
            children: Some(fbb.create_vector(&empty_fields[..])),
        },
        Boolean => FBFieldType {
            type_type: crate::Type::Bool,
            type_: crate::BoolBuilder::new(fbb).finish().as_union_value(),
            children: Some(fbb.create_vector(&empty_fields[..])),
        },
        UInt8 | UInt16 | UInt32 | UInt64 => {
            let children = fbb.create_vector(&empty_fields[..]);
            let mut builder = crate::IntBuilder::new(fbb);
            builder.add_is_signed(false);
            match data_type {
                UInt8 => builder.add_bitWidth(8),
                UInt16 => builder.add_bitWidth(16),
                UInt32 => builder.add_bitWidth(32),
                UInt64 => builder.add_bitWidth(64),
                _ => {}
            };
            FBFieldType {
                type_type: crate::Type::Int,
                type_: builder.finish().as_union_value(),
                children: Some(children),
            }
        }
        Int8 | Int16 | Int32 | Int64 => {
            let children = fbb.create_vector(&empty_fields[..]);
            let mut builder = crate::IntBuilder::new(fbb);
            builder.add_is_signed(true);
            match data_type {
                Int8 => builder.add_bitWidth(8),
                Int16 => builder.add_bitWidth(16),
                Int32 => builder.add_bitWidth(32),
                Int64 => builder.add_bitWidth(64),
                _ => {}
            };
            FBFieldType {
                type_type: crate::Type::Int,
                type_: builder.finish().as_union_value(),
                children: Some(children),
            }
        }
        Float16 | Float32 | Float64 => {
            let children = fbb.create_vector(&empty_fields[..]);
            let mut builder = crate::FloatingPointBuilder::new(fbb);
            match data_type {
                Float16 => builder.add_precision(crate::Precision::HALF),
                Float32 => builder.add_precision(crate::Precision::SINGLE),
                Float64 => builder.add_precision(crate::Precision::DOUBLE),
                _ => {}
            };
            FBFieldType {
                type_type: crate::Type::FloatingPoint,
                type_: builder.finish().as_union_value(),
                children: Some(children),
            }
        }
        Binary => FBFieldType {
            type_type: crate::Type::Binary,
            type_: crate::BinaryBuilder::new(fbb).finish().as_union_value(),
            children: Some(fbb.create_vector(&empty_fields[..])),
        },
        LargeBinary => FBFieldType {
            type_type: crate::Type::LargeBinary,
            type_: crate::LargeBinaryBuilder::new(fbb)
                .finish()
                .as_union_value(),
            children: Some(fbb.create_vector(&empty_fields[..])),
        },
        BinaryView => FBFieldType {
            type_type: crate::Type::BinaryView,
            type_: crate::BinaryViewBuilder::new(fbb).finish().as_union_value(),
            children: Some(fbb.create_vector(&empty_fields[..])),
        },
        Utf8View => FBFieldType {
            type_type: crate::Type::Utf8View,
            type_: crate::Utf8ViewBuilder::new(fbb).finish().as_union_value(),
            children: Some(fbb.create_vector(&empty_fields[..])),
        },
        Utf8 => FBFieldType {
            type_type: crate::Type::Utf8,
            type_: crate::Utf8Builder::new(fbb).finish().as_union_value(),
            children: Some(fbb.create_vector(&empty_fields[..])),
        },
        LargeUtf8 => FBFieldType {
            type_type: crate::Type::LargeUtf8,
            type_: crate::LargeUtf8Builder::new(fbb).finish().as_union_value(),
            children: Some(fbb.create_vector(&empty_fields[..])),
        },
        FixedSizeBinary(len) => {
            let mut builder = crate::FixedSizeBinaryBuilder::new(fbb);
            builder.add_byteWidth(*len);
            FBFieldType {
                type_type: crate::Type::FixedSizeBinary,
                type_: builder.finish().as_union_value(),
                children: Some(fbb.create_vector(&empty_fields[..])),
            }
        }
        Date32 => {
            let mut builder = crate::DateBuilder::new(fbb);
            builder.add_unit(crate::DateUnit::DAY);
            FBFieldType {
                type_type: crate::Type::Date,
                type_: builder.finish().as_union_value(),
                children: Some(fbb.create_vector(&empty_fields[..])),
            }
        }
        Date64 => {
            let mut builder = crate::DateBuilder::new(fbb);
            builder.add_unit(crate::DateUnit::MILLISECOND);
            FBFieldType {
                type_type: crate::Type::Date,
                type_: builder.finish().as_union_value(),
                children: Some(fbb.create_vector(&empty_fields[..])),
            }
        }
        Time32(unit) | Time64(unit) => {
            let mut builder = crate::TimeBuilder::new(fbb);
            match unit {
                TimeUnit::Second => {
                    builder.add_bitWidth(32);
                    builder.add_unit(crate::TimeUnit::SECOND);
                }
                TimeUnit::Millisecond => {
                    builder.add_bitWidth(32);
                    builder.add_unit(crate::TimeUnit::MILLISECOND);
                }
                TimeUnit::Microsecond => {
                    builder.add_bitWidth(64);
                    builder.add_unit(crate::TimeUnit::MICROSECOND);
                }
                TimeUnit::Nanosecond => {
                    builder.add_bitWidth(64);
                    builder.add_unit(crate::TimeUnit::NANOSECOND);
                }
            }
            FBFieldType {
                type_type: crate::Type::Time,
                type_: builder.finish().as_union_value(),
                children: Some(fbb.create_vector(&empty_fields[..])),
            }
        }
        Timestamp(unit, tz) => {
            let tz = tz.as_deref().unwrap_or_default();
            let tz_str = fbb.create_string(tz);
            let mut builder = crate::TimestampBuilder::new(fbb);
            let time_unit = match unit {
                TimeUnit::Second => crate::TimeUnit::SECOND,
                TimeUnit::Millisecond => crate::TimeUnit::MILLISECOND,
                TimeUnit::Microsecond => crate::TimeUnit::MICROSECOND,
                TimeUnit::Nanosecond => crate::TimeUnit::NANOSECOND,
            };
            builder.add_unit(time_unit);
            if !tz.is_empty() {
                builder.add_timezone(tz_str);
            }
            FBFieldType {
                type_type: crate::Type::Timestamp,
                type_: builder.finish().as_union_value(),
                children: Some(fbb.create_vector(&empty_fields[..])),
            }
        }
        Interval(unit) => {
            let mut builder = crate::IntervalBuilder::new(fbb);
            let interval_unit = match unit {
                IntervalUnit::YearMonth => crate::IntervalUnit::YEAR_MONTH,
                IntervalUnit::DayTime => crate::IntervalUnit::DAY_TIME,
                IntervalUnit::MonthDayNano => crate::IntervalUnit::MONTH_DAY_NANO,
            };
            builder.add_unit(interval_unit);
            FBFieldType {
                type_type: crate::Type::Interval,
                type_: builder.finish().as_union_value(),
                children: Some(fbb.create_vector(&empty_fields[..])),
            }
        }
        Duration(unit) => {
            let mut builder = crate::DurationBuilder::new(fbb);
            let time_unit = match unit {
                TimeUnit::Second => crate::TimeUnit::SECOND,
                TimeUnit::Millisecond => crate::TimeUnit::MILLISECOND,
                TimeUnit::Microsecond => crate::TimeUnit::MICROSECOND,
                TimeUnit::Nanosecond => crate::TimeUnit::NANOSECOND,
            };
            builder.add_unit(time_unit);
            FBFieldType {
                type_type: crate::Type::Duration,
                type_: builder.finish().as_union_value(),
                children: Some(fbb.create_vector(&empty_fields[..])),
            }
        }
        List(list_type) => {
            let child = build_field(fbb, dictionary_tracker, list_type);
            FBFieldType {
                type_type: crate::Type::List,
                type_: crate::ListBuilder::new(fbb).finish().as_union_value(),
                children: Some(fbb.create_vector(&[child])),
            }
        }
        ListView(list_type) => {
            let child = build_field(fbb, dictionary_tracker, list_type);
            FBFieldType {
                type_type: crate::Type::ListView,
                type_: crate::ListViewBuilder::new(fbb).finish().as_union_value(),
                children: Some(fbb.create_vector(&[child])),
            }
        }
        LargeListView(list_type) => {
            let child = build_field(fbb, dictionary_tracker, list_type);
            FBFieldType {
                type_type: crate::Type::LargeListView,
                type_: crate::LargeListViewBuilder::new(fbb)
                    .finish()
                    .as_union_value(),
                children: Some(fbb.create_vector(&[child])),
            }
        }
        LargeList(list_type) => {
            let child = build_field(fbb, dictionary_tracker, list_type);
            FBFieldType {
                type_type: crate::Type::LargeList,
                type_: crate::LargeListBuilder::new(fbb).finish().as_union_value(),
                children: Some(fbb.create_vector(&[child])),
            }
        }
        FixedSizeList(list_type, len) => {
            let child = build_field(fbb, dictionary_tracker, list_type);
            let mut builder = crate::FixedSizeListBuilder::new(fbb);
            builder.add_listSize(*len);
            FBFieldType {
                type_type: crate::Type::FixedSizeList,
                type_: builder.finish().as_union_value(),
                children: Some(fbb.create_vector(&[child])),
            }
        }
        Struct(fields) => {
            // struct's fields are children
            let mut children = vec![];
            for field in fields {
                children.push(build_field(fbb, dictionary_tracker, field));
            }
            FBFieldType {
                type_type: crate::Type::Struct_,
                type_: crate::Struct_Builder::new(fbb).finish().as_union_value(),
                children: Some(fbb.create_vector(&children[..])),
            }
        }
        RunEndEncoded(run_ends, values) => {
            let run_ends_field = build_field(fbb, dictionary_tracker, run_ends);
            let values_field = build_field(fbb, dictionary_tracker, values);
            let children = [run_ends_field, values_field];
            FBFieldType {
                type_type: crate::Type::RunEndEncoded,
                type_: crate::RunEndEncodedBuilder::new(fbb)
                    .finish()
                    .as_union_value(),
                children: Some(fbb.create_vector(&children[..])),
            }
        }
        Map(map_field, keys_sorted) => {
            let child = build_field(fbb, dictionary_tracker, map_field);
            let mut field_type = crate::MapBuilder::new(fbb);
            field_type.add_keysSorted(*keys_sorted);
            FBFieldType {
                type_type: crate::Type::Map,
                type_: field_type.finish().as_union_value(),
                children: Some(fbb.create_vector(&[child])),
            }
        }
        Dictionary(_, value_type) => {
            // In this library, the dictionary "type" is a logical construct. Here we
            // pass through to the value type, as we've already captured the index
            // type in the DictionaryEncoding metadata in the parent field
            get_fb_field_type(value_type, dictionary_tracker, fbb)
        }
        Decimal32(precision, scale) => {
            let mut builder = crate::DecimalBuilder::new(fbb);
            builder.add_precision(*precision as i32);
            builder.add_scale(*scale as i32);
            builder.add_bitWidth(32);
            FBFieldType {
                type_type: crate::Type::Decimal,
                type_: builder.finish().as_union_value(),
                children: Some(fbb.create_vector(&empty_fields[..])),
            }
        }
        Decimal64(precision, scale) => {
            let mut builder = crate::DecimalBuilder::new(fbb);
            builder.add_precision(*precision as i32);
            builder.add_scale(*scale as i32);
            builder.add_bitWidth(64);
            FBFieldType {
                type_type: crate::Type::Decimal,
                type_: builder.finish().as_union_value(),
                children: Some(fbb.create_vector(&empty_fields[..])),
            }
        }
        Decimal128(precision, scale) => {
            let mut builder = crate::DecimalBuilder::new(fbb);
            builder.add_precision(*precision as i32);
            builder.add_scale(*scale as i32);
            builder.add_bitWidth(128);
            FBFieldType {
                type_type: crate::Type::Decimal,
                type_: builder.finish().as_union_value(),
                children: Some(fbb.create_vector(&empty_fields[..])),
            }
        }
        Decimal256(precision, scale) => {
            let mut builder = crate::DecimalBuilder::new(fbb);
            builder.add_precision(*precision as i32);
            builder.add_scale(*scale as i32);
            builder.add_bitWidth(256);
            FBFieldType {
                type_type: crate::Type::Decimal,
                type_: builder.finish().as_union_value(),
                children: Some(fbb.create_vector(&empty_fields[..])),
            }
        }
        Union(fields, mode) => {
            let mut children = vec![];
            for (_, field) in fields.iter() {
                children.push(build_field(fbb, dictionary_tracker, field));
            }

            let union_mode = match mode {
                UnionMode::Sparse => crate::UnionMode::Sparse,
                UnionMode::Dense => crate::UnionMode::Dense,
            };

            let fbb_type_ids =
                fbb.create_vector(&fields.iter().map(|(t, _)| t as i32).collect::<Vec<_>>());
            let mut builder = crate::UnionBuilder::new(fbb);
            builder.add_mode(union_mode);
            builder.add_typeIds(fbb_type_ids);

            FBFieldType {
                type_type: crate::Type::Union,
                type_: builder.finish().as_union_value(),
                children: Some(fbb.create_vector(&children[..])),
            }
        }
    }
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

    match *index_type {
        Int8 | Int16 | Int32 | Int64 => index_builder.add_is_signed(true),
        UInt8 | UInt16 | UInt32 | UInt64 => index_builder.add_is_signed(false),
        _ => {}
    }

    match *index_type {
        Int8 | UInt8 => index_builder.add_bitWidth(8),
        Int16 | UInt16 => index_builder.add_bitWidth(16),
        Int32 | UInt32 => index_builder.add_bitWidth(32),
        Int64 | UInt64 => index_builder.add_bitWidth(64),
        _ => {}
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
