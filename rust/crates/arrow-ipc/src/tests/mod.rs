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

/*!
This module contains cross-functional tests for various ipc components. Some
tests rely on functionality that is not public and so they're placed here rather
than in integration tests or unit tests for a specific module.
*/
mod delta_dictionary;

#[test]
fn ipc_fixed_structs_preserve_little_endian_layout_and_padding() {
    let first = 0x0102_0304_0506_0708_i64;
    let last = -2_i64;
    let block = crate::Block::new(first, -3, last);
    assert_eq!(&block.0[..8], &first.to_le_bytes());
    assert_eq!(&block.0[8..12], &(-3_i32).to_le_bytes());
    assert_eq!(&block.0[12..16], &[0; 4]);
    assert_eq!(&block.0[16..], &last.to_le_bytes());
    assert_eq!((block.offset(), block.metaDataLength(), block.bodyLength()), (first, -3, last));

    let node = crate::FieldNode::new(first, last);
    let buffer = crate::Buffer::new(first, last);
    assert_eq!(&node.0[..8], &first.to_le_bytes());
    assert_eq!(&node.0[8..], &last.to_le_bytes());
    assert_eq!(buffer.0, node.0);
    assert_eq!((node.length(), node.null_count()), (first, last));
    assert_eq!((buffer.offset(), buffer.length()), (first, last));
}

#[test]
fn fixed_struct_vectors_borrow_each_verified_element_at_its_wire_stride() {
    fn check<T>(items: [T; 2])
    where
        T: flatbuffers::Push<Output = T>
            + flatbuffers::SimpleToVerifyInSlice
            + for<'a> flatbuffers::Follow<'a, Inner = &'a T>
            + std::fmt::Debug
            + PartialEq
            + 'static,
    {
        let mut builder = flatbuffers::FlatBufferBuilder::new();
        let vector = builder.create_vector(&items);
        builder.finish(vector, None);
        let bytes = builder.finished_data();
        let decoded = flatbuffers::root::<flatbuffers::Vector<'_, T>>(bytes).unwrap();
        assert_eq!(decoded.get(0), &items[0]);
        assert_eq!(decoded.get(1), &items[1]);
        assert_eq!(std::ptr::from_ref(decoded.get(1)).cast::<u8>(), decoded.bytes()[size_of::<T>()..].as_ptr());
        assert!(flatbuffers::root::<flatbuffers::Vector<'_, T>>(&bytes[..bytes.len() - 1]).is_err());
    }

    check([crate::Block::new(0, 8, 24), crate::Block::new(32, 16, 48)]);
    check([crate::FieldNode::new(8, 0), crate::FieldNode::new(12, 3)]);
    check([crate::Buffer::new(0, 8), crate::Buffer::new(8, 32)]);
}

#[test]
fn string_slots_preserve_empty_absent_and_embedded_nul_values() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let key = builder.create_string("温度\0°C");
    let value = builder.create_string("");
    let pair = crate::KeyValue::create(
        &mut builder,
        &crate::KeyValueArgs { key: Some(key), value: Some(value) },
    );
    builder.finish(pair, None);
    let bytes = builder.finished_data();
    let decoded = flatbuffers::root::<crate::KeyValue>(bytes).unwrap();
    let key = decoded.key().unwrap();
    assert_eq!(key, "温度\0°C");
    assert_eq!(decoded.value(), Some(""));
    let start = bytes.windows(key.len()).position(|w| w == key.as_bytes()).unwrap();
    assert_eq!(key.as_ptr(), bytes[start..].as_ptr());

    let mut malformed = bytes.to_vec();
    malformed[start] = 0xff;
    assert!(flatbuffers::root::<crate::KeyValue>(&malformed).is_err());

    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let dim = crate::TensorDim::create(&mut builder, &Default::default());
    builder.finish(dim, None);
    let decoded = flatbuffers::root::<crate::TensorDim>(builder.finished_data()).unwrap();
    assert_eq!(decoded.name(), None);
}

#[test]
fn field_and_timestamp_strings_use_their_own_relative_offsets() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let name = builder.create_string("event_time");
    let timezone = builder.create_string("Europe/Paris");
    let timestamp = crate::Timestamp::create(
        &mut builder,
        &crate::TimestampArgs { timezone: Some(timezone), ..Default::default() },
    );
    let field = crate::Field::create(
        &mut builder,
        &crate::FieldArgs {
            name: Some(name),
            type_type: crate::Type::Timestamp,
            type_: Some(timestamp.as_union_value()),
            ..Default::default()
        },
    );
    builder.finish(field, None);
    let decoded = flatbuffers::root::<crate::Field>(builder.finished_data()).unwrap();
    assert_eq!(decoded.name(), Some("event_time"));
    assert_eq!(decoded.type_as_timestamp().unwrap().timezone(), Some("Europe/Paris"));
}

#[test]
fn scalar_slots_preserve_signed_values_and_unknown_enum_codes() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let args = crate::DictionaryEncodingArgs {
        id: -0x0102_0304_0506_0708,
        dictionaryKind: crate::DictionaryKind(-0x1234),
        ..Default::default()
    };
    let encoding = crate::DictionaryEncoding::create(&mut builder, &args);
    builder.finish(encoding, None);
    let decoded = flatbuffers::root::<crate::DictionaryEncoding>(builder.finished_data()).unwrap();
    assert_eq!(decoded.id(), args.id);
    assert_eq!(decoded.dictionaryKind(), args.dictionaryKind);
    assert!(!decoded.isOrdered());

    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let args = crate::BodyCompressionArgs {
        codec: crate::CompressionType(-7),
        ..Default::default()
    };
    let compression = crate::BodyCompression::create(&mut builder, &args);
    builder.finish(compression, None);
    let decoded = flatbuffers::root::<crate::BodyCompression>(builder.finished_data()).unwrap();
    assert_eq!(decoded.codec(), args.codec);
    assert_eq!(decoded.method(), crate::BodyCompressionMethod::BUFFER);
}

#[test]
fn message_enum_slots_preserve_wire_bytes_and_require_a_paired_header() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let header = crate::Schema::create(&mut builder, &Default::default());
    let args = crate::MessageArgs {
        version: crate::MetadataVersion(0x1234),
        header_type: crate::MessageHeader(0xfe),
        header: Some(header.as_union_value()),
        ..Default::default()
    };
    let message = crate::Message::create(&mut builder, &args);
    builder.finish(message, None);
    let bytes = builder.finished_data();
    let decoded = crate::root_as_message(bytes).unwrap();
    let table = decoded.table();
    let slot = |field| table.loc() + usize::from(table.vtable().get(field));
    let version = slot(crate::Message::VT_VERSION);
    assert_eq!(&bytes[version..version + 2], &[0x34, 0x12]);
    assert_eq!(bytes[slot(crate::Message::VT_HEADER_TYPE)], 0xfe);
    assert_eq!(decoded.version(), args.version);
    assert_eq!(decoded.header_type(), args.header_type);

    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let args = crate::MessageArgs { header_type: crate::MessageHeader::Schema, ..Default::default() };
    let message = crate::Message::create(&mut builder, &args);
    builder.finish(message, None);
    assert!(crate::root_as_message(builder.finished_data()).is_err());
}

#[test]
fn scalar_slots_select_the_union_and_default_only_the_omitted_width() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let decimal = crate::Decimal::create(
        &mut builder,
        &crate::DecimalArgs { precision: 20, scale: -3, ..Default::default() },
    );
    let field = crate::Field::create(
        &mut builder,
        &crate::FieldArgs {
            nullable: true,
            type_type: crate::Type::Decimal,
            type_: Some(decimal.as_union_value()),
            ..Default::default()
        },
    );
    builder.finish(field, None);
    let decoded = flatbuffers::root::<crate::Field>(builder.finished_data()).unwrap();
    assert!(decoded.nullable());
    assert_eq!(decoded.type_type(), crate::Type::Decimal);
    let decimal = decoded.type_as_decimal().unwrap();
    assert_eq!((decimal.precision(), decimal.scale(), decimal.bitWidth()), (20, -3, 128));
}
