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
fn message_roots_verify_the_relative_offset_and_honor_table_limits() {
    type Reader = for<'a> fn(&flatbuffers::VerifierOptions, &'a [u8])
        -> Result<crate::Message<'a>, flatbuffers::InvalidFlatbuffer>;

    let limits = flatbuffers::VerifierOptions { max_tables: 0, ..Default::default() };
    for prefixed in [false, true] {
        let mut builder = flatbuffers::FlatBufferBuilder::new();
        let message = crate::Message::create(
            &mut builder,
            &crate::MessageArgs { bodyLength: 64, ..Default::default() },
        );
        let (word, read): (usize, Reader) = if prefixed {
            builder.finish_size_prefixed(message, None);
            (flatbuffers::SIZE_SIZEPREFIX, crate::size_prefixed_root_as_message_with_opts)
        } else {
            builder.finish(message, None);
            (0, crate::root_as_message_with_opts)
        };
        let bytes = builder.finished_data();
        let opts = flatbuffers::VerifierOptions::default();
        let decoded = read(&opts, bytes).unwrap();
        assert_eq!(decoded.bodyLength(), 64);
        let offset = u32::from_le_bytes(bytes[word..word + 4].try_into().unwrap());
        assert_eq!(decoded.table().loc(), word + offset as usize);
        assert!(matches!(read(&limits, bytes), Err(flatbuffers::InvalidFlatbuffer::TooManyTables)));
        assert!(read(&opts, &bytes[..word + 3]).is_err());
        let mut malformed = bytes.to_vec();
        malformed[word..word + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(read(&opts, &malformed).is_err());
    }
}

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
fn block_vector_aligns_after_a_scalar_and_preserves_every_wire_byte() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    builder.push(42_u32);
    let mut first = crate::Block::new(0x0102_0304_0506_0708, -3, 24);
    first.0[12..16].copy_from_slice(&[1, 2, 3, 4]);
    let second = crate::Block::new(32, 16, 48);
    let vector = crate::create_struct_vector(&mut builder, &[first, second]);
    builder.finish(vector, None);
    let bytes = builder.finished_data();
    let prefix = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    let start = prefix + 4;
    assert_eq!(start % 8, 0);
    assert_eq!(&bytes[prefix..start], &2_u32.to_le_bytes());
    assert_eq!(&bytes[start..start + 24], &first.0);
    assert_eq!(&bytes[start + 24..start + 48], &second.0);
    assert_eq!(&bytes[start + 48..], &[0, 0, 0, 0, 42, 0, 0, 0]);
}

#[test]
fn fixed_struct_vectors_borrow_each_verified_element_at_its_wire_stride() {
    fn check<T>(items: [T; 2])
    where
        T: crate::fixed::FixedStruct
            + flatbuffers::SimpleToVerifyInSlice
            + zerocopy::FromBytes
            + zerocopy::KnownLayout
            + zerocopy::Immutable
            + zerocopy::Unaligned
            + std::fmt::Debug
            + PartialEq
            + 'static,
    {
        let mut builder = flatbuffers::FlatBufferBuilder::new();
        let vector = crate::create_struct_vector(&mut builder, &items);
        builder.finish(vector, None);
        let bytes = builder.finished_data();
        let mut storage = vec![0u8; bytes.len() + 1];
        let start = 1 - (storage.as_ptr().addr() & 1);
        let shifted = &mut storage[start..start + bytes.len()];
        shifted.copy_from_slice(bytes);
        assert_eq!(shifted.as_ptr().addr() & 1, 1);
        for bytes in [bytes, &*shifted] {
            use crate::r#gen::StructVector;
            use flatbuffers::{ForwardsUOffset, Vector, Verifiable, Verifier, VerifierOptions};
            let verify = |input: &[u8]| {
                let opts = VerifierOptions::default();
                let mut verifier = Verifier::new(&opts, input);
                ForwardsUOffset::<Vector<'_, T>>::run_verifier(&mut verifier, 0)
            };
            verify(bytes).unwrap();
            let decoded = StructVector::<T>::from_offset(bytes).unwrap();
            assert_eq!(decoded.len(), 2);
            assert!(decoded.iter().eq(items.iter()));
            assert_eq!(decoded.get(0), &items[0]);
            assert_eq!(decoded.get(1), &items[1]);
            let payload = &bytes[bytes.len() - std::mem::size_of_val(&items)..];
            assert_eq!(std::ptr::from_ref(decoded.get(0)).cast::<u8>(), payload.as_ptr());
            assert_eq!(std::ptr::from_ref(decoded.get(1)).cast::<u8>(), payload[size_of::<T>()..].as_ptr());
            let truncated = &bytes[..bytes.len() - 1];
            assert!(verify(truncated).is_err());
            assert!(StructVector::<T>::from_offset(truncated).is_none());
        }
    }

    check([crate::Block::new(0, 8, 24), crate::Block::new(32, 16, 48)]);
    check([crate::FieldNode::new(8, 0), crate::FieldNode::new(12, 3)]);
    check([crate::Buffer::new(0, 8), crate::Buffer::new(8, 32)]);
}

#[test]
fn struct_vector_bounds_the_declared_prefix_before_borrowing() {
    use crate::r#gen::StructVector;
    let mut bytes = vec![4, 0, 0, 0, 1, 0, 0, 0];
    bytes.extend_from_slice(&crate::Buffer::new(8, 24).0);
    bytes.extend_from_slice(&crate::Buffer::new(32, 16).0);
    let vector = StructVector::<crate::Buffer>::from_offset(&bytes).unwrap();
    assert_eq!(vector.len(), 1);
    assert_eq!(vector.get(0), &crate::Buffer::new(8, 24));
    bytes[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(StructVector::<crate::Buffer>::from_offset(&bytes).is_none());
    bytes[..4].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(StructVector::<crate::Buffer>::from_offset(&bytes).is_none());
}

#[test]
fn footer_vector_slots_distinguish_empty_and_populated_blocks() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let blocks = [crate::Block::new(0, 8, 24), crate::Block::new(32, 16, 48)];
    let batches = crate::create_struct_vector(&mut builder, &blocks);
    let dictionaries = crate::create_struct_vector::<crate::Block>(&mut builder, &[]);
    let footer = crate::Footer::create(&mut builder, &crate::FooterArgs {
        dictionaries: Some(dictionaries),
        recordBatches: Some(batches),
        ..Default::default()
    });
    builder.finish_size_prefixed(footer, None);

    let bytes = builder.finished_data();
    let footer = crate::size_prefixed_root_as_footer(bytes).unwrap();
    assert!(footer.schema().is_none());
    assert!(footer.dictionaries().unwrap().is_empty());
    let batches = footer.recordBatches().unwrap();
    assert!(batches.iter().eq(blocks.iter()));
    assert!(bytes.as_ptr_range().contains(&batches.get(1).0.as_ptr()));
    assert!(crate::size_prefixed_root_as_footer(&bytes[..bytes.len() - 1]).is_err());
}

#[test]
fn footer_schema_borrows_shared_fields_and_verifies_each_vector_offset() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let name = builder.create_string("leaf");
    let leaf = crate::Field::create(&mut builder, &crate::FieldArgs {
        name: Some(name),
        ..Default::default()
    });
    let unnamed = crate::Field::create(&mut builder, &Default::default());
    let children = builder.create_vector(&[unnamed, leaf]);
    let parent = crate::Field::create(&mut builder, &crate::FieldArgs {
        children: Some(children),
        ..Default::default()
    });
    let fields = builder.create_vector(&[parent, leaf]);
    let schema = crate::Schema::create(&mut builder, &crate::SchemaArgs {
        fields: Some(fields),
        ..Default::default()
    });
    let footer = crate::Footer::create(&mut builder, &crate::FooterArgs {
        schema: Some(schema),
        ..Default::default()
    });
    builder.finish(footer, None);

    let bytes = builder.finished_data();
    let decoded = crate::root_as_footer(bytes).unwrap().schema().unwrap();
    assert!(std::ptr::eq(decoded.table().buf(), bytes));
    let columns = decoded.fields().unwrap();
    assert_eq!(columns.len(), 2);
    let nested = columns.get(0).children().unwrap();
    assert!(nested.iter().map(|field| field.name()).eq([None, Some("leaf")]));
    assert!(columns.get(1).children().is_none());
    assert!(std::ptr::eq(nested.get(1).name().unwrap(), columns.get(1).name().unwrap()));

    for offset in [fields.value(), children.value()] {
        let second = bytes.len() - offset as usize + 8;
        let mut malformed = bytes.to_vec();
        malformed[second..second + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(crate::root_as_footer(&malformed).is_err());
    }
}

#[test]
fn batch_vector_slots_preserve_absent_buffers_and_borrow_nodes() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let nodes = crate::create_struct_vector(&mut builder, &[crate::FieldNode::new(12, 3)]);
    let batch = crate::RecordBatch::create(&mut builder, &crate::RecordBatchArgs {
        nodes: Some(nodes),
        ..Default::default()
    });
    builder.finish(batch, None);

    let bytes = builder.finished_data();
    let batch = crate::root_as_record_batch(bytes).unwrap();
    assert!(batch.compression().is_none());
    assert!(batch.buffers().is_none());
    assert!(batch.variadicBufferCounts().is_none());
    let node = batch.nodes().unwrap().get(0);
    assert_eq!((node.length(), node.null_count()), (12, 3));
    assert!(bytes.as_ptr_range().contains(&node.0.as_ptr()));
}

#[test]
fn dictionary_data_borrows_batch_vectors_and_rejects_a_broken_child_table() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let nodes = crate::create_struct_vector(&mut builder, &[crate::FieldNode::new(12, 3)]);
    let buffers = crate::create_struct_vector(&mut builder, &[crate::Buffer::new(8, 24)]);
    let counts = builder.create_vector(&[2_i64]);
    let batch = crate::RecordBatch::create(&mut builder, &crate::RecordBatchArgs {
        length: 12,
        nodes: Some(nodes),
        buffers: Some(buffers),
        variadicBufferCounts: Some(counts),
        ..Default::default()
    });
    let dictionary = crate::DictionaryBatch::create(&mut builder, &crate::DictionaryBatchArgs {
        id: -7,
        data: Some(batch),
        isDelta: true,
    });
    let message = crate::Message::create(&mut builder, &crate::MessageArgs {
        header_type: crate::MessageHeader::DictionaryBatch,
        header: Some(dictionary.as_union_value()),
        ..Default::default()
    });
    builder.finish(message, None);

    let bytes = builder.finished_data();
    let message = crate::root_as_message(bytes).unwrap();
    assert!(message.header_as_record_batch().is_none());
    let dictionary = message.header_as_dictionary_batch().unwrap();
    assert_eq!(dictionary.id(), -7);
    assert!(dictionary.isDelta());
    let data = dictionary.data().unwrap();
    assert_eq!(data.length(), 12);
    let node = data.nodes().unwrap().get(0);
    assert_eq!(node.null_count(), 3);
    assert!(bytes.as_ptr_range().contains(&node.0.as_ptr()));
    assert_eq!(data.buffers().unwrap().get(0), &crate::Buffer::new(8, 24));
    assert_eq!(data.variadicBufferCounts().unwrap().get(0), 2);

    let mut malformed = bytes.to_vec();
    let table = bytes.len() - batch.value() as usize;
    malformed[table..table + 4].copy_from_slice(&i32::MAX.to_le_bytes());
    assert!(crate::root_as_message(&malformed).is_err());
}

#[test]
fn dictionary_without_data_keeps_the_batch_absent() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let dictionary = crate::DictionaryBatch::create(&mut builder, &Default::default());
    let message = crate::Message::create(&mut builder, &crate::MessageArgs {
        header_type: crate::MessageHeader::DictionaryBatch,
        header: Some(dictionary.as_union_value()),
        ..Default::default()
    });
    builder.finish(message, None);
    let message = crate::root_as_message(builder.finished_data()).unwrap();
    let dictionary = message.header_as_dictionary_batch().unwrap();
    assert_eq!(dictionary.id(), 0);
    assert!(!dictionary.isDelta());
    assert!(dictionary.data().is_none());
}

#[test]
fn feature_vector_borrows_wire_words_and_preserves_unknown_codes() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let codes = [crate::Feature::COMPRESSED_BODY.0, -0x0102_0304_0506_0708];
    let features = builder.create_vector(&codes);
    let schema = crate::Schema::create(&mut builder, &crate::SchemaArgs {
        features: Some(features),
        ..Default::default()
    });
    builder.finish_size_prefixed(schema, None);

    let bytes = builder.finished_data();
    let schema = crate::size_prefixed_root_as_schema(bytes).unwrap();
    let features = schema.features().unwrap();
    assert!(features.iter().eq(codes.map(crate::Feature)));
    assert_eq!(features.get(1).variant_name(), None);
    assert_eq!(&features.bytes()[8..], &codes[1].to_le_bytes());
    assert!(bytes.as_ptr_range().contains(&features.bytes().as_ptr()));
    assert!(crate::size_prefixed_root_as_schema(&bytes[..bytes.len() - 1]).is_err());
}

#[test]
fn variadic_counts_preserve_empty_and_signed_vectors() {
    for values in [&[][..], &[0_i64, i64::MAX, i64::MIN][..]] {
        let mut builder = flatbuffers::FlatBufferBuilder::new();
        let counts = builder.create_vector(values);
        let batch = crate::RecordBatch::create(&mut builder, &crate::RecordBatchArgs {
            variadicBufferCounts: Some(counts),
            ..Default::default()
        });
        builder.finish(batch, None);
        let batch = crate::root_as_record_batch(builder.finished_data()).unwrap();
        let counts = batch.variadicBufferCounts().unwrap();
        assert_eq!(counts.len(), values.len());
        assert_eq!(counts.is_empty(), values.is_empty());
        assert!(counts.into_iter().eq(values.iter().copied()));
    }
}

#[test]
fn tensor_strides_borrow_the_declared_words() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let dim = crate::TensorDim::create(&mut builder, &crate::TensorDimArgs { size: 2, name: None });
    let name = builder.create_string("column");
    let column = crate::TensorDim::create(&mut builder, &crate::TensorDimArgs { size: 2, name: Some(name) });
    let shape = builder.create_vector(&[dim, column]);
    let int = crate::Int::create(&mut builder, &crate::IntArgs { bitWidth: 32, is_signed: true });
    let strides = builder.create_vector(&[8_i64, 4]);
    let data = crate::Buffer::new(0, 16);
    let tensor = crate::Tensor::create(&mut builder, &crate::TensorArgs {
        type_type: crate::Type::Int,
        type_: Some(int.as_union_value()),
        shape: Some(shape),
        strides: Some(strides),
        data: Some(&data),
    });
    builder.finish(tensor, None);
    let tensor = crate::root_as_tensor(builder.finished_data()).unwrap();
    assert_eq!(tensor.data(), &data);
    assert!(tensor.shape().iter().map(|axis| axis.name()).eq([None, Some("column")]));
    assert!(tensor.strides().unwrap().iter().eq([8, 4]));
}

#[test]
fn sparse_coordinate_strides_read_the_index_matrix_layout() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let dim = crate::TensorDim::create(&mut builder, &crate::TensorDimArgs { size: 2, name: None });
    let shape = builder.create_vector(&[dim, dim]);
    let int = crate::Int::create(&mut builder, &crate::IntArgs { bitWidth: 32, is_signed: true });
    let strides = builder.create_vector(&[4_i64, 12]);
    let indices = crate::Buffer::new(0, 24);
    let coo = crate::SparseTensorIndexCOO::create(&mut builder, &crate::SparseTensorIndexCOOArgs {
        indicesType: Some(int),
        indicesStrides: Some(strides),
        indicesBuffer: Some(&indices),
        isCanonical: false,
    });
    let data = crate::Buffer::new(24, 12);
    let tensor = crate::SparseTensor::create(&mut builder, &crate::SparseTensorArgs {
        type_type: crate::Type::Int,
        type_: Some(int.as_union_value()),
        shape: Some(shape),
        non_zero_length: 3,
        sparseIndex_type: crate::SparseTensorIndex::SparseTensorIndexCOO,
        sparseIndex: Some(coo.as_union_value()),
        data: Some(&data),
    });
    builder.finish(tensor, None);
    let tensor = crate::root_as_sparse_tensor(builder.finished_data()).unwrap();
    assert_eq!(tensor.data(), &data);
    assert!(tensor.shape().into_iter().map(|axis| axis.size()).eq([2, 2]));
    let coo = tensor.sparseIndex_as_sparse_tensor_index_coo().unwrap();
    assert_eq!(coo.indicesBuffer(), &indices);
    assert!(coo.indicesStrides().unwrap().iter().eq([4, 12]));
}

#[test]
fn union_vector_slot_preserves_signed_type_ids() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let ids = builder.create_vector(&[-7_i32, 0, 42]);
    let union = crate::Union::create(&mut builder, &crate::UnionArgs {
        typeIds: Some(ids),
        ..Default::default()
    });
    let field = crate::Field::create(&mut builder, &crate::FieldArgs {
        type_type: crate::Type::Union,
        type_: Some(union.as_union_value()),
        ..Default::default()
    });
    builder.finish(field, None);

    let field = crate::r#gen::Schema::root_as_field(builder.finished_data()).unwrap();
    let ids = field.type_as_union().unwrap().typeIds().unwrap();
    assert!(ids.iter().eq([-7, 0, 42]));
}

#[test]
fn sparse_fiber_vector_slots_keep_pointer_index_and_axis_order_distinct() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let dim = crate::TensorDim::create(&mut builder, &crate::TensorDimArgs { size: 2, name: None });
    let shape = builder.create_vector(&[dim, dim]);
    let int = crate::Int::create(&mut builder, &crate::IntArgs { bitWidth: 32, is_signed: true });
    let index = crate::Int::create(&mut builder, &crate::IntArgs { bitWidth: 16, is_signed: false });
    let pointers = crate::create_struct_vector(&mut builder, &[crate::Buffer::new(0, 8)]);
    let indices = crate::create_struct_vector(&mut builder, &[crate::Buffer::new(8, 4), crate::Buffer::new(16, 4)]);
    let axes = builder.create_vector(&[1_i32, 0]);
    let csf = crate::SparseTensorIndexCSF::create(&mut builder, &crate::SparseTensorIndexCSFArgs {
        indptrType: Some(int),
        indptrBuffers: Some(pointers),
        indicesType: Some(index),
        indicesBuffers: Some(indices),
        axisOrder: Some(axes),
    });
    let data = crate::Buffer::new(24, 4);
    let tensor = crate::SparseTensor::create(&mut builder, &crate::SparseTensorArgs {
        type_type: crate::Type::Int,
        type_: Some(int.as_union_value()),
        shape: Some(shape),
        non_zero_length: 1,
        sparseIndex_type: crate::SparseTensorIndex::SparseTensorIndexCSF,
        sparseIndex: Some(csf.as_union_value()),
        data: Some(&data),
    });
    builder.finish(tensor, None);

    let tensor = crate::root_as_sparse_tensor(builder.finished_data()).unwrap();
    let csf = tensor.sparseIndex_as_sparse_tensor_index_csf().unwrap();
    assert_eq!(csf.indptrType(), tensor.type_as_int().unwrap());
    assert_eq!(csf.indptrType().bitWidth(), 32);
    assert!(csf.indptrType().is_signed());
    assert_eq!(csf.indicesType().bitWidth(), 16);
    assert!(!csf.indicesType().is_signed());
    assert_eq!(csf.indptrBuffers().get(0), &crate::Buffer::new(0, 8));
    assert_eq!(csf.indicesBuffers().get(1), &crate::Buffer::new(16, 4));
    assert!(csf.axisOrder().iter().eq([1, 0]));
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
    let absent = crate::KeyValue::create(&mut builder, &Default::default());
    let entries = builder.create_vector(&[pair, absent, pair]);
    let schema = crate::Schema::create(
        &mut builder,
        &crate::SchemaArgs { custom_metadata: Some(entries), ..Default::default() },
    );
    builder.finish(schema, None);
    let bytes = builder.finished_data();
    let schema = crate::root_as_schema(bytes).unwrap();
    let metadata = schema.custom_metadata().unwrap();
    assert_eq!(metadata.len(), 3);
    let decoded = metadata.get(0);
    let key = decoded.key().unwrap();
    assert_eq!(key, "温度\0°C");
    assert_eq!(decoded.value(), Some(""));
    assert_eq!(metadata.get(1).value(), None);
    assert!(metadata.iter().map(|entry| entry.key()).eq([Some(key), None, Some(key)]));
    let start = bytes.windows(key.len()).position(|w| w == key.as_bytes()).unwrap();
    assert_eq!(key.as_ptr(), bytes[start..].as_ptr());

    let mut malformed = bytes.to_vec();
    malformed[start] = 0xff;
    assert!(crate::root_as_schema(&malformed).is_err());

    let table = schema.table();
    let slot = table.loc() + usize::from(table.vtable().get(crate::Schema::VT_CUSTOM_METADATA));
    let vector = slot + u32::from_le_bytes(*bytes[slot..].first_chunk().unwrap()) as usize;
    let second = vector + 8;
    let mut malformed = bytes.to_vec();
    malformed[second..second + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(crate::root_as_schema(&malformed).is_err());
}

#[test]
fn present_empty_metadata_has_no_entries() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let entries = builder.create_vector::<flatbuffers::WIPOffset<crate::KeyValue<'_>>>(&[]);
    let message = crate::Message::create(
        &mut builder,
        &crate::MessageArgs { custom_metadata: Some(entries), ..Default::default() },
    );
    builder.finish(message, None);
    let message = crate::root_as_message(builder.finished_data()).unwrap();
    let metadata = message.custom_metadata().unwrap();
    assert!(metadata.is_empty());
    assert_eq!(metadata.into_iter().next(), None);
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
    let decoded = crate::r#gen::Schema::root_as_field(builder.finished_data()).unwrap();
    assert!(decoded.dictionary().is_none());
    assert_eq!(decoded.name(), Some("event_time"));
    assert_eq!(decoded.type_as_timestamp().unwrap().timezone(), Some("Europe/Paris"));
}

#[test]
fn field_verifies_dictionary_and_preserves_signed_values_and_unknown_kinds() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let args = crate::DictionaryEncodingArgs {
        id: -0x0102_0304_0506_0708,
        dictionaryKind: crate::DictionaryKind(-0x1234),
        ..Default::default()
    };
    let encoding = crate::DictionaryEncoding::create(&mut builder, &args);
    let field = crate::Field::create(&mut builder, &crate::FieldArgs {
        dictionary: Some(encoding),
        ..Default::default()
    });
    builder.finish(field, None);
    let field = crate::r#gen::Schema::root_as_field(builder.finished_data()).unwrap();
    let decoded = field.dictionary().unwrap();
    assert_eq!(decoded.id(), args.id);
    assert_eq!(decoded.dictionaryKind(), args.dictionaryKind);
    assert!(decoded.indexType().is_none());
    assert!(!decoded.isOrdered());
    let mut bytes = builder.finished_data().to_vec();
    let table = bytes.len() - encoding.value() as usize;
    bytes[table..table + 4].copy_from_slice(&i32::MAX.to_le_bytes());
    assert!(crate::r#gen::Schema::root_as_field(&bytes).is_err());
}

#[test]
fn dictionary_index_is_verified_independently_of_the_value_type() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let value = crate::Int::create(&mut builder, &crate::IntArgs { bitWidth: 64, is_signed: true });
    let int = crate::Int::create(&mut builder, &crate::IntArgs { bitWidth: 8, is_signed: false });
    let encoding = crate::DictionaryEncoding::create(&mut builder, &crate::DictionaryEncodingArgs {
        indexType: Some(int),
        ..Default::default()
    });
    let field = crate::Field::create(&mut builder, &crate::FieldArgs {
        type_type: crate::Type::Int,
        type_: Some(value.as_union_value()),
        dictionary: Some(encoding),
        ..Default::default()
    });
    builder.finish(field, None);
    let mut bytes = builder.finished_data().to_vec();
    let field = crate::r#gen::Schema::root_as_field(&bytes).unwrap();
    let index = field.dictionary().unwrap().indexType().unwrap();
    assert_eq!(field.type_as_int().unwrap().bitWidth(), 64);
    assert_eq!(index.bitWidth(), 8);
    assert!(!index.is_signed());
    let table = bytes.len() - int.value() as usize;
    bytes[table..table + 4].copy_from_slice(&i32::MAX.to_le_bytes());
    assert!(crate::r#gen::Schema::root_as_field(&bytes).is_err());
}

#[test]
fn batch_verifies_compression_and_preserves_unknown_codecs() {
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let args = crate::BodyCompressionArgs {
        codec: crate::CompressionType(-7),
        ..Default::default()
    };
    let compression = crate::BodyCompression::create(&mut builder, &args);
    let batch = crate::RecordBatch::create(&mut builder, &crate::RecordBatchArgs {
        compression: Some(compression),
        ..Default::default()
    });
    builder.finish(batch, None);
    let batch = crate::root_as_record_batch(builder.finished_data()).unwrap();
    let decoded = batch.compression().unwrap();
    assert_eq!(decoded.codec(), args.codec);
    assert_eq!(decoded.method(), crate::BodyCompressionMethod::BUFFER);
    let mut bytes = builder.finished_data().to_vec();
    let table = bytes.len() - compression.value() as usize;
    bytes[table..table + 4].copy_from_slice(&i32::MAX.to_le_bytes());
    assert!(crate::root_as_record_batch(&bytes).is_err());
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
    let decoded = crate::r#gen::Schema::root_as_field(builder.finished_data()).unwrap();
    assert!(decoded.nullable());
    assert_eq!(decoded.type_type(), crate::Type::Decimal);
    let decimal = decoded.type_as_decimal().unwrap();
    assert_eq!((decimal.precision(), decimal.scale(), decimal.bitWidth()), (20, -3, 128));
}
