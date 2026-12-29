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
