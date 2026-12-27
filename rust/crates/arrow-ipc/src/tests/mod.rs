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
