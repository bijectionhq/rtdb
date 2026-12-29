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

//! Generated code

#![allow(non_snake_case)]

#[allow(clippy::all)]
pub mod File;
#[allow(clippy::all)]
pub mod Message;
#[allow(clippy::all)]
pub mod Schema;
#[allow(clippy::all)]
pub mod SparseTensor;
#[allow(clippy::all)]
pub mod Tensor;

/// The slice starts at the slot itself, where forward offsets are based.
#[inline]
fn slot_tail<'a>(
    table: &flatbuffers::Table<'a>,
    slot: flatbuffers::VOffsetT,
) -> Option<&'a [u8]> {
    let offset = usize::from(table.vtable().get(slot));
    if offset == 0 {
        return None;
    }
    Some(&table.buf()[table.loc() + offset..])
}

/// A vector slot starts with the same forward offset as a FlatBuffers root.
/// Rebasing at that four-byte aligned word preserves alignment for these elements.
/// SimpleToVerifyInSlice checks the whole range without walking the elements.
#[inline]
fn fixed_vector_slot<'a, T>(
    table: &flatbuffers::Table<'a>,
    slot: flatbuffers::VOffsetT,
) -> Option<flatbuffers::Vector<'a, T>>
where
    T: flatbuffers::SimpleToVerifyInSlice + flatbuffers::Follow<'a> + 'a,
{
    const { assert!(align_of::<T>() <= align_of::<flatbuffers::UOffsetT>()) };
    let bytes = slot_tail(table, slot)?;
    // The parent already enforced its caller's size limit. This flat vector
    // has no nested offsets, so its extent is bounded by the original buffer.
    let opts = flatbuffers::VerifierOptions {
        max_apparent_size: table.buf().len(),
        ..Default::default()
    };
    Some(
        flatbuffers::root_with_opts::<flatbuffers::Vector<'a, T>>(&opts, bytes)
            .expect("verified fixed-width vector"),
    )
}

/// Only an absent slot uses the schema default.
/// The verifier has checked the full width of every present scalar.
#[inline]
fn scalar_bytes<const N: usize>(
    table: &flatbuffers::Table<'_>,
    slot: flatbuffers::VOffsetT,
) -> Option<[u8; N]> {
    let bytes = slot_tail(table, slot)?;
    Some(*bytes.first_chunk::<N>().expect("verified scalar slot"))
}

/// FlatBuffers counts UTF-8 bytes, excluding the trailing terminator.
#[inline]
fn string_slot<'a>(
    table: &flatbuffers::Table<'a>,
    slot: flatbuffers::VOffsetT,
) -> Option<&'a str> {
    let bytes = slot_tail(table, slot)?;
    let offset = u32::from_le_bytes(*bytes.first_chunk().expect("verified string offset"));
    let (length, data) = bytes[offset as usize..]
        .split_first_chunk()
        .expect("verified string length");
    let length = u32::from_le_bytes(*length) as usize;
    Some(std::str::from_utf8(&data[..length]).expect("verified UTF-8 string"))
}
