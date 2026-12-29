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

/// A raw Table exposes both vtable header words even when it has no fields.
/// FlatBuffers checks the declared vtable range but accepts a shorter header.
#[inline]
fn visit_table<'v, 'opts, 'buf>(
    verifier: &'v mut flatbuffers::Verifier<'opts, 'buf>,
    pos: usize,
) -> Result<flatbuffers::TableVerifier<'v, 'opts, 'buf>, flatbuffers::InvalidFlatbuffer> {
    let mut table = verifier.visit_table(pos)?;
    // The second word is the inline object size. Like a field offset it is
    // relative to the table start, so deref gives the exclusive object end.
    let size_word = size_of::<flatbuffers::VOffsetT>() as flatbuffers::VOffsetT;
    if table.deref(size_word)?.is_none_or(|end| end - pos < size_of::<flatbuffers::SOffsetT>()) {
        return flatbuffers::InvalidFlatbuffer::new_missing_required("table object size");
    }
    Ok(table)
}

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

/// A verified table whose fields can be read entirely through checked byte slices.
/// Keep the original buffer because a shared vtable can precede the parent slot.
#[derive(Clone, Copy, PartialEq)]
struct WireTable<'a> {
    buf: &'a [u8],
    loc: usize,
}

impl<'a> From<flatbuffers::Table<'a>> for WireTable<'a> {
    fn from(table: flatbuffers::Table<'a>) -> Self {
        Self { buf: table.buf(), loc: table.loc() }
    }
}

impl<'a> WireTable<'a> {
    /// Resolve the root offset once and verify the exact position we wrap.
    /// A size prefix moves the offset word, not the origin for alignment checks.
    #[inline]
    fn root<T: flatbuffers::Verifiable>(
        opts: &flatbuffers::VerifierOptions,
        buf: &'a [u8],
        word: usize,
        wrap: fn(Self) -> T,
    ) -> Result<T, flatbuffers::InvalidFlatbuffer> {
        let mut verifier = flatbuffers::Verifier::new(opts, buf);
        let offset = verifier.get_uoffset(word)? as usize;
        let loc = word.saturating_add(offset);
        T::run_verifier(&mut verifier, loc)?;
        Ok(wrap(Self { buf, loc }))
    }

    /// Check only the raw layout here. Typed wrappers rely on their parent
    /// or root verifier for the schema of the fields they expose.
    #[inline]
    #[allow(unsafe_code)]
    fn raw(self) -> flatbuffers::Table<'a> {
        let opts = flatbuffers::VerifierOptions::default();
        let mut verifier = flatbuffers::Verifier::new(&opts, self.buf);
        visit_table(&mut verifier, self.loc).expect("verified table header").finish();
        // SAFETY: visit_table checked the signed offset at this position and
        // the complete vtable it points to in the same immutable buffer.
        unsafe { flatbuffers::Table::new(self.buf, self.loc) }
    }

    #[inline]
    fn union_table(&self, slot: flatbuffers::VOffsetT) -> Option<flatbuffers::Table<'a>> {
        self.child(slot).map(Self::raw)
    }

    #[inline]
    fn position(&self, slot: flatbuffers::VOffsetT) -> Option<usize> {
        // The parent verified the schema. Ask FlatBuffers only for this slot's
        // absolute position, without following a typed pointer or walking children.
        let opts = flatbuffers::VerifierOptions::default();
        let mut verifier = flatbuffers::Verifier::new(&opts, self.buf);
        let mut table = verifier.visit_table(self.loc).expect("verified table");
        let pos = table.deref(slot).expect("verified vtable entry");
        table.finish();
        pos
    }

    #[inline]
    fn scalar<const N: usize>(&self, slot: flatbuffers::VOffsetT) -> Option<[u8; N]> {
        let pos = self.position(slot)?;
        Some(*self.buf[pos..].first_chunk().expect("verified scalar slot"))
    }

    #[inline]
    fn string(&self, slot: flatbuffers::VOffsetT) -> Option<&'a str> {
        Some(string_at(&self.buf[self.position(slot)?..]))
    }

    #[inline]
    fn child(&self, slot: flatbuffers::VOffsetT) -> Option<Self> {
        let pos = self.position(slot)?;
        let offset = u32::from_le_bytes(*self.buf[pos..].first_chunk().expect("verified table offset"));
        let loc = pos.checked_add(offset as usize).expect("verified table position");
        Some(Self { buf: self.buf, loc })
    }
}

/// A verified vector of table offsets. Each word is relative to its own
/// position, and each target can share a vtable anywhere in the parent buffer.
#[derive(Clone, Copy)]
pub struct TableVector<'a, T> {
    buf: &'a [u8],
    first: usize,
    offsets: &'a [[u8; 4]],
    wrap: fn(WireTable<'a>) -> T,
}

impl<'a, T: Copy> TableVector<'a, T> {
    fn from_slot(
        table: &flatbuffers::Table<'a>,
        slot: flatbuffers::VOffsetT,
        wrap: fn(WireTable<'a>) -> T,
    ) -> Option<Self> {
        let bytes = slot_tail(table, slot)?;
        let offset = u32::from_le_bytes(*bytes.first_chunk().expect("verified vector offset"));
        let (length, data) = bytes[offset as usize..]
            .split_first_chunk()
            .expect("verified vector length");
        let len = u32::from_le_bytes(*length) as usize;
        let (words, _) = data.as_chunks::<4>();
        let buf = table.buf();
        let first = buf.len() - data.len();
        Some(Self { buf, first, offsets: &words[..len], wrap })
    }

    pub fn len(&self) -> usize {
        self.offsets.len()
    }

    pub fn is_empty(&self) -> bool {
        self.offsets.is_empty()
    }

    #[inline]
    pub fn get(&self, index: usize) -> T {
        let offset = u32::from_le_bytes(self.offsets[index]) as usize;
        let pos = self.first + index * 4;
        let loc = pos.checked_add(offset).expect("verified table position");
        (self.wrap)(WireTable { buf: self.buf, loc })
    }

    pub fn iter(&self) -> TableIter<'a, T> {
        TableIter { tables: *self, indices: 0..self.len() }
    }
}

pub struct TableIter<'a, T> {
    tables: TableVector<'a, T>,
    indices: core::ops::Range<usize>,
}

impl<T: Copy> Iterator for TableIter<'_, T> {
    type Item = T;

    fn next(&mut self) -> Option<T> {
        self.indices.next().map(|i| self.tables.get(i))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.indices.size_hint()
    }
}

impl<T: Copy> ExactSizeIterator for TableIter<'_, T> {}

impl<'a, T: Copy> IntoIterator for TableVector<'a, T> {
    type Item = T;
    type IntoIter = TableIter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<T: Copy + core::fmt::Debug> core::fmt::Debug for TableVector<'_, T> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

/// The parent verifier checked the full extent. The derived traits ensure
/// every bit pattern is valid and the borrowed bytes need no alignment.
#[inline]
fn fixed_struct<T>(bytes: &[u8]) -> &T
where
    T: zerocopy::FromBytes + zerocopy::KnownLayout + zerocopy::Immutable + zerocopy::Unaligned,
{
    T::ref_from_prefix(bytes).expect("verified fixed struct").0
}

/// A borrowed slice of fixed-size wire structs.
/// The parent verifier checks the vector extent and zerocopy checks the slice before any element access.
#[derive(Clone, Copy)]
pub struct StructVector<'a, T>(&'a [T]);

impl<T: core::fmt::Debug> core::fmt::Debug for StructVector<'_, T> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        self.0.fmt(f)
    }
}

impl<'a, T> StructVector<'a, T>
where
    T: zerocopy::FromBytes + zerocopy::KnownLayout + zerocopy::Immutable + zerocopy::Unaligned,
{
    #[inline]
    fn from_slot(table: impl Into<WireTable<'a>>, slot: flatbuffers::VOffsetT) -> Option<Self> {
        let table = table.into();
        let bytes = &table.buf[table.position(slot)?..];
        Some(Self::from_offset(bytes).expect("verified struct vector"))
    }

    pub(crate) fn from_offset(bytes: &'a [u8]) -> Option<Self> {
        use zerocopy::FromBytes;
        let offset = u32::from_le_bytes(*bytes.first_chunk()?) as usize;
        let (length, data) = bytes.get(offset..)?.split_first_chunk()?;
        let len = u32::from_le_bytes(*length) as usize;
        let (items, _) = <[T]>::ref_from_prefix_with_elems(data, len).ok()?;
        Some(Self(items))
    }
}

impl<'a, T> StructVector<'a, T> {
    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    #[inline]
    pub fn get(&self, index: usize) -> &'a T {
        &self.0[index]
    }

    pub fn iter(&self) -> core::slice::Iter<'a, T> {
        self.0.iter()
    }
}

impl<'a, T> IntoIterator for StructVector<'a, T> {
    type Item = &'a T;
    type IntoIter = core::slice::Iter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<'a, T> IntoIterator for &StructVector<'a, T> {
    type Item = &'a T;
    type IntoIter = core::slice::Iter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// A vector slot starts with the same forward offset as a FlatBuffers root.
/// Rebasing at that four-byte aligned word preserves alignment for these elements.
/// SimpleToVerifyInSlice checks the whole range without walking the elements.
#[inline]
fn fixed_vector_slot<'a, T>(
    table: impl Into<WireTable<'a>>,
    slot: flatbuffers::VOffsetT,
) -> Option<flatbuffers::Vector<'a, T>>
where
    T: flatbuffers::SimpleToVerifyInSlice + flatbuffers::Follow<'a> + 'a,
{
    const { assert!(align_of::<T>() <= align_of::<flatbuffers::UOffsetT>()) };
    let table = table.into();
    let bytes = &table.buf[table.position(slot)?..];
    // The parent already enforced its caller's size limit. This flat vector
    // has no nested offsets, so its extent is bounded by the original buffer.
    let opts = flatbuffers::VerifierOptions {
        max_apparent_size: table.buf.len(),
        ..Default::default()
    };
    Some(
        flatbuffers::root_with_opts::<flatbuffers::Vector<'a, T>>(&opts, bytes)
            .expect("verified fixed-width vector"),
    )
}

/// A borrowed vector of little-endian 64-bit words, decoded on demand.
/// The forward offset may be only four-byte aligned, so borrow byte arrays
/// without rebasing the verifier's alignment checks at the slot.
#[derive(Clone, Copy)]
pub struct I64Vector<'a, T = i64> {
    words: &'a [[u8; 8]],
    element: core::marker::PhantomData<T>,
}

impl<'a, T: From<i64>> I64Vector<'a, T> {
    #[inline]
    fn from_slot(table: impl Into<WireTable<'a>>, slot: flatbuffers::VOffsetT) -> Option<Self> {
        let table = table.into();
        let bytes = &table.buf[table.position(slot)?..];
        let offset = u32::from_le_bytes(*bytes.first_chunk().expect("verified vector offset"));
        let (length, data) = bytes[offset as usize..]
            .split_first_chunk()
            .expect("verified vector length");
        let len = u32::from_le_bytes(*length) as usize;
        let (words, _) = data.as_chunks::<8>();
        Some(Self { words: &words[..len], element: core::marker::PhantomData })
    }

    pub fn len(&self) -> usize {
        self.words.len()
    }

    pub fn is_empty(&self) -> bool {
        self.words.is_empty()
    }

    pub fn bytes(&self) -> &'a [u8] {
        self.words.as_flattened()
    }

    #[inline]
    fn decode(word: &[u8; 8]) -> T {
        T::from(i64::from_le_bytes(*word))
    }

    #[inline]
    pub fn get(&self, index: usize) -> T {
        Self::decode(&self.words[index])
    }

    pub fn iter(&self) -> <Self as IntoIterator>::IntoIter {
        self.words.iter().map(Self::decode as fn(&[u8; 8]) -> T)
    }
}

impl<'a, T: From<i64>> IntoIterator for I64Vector<'a, T> {
    type Item = T;
    type IntoIter = core::iter::Map<core::slice::Iter<'a, [u8; 8]>, fn(&[u8; 8]) -> T>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<T: From<i64> + core::fmt::Debug> core::fmt::Debug for I64Vector<'_, T> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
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
    Some(string_at(slot_tail(table, slot)?))
}

#[inline]
fn string_at(bytes: &[u8]) -> &str {
    let offset = u32::from_le_bytes(*bytes.first_chunk().expect("verified string offset"));
    let (length, data) = bytes[offset as usize..]
        .split_first_chunk()
        .expect("verified string length");
    let length = u32::from_le_bytes(*length) as usize;
    std::str::from_utf8(&data[..length]).expect("verified UTF-8 string")
}
