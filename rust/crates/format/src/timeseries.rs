#![forbid(unsafe_code)]

//! Native columnar time-series storage blocks (`TimeSeriesBlock`, `RTDBTS02`) for `valid: "instant"` series.
//!
//! Features:
//! - Delta-of-delta zigzag varint encoding for monotonic / near-periodic `i64` microsecond timestamps.
//! - Multi-column measurement bundles sharing one timestamp stream and one portable Roaring retraction mask,
//!   with per-column typed buffers (`Int64`, `Float64`, `Bytes`, `Utf8`, `Bool`), per-column validity bitmaps,
//!   and per-column Gorilla XOR (`Float64`) / delta-zigzag (`Int64`) compression.
//! - A 36-byte fixed header carrying the block's row count, column count, primary column type, and first/last
//!   timestamps so a range read skips a block it does not overlap from its header alone ([`TimeSeriesHeader::peek`]).
//! - Portable [`roaring::RoaringBitmap`] [`RetractionBitmap`] and MVCC cut-stamped [`CutRetractionDelta`] /
//!   [`VersionedRetractions`] supporting O(1) zero-allocation point checks, O(log N) range scans/retractions,
//!   sub-32-byte sparse retraction serialization, and fast Arrow `RecordBatch` range projection.

use std::{io::Cursor, sync::Arc};

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
    builder::{BinaryBuilder, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder},
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
pub use roaring::RoaringBitmap;
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
};
use sha2::{Digest, Sha256};

use crate::zone_map::{
    FLAG_ALL_ROWS_UNIT_BOUND, FLAG_HAS_UNLABELED_OR_CONTROL, FLAG_SINGLE_UNIT_TAG, PageZoneMap,
    label_mask, salted_unit_tag, unit_mask,
};

const MAGIC: &[u8; 8] = b"RTDBTS02";
/// Magic (8), row count (4), column count (2), primary value type (1), block flags (1),
/// first timestamp (8), last timestamp (8), and timestamp stream byte length (4).
const HEADER_LEN: usize = 8 + 4 + 2 + 1 + 1 + 8 + 8 + 4;
const BLOCK_FLAG_HAS_RETRACTIONS: u8 = 0x01;
const KNOWN_BLOCK_FLAGS: u8 = BLOCK_FLAG_HAS_RETRACTIONS;

const COL_FLAG_HAS_VALIDITY: u8 = 0x01;
const COL_FLAG_PAYLOAD_ZSTD: u8 = 0x02;
const KNOWN_COL_FLAGS: u8 = COL_FLAG_HAS_VALIDITY | COL_FLAG_PAYLOAD_ZSTD;

const DEFAULT_VALUE_COLUMN_NAME: &str = "value";
const MAX_DECOMPRESSED_PAYLOAD_BYTES: usize = 256 * 1024 * 1024;
const MAX_ROARING_BYTES: usize = 64 * 1024 * 1024;
const MAX_RETRACT_DELTAS: usize = 1_048_576;

/// Discriminant for a typed value column stored in a [`TimeSeriesBlock`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum TimeSeriesValueType {
    Int64 = 0,
    Float64 = 1,
    Bytes = 2,
    Utf8 = 3,
    Bool = 4,
}

impl TimeSeriesValueType {
    fn from_byte(tag: u8) -> Result<Self> {
        match tag {
            0 => Ok(Self::Int64),
            1 => Ok(Self::Float64),
            2 => Ok(Self::Bytes),
            3 => Ok(Self::Utf8),
            4 => Ok(Self::Bool),
            _ => Err(invalid("Unknown TimeSeriesBlock value type tag")),
        }
    }

    fn arrow_type(self) -> DataType {
        match self {
            Self::Int64 => DataType::Int64,
            Self::Float64 => DataType::Float64,
            Self::Bytes => DataType::Binary,
            Self::Utf8 => DataType::Utf8,
            Self::Bool => DataType::Boolean,
        }
    }
}

/// Owned typed value from a [`TimeSeriesBlock`].
#[derive(Clone, Debug, PartialEq)]
pub enum TimeSeriesValue {
    Int64(i64),
    Float64(f64),
    Bytes(Vec<u8>),
    Utf8(String),
    Bool(bool),
}

/// Zero-copy borrowed typed value from a [`TimeSeriesBlock`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum TimeSeriesValueRef<'a> {
    Int64(i64),
    Float64(f64),
    Bytes(&'a [u8]),
    Utf8(&'a str),
    Bool(bool),
}

impl TimeSeriesValueRef<'_> {
    pub fn to_owned(self) -> TimeSeriesValue {
        match self {
            Self::Int64(v) => TimeSeriesValue::Int64(v),
            Self::Float64(v) => TimeSeriesValue::Float64(v),
            Self::Bytes(v) => TimeSeriesValue::Bytes(v.to_vec()),
            Self::Utf8(v) => TimeSeriesValue::Utf8(v.to_owned()),
            Self::Bool(v) => TimeSeriesValue::Bool(v),
        }
    }
}

/// Contiguous typed columnar payload for one measurement column in a [`TimeSeriesBlock`].
#[derive(Clone, Debug, PartialEq)]
pub enum TimeSeriesColumn {
    Int64(Vec<i64>),
    Float64(Vec<f64>),
    Bytes { offsets: Vec<u32>, data: Vec<u8> },
    Utf8 { offsets: Vec<u32>, data: Vec<u8> },
    Bool { len: usize, words: Vec<u64> },
}

impl TimeSeriesColumn {
    pub fn value_type(&self) -> TimeSeriesValueType {
        match self {
            Self::Int64(_) => TimeSeriesValueType::Int64,
            Self::Float64(_) => TimeSeriesValueType::Float64,
            Self::Bytes { .. } => TimeSeriesValueType::Bytes,
            Self::Utf8 { .. } => TimeSeriesValueType::Utf8,
            Self::Bool { .. } => TimeSeriesValueType::Bool,
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Int64(v) => v.len(),
            Self::Float64(v) => v.len(),
            Self::Bytes { offsets, .. } | Self::Utf8 { offsets, .. } => offsets.len().saturating_sub(1),
            Self::Bool { len, .. } => *len,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Builds a contiguous `Bytes` column from a slice of byte slices.
    pub fn from_bytes<B: AsRef<[u8]>>(items: &[B]) -> Result<Self> {
        let total_bytes: usize = items.iter().map(|b| b.as_ref().len()).sum();
        if total_bytes > u32::MAX as usize {
            return Err(invalid("TimeSeriesBlock Bytes column exceeds u32 offset range"));
        }
        let mut offsets = Vec::with_capacity(items.len() + 1);
        let mut data = Vec::with_capacity(total_bytes);
        offsets.push(0u32);
        for item in items {
            data.extend_from_slice(item.as_ref());
            offsets.push(data.len() as u32);
        }
        Ok(Self::Bytes { offsets, data })
    }

    /// Builds a contiguous `Utf8` column from a slice of string slices.
    pub fn from_utf8<S: AsRef<str>>(items: &[S]) -> Result<Self> {
        let total_bytes: usize = items.iter().map(|s| s.as_ref().len()).sum();
        if total_bytes > u32::MAX as usize {
            return Err(invalid("TimeSeriesBlock Utf8 column exceeds u32 offset range"));
        }
        let mut offsets = Vec::with_capacity(items.len() + 1);
        let mut data = Vec::with_capacity(total_bytes);
        offsets.push(0u32);
        for item in items {
            data.extend_from_slice(item.as_ref().as_bytes());
            offsets.push(data.len() as u32);
        }
        Ok(Self::Utf8 { offsets, data })
    }

    /// Builds a bitpacked `Bool` column.
    pub fn from_bools(items: &[bool]) -> Self {
        let mut words = vec![0u64; items.len().div_ceil(64)];
        for (i, &val) in items.iter().enumerate() {
            if val {
                words[i >> 6] |= 1u64 << (i & 63);
            }
        }
        Self::Bool { len: items.len(), words }
    }

    #[inline]
    pub fn get(&self, index: usize) -> Option<TimeSeriesValueRef<'_>> {
        if index >= self.len() {
            return None;
        }
        Some(match self {
            Self::Int64(v) => TimeSeriesValueRef::Int64(v[index]),
            Self::Float64(v) => TimeSeriesValueRef::Float64(v[index]),
            Self::Bytes { offsets, data } => {
                let start = offsets[index] as usize;
                let end = offsets[index + 1] as usize;
                TimeSeriesValueRef::Bytes(&data[start..end])
            }
            Self::Utf8 { offsets, data } => {
                let start = offsets[index] as usize;
                let end = offsets[index + 1] as usize;
                let slice = std::str::from_utf8(&data[start..end]).expect("Utf8 column validated on construction");
                TimeSeriesValueRef::Utf8(slice)
            }
            Self::Bool { words, .. } => {
                let bit = ((words[index >> 6] >> (index & 63)) & 1) != 0;
                TimeSeriesValueRef::Bool(bit)
            }
        })
    }

    /// Approximate in-memory size of this column's buffers in bytes.
    pub fn heap_bytes(&self) -> usize {
        match self {
            Self::Int64(v) => v.len() * std::mem::size_of::<i64>(),
            Self::Float64(v) => v.len() * std::mem::size_of::<f64>(),
            Self::Bytes { offsets, data } | Self::Utf8 { offsets, data } => {
                offsets.len() * std::mem::size_of::<u32>() + data.len()
            }
            Self::Bool { words, .. } => words.len() * std::mem::size_of::<u64>(),
        }
    }

    fn encode_raw(&self, out: &mut Vec<u8>) {
        match self {
            Self::Int64(values) => {
                let mut prev = 0i128;
                for &v in values {
                    let cur = i128::from(v);
                    write_varint_u128(zigzag_encode_i128(cur - prev), out);
                    prev = cur;
                }
            }
            Self::Float64(values) => out.extend_from_slice(&crate::float_xor::encode(values)),
            Self::Bytes { offsets, data } | Self::Utf8 { offsets, data } => {
                for window in offsets.windows(2) {
                    let len = window[1] - window[0];
                    write_varint_u64(u64::from(len), out);
                }
                out.extend_from_slice(data);
            }
            Self::Bool { words, .. } => {
                for &w in words {
                    out.extend_from_slice(&w.to_le_bytes());
                }
            }
        }
    }

    fn decode_raw(value_type: TimeSeriesValueType, row_count: usize, mut input: &[u8]) -> Result<Self> {
        let col = match value_type {
            TimeSeriesValueType::Int64 => {
                let mut values = Vec::with_capacity(row_count);
                let mut prev = 0i128;
                for _ in 0..row_count {
                    let delta = zigzag_decode_i128(read_varint_u128(&mut input)?);
                    let cur = prev.checked_add(delta).ok_or_else(|| invalid("Int64 column overflow"))?;
                    let v = i64::try_from(cur).map_err(|_| invalid("Int64 column value out of range"))?;
                    values.push(v);
                    prev = cur;
                }
                Self::Int64(values)
            }
            TimeSeriesValueType::Float64 => {
                let values = crate::float_xor::decode(input, row_count)?;
                input = &[];
                Self::Float64(values)
            }
            TimeSeriesValueType::Bytes | TimeSeriesValueType::Utf8 => {
                let mut offsets = Vec::with_capacity(row_count + 1);
                offsets.push(0u32);
                let mut total = 0u32;
                for _ in 0..row_count {
                    let len = u32::try_from(read_varint_u64(&mut input)?)
                        .map_err(|_| invalid("Variable-width cell length exceeds u32"))?;
                    total = total.checked_add(len).ok_or_else(|| invalid("Variable-width column offset overflow"))?;
                    offsets.push(total);
                }
                if input.len() != total as usize {
                    return Err(invalid("Variable-width column byte length mismatch"));
                }
                let data = input.to_vec();
                input = &[];
                if value_type == TimeSeriesValueType::Utf8 {
                    for window in offsets.windows(2) {
                        let start = window[0] as usize;
                        let end = window[1] as usize;
                        std::str::from_utf8(&data[start..end])
                            .map_err(|_| invalid("TimeSeriesBlock Utf8 column contains invalid UTF-8"))?;
                    }
                    Self::Utf8 { offsets, data }
                } else {
                    Self::Bytes { offsets, data }
                }
            }
            TimeSeriesValueType::Bool => {
                let word_count = row_count.div_ceil(64);
                let expected = word_count.checked_mul(8).ok_or_else(|| invalid("Bool column overflow"))?;
                if input.len() != expected {
                    return Err(invalid("Bool column length mismatch"));
                }
                let mut words = Vec::with_capacity(word_count);
                for chunk in input.chunks_exact(8) {
                    words.push(u64::from_le_bytes(chunk.try_into().expect("8 bytes")));
                }
                mask_trailing_bits(&mut words, row_count);
                input = &[];
                Self::Bool { len: row_count, words }
            }
        };
        if !input.is_empty() {
            return Err(invalid("Trailing bytes in TimeSeriesBlock column payload"));
        }
        Ok(col)
    }

    fn from_arrow_array(val_arr: &dyn Array, len: usize) -> Result<(Self, Option<Vec<u64>>)> {
        let validity = if val_arr.null_count() > 0 {
            let mut words = vec![0u64; len.div_ceil(64)];
            for i in 0..len {
                if !val_arr.is_null(i) {
                    words[i >> 6] |= 1u64 << (i & 63);
                }
            }
            Some(words)
        } else {
            None
        };

        let column = if let Some(arr) = val_arr.as_any().downcast_ref::<Int64Array>() {
            Self::Int64(arr.values().to_vec())
        } else if let Some(arr) = val_arr.as_any().downcast_ref::<Float64Array>() {
            Self::Float64(arr.values().to_vec())
        } else if let Some(arr) = val_arr.as_any().downcast_ref::<BinaryArray>() {
            let items: Vec<&[u8]> = (0..len).map(|i| if arr.is_null(i) { &[][..] } else { arr.value(i) }).collect();
            Self::from_bytes(&items)?
        } else if let Some(arr) = val_arr.as_any().downcast_ref::<StringArray>() {
            let items: Vec<&str> = (0..len).map(|i| if arr.is_null(i) { "" } else { arr.value(i) }).collect();
            Self::from_utf8(&items)?
        } else if let Some(arr) = val_arr.as_any().downcast_ref::<BooleanArray>() {
            let items: Vec<bool> = (0..len).map(|i| !arr.is_null(i) && arr.value(i)).collect();
            Self::from_bools(&items)
        } else {
            return Err(invalid("Unsupported Arrow column type for TimeSeriesBlock"));
        };
        Ok((column, validity))
    }
}

/// One named measurement column inside an `RTDBTS02` [`TimeSeriesBlock`].
#[derive(Clone, Debug, PartialEq)]
pub struct TimeSeriesNamedColumn {
    pub name: String,
    pub values: TimeSeriesColumn,
    /// Optional bitpacked validity bitmap (`1` = valid, `0` = null). `None` means all rows are non-null.
    pub validity: Option<Vec<u64>>,
}

impl TimeSeriesNamedColumn {
    #[inline]
    pub fn is_valid(&self, index: usize) -> bool {
        if index >= self.values.len() {
            return false;
        }
        match &self.validity {
            None => true,
            Some(words) => ((words[index >> 6] >> (index & 63)) & 1) != 0,
        }
    }

    pub fn heap_bytes(&self) -> usize {
        self.name.len()
            + self.values.heap_bytes()
            + self.validity.as_ref().map_or(0, |v| v.len() * std::mem::size_of::<u64>())
    }

    fn to_arrow_slice_contiguous(&self, lo: usize, hi: usize) -> ArrayRef {
        let count = hi - lo;
        let nulls = self.validity.as_ref().map(|words| {
            let bytes = words_as_le_bytes(words);
            NullBuffer::new(BooleanBuffer::new(Buffer::from_vec(bytes), lo, count))
        });
        match &self.values {
            TimeSeriesColumn::Int64(vals) => {
                Arc::new(Int64Array::new(ScalarBuffer::from(vals[lo..hi].to_vec()), nulls))
            }
            TimeSeriesColumn::Float64(vals) => {
                Arc::new(Float64Array::new(ScalarBuffer::from(vals[lo..hi].to_vec()), nulls))
            }
            TimeSeriesColumn::Bool { words, .. } => {
                let bytes = words_as_le_bytes(words);
                Arc::new(BooleanArray::new(BooleanBuffer::new(Buffer::from_vec(bytes), lo, count), nulls))
            }
            TimeSeriesColumn::Bytes { offsets, data } => {
                let mut builder = BinaryBuilder::with_capacity(count, count * 16);
                for i in lo..hi {
                    if self.is_valid(i) {
                        builder.append_value(&data[offsets[i] as usize..offsets[i + 1] as usize]);
                    } else {
                        builder.append_null();
                    }
                }
                Arc::new(builder.finish())
            }
            TimeSeriesColumn::Utf8 { offsets, data } => {
                let mut builder = StringBuilder::with_capacity(count, count * 16);
                for i in lo..hi {
                    if self.is_valid(i) {
                        let s = std::str::from_utf8(&data[offsets[i] as usize..offsets[i + 1] as usize])
                            .expect("validated UTF-8");
                        builder.append_value(s);
                    } else {
                        builder.append_null();
                    }
                }
                Arc::new(builder.finish())
            }
        }
    }

    fn to_arrow_indices(&self, live_indices: &[usize]) -> ArrayRef {
        let live = live_indices.len();
        match &self.values {
            TimeSeriesColumn::Int64(vals) => {
                let mut builder = Int64Builder::with_capacity(live);
                for &i in live_indices {
                    if self.is_valid(i) { builder.append_value(vals[i]); } else { builder.append_null(); }
                }
                Arc::new(builder.finish())
            }
            TimeSeriesColumn::Float64(vals) => {
                let mut builder = Float64Builder::with_capacity(live);
                for &i in live_indices {
                    if self.is_valid(i) { builder.append_value(vals[i]); } else { builder.append_null(); }
                }
                Arc::new(builder.finish())
            }
            TimeSeriesColumn::Bytes { offsets, data } => {
                let mut builder = BinaryBuilder::with_capacity(live, live * 16);
                for &i in live_indices {
                    if self.is_valid(i) {
                        builder.append_value(&data[offsets[i] as usize..offsets[i + 1] as usize]);
                    } else {
                        builder.append_null();
                    }
                }
                Arc::new(builder.finish())
            }
            TimeSeriesColumn::Utf8 { offsets, data } => {
                let mut builder = StringBuilder::with_capacity(live, live * 16);
                for &i in live_indices {
                    if self.is_valid(i) {
                        let s = std::str::from_utf8(&data[offsets[i] as usize..offsets[i + 1] as usize])
                            .expect("validated UTF-8");
                        builder.append_value(s);
                    } else {
                        builder.append_null();
                    }
                }
                Arc::new(builder.finish())
            }
            TimeSeriesColumn::Bool { words, .. } => {
                let mut builder = BooleanBuilder::with_capacity(live);
                for &i in live_indices {
                    if self.is_valid(i) {
                        builder.append_value(((words[i >> 6] >> (i & 63)) & 1) != 0);
                    } else {
                        builder.append_null();
                    }
                }
                Arc::new(builder.finish())
            }
        }
    }
}

/// Compact Roaring-backed retraction bitmap supporting O(1) point retraction,
/// container-level range retraction, O(containers) union merging, and portable serialization.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetractionBitmap {
    len: usize,
    bitmap: RoaringBitmap,
}

impl RetractionBitmap {
    /// Creates an empty retraction bitmap covering `len` rows.
    pub fn new(len: usize) -> Self {
        Self { len, bitmap: RoaringBitmap::new() }
    }

    /// Constructs a retraction bitmap from an existing [`RoaringBitmap`], verifying all indices lie in `0..len`.
    pub fn from_roaring(len: usize, bitmap: RoaringBitmap) -> Result<Self> {
        if bitmap.max().is_some_and(|max_idx| (max_idx as usize) >= len) {
            return Err(invalid("RetractionBitmap contains row index beyond block length"));
        }
        Ok(Self { len, bitmap })
    }

    /// Builds a retraction bitmap from an arbitrary iterator of row indices.
    pub fn from_indices(len: usize, indices: impl IntoIterator<Item = usize>) -> Self {
        let mut bm = Self::new(len);
        for idx in indices {
            bm.retract_index(idx);
        }
        bm
    }

    #[inline]
    pub const fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn retracted_count(&self) -> usize {
        self.bitmap.len() as usize
    }

    #[inline]
    pub fn live_count(&self) -> usize {
        self.len.saturating_sub(self.retracted_count())
    }

    #[inline]
    pub fn as_roaring(&self) -> &RoaringBitmap {
        &self.bitmap
    }

    #[inline]
    pub fn into_roaring(self) -> RoaringBitmap {
        self.bitmap
    }

    /// Approximate serialized/in-memory container footprint in bytes.
    pub fn estimated_memory_bytes(&self) -> usize {
        self.bitmap.serialized_size()
    }

    /// O(1) check whether row `index` is retracted.
    #[inline]
    pub fn is_retracted(&self, index: usize) -> bool {
        index < self.len && u32::try_from(index).is_ok_and(|idx| self.bitmap.contains(idx))
    }

    /// Returns whether any row in half-open index range `start..end` is retracted.
    #[inline]
    pub fn has_retracted_in_range(&self, start: usize, end: usize) -> bool {
        let start = start.min(self.len);
        let end = end.min(self.len);
        if start >= end || self.bitmap.is_empty() {
            return false;
        }
        self.bitmap.range_cardinality(start as u32..end as u32) > 0
    }

    /// O(1) point retraction of `index`. Returns `true` iff the row was previously live.
    #[inline]
    pub fn retract_index(&mut self, index: usize) -> bool {
        if index >= self.len {
            return false;
        }
        let Ok(idx) = u32::try_from(index) else {
            return false;
        };
        self.bitmap.insert(idx)
    }

    /// Container-level retraction of every index in half-open range `start..end`.
    /// Returns the number of newly retracted rows.
    pub fn retract_index_range(&mut self, start: usize, end: usize) -> usize {
        let start = start.min(self.len);
        let end = end.min(self.len);
        if start >= end {
            return 0;
        }
        let before = self.bitmap.len();
        self.bitmap.insert_range(start as u32..end as u32);
        (self.bitmap.len() - before) as usize
    }

    /// Bitwise OR merge of another retraction bitmap of equal length.
    /// Returns the number of newly retracted rows.
    pub fn merge_or(&mut self, other: &Self) -> Result<usize> {
        if self.len != other.len {
            return Err(invalid("RetractionBitmap merge length mismatch"));
        }
        let before = self.bitmap.len();
        self.bitmap |= &other.bitmap;
        Ok((self.bitmap.len() - before) as usize)
    }

    /// Bitwise OR merge of a raw [`RoaringBitmap`], validating all indices lie in `0..self.len`.
    pub fn merge_roaring(&mut self, other: &RoaringBitmap) -> Result<usize> {
        if other.max().is_some_and(|max_idx| (max_idx as usize) >= self.len) {
            return Err(invalid("RetractionBitmap merge contains out-of-bounds row index"));
        }
        let before = self.bitmap.len();
        self.bitmap |= other;
        Ok((self.bitmap.len() - before) as usize)
    }

    /// Portable, deterministic binary encoding using `roaring`'s standard portable format.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        self.encode_into(&mut out)?;
        Ok(out)
    }

    pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
        let count = self.retracted_count();
        if count == 0 {
            out.push(0);
            Ok(())
        } else if count == self.len {
            out.push(1);
            Ok(())
        } else {
            out.push(2);
            encode_roaring(&self.bitmap, out)
        }
    }

    pub fn decode(len: usize, input: &mut &[u8]) -> Result<Self> {
        if len > u32::MAX as usize {
            return Err(invalid("RetractionBitmap row count exceeds u32"));
        }
        let (&mode, rest) = input
            .split_first()
            .ok_or_else(|| invalid("RetractionBitmap mode byte truncated"))?;
        *input = rest;
        match mode {
            0 => Ok(Self::new(len)),
            1 => {
                let mut bm = Self::new(len);
                bm.retract_index_range(0, len);
                Ok(bm)
            }
            2 => {
                let bitmap = decode_roaring(input)?;
                Self::from_roaring(len, bitmap)
            }
            _ => Err(invalid("Unknown RetractionBitmap encoding mode")),
        }
    }
}

/// One durable MVCC cut-stamped retraction delta for a specific immutable `RTDBTS02` block.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CutRetractionDelta {
    pub block_id: [u8; 32],
    pub committed_at: Version,
    pub retracted: RoaringBitmap,
}

impl CutRetractionDelta {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(32 + 8 + self.retracted.serialized_size() + 4);
        self.encode_into(&mut out)?;
        Ok(out)
    }

    pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(&self.block_id);
        out.extend_from_slice(&self.committed_at.0.to_le_bytes());
        encode_roaring(&self.retracted, out)
    }

    pub fn decode(input: &mut &[u8]) -> Result<Self> {
        let (block_id, rest) = input
            .split_first_chunk::<32>()
            .ok_or_else(|| invalid("CutRetractionDelta block_id truncated"))?;
        let (ver_bytes, rest) = rest
            .split_first_chunk::<8>()
            .ok_or_else(|| invalid("CutRetractionDelta committed_at truncated"))?;
        *input = rest;
        let retracted = decode_roaring(input)?;
        Ok(Self {
            block_id: *block_id,
            committed_at: Version(u64::from_le_bytes(*ver_bytes)),
            retracted,
        })
    }

    pub fn decode_exact(mut bytes: &[u8]) -> Result<Self> {
        let delta = Self::decode(&mut bytes)?;
        if !bytes.is_empty() {
            return Err(invalid("Trailing bytes in CutRetractionDelta"));
        }
        Ok(delta)
    }
}

/// MVCC versioned retraction state for one immutable block.
///
/// `base` holds retractions sealed at block creation or compacted through a history floor.
/// `deltas` holds cut-stamped retraction bitmaps sorted strictly ascending by [`Version`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VersionedRetractions {
    base: RoaringBitmap,
    deltas: Vec<(Version, RoaringBitmap)>,
}

impl VersionedRetractions {
    pub fn new(base: RoaringBitmap) -> Self {
        Self { base, deltas: Vec::new() }
    }

    pub fn empty() -> Self {
        Self::default()
    }

    #[inline]
    pub fn base(&self) -> &RoaringBitmap {
        &self.base
    }

    #[inline]
    pub fn deltas(&self) -> &[(Version, RoaringBitmap)] {
        &self.deltas
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.base.is_empty() && self.deltas.is_empty()
    }

    /// Computes the full effective retraction mask at MVCC snapshot `cut`
    /// (`base` union all deltas with `committed_at <= cut`).
    pub fn effective_at(&self, cut: Version) -> RoaringBitmap {
        let mut out = self.base.clone();
        for (ver, bm) in &self.deltas {
            if *ver > cut {
                break;
            }
            out |= bm;
        }
        out
    }

    /// O(1) point check (with zero heap allocation) whether `row_idx` is retracted at `cut`.
    #[inline]
    pub fn is_retracted_at(&self, row_idx: u32, cut: Version) -> bool {
        if self.base.contains(row_idx) {
            return true;
        }
        for (ver, bm) in &self.deltas {
            if *ver > cut {
                break;
            }
            if bm.contains(row_idx) {
                return true;
            }
        }
        false
    }

    /// Returns whether any row in half-open index range `start..end` is retracted at `cut`.
    #[inline]
    pub fn has_retracted_in_range_at(&self, start: usize, end: usize, cut: Version) -> bool {
        if start >= end || self.is_empty() {
            return false;
        }
        let range = start as u32..end as u32;
        if self.base.range_cardinality(range.clone()) > 0 {
            return true;
        }
        for (ver, bm) in &self.deltas {
            if *ver > cut {
                break;
            }
            if bm.range_cardinality(range.clone()) > 0 {
                return true;
            }
        }
        false
    }

    /// Count of retracted rows visible at `cut`.
    pub fn retracted_count_at(&self, cut: Version) -> usize {
        if self.deltas.first().is_none_or(|(ver, _)| *ver > cut) {
            return self.base.len() as usize;
        }
        self.effective_at(cut).len() as usize
    }

    /// Records a cut-stamped retraction delta at `committed_at`, merging into an existing entry
    /// for the same `Version` or inserting in sorted order.
    ///
    /// Returns the number of newly retracted rows relative to `effective_at(committed_at)`.
    pub fn record_delta(&mut self, committed_at: Version, mut retracted: RoaringBitmap) -> usize {
        if retracted.is_empty() {
            return 0;
        }
        // Strip rows already retracted in `base` or any delta strictly before `committed_at`.
        retracted -= &self.base;
        for (ver, bm) in &self.deltas {
            if *ver > committed_at {
                break;
            }
            if *ver <= committed_at {
                retracted -= bm;
            }
        }
        if retracted.is_empty() {
            return 0;
        }
        let added = retracted.len() as usize;
        match self.deltas.binary_search_by_key(&committed_at, |(v, _)| *v) {
            Ok(idx) => {
                self.deltas[idx].1 |= retracted;
            }
            Err(idx) => {
                self.deltas.insert(idx, (committed_at, retracted));
            }
        }
        added
    }

    /// Folds all deltas with `committed_at <= floor` into `base`, pruning them from `deltas`.
    pub fn compact_through(&mut self, floor: Version) {
        let split = self.deltas.partition_point(|(v, _)| *v <= floor);
        if split == 0 {
            return;
        }
        for (_, bm) in self.deltas.drain(..split) {
            self.base |= bm;
        }
    }

    /// Returns a cloned copy retaining only deltas with `committed_at <= cut` (for fork inheritance).
    pub fn truncated_at(&self, cut: Version) -> Self {
        let keep = self.deltas.partition_point(|(v, _)| *v <= cut);
        Self {
            base: self.base.clone(),
            deltas: self.deltas[..keep].to_vec(),
        }
    }

    /// Rewinds in place by dropping all deltas committed strictly after `cut` (for in-place restore).
    pub fn rewind(&mut self, cut: Version) {
        let keep = self.deltas.partition_point(|(v, _)| *v <= cut);
        self.deltas.truncate(keep);
    }

    /// Validates that every row index in `base` and every delta lies strictly below `row_count`.
    pub fn validate_row_count(&self, row_count: usize) -> Result<()> {
        if self.base.max().is_some_and(|m| (m as usize) >= row_count) {
            return Err(invalid("VersionedRetractions base contains out-of-bounds row index"));
        }
        for (_, bm) in &self.deltas {
            if bm.max().is_some_and(|m| (m as usize) >= row_count) {
                return Err(invalid("VersionedRetractions delta contains out-of-bounds row index"));
            }
        }
        Ok(())
    }

    /// Exact binary encoding for durable WAL / catalog persistence.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        self.encode_into(&mut out)?;
        Ok(out)
    }

    pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
        if self.base.is_empty() {
            write_varint_u64(0, out);
        } else {
            encode_roaring(&self.base, out)?;
        }
        write_varint_u64(self.deltas.len() as u64, out);
        for (ver, bm) in &self.deltas {
            out.extend_from_slice(&ver.0.to_le_bytes());
            encode_roaring(bm, out)?;
        }
        Ok(())
    }

    pub fn decode(input: &mut &[u8]) -> Result<Self> {
        let base_len = usize::try_from(read_varint_u64(input)?)
            .map_err(|_| invalid("VersionedRetractions base length exceeds usize"))?;
        let base = if base_len == 0 {
            RoaringBitmap::new()
        } else {
            if base_len > MAX_ROARING_BYTES {
                return Err(invalid("VersionedRetractions base roaring exceeds limit"));
            }
            let (slice, rest) = input
                .split_at_checked(base_len)
                .ok_or_else(|| invalid("VersionedRetractions base payload truncated"))?;
            *input = rest;
            let mut cursor = Cursor::new(slice);
            let bm = RoaringBitmap::deserialize_from(&mut cursor).map_err(invalid)?;
            if cursor.position() != slice.len() as u64 {
                return Err(invalid("Trailing bytes in VersionedRetractions base roaring"));
            }
            bm
        };

        let delta_count = usize::try_from(read_varint_u64(input)?)
            .map_err(|_| invalid("VersionedRetractions delta count exceeds usize"))?;
        if delta_count > MAX_RETRACT_DELTAS {
            return Err(invalid("VersionedRetractions delta count exceeds limit"));
        }
        let mut deltas = Vec::with_capacity(delta_count);
        let mut prev_ver: Option<Version> = None;
        for _ in 0..delta_count {
            let (ver_bytes, rest) = input
                .split_first_chunk::<8>()
                .ok_or_else(|| invalid("VersionedRetractions delta version truncated"))?;
            *input = rest;
            let ver = Version(u64::from_le_bytes(*ver_bytes));
            if prev_ver.is_some_and(|prev| ver <= prev) {
                return Err(invalid("VersionedRetractions deltas must be strictly ascending by Version"));
            }
            let bm = decode_roaring(input)?;
            if bm.is_empty() {
                return Err(invalid("VersionedRetractions delta bitmap must not be empty"));
            }
            prev_ver = Some(ver);
            deltas.push((ver, bm));
        }
        Ok(Self { base, deltas })
    }

    pub fn decode_exact(mut bytes: &[u8]) -> Result<Self> {
        let vr = Self::decode(&mut bytes)?;
        if !bytes.is_empty() {
            return Err(invalid("Trailing bytes in VersionedRetractions"));
        }
        Ok(vr)
    }
}

/// Native columnar time-series storage block (`RTDBTS02`) for `valid: "instant"` series.
///
/// Supports single-column series as well as multi-column measurement bundles sharing one
/// delta-of-delta timestamp stream and one portable Roaring retraction mask.
#[derive(Clone, Debug, PartialEq)]
pub struct TimeSeriesBlock {
    timestamps: Vec<i64>,
    columns: Vec<TimeSeriesNamedColumn>,
    retractions: RetractionBitmap,
}

impl TimeSeriesBlock {
    /// Transfer the decoded, non-null transaction buffers into Arrow.
    /// Callers apply visibility with slices over the original slot numbers.
    pub fn into_transaction_batch(self) -> Result<RecordBatch> {
        use arrow_buffer::OffsetBuffer;
        let len = self.timestamps.len();
        let mut arrays: Vec<(&str, ArrayRef)> = vec![
            ("_valid_from", Arc::new(TimestampMicrosecondArray::from(self.timestamps))),
        ];
        let names = ["value", "label", "metadata", "origin"];
        if self.columns.len() != names.len() || self.retractions.retracted_count() != 0 {
            return Err(invalid("Expected an unmasked transaction bundle"));
        }
        for (name, column) in names.into_iter().zip(self.columns) {
            if column.name != name || column.validity.is_some() {
                return Err(invalid("Invalid transaction column"));
            }
            let array: ArrayRef = match column.values {
                TimeSeriesColumn::Bytes { offsets, data } if name != "origin" && data.len() <= i32::MAX as usize => {
                    let offsets = ScalarBuffer::<i32>::new(Buffer::from_vec(offsets), 0, len + 1);
                    Arc::new(BinaryArray::try_new(OffsetBuffer::new(offsets), Buffer::from_vec(data), None).map_err(invalid)?)
                }
                TimeSeriesColumn::Int64(values) if name == "origin" => Arc::new(Int64Array::from(values)),
                _ => return Err(invalid("Invalid transaction buffer")),
            };
            arrays.push((name, array));
        }
        RecordBatch::try_from_iter(arrays).map_err(invalid)
    }

    /// Constructs a single-column [`TimeSeriesBlock`] (column named `"value"`) from sorted
    /// non-decreasing timestamps, a typed column, and an optional validity bitmap.
    pub fn new(
        timestamps: Vec<i64>,
        values: TimeSeriesColumn,
        validity: Option<Vec<u64>>,
    ) -> Result<Self> {
        Self::new_bundle(
            timestamps,
            vec![(DEFAULT_VALUE_COLUMN_NAME.to_owned(), values, validity)],
        )
    }

    /// Constructs a single-column [`TimeSeriesBlock`] with an explicit column name.
    pub fn new_named(
        timestamps: Vec<i64>,
        name: impl Into<String>,
        values: TimeSeriesColumn,
        validity: Option<Vec<u64>>,
    ) -> Result<Self> {
        Self::new_bundle(timestamps, vec![(name.into(), values, validity)])
    }

    /// Constructs a non-null multi-column measurement bundle sharing one timestamp stream.
    pub fn from_columns(
        timestamps: Vec<i64>,
        columns: Vec<(String, TimeSeriesColumn)>,
    ) -> Result<Self> {
        let bundle = columns
            .into_iter()
            .map(|(name, values)| (name, values, None))
            .collect();
        Self::new_bundle(timestamps, bundle)
    }

    /// Constructs a multi-column measurement bundle with optional per-column validity bitmaps.
    pub fn new_bundle(
        timestamps: Vec<i64>,
        columns: Vec<(String, TimeSeriesColumn, Option<Vec<u64>>)>,
    ) -> Result<Self> {
        if columns.is_empty() {
            return Err(invalid("TimeSeriesBlock must contain at least one value column"));
        }
        if columns.len() > u16::MAX as usize {
            return Err(invalid("TimeSeriesBlock column count exceeds u16"));
        }
        if timestamps.len() > u32::MAX as usize {
            return Err(invalid("TimeSeriesBlock row count exceeds u32"));
        }
        if timestamps.windows(2).any(|w| w[0] > w[1]) {
            return Err(invalid("TimeSeriesBlock timestamps must be sorted non-decreasing"));
        }

        let len = timestamps.len();
        let expected_words = len.div_ceil(64);
        let mut named = Vec::with_capacity(columns.len());
        for (name, values, validity) in columns {
            if name.is_empty() || name.len() > u16::MAX as usize {
                return Err(invalid("TimeSeriesBlock column name must be 1..=65535 UTF-8 bytes"));
            }
            if named.iter().any(|c: &TimeSeriesNamedColumn| c.name == name) {
                return Err(invalid(format!("Duplicate column name in TimeSeriesBlock: {name}")));
            }
            if values.len() != len {
                return Err(invalid("TimeSeriesBlock timestamp and value column lengths differ"));
            }
            let validity = if let Some(mut words) = validity {
                if words.len() != expected_words {
                    return Err(invalid("TimeSeriesBlock validity bitmap word count mismatch"));
                }
                mask_trailing_bits(&mut words, len);
                let all_valid = words.iter().map(|w| w.count_ones() as usize).sum::<usize>() == len;
                (!all_valid).then_some(words)
            } else {
                None
            };
            named.push(TimeSeriesNamedColumn { name, values, validity });
        }

        Ok(Self {
            timestamps,
            columns: named,
            retractions: RetractionBitmap::new(len),
        })
    }

    pub fn from_i64(timestamps: Vec<i64>, values: Vec<i64>) -> Result<Self> {
        Self::new(timestamps, TimeSeriesColumn::Int64(values), None)
    }

    pub fn from_f64(timestamps: Vec<i64>, values: Vec<f64>) -> Result<Self> {
        Self::new(timestamps, TimeSeriesColumn::Float64(values), None)
    }

    pub fn from_opt_i64(timestamps: Vec<i64>, values: &[Option<i64>]) -> Result<Self> {
        let mut raw = Vec::with_capacity(values.len());
        let mut validity = vec![0u64; values.len().div_ceil(64)];
        for (i, val) in values.iter().enumerate() {
            match val {
                Some(v) => {
                    raw.push(*v);
                    validity[i >> 6] |= 1u64 << (i & 63);
                }
                None => raw.push(0),
            }
        }
        Self::new(timestamps, TimeSeriesColumn::Int64(raw), Some(validity))
    }

    pub fn from_bytes<B: AsRef<[u8]>>(timestamps: Vec<i64>, values: &[B]) -> Result<Self> {
        Self::new(timestamps, TimeSeriesColumn::from_bytes(values)?, None)
    }

    pub fn from_utf8<S: AsRef<str>>(timestamps: Vec<i64>, values: &[S]) -> Result<Self> {
        Self::new(timestamps, TimeSeriesColumn::from_utf8(values)?, None)
    }

    pub fn from_bools(timestamps: Vec<i64>, values: &[bool]) -> Result<Self> {
        Self::new(timestamps, TimeSeriesColumn::from_bools(values), None)
    }

    /// Computes the canonical 32-byte SHA-256 block identity of encoded `RTDBTS02` bytes.
    pub fn content_block_id(encoded: &[u8]) -> [u8; 32] {
        Sha256::digest(encoded).into()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.timestamps.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.timestamps.is_empty()
    }

    #[inline]
    pub fn live_count(&self) -> usize {
        self.retractions.live_count()
    }

    #[inline]
    pub fn live_count_at(&self, retractions: &VersionedRetractions, cut: Version) -> usize {
        if self.retractions.retracted_count() == 0 {
            return self.len().saturating_sub(retractions.retracted_count_at(cut));
        }
        let mut combined = self.retractions.as_roaring().clone();
        combined |= retractions.effective_at(cut);
        self.len().saturating_sub(combined.len() as usize)
    }

    #[inline]
    pub fn timestamps(&self) -> &[i64] {
        &self.timestamps
    }

    /// Primary (column 0) value buffer, preserving ergonomic single-column access.
    #[inline]
    pub fn values(&self) -> &TimeSeriesColumn {
        &self.columns[0].values
    }

    #[inline]
    pub fn columns(&self) -> &[TimeSeriesNamedColumn] {
        &self.columns
    }

    #[inline]
    pub fn column_count(&self) -> usize {
        self.columns.len()
    }

    pub fn column_names(&self) -> impl Iterator<Item = &str> {
        self.columns.iter().map(|c| c.name.as_str())
    }

    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }

    pub fn column(&self, name: &str) -> Option<&TimeSeriesColumn> {
        self.column_index(name).map(|idx| &self.columns[idx].values)
    }

    pub fn column_at(&self, col_idx: usize) -> Option<&TimeSeriesColumn> {
        self.columns.get(col_idx).map(|c| &c.values)
    }

    #[inline]
    pub fn retractions(&self) -> &RetractionBitmap {
        &self.retractions
    }

    #[inline]
    pub fn is_valid(&self, index: usize) -> bool {
        self.columns[0].is_valid(index)
    }

    #[inline]
    pub fn is_valid_in(&self, col_idx: usize, row_idx: usize) -> bool {
        self.columns.get(col_idx).is_some_and(|c| c.is_valid(row_idx))
    }

    /// Approximate in-memory footprint in bytes for `MemoryBudget` reservation.
    pub fn estimated_memory_bytes(&self) -> usize {
        let cols_bytes: usize = self.columns.iter().map(TimeSeriesNamedColumn::heap_bytes).sum();
        self.timestamps.len() * std::mem::size_of::<i64>()
            + cols_bytes
            + self.retractions.estimated_memory_bytes()
            + 256
    }

    #[inline]
    fn row_retracted_at(&self, idx: usize, retractions: Option<(&VersionedRetractions, Version)>) -> bool {
        if self.retractions.is_retracted(idx) {
            return true;
        }
        if let Some((vr, cut)) = retractions {
            return vr.is_retracted_at(idx as u32, cut);
        }
        false
    }

    #[inline]
    fn range_has_retractions(&self, lo: usize, hi: usize, retractions: Option<(&VersionedRetractions, Version)>) -> bool {
        if self.retractions.has_retracted_in_range(lo, hi) {
            return true;
        }
        if let Some((vr, cut)) = retractions {
            return vr.has_retracted_in_range_at(lo, hi, cut);
        }
        false
    }

    fn find_live_row_at(&self, t: i64, retractions: Option<(&VersionedRetractions, Version)>) -> Option<usize> {
        let lo = self.timestamps.partition_point(|&ts| ts < t);
        if lo >= self.timestamps.len() || self.timestamps[lo] != t {
            return None;
        }
        let hi = lo + self.timestamps[lo..].partition_point(|&ts| ts == t);
        for idx in (lo..hi).rev() {
            if !self.row_retracted_at(idx, retractions) {
                return Some(idx);
            }
        }
        None
    }

    /// O(log N) binary search + O(1) retraction and validity check for timestamp `t` on column 0.
    pub fn point_at(&self, t: i64) -> Option<TimeSeriesValueRef<'_>> {
        self.point_entry_at(t).flatten()
    }

    /// O(log N) binary search distinguishing absent/retracted (`None`) from present-and-null (`Some(None)`).
    pub fn point_entry_at(&self, t: i64) -> Option<Option<TimeSeriesValueRef<'_>>> {
        let idx = self.find_live_row_at(t, None)?;
        Some(self.columns[0].is_valid(idx).then(|| self.columns[0].values.get(idx).expect("in-bounds")))
    }

    /// O(log N) binary search for column `col_name` at timestamp `t`.
    pub fn point_at_column(&self, t: i64, col_name: &str) -> Option<TimeSeriesValueRef<'_>> {
        self.point_entry_at_column(t, col_name).flatten()
    }

    /// O(log N) binary search for column `col_name` distinguishing absent/retracted from present-and-null.
    pub fn point_entry_at_column(&self, t: i64, col_name: &str) -> Option<Option<TimeSeriesValueRef<'_>>> {
        let col_idx = self.column_index(col_name)?;
        let idx = self.find_live_row_at(t, None)?;
        let col = &self.columns[col_idx];
        Some(col.is_valid(idx).then(|| col.values.get(idx).expect("in-bounds")))
    }

    /// MVCC cut-aware point lookup at timestamp `t` (zero-allocation O(1) retraction check).
    pub fn point_at_cut(&self, t: i64, retractions: &VersionedRetractions, cut: Version) -> Option<TimeSeriesValueRef<'_>> {
        self.point_entry_at_cut(t, retractions, cut).flatten()
    }

    /// MVCC cut-aware point entry lookup distinguishing absent/retracted from present-and-null.
    pub fn point_entry_at_cut(
        &self,
        t: i64,
        retractions: &VersionedRetractions,
        cut: Version,
    ) -> Option<Option<TimeSeriesValueRef<'_>>> {
        let idx = self.find_live_row_at(t, Some((retractions, cut)))?;
        Some(self.columns[0].is_valid(idx).then(|| self.columns[0].values.get(idx).expect("in-bounds")))
    }

    /// MVCC cut-aware point lookup for a named column in a multi-column bundle.
    pub fn point_at_column_cut(
        &self,
        t: i64,
        col_name: &str,
        retractions: &VersionedRetractions,
        cut: Version,
    ) -> Option<TimeSeriesValueRef<'_>> {
        self.point_entry_at_column_cut(t, col_name, retractions, cut).flatten()
    }

    /// MVCC cut-aware point entry lookup for a named column.
    pub fn point_entry_at_column_cut(
        &self,
        t: i64,
        col_name: &str,
        retractions: &VersionedRetractions,
        cut: Version,
    ) -> Option<Option<TimeSeriesValueRef<'_>>> {
        let col_idx = self.column_index(col_name)?;
        let idx = self.find_live_row_at(t, Some((retractions, cut)))?;
        let col = &self.columns[col_idx];
        Some(col.is_valid(idx).then(|| col.values.get(idx).expect("in-bounds")))
    }

    /// MVCC cut-aware point lookup returning every column in this bundle for the live row at `t`.
    pub fn point_bundle_at_cut(
        &self,
        t: i64,
        retractions: &VersionedRetractions,
        cut: Version,
    ) -> Option<Vec<(&str, Option<TimeSeriesValueRef<'_>>)>> {
        let idx = self.find_live_row_at(t, Some((retractions, cut)))?;
        Some(
            self.columns
                .iter()
                .map(|col| {
                    let val = col.is_valid(idx).then(|| col.values.get(idx).expect("in-bounds"));
                    (col.name.as_str(), val)
                })
                .collect(),
        )
    }

    /// O(log N) range scan over inclusive timestamp interval `[t0, t1]`, skipping retracted rows.
    pub fn range_scan(&self, t0: i64, t1: i64) -> TimeSeriesRangeIter<'_> {
        if t0 > t1 || self.timestamps.is_empty() {
            return TimeSeriesRangeIter { block: self, cur: 0, end: 0 };
        }
        let lo = self.timestamps.partition_point(|&ts| ts < t0);
        let hi = lo + self.timestamps[lo..].partition_point(|&ts| ts <= t1);
        TimeSeriesRangeIter { block: self, cur: lo, end: hi }
    }

    /// MVCC cut-aware inclusive range scan `[t0, t1]` over column 0, skipping rows retracted at `cut`.
    pub fn range_scan_at<'a>(
        &'a self,
        t0: i64,
        t1: i64,
        retractions: &'a VersionedRetractions,
        cut: Version,
    ) -> TimeSeriesCutRangeIter<'a> {
        if t0 > t1 || self.timestamps.is_empty() {
            return TimeSeriesCutRangeIter { block: self, retractions, cut, cur: 0, end: 0 };
        }
        let lo = self.timestamps.partition_point(|&ts| ts < t0);
        let hi = lo + self.timestamps[lo..].partition_point(|&ts| ts <= t1);
        TimeSeriesCutRangeIter { block: self, retractions, cut, cur: lo, end: hi }
    }

    /// Vectorized typed range scan for `Int64` primary columns over inclusive `[t0, t1]`.
    pub fn range_scan_i64(&self, t0: i64, t1: i64) -> Result<(Vec<i64>, Vec<i64>)> {
        let TimeSeriesColumn::Int64(vals) = &self.columns[0].values else {
            return Err(invalid("TimeSeriesBlock column is not Int64"));
        };
        if t0 > t1 || self.timestamps.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let lo = self.timestamps.partition_point(|&ts| ts < t0);
        let hi = lo + self.timestamps[lo..].partition_point(|&ts| ts <= t1);
        let mut out_ts = Vec::with_capacity(hi - lo);
        let mut out_val = Vec::with_capacity(hi - lo);
        for idx in lo..hi {
            if !self.retractions.is_retracted(idx) && self.is_valid(idx) {
                out_ts.push(self.timestamps[idx]);
                out_val.push(vals[idx]);
            }
        }
        Ok((out_ts, out_val))
    }

    /// Vectorized typed range scan for `Float64` primary columns over inclusive `[t0, t1]`.
    pub fn range_scan_f64(&self, t0: i64, t1: i64) -> Result<(Vec<i64>, Vec<f64>)> {
        let TimeSeriesColumn::Float64(vals) = &self.columns[0].values else {
            return Err(invalid("TimeSeriesBlock column is not Float64"));
        };
        if t0 > t1 || self.timestamps.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let lo = self.timestamps.partition_point(|&ts| ts < t0);
        let hi = lo + self.timestamps[lo..].partition_point(|&ts| ts <= t1);
        let mut out_ts = Vec::with_capacity(hi - lo);
        let mut out_val = Vec::with_capacity(hi - lo);
        for idx in lo..hi {
            if !self.retractions.is_retracted(idx) && self.is_valid(idx) {
                out_ts.push(self.timestamps[idx]);
                out_val.push(vals[idx]);
            }
        }
        Ok((out_ts, out_val))
    }

    /// O(log N) binary search + Roaring range insert to retract all rows at timestamp `t`.
    pub fn retract_point(&mut self, t: i64) -> usize {
        let lo = self.timestamps.partition_point(|&ts| ts < t);
        if lo >= self.timestamps.len() || self.timestamps[lo] != t {
            return 0;
        }
        let hi = lo + self.timestamps[lo..].partition_point(|&ts| ts == t);
        self.retractions.retract_index_range(lo, hi)
    }

    /// O(log N) range search + container-level Roaring fill to retract all rows in inclusive `[t0, t1]`.
    pub fn retract_range(&mut self, t0: i64, t1: i64) -> usize {
        if t0 > t1 || self.timestamps.is_empty() {
            return 0;
        }
        let lo = self.timestamps.partition_point(|&ts| ts < t0);
        let hi = lo + self.timestamps[lo..].partition_point(|&ts| ts <= t1);
        self.retractions.retract_index_range(lo, hi)
    }

    /// Builds a retraction mask for a batch of timestamps and merges it via Roaring bitwise OR.
    pub fn retract_batch(&mut self, timestamps: &[i64]) -> usize {
        let mask = self.build_retraction_mask(timestamps);
        self.retractions.merge_or(&mask).expect("same length bitmap")
    }

    /// Builds a [`RetractionBitmap`] matching all occurrences of `timestamps` in this block.
    pub fn build_retraction_mask(&self, timestamps: &[i64]) -> RetractionBitmap {
        let mut mask = RetractionBitmap::new(self.len());
        if timestamps.is_empty() || self.timestamps.is_empty() {
            return mask;
        }
        let mut sorted = timestamps.to_vec();
        sorted.sort_unstable();
        sorted.dedup();

        let n = self.timestamps.len();
        if sorted.len().saturating_mul(16) >= n {
            let mut i = 0usize;
            let mut j = 0usize;
            while i < n && j < sorted.len() {
                match self.timestamps[i].cmp(&sorted[j]) {
                    std::cmp::Ordering::Less => i += 1,
                    std::cmp::Ordering::Greater => j += 1,
                    std::cmp::Ordering::Equal => {
                        mask.retract_index(i);
                        i += 1;
                    }
                }
            }
        } else {
            for &t in &sorted {
                let lo = self.timestamps.partition_point(|&ts| ts < t);
                if lo < n && self.timestamps[lo] == t {
                    let hi = lo + self.timestamps[lo..].partition_point(|&ts| ts == t);
                    mask.retract_index_range(lo, hi);
                }
            }
        }
        mask
    }

    /// Builds a [`RoaringBitmap`] matching all row indices whose timestamp falls in inclusive `[t0, t1]`.
    pub fn build_range_retraction_mask(&self, t0: i64, t1: i64) -> RoaringBitmap {
        let mut bm = RoaringBitmap::new();
        if t0 > t1 || self.timestamps.is_empty() {
            return bm;
        }
        let lo = self.timestamps.partition_point(|&ts| ts < t0);
        let hi = lo + self.timestamps[lo..].partition_point(|&ts| ts <= t1);
        if lo < hi {
            bm.insert_range(lo as u32..hi as u32);
        }
        bm
    }

    /// Merges a precomputed [`RetractionBitmap`] via Roaring bitwise OR.
    pub fn merge_retractions(&mut self, mask: &RetractionBitmap) -> Result<usize> {
        self.retractions.merge_or(mask)
    }

    /// Builds a salted [`PageZoneMap`] summarizing this `valid: "instant"` block.
    pub fn to_zone_map(
        &self,
        zone_map_salt: &[u8; 32],
        labels: &[&[u8]],
        units: &[[u8; 32]],
    ) -> PageZoneMap {
        let Some((&first, &last)) = self.timestamps.first().zip(self.timestamps.last()) else {
            return PageZoneMap::empty();
        };
        let mut flags = 0u8;
        let label_bits = if labels.is_empty() {
            flags |= FLAG_HAS_UNLABELED_OR_CONTROL;
            0
        } else {
            label_mask(zone_map_salt, labels.iter().copied())
        };
        let unit_bits = unit_mask(zone_map_salt, units.iter());
        let single_unit_salted_tag = if units.len() == 1 {
            flags |= FLAG_ALL_ROWS_UNIT_BOUND | FLAG_SINGLE_UNIT_TAG;
            Some(salted_unit_tag(zone_map_salt, &units[0]))
        } else {
            if !units.is_empty() {
                flags |= FLAG_ALL_ROWS_UNIT_BOUND;
            }
            None
        };
        PageZoneMap {
            label_bloom_or_bitset: label_bits,
            erasure_unit_bloom: unit_bits,
            all_erased_before_epoch: None,
            min_valid_from: first,
            max_valid_to: last.saturating_add(1),
            flags,
            single_unit_salted_tag,
        }
    }

    /// Exports all live (non-retracted) rows of column 0 as an Arrow [`RecordBatch`] named `value_col_name`.
    pub fn to_record_batch(&self, value_col_name: &str) -> Result<RecordBatch> {
        self.to_record_batch_slice_columns(0, self.len(), &[(0, value_col_name)], None)
    }

    /// Exports all live rows of all columns in this bundle using their stored names as an Arrow [`RecordBatch`].
    pub fn to_bundle_record_batch(&self) -> Result<RecordBatch> {
        let cols: Vec<(usize, &str)> = self
            .columns
            .iter()
            .enumerate()
            .map(|(i, c)| (i, c.name.as_str()))
            .collect();
        self.to_record_batch_slice_columns(0, self.len(), &cols, None)
    }

    /// Exports live (non-retracted) rows of column 0 within inclusive `[t0, t1]` as an Arrow [`RecordBatch`].
    pub fn to_record_batch_range(&self, t0: i64, t1: i64, value_col_name: &str) -> Result<RecordBatch> {
        let (lo, hi) = self.timestamp_bounds(t0, t1);
        self.to_record_batch_slice_columns(lo, hi, &[(0, value_col_name)], None)
    }

    /// Exports live rows within inclusive `[t0, t1]` at MVCC snapshot `cut` across all columns in the bundle.
    pub fn to_record_batch_range_at(
        &self,
        t0: i64,
        t1: i64,
        retractions: &VersionedRetractions,
        cut: Version,
    ) -> Result<RecordBatch> {
        let (lo, hi) = self.timestamp_bounds(t0, t1);
        let cols: Vec<(usize, &str)> = self
            .columns
            .iter()
            .enumerate()
            .map(|(i, c)| (i, c.name.as_str()))
            .collect();
        self.to_record_batch_slice_columns(lo, hi, &cols, Some((retractions, cut)))
    }

    /// Exports live rows within inclusive `[t0, t1]` at MVCC snapshot `cut` for the requested column subset.
    pub fn to_record_batch_projected_range_at(
        &self,
        t0: i64,
        t1: i64,
        retractions: &VersionedRetractions,
        cut: Version,
        column_names: &[&str],
    ) -> Result<RecordBatch> {
        let (lo, hi) = self.timestamp_bounds(t0, t1);
        let mut cols = Vec::with_capacity(column_names.len());
        for &name in column_names {
            let idx = self
                .column_index(name)
                .ok_or_else(|| invalid(format!("Unknown column '{name}' in TimeSeriesBlock")))?;
            cols.push((idx, name));
        }
        self.to_record_batch_slice_columns(lo, hi, &cols, Some((retractions, cut)))
    }

    /// Exports live rows of column 0 within inclusive `[t0, t1]` at MVCC snapshot `cut`, naming it `value_col_name`.
    pub fn to_record_batch_range_renamed_at(
        &self,
        t0: i64,
        t1: i64,
        value_col_name: &str,
        retractions: &VersionedRetractions,
        cut: Version,
    ) -> Result<RecordBatch> {
        let (lo, hi) = self.timestamp_bounds(t0, t1);
        self.to_record_batch_slice_columns(lo, hi, &[(0, value_col_name)], Some((retractions, cut)))
    }

    fn timestamp_bounds(&self, t0: i64, t1: i64) -> (usize, usize) {
        if t0 > t1 || self.timestamps.is_empty() {
            return (0, 0);
        }
        let lo = self.timestamps.partition_point(|&ts| ts < t0);
        let hi = lo + self.timestamps[lo..].partition_point(|&ts| ts <= t1);
        (lo, hi)
    }

    fn to_record_batch_slice_columns(
        &self,
        lo: usize,
        hi: usize,
        projected: &[(usize, &str)],
        retractions: Option<(&VersionedRetractions, Version)>,
    ) -> Result<RecordBatch> {
        let mut fields = Vec::with_capacity(projected.len() + 1);
        fields.push(Field::new("_valid_from", DataType::Timestamp(TimeUnit::Microsecond, None), false));
        for &(col_idx, out_name) in projected {
            let col = &self.columns[col_idx];
            fields.push(Field::new(out_name, col.values.value_type().arrow_type(), col.validity.is_some()));
        }
        let schema = Arc::new(Schema::new(fields));

        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(projected.len() + 1);
        if lo == hi || !self.range_has_retractions(lo, hi, retractions) {
            let ts_array: ArrayRef = Arc::new(TimestampMicrosecondArray::new(
                ScalarBuffer::from(self.timestamps[lo..hi].to_vec()),
                None,
            ));
            arrays.push(ts_array);
            for &(col_idx, _) in projected {
                arrays.push(self.columns[col_idx].to_arrow_slice_contiguous(lo, hi));
            }
        } else {
            let mut live_indices = Vec::with_capacity(hi - lo);
            let mut ts_vec = Vec::with_capacity(hi - lo);
            for i in lo..hi {
                if !self.row_retracted_at(i, retractions) {
                    live_indices.push(i);
                    ts_vec.push(self.timestamps[i]);
                }
            }
            arrays.push(Arc::new(TimestampMicrosecondArray::from(ts_vec)));
            for &(col_idx, _) in projected {
                arrays.push(self.columns[col_idx].to_arrow_indices(&live_indices));
            }
        }

        RecordBatch::try_new(schema, arrays).map_err(invalid)
    }

    /// Constructs a single-column [`TimeSeriesBlock`] from an Arrow [`RecordBatch`].
    pub fn from_record_batch(batch: &RecordBatch, ts_col: &str, value_col: &str) -> Result<Self> {
        Self::from_record_batch_bundle(batch, ts_col, &[value_col])
    }

    /// Constructs a multi-column [`TimeSeriesBlock`] measurement bundle from an Arrow [`RecordBatch`].
    pub fn from_record_batch_bundle(
        batch: &RecordBatch,
        ts_col: &str,
        value_cols: &[&str],
    ) -> Result<Self> {
        if value_cols.is_empty() {
            return Err(invalid("TimeSeriesBlock requires at least one value column"));
        }
        let schema = batch.schema();
        let ts_idx = schema.index_of(ts_col).map_err(invalid)?;
        let ts_arr = batch.column(ts_idx);
        let timestamps: Vec<i64> = if let Some(arr) = ts_arr.as_any().downcast_ref::<TimestampMicrosecondArray>() {
            if arr.null_count() != 0 {
                return Err(invalid("TimeSeriesBlock timestamp column must not contain nulls"));
            }
            arr.values().to_vec()
        } else if let Some(arr) = ts_arr.as_any().downcast_ref::<Int64Array>() {
            if arr.null_count() != 0 {
                return Err(invalid("TimeSeriesBlock timestamp column must not contain nulls"));
            }
            arr.values().to_vec()
        } else {
            return Err(invalid("TimeSeriesBlock timestamp column must be Timestamp(Microsecond) or Int64"));
        };

        let len = timestamps.len();
        let mut cols = Vec::with_capacity(value_cols.len());
        for &col_name in value_cols {
            let val_idx = schema.index_of(col_name).map_err(invalid)?;
            let (col, validity) = TimeSeriesColumn::from_arrow_array(batch.column(val_idx).as_ref(), len)?;
            cols.push((col_name.to_owned(), col, validity));
        }

        Self::new_bundle(timestamps, cols)
    }

    /// Encodes this block into the compact `RTDBTS02` binary format.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        self.encode_into(&mut out)?;
        Ok(out)
    }

    /// Encodes this block into `out`.
    pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
        let row_count = u32::try_from(self.timestamps.len())
            .map_err(|_| invalid("TimeSeriesBlock row count exceeds u32"))?;
        let column_count = u16::try_from(self.columns.len())
            .map_err(|_| invalid("TimeSeriesBlock column count exceeds u16"))?;

        let mut ts_bytes = Vec::with_capacity(self.timestamps.len() * 2 + 16);
        encode_timestamps_dod(&self.timestamps, &mut ts_bytes);
        let ts_len = u32::try_from(ts_bytes.len())
            .map_err(|_| invalid("Encoded timestamp buffer exceeds u32"))?;

        let mut block_flags = 0u8;
        if self.retractions.retracted_count() > 0 {
            block_flags |= BLOCK_FLAG_HAS_RETRACTIONS;
        }

        let (first, last) = self
            .timestamps
            .first()
            .zip(self.timestamps.last())
            .map_or((0, 0), |(&first, &last)| (first, last));

        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&row_count.to_le_bytes());
        out.extend_from_slice(&column_count.to_le_bytes());
        out.push(self.columns[0].values.value_type() as u8);
        out.push(block_flags);
        out.extend_from_slice(&first.to_le_bytes());
        out.extend_from_slice(&last.to_le_bytes());
        out.extend_from_slice(&ts_len.to_le_bytes());
        out.extend_from_slice(&ts_bytes);

        for col in &self.columns {
            let name_bytes = col.name.as_bytes();
            let name_len = u16::try_from(name_bytes.len())
                .map_err(|_| invalid("TimeSeriesBlock column name exceeds u16"))?;
            let mut raw_payload = Vec::new();
            col.values.encode_raw(&mut raw_payload);

            let mut col_flags = 0u8;
            if col.validity.is_some() {
                col_flags |= COL_FLAG_HAS_VALIDITY;
            }
            let (payload_bytes, uncompressed_len) = if raw_payload.len() >= 64 {
                match zstd::bulk::compress(&raw_payload, 1) {
                    Ok(compressed) if compressed.len() + 4 < raw_payload.len() => {
                        col_flags |= COL_FLAG_PAYLOAD_ZSTD;
                        (compressed, raw_payload.len())
                    }
                    _ => (raw_payload, 0),
                }
            } else {
                (raw_payload, 0)
            };

            out.extend_from_slice(&name_len.to_le_bytes());
            out.extend_from_slice(name_bytes);
            out.push(col.values.value_type() as u8);
            out.push(col_flags);

            if let Some(validity) = &col.validity {
                for &w in validity {
                    out.extend_from_slice(&w.to_le_bytes());
                }
            }
            if (col_flags & COL_FLAG_PAYLOAD_ZSTD) != 0 {
                let uncomp_u32 = u32::try_from(uncompressed_len)
                    .map_err(|_| invalid("Uncompressed TimeSeriesBlock payload exceeds u32"))?;
                out.extend_from_slice(&uncomp_u32.to_le_bytes());
            }
            let payload_len = u32::try_from(payload_bytes.len())
                .map_err(|_| invalid("TimeSeriesBlock payload exceeds u32"))?;
            out.extend_from_slice(&payload_len.to_le_bytes());
            out.extend_from_slice(&payload_bytes);
        }

        if (block_flags & BLOCK_FLAG_HAS_RETRACTIONS) != 0 {
            self.retractions.encode_into(out)?;
        }
        Ok(())
    }

    /// Decodes an `RTDBTS02` binary buffer into a [`TimeSeriesBlock`].
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        Self::decode_with_payload_size(bytes).map(|(block, _)| block)
    }

    /// The sum of the column extents before compression, including any
    /// excess space declared for decompression. Immutable block admission
    /// can retain this to reserve scratch before a later decode.
    pub fn decode_with_payload_size(bytes: &[u8]) -> Result<(Self, u64)> {
        let parsed = Parsed::of(bytes, false)?;
        let row_count = parsed.timestamps.len();
        let mut columns = Vec::with_capacity(parsed.columns.len());
        for raw_col in parsed.columns {
            let values = TimeSeriesColumn::decode_raw(raw_col.value_type, row_count, &raw_col.payload)?;
            columns.push((raw_col.name, values, raw_col.validity));
        }
        let mut block = Self::new_bundle(parsed.timestamps, columns)?;
        block.retractions = parsed.retractions;
        Ok((block, parsed.payload_bytes))
    }

    /// The live, non-null rows of the primary `Float64` column of `bytes` within inclusive `[t0, t1]`,
    /// as [`Self::range_scan_f64`] of the decoded block answers.
    ///
    /// A block whose header lies outside the range is answered from its 36-byte header alone,
    /// any secondary columns are skipped without decompression, and the `Float64` Gorilla XOR stream
    /// is decoded only up to the last row in range.
    pub fn decode_range_f64(bytes: &[u8], t0: i64, t1: i64) -> Result<(Vec<i64>, Vec<f64>)> {
        let header = TimeSeriesHeader::peek(bytes)?;
        if header.value_type != TimeSeriesValueType::Float64 {
            return Err(invalid("TimeSeriesBlock column is not Float64"));
        }
        if !header.overlaps(t0, t1) {
            return Ok((Vec::new(), Vec::new()));
        }
        let parsed = Parsed::of(bytes, true)?;
        let timestamps = &parsed.timestamps;
        let primary = parsed
            .columns
            .first()
            .ok_or_else(|| invalid("TimeSeriesBlock has no primary column"))?;
        let lo = timestamps.partition_point(|&ts| ts < t0);
        let hi = lo + timestamps[lo..].partition_point(|&ts| ts <= t1);
        let mut values = crate::float_xor::XorFloatDecoder::new(&primary.payload, timestamps.len());
        let (mut out_ts, mut out_val) = (Vec::with_capacity(hi - lo), Vec::with_capacity(hi - lo));
        for idx in 0..hi {
            let bits = values.next_bits()?.ok_or_else(|| invalid("TimeSeriesBlock Float64 stream ends early"))?;
            let valid = primary.validity.as_ref().is_none_or(|words| (words[idx >> 6] >> (idx & 63)) & 1 != 0);
            if idx >= lo && valid && !parsed.retractions.is_retracted(idx) {
                out_ts.push(timestamps[idx]);
                out_val.push(f64::from_bits(bits));
            }
        }
        Ok((out_ts, out_val))
    }
}

/// The fixed 36-byte header of an `RTDBTS02` block, read without decoding its body.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimeSeriesHeader {
    pub row_count: u32,
    pub column_count: u16,
    /// Value type of the primary column (column 0).
    pub value_type: TimeSeriesValueType,
    flags: u8,
    /// The block's first timestamp, `0` for an empty block.
    pub first: i64,
    /// The block's last timestamp, `0` for an empty block.
    pub last: i64,
    ts_len: u32,
}

impl TimeSeriesHeader {
    /// Reads the header of an `RTDBTS02` block from its first 36 bytes.
    pub fn peek(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < HEADER_LEN || !bytes.starts_with(MAGIC) {
            return Err(invalid("Invalid or truncated RTDBTS02 TimeSeriesBlock header"));
        }
        let u16_at = |at: usize| u16::from_le_bytes(bytes[at..at + 2].try_into().expect("2 bytes"));
        let u32_at = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().expect("4 bytes"));
        let i64_at = |at: usize| i64::from_le_bytes(bytes[at..at + 8].try_into().expect("8 bytes"));
        let header = Self {
            row_count: u32_at(8),
            column_count: u16_at(12),
            value_type: TimeSeriesValueType::from_byte(bytes[14])?,
            flags: bytes[15],
            first: i64_at(16),
            last: i64_at(24),
            ts_len: u32_at(32),
        };
        if header.column_count == 0 {
            return Err(invalid("TimeSeriesBlock header declares zero columns"));
        }
        if (header.flags & !KNOWN_BLOCK_FLAGS) != 0 {
            return Err(invalid("Unknown TimeSeriesBlock flags"));
        }
        if header.first > header.last || (header.row_count == 0 && (header.first, header.last) != (0, 0)) {
            return Err(invalid("TimeSeriesBlock header bounds are not its timestamps'"));
        }
        Ok(header)
    }

    /// Whether the block may hold a row within inclusive `[t0, t1]`.
    pub fn overlaps(&self, t0: i64, t1: i64) -> bool {
        self.row_count > 0 && t0 <= t1 && self.first <= t1 && self.last >= t0
    }
}

struct ParsedColumn<'a> {
    name: String,
    value_type: TimeSeriesValueType,
    validity: Option<Vec<u64>>,
    payload: std::borrow::Cow<'a, [u8]>,
}

/// The parsed sections of an `RTDBTS02` block with column payloads decompressed (or skipped when `primary_only`).
struct Parsed<'a> {
    payload_bytes: u64,
    timestamps: Vec<i64>,
    columns: Vec<ParsedColumn<'a>>,
    retractions: RetractionBitmap,
}

impl<'a> Parsed<'a> {
    fn of(bytes: &'a [u8], primary_only: bool) -> Result<Self> {
        let header = TimeSeriesHeader::peek(bytes)?;
        let row_count = header.row_count as usize;
        let column_count = header.column_count as usize;
        let mut rest = &bytes[HEADER_LEN..];

        let (ts_slice, after_ts) = rest
            .split_at_checked(header.ts_len as usize)
            .ok_or_else(|| invalid("TimeSeriesBlock timestamps truncated"))?;
        rest = after_ts;
        let timestamps = decode_timestamps_dod(row_count, ts_slice)?;
        let bounds = timestamps
            .first()
            .zip(timestamps.last())
            .map_or((0, 0), |(&first, &last)| (first, last));
        if bounds != (header.first, header.last) {
            return Err(invalid("TimeSeriesBlock header bounds are not its timestamps'"));
        }

        let mut payload_bytes = 0u64;
        let mut columns = Vec::with_capacity(if primary_only { 1 } else { column_count });
        for col_idx in 0..column_count {
            let (nlen_bytes, after_nlen) = rest
                .split_first_chunk::<2>()
                .ok_or_else(|| invalid("TimeSeriesBlock column name length truncated"))?;
            let name_len = u16::from_le_bytes(*nlen_bytes) as usize;
            if name_len == 0 {
                return Err(invalid("TimeSeriesBlock column name must not be empty"));
            }
            let (name_slice, after_name) = after_nlen
                .split_at_checked(name_len)
                .ok_or_else(|| invalid("TimeSeriesBlock column name truncated"))?;
            let name = std::str::from_utf8(name_slice)
                .map_err(|_| invalid("TimeSeriesBlock column name is not valid UTF-8"))?;

            let (&[vt_byte, col_flags], after_meta) = after_name
                .split_first_chunk::<2>()
                .ok_or_else(|| invalid("TimeSeriesBlock column header truncated"))?;
            rest = after_meta;
            let value_type = TimeSeriesValueType::from_byte(vt_byte)?;
            if col_idx == 0 && value_type != header.value_type {
                return Err(invalid("TimeSeriesBlock header primary value type disagrees with column 0"));
            }
            if (col_flags & !KNOWN_COL_FLAGS) != 0 {
                return Err(invalid("Unknown TimeSeriesBlock column flags"));
            }

            let skip_decode = primary_only && col_idx > 0;
            let validity = if (col_flags & COL_FLAG_HAS_VALIDITY) != 0 {
                let word_count = row_count.div_ceil(64);
                let byte_len = word_count
                    .checked_mul(8)
                    .ok_or_else(|| invalid("TimeSeriesBlock validity size overflow"))?;
                let (val_slice, after_val) = rest
                    .split_at_checked(byte_len)
                    .ok_or_else(|| invalid("TimeSeriesBlock validity bitmap truncated"))?;
                rest = after_val;
                if skip_decode {
                    None
                } else {
                    let mut words = Vec::with_capacity(word_count);
                    for chunk in val_slice.chunks_exact(8) {
                        words.push(u64::from_le_bytes(chunk.try_into().expect("8 bytes")));
                    }
                    mask_trailing_bits(&mut words, row_count);
                    Some(words)
                }
            } else {
                None
            };

            let uncompressed_len = if (col_flags & COL_FLAG_PAYLOAD_ZSTD) != 0 {
                let (len_bytes, after_len) = rest
                    .split_first_chunk::<4>()
                    .ok_or_else(|| invalid("TimeSeriesBlock uncompressed length truncated"))?;
                rest = after_len;
                let len = u32::from_le_bytes(*len_bytes) as usize;
                if len > MAX_DECOMPRESSED_PAYLOAD_BYTES {
                    return Err(invalid("TimeSeriesBlock decompressed payload exceeds limit"));
                }
                Some(len)
            } else {
                None
            };

            let (plen_bytes, after_plen) = rest
                .split_first_chunk::<4>()
                .ok_or_else(|| invalid("TimeSeriesBlock payload length truncated"))?;
            let payload_len = u32::from_le_bytes(*plen_bytes) as usize;
            let (payload_slice, after_payload) = after_plen
                .split_at_checked(payload_len)
                .ok_or_else(|| invalid("TimeSeriesBlock payload truncated"))?;
            rest = after_payload;

            if skip_decode {
                continue;
            }
            payload_bytes = payload_bytes.saturating_add(uncompressed_len.unwrap_or(payload_len) as u64);
            let payload = match uncompressed_len {
                Some(uncomp) => std::borrow::Cow::Owned(
                    zstd::bulk::decompress(payload_slice, uncomp)
                        .map_err(|e| invalid(format!("TimeSeriesBlock zstd decompression failed: {e}")))?,
                ),
                None => std::borrow::Cow::Borrowed(payload_slice),
            };
            columns.push(ParsedColumn {
                name: name.to_owned(),
                value_type,
                validity,
                payload,
            });
        }

        let retractions = if (header.flags & BLOCK_FLAG_HAS_RETRACTIONS) != 0 {
            RetractionBitmap::decode(row_count, &mut rest)?
        } else {
            RetractionBitmap::new(row_count)
        };

        if !rest.is_empty() {
            return Err(invalid("Trailing bytes in TimeSeriesBlock"));
        }
        Ok(Self { timestamps, columns, retractions, payload_bytes })
    }
}

/// A streaming writer that cuts one `Float64` series, row by row, into sealed `RTDBTS02` blocks of at most `rows_per_block`
/// rows each, every block carrying its first and last timestamps so a range read skips it from its header.
pub struct Float64BlockWriter {
    rows_per_block: usize,
    timestamps: Vec<i64>,
    values: Vec<f64>,
    last: Option<i64>,
}

impl Float64BlockWriter {
    /// A writer sealing a block every `rows_per_block` rows; refuses zero rows a block.
    pub fn new(rows_per_block: usize) -> Result<Self> {
        if rows_per_block == 0 || rows_per_block > u32::MAX as usize {
            return Err(invalid("A TimeSeriesBlock writer needs between one and u32::MAX rows a block"));
        }
        Ok(Self { rows_per_block, timestamps: Vec::new(), values: Vec::new(), last: None })
    }

    /// Appends one row, returning the sealed block it completes; refuses a timestamp below the series' last.
    pub fn push(&mut self, timestamp: i64, value: f64) -> Result<Option<Vec<u8>>> {
        if self.last.is_some_and(|last| timestamp < last) {
            return Err(invalid("TimeSeriesBlock timestamps must be sorted non-decreasing"));
        }
        self.last = Some(timestamp);
        self.timestamps.push(timestamp);
        self.values.push(value);
        if self.timestamps.len() < self.rows_per_block {
            return Ok(None);
        }
        self.seal().map(Some)
    }

    /// Seals the rows not yet in a block, `None` when there are none.
    pub fn finish(mut self) -> Result<Option<Vec<u8>>> {
        if self.timestamps.is_empty() {
            return Ok(None);
        }
        self.seal().map(Some)
    }

    fn seal(&mut self) -> Result<Vec<u8>> {
        let timestamps = std::mem::take(&mut self.timestamps);
        let values = std::mem::take(&mut self.values);
        TimeSeriesBlock::from_f64(timestamps, values)?.encode()
    }
}

/// The live, non-null rows within inclusive `[t0, t1]` of a `Float64` series stored as ascending `RTDBTS02` `blocks`,
/// skipping from its header every block outside the range.
pub fn scan_f64_blocks<'a>(blocks: impl IntoIterator<Item = &'a [u8]>, t0: i64, t1: i64) -> Result<(Vec<i64>, Vec<f64>)> {
    let (mut out_ts, mut out_val) = (Vec::new(), Vec::new());
    for block in blocks {
        let (ts, values) = TimeSeriesBlock::decode_range_f64(block, t0, t1)?;
        out_ts.extend(ts);
        out_val.extend(values);
    }
    Ok((out_ts, out_val))
}

/// Iterator returned by [`TimeSeriesBlock::range_scan`], yielding live `(timestamp, Option<value>)` pairs for column 0.
pub struct TimeSeriesRangeIter<'a> {
    block: &'a TimeSeriesBlock,
    cur: usize,
    end: usize,
}

impl<'a> Iterator for TimeSeriesRangeIter<'a> {
    type Item = (i64, Option<TimeSeriesValueRef<'a>>);

    fn next(&mut self) -> Option<Self::Item> {
        while self.cur < self.end {
            let idx = self.cur;
            self.cur += 1;
            if !self.block.retractions.is_retracted(idx) {
                let ts = self.block.timestamps[idx];
                let val = self
                    .block
                    .columns[0]
                    .is_valid(idx)
                    .then(|| self.block.columns[0].values.get(idx).expect("in-bounds"));
                return Some((ts, val));
            }
        }
        None
    }
}

/// MVCC cut-aware iterator returned by [`TimeSeriesBlock::range_scan_at`].
pub struct TimeSeriesCutRangeIter<'a> {
    block: &'a TimeSeriesBlock,
    retractions: &'a VersionedRetractions,
    cut: Version,
    cur: usize,
    end: usize,
}

impl<'a> Iterator for TimeSeriesCutRangeIter<'a> {
    type Item = (i64, Option<TimeSeriesValueRef<'a>>);

    fn next(&mut self) -> Option<Self::Item> {
        while self.cur < self.end {
            let idx = self.cur;
            self.cur += 1;
            if !self.block.row_retracted_at(idx, Some((self.retractions, self.cut))) {
                let ts = self.block.timestamps[idx];
                let val = self
                    .block
                    .columns[0]
                    .is_valid(idx)
                    .then(|| self.block.columns[0].values.get(idx).expect("in-bounds"));
                return Some((ts, val));
            }
        }
        None
    }
}

fn encode_roaring(bitmap: &RoaringBitmap, out: &mut Vec<u8>) -> Result<()> {
    let mut buf = Vec::with_capacity(bitmap.serialized_size());
    bitmap.serialize_into(&mut buf).map_err(invalid)?;
    write_varint_u64(buf.len() as u64, out);
    out.extend_from_slice(&buf);
    Ok(())
}

fn decode_roaring(input: &mut &[u8]) -> Result<RoaringBitmap> {
    let byte_len = usize::try_from(read_varint_u64(input)?)
        .map_err(|_| invalid("RoaringBitmap length exceeds usize"))?;
    if byte_len > MAX_ROARING_BYTES {
        return Err(invalid("RoaringBitmap serialized payload exceeds limit"));
    }
    let (slice, rest) = input
        .split_at_checked(byte_len)
        .ok_or_else(|| invalid("RoaringBitmap payload truncated"))?;
    *input = rest;
    let mut cursor = Cursor::new(slice);
    let bitmap = RoaringBitmap::deserialize_from(&mut cursor).map_err(invalid)?;
    if cursor.position() != slice.len() as u64 {
        return Err(invalid("Trailing bytes inside RoaringBitmap payload"));
    }
    Ok(bitmap)
}

fn words_as_le_bytes(words: &[u64]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(words.len() * 8);
    for &w in words {
        bytes.extend_from_slice(&w.to_le_bytes());
    }
    bytes
}

/// Encodes non-decreasing `i64` timestamps using delta-of-delta zigzag varint encoding.
pub fn encode_timestamps_dod(timestamps: &[i64], out: &mut Vec<u8>) {
    let Some(&t0) = timestamps.first() else {
        return;
    };
    write_varint_u128(zigzag_encode_i128(i128::from(t0)), out);
    if timestamps.len() == 1 {
        return;
    }
    let mut prev_ts = i128::from(timestamps[1]);
    let mut prev_delta = prev_ts - i128::from(t0);
    write_varint_u128(zigzag_encode_i128(prev_delta), out);

    for &ts in &timestamps[2..] {
        let cur = i128::from(ts);
        let delta = cur - prev_ts;
        let dod = delta - prev_delta;
        write_varint_u128(zigzag_encode_i128(dod), out);
        prev_ts = cur;
        prev_delta = delta;
    }
}

/// Decodes `count` delta-of-delta zigzag varint encoded `i64` timestamps.
pub fn decode_timestamps_dod(count: usize, mut input: &[u8]) -> Result<Vec<i64>> {
    if count == 0 {
        if !input.is_empty() {
            return Err(invalid("Trailing bytes in empty timestamp buffer"));
        }
        return Ok(Vec::new());
    }
    let mut out = Vec::with_capacity(count);
    let t0_wide = zigzag_decode_i128(read_varint_u128(&mut input)?);
    let t0 = i64::try_from(t0_wide).map_err(|_| invalid("Initial timestamp out of i64 range"))?;
    out.push(t0);
    if count == 1 {
        if !input.is_empty() {
            return Err(invalid("Trailing bytes in single-timestamp buffer"));
        }
        return Ok(out);
    }

    let mut prev_delta = zigzag_decode_i128(read_varint_u128(&mut input)?);
    let mut prev_ts = t0_wide
        .checked_add(prev_delta)
        .ok_or_else(|| invalid("Timestamp delta overflow"))?;
    let t1 = i64::try_from(prev_ts).map_err(|_| invalid("Timestamp out of i64 range"))?;
    if t1 < t0 {
        return Err(invalid("Decoded timestamps are not non-decreasing"));
    }
    out.push(t1);

    for _ in 2..count {
        let dod = zigzag_decode_i128(read_varint_u128(&mut input)?);
        let delta = prev_delta
            .checked_add(dod)
            .ok_or_else(|| invalid("Timestamp delta-of-delta overflow"))?;
        let cur = prev_ts
            .checked_add(delta)
            .ok_or_else(|| invalid("Timestamp sum overflow"))?;
        let ts = i64::try_from(cur).map_err(|_| invalid("Timestamp out of i64 range"))?;
        if ts < *out.last().expect("non-empty") {
            return Err(invalid("Decoded timestamps are not non-decreasing"));
        }
        out.push(ts);
        prev_ts = cur;
        prev_delta = delta;
    }

    if !input.is_empty() {
        return Err(invalid("Trailing bytes after decoded timestamps"));
    }
    Ok(out)
}

#[inline]
const fn zigzag_encode_i128(v: i128) -> u128 {
    ((v << 1) ^ (v >> 127)) as u128
}

#[inline]
const fn zigzag_decode_i128(u: u128) -> i128 {
    ((u >> 1) as i128) ^ -((u & 1) as i128)
}

#[inline]
fn write_varint_u128(mut v: u128, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push((v as u8 & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
fn read_varint_u128(input: &mut &[u8]) -> Result<u128> {
    let mut result = 0u128;
    let mut shift = 0u32;
    loop {
        let (&byte, rest) = input
            .split_first()
            .ok_or_else(|| invalid("Truncated varint in TimeSeriesBlock"))?;
        *input = rest;
        if shift >= 128 || (shift == 126 && byte > 3) {
            return Err(invalid("Varint overflow in TimeSeriesBlock"));
        }
        result |= u128::from(byte & 0x7F) << shift;
        if (byte & 0x80) == 0 {
            return Ok(result);
        }
        shift += 7;
    }
}

#[inline]
fn write_varint_u64(mut v: u64, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push((v as u8 & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
fn read_varint_u64(input: &mut &[u8]) -> Result<u64> {
    let mut result = 0u64;
    let mut shift = 0u32;
    loop {
        let (&byte, rest) = input
            .split_first()
            .ok_or_else(|| invalid("Truncated u64 varint in TimeSeriesBlock"))?;
        *input = rest;
        if shift >= 64 || (shift == 63 && byte > 1) {
            return Err(invalid("u64 varint overflow in TimeSeriesBlock"));
        }
        result |= u64::from(byte & 0x7F) << shift;
        if (byte & 0x80) == 0 {
            return Ok(result);
        }
        shift += 7;
    }
}

fn mask_trailing_bits(words: &mut [u64], len: usize) {
    let rem = len & 63;
    if rem != 0 {
        if let Some(last) = words.last_mut() {
            *last &= (1u64 << rem) - 1;
        }
    }
}

fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_EVENT_DATA, message.to_string())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn roaring_retraction_bitmap_serializes_single_point_in_65536_rows_under_32_bytes() {
        let mut bm = RetractionBitmap::new(65_536);
        assert!(bm.retract_index(42_123));
        assert!(!bm.retract_index(42_123));
        assert_eq!(bm.retracted_count(), 1);
        assert_eq!(bm.live_count(), 65_535);
        assert!(bm.is_retracted(42_123));
        assert!(!bm.is_retracted(42_122));

        let encoded = bm.encode().unwrap();
        assert!(
            encoded.len() < 32,
            "Expected < 32 bytes for 1 retraction in 65,536 rows, got {} bytes",
            encoded.len()
        );
        assert!(bm.estimated_memory_bytes() < 32);

        let mut slice = encoded.as_slice();
        let decoded = RetractionBitmap::decode(65_536, &mut slice).unwrap();
        assert!(slice.is_empty());
        assert_eq!(decoded, bm);

        // Out-of-bounds bit is refused.
        let mut oob = RoaringBitmap::new();
        oob.insert(65_536);
        assert!(RetractionBitmap::from_roaring(65_536, oob).is_err());
    }

    #[test]
    fn versioned_retractions_enforce_exact_mvcc_snapshot_isolation_and_compaction() {
        let timestamps: Vec<i64> = (0..1_000).map(|i| 1_000 + i * 10).collect();
        let values: Vec<i64> = (0..1_000).map(|i| i * 3).collect();
        let block = TimeSeriesBlock::from_i64(timestamps.clone(), values.clone()).unwrap();
        let block_id = TimeSeriesBlock::content_block_id(&block.encode().unwrap());

        let mut vr = VersionedRetractions::empty();
        // Retract rows 100..200 at Version(8) and rows 500..600 at Version(12).
        let mut delta_v8 = RoaringBitmap::new();
        delta_v8.insert_range(100..200);
        assert_eq!(vr.record_delta(Version(8), delta_v8.clone()), 100);

        // Re-recording overlapping rows at Version(8) counts only newly retracted rows.
        let mut delta_v8_extra = RoaringBitmap::new();
        delta_v8_extra.insert_range(150..250);
        assert_eq!(vr.record_delta(Version(8), delta_v8_extra), 50);

        let mut delta_v12 = RoaringBitmap::new();
        delta_v12.insert_range(500..600);
        assert_eq!(vr.record_delta(Version(12), delta_v12), 100);

        // CutRetractionDelta binary round-trip.
        let wire_delta = CutRetractionDelta {
            block_id,
            committed_at: Version(8),
            retracted: delta_v8,
        };
        assert_eq!(CutRetractionDelta::decode_exact(&wire_delta.encode().unwrap()).unwrap(), wire_delta);

        // VersionedRetractions binary round-trip.
        let decoded_vr = VersionedRetractions::decode_exact(&vr.encode().unwrap()).unwrap();
        assert_eq!(decoded_vr, vr);

        // Snapshot at cut = 5 sees ALL rows live (including 100..250 and 500..600).
        assert!(!decoded_vr.is_retracted_at(150, Version(5)));
        assert_eq!(decoded_vr.effective_at(Version(5)).len(), 0);
        assert_eq!(block.point_at_cut(timestamps[150], &decoded_vr, Version(5)), Some(TimeSeriesValueRef::Int64(values[150])));
        assert_eq!(block.range_scan_at(timestamps[0], timestamps[999], &decoded_vr, Version(5)).count(), 1_000);
        assert_eq!(block.to_record_batch_range_at(timestamps[0], timestamps[999], &decoded_vr, Version(5)).unwrap().num_rows(), 1_000);

        // Snapshot at cut = 8 hides rows 100..250, keeps 500..600 live.
        assert!(decoded_vr.is_retracted_at(150, Version(8)));
        assert!(!decoded_vr.is_retracted_at(550, Version(8)));
        assert_eq!(decoded_vr.effective_at(Version(8)).len(), 150);
        assert_eq!(block.point_at_cut(timestamps[150], &decoded_vr, Version(8)), None);
        assert_eq!(block.point_at_cut(timestamps[550], &decoded_vr, Version(8)), Some(TimeSeriesValueRef::Int64(values[550])));
        assert_eq!(block.range_scan_at(timestamps[0], timestamps[999], &decoded_vr, Version(8)).count(), 850);
        assert_eq!(block.to_record_batch_range_at(timestamps[0], timestamps[999], &decoded_vr, Version(8)).unwrap().num_rows(), 850);

        // Snapshot at cut = 12 hides both 100..250 and 500..600.
        assert_eq!(decoded_vr.effective_at(Version(12)).len(), 250);
        assert_eq!(block.point_at_cut(timestamps[550], &decoded_vr, Version(12)), None);
        assert_eq!(block.to_record_batch_range_at(timestamps[0], timestamps[999], &decoded_vr, Version(12)).unwrap().num_rows(), 750);

        // Compact through Version(8): folds Version(8) delta into base, keeps Version(12) delta.
        let mut compacted = decoded_vr.clone();
        compacted.compact_through(Version(8));
        assert_eq!(compacted.base().len(), 150);
        assert_eq!(compacted.deltas().len(), 1);
        assert_eq!(compacted.deltas()[0].0, Version(12));
        assert_eq!(compacted.effective_at(Version(8)), decoded_vr.effective_at(Version(8)));
        assert_eq!(compacted.effective_at(Version(12)), decoded_vr.effective_at(Version(12)));
        assert_eq!(VersionedRetractions::decode_exact(&compacted.encode().unwrap()).unwrap(), compacted);
    }

    #[test]
    fn multi_column_rtdbts02_bundle_round_trips_and_projects_record_batches_at_cuts() {
        let ts = vec![1_000, 2_000, 3_000, 4_000, 5_000];
        let temp = TimeSeriesColumn::Float64(vec![20.5, 21.0, 21.25, 22.0, 22.5]);
        let cpu = TimeSeriesColumn::Int64(vec![10, 0, 30, 40, 50]);
        let cpu_validity = Some(vec![0b11101u64]); // row 1 is null
        let tag = TimeSeriesColumn::from_utf8(&["ok", "warn", "ok", "hot", "ok"]).unwrap();
        let active = TimeSeriesColumn::from_bools(&[true, true, false, true, true]);

        let block = TimeSeriesBlock::new_bundle(
            ts.clone(),
            vec![
                ("temp".to_owned(), temp, None),
                ("cpu".to_owned(), cpu, cpu_validity),
                ("tag".to_owned(), tag, None),
                ("active".to_owned(), active, None),
            ],
        )
        .unwrap();

        let encoded = block.encode().unwrap();
        assert_eq!(&encoded[0..8], b"RTDBTS02");
        let header = TimeSeriesHeader::peek(&encoded).unwrap();
        assert_eq!(header.row_count, 5);
        assert_eq!(header.column_count, 4);
        assert_eq!(header.value_type, TimeSeriesValueType::Float64);
        assert_eq!((header.first, header.last), (1_000, 5_000));

        // Primary Float64 range decode skips secondary columns cleanly.
        let (f_ts, f_vals) = TimeSeriesBlock::decode_range_f64(&encoded, 2_000, 4_000).unwrap();
        assert_eq!(f_ts, vec![2_000, 3_000, 4_000]);
        assert_eq!(f_vals, vec![21.0, 21.25, 22.0]);

        let decoded = TimeSeriesBlock::decode(&encoded).unwrap();
        assert_eq!(decoded, block);
        assert_eq!(decoded.column_count(), 4);
        assert_eq!(decoded.point_at_column(2_000, "temp"), Some(TimeSeriesValueRef::Float64(21.0)));
        assert_eq!(decoded.point_entry_at_column(2_000, "cpu"), Some(None));
        assert_eq!(decoded.point_at_column(3_000, "tag"), Some(TimeSeriesValueRef::Utf8("ok")));
        assert_eq!(decoded.point_at_column(3_000, "active"), Some(TimeSeriesValueRef::Bool(false)));

        // Full bundle Arrow RecordBatch round-trip.
        let full_rb = decoded.to_bundle_record_batch().unwrap();
        assert_eq!(full_rb.num_columns(), 5);
        assert_eq!(full_rb.num_rows(), 5);
        let rebuilt = TimeSeriesBlock::from_record_batch_bundle(
            &full_rb,
            "_valid_from",
            &["temp", "cpu", "tag", "active"],
        )
        .unwrap();
        assert_eq!(rebuilt, decoded);

        // Projected MVCC range RecordBatch with a cut-stamped retraction at Version(10).
        let mut vr = VersionedRetractions::empty();
        let mut r = RoaringBitmap::new();
        r.insert(2); // ts = 3_000
        vr.record_delta(Version(10), r);

        let before = decoded
            .to_record_batch_projected_range_at(2_000, 4_000, &vr, Version(9), &["temp", "tag"])
            .unwrap();
        assert_eq!(before.num_columns(), 3);
        assert_eq!(before.num_rows(), 3);
        assert_eq!(before.schema().field(1).name(), "temp");
        assert_eq!(before.schema().field(2).name(), "tag");

        let after = decoded
            .to_record_batch_projected_range_at(2_000, 4_000, &vr, Version(10), &["temp", "tag"])
            .unwrap();
        assert_eq!(after.num_rows(), 2);
        let ts_col = after.column(0).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
        assert_eq!(ts_col.values().as_ref(), &[2_000, 4_000]);
    }

    #[test]
    fn batch_and_range_retraction_of_over_1000_points_completes_rapidly() {
        let n = 65_536usize;
        let timestamps: Vec<i64> = (0..n).map(|i| 1_700_000_000_000_000 + (i as i64) * 100).collect();
        let values: Vec<i64> = (0..n).map(|i| i as i64).collect();
        let mut block = TimeSeriesBlock::from_i64(timestamps.clone(), values).unwrap();

        let batch: Vec<i64> = (0..2_000).map(|i| timestamps[i * 31 + 5]).collect();
        let removed_batch = block.retract_batch(&batch);
        assert_eq!(removed_batch, 2_000);

        let range_mask = block.build_range_retraction_mask(timestamps[10_000], timestamps[14_999]);
        assert_eq!(range_mask.len(), 5_000);
        let mut vr = VersionedRetractions::empty();
        assert_eq!(vr.record_delta(Version(3), range_mask), 5_000);
        assert_eq!(vr.retracted_count_at(Version(3)), 5_000);
        assert_eq!(block.live_count_at(&vr, Version(2)), n - 2_000);
    }

    #[test]
    fn round_trip_12000_timestamps_exceeds_3x_compression_over_raw_rows() {
        let n = 12_000usize;
        let base_ts: i64 = 1_700_000_000_000_000;
        let mut timestamps = Vec::with_capacity(n);
        let mut values = Vec::with_capacity(n);
        let mut ts = base_ts;
        for i in 0..n {
            let jitter = ((i * 7) % 11) as i64 - 5;
            ts += 100_000 + jitter;
            timestamps.push(ts);
            values.push(10_000 + (i as i64 * 3) + (i % 5) as i64);
        }

        let block = TimeSeriesBlock::from_i64(timestamps.clone(), values.clone()).unwrap();
        let encoded = block.encode().unwrap();

        let raw_pair_bytes = n * 16;
        let ratio = raw_pair_bytes as f64 / encoded.len() as f64;
        assert!(
            ratio > 3.0,
            "Expected > 3x compression ratio over raw (i64, i64) storage, got {ratio:.2}x (raw={raw_pair_bytes}, encoded={})",
            encoded.len()
        );

        let decoded = TimeSeriesBlock::decode(&encoded).unwrap();
        assert_eq!(decoded, block);
        assert_eq!(decoded.timestamps(), timestamps.as_slice());
        assert_eq!(decoded.point_at(timestamps[5_432]), Some(TimeSeriesValueRef::Int64(values[5_432])));
    }

    #[test]
    fn all_five_column_types_with_nulls_and_arrow_interop_round_trip() {
        let ts = vec![10, 20, 30, 40, 50];

        let b_i64 = TimeSeriesBlock::from_opt_i64(ts.clone(), &[Some(1), None, Some(-5), Some(42), None]).unwrap();
        assert_eq!(TimeSeriesBlock::decode(&b_i64.encode().unwrap()).unwrap(), b_i64);
        assert_eq!(b_i64.point_entry_at(20), Some(None));
        assert_eq!(b_i64.point_at(20), None);
        assert_eq!(b_i64.point_at(30), Some(TimeSeriesValueRef::Int64(-5)));
        let rb = b_i64.to_record_batch("value").unwrap();
        assert_eq!(TimeSeriesBlock::from_record_batch(&rb, "_valid_from", "value").unwrap(), b_i64);

        let b_f64 = TimeSeriesBlock::from_f64(ts.clone(), vec![1.25, 1.5, 1.75, 2.0, 2.25]).unwrap();
        assert_eq!(TimeSeriesBlock::decode(&b_f64.encode().unwrap()).unwrap(), b_f64);
        let rb = b_f64.to_record_batch("value").unwrap();
        assert_eq!(TimeSeriesBlock::from_record_batch(&rb, "_valid_from", "value").unwrap(), b_f64);

        let b_bytes = TimeSeriesBlock::from_bytes(ts.clone(), &[b"aa".as_slice(), b"bbb", b"", b"cccc", b"d"]).unwrap();
        assert_eq!(TimeSeriesBlock::decode(&b_bytes.encode().unwrap()).unwrap(), b_bytes);
        let rb = b_bytes.to_record_batch("value").unwrap();
        assert_eq!(TimeSeriesBlock::from_record_batch(&rb, "_valid_from", "value").unwrap(), b_bytes);

        let b_utf8 = TimeSeriesBlock::from_utf8(ts.clone(), &["alpha", "beta", "gamma", "", "omega"]).unwrap();
        assert_eq!(TimeSeriesBlock::decode(&b_utf8.encode().unwrap()).unwrap(), b_utf8);
        let rb = b_utf8.to_record_batch("value").unwrap();
        assert_eq!(TimeSeriesBlock::from_record_batch(&rb, "_valid_from", "value").unwrap(), b_utf8);

        let b_bool = TimeSeriesBlock::from_bools(ts, &[true, false, true, true, false]).unwrap();
        assert_eq!(TimeSeriesBlock::decode(&b_bool.encode().unwrap()).unwrap(), b_bool);
        let rb = b_bool.to_record_batch("value").unwrap();
        assert_eq!(TimeSeriesBlock::from_record_batch(&rb, "_valid_from", "value").unwrap(), b_bool);
    }

    #[test]
    fn vectorized_operators_and_retractions_match_btreemap_reference_semantics() {
        let n = 10_000usize;
        let timestamps: Vec<i64> = (0..n).map(|i| 1_000_000 + (i as i64) * 10).collect();
        let values: Vec<i64> = (0..n).map(|i| (i as i64) * 17 - 500).collect();

        let mut reference: BTreeMap<i64, i64> = timestamps.iter().copied().zip(values.iter().copied()).collect();
        let mut block = TimeSeriesBlock::from_i64(timestamps.clone(), values).unwrap();

        let batch_to_retract: Vec<i64> = (0..1_000).map(|i| timestamps[i * 7 + 3]).collect();
        let removed_batch = block.retract_batch(&batch_to_retract);
        assert_eq!(removed_batch, 1_000);
        for ts in &batch_to_retract {
            reference.remove(ts);
        }

        let r0 = timestamps[2_500];
        let r1 = timestamps[3_499];
        let mut expected_range_removed = 0usize;
        let range_keys: Vec<i64> = reference.range(r0..=r1).map(|(&k, _)| k).collect();
        for k in range_keys {
            if reference.remove(&k).is_some() {
                expected_range_removed += 1;
            }
        }
        let actual_range_removed = block.retract_range(r0, r1);
        assert_eq!(actual_range_removed, expected_range_removed);

        assert_eq!(block.retract_point(timestamps[0]), 1);
        reference.remove(&timestamps[0]);
        assert_eq!(block.retract_point(timestamps[0]), 0);
        assert_eq!(block.retract_point(999_999_999), 0);

        let decoded = TimeSeriesBlock::decode(&block.encode().unwrap()).unwrap();
        assert_eq!(decoded.live_count(), reference.len());

        for &t in &timestamps {
            let expected = reference.get(&t).copied().map(TimeSeriesValueRef::Int64);
            assert_eq!(decoded.point_at(t), expected);
        }
        assert_eq!(decoded.point_at(timestamps[0] - 1), None);
        assert_eq!(decoded.point_at(*timestamps.last().unwrap() + 1), None);

        for &(lo, hi) in &[
            (timestamps[0], timestamps[200]),
            (timestamps[2_400], timestamps[3_600]),
            (timestamps[7_000], timestamps[9_999]),
            (timestamps[5_000] + 5, timestamps[5_005] - 1),
        ] {
            let expected: Vec<(i64, i64)> = reference.range(lo..=hi).map(|(&k, &v)| (k, v)).collect();
            let got: Vec<(i64, i64)> = decoded
                .range_scan(lo, hi)
                .map(|(t, v)| match v {
                    Some(TimeSeriesValueRef::Int64(x)) => (t, x),
                    other => panic!("unexpected value {other:?}"),
                })
                .collect();
            assert_eq!(got, expected);

            let (vec_ts, vec_vals) = decoded.range_scan_i64(lo, hi).unwrap();
            let got_vec: Vec<(i64, i64)> = vec_ts.into_iter().zip(vec_vals).collect();
            assert_eq!(got_vec, expected);
        }
    }

    fn special_floats() -> Vec<f64> {
        vec![
            0.0, -0.0, f64::INFINITY, f64::NEG_INFINITY, f64::NAN, f64::from_bits(0x7ff8_dead_beef_0001),
            f64::from_bits(0xfff4_0000_0000_0abc), f64::from_bits(1), -f64::from_bits(0x000f_ffff_ffff_ffff), f64::MIN_POSITIVE,
            f64::MAX, f64::MIN, 1.0, 1.0, 1.0 + f64::EPSILON,
        ]
    }

    fn float_bits(block: &TimeSeriesBlock) -> Vec<u64> {
        let TimeSeriesColumn::Float64(values) = block.values() else { panic!("a Float64 block") };
        values.iter().map(|value| value.to_bits()).collect()
    }

    #[test]
    fn float64_blocks_round_trip_bit_exact_across_special_constant_smooth_and_random_values() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let random: Vec<f64> = (0..2_000).map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            f64::from_bits(seed)
        }).collect();
        for values in [
            special_floats(),
            vec![-0.0; 500],
            (0..3_000).map(|i| 18.0 + (f64::from(i) * 0.002).sin() * 4.0).collect(),
            random,
        ] {
            let timestamps: Vec<i64> = (0..values.len() as i64).map(|i| 1_700_000_000_000_000 + i * 1_000_000).collect();
            let block = TimeSeriesBlock::from_f64(timestamps.clone(), values.clone()).unwrap();
            let decoded = TimeSeriesBlock::decode(&block.encode().unwrap()).unwrap();
            assert_eq!(decoded.timestamps(), timestamps.as_slice());
            assert_eq!(float_bits(&decoded), values.iter().map(|value| value.to_bits()).collect::<Vec<_>>());
            let (_, ranged) = TimeSeriesBlock::decode_range_f64(&block.encode().unwrap(), i64::MIN, i64::MAX).unwrap();
            assert_eq!(ranged.iter().map(|value| value.to_bits()).collect::<Vec<_>>(), float_bits(&decoded));
        }
    }

    #[test]
    fn a_smooth_float64_series_is_stored_at_least_five_times_smaller_than_raw_rows() {
        let n = 20_000usize;
        let timestamps: Vec<i64> = (0..n as i64).map(|i| 1_700_000_000_000_000 + i * 10_000_000 + (i * 7) % 3).collect();
        let gauge: Vec<f64> = (0..n).map(|i| 50.0 + ((i as f64 * 0.0005).sin() * 64.0).round() / 8.0).collect();
        let encoded = TimeSeriesBlock::from_f64(timestamps, gauge).unwrap().encode().unwrap();
        let ratio = (n * 16) as f64 / encoded.len() as f64;
        assert!(ratio >= 5.0, "{ratio:.1}x over raw (i64, f64) rows ({} bytes)", encoded.len());
    }

    #[test]
    fn a_range_read_skips_blocks_from_their_headers_and_matches_the_decoded_blocks() {
        let mut writer = Float64BlockWriter::new(1_000).unwrap();
        let mut blocks = Vec::new();
        let mut reference = Vec::new();
        for i in 0..4_500i64 {
            let (ts, value) = (i * 100, (i as f64 / 50.0).floor() * 0.5 - 3.0);
            reference.push((ts, value.to_bits()));
            blocks.extend(writer.push(ts, value).unwrap());
        }
        blocks.extend(writer.finish().unwrap());
        assert_eq!(blocks.len(), 5);
        assert!(writer_refuses_a_step_back());
        let headers: Vec<TimeSeriesHeader> = blocks.iter().map(|block| TimeSeriesHeader::peek(block).unwrap()).collect();
        assert_eq!((headers[1].first, headers[1].last, headers[1].row_count), (100_000, 199_900, 1_000));
        assert_eq!(headers[4].row_count, 500);

        let (t0, t1) = (150_050, 260_000);
        let mut damaged = blocks.clone();
        let body = damaged[0].len() - 1;
        damaged[0][HEADER_LEN..body].fill(0xff);
        damaged[4][HEADER_LEN..].fill(0xff);
        let (ts, values) = scan_f64_blocks(damaged.iter().map(Vec::as_slice), t0, t1).unwrap();
        let expected: Vec<(i64, u64)> = reference.iter().copied().filter(|&(ts, _)| (t0..=t1).contains(&ts)).collect();
        assert_eq!(ts.into_iter().zip(values.iter().map(|value| value.to_bits())).collect::<Vec<_>>(), expected,
            "the blocks outside the range are never decoded");
        assert!(TimeSeriesBlock::decode(&damaged[0]).is_err());
        assert!(scan_f64_blocks(damaged.iter().map(Vec::as_slice), 0, 50).is_err(), "a damaged block in range is refused");

        let mut decoded = TimeSeriesBlock::decode(&blocks[2]).unwrap();
        decoded.retract_range(210_000, 215_000);
        let (t0, t1) = (205_000, 250_000);
        assert_eq!(TimeSeriesBlock::decode_range_f64(&decoded.encode().unwrap(), t0, t1).unwrap(), decoded.range_scan_f64(t0, t1).unwrap());
    }

    fn writer_refuses_a_step_back() -> bool {
        let mut writer = Float64BlockWriter::new(4).unwrap();
        writer.push(10, 1.0).unwrap();
        writer.push(9, 1.0).is_err() && Float64BlockWriter::new(0).is_err()
    }

    #[test]
    fn decoded_extents_include_all_compressed_columns() {
        let block = TimeSeriesBlock::from_columns(vec![1], vec![
            ("value".into(), TimeSeriesColumn::from_bytes(&[vec![1; 65536]]).unwrap()),
            ("label".into(), TimeSeriesColumn::from_bytes(&[vec![2; 1024]]).unwrap()),
        ]).unwrap();
        let encoded = block.encode().unwrap();
        let (decoded, payload) = TimeSeriesBlock::decode_with_payload_size(&encoded).unwrap();
        assert_eq!(decoded, block);
        assert_eq!(payload, 65536 + 3 + 1024 + 2);
        assert!(payload > 3 * encoded.len() as u64);
    }

    #[test]
    fn a_ranged_float64_read_skips_nulls_and_a_header_disagreeing_with_its_timestamps_is_refused() {
        let timestamps = vec![10, 20, 30, 40, 50];
        let validity = vec![0b11011u64];
        let block = TimeSeriesBlock::new(timestamps, TimeSeriesColumn::Float64(vec![1.0, f64::NAN, -0.0, 4.0, 5.0]), Some(validity)).unwrap();
        let bytes = block.encode().unwrap();
        let (ts, values) = TimeSeriesBlock::decode_range_f64(&bytes, 15, 45).unwrap();
        assert_eq!(ts, vec![20, 40]);
        assert_eq!(values.iter().map(|value| value.to_bits()).collect::<Vec<_>>(), vec![f64::NAN.to_bits(), 4.0f64.to_bits()]);
        assert_eq!(TimeSeriesBlock::decode_range_f64(&bytes, 51, 90).unwrap(), (Vec::new(), Vec::new()));
        let mut lying = bytes.clone();
        lying[24..32].copy_from_slice(&60i64.to_le_bytes());
        assert!(TimeSeriesBlock::decode(&lying).is_err());
        let empty = TimeSeriesBlock::from_f64(Vec::new(), Vec::new()).unwrap().encode().unwrap();
        assert!(!TimeSeriesHeader::peek(&empty).unwrap().overlaps(i64::MIN, i64::MAX));
        let mut shifted = empty.clone();
        shifted[16] = 1;
        assert!(TimeSeriesHeader::peek(&shifted).is_err());
        assert!(TimeSeriesBlock::decode_range_f64(&TimeSeriesBlock::from_i64(vec![1], vec![1]).unwrap().encode().unwrap(), 0, 2).is_err());
    }

    #[test]
    fn extreme_i64_timestamp_bounds_round_trip_without_overflow() {
        let ts = vec![i64::MIN, -1_000_000, 0, 1_000_000, i64::MAX];
        let block = TimeSeriesBlock::from_i64(ts.clone(), vec![i64::MIN, -1, 0, 1, i64::MAX]).unwrap();
        let decoded = TimeSeriesBlock::decode(&block.encode().unwrap()).unwrap();
        assert_eq!(decoded, block);
        assert_eq!(decoded.point_at(i64::MIN), Some(TimeSeriesValueRef::Int64(i64::MIN)));
        assert_eq!(decoded.point_at(i64::MAX), Some(TimeSeriesValueRef::Int64(i64::MAX)));
    }
}
