#![forbid(unsafe_code)]

//! Native columnar time-series storage blocks (`TimeSeriesBlock`) for `valid: "instant"` series.
//!
//! Features:
//! - Delta-of-delta zigzag varint encoding for monotonic / near-periodic `i64` microsecond timestamps.
//! - Contiguous typed columnar value buffers (`Int64`, `Float64`, `Bytes`, `Utf8`, `Bool`) with an
//!   optional bitpacked validity bitmap and Arrow `RecordBatch` interop.
//! - Bit-exact Gorilla XOR compression of `Float64` values ([`crate::float_xor`]).
//! - A header carrying the block's first and last timestamps, so a range read skips a block it does not overlap from its
//!   first 34 bytes ([`TimeSeriesHeader::peek`]), and a streaming writer that cuts a series into such blocks
//!   ([`Float64BlockWriter`]).
//! - Compact word-packed [`RetractionBitmap`] supporting O(1) point retraction, O(log N) range
//!   retraction `[t0, t1]`, and O(W) bitwise OR merging of batch retractions.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
    builder::{BinaryBuilder, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder},
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use rtdb_value::error::{Anomaly, Result};

use crate::zone_map::{
    FLAG_ALL_ROWS_UNIT_BOUND, FLAG_HAS_UNLABELED_OR_CONTROL, FLAG_SINGLE_UNIT_TAG, PageZoneMap,
    label_mask, salted_unit_tag, unit_mask,
};

const MAGIC: &[u8; 8] = b"RTDBTS01";
/// Magic, row count, value type, flags, first and last timestamps, and the length of the timestamp stream.
const HEADER_LEN: usize = 8 + 4 + 1 + 1 + 8 + 8 + 4;
const FLAG_HAS_VALIDITY: u8 = 0x01;
const FLAG_PAYLOAD_ZSTD: u8 = 0x02;
const FLAG_HAS_RETRACTIONS: u8 = 0x04;
const KNOWN_FLAGS: u8 = FLAG_HAS_VALIDITY | FLAG_PAYLOAD_ZSTD | FLAG_HAS_RETRACTIONS;

const MAX_DECOMPRESSED_PAYLOAD_BYTES: usize = 256 * 1024 * 1024;

/// Discriminant for the typed value column stored in a [`TimeSeriesBlock`].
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

/// Contiguous typed columnar payload for a [`TimeSeriesBlock`].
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
                // Delta-zigzag varint encoding for Int64 payloads.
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
}

/// Compact word-packed retraction bitmap supporting O(1) point retraction,
/// word-vectorized range retraction, and O(W) bitwise OR batch merging.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetractionBitmap {
    len: usize,
    words: Vec<u64>,
    retracted_count: usize,
}

impl RetractionBitmap {
    /// Creates an empty retraction bitmap covering `len` rows.
    pub fn new(len: usize) -> Self {
        Self {
            len,
            words: vec![0u64; len.div_ceil(64)],
            retracted_count: 0,
        }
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
    pub const fn retracted_count(&self) -> usize {
        self.retracted_count
    }

    #[inline]
    pub const fn live_count(&self) -> usize {
        self.len - self.retracted_count
    }

    #[inline]
    pub fn word_count(&self) -> usize {
        self.words.len()
    }

    #[inline]
    pub fn words(&self) -> &[u64] {
        &self.words
    }

    /// O(1) check whether row `index` is retracted.
    #[inline]
    pub fn is_retracted(&self, index: usize) -> bool {
        if index >= self.len {
            return false;
        }
        ((self.words[index >> 6] >> (index & 63)) & 1) != 0
    }

    /// O(1) point retraction of `index`. Returns `true` iff the row was previously live.
    #[inline]
    pub fn retract_index(&mut self, index: usize) -> bool {
        if index >= self.len {
            return false;
        }
        let word = &mut self.words[index >> 6];
        let mask = 1u64 << (index & 63);
        let was_live = (*word & mask) == 0;
        if was_live {
            *word |= mask;
            self.retracted_count += 1;
        }
        was_live
    }

    /// Word-vectorized retraction of every index in half-open range `start..end`.
    /// Returns the number of newly retracted rows.
    pub fn retract_index_range(&mut self, start: usize, end: usize) -> usize {
        let start = start.min(self.len);
        let end = end.min(self.len);
        if start >= end {
            return 0;
        }
        let first_word = start >> 6;
        let last_word = (end - 1) >> 6;
        let start_mask = !0u64 << (start & 63);
        let end_rem = end & 63;
        let end_mask = if end_rem == 0 { !0u64 } else { (1u64 << end_rem) - 1 };

        let mut added = 0usize;
        if first_word == last_word {
            let mask = start_mask & end_mask;
            let w = &mut self.words[first_word];
            let newly_set = (!*w) & mask;
            added += newly_set.count_ones() as usize;
            *w |= mask;
        } else {
            let w_first = &mut self.words[first_word];
            added += ((!*w_first) & start_mask).count_ones() as usize;
            *w_first |= start_mask;

            for w in &mut self.words[(first_word + 1)..last_word] {
                added += (!*w).count_ones() as usize;
                *w = !0u64;
            }

            let w_last = &mut self.words[last_word];
            added += ((!*w_last) & end_mask).count_ones() as usize;
            *w_last |= end_mask;
        }
        self.retracted_count += added;
        added
    }

    /// O(W) bitwise OR merge of another retraction bitmap of equal length.
    /// Returns the number of newly retracted rows.
    pub fn merge_or(&mut self, other: &Self) -> Result<usize> {
        if self.len != other.len {
            return Err(invalid("RetractionBitmap merge length mismatch"));
        }
        let mut added = 0usize;
        for (dst, &src) in self.words.iter_mut().zip(other.words.iter()) {
            let newly_set = (!*dst) & src;
            added += newly_set.count_ones() as usize;
            *dst |= src;
        }
        self.retracted_count += added;
        Ok(added)
    }

    pub fn encode_into(&self, out: &mut Vec<u8>) {
        if self.retracted_count == 0 {
            out.push(0);
        } else if self.retracted_count == self.len {
            out.push(1);
        } else {
            out.push(2);
            for &w in &self.words {
                out.extend_from_slice(&w.to_le_bytes());
            }
        }
    }

    pub fn decode(len: usize, input: &mut &[u8]) -> Result<Self> {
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
                let word_count = len.div_ceil(64);
                let byte_len = word_count
                    .checked_mul(8)
                    .ok_or_else(|| invalid("RetractionBitmap size overflow"))?;
                let (word_bytes, tail) = input
                    .split_at_checked(byte_len)
                    .ok_or_else(|| invalid("RetractionBitmap words truncated"))?;
                *input = tail;
                let mut words = Vec::with_capacity(word_count);
                for chunk in word_bytes.chunks_exact(8) {
                    words.push(u64::from_le_bytes(chunk.try_into().expect("8 bytes")));
                }
                mask_trailing_bits(&mut words, len);
                let retracted_count = words.iter().map(|w| w.count_ones() as usize).sum();
                Ok(Self { len, words, retracted_count })
            }
            _ => Err(invalid("Unknown RetractionBitmap encoding mode")),
        }
    }
}

/// Native columnar time-series storage block for `valid: "instant"` series.
#[derive(Clone, Debug, PartialEq)]
pub struct TimeSeriesBlock {
    timestamps: Vec<i64>,
    values: TimeSeriesColumn,
    /// Optional bitpacked validity bitmap (`1` = valid, `0` = null). `None` means all rows are non-null.
    validity: Option<Vec<u64>>,
    retractions: RetractionBitmap,
}

impl TimeSeriesBlock {
    /// Constructs a [`TimeSeriesBlock`] from sorted non-decreasing timestamps, a typed column,
    /// and an optional validity bitmap.
    pub fn new(
        timestamps: Vec<i64>,
        values: TimeSeriesColumn,
        validity: Option<Vec<u64>>,
    ) -> Result<Self> {
        if timestamps.len() != values.len() {
            return Err(invalid("TimeSeriesBlock timestamp and value column lengths differ"));
        }
        if timestamps.len() > u32::MAX as usize {
            return Err(invalid("TimeSeriesBlock row count exceeds u32"));
        }
        if timestamps.windows(2).any(|w| w[0] > w[1]) {
            return Err(invalid("TimeSeriesBlock timestamps must be sorted non-decreasing"));
        }
        let len = timestamps.len();
        let validity = if let Some(mut words) = validity {
            let expected_words = len.div_ceil(64);
            if words.len() != expected_words {
                return Err(invalid("TimeSeriesBlock validity bitmap word count mismatch"));
            }
            mask_trailing_bits(&mut words, len);
            let all_valid = words.iter().map(|w| w.count_ones() as usize).sum::<usize>() == len;
            (!all_valid).then_some(words)
        } else {
            None
        };
        Ok(Self {
            timestamps,
            values,
            validity,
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
    pub fn timestamps(&self) -> &[i64] {
        &self.timestamps
    }

    #[inline]
    pub fn values(&self) -> &TimeSeriesColumn {
        &self.values
    }

    #[inline]
    pub fn retractions(&self) -> &RetractionBitmap {
        &self.retractions
    }

    #[inline]
    pub fn is_valid(&self, index: usize) -> bool {
        if index >= self.len() {
            return false;
        }
        match &self.validity {
            None => true,
            Some(words) => ((words[index >> 6] >> (index & 63)) & 1) != 0,
        }
    }

    /// Approximate in-memory footprint in bytes for `MemoryBudget` reservation.
    pub fn estimated_memory_bytes(&self) -> usize {
        self.timestamps.len() * std::mem::size_of::<i64>()
            + self.values.heap_bytes()
            + self.validity.as_ref().map_or(0, |v| v.len() * 8)
            + self.retractions.word_count() * 8
            + 256
    }

    /// O(log N) binary search + O(1) retraction and validity check for timestamp `t`.
    ///
    /// Returns `Some(value)` if a live, non-null row exists at `t`. If multiple rows share `t`,
    /// returns the latest non-retracted row.
    pub fn point_at(&self, t: i64) -> Option<TimeSeriesValueRef<'_>> {
        self.point_entry_at(t).flatten()
    }

    /// O(log N) binary search distinguishing absent/retracted (`None`) from present-and-null (`Some(None)`).
    pub fn point_entry_at(&self, t: i64) -> Option<Option<TimeSeriesValueRef<'_>>> {
        let lo = self.timestamps.partition_point(|&ts| ts < t);
        if lo >= self.timestamps.len() || self.timestamps[lo] != t {
            return None;
        }
        let hi = lo + self.timestamps[lo..].partition_point(|&ts| ts == t);
        for idx in (lo..hi).rev() {
            if !self.retractions.is_retracted(idx) {
                return Some(self.is_valid(idx).then(|| self.values.get(idx).expect("in-bounds")));
            }
        }
        None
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

    /// Vectorized typed range scan for `Int64` blocks over inclusive `[t0, t1]`.
    pub fn range_scan_i64(&self, t0: i64, t1: i64) -> Result<(Vec<i64>, Vec<i64>)> {
        let TimeSeriesColumn::Int64(vals) = &self.values else {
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

    /// Vectorized typed range scan for `Float64` blocks over inclusive `[t0, t1]`.
    pub fn range_scan_f64(&self, t0: i64, t1: i64) -> Result<(Vec<i64>, Vec<f64>)> {
        let TimeSeriesColumn::Float64(vals) = &self.values else {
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

    /// O(log N) binary search + O(1) bitmap set to retract all rows at timestamp `t`.
    pub fn retract_point(&mut self, t: i64) -> usize {
        let lo = self.timestamps.partition_point(|&ts| ts < t);
        if lo >= self.timestamps.len() || self.timestamps[lo] != t {
            return 0;
        }
        let hi = lo + self.timestamps[lo..].partition_point(|&ts| ts == t);
        self.retractions.retract_index_range(lo, hi)
    }

    /// O(log N) range search + word-level bitmap fill to retract all rows in inclusive `[t0, t1]`.
    pub fn retract_range(&mut self, t0: i64, t1: i64) -> usize {
        if t0 > t1 || self.timestamps.is_empty() {
            return 0;
        }
        let lo = self.timestamps.partition_point(|&ts| ts < t0);
        let hi = lo + self.timestamps[lo..].partition_point(|&ts| ts <= t1);
        self.retractions.retract_index_range(lo, hi)
    }

    /// Builds a retraction mask for a batch of timestamps and merges it via a single O(W) bitwise OR.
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

        // Two-pointer merge when batch is large relative to log(N), else binary search per target.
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

    /// Merges a precomputed [`RetractionBitmap`] in O(W) word bitwise OR operations.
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

    /// Exports all live (non-retracted) rows of this block as an Arrow [`RecordBatch`].
    pub fn to_record_batch(&self, value_col_name: &str) -> Result<RecordBatch> {
        self.to_record_batch_slice(0, self.len(), value_col_name)
    }

    /// Exports live (non-retracted) rows within inclusive timestamp interval `[t0, t1]` as an Arrow [`RecordBatch`].
    pub fn to_record_batch_range(&self, t0: i64, t1: i64, value_col_name: &str) -> Result<RecordBatch> {
        if t0 > t1 || self.timestamps.is_empty() {
            return self.to_record_batch_slice(0, 0, value_col_name);
        }
        let lo = self.timestamps.partition_point(|&ts| ts < t0);
        let hi = lo + self.timestamps[lo..].partition_point(|&ts| ts <= t1);
        self.to_record_batch_slice(lo, hi, value_col_name)
    }

    fn to_record_batch_slice(&self, lo: usize, hi: usize, value_col_name: &str) -> Result<RecordBatch> {
        let mut ts_vec = Vec::with_capacity(hi.saturating_sub(lo));
        for i in lo..hi {
            if !self.retractions.is_retracted(i) {
                ts_vec.push(self.timestamps[i]);
            }
        }
        let live = ts_vec.len();
        let ts_array: ArrayRef = Arc::new(TimestampMicrosecondArray::from(ts_vec));
        let (value_type, value_array): (DataType, ArrayRef) = match &self.values {
            TimeSeriesColumn::Int64(vals) => {
                let mut builder = Int64Builder::with_capacity(live);
                for (i, &v) in vals.iter().enumerate().take(hi).skip(lo) {
                    if self.retractions.is_retracted(i) { continue; }
                    if self.is_valid(i) { builder.append_value(v); } else { builder.append_null(); }
                }
                (DataType::Int64, Arc::new(builder.finish()))
            }
            TimeSeriesColumn::Float64(vals) => {
                let mut builder = Float64Builder::with_capacity(live);
                for (i, &v) in vals.iter().enumerate().take(hi).skip(lo) {
                    if self.retractions.is_retracted(i) { continue; }
                    if self.is_valid(i) { builder.append_value(v); } else { builder.append_null(); }
                }
                (DataType::Float64, Arc::new(builder.finish()))
            }
            TimeSeriesColumn::Bytes { offsets, data } => {
                let mut builder = BinaryBuilder::with_capacity(live, live * 16);
                for i in lo..hi {
                    if self.retractions.is_retracted(i) { continue; }
                    if self.is_valid(i) {
                        builder.append_value(&data[offsets[i] as usize..offsets[i + 1] as usize]);
                    } else {
                        builder.append_null();
                    }
                }
                (DataType::Binary, Arc::new(builder.finish()))
            }
            TimeSeriesColumn::Utf8 { offsets, data } => {
                let mut builder = StringBuilder::with_capacity(live, live * 16);
                for i in lo..hi {
                    if self.retractions.is_retracted(i) { continue; }
                    if self.is_valid(i) {
                        let s = std::str::from_utf8(&data[offsets[i] as usize..offsets[i + 1] as usize])
                            .expect("validated UTF-8");
                        builder.append_value(s);
                    } else {
                        builder.append_null();
                    }
                }
                (DataType::Utf8, Arc::new(builder.finish()))
            }
            TimeSeriesColumn::Bool { words, .. } => {
                let mut builder = BooleanBuilder::with_capacity(live);
                for i in lo..hi {
                    if self.retractions.is_retracted(i) { continue; }
                    if self.is_valid(i) {
                        builder.append_value(((words[i >> 6] >> (i & 63)) & 1) != 0);
                    } else {
                        builder.append_null();
                    }
                }
                (DataType::Boolean, Arc::new(builder.finish()))
            }
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("_valid_from", DataType::Timestamp(TimeUnit::Microsecond, None), false),
            Field::new(value_col_name, value_type, self.validity.is_some()),
        ]));
        RecordBatch::try_new(schema, vec![ts_array, value_array]).map_err(invalid)
    }

    /// Constructs a [`TimeSeriesBlock`] from an Arrow [`RecordBatch`].
    pub fn from_record_batch(batch: &RecordBatch, ts_col: &str, value_col: &str) -> Result<Self> {
        let schema = batch.schema();
        let ts_idx = schema.index_of(ts_col).map_err(invalid)?;
        let val_idx = schema.index_of(value_col).map_err(invalid)?;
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

        let val_arr = batch.column(val_idx);
        let len = timestamps.len();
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
            TimeSeriesColumn::Int64(arr.values().to_vec())
        } else if let Some(arr) = val_arr.as_any().downcast_ref::<Float64Array>() {
            TimeSeriesColumn::Float64(arr.values().to_vec())
        } else if let Some(arr) = val_arr.as_any().downcast_ref::<BinaryArray>() {
            let items: Vec<&[u8]> = (0..len).map(|i| if arr.is_null(i) { &[][..] } else { arr.value(i) }).collect();
            TimeSeriesColumn::from_bytes(&items)?
        } else if let Some(arr) = val_arr.as_any().downcast_ref::<StringArray>() {
            let items: Vec<&str> = (0..len).map(|i| if arr.is_null(i) { "" } else { arr.value(i) }).collect();
            TimeSeriesColumn::from_utf8(&items)?
        } else if let Some(arr) = val_arr.as_any().downcast_ref::<BooleanArray>() {
            let items: Vec<bool> = (0..len).map(|i| !arr.is_null(i) && arr.value(i)).collect();
            TimeSeriesColumn::from_bools(&items)
        } else {
            return Err(invalid("Unsupported Arrow column type for TimeSeriesBlock"));
        };

        Self::new(timestamps, column, validity)
    }

    /// Encodes this block into the compact `RTDBTS01` binary format.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        self.encode_into(&mut out)?;
        Ok(out)
    }

    /// Encodes this block into `out`.
    pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
        let row_count = u32::try_from(self.timestamps.len())
            .map_err(|_| invalid("TimeSeriesBlock row count exceeds u32"))?;

        let mut ts_bytes = Vec::with_capacity(self.timestamps.len() * 2 + 16);
        encode_timestamps_dod(&self.timestamps, &mut ts_bytes);
        let ts_len = u32::try_from(ts_bytes.len())
            .map_err(|_| invalid("Encoded timestamp buffer exceeds u32"))?;

        let mut raw_payload = Vec::new();
        self.values.encode_raw(&mut raw_payload);

        let mut flags = 0u8;
        if self.validity.is_some() {
            flags |= FLAG_HAS_VALIDITY;
        }
        if self.retractions.retracted_count() > 0 {
            flags |= FLAG_HAS_RETRACTIONS;
        }

        let (payload_bytes, uncompressed_len) = if raw_payload.len() >= 64 {
            match zstd::bulk::compress(&raw_payload, 1) {
                Ok(compressed) if compressed.len() + 4 < raw_payload.len() => {
                    flags |= FLAG_PAYLOAD_ZSTD;
                    (compressed, raw_payload.len())
                }
                _ => (raw_payload, 0),
            }
        } else {
            (raw_payload, 0)
        };

        let (first, last) = self.timestamps.first().zip(self.timestamps.last()).map_or((0, 0), |(&first, &last)| (first, last));
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&row_count.to_le_bytes());
        out.push(self.values.value_type() as u8);
        out.push(flags);
        out.extend_from_slice(&first.to_le_bytes());
        out.extend_from_slice(&last.to_le_bytes());
        out.extend_from_slice(&ts_len.to_le_bytes());
        out.extend_from_slice(&ts_bytes);

        if let Some(validity) = &self.validity {
            for &w in validity {
                out.extend_from_slice(&w.to_le_bytes());
            }
        }

        if (flags & FLAG_PAYLOAD_ZSTD) != 0 {
            let uncomp_u32 = u32::try_from(uncompressed_len)
                .map_err(|_| invalid("Uncompressed TimeSeriesBlock payload exceeds u32"))?;
            out.extend_from_slice(&uncomp_u32.to_le_bytes());
        }
        let payload_len = u32::try_from(payload_bytes.len())
            .map_err(|_| invalid("TimeSeriesBlock payload exceeds u32"))?;
        out.extend_from_slice(&payload_len.to_le_bytes());
        out.extend_from_slice(&payload_bytes);

        if (flags & FLAG_HAS_RETRACTIONS) != 0 {
            self.retractions.encode_into(out);
        }
        Ok(())
    }

    /// Decodes a `RTDBTS01` binary buffer into a [`TimeSeriesBlock`].
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let parsed = Parsed::of(bytes)?;
        let values = TimeSeriesColumn::decode_raw(parsed.header.value_type, parsed.timestamps.len(), &parsed.payload)?;
        let mut block = Self::new(parsed.timestamps, values, parsed.validity)?;
        block.retractions = parsed.retractions;
        Ok(block)
    }

    /// The live, non-null rows of the `Float64` block `bytes` within inclusive `[t0, t1]`, as [`Self::range_scan_f64`] of
    /// the decoded block answers. A block whose header lies outside the range is answered from its header alone, and the
    /// values are decoded only up to the last row in range, never into a column.
    pub fn decode_range_f64(bytes: &[u8], t0: i64, t1: i64) -> Result<(Vec<i64>, Vec<f64>)> {
        let header = TimeSeriesHeader::peek(bytes)?;
        if header.value_type != TimeSeriesValueType::Float64 {
            return Err(invalid("TimeSeriesBlock column is not Float64"));
        }
        if !header.overlaps(t0, t1) {
            return Ok((Vec::new(), Vec::new()));
        }
        let parsed = Parsed::of(bytes)?;
        let timestamps = &parsed.timestamps;
        let lo = timestamps.partition_point(|&ts| ts < t0);
        let hi = lo + timestamps[lo..].partition_point(|&ts| ts <= t1);
        let mut values = crate::float_xor::XorFloatDecoder::new(&parsed.payload, timestamps.len());
        let (mut out_ts, mut out_val) = (Vec::with_capacity(hi - lo), Vec::with_capacity(hi - lo));
        for idx in 0..hi {
            let bits = values.next_bits()?.ok_or_else(|| invalid("TimeSeriesBlock Float64 stream ends early"))?;
            let valid = parsed.validity.as_ref().is_none_or(|words| (words[idx >> 6] >> (idx & 63)) & 1 != 0);
            if idx >= lo && valid && !parsed.retractions.is_retracted(idx) {
                out_ts.push(timestamps[idx]);
                out_val.push(f64::from_bits(bits));
            }
        }
        Ok((out_ts, out_val))
    }
}

/// The fixed header of an `RTDBTS01` block, read without decoding its body.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimeSeriesHeader {
    pub row_count: u32,
    pub value_type: TimeSeriesValueType,
    flags: u8,
    /// The block's first timestamp, `0` for an empty block.
    pub first: i64,
    /// The block's last timestamp, `0` for an empty block.
    pub last: i64,
    ts_len: u32,
}

impl TimeSeriesHeader {
    /// The header of the block `bytes`, from its first 34 bytes.
    pub fn peek(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < HEADER_LEN || !bytes.starts_with(MAGIC) {
            return Err(invalid("Invalid or truncated TimeSeriesBlock header"));
        }
        let word = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().expect("4 bytes"));
        let wide = |at: usize| i64::from_le_bytes(bytes[at..at + 8].try_into().expect("8 bytes"));
        let header = Self {
            row_count: word(8),
            value_type: TimeSeriesValueType::from_byte(bytes[12])?,
            flags: bytes[13],
            first: wide(14),
            last: wide(22),
            ts_len: word(30),
        };
        if (header.flags & !KNOWN_FLAGS) != 0 {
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

/// The sections of an `RTDBTS01` block, its value payload decompressed but not decoded.
struct Parsed<'a> {
    header: TimeSeriesHeader,
    timestamps: Vec<i64>,
    validity: Option<Vec<u64>>,
    payload: std::borrow::Cow<'a, [u8]>,
    retractions: RetractionBitmap,
}

impl<'a> Parsed<'a> {
    fn of(bytes: &'a [u8]) -> Result<Self> {
        let header = TimeSeriesHeader::peek(bytes)?;
        let row_count = header.row_count as usize;
        let flags = header.flags;
        let mut rest = &bytes[HEADER_LEN..];

        let (ts_slice, after_ts) = rest
            .split_at_checked(header.ts_len as usize)
            .ok_or_else(|| invalid("TimeSeriesBlock timestamps truncated"))?;
        rest = after_ts;
        let timestamps = decode_timestamps_dod(row_count, ts_slice)?;
        let bounds = timestamps.first().zip(timestamps.last()).map_or((0, 0), |(&first, &last)| (first, last));
        if bounds != (header.first, header.last) {
            return Err(invalid("TimeSeriesBlock header bounds are not its timestamps'"));
        }

        let validity = if (flags & FLAG_HAS_VALIDITY) != 0 {
            let word_count = row_count.div_ceil(64);
            let byte_len = word_count
                .checked_mul(8)
                .ok_or_else(|| invalid("TimeSeriesBlock validity size overflow"))?;
            let (val_slice, after_val) = rest
                .split_at_checked(byte_len)
                .ok_or_else(|| invalid("TimeSeriesBlock validity bitmap truncated"))?;
            rest = after_val;
            let mut words = Vec::with_capacity(word_count);
            for chunk in val_slice.chunks_exact(8) {
                words.push(u64::from_le_bytes(chunk.try_into().expect("8 bytes")));
            }
            mask_trailing_bits(&mut words, row_count);
            Some(words)
        } else {
            None
        };

        let uncompressed_len = if (flags & FLAG_PAYLOAD_ZSTD) != 0 {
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

        let payload = match uncompressed_len {
            Some(uncomp) => std::borrow::Cow::Owned(zstd::bulk::decompress(payload_slice, uncomp)
                .map_err(|e| invalid(format!("TimeSeriesBlock zstd decompression failed: {e}")))?),
            None => std::borrow::Cow::Borrowed(payload_slice),
        };

        let retractions = if (flags & FLAG_HAS_RETRACTIONS) != 0 {
            RetractionBitmap::decode(row_count, &mut rest)?
        } else {
            RetractionBitmap::new(row_count)
        };

        if !rest.is_empty() {
            return Err(invalid("Trailing bytes in TimeSeriesBlock"));
        }
        Ok(Self { header, timestamps, validity, payload, retractions })
    }
}

/// A streaming writer that cuts one `Float64` series, row by row, into sealed `RTDBTS01` blocks of at most `rows_per_block`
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

/// The live, non-null rows within inclusive `[t0, t1]` of a `Float64` series stored as ascending `RTDBTS01` `blocks`,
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

/// Iterator returned by [`TimeSeriesBlock::range_scan`], yielding live `(timestamp, Option<value>)` pairs.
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
                    .is_valid(idx)
                    .then(|| self.block.values.get(idx).expect("in-bounds"));
                return Some((ts, val));
            }
        }
        None
    }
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
    fn round_trip_12000_timestamps_exceeds_3x_compression_over_raw_rows() {
        let n = 12_000usize;
        let base_ts: i64 = 1_700_000_000_000_000;
        let mut timestamps = Vec::with_capacity(n);
        let mut values = Vec::with_capacity(n);
        let mut ts = base_ts;
        for i in 0..n {
            // Near-periodic 100ms intervals with deterministic microsecond jitter in [-5, +5].
            let jitter = ((i * 7) % 11) as i64 - 5;
            ts += 100_000 + jitter;
            timestamps.push(ts);
            values.push(10_000 + (i as i64 * 3) + (i % 5) as i64);
        }

        let block = TimeSeriesBlock::from_i64(timestamps.clone(), values.clone()).unwrap();
        let encoded = block.encode().unwrap();

        // Raw row baseline: just (i64 timestamp + i64 value) = 16 bytes/row (far smaller than full EventBatch rows).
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

        // Int64 with nulls
        let b_i64 = TimeSeriesBlock::from_opt_i64(ts.clone(), &[Some(1), None, Some(-5), Some(42), None]).unwrap();
        assert_eq!(TimeSeriesBlock::decode(&b_i64.encode().unwrap()).unwrap(), b_i64);
        assert_eq!(b_i64.point_entry_at(20), Some(None));
        assert_eq!(b_i64.point_at(20), None);
        assert_eq!(b_i64.point_at(30), Some(TimeSeriesValueRef::Int64(-5)));
        let rb = b_i64.to_record_batch("v").unwrap();
        assert_eq!(TimeSeriesBlock::from_record_batch(&rb, "_valid_from", "v").unwrap(), b_i64);

        // Float64
        let b_f64 = TimeSeriesBlock::from_f64(ts.clone(), vec![1.25, 1.5, 1.75, 2.0, 2.25]).unwrap();
        assert_eq!(TimeSeriesBlock::decode(&b_f64.encode().unwrap()).unwrap(), b_f64);
        let rb = b_f64.to_record_batch("v").unwrap();
        assert_eq!(TimeSeriesBlock::from_record_batch(&rb, "_valid_from", "v").unwrap(), b_f64);

        // Bytes
        let b_bytes = TimeSeriesBlock::from_bytes(ts.clone(), &[b"aa".as_slice(), b"bbb", b"", b"cccc", b"d"]).unwrap();
        assert_eq!(TimeSeriesBlock::decode(&b_bytes.encode().unwrap()).unwrap(), b_bytes);
        let rb = b_bytes.to_record_batch("v").unwrap();
        assert_eq!(TimeSeriesBlock::from_record_batch(&rb, "_valid_from", "v").unwrap(), b_bytes);

        // Utf8
        let b_utf8 = TimeSeriesBlock::from_utf8(ts.clone(), &["alpha", "beta", "gamma", "", "omega"]).unwrap();
        assert_eq!(TimeSeriesBlock::decode(&b_utf8.encode().unwrap()).unwrap(), b_utf8);
        let rb = b_utf8.to_record_batch("v").unwrap();
        assert_eq!(TimeSeriesBlock::from_record_batch(&rb, "_valid_from", "v").unwrap(), b_utf8);

        // Bool
        let b_bool = TimeSeriesBlock::from_bools(ts, &[true, false, true, true, false]).unwrap();
        assert_eq!(TimeSeriesBlock::decode(&b_bool.encode().unwrap()).unwrap(), b_bool);
        let rb = b_bool.to_record_batch("v").unwrap();
        assert_eq!(TimeSeriesBlock::from_record_batch(&rb, "_valid_from", "v").unwrap(), b_bool);
    }

    #[test]
    fn vectorized_operators_and_retractions_match_btreemap_reference_semantics() {
        let n = 10_000usize;
        let timestamps: Vec<i64> = (0..n).map(|i| 1_000_000 + (i as i64) * 10).collect();
        let values: Vec<i64> = (0..n).map(|i| (i as i64) * 17 - 500).collect();

        let mut reference: BTreeMap<i64, i64> = timestamps.iter().copied().zip(values.iter().copied()).collect();
        let mut block = TimeSeriesBlock::from_i64(timestamps.clone(), values).unwrap();

        // 1. Batch retract 1,000 points via single bitmap OR
        let batch_to_retract: Vec<i64> = (0..1_000).map(|i| timestamps[i * 7 + 3]).collect();
        let removed_batch = block.retract_batch(&batch_to_retract);
        assert_eq!(removed_batch, 1_000);
        for ts in &batch_to_retract {
            reference.remove(ts);
        }

        // 2. Range retract [t0, t1]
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

        // 3. Point retractions (including already-retracted and missing timestamps)
        assert_eq!(block.retract_point(timestamps[0]), 1);
        reference.remove(&timestamps[0]);
        assert_eq!(block.retract_point(timestamps[0]), 0);
        assert_eq!(block.retract_point(999_999_999), 0);

        // 4. Round-trip with retractions intact
        let decoded = TimeSeriesBlock::decode(&block.encode().unwrap()).unwrap();
        assert_eq!(decoded.live_count(), reference.len());

        // 5. Verify point_at equivalence across all timestamps + missing probes
        for &t in &timestamps {
            let expected = reference.get(&t).copied().map(TimeSeriesValueRef::Int64);
            assert_eq!(decoded.point_at(t), expected);
        }
        assert_eq!(decoded.point_at(timestamps[0] - 1), None);
        assert_eq!(decoded.point_at(*timestamps.last().unwrap() + 1), None);

        // 6. Verify range_scan & range_scan_i64 equivalence across several windows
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
        lying[22..30].copy_from_slice(&60i64.to_le_bytes());
        assert!(TimeSeriesBlock::decode(&lying).is_err());
        let empty = TimeSeriesBlock::from_f64(Vec::new(), Vec::new()).unwrap().encode().unwrap();
        assert!(!TimeSeriesHeader::peek(&empty).unwrap().overlaps(i64::MIN, i64::MAX));
        let mut shifted = empty.clone();
        shifted[14] = 1;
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
