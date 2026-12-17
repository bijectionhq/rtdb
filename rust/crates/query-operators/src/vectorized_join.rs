//! Vectorized single-key primitive hash-join build and probe index.
//!
//! Specializes single-key equi-joins on flat Arrow `Int64`, zoned `Timestamp`,
//! `Utf8`, and `Binary` columns with zero `Value` boxing, zero `Key`
//! construction, and zero `partition_point` binary searches per match.
//! Preserves exact build insertion order, `MemoryBudget` accounting,
//! cancellation checks, and `NullEquality` semantics across Inner, Left, Right,
//! Full, Single, Semi, and Anti joins.

use std::mem::size_of;
use std::sync::Arc;

use arrow_array::{
    Array, BinaryArray, Int64Array, StringArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, TimeUnit as ArrowTimeUnit};
use rtdb_budget::memory::MemoryReservation;
use rtdb_columnar::{BatchWork, Column, ColumnBatch};
use rtdb_value::{
    error::Result,
    logical::{LogicalType, ScalarType, TimeUnit},
};

use crate::reduction::without_nullability;

const EMPTY: u32 = u32::MAX;

#[inline]
fn mix64(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[inline]
fn hash_bytes(bytes: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h ^ (h >> 33)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PrimKeyType {
    I64,
    Timestamp(ArrowTimeUnit),
    Utf8,
    Binary,
}

#[derive(Clone, Copy)]
enum BoundBuildCol<'a> {
    I64(&'a [i64], Option<&'a NullBuffer>),
    Utf8(&'a StringArray),
    Binary(&'a BinaryArray),
}

#[derive(Clone, Copy)]
pub(crate) enum BoundProbeCol<'a> {
    AllNull,
    I64(&'a [i64], Option<&'a NullBuffer>),
    Utf8(&'a StringArray),
    Binary(&'a BinaryArray),
}

fn classify_column(col: &Column, len: usize) -> Option<(PrimKeyType, BoundBuildCol<'_>)> {
    let Column::Arrow { array, field, logical } = col else {
        return None;
    };
    if array.len() != len || array.data_type() != field.data_type() || !field.metadata().is_empty() {
        return None;
    }
    if logical.as_ref().is_some_and(|l| matches!(without_nullability(l), LogicalType::Nothing)) {
        return None;
    }
    match array.data_type() {
        DataType::Int64 => {
            if let Some(l) = logical && without_nullability(l) != &LogicalType::Scalar(ScalarType::I64) {
                return None;
            }
            let arr = array.as_any().downcast_ref::<Int64Array>()?;
            Some((PrimKeyType::I64, BoundBuildCol::I64(arr.values(), arr.nulls().filter(|n| n.null_count() > 0))))
        }
        DataType::Timestamp(unit, Some(_)) => {
            let expected = match unit {
                ArrowTimeUnit::Second => TimeUnit::Second,
                ArrowTimeUnit::Millisecond => TimeUnit::Millisecond,
                ArrowTimeUnit::Microsecond => TimeUnit::Microsecond,
                ArrowTimeUnit::Nanosecond => TimeUnit::Nanosecond,
            };
            if let Some(l) = logical {
                match without_nullability(l) {
                    LogicalType::Scalar(ScalarType::Timestamp { unit: lu, timezone: Some(_) })
                        if *lu == expected => {}
                    _ => return None,
                }
            }
            let bound = match unit {
                ArrowTimeUnit::Second => {
                    let arr = array.as_any().downcast_ref::<TimestampSecondArray>()?;
                    BoundBuildCol::I64(arr.values(), arr.nulls().filter(|n| n.null_count() > 0))
                }
                ArrowTimeUnit::Millisecond => {
                    let arr = array.as_any().downcast_ref::<TimestampMillisecondArray>()?;
                    BoundBuildCol::I64(arr.values(), arr.nulls().filter(|n| n.null_count() > 0))
                }
                ArrowTimeUnit::Microsecond => {
                    let arr = array.as_any().downcast_ref::<TimestampMicrosecondArray>()?;
                    BoundBuildCol::I64(arr.values(), arr.nulls().filter(|n| n.null_count() > 0))
                }
                ArrowTimeUnit::Nanosecond => {
                    let arr = array.as_any().downcast_ref::<TimestampNanosecondArray>()?;
                    BoundBuildCol::I64(arr.values(), arr.nulls().filter(|n| n.null_count() > 0))
                }
            };
            Some((PrimKeyType::Timestamp(*unit), bound))
        }
        DataType::Utf8 => {
            if let Some(l) = logical && without_nullability(l) != &LogicalType::Scalar(ScalarType::Utf8) {
                return None;
            }
            let arr = array.as_any().downcast_ref::<StringArray>()?;
            Some((PrimKeyType::Utf8, BoundBuildCol::Utf8(arr)))
        }
        DataType::Binary => {
            if let Some(l) = logical && without_nullability(l) != &LogicalType::Scalar(ScalarType::Binary) {
                return None;
            }
            let arr = array.as_any().downcast_ref::<BinaryArray>()?;
            Some((PrimKeyType::Binary, BoundBuildCol::Binary(arr)))
        }
        _ => None,
    }
}

#[derive(Clone, Copy)]
struct I64Slot {
    key: i64,
    head: u32,
    count: u32,
}

#[derive(Clone, Copy)]
struct BytesSlot {
    hash: u32,
    head: u32,
    count: u32,
}

enum IndexSlots {
    I64 { slots: Vec<I64Slot>, mask: usize },
    Bytes { slots: Vec<BytesSlot>, mask: usize },
}

/// Zero-`Value`-boxing hash table for single-key primitive equi-joins.
pub(crate) struct PrimitiveJoinIndex {
    key_type: PrimKeyType,
    build_key_col: usize,
    positions: Vec<(u32, u32)>,
    next: Vec<u32>,
    null_chain: Option<(u32, u32)>,
    slots: IndexSlots,
    _reservation: Arc<MemoryReservation>,
}

impl PrimitiveJoinIndex {
    /// Attempts to build a specialized primitive hash table over `batches`.
    /// Returns `Ok(None)` if the build batches are empty, heterogeneous,
    /// non-primitive, or if the memory budget cannot fit the index (caller falls
    /// back to `HashIndex`).
    pub(crate) fn try_build(
        batches: &[ColumnBatch],
        build_key_col: usize,
        rows: usize,
        work: &dyn BatchWork,
    ) -> Result<Option<Self>> {
        if rows == 0 || rows > i32::MAX as usize {
            return Ok(None);
        }
        // Verify all non-empty build batches share one supported flat primitive type.
        let mut key_type: Option<PrimKeyType> = None;
        for batch in batches {
            if batch.len == 0 {
                continue;
            }
            let Some((kt, _)) = batch.columns.get(build_key_col).and_then(|c| classify_column(c, batch.len)) else {
                return Ok(None);
            };
            match key_type {
                None => key_type = Some(kt),
                Some(prev) if prev == kt => {}
                Some(_) => return Ok(None),
            }
        }
        let Some(key_type) = key_type else {
            return Ok(None);
        };

        let expected = ((rows as u64).saturating_mul(10) / 6).max(16);
        let Some(capacity) = 1usize.checked_shl(u64::BITS - expected.leading_zeros()) else {
            return Ok(None);
        };
        let mask = capacity - 1;
        let memory = work.memory();

        let slot_size = match key_type {
            PrimKeyType::I64 | PrimKeyType::Timestamp(_) => size_of::<I64Slot>(),
            PrimKeyType::Utf8 | PrimKeyType::Binary => size_of::<BytesSlot>(),
        };
        let Some(retained_bytes) = rows
            .checked_mul(size_of::<(u32, u32)>() + size_of::<u32>())
            .and_then(|b| b.checked_add(capacity.checked_mul(slot_size)?))
            .and_then(|b| b.checked_add(256))
        else {
            return Ok(None);
        };
        let Some(temp_bytes) = capacity.checked_mul(size_of::<u32>()) else {
            return Ok(None);
        };
        let Some(reservation) = memory.try_reserve(retained_bytes) else {
            return Ok(None);
        };
        let Some(_tails_charge) = memory.try_reserve(temp_bytes) else {
            return Ok(None);
        };

        let mut positions = Vec::with_capacity(rows);
        let mut next = vec![EMPTY; rows];
        // NULLs have ordinals just like ordinary keys. Link them in the funded
        // next array, preserving build order across batch boundaries.
        let mut null_head = EMPTY;
        let mut null_tail = EMPTY;
        let mut null_count = 0u32;
        let mut append_null = |ord: u32, next: &mut [u32]| {
            if null_tail == EMPTY {
                null_head = ord;
            } else {
                next[null_tail as usize] = ord;
            }
            null_tail = ord;
            null_count += 1;
        };
        let mut tails = vec![EMPTY; capacity];

        let slots = match key_type {
            PrimKeyType::I64 | PrimKeyType::Timestamp(_) => {
                let mut slots = vec![I64Slot { key: 0, head: EMPTY, count: 0 }; capacity];
                for (b_idx, batch) in batches.iter().enumerate() {
                    if batch.len == 0 {
                        continue;
                    }
                    let (_, BoundBuildCol::I64(vals, nulls)) =
                        classify_column(&batch.columns[build_key_col], batch.len).expect("verified build col")
                    else {
                        unreachable!();
                    };
                    for (row, &val) in vals.iter().enumerate() {
                        work.check_cancelled_at(positions.len())?;
                        let ord = positions.len() as u32;
                        positions.push((b_idx as u32, row as u32));
                        if nulls.is_some_and(|n| !n.is_valid(row)) {
                            append_null(ord, &mut next);
                            continue;
                        }
                        let mut idx = (mix64(val as u64) as usize) & mask;
                        loop {
                            let slot = &mut slots[idx];
                            if slot.head == EMPTY {
                                slot.key = val;
                                slot.head = ord;
                                slot.count = 1;
                                tails[idx] = ord;
                                break;
                            }
                            if slot.key == val {
                                next[tails[idx] as usize] = ord;
                                tails[idx] = ord;
                                slot.count += 1;
                                break;
                            }
                            idx = (idx + 1) & mask;
                        }
                    }
                }
                IndexSlots::I64 { slots, mask }
            }
            PrimKeyType::Utf8 | PrimKeyType::Binary => {
                let is_utf8 = key_type == PrimKeyType::Utf8;
                let mut slots = vec![BytesSlot { hash: 0, head: EMPTY, count: 0 }; capacity];
                for (b_idx, batch) in batches.iter().enumerate() {
                    if batch.len == 0 {
                        continue;
                    }
                    let bound = classify_column(&batch.columns[build_key_col], batch.len)
                        .expect("verified build col")
                        .1;
                    for row in 0..batch.len {
                        work.check_cancelled_at(positions.len())?;
                        let ord = positions.len() as u32;
                        positions.push((b_idx as u32, row as u32));
                        let bytes = match bound {
                            BoundBuildCol::Utf8(arr) => {
                                if arr.is_null(row) {
                                    append_null(ord, &mut next);
                                    continue;
                                }
                                arr.value(row).as_bytes()
                            }
                            BoundBuildCol::Binary(arr) => {
                                if arr.is_null(row) {
                                    append_null(ord, &mut next);
                                    continue;
                                }
                                arr.value(row)
                            }
                            _ => unreachable!(),
                        };
                        let h = hash_bytes(bytes);
                        let h32 = (h ^ (h >> 32)) as u32;
                        let mut idx = (h as usize) & mask;
                        loop {
                            let slot = &mut slots[idx];
                            if slot.head == EMPTY {
                                slot.hash = h32;
                                slot.head = ord;
                                slot.count = 1;
                                tails[idx] = ord;
                                break;
                            }
                            if slot.hash == h32 {
                                let (hb, hr) = positions[slot.head as usize];
                                let existing = build_bytes_at(
                                    &batches[hb as usize].columns[build_key_col],
                                    hr as usize,
                                    is_utf8,
                                );
                                if existing == bytes {
                                    next[tails[idx] as usize] = ord;
                                    tails[idx] = ord;
                                    slot.count += 1;
                                    break;
                                }
                            }
                            idx = (idx + 1) & mask;
                        }
                    }
                }
                IndexSlots::Bytes { slots, mask }
            }
        };

        Ok(Some(Self {
            key_type,
            build_key_col,
            positions,
            next,
            null_chain: (null_count != 0).then_some((null_head, null_count)),
            slots,
            _reservation: reservation,
        }))
    }

    /// Binds a probe batch's key column if it is directly compatible with this index.
    /// Returns `None` if the probe column has a different physical/logical type or
    /// non-flat layout (caller converts to general `HashIndex` and falls back).
    pub(crate) fn bind_probe<'a>(&self, probe: &'a ColumnBatch, probe_key_col: usize) -> Option<BoundProbeCol<'a>> {
        let Column::Arrow { array, field, logical } = probe.columns.get(probe_key_col)? else {
            return None;
        };
        if array.len() != probe.len || array.data_type() != field.data_type() || !field.metadata().is_empty() {
            return None;
        }
        if logical.as_ref().is_some_and(|l| matches!(without_nullability(l), LogicalType::Nothing)) {
            return None;
        }
        if array.data_type() == &DataType::Null {
            return Some(BoundProbeCol::AllNull);
        }
        let (kt, bound) = classify_column(&probe.columns[probe_key_col], probe.len)?;
        if kt != self.key_type {
            return None;
        }
        Some(match bound {
            BoundBuildCol::I64(vals, nulls) => BoundProbeCol::I64(vals, nulls),
            BoundBuildCol::Utf8(arr) => BoundProbeCol::Utf8(arr),
            BoundBuildCol::Binary(arr) => BoundProbeCol::Binary(arr),
        })
    }

    #[inline]
    pub(crate) fn lookup_i64(&self, key: i64) -> Option<(u32, u32)> {
        let IndexSlots::I64 { slots, mask } = &self.slots else { unreachable!() };
        let mut idx = (mix64(key as u64) as usize) & *mask;
        loop {
            let slot = slots[idx];
            if slot.head == EMPTY {
                return None;
            }
            if slot.key == key {
                return Some((slot.head, slot.count));
            }
            idx = (idx + 1) & *mask;
        }
    }

    #[inline]
    pub(crate) fn lookup_bytes(&self, bytes: &[u8], build_batches: &[ColumnBatch]) -> Option<(u32, u32)> {
        let IndexSlots::Bytes { slots, mask } = &self.slots else { unreachable!() };
        let is_utf8 = self.key_type == PrimKeyType::Utf8;
        let h = hash_bytes(bytes);
        let h32 = (h ^ (h >> 32)) as u32;
        let mut idx = (h as usize) & *mask;
        loop {
            let slot = slots[idx];
            if slot.head == EMPTY {
                return None;
            }
            if slot.hash == h32 {
                let (hb, hr) = self.positions[slot.head as usize];
                let existing = build_bytes_at(
                    &build_batches[hb as usize].columns[self.build_key_col],
                    hr as usize,
                    is_utf8,
                );
                if existing == bytes {
                    return Some((slot.head, slot.count));
                }
            }
            idx = (idx + 1) & *mask;
        }
    }

    #[inline]
    pub(crate) fn lookup_null(&self) -> Option<(u32, u32)> {
        self.null_chain
    }

    #[inline]
    pub(crate) fn position(&self, ord: u32) -> (usize, usize) {
        let (b, r) = self.positions[ord as usize];
        (b as usize, r as usize)
    }

    #[inline]
    pub(crate) fn chain(&self, head: u32) -> ChainIter<'_> {
        ChainIter { next: &self.next, cur: head }
    }
}

pub(crate) struct ChainIter<'a> {
    next: &'a [u32],
    cur: u32,
}

impl Iterator for ChainIter<'_> {
    type Item = u32;

    #[inline]
    fn next(&mut self) -> Option<u32> {
        if self.cur == EMPTY {
            return None;
        }
        let ord = self.cur;
        self.cur = self.next[ord as usize];
        Some(ord)
    }
}

#[inline]
fn build_bytes_at(col: &Column, row: usize, is_utf8: bool) -> &[u8] {
    let Column::Arrow { array, .. } = col else { unreachable!("verified build arrow column") };
    if is_utf8 {
        array
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray")
            .value(row)
            .as_bytes()
    } else {
        array
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("BinaryArray")
            .value(row)
    }
}
