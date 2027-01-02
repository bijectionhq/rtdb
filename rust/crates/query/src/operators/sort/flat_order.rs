//! The sort order of flat key columns, read without a `Value`.
//!
//! A [`SortColumn`] gives each present cell a word that orders as the cell does. For text and binary cells the word is
//! the first eight bytes, so equal words leave the order to the whole cells.

#[path = "flat_order_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod flat_order_step;

#[path = "byte_order.rs"]
mod byte_order;

use std::cmp::Ordering;
use super::{SortWork, order_step, sort_size_error, sort_step};
use rtdb_value::error::Result;

use arrow_array::types::{Float32Type, Float64Type, Int32Type};
use arrow_array::{Array, FixedSizeBinaryArray};
use arrow_buffer::NullBuffer;
use rtdb_columnar::{Column, StoredVector};
use {
    rtdb_value::{
        float_order::f64_key,
        lex_native,
    },
    rtdb_scalar::truth::Order,
    rtdb_scalar::key_order,
    rtdb_storage_encoding::{
        logical::LogicalType,
        order::TotalF64,
    },
};

use super::super::flat_keys::{KeyCell, KeyColumn, KeyKind, flat, flat_layout, words};
use super::super::reduction::without_nullability;

pub(super) use super::kind::SortKind;

impl SortKind {
    pub(super) fn of(logical: &LogicalType) -> Option<Self> {
        match without_nullability(logical) {
            LogicalType::Scalar(scalar) => super::kind::sort_kind(scalar),
            _ => None,
        }
    }

    /// Equal words are equal cells.
    #[inline]
    fn is_word(self) -> bool {
        flat_order_step::word_decides(
            matches!(self, Self::Key(KeyKind::Utf8 | KeyKind::Binary)),
            matches!(self, Self::FixedSizeBinary),
        )
    }
}

/// One key of a sort.
#[derive(Clone, Copy)]
pub(super) struct SortKey {
    pub(super) kind: SortKind,
    pub(super) descending: bool,
    pub(super) nulls_first: bool,
}

impl SortKey {
    /// Whether [`Self::words`] alone decides the order.
    #[inline]
    pub(super) fn is_word(self) -> bool { self.kind.is_word() }

    /// The order of two cells by their words. For a kind that is no word, `Equal` decides nothing.
    #[inline]
    pub(super) fn words(self, left: Option<u64>, right: Option<u64>) -> Ordering {
        self.directed(left, right, |left, right| flat_order_step::compare_words(*left, *right).cmp(&0))
    }

    #[inline]
    pub(super) fn cells(self, left: SortColumn<'_>, left_row: usize, right: SortColumn<'_>, right_row: usize) -> Ordering {
        if self.is_word() {
            self.words(left.word(left_row), right.word(right_row))
        } else {
            self.compare_bytes(left.bytes(left_row), right.bytes(right_row))
        }
    }

    #[inline]
    pub(super) fn compare_bytes(self, left: Option<&[u8]>, right: Option<&[u8]>) -> Ordering {
        self.directed(left, right, |left, right| lex_native::compare(left, right))
    }

    #[inline]
    fn directed<T>(self, left: Option<T>, right: Option<T>, compare: impl FnOnce(&T, &T) -> Ordering) -> Ordering {
        match (&left, &right) {
            (Some(left), Some(right)) => key_order::directed(self.descending, compare(left, right).into()).into(),
            _ => key_order::by_absence(self.nulls_first, left.is_none(), right.is_none()).unwrap_or(Order::Equal).into(),
        }
    }
}

/// The cells of one sort key column.
#[derive(Clone, Copy)]
pub(super) enum SortColumn<'a> {
    Key(KeyColumn<'a>),
    I32(&'a [i32], Option<&'a NullBuffer>),
    F64(&'a [f64], Option<&'a NullBuffer>),
    F32(&'a [f32], Option<&'a NullBuffer>),
    FixedSizeBinary(&'a FixedSizeBinaryArray),
}

impl<'a> SortColumn<'a> {
    /// The cells of a flat column of `len` rows that has this kind or the null type.
    pub(super) fn bind(column: &'a Column, len: usize, kind: SortKind) -> Option<Self> {
        let (array, logical) = flat(column, len)?;
        Self::from_flat(array, logical, kind)
    }

    pub(super) fn bind_source(source: Option<&'a StoredVector>, kind: SortKind) -> Option<Self> {
        let Some((array, field, logical, _)) = source else { return Some(Self::Key(KeyColumn::Nulls)) };
        let (array, logical) = flat_layout(array.as_ref(), field, logical.as_ref(), array.len())?;
        Self::from_flat(array, logical, kind)
    }

    fn from_flat(array: &'a dyn Array, logical: Option<&LogicalType>, kind: SortKind) -> Option<Self> {
        if let Some((held, cells)) = KeyColumn::from_flat(array, logical) {
            return flat_order_step::kind_fits(held.map(|held| SortKind::Key(held) == kind)).then_some(Self::Key(cells));
        }
        if !flat_order_step::kind_fits(logical.map(|logical| SortKind::of(logical) == Some(kind))) { return None; }
        match kind {
            SortKind::Key(_) => None,
            SortKind::I32 => words::<Int32Type>(array).map(|(values, nulls)| Self::I32(values, nulls)),
            SortKind::F64 => words::<Float64Type>(array).map(|(values, nulls)| Self::F64(values, nulls)),
            SortKind::F32 => words::<Float32Type>(array).map(|(values, nulls)| Self::F32(values, nulls)),
            SortKind::FixedSizeBinary => array.as_any().downcast_ref().map(Self::FixedSizeBinary),
        }
    }

    /// The ordering word of a cell, or `None` for NULL.
    #[inline]
    #[allow(clippy::indexing_slicing, reason = "`bind` admits a column only with a value for each row of its page.")]
    pub(super) fn word(self, row: usize) -> Option<u64> {
        use rtdb_storage_encoding::signed_word::signed_order;
        let present = |nulls: Option<&NullBuffer>| flat_order_step::present(nulls.map(|nulls| nulls.is_valid(row)));
        match self {
            Self::Key(column) => key_word(column.cell(row)),
            Self::I32(values, nulls) => present(nulls).then(|| signed_order(flat_order_step::widen(values[row]))),
            Self::F64(values, nulls) => present(nulls).then(|| f64_key(TotalF64::new(values[row]).get())),
            Self::F32(values, nulls) => present(nulls).then(|| f64_key(TotalF64::new(f64::from(values[row])).get())),
            Self::FixedSizeBinary(array) => fixed_bytes(array, row).map(first_word),
        }
    }

    /// The bytes of a text or binary cell, or `None` for NULL.
    #[inline]
    #[allow(clippy::unreachable, reason = "`SortKey::cells` reads bytes only of a kind that is not a word.")]
    pub(super) fn bytes(self, row: usize) -> Option<&'a [u8]> {
        match self {
            Self::Key(column) => match column.cell(row) {
                KeyCell::Null => None,
                KeyCell::Bytes(bytes) => Some(bytes),
                KeyCell::I64(_) | KeyCell::Bool(_) => unreachable!("a word kind orders by its words"),
            },
            Self::FixedSizeBinary(array) => fixed_bytes(array, row),
            Self::I32(..) | Self::F64(..) | Self::F32(..) => unreachable!("a word kind orders by its words"),
        }
    }
}

#[inline]
fn fixed_bytes(array: &FixedSizeBinaryArray, row: usize) -> Option<&[u8]> {
    flat_order_step::present(array.nulls().map(|nulls| nulls.is_valid(row))).then(|| array.value(row))
}

#[inline]
fn key_word(cell: KeyCell<'_>) -> Option<u64> {
    match cell {
        KeyCell::Null => None,
        KeyCell::I64(value) => Some(rtdb_storage_encoding::signed_word::signed_order(value)),
        KeyCell::Bool(value) => Some(flat_order_step::boolean_word(value)),
        KeyCell::Bytes(bytes) => Some(first_word(bytes)),
    }
}

/// The first eight bytes, filled up with zeros. Two texts whose words differ order as the words do.
#[inline]
fn first_word(bytes: &[u8]) -> u64 {
    u64::from_be_bytes(flat_order_step::prefix(bytes))
}

/// One slot per row. Byte keys borrow their complete value from the input, including
/// the suffix of keys that share the same first word.
enum FlatCells<'a> {
    Dense(Vec<u64>),
    Words(Vec<Option<u64>>),
    Bytes(Vec<Option<&'a [u8]>>),
}

pub(super) struct FlatKey<'a> {
    key: SortKey,
    cells: FlatCells<'a>,
}

impl<'a> FlatKey<'a> {
    pub(super) fn new(key: SortKey, rows: usize, layout: FlatLayout) -> Self {
        let cells = if layout == FlatLayout::DenseWords {
            FlatCells::Dense(Vec::with_capacity(rows))
        } else if key.is_word() {
            FlatCells::Words(Vec::with_capacity(rows))
        } else {
            FlatCells::Bytes(Vec::with_capacity(rows))
        };
        Self { key, cells }
    }

    pub(super) fn append(
        &mut self, rows: usize, work: &dyn SortWork, read: impl Fn(usize) -> (SortColumn<'a>, usize),
    ) -> Result<()> {
        for start in (0..rows).step_by(1024) {
            work.check_cancelled()?;
            let chunk = start..rows.min(start.saturating_add(1024));
            match &mut self.cells {
                FlatCells::Dense(words) => for row in chunk {
                    let (column, offset) = read(row);
                    words.push(column.word(offset).ok_or_else(|| super::super::broken("A dense sort word is absent"))?);
                },
                FlatCells::Words(words) => words.extend(chunk.map(&read).map(|(column, offset)| column.word(offset))),
                FlatCells::Bytes(bytes) => bytes.extend(chunk.map(&read).map(|(column, offset)| column.bytes(offset))),
            }
        }
        Ok(())
    }

    pub(super) fn order(keys: &[Self], len: usize, work: &dyn SortWork) -> Result<Vec<usize>> {
        if let [key] = keys {
            let check = || work.check_cancelled();
            let ordered = match &key.cells {
                FlatCells::Dense(words) if words.len() == len => {
                    ordered_run(words, |a, b| key.key.words(Some(a), Some(b)), check)?
                }
                FlatCells::Words(words) if words.len() == len => ordered_run(words, |a, b| key.key.words(a, b), check)?,
                FlatCells::Bytes(values) if values.len() == len => ordered_run(values, |a, b| key.key.compare_bytes(a, b), check)?,
                _ => None,
            };
            if let Some(order) = ordered { return Ok(order); }
        }
        if flat_order_step::use_radix(len, keys.len())
            && let Some(order) = radix_order(keys, len, || work.check_cancelled())?
        {
            return Ok(order);
        }
        let mut comparisons = 0usize;
        super::stable_sort(len, |left, right| {
            work.check_cancelled_at(comparisons)?;
            comparisons = sort_step::retained_bytes(comparisons, 1).ok_or_else(sort_size_error)?;
            compare_tuple(keys, left, right)
        })
    }

    #[inline]
    fn compare(&self, left: usize, right: usize) -> Result<Ordering> {
        let missing = || super::super::broken("A flat sort row has no key cell");
        match &self.cells {
            FlatCells::Dense(words) => Ok(self.key.words(
                Some(*words.get(left).ok_or_else(missing)?), Some(*words.get(right).ok_or_else(missing)?),
            )),
            FlatCells::Words(words) => Ok(self.key.words(
                *words.get(left).ok_or_else(missing)?, *words.get(right).ok_or_else(missing)?,
            )),
            FlatCells::Bytes(bytes) => Ok(self.key.compare_bytes(
                *bytes.get(left).ok_or_else(missing)?, *bytes.get(right).ok_or_else(missing)?,
            )),
        }
    }
}

/// One layout covers every key in the block. A later nullable or byte
/// column widens the estimate for all rows before deciding when to spill.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum FlatLayout { DenseWords, General }

impl FlatLayout {
    pub(super) fn including(self, column: SortColumn<'_>) -> Self {
        if self == Self::General { return self; }
        let word_nulls = match column {
            SortColumn::Key(KeyColumn::I64(_, nulls)) | SortColumn::I32(_, nulls)
            | SortColumn::F64(_, nulls) | SortColumn::F32(_, nulls) => Some(nulls.map_or(0, |mask| mask.null_count())),
            SortColumn::Key(KeyColumn::Bool(array)) => Some(array.null_count()),
            SortColumn::Key(KeyColumn::Nulls | KeyColumn::Utf8(_) | KeyColumn::Binary(_)) | SortColumn::FixedSizeBinary(_) => None,
        };
        if flat_order_step::dense_column(word_nulls) { Self::DenseWords } else { Self::General }
    }

    pub(super) fn key_bytes(self, rows: usize, width: usize, readers: usize) -> usize {
        let slot = match self {
            Self::DenseWords => size_of::<u64>(),
            Self::General => size_of::<Option<u64>>().max(size_of::<Option<&[u8]>>()),
        };
        let keys = sort_step::flat_storage(rows, width, size_of::<FlatKey<'_>>(), slot);
        sort_step::charge(keys, sort_step::slots(readers, size_of::<SortColumn<'_>>()))
    }
}

/// A nondecreasing run already has the desired order. Only a strictly
/// decreasing run can be reversed without also reversing tied rows.
fn ordered_run<T: Copy, E>(
    cells: &[T], compare: impl Fn(T, T) -> Ordering, mut check: impl FnMut() -> std::result::Result<(), E>,
) -> std::result::Result<Option<Vec<usize>>, E> {
    let Some((&first, rest)) = cells.split_first() else { return Ok(Some(vec![])) };
    let reverse = rest.first().is_some_and(|&second| order_step::stands_after(compare(first, second)));
    let mut previous = first;
    for chunk in rest.chunks(1024) {
        check()?;
        for &cell in chunk {
            if !order_step::extends_run(compare(previous, cell), reverse) { return Ok(None); }
            previous = cell;
        }
    }
    let positions = 0..cells.len();
    Ok(Some(if reverse { positions.rev().collect() } else { positions.collect() }))
}

#[inline]
fn compare_tuple(keys: &[FlatKey<'_>], left: usize, right: usize) -> Result<Ordering> {
    for key in keys {
        let order = key.compare(left, right)?;
        if !order.is_eq() { return Ok(order); }
    }
    Ok(Ordering::Equal)
}

/// Tiny partitions retain the order of earlier passes, including exact ties.
#[allow(clippy::indexing_slicing, reason = "Both positions of each adjacent swap lie inside the partition.")]
fn insertion<E>(
    rows: &mut [usize], compare: impl Fn(usize, usize) -> std::result::Result<Ordering, E>,
) -> std::result::Result<(), E> {
    for i in 1..rows.len() {
        let mut j = i;
        while j > 0 && compare(rows[j - 1], rows[j])?.is_gt() {
            rows.swap(j - 1, j);
            j -= 1;
        }
    }
    Ok(())
}

enum Destination { Rows, Scratch }

/// Every pass stably reorders input ordinals using the same two buffers.
/// If a byte partition exceeds its skew bound the caller starts a comparison sort from input order.
#[allow(clippy::indexing_slicing, reason = "All keys cover the block. Each pass permutes only its own slice of ordinals.")]
/// Compact `u32` radix sort for dense non-null word keys (`len <= u32::MAX`): halves ordinal
/// working-set bandwidth, computes all active byte histograms in one sequential pass over `words`,
/// and streams pass 0 directly from `words` without reading an identity index array.
#[allow(clippy::indexing_slicing, reason = "Every `words` slice has length `len <= u32::MAX`, `order.len() == scratch.len() == len`, and byte buckets are in `0..256`.")]
fn radix_order_dense_u32(
    keys: &[FlatKey<'_>],
    len: usize,
    check: impl Fn() -> Result<()> + Copy,
) -> Result<Vec<usize>> {
    if len == 0 {
        return Ok(Vec::new());
    }
    let mut order = vec![0u32; len];
    let mut scratch = vec![0u32; len];
    let mut identity = true;

    for key in keys.iter().rev() {
        let FlatCells::Dense(words) = &key.cells else { continue; };
        let first_word = words[0];
        let mut varying = 0u64;
        let mut min = u64::MAX;
        let mut max = 0u64;
        for chunk in words.chunks(1024) {
            check()?;
            for &word in chunk {
                min = min.min(word);
                max = max.max(word);
                varying |= word ^ first_word;
            }
        }
        let (base, digits) = radix_digits(varying, min, max);
        let mut shifts = [0u64; 8];
        let mut shift_count = 0usize;
        for shift in (0u64..64).step_by(8) {
            if flat_order_step::needs_pass(digits, shift, false) {
                shifts[shift_count] = shift;
                shift_count += 1;
            }
        }
        if shift_count == 0 {
            continue;
        }
        let flip = if key.key.descending { 0xFFusize } else { 0usize };

        // Compute histograms for all active passes in a single sequential streaming scan of `words`.
        let mut hists = [[0u32; 256]; 8];
        match shift_count {
            1 => {
                let s0 = shifts[0];
                for chunk in words.chunks(1024) {
                    check()?;
                    for &word in chunk {
                        let rank = word.wrapping_sub(base);
                        hists[0][(((rank >> s0) as usize) & 0xFF) ^ flip] += 1;
                    }
                }
            }
            2 => {
                let (s0, s1) = (shifts[0], shifts[1]);
                for chunk in words.chunks(1024) {
                    check()?;
                    for &word in chunk {
                        let rank = word.wrapping_sub(base);
                        hists[0][(((rank >> s0) as usize) & 0xFF) ^ flip] += 1;
                        hists[1][(((rank >> s1) as usize) & 0xFF) ^ flip] += 1;
                    }
                }
            }
            3 => {
                let (s0, s1, s2) = (shifts[0], shifts[1], shifts[2]);
                for chunk in words.chunks(1024) {
                    check()?;
                    for &word in chunk {
                        let rank = word.wrapping_sub(base);
                        hists[0][(((rank >> s0) as usize) & 0xFF) ^ flip] += 1;
                        hists[1][(((rank >> s1) as usize) & 0xFF) ^ flip] += 1;
                        hists[2][(((rank >> s2) as usize) & 0xFF) ^ flip] += 1;
                    }
                }
            }
            4 => {
                let (s0, s1, s2, s3) = (shifts[0], shifts[1], shifts[2], shifts[3]);
                for chunk in words.chunks(1024) {
                    check()?;
                    for &word in chunk {
                        let rank = word.wrapping_sub(base);
                        hists[0][(((rank >> s0) as usize) & 0xFF) ^ flip] += 1;
                        hists[1][(((rank >> s1) as usize) & 0xFF) ^ flip] += 1;
                        hists[2][(((rank >> s2) as usize) & 0xFF) ^ flip] += 1;
                        hists[3][(((rank >> s3) as usize) & 0xFF) ^ flip] += 1;
                    }
                }
            }
            _ => {
                for chunk in words.chunks(1024) {
                    check()?;
                    for &word in chunk {
                        let rank = word.wrapping_sub(base);
                        for p in 0..shift_count {
                            let s = shifts[p];
                            hists[p][(((rank >> s) as usize) & 0xFF) ^ flip] += 1;
                        }
                    }
                }
            }
        }

        for p in 0..shift_count {
            let mut start = 0u32;
            for slot in &mut hists[p] {
                let count = *slot;
                *slot = start;
                start += count;
            }
        }

        for p in 0..shift_count {
            let shift = shifts[p];
            let offsets = &mut hists[p];
            if identity {
                let mut row_base = 0u32;
                for chunk in words.chunks(1024) {
                    check()?;
                    for (i, &word) in chunk.iter().enumerate() {
                        let b = (((word.wrapping_sub(base) >> shift) as usize) & 0xFF) ^ flip;
                        let dest = offsets[b] as usize;
                        scratch[dest] = row_base + i as u32;
                        offsets[b] = (dest + 1) as u32;
                    }
                    row_base += chunk.len() as u32;
                }
                std::mem::swap(&mut order, &mut scratch);
                identity = false;
            } else {
                for chunk in order.chunks(1024) {
                    check()?;
                    for &row in chunk {
                        let b = (((words[row as usize].wrapping_sub(base) >> shift) as usize) & 0xFF) ^ flip;
                        let dest = offsets[b] as usize;
                        scratch[dest] = row;
                        offsets[b] = (dest + 1) as u32;
                    }
                }
                std::mem::swap(&mut order, &mut scratch);
            }
        }
    }

    if identity {
        Ok((0..len).collect())
    } else {
        Ok(order.into_iter().map(|row| row as usize).collect())
    }
}

fn radix_order(keys: &[FlatKey<'_>], len: usize, check: impl Fn() -> Result<()> + Copy) -> Result<Option<Vec<usize>>> {
    if u32::try_from(len).is_ok()
        && keys.iter().all(|key| matches!(&key.cells, FlatCells::Dense(words) if words.len() == len))
    {
        return radix_order_dense_u32(keys, len, check).map(Some);
    }
    let mut order: Vec<_> = (0..len).collect();
    let mut scratch = vec![0; len];
    let pass = |key: &FlatKey<'_>, rows: &mut [usize], scratch: &mut [usize]| -> Result<Option<Destination>> {
        match &key.cells {
            FlatCells::Dense(words) => radix_key_dense(words, key.key, rows, scratch, check).map(Some),
            FlatCells::Words(words) => radix_key(words, key.key, rows, scratch, check).map(Some),
            FlatCells::Bytes(cells) => {
                if cells.len() != len { return Err(super::super::broken("A radix sort key has the wrong row count")); }
                let done = byte_order::reorder(cells, rows, scratch, key.key.descending, key.key.nulls_first, check)?;
                Ok(done.then_some(Destination::Rows))
            }
        }
    };

    // Resolve a mixed tuple's leading key first. Only ties need the more
    // expensive secondary passes, which run least significant key first.
    let split = flat_order_step::use_byte_order(keys.len(), keys.iter().any(|key| !key.key.is_word()));
    let (whole, tail) = keys.split_at(if split { 1 } else { keys.len() });
    for key in whole.iter().rev() {
        match pass(key, &mut order, &mut scratch)? {
            Some(Destination::Rows) => {}
            Some(Destination::Scratch) => std::mem::swap(&mut order, &mut scratch),
            None => return Ok(None),
        }
    }
    if let [leading] = whole && !tail.is_empty() {
        let tied = |a: usize, b: usize| match &leading.cells {
            FlatCells::Dense(values) => values[a] == values[b],
            FlatCells::Words(values) => values[a] == values[b],
            FlatCells::Bytes(values) => values[a] == values[b],
        };
        let mut start = 0;
        for end in 1..=len {
            if end % 1024 == 0 { check()?; }
            if end < len && tied(order[end - 1], order[end]) { continue; }
            if end - start > 1 {
                let rows = &mut order[start..end];
                if flat_order_step::compare_ties(rows.len()) {
                    check()?;
                    insertion(rows, |a, b| compare_tuple(tail, a, b))?;
                } else {
                    for key in tail.iter().rev() {
                        let spare = &mut scratch[start..end];
                        match pass(key, rows, spare)? {
                            Some(Destination::Rows) => {}
                            Some(Destination::Scratch) => rows.copy_from_slice(spare),
                            None => return Ok(None),
                        }
                    }
                }
            }
            start = end;
        }
    }
    Ok(Some(order))
}

/// A small range crossing zero or a byte boundary can differ in many
/// high digits. Subtracting the minimum preserves the order. The range
/// bounds the high bits and all identical low bits become zero. Keep the
/// original words when skipping their constant digits costs fewer passes.
fn radix_digits(varying: u64, min: u64, max: u64) -> (u64, u64) {
    let span = max.saturating_sub(min);
    let high = u64::MAX.checked_shr(span.leading_zeros()).unwrap_or_default();
    let low = u64::MAX.checked_shl(varying.trailing_zeros()).unwrap_or_default();
    let shifted = high & low;
    let passes = |mask| (0..64).step_by(8).filter(|&shift| flat_order_step::needs_pass(mask, shift, false)).count();
    if passes(shifted) < passes(varying) { (min, shifted) } else { (0, varying) }
}

/// Histograms and ranges do not depend on order. Read the original
/// contiguous words for a full pass and gather only for a tied subset.
#[inline]
fn visit_words<Word: Copy>(
    words: &[Word], order: &[usize], check: &impl Fn() -> Result<()>, mut visit: impl FnMut(Word) -> Result<()>,
) -> Result<()> {
    if order.len() == words.len() {
        for chunk in words.chunks(1024) {
            check()?;
            for &word in chunk { visit(word)?; }
        }
    } else {
        for chunk in order.chunks(1024) {
            check()?;
            for &row in chunk {
                let word = *words.get(row).ok_or_else(|| super::super::broken("A radix sort position is outside its storage"))?;
                visit(word)?;
            }
        }
    }
    Ok(())
}


/// Direct-indexed, branchless-descending radix sort for non-null `u64` sort keys.
#[allow(clippy::indexing_slicing, reason = "Caller guarantees every row in `order` is below `words.len()`, `order.len() == scratch.len()`, and every byte bucket is in `0..256`.")]
fn radix_key_dense<'a>(
    words: &[u64],
    key: SortKey,
    mut order: &'a mut [usize],
    mut scratch: &'a mut [usize],
    check: impl Fn() -> Result<()>,
) -> Result<Destination> {
    if order.is_empty() {
        return Ok(Destination::Rows);
    }
    let full = order.len() == words.len();
    let first_word = if full { words[0] } else { words[order[0]] };
    let mut varying = 0u64;
    let mut min = u64::MAX;
    let mut max = 0u64;
    if full {
        for chunk in words.chunks(1024) {
            check()?;
            for &word in chunk {
                min = min.min(word);
                max = max.max(word);
                varying |= word ^ first_word;
            }
        }
    } else {
        for chunk in order.chunks(1024) {
            check()?;
            for &row in chunk {
                let word = words[row];
                min = min.min(word);
                max = max.max(word);
                varying |= word ^ first_word;
            }
        }
    }
    let (base, digits) = radix_digits(varying, min, max);
    let mut shifts = (0..64).step_by(8).filter(move |&shift| flat_order_step::needs_pass(digits, shift, false));
    let Some(mut shift) = shifts.next() else { return Ok(Destination::Rows) };
    let flip = if key.descending { 0xFFusize } else { 0usize };

    let mut offsets = [0usize; 256];
    if full {
        for chunk in words.chunks(1024) {
            check()?;
            for &word in chunk {
                let b = (((word.wrapping_sub(base) >> shift) as usize) & 0xFF) ^ flip;
                offsets[b] += 1;
            }
        }
    } else {
        for chunk in order.chunks(1024) {
            check()?;
            for &row in chunk {
                let word = words[row];
                let b = (((word.wrapping_sub(base) >> shift) as usize) & 0xFF) ^ flip;
                offsets[b] += 1;
            }
        }
    }

    let mut flipped = false;
    loop {
        let next = shifts.next();
        let mut start = 0usize;
        for slot in &mut offsets {
            let count = *slot;
            *slot = start;
            start += count;
        }
        if let Some(next_shift) = next {
            let mut counts = [0usize; 256];
            for chunk in order.chunks(1024) {
                check()?;
                for &row in chunk {
                    let rank = words[row].wrapping_sub(base);
                    let b_next = (((rank >> next_shift) as usize) & 0xFF) ^ flip;
                    counts[b_next] += 1;
                    let b = (((rank >> shift) as usize) & 0xFF) ^ flip;
                    let dest = offsets[b];
                    scratch[dest] = row;
                    offsets[b] = dest + 1;
                }
            }
            std::mem::swap(&mut order, &mut scratch);
            flipped = !flipped;
            shift = next_shift;
            offsets = counts;
        } else {
            for chunk in order.chunks(1024) {
                check()?;
                for &row in chunk {
                    let rank = words[row].wrapping_sub(base);
                    let b = (((rank >> shift) as usize) & 0xFF) ^ flip;
                    let dest = offsets[b];
                    scratch[dest] = row;
                    offsets[b] = dest + 1;
                }
            }
            flipped = !flipped;
            break;
        }
    }
    Ok(if flipped { Destination::Scratch } else { Destination::Rows })
}

fn radix_key<'a, Word: Copy + Into<Option<u64>>>(
    words: &[Word], key: SortKey, mut order: &'a mut [usize], mut scratch: &'a mut [usize], check: impl Fn() -> Result<()>,
) -> Result<Destination> {
    let missing = || super::super::broken("A radix sort position is outside its storage");
    let mut varying = 0u64;
    let mut first = None;
    let mut min = u64::MAX;
    let mut max = 0u64;
    let mut has_null = false;
    visit_words(words, order, &check, |word| {
        match word.into() {
            Some(word) => {
                min = min.min(word);
                max = max.max(word);
                varying = flat_order_step::variation(varying, *first.get_or_insert(word), word);
            },
            None => has_null = true,
        }
        Ok(())
    })?;
    if first.is_none() { return Ok(Destination::Rows); }
    // One stable scatter separates all NULLs, even when the most
    // significant byte is constant among present words.
    let (base, digits) = radix_digits(varying, min, max);
    let mut shifts = (0..64).step_by(8).filter(move |&shift| flat_order_step::needs_pass(digits, shift, has_null && digits == 0));
    let Some(mut shift) = shifts.next() else { return Ok(Destination::Rows) };
    let bucket = |word: Option<u64>, shift| {
        let rank = word.map(|value| value.saturating_sub(base));
        flat_order_step::radix_bucket(rank, shift, key.descending, key.nulls_first)
    };
    let mut offsets = [0usize; 257];
    let increment = |counts: &mut [usize; 257], slot: usize| -> Result<()> {
        let count = counts.get_mut(slot).ok_or_else(missing)?;
        *count = sort_step::retained_bytes(*count, 1).ok_or_else(sort_size_error)?;
        Ok(())
    };
    visit_words(words, order, &check, |word| increment(&mut offsets, bucket(word.into(), shift)))?;
    let mut flipped = false;
    // Each scatter sees every selected row exactly once. Count the following
    // digit while its word is hot, avoiding another walk over the keys.
    loop {
        let next = shifts.next();
        let mut counts = [0usize; 257];
        let mut start = 0;
        for offset in &mut offsets {
            let count = *offset;
            *offset = start;
            start = sort_step::retained_bytes(start, count).ok_or_else(sort_size_error)?;
        }
        for chunk in order.chunks(1024) {
            check()?;
            for &row in chunk {
                let word = *words.get(row).ok_or_else(missing)?;
                if let Some(next) = next { increment(&mut counts, bucket(word.into(), next))?; }
                let dest = offsets.get_mut(bucket(word.into(), shift)).ok_or_else(missing)?;
                *scratch.get_mut(*dest).ok_or_else(missing)? = row;
                *dest = sort_step::retained_bytes(*dest, 1).ok_or_else(sort_size_error)?;
            }
        }
        std::mem::swap(&mut order, &mut scratch);
        flipped = !flipped;
        let Some(next) = next else { break };
        if has_null {
            // NULLs now occupy their final prefix or suffix. Mirror it once
            // so that both buffers agree, then scatter only present rows.
            let slot = counts.get_mut(bucket(None, next)).ok_or_else(missing)?;
            let n = std::mem::take(slot);
            let cut = if key.nulls_first { n } else { order.len().checked_sub(n).ok_or_else(missing)? };
            let (left, right) = order.split_at_mut_checked(cut).ok_or_else(missing)?;
            let (left_out, right_out) = scratch.split_at_mut_checked(cut).ok_or_else(missing)?;
            if key.nulls_first {
                left_out.copy_from_slice(left);
                (order, scratch) = (right, right_out);
            } else {
                right_out.copy_from_slice(right);
                (order, scratch) = (left, left_out);
            }
            has_null = false;
        }
        shift = next;
        offsets = counts;
    }
    Ok(if flipped { Destination::Scratch } else { Destination::Rows })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::logical::{ScalarType, TimeUnit};

    #[test]
    fn radix_digits_choose_a_short_dense_span_or_sparse_original_words() {
        let middle = 1u64 << 63;
        assert_eq!(radix_digits(u64::MAX, middle - 1, middle), (middle - 1, 1));
        assert_eq!(radix_digits(0xffff_ff00, 0x7fff_ff00, 0x8000_0000), (0x7fff_ff00, 0x100));
        assert_eq!(radix_digits(middle | 1, 0, middle | 1), (0, middle | 1));
        assert_eq!(radix_digits(u64::MAX, 0, u64::MAX), (0, u64::MAX));
        assert_eq!(radix_digits(0, 3, 3), (0, 0));
    }

    #[test]
    fn translated_and_sparse_radix_passes_preserve_nulls_and_prior_ties() {
        for row_set in 0..7 {
            let words: Vec<_> = (0..4096u64).map(|i| {
                if i % 17 == 0 { return None; }
                let mix = i.wrapping_mul(0x9e37_79b9_7f4a_7c15);
                Some(match row_set {
                    0 => (1 << 63) - 48 + mix % 101,
                    1 => (1 << 32) - 512 + (mix % 5) * 256,
                    2 => mix & 0x8000_0000_0000_001f,
                    3 => mix,
                    4 => 7,
                    5 if i % 23 == 0 => mix,
                    _ => return None,
                })
            }).collect();
            for descending in [false, true] {
                for nulls_first in [false, true] {
                    let key = SortKey { kind: SortKind::Key(KeyKind::I64), descending, nulls_first };
                    let mut order: Vec<_> = (0..words.len()).rev().collect();
                    let mut expected = order.clone();
                    expected.sort_by(|&a, &b| key.words(words[a], words[b]));
                    let mut scratch = vec![0; order.len()];
                    if let Destination::Scratch = radix_key(&words, key, &mut order, &mut scratch, || Ok(())).unwrap() {
                        order = scratch;
                    }
                    assert_eq!(order, expected, "case {row_set}, descending {descending}, nulls first {nulls_first}");
                }
            }
        }
    }

    #[test]
    fn mixed_radix_refines_only_leading_ties_and_preserves_prior_passes() {
        let n = 8192;
        let payloads: Vec<_> = (0..n).map(|i| {
            let code = (i * 73 + i / 7) % 521;
            vec![0, 255, (code / 4) as u8, (code % 4) as u8]
        }).collect();
        for groups in [1, 7, 485, 512, 530, 8192] {
            for descending in [false, true] {
                let text = SortKey { kind: SortKind::Key(KeyKind::Binary), descending, nulls_first: !descending };
                let number = SortKey { kind: SortKind::Key(KeyKind::I64), descending: !descending, nulls_first: descending };
                let leading = (0..n).map(|i| (i % 43 != 0).then_some((i * 197 % groups) as u64)).collect();
                let bytes = payloads.iter().enumerate().map(|(i, v)| {
                    (i % 31 != 0).then_some(if i % 23 == 0 { &v[..2] } else { v.as_slice() })
                }).collect();
                let trailing = (0..n).map(|i| (i % 37 != 0).then_some((i % 13) as u64)).collect();
                let mut keys = [
                    FlatKey { key: number, cells: FlatCells::Words(leading) },
                    FlatKey { key: text, cells: FlatCells::Bytes(bytes) },
                    FlatKey { key: number, cells: FlatCells::Words(trailing) },
                ];
                for _ in 0..keys.len() {
                    let mut expected: Vec<_> = (0..n).collect();
                    expected.sort_by(|&a, &b| compare_tuple(&keys, a, b).unwrap());
                    let actual = radix_order(&keys, n, || Ok(())).unwrap().unwrap();
                    assert_eq!(actual, expected);
                    keys.rotate_left(1);
                }
            }
        }
    }

    #[test]
    fn dense_words_use_one_word_per_row_until_a_key_can_be_missing() {
        let dense = FlatLayout::DenseWords.including(SortColumn::I32(&[2, 1], None));
        let header = dense.key_bytes(0, 2, 0);
        assert!(dense == FlatLayout::DenseWords);
        assert_eq!(dense.key_bytes(4096, 2, 0), header + 4096 * 2 * size_of::<u64>());
        let validity = NullBuffer::from(vec![true, false]);
        let layout = dense.including(SortColumn::I32(&[2, 1], Some(&validity)));
        assert!(layout == FlatLayout::General);
        assert_eq!(layout.key_bytes(4096, 2, 0), header + 4096 * 2 * size_of::<Option<u64>>());
        assert!(layout.including(SortColumn::I32(&[9], None)) == FlatLayout::General);
        assert!(dense.including(SortColumn::Key(KeyColumn::Nulls)) == FlatLayout::General);
        let strings = arrow_array::StringArray::from(vec!["alpha"]);
        assert!(dense.including(SortColumn::Key(KeyColumn::Utf8(&strings))) == FlatLayout::General);
    }

    #[test]
    fn monotone_runs_keep_equal_rows_in_input_order() {
        let run = |values: &[i32]| ordered_run(values, |a, b| a.cmp(&b), || Ok::<_, ()>(())).unwrap();
        assert_eq!(run(&[]), Some(vec![]));
        assert_eq!(run(&[2]), Some(vec![0]));
        assert_eq!(run(&[2, 2, 2]), Some(vec![0, 1, 2]));
        assert_eq!(run(&[1, 1, 2, 3]), Some(vec![0, 1, 2, 3]));
        assert_eq!(run(&[3, 2, 1]), Some(vec![2, 1, 0]));
        assert_eq!(run(&[3, 2, 2, 1]), None);
        assert_eq!(run(&[3, 3, 2, 1]), None);
        assert_eq!(run(&[1, 3, 2]), None);
    }

    #[test]
    fn monotone_runs_check_cancellation_across_the_whole_column() {
        let mut checks = 0;
        let result = ordered_run(&[7; 4096], |a, b| a.cmp(&b), || {
            checks += 1;
            if checks == 3 { Err(()) } else { Ok(()) }
        });
        assert_eq!(result, Err(()));
        assert_eq!(checks, 3);
    }

    #[test]
    fn sort_admission_preserves_scalar_width_and_instant_resolution() {
        let kind = |scalar| SortKind::of(&LogicalType::Maybe(Box::new(LogicalType::Scalar(scalar))));
        assert_eq!(kind(ScalarType::F32), Some(SortKind::F32));
        assert_eq!(kind(ScalarType::F64), Some(SortKind::F64));
        assert_eq!(kind(ScalarType::I32), Some(SortKind::I32));
        assert_eq!(kind(ScalarType::I64), Some(SortKind::Key(KeyKind::I64)));
        assert_eq!(kind(ScalarType::FixedSizeBinary(16)), Some(SortKind::FixedSizeBinary));
        assert_eq!(kind(ScalarType::Timestamp { unit: TimeUnit::Second, timezone: None }), None);
        let unit = TimeUnit::Nanosecond;
        assert_eq!(kind(ScalarType::Timestamp { unit, timezone: Some("UTC".into()) }), Some(SortKind::Key(KeyKind::Instant(unit))));
        assert_eq!(kind(ScalarType::U64), None);
        assert_eq!(SortKind::of(&LogicalType::Null), None);
    }

    #[test]
    fn a_tied_word_keeps_the_suffix_in_both_directions() {
        let array = arrow_array::StringArray::from(vec!["abcdefghz", "abcdefgha"]);
        let column = SortColumn::Key(KeyColumn::Utf8(&array));
        assert_eq!(column.word(0), Some(u64::from_be_bytes(*b"abcdefgh")));
        assert_eq!(column.word(0), column.word(1));
        for descending in [false, true] {
            let key = SortKey { kind: SortKind::Key(KeyKind::Utf8), descending, nulls_first: false };
            assert_eq!(key.cells(column, 0, column, 1), if descending { Ordering::Less } else { Ordering::Greater });
        }
    }

    #[test]
    fn a_word_never_contradicts_the_order_of_its_bytes() {
        let texts: [&[u8]; 9] = [b"", b"\0", b"a", b"a\0", b"abcdefgh", b"abcdefghi", b"abcdefgi", b"\x7f", b"\xff\x80"];
        for left in texts {
            for right in texts {
                let by_word = first_word(left).cmp(&first_word(right));
                assert!(by_word == Ordering::Equal || by_word == left.cmp(right), "{left:?} {right:?}");
            }
        }
    }

    #[test]
    fn a_direction_turns_values_and_leaves_nulls_in_place() {
        for descending in [false, true] {
            for nulls_first in [false, true] {
                let key = SortKey { kind: SortKind::I32, descending, nulls_first };
                assert_eq!(key.words(Some(1), Some(2)) == Ordering::Less, !descending);
                assert_eq!(key.words(None, Some(2)) == Ordering::Less, nulls_first);
                assert_eq!(key.words(Some(2), None) == Ordering::Less, !nulls_first);
                assert_eq!(key.words(None, None), Ordering::Equal);
            }
        }
    }
}
