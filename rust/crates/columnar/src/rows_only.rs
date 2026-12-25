//! Copies of columns that hold their rows and nothing else.
//!
//! A slice shares the buffers of the column that it was cut from, and Arrow's kernels compute under a null as well. Every
//! writer of Arrow bytes passes its page through here, so no byte that it writes tells of a value that the rows do not show.

use std::{borrow::Cow, sync::Arc};

use arrow_array::{Array, ArrayRef, OffsetSizeTrait, RecordBatch, RecordBatchOptions, cast::AsArray, make_array};
use arrow_buffer::{ArrowNativeType, BooleanBuffer, NullBuffer};
use arrow_data::{ArrayData, ByteView, MAX_INLINE_VIEW_LEN};
use arrow_schema::{DataType, Field, UnionMode};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::error::Result;

use crate::{
    interleave::copy_rows,
    memory::sole_charge,
    size_error,
    page::Bits,
    under_null::{cells_are_clear, ends_clean, leg_rows, marks_are_clear, offsets_are_clear, shown_runs, zero_outside},
    values::layout_error,
};

/// The page with nothing in its buffers but its rows, and what its copies were charged. A writer keeps the charges as long as
/// the page. Without a budget nothing is charged: the caller has reserved a copy of the page already, or its page is small.
pub fn rows_only_paid<'a>(
    page: &'a RecordBatch, memory: Option<&Arc<MemoryBudget>>,
) -> Result<(Cow<'a, RecordBatch>, Vec<Arc<MemoryReservation>>)> {
    let Some(memory) = memory else { return Ok((rows_only(page)?, Vec::new())); };
    Ok(match rows_only_within(page, memory)? {
        Some((copy, charges)) => (Cow::Owned(copy), charges),
        None => (Cow::Borrowed(page), Vec::new()),
    })
}

/// The page with nothing in its buffers but its rows. A column that is clear already is lent, not copied.
/// The copies are not charged: a caller that knows a budget takes [`rows_only_paid`].
pub fn rows_only(page: &RecordBatch) -> Result<Cow<'_, RecordBatch>> {
    let mut columns = Vec::new();
    for (index, column) in page.columns().iter().enumerate() {
        if holds_only_rows(&column.to_data())? { continue; }
        if columns.is_empty() { columns = page.columns().to_vec(); }
        if let Some(place) = columns.get_mut(index) { *place = clear_copy(column.as_ref())?; }
    }
    if columns.is_empty() { Ok(Cow::Borrowed(page)) } else { with_columns(page, columns).map(Cow::Owned) }
}

/// [`rows_only`] with the copies paid from `memory`. `None` where the page is clear already.
pub fn rows_only_within(page: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<Option<(RecordBatch, Vec<Arc<MemoryReservation>>)>> {
    let mut columns = Vec::new();
    let mut charges = Vec::new();
    for (index, (field, column)) in page.schema_ref().fields().iter().zip(page.columns()).enumerate() {
        let Some((copy, charge)) = column_rows_only_within(field, column, memory)? else { continue; };
        if columns.is_empty() { columns = page.columns().to_vec(); }
        if let Some(place) = columns.get_mut(index) { *place = copy; }
        charges.push(charge);
    }
    if columns.is_empty() { Ok(None) } else { Ok(Some((with_columns(page, columns)?, charges))) }
}

/// The copy of one column that holds nothing but its rows. `None` where the column is clear already.
pub(crate) fn column_rows_only_within(
    field: &Field, column: &ArrayRef, memory: &Arc<MemoryBudget>,
) -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
    if holds_only_rows(&column.to_data())? { return Ok(None); }
    let mut charge = memory.reserve(copy_bound(field, column)?)?;
    let copy = clear_copy(column.as_ref())?;
    sole_charge(&mut charge)?.settle_to(copy.get_array_memory_size())?;
    Ok(Some((copy, charge)))
}

/// The column with nothing in its buffers but its rows, for one that a kernel of Arrow just made.
/// The caller pays for a second column of that size.
pub fn column_rows_only(column: ArrayRef) -> Result<ArrayRef> {
    if holds_only_rows(&column.to_data())? { Ok(column) } else { clear_copy(column.as_ref()) }
}

/// A copy that is still not clear is refused: its writer would publish what its rows do not show.
fn clear_copy(column: &dyn Array) -> Result<ArrayRef> {
    let copy = copy_rows(column)?;
    if holds_only_rows(&copy.to_data())? { Ok(copy) } else { Err(layout_error()) }
}

/// Whether no buffer of the column tells of a value that its rows do not show: nothing lies under a null, behind the last
/// row of a bitmap, in a leg or a dictionary that no row names, and nothing is said of the children of a null.
/// The rows in front of a slice are not looked at. Each writer cuts them off.
pub fn holds_only_rows(column: &ArrayData) -> Result<bool> { holds_only(column, None) }

/// [`holds_only_rows`] for each column of a page straight from the decoder of an Arrow file. Nothing may lie outside the rows
/// either, since every writer cuts it off, and the decoder hands out no slice: each buffer of a column is exactly the part of
/// the file that its descriptor states, or what that part unpacks to, and each child has the rows that its node states.
///
/// A page that was sliced, joined or read by row since then would be refused although its file is clean, so a caller asks
/// before anything else sees the page. Parquet stores no value of a null, and its pages and those of Flight are not asked here.
pub fn page_holds_only_rows(page: &RecordBatch) -> Result<bool> {
    for column in page.columns() {
        let column = column.to_data();
        if !holds_only_rows(&column)? || !nothing_outside(&column)? { return Ok(false); }
    }
    Ok(true)
}

/// Whether nothing lies in front of the first text or item of a column or behind the last one, at every depth.
fn nothing_outside(column: &ArrayData) -> Result<bool> {
    let cut = match column.data_type() {
        DataType::Utf8 | DataType::Binary => texts_are_cut::<i32>(column)?,
        DataType::LargeUtf8 | DataType::LargeBinary => texts_are_cut::<i64>(column)?,
        DataType::List(_) | DataType::Map(..) => items_are_cut::<i32>(column)?,
        DataType::LargeList(_) => items_are_cut::<i64>(column)?,
        _ => true,
    };
    if !cut { return Ok(false); }
    for child in column.child_data() {
        if !nothing_outside(child)? { return Ok(false); }
    }
    Ok(true)
}

/// The places of the first item and of the end of the last one. An empty column has none, and may lack its offsets.
fn item_bounds<O: OffsetSizeTrait>(column: &ArrayData) -> Result<(usize, usize)> {
    if column.is_empty() { return Ok((0, 0)); }
    let offsets = row_offsets::<O>(column)?;
    let (Some(first), Some(last)) = (offsets.first(), offsets.last()) else { return Err(layout_error()); };
    Ok((first.as_usize(), last.as_usize()))
}

fn texts_are_cut<O: OffsetSizeTrait>(column: &ArrayData) -> Result<bool> {
    let (first, last) = item_bounds::<O>(column)?;
    Ok(zero_outside(column.buffers().get(1).ok_or_else(layout_error)?, first, last))
}

fn items_are_cut<O: OffsetSizeTrait>(column: &ArrayData) -> Result<bool> {
    Ok(item_bounds::<O>(column)? == (0, first_child(column)?.len()))
}

fn with_columns(page: &RecordBatch, columns: Vec<ArrayRef>) -> Result<RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(Some(page.num_rows()));
    RecordBatch::try_new_with_options(page.schema(), columns, &options).map_err(crate::arrow_error)
}

fn copy_bound(field: &Field, column: &ArrayRef) -> Result<usize> {
    let base = field.size().checked_mul(8).and_then(|bytes| bytes.checked_add(column.len().checked_mul(64)?))
        .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
    if matches!(field.data_type(), DataType::Struct(_) | DataType::List(_) | DataType::FixedSizeList(..)) {
        let cells = (0..column.len()).try_fold(base, |bytes, row| {
            let cell = crate::estimate_event_copy_cell_bytes(field, column.as_ref(), row)?;
            cell.checked_mul(4).and_then(|cell| bytes.checked_add(cell)).ok_or_else(size_error)
        });
        // The estimate knows the layouts of stored events. Another layout pays for the whole column.
        if cells.is_ok() { return cells; }
    }
    // A slice of a flat column pays for its rows, not for the column that it was cut from.
    let held = if crate::layout::scalar_layout(field.data_type()) {
        column.to_data().get_slice_memory_size().map_err(crate::arrow_error)?
    } else {
        column.get_array_memory_size()
    };
    held.checked_mul(4).and_then(|bytes| base.checked_add(bytes)).ok_or_else(size_error)
}

fn bits(flags: &BooleanBuffer) -> Result<Bits<'_>> {
    Bits::check(flags.values(), flags.offset(), flags.len()).map_err(|_| layout_error())
}

/// A bitmap that begins inside a byte is moved by its writer, which leaves nothing behind the rows.
fn nothing_behind(flags: &BooleanBuffer) -> bool {
    flags.offset() % 8 != 0 || ends_clean(flags.values(), flags.offset() + flags.len())
}

/// `parents` marks the rows that every parent shows. A row that a parent hides is null in the child as well.
fn holds_only(column: &ArrayData, parents: Option<&NullBuffer>) -> Result<bool> {
    let rows = column.len();
    let parents = parents.filter(|parents| parents.null_count() != 0);
    if parents.is_some_and(|parents| parents.len() != rows) { return Err(layout_error()); }
    match column.data_type() {
        DataType::Null => return Ok(true),
        DataType::Union(fields, mode) => return legs_hold_only(column, fields.iter().map(|(leg, _)| leg), *mode, parents),
        DataType::RunEndEncoded(ends, _) => return match ends.data_type() {
            DataType::Int16 => runs_hold_only::<i16>(column, parents),
            DataType::Int32 => runs_hold_only::<i32>(column, parents),
            DataType::Int64 => runs_hold_only::<i64>(column, parents),
            _ => Err(layout_error()),
        },
        _ => {}
    }
    let own = column.nulls();
    if let Some(own) = own && !nothing_behind(own.inner()) { return Ok(false); }
    if let Some(parents) = parents {
        let Some(own) = own else { return Ok(false); };
        if !marks_are_clear(bits(own.inner())?, rows, bits(parents.inner())?) { return Ok(false); }
    }
    let nulls = own.filter(|nulls| nulls.null_count() != 0);
    match column.data_type() {
        DataType::Boolean => {
            let values = BooleanBuffer::new(first_buffer(column)?.clone(), column.offset(), rows);
            if !nothing_behind(&values) { return Ok(false); }
            nulls.map_or(Ok(true), |nulls| Ok(marks_are_clear(bits(&values)?, rows, bits(nulls.inner())?)))
        }
        DataType::Utf8 | DataType::Binary => texts_hold_only::<i32>(column, nulls),
        DataType::LargeUtf8 | DataType::LargeBinary => texts_hold_only::<i64>(column, nulls),
        DataType::List(_) | DataType::Map(..) => lists_hold_only::<i32>(column, nulls),
        DataType::LargeList(_) => lists_hold_only::<i64>(column, nulls),
        DataType::ListView(_) => list_views_hold_only::<i32>(column, nulls),
        DataType::LargeListView(_) => list_views_hold_only::<i64>(column, nulls),
        DataType::FixedSizeList(_, width) => {
            let width = usize::try_from(*width).map_err(|_| layout_error())?;
            let start = column.offset().checked_mul(width).ok_or_else(size_error)?;
            let items = first_child(column)?.slice(start, rows.checked_mul(width).ok_or_else(size_error)?);
            holds_only(&items, nulls.map(|nulls| nulls.expand(width)).as_ref())
        }
        DataType::Struct(_) => {
            for child in column.child_data() {
                if !holds_only(child, nulls)? { return Ok(false); }
            }
            Ok(true)
        }
        DataType::Utf8View | DataType::BinaryView => views_hold_only(column, nulls),
        DataType::Dictionary(..) => Ok(cells_hold_only(column, nulls)? && dictionary_holds_only(column)?),
        _ => cells_hold_only(column, nulls),
    }
}

fn first_buffer(column: &ArrayData) -> Result<&arrow_buffer::Buffer> { column.buffers().first().ok_or_else(layout_error) }

fn first_child(column: &ArrayData) -> Result<&ArrayData> { column.child_data().first().ok_or_else(layout_error) }

fn cells_hold_only(column: &ArrayData, nulls: Option<&NullBuffer>) -> Result<bool> {
    let Some(nulls) = nulls else { return Ok(true); };
    let width = match column.data_type() {
        DataType::FixedSizeBinary(width) => usize::try_from(*width).ok(),
        DataType::Utf8View | DataType::BinaryView => Some(size_of::<u128>()),
        DataType::Dictionary(key, _) => key.primitive_width(),
        data_type => data_type.primitive_width(),
    }.ok_or_else(layout_error)?;
    let start = column.offset().checked_mul(width).ok_or_else(size_error)?;
    let end = column.len().checked_mul(width).and_then(|length| start.checked_add(length)).ok_or_else(size_error)?;
    let cells = first_buffer(column)?.get(start..end).ok_or_else(layout_error)?;
    Ok(cells_are_clear(cells, width, column.len(), bits(nulls.inner())?))
}

fn row_offsets<O: OffsetSizeTrait>(column: &ArrayData) -> Result<&[O]> {
    column.buffer::<O>(0).get(..=column.len()).ok_or_else(layout_error)
}

fn texts_hold_only<O: OffsetSizeTrait>(column: &ArrayData, nulls: Option<&NullBuffer>) -> Result<bool> {
    let Some(nulls) = nulls else { return Ok(true); };
    Ok(offsets_are_clear(row_offsets::<O>(column)?, bits(nulls.inner())?, |offset| offset.as_usize()))
}

fn lists_hold_only<O: OffsetSizeTrait>(column: &ArrayData, nulls: Option<&NullBuffer>) -> Result<bool> {
    // The writers give an empty column no items, whatever its child has.
    if column.is_empty() { return Ok(true); }
    if !texts_hold_only::<O>(column, nulls)? { return Ok(false); }
    let offsets = row_offsets::<O>(column)?;
    let (Some(first), Some(last)) = (offsets.first(), offsets.last()) else { return Err(layout_error()); };
    let length = last.as_usize().checked_sub(first.as_usize()).ok_or_else(layout_error)?;
    holds_only(&first_child(column)?.slice(first.as_usize(), length), None)
}

/// The lists of a view lie in the child in the order of the rows, without a gap, and a null has none.
fn list_views_hold_only<O: OffsetSizeTrait>(column: &ArrayData, nulls: Option<&NullBuffer>) -> Result<bool> {
    let rows = column.len();
    let (offsets, sizes) = (column.buffer::<O>(0).get(..rows), column.buffer::<O>(1).get(..rows));
    let (Some(offsets), Some(sizes)) = (offsets, sizes) else { return Err(layout_error()); };
    let mut end = 0usize;
    for (row, (offset, size)) in offsets.iter().zip(sizes).enumerate() {
        let hidden = nulls.is_some_and(|nulls| nulls.is_null(row));
        if offset.as_usize() != end || (hidden && size.as_usize() != 0) { return Ok(false); }
        end = end.checked_add(size.as_usize()).ok_or_else(size_error)?;
    }
    let items = first_child(column)?;
    Ok(end == items.len() && holds_only(items, None)?)
}

/// The texts of a view lie in its buffers in the order of the rows, without a gap.
fn views_hold_only(column: &ArrayData, nulls: Option<&NullBuffer>) -> Result<bool> {
    if !cells_hold_only(column, nulls)? { return Ok(false); }
    let (_, texts) = column.buffers().split_first().ok_or_else(layout_error)?;
    let views = column.buffer::<u128>(0).get(..column.len()).ok_or_else(layout_error)?;
    let (mut buffer, mut end) = (0usize, 0usize);
    for view in views {
        let view = ByteView::from(*view);
        if view.length <= MAX_INLINE_VIEW_LEN { continue; }
        if end != 0 && texts.get(buffer).is_some_and(|text| text.len() == end) { (buffer, end) = (buffer + 1, 0); }
        if view.buffer_index as usize != buffer || view.offset as usize != end { return Ok(false); }
        end = end.checked_add(view.length as usize).ok_or_else(size_error)?;
    }
    Ok(match texts.get(buffer) {
        Some(text) => text.len() == end && buffer + 1 == texts.len(),
        None => end == 0 && texts.is_empty(),
    })
}

/// Every entry of the dictionary is named by a row.
fn dictionary_holds_only(column: &ArrayData) -> Result<bool> {
    let entries = first_child(column)?;
    if !entries.is_empty() {
        let array = make_array(column.clone());
        let keys = array.as_any_dictionary_opt().ok_or_else(layout_error)?.normalized_keys();
        let mut named = vec![false; entries.len()];
        for (row, key) in keys.into_iter().enumerate() {
            if array.is_valid(row) { *named.get_mut(key).ok_or_else(layout_error)? = true; }
        }
        if named.contains(&false) { return Ok(false); }
    }
    holds_only(entries, None)
}

fn legs_hold_only(column: &ArrayData, legs: impl Iterator<Item = i8>, mode: UnionMode, parents: Option<&NullBuffer>) -> Result<bool> {
    let rows = column.len();
    let tags = column.buffer::<i8>(0).get(..rows).ok_or_else(layout_error)?;
    let hidden = parents.map(|parents| bits(parents.inner())).transpose()?;
    // A row that a parent hides names the first leg, as the copy of nested cells writes it.
    for (position, (leg, child)) in legs.zip(column.child_data()).enumerate() {
        let flags = if mode == UnionMode::Dense {
            let places = column.buffer::<i32>(1).get(..rows).ok_or_else(layout_error)?;
            let Some(flags) = leg_rows(tags, places, leg, hidden, position == 0) else { return Ok(false); };
            if flags.len() != child.len() { return Ok(false); }
            flags
        } else {
            let mut flags = Vec::with_capacity(rows);
            for (row, tag) in tags.iter().enumerate() {
                let seen = parents.is_none_or(|parents| parents.is_valid(row));
                if !seen && (*tag == leg) != (position == 0) { return Ok(false); }
                flags.push(seen && *tag == leg);
            }
            flags
        };
        let child = if mode == UnionMode::Dense { child.clone() } else { child.slice(column.offset(), rows) };
        if !holds_only(&child, Some(&NullBuffer::from(flags)))? { return Ok(false); }
    }
    Ok(true)
}

fn runs_hold_only<E: ArrowNativeType>(column: &ArrayData, parents: Option<&NullBuffer>) -> Result<bool> {
    let [ends, values] = column.child_data() else { return Err(layout_error()); };
    let Some(parents) = parents else { return holds_only(values, None); };
    let ends = ends.buffer::<E>(0).get(..ends.len()).ok_or_else(layout_error)?;
    if ends.len() != values.len() { return Err(layout_error()); }
    let runs = shown_runs(ends, column.offset(), column.len(), bits(parents.inner())?, |end| end.as_usize()).ok_or_else(layout_error)?;
    holds_only(values, Some(&NullBuffer::from(runs)))
}

#[cfg(test)]
mod tests;
