//! Copies of columns that hold their rows and nothing else.
//!
//! A slice shares the buffers of the column that it was cut from, and Arrow's kernels compute under a null as well. Every
//! writer of Arrow bytes passes its page through here, so no byte that it writes tells of a value that the rows do not show.

use std::{borrow::Cow, sync::Arc};

use arrow_array::{Array, ArrayRef, OffsetSizeTrait, RecordBatch, RecordBatchOptions, cast::AsArray, make_array};
use arrow_buffer::{ArrowNativeType, BooleanBuffer, Buffer, NullBuffer};
use arrow_data::{ArrayData, ByteView, MAX_INLINE_VIEW_LEN};
use arrow_schema::{DataType, Field, UnionMode};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::error::Result;

use crate::{
    funded::{FundedBatch, FundedColumn},
    interleave::copy_rows,
    memory::sole_charge,
    size_error,
    page::Bits,
    under_null::{cells_are_clear, ends_clean, leg_rows, marks_are_clear, offsets_are_clear, shown_runs, zero_outside},
    values::layout_error,
};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rows_only_step;
pub(crate) use rows_only_step::{add_estimate, base_charge, cell_charge, cell_span};
use rows_only_step::{self as step, ViewStep};

/// The page with nothing in its buffers but its rows, and what its copies were charged. A writer keeps the charges as long as
/// the page. A column that is clear already is lent, not copied.
pub fn rows_only_paid<'a>(
    page: &'a RecordBatch, memory: &Arc<MemoryBudget>,
) -> Result<(Cow<'a, RecordBatch>, Vec<Arc<MemoryReservation>>)> {
    Ok(match rows_only_within(page, memory)? {
        Some((copy, charges)) => (Cow::Owned(copy), charges),
        None => (Cow::Borrowed(page), Vec::new()),
    })
}

/// [`rows_only_paid`], with `None` where the page is clear already.
pub fn rows_only_within(page: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<Option<(RecordBatch, Vec<Arc<MemoryReservation>>)>> {
    let mut columns = Vec::new();
    let mut charges = Vec::new();
    for (index, (field, column)) in page.schema_ref().fields().iter().zip(page.columns()).enumerate() {
        let Some((copy, charge)) = column_rows_only_within(field, column, memory)? else { continue; };
        install_copy(page, &mut columns, index, copy)?;
        charges.push(charge);
    }
    if columns.is_empty() { Ok(None) } else { Ok(Some((with_columns(page, columns)?, charges))) }
}

fn install_copy(page: &RecordBatch, columns: &mut Vec<ArrayRef>, index: usize, copy: ArrayRef) -> Result<()> {
    if columns.is_empty() { *columns = page.columns().to_vec(); }
    *columns.get_mut(index).ok_or_else(layout_error)? = copy;
    Ok(())
}

impl FundedBatch {
    /// This batch with nothing in its buffers but its rows. Columns that are clear already keep their owners.
    pub fn rows_only(self, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let mut columns = Vec::with_capacity(self.columns().len());
        let mut copied = false;
        for (field, column) in self.schema().fields().iter().zip(self.columns()) {
            columns.push(match column_rows_only_within(field, column.array(), memory)? {
                Some((copy, charge)) => { copied = true; FundedColumn::admit_transport(copy, charge, None)? }
                None => column.clone(),
            });
        }
        if !copied { return Ok(self); }
        self.with_clear_columns(columns)
    }

    fn with_clear_columns(&self, columns: Vec<FundedColumn>) -> Result<Self> {
        let batch = Self::from_columns(Arc::clone(self.schema()), columns, self.num_rows())?;
        Ok(match self.schema_reservation().cloned() {
            Some(reservation) => batch.with_schema_reservation(reservation),
            None => batch,
        })
    }
}

/// The copy of one column that holds nothing but its rows. `None` where the column is clear already.
pub(crate) fn column_rows_only_within(
    field: &Field, column: &ArrayRef, memory: &Arc<MemoryBudget>,
) -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
    if array_holds_only_rows(column.as_ref())? { return Ok(None); }
    let mut charge = memory.reserve(copy_bound(field, column)?)?;
    let copy = clear_copy(column.as_ref())?;
    sole_charge(&mut charge)?.settle_to(copy.get_array_memory_size())?;
    Ok(Some((copy, charge)))
}

/// The column with nothing in its buffers but its rows, for one that a kernel of Arrow just made.
/// The caller pays for a second column of that size.
pub fn column_rows_only(column: ArrayRef) -> Result<ArrayRef> {
    if array_holds_only_rows(column.as_ref())? { Ok(column) } else { clear_copy(column.as_ref()) }
}

/// A copy that is still not clear is refused: its writer would publish what its rows do not show.
fn clear_copy(column: &dyn Array) -> Result<ArrayRef> {
    let copy = copy_rows(column)?;
    if array_holds_only_rows(copy.as_ref())? { Ok(copy) } else { Err(layout_error()) }
}

/// Fast-path [`holds_only_rows`] directly on `&dyn Array`, avoiding `to_data()` cloning for clean non-null, zero-offset arrays.
pub fn array_holds_only_rows(column: &dyn Array) -> Result<bool> {
    if step::can_skip_buffers(column.offset(), column.null_count(), column.nulls().is_some()) {
        return unmasked_rows(column);
    }
    holds_only_rows(&column.to_data())
}

fn unmasked_rows(column: &dyn Array) -> Result<bool> {
    match column.data_type() {
        DataType::Null
        | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        | DataType::Float16 | DataType::Float32 | DataType::Float64
        | DataType::Date32 | DataType::Date64
        | DataType::Time32(_) | DataType::Time64(_)
        | DataType::Timestamp(_, _) | DataType::Duration(_) | DataType::Interval(_)
        | DataType::Decimal32(_, _) | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _) | DataType::Decimal256(_, _)
        | DataType::FixedSizeBinary(_)
        | DataType::Utf8 | DataType::Binary | DataType::LargeUtf8 | DataType::LargeBinary => Ok(true),
        DataType::Struct(_) => unmasked_struct(column),
        DataType::List(_) => list_holds_only_rows(column),
        _ => holds_only_rows(&column.to_data()),
    }
}

fn unmasked_struct(column: &dyn Array) -> Result<bool> {
    match column.as_struct_opt() {
        Some(array) => arrays_hold_only_rows(array.columns()),
        None => holds_only_rows(&column.to_data()),
    }
}

fn arrays_hold_only_rows(columns: &[ArrayRef]) -> Result<bool> {
    for child in columns {
        if !array_holds_only_rows(child.as_ref())? { return Ok(false); }
    }
    Ok(true)
}

fn list_holds_only_rows(column: &dyn Array) -> Result<bool> {
    if let Some(list) = column.as_list_opt::<i32>() {
        let values = list.values();
        let offsets = list.value_offsets();
        if step::list_spans_child(offsets.first().copied(), offsets.last().copied(), values.len())
            && array_holds_only_rows(values.as_ref())? {
            return Ok(true);
        }
    }
    holds_only_rows(&column.to_data())
}

/// Whether no buffer of the column tells of a value that its rows do not show: nothing lies under a null, behind the last
/// row of a bitmap, in a leg or a dictionary that no row names, and nothing is said of the children of a null.
/// The rows in front of a slice are not looked at. Each writer cuts them off.
pub fn holds_only_rows(column: &ArrayData) -> Result<bool> { holds_only(column, None) }

/// [`holds_only_rows`] for each column of a page straight from the decoder of an Arrow file. No byte may lie in front of the
/// first text or behind the last one, and no item outside the lists, since every writer cuts it off, and the decoder hands out no slice: each buffer of a column is exactly the part of
/// the file that its descriptor states, or what that part unpacks to, and each child has the rows that its node states.
///
/// A page that was sliced, joined or read by row since then would be refused although its file is clean, so a caller asks
/// before anything else sees the page. A batch just built from its rows is no slice either. Parquet stores no value of a null,
/// and its pages and those of Flight are not asked here.
///
/// Not looked at: the end of a buffer of fixed-width cells behind the last row, and items or children that a fixed-size list, a
/// struct or a sparse union has beyond its rows. No writer of ours leaves any, so only a foreign file can have them.
pub fn page_holds_only_rows(page: &RecordBatch) -> Result<bool> {
    for column in page.columns() {
        let column = column.to_data();
        if !holds_only_rows(&column)? || !nothing_outside(&column)? { return Ok(false); }
    }
    Ok(true)
}

/// Whether nothing lies in front of the first text or item of a column or behind the last one, at every depth.
fn nothing_outside(column: &ArrayData) -> Result<bool> {
    if !outer_extent_clear(column)? { return Ok(false); }
    for child in column.child_data() {
        if !nothing_outside(child)? { return Ok(false); }
    }
    Ok(true)
}

fn outer_extent_clear(column: &ArrayData) -> Result<bool> {
    match column.data_type() {
        DataType::Utf8 | DataType::Binary => texts_are_cut::<i32>(column),
        DataType::LargeUtf8 | DataType::LargeBinary => texts_are_cut::<i64>(column),
        DataType::List(_) | DataType::Map(..) => items_are_cut::<i32>(column),
        DataType::LargeList(_) => items_are_cut::<i64>(column),
        _ => Ok(true),
    }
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
    let (first, last) = item_bounds::<O>(column)?;
    Ok(step::items_are_whole(first, last, first_child(column)?.len()))
}

fn with_columns(page: &RecordBatch, columns: Vec<ArrayRef>) -> Result<RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(Some(page.num_rows()));
    RecordBatch::try_new_with_options(page.schema(), columns, &options).map_err(crate::arrow_error)
}

fn copy_bound(field: &Field, column: &ArrayRef) -> Result<usize> {
    let base = step::base_charge(field.size(), column.len()).ok_or_else(size_error)?;
    if matches!(field.data_type(), DataType::Struct(_) | DataType::List(_) | DataType::FixedSizeList(..)) {
        let cells = (0..column.len()).try_fold(base, |bytes, row| {
            let cell = crate::estimate_event_copy_cell_bytes(field, column.as_ref(), row)?;
            step::cell_charge(bytes, cell).ok_or_else(size_error)
        });
        // The estimate knows the layouts of stored events. Another layout pays for the whole column.
        if cells.is_ok() { return cells; }
    }
    storage_bound(field, column, base)
}

fn storage_bound(field: &Field, column: &ArrayRef, base: usize) -> Result<usize> {
    // A slice of a flat column pays for its rows, not for the column that it was cut from.
    let held = if crate::scalar_layout(field.data_type()) {
        column.to_data().get_slice_memory_size().map_err(crate::arrow_error)?
    } else {
        column.get_array_memory_size()
    };
    step::cell_charge(base, held).ok_or_else(size_error)
}

fn bits(flags: &BooleanBuffer) -> Result<Bits<'_>> {
    Bits::check(flags.values(), flags.offset(), flags.len()).map_err(|_| layout_error())
}

/// A bitmap that begins inside a byte is moved by its writer, which leaves nothing behind the rows.
fn nothing_behind(flags: &BooleanBuffer) -> bool {
    step::begins_inside_byte(flags.offset()) || ends_clean(flags.values(), flags.offset() + flags.len())
}

/// `parents` marks the rows that every parent shows. A row that a parent hides is null in the child as well.
fn holds_only(column: &ArrayData, parents: Option<&NullBuffer>) -> Result<bool> {
    let parents = parent_mask(parents, column.len())?;
    match column.data_type() {
        DataType::Null => Ok(true),
        DataType::Union(fields, mode) => legs_hold_only(column, fields.iter().map(|(leg, _)| leg), *mode, parents),
        DataType::RunEndEncoded(ends, _) => encoded_holds_only(ends.data_type(), column, parents),
        _ => shown_hold_only(column, parents),
    }
}

fn parent_mask(parents: Option<&NullBuffer>, rows: usize) -> Result<Option<&NullBuffer>> {
    let parents = parents.filter(|parents| step::hides_rows(parents.null_count()));
    if !step::parent_extent_valid(parents.is_some(), parents.map_or(0, NullBuffer::len), rows) {
        return Err(layout_error());
    }
    Ok(parents)
}

fn encoded_holds_only(ends: &DataType, column: &ArrayData, parents: Option<&NullBuffer>) -> Result<bool> {
    match ends {
        DataType::Int16 => runs_hold_only::<i16>(column, parents),
        DataType::Int32 => runs_hold_only::<i32>(column, parents),
        DataType::Int64 => runs_hold_only::<i64>(column, parents),
        _ => Err(layout_error()),
    }
}

/// [`holds_only`] for a column with a bitmap of its own.
fn shown_hold_only(column: &ArrayData, parents: Option<&NullBuffer>) -> Result<bool> {
    let own = column.nulls();
    if !nulls_hold_only(own, column.len(), parents)? { return Ok(false); }
    values_hold_only(column, own.filter(|nulls| step::hides_rows(nulls.null_count())))
}

/// Whether the bitmap ends with the rows and hides each row that a parent hides.
fn nulls_hold_only(own: Option<&NullBuffer>, rows: usize, parents: Option<&NullBuffer>) -> Result<bool> {
    if own.is_some_and(|own| !nothing_behind(own.inner())) { return Ok(false); }
    let Some(parents) = parents else { return Ok(true); };
    let Some(own) = own else { return Ok(false); };
    Ok(marks_are_clear(bits(own.inner())?, rows, bits(parents.inner())?))
}

fn values_hold_only(column: &ArrayData, nulls: Option<&NullBuffer>) -> Result<bool> {
    match column.data_type() {
        DataType::Boolean => booleans_hold_only(column, nulls),
        DataType::Utf8 | DataType::Binary => texts_hold_only::<i32>(column, nulls),
        DataType::LargeUtf8 | DataType::LargeBinary => texts_hold_only::<i64>(column, nulls),
        _ => sequence_values_hold_only(column, nulls),
    }
}

fn sequence_values_hold_only(column: &ArrayData, nulls: Option<&NullBuffer>) -> Result<bool> {
    match column.data_type() {
        DataType::List(_) | DataType::Map(..) => lists_hold_only::<i32>(column, nulls),
        DataType::LargeList(_) => lists_hold_only::<i64>(column, nulls),
        DataType::ListView(_) => list_views_hold_only::<i32>(column, nulls),
        DataType::LargeListView(_) => list_views_hold_only::<i64>(column, nulls),
        _ => other_values_hold_only(column, nulls),
    }
}

fn other_values_hold_only(column: &ArrayData, nulls: Option<&NullBuffer>) -> Result<bool> {
    match column.data_type() {
        DataType::FixedSizeList(_, width) => fixed_lists_hold_only(*width, column, nulls),
        DataType::Struct(_) => children_hold_only(column, nulls),
        DataType::Utf8View | DataType::BinaryView => views_hold_only(column, nulls),
        DataType::Dictionary(..) => dictionary_cells_clear(column, nulls),
        _ => cells_hold_only(column, nulls),
    }
}

fn dictionary_cells_clear(column: &ArrayData, nulls: Option<&NullBuffer>) -> Result<bool> {
    Ok(cells_hold_only(column, nulls)? && dictionary_holds_only(column)?)
}


fn booleans_hold_only(column: &ArrayData, nulls: Option<&NullBuffer>) -> Result<bool> {
    let values = BooleanBuffer::new(first_buffer(column)?.clone(), column.offset(), column.len());
    if !nothing_behind(&values) { return Ok(false); }
    nulls.map_or(Ok(true), |nulls| Ok(marks_are_clear(bits(&values)?, column.len(), bits(nulls.inner())?)))
}

fn fixed_lists_hold_only(width: i32, column: &ArrayData, nulls: Option<&NullBuffer>) -> Result<bool> {
    let width = usize::try_from(width).map_err(|_| layout_error())?;
    let start = step::scaled(column.offset(), width).ok_or_else(size_error)?;
    let items = first_child(column)?.slice(start, step::scaled(column.len(), width).ok_or_else(size_error)?);
    holds_only(&items, nulls.map(|nulls| nulls.expand(width)).as_ref())
}

fn children_hold_only(column: &ArrayData, nulls: Option<&NullBuffer>) -> Result<bool> {
    for child in column.child_data() {
        if !holds_only(child, nulls)? { return Ok(false); }
    }
    Ok(true)
}

fn first_buffer(column: &ArrayData) -> Result<&Buffer> { column.buffers().first().ok_or_else(layout_error) }

fn first_child(column: &ArrayData) -> Result<&ArrayData> { column.child_data().first().ok_or_else(layout_error) }

fn cells_hold_only(column: &ArrayData, nulls: Option<&NullBuffer>) -> Result<bool> {
    let Some(nulls) = nulls else { return Ok(true); };
    let width = cell_width(column.data_type())?;
    let (start, end) = step::cell_span(column.offset(), width, column.len()).ok_or_else(size_error)?;
    let cells = first_buffer(column)?.get(start..end).ok_or_else(layout_error)?;
    Ok(cells_are_clear(cells, width, column.len(), bits(nulls.inner())?))
}

fn cell_width(layout: &DataType) -> Result<usize> {
    match layout {
        DataType::FixedSizeBinary(width) => usize::try_from(*width).map_err(|_| layout_error()),
        DataType::Utf8View | DataType::BinaryView => Ok(size_of::<u128>()),
        DataType::Dictionary(key, _) => key.primitive_width().ok_or_else(layout_error),
        data_type => data_type.primitive_width().ok_or_else(layout_error),
    }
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
    let length = step::item_count(first.as_usize(), last.as_usize()).ok_or_else(layout_error)?;
    holds_only(&first_child(column)?.slice(first.as_usize(), length), None)
}

/// The lists of a view lie in the child in the order of the rows, without a gap, and a null has none.
fn list_views_hold_only<O: OffsetSizeTrait>(column: &ArrayData, nulls: Option<&NullBuffer>) -> Result<bool> {
    let rows = column.len();
    let (offsets, sizes) = (column.buffer::<O>(0).get(..rows), column.buffer::<O>(1).get(..rows));
    let (Some(offsets), Some(sizes)) = (offsets, sizes) else { return Err(layout_error()); };
    let Some(end) = list_views_end(offsets, sizes, nulls)? else { return Ok(false); };
    let items = first_child(column)?;
    Ok(step::rows_agree(end, items.len()) && holds_only(items, None)?)
}

fn list_views_end<O: OffsetSizeTrait>(offsets: &[O], sizes: &[O], nulls: Option<&NullBuffer>) -> Result<Option<usize>> {
    let mut end = 0usize;
    for (row, (offset, size)) in offsets.iter().zip(sizes).enumerate() {
        let hidden = nulls.is_some_and(|nulls| nulls.is_null(row));
        let step = step::list_view_step(offset.as_usize(), size.as_usize(), end, hidden);
        let Some(next) = view_end(step)? else { return Ok(None); };
        end = next;
    }
    Ok(Some(end))
}

fn view_end(step: ViewStep) -> Result<Option<usize>> {
    match step {
        ViewStep::Next(next) => Ok(Some(next)),
        ViewStep::Misplaced => Ok(None),
        ViewStep::Overflow => Err(size_error()),
    }
}

/// The texts of a view lie in its buffers in the order of the rows, without a gap.
fn views_hold_only(column: &ArrayData, nulls: Option<&NullBuffer>) -> Result<bool> {
    if !cells_hold_only(column, nulls)? { return Ok(false); }
    let (_, texts) = column.buffers().split_first().ok_or_else(layout_error)?;
    let views = column.buffer::<u128>(0).get(..column.len()).ok_or_else(layout_error)?;
    let Some((buffer, end)) = texts_end(views, texts)? else { return Ok(false); };
    Ok(step::texts_are_whole(buffer, end, texts.get(buffer).map(Buffer::len), texts.len()))
}

/// The buffer and the place in it where the last text of `views` ends. `None` where they leave a gap.
fn texts_end(views: &[u128], texts: &[Buffer]) -> Result<Option<(usize, usize)>> {
    let (mut buffer, mut end) = (0usize, 0usize);
    for view in views {
        let view = ByteView::from(*view);
        if !step::external_text(view.length, MAX_INLINE_VIEW_LEN) { continue; }
        (buffer, end) = step::text_cursor(buffer, end, texts.get(buffer).map(Buffer::len));
        let step = step::text_view_step(view.buffer_index as usize, view.offset as usize, view.length as usize, buffer, end);
        let Some(next) = view_end(step)? else { return Ok(None); };
        end = next;
    }
    Ok(Some((buffer, end)))
}

/// Every entry of the dictionary is named by a row.
fn dictionary_holds_only(column: &ArrayData) -> Result<bool> {
    let entries = first_child(column)?;
    if !entries.is_empty() && !all_entries_used(column, entries.len())? { return Ok(false); }
    holds_only(entries, None)
}

fn all_entries_used(column: &ArrayData, count: usize) -> Result<bool> {
    let array = make_array(column.clone());
    let keys = array.as_any_dictionary_opt().ok_or_else(layout_error)?.normalized_keys();
    let mut named = vec![false; count];
    for (row, key) in keys.into_iter().enumerate() {
        if array.is_valid(row) { *named.get_mut(key).ok_or_else(layout_error)? = true; }
    }
    Ok(step::all_named(&named))
}

fn legs_hold_only(column: &ArrayData, legs: impl Iterator<Item = i8>, mode: UnionMode, parents: Option<&NullBuffer>) -> Result<bool> {
    let tags = column.buffer::<i8>(0).get(..column.len()).ok_or_else(layout_error)?;
    let hidden = parents.map(|parents| bits(parents.inner())).transpose()?;
    // A row that a parent hides names the first leg, as the copy of nested cells writes it.
    for (position, (leg, child)) in legs.zip(column.child_data()).enumerate() {
        let shown = match mode {
            UnionMode::Dense => dense_leg(column, tags, leg, hidden, position == 0)?,
            UnionMode::Sparse => sparse_leg(tags, leg, parents, position == 0),
        };
        if !leg_clear(column, child, mode, shown)? { return Ok(false); }
    }
    Ok(true)
}

fn leg_clear(column: &ArrayData, child: &ArrayData, mode: UnionMode, shown: Option<Vec<bool>>) -> Result<bool> {
    let Some(flags) = shown else { return Ok(false); };
    if !step::leg_extent_valid(mode == UnionMode::Dense, flags.len(), child.len()) { return Ok(false); }
    let child = match mode {
        UnionMode::Dense => child.clone(),
        UnionMode::Sparse => child.slice(column.offset(), column.len()),
    };
    holds_only(&child, Some(&NullBuffer::from(flags)))
}

/// Which children of the leg a row shows. `None` where they do not follow the rows.
fn dense_leg(column: &ArrayData, tags: &[i8], leg: i8, hidden: Option<Bits<'_>>, first: bool) -> Result<Option<Vec<bool>>> {
    let places = column.buffer::<i32>(1).get(..column.len()).ok_or_else(layout_error)?;
    Ok(leg_rows(tags, places, leg, hidden, first))
}

/// Which rows show the leg. `None` where a hidden row names another leg than the first.
fn sparse_leg(tags: &[i8], leg: i8, parents: Option<&NullBuffer>, first: bool) -> Option<Vec<bool>> {
    let mut flags = Vec::with_capacity(tags.len());
    for (row, tag) in tags.iter().enumerate() {
        flags.push(step::sparse_row(parents.is_none_or(|parents| parents.is_valid(row)), *tag == leg, first)?);
    }
    Some(flags)
}

fn runs_hold_only<E: ArrowNativeType>(column: &ArrayData, parents: Option<&NullBuffer>) -> Result<bool> {
    let [ends, values] = column.child_data() else { return Err(layout_error()); };
    let Some(parents) = parents else { return holds_only(values, None); };
    let ends = ends.buffer::<E>(0).get(..ends.len()).ok_or_else(layout_error)?;
    if !step::rows_agree(ends.len(), values.len()) { return Err(layout_error()); }
    let runs = shown_runs(ends, column.offset(), column.len(), bits(parents.inner())?, |end| end.as_usize()).ok_or_else(layout_error)?;
    holds_only(values, Some(&NullBuffer::from(runs)))
}

#[cfg(test)]
mod tests;
