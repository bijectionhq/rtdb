use std::{fmt::Display, sync::Arc};
use arrow_array::{Array, ArrayRef, BinaryViewArray, BooleanArray, MapArray, OffsetSizeTrait, PrimitiveArray, RunArray, StringViewArray, UnionArray, make_array, new_null_array, types::{Int16Type, Int32Type, Int64Type, RunEndIndexType}};
use arrow_buffer::{ArrowNativeType, BooleanBufferBuilder, NullBuffer, NullBufferBuilder, OffsetBuffer, ScalarBuffer, bit_iterator::BitSliceIterator};
use arrow_data::{ArrayData, transform::{Capacities, MutableArrayData}};
use arrow_schema::{DataType, Field, UnionFields};
use rtdb_value::error::{Anomaly, Result};

use crate::{cell_ranges::{CellRange, CellRanges}, union_legs::LegPicks};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interleave_step;

#[inline]
fn maybe_contiguous(cells: &[(usize, usize)]) -> bool {
    let Some(&(first_src, first_row)) = cells.first() else { return false };
    let Some(&(last_src, last_row)) = cells.last() else { return false };
    first_src == last_src && first_row.checked_add(cells.len() - 1) == Some(last_row)
}

/// Interleaves cells of arrays sharing one layout; a dense union gathers each leg's children in bulk, where Arrow's
/// generic path would extend the union one cell at a time.
pub fn interleave(arrays: &[&dyn Array], cells: &[(usize, usize)]) -> Result<ArrayRef> {
    if maybe_contiguous(cells)
        && let Some(slice) = picked_slice(arrays, cells, |_, end, len| interleave_step::slice_fits(end, len))
    {
        return Ok(slice);
    }
    match arrays.first().map(|array| array.data_type()) {
        Some(DataType::Union(fields, arrow_schema::UnionMode::Dense)) =>
            interleave_union(fields, arrays, cells.iter().copied(), cells.len(), Padding::Null, interleave),
        _ => interleave_scalars_fast(arrays, cells),
    }
}

/// Same as [`interleave`] when the caller has already verified every `(source, row)` in `cells` lies within `arrays[source]`.
pub fn interleave_trusted(arrays: &[&dyn Array], cells: &[(usize, usize)]) -> Result<ArrayRef> {
    if maybe_contiguous(cells)
        && let Some(slice) = picked_slice(arrays, cells, |_, end, len| interleave_step::slice_fits(end, len))
    {
        return Ok(slice);
    }
    match arrays.first().map(|array| array.data_type()) {
        Some(DataType::Union(fields, arrow_schema::UnionMode::Dense)) =>
            interleave_union(fields, arrays, cells.iter().copied(), cells.len(), Padding::Null, interleave_trusted),
        _ => interleave_scalars_trusted(arrays, cells),
    }
}

/// Copies selected Arrow cells, allocating dense-union and run-end children according to their selected positions.
/// Sources have the same layout, and every selection names a row within its source.
pub fn copy_selected_cells(arrays: &[&dyn Array], cells: &[(usize, usize)]) -> Result<ArrayRef> {
    copy_cells(arrays, Selection::Picks(cells), Padding::Null)
}

/// Copies selected Arrow cells with typed null slots for missing cells.
pub fn copy_nullable_cells(arrays: &[&dyn Array], cells: &[Option<(usize, usize)>]) -> Result<ArrayRef> {
    copy_cells(arrays, Selection::Nullable(cells), Padding::Null)
}

/// Copies cells into persisted event columns, keeping the legacy undefined slots beneath null parents.
pub fn copy_event_cells(arrays: &[&dyn Array], cells: &[Option<(usize, usize)>]) -> Result<ArrayRef> {
    copy_cells(arrays, Selection::Nullable(cells), Padding::Event)
}

/// Copies every row of one column into buffers that hold nothing else.
pub(crate) fn copy_rows(array: &dyn Array) -> Result<ArrayRef> {
    if array.is_empty() { return Ok(arrow_array::new_empty_array(array.data_type())); }
    let mut ranges = CellRanges::new();
    add(&mut ranges, CellRange::Source { source: 0, start: 0, end: array.len() })?;
    copy_nested_cells(&[array], Selection::Ranges(&ranges), Padding::Event)
}

pub(crate) fn undefined_cells(data_type: &DataType, rows: usize) -> Result<ArrayRef> {
    let empty = arrow_array::new_empty_array(data_type);
    let mut ranges = CellRanges::new();
    add(&mut ranges, CellRange::Nulls(rows))?;
    copy_nested_cells(&[empty.as_ref()], Selection::Ranges(&ranges), Padding::Undefined)
}

fn copy_cells(arrays: &[&dyn Array], cells: Selection<'_>, padding: Padding) -> Result<ArrayRef> {
    let layout = arrays.first().copied().map(|array| array.data_type()).ok_or_else(|| invalid("Nothing to interleave"))?;
    if arrays.iter().any(|array| array.data_type() != layout) {
        return Err(invalid("Selected Arrow layouts differ"));
    }
    copy_nested_cells(arrays, cells, padding)
}

type Pick = (usize, usize);
type Cell = Option<Pick>;

#[derive(Clone, Copy)]
enum Selection<'a> {
    Picks(&'a [Pick]),
    Nullable(&'a [Cell]),
    Ranges(&'a CellRanges),
}

impl<'a> Selection<'a> {
    fn len(self) -> usize {
        match self {
            Self::Picks(cells) => cells.len(),
            Self::Nullable(cells) => cells.len(),
            Self::Ranges(cells) => cells.len(),
        }
    }

    fn iter(self) -> impl Iterator<Item = Cell> + 'a {
        let (picks, nullable, ranges): (&[Pick], &[Cell], &[CellRange]) = match self {
            Self::Picks(picks) => (picks, &[], &[]),
            Self::Nullable(picks) => (&[], picks, &[]),
            Self::Ranges(ranges) => (&[], &[], ranges.spans()),
        };
        picks.iter().copied().map(Some)
            .chain(nullable.iter().copied())
            .chain(ranges.iter().copied().flat_map(CellRange::cells))
    }

    fn validity(self) -> Option<NullBuffer> {
        let mut validity = NullBufferBuilder::new(self.len());
        match self {
            Self::Picks(_) => return None,
            Self::Nullable(cells) => {
                for cell in cells { validity.append(cell.is_some()); }
            }
            Self::Ranges(ranges) => append_ranges(&mut validity, ranges),
        }
        validity.finish()
    }
}

impl CellRange {
    fn cells(self) -> impl Iterator<Item = Cell> {
        let (source, rows) = match self {
            Self::Source { source, start, end } => (Some(source), start..end),
            Self::Nulls(count) => (None, 0..count),
        };
        rows.map(move |row| source.map(|source| (source, row)))
    }
}

/// Adds the cells of `range` to `ranges`.
fn add(ranges: &mut CellRanges, range: CellRange) -> Result<()> {
    if ranges.push(range) { Ok(()) } else { Err(size_error()) }
}

fn append_validity(validity: &mut NullBufferBuilder, range: CellRange) {
    match range {
        CellRange::Source { start, end, .. } => validity.append_n_non_nulls(end - start),
        CellRange::Nulls(count) => validity.append_n_nulls(count),
    }
}

fn visit_masked(
    source: usize, start: usize, end: usize, nulls: &NullBuffer,
    visit: &mut impl FnMut(CellRange) -> Result<()>,
) -> Result<()> {
    let mut next = start;
    for (first, last) in BitSliceIterator::new(nulls.validity(), nulls.offset() + start, end - start) {
        let first = start + first;
        visit_gap(next, first, visit)?;
        next = start + last;
        visit(CellRange::Source { source, start: first, end: next })?;
    }
    visit_gap(next, end, visit)
}

fn visit_gap(start: usize, end: usize, visit: &mut impl FnMut(CellRange) -> Result<()>) -> Result<()> {
    let count = interleave_step::null_gap(start, end);
    if count != 0 { visit(CellRange::Nulls(count))?; }
    Ok(())
}

fn append_ranges(validity: &mut NullBufferBuilder, ranges: &CellRanges) {
    for &range in ranges.spans() { append_validity(validity, range); }
}

fn range_mask<'a>(arrays: &[&'a dyn Array], source: usize, start: usize, end: usize) -> Result<Option<&'a NullBuffer>> {
    let array = *arrays.get(source).ok_or_else(|| invalid("Missing range source"))?;
    if !interleave_step::span_held(start, end, array.len()) {
        return Err(invalid("Range lies outside its source"));
    }
    Ok(array.nulls().filter(|nulls| nulls.null_count() != 0))
}

impl CellRanges {
    fn visit_visible(&self, arrays: &[&dyn Array], mut visit: impl FnMut(CellRange) -> Result<()>) -> Result<()> {
        for &span in self.spans() {
            match span {
                CellRange::Source { source, start, end } => {
                    match range_mask(arrays, source, start, end)? {
                        Some(nulls) => visit_masked(source, start, end, nulls, &mut visit)?,
                        None => visit(span)?,
                    }
                }
                CellRange::Nulls(_) => visit(span)?,
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Padding {
    Null,
    Event,
    Undefined,
}

impl Padding {
    pub(crate) fn under_null_parent(self) -> Self {
        match self {
            Self::Null => Self::Null,
            Self::Event | Self::Undefined => Self::Undefined,
        }
    }

    pub(crate) fn union_leg(self, fields: &UnionFields) -> Option<(i8, &Arc<Field>)> {
        let first_null = || fields.iter().find(|(_, field)| field.data_type() == &DataType::Null);
        match self {
            Self::Undefined => None,
            Self::Event => first_null(),
            Self::Null => fields.iter().find(|(_, field)| interleave_step::null_leg(field.data_type() == &DataType::Null, field.is_nullable()))
                .or_else(first_null),
        }.or_else(|| fields.iter().next())
    }
}

fn source_layout<'a>(arrays: &[&'a dyn Array]) -> Result<&'a DataType> {
    arrays.first().copied().map(|array| array.data_type()).ok_or_else(|| invalid("Missing column layout"))
}

fn copy_nested_cells(arrays: &[&dyn Array], cells: Selection<'_>, padding: Padding) -> Result<ArrayRef> {
    match source_layout(arrays)? {
        DataType::Union(fields, arrow_schema::UnionMode::Dense) => copy_dense_union(fields, arrays, cells, padding),
        DataType::Union(fields, arrow_schema::UnionMode::Sparse) => copy_sparse_union(fields, arrays, cells, padding),
        DataType::Struct(fields) => copy_struct(fields, arrays, cells, padding),
        DataType::Map(field, sorted) => copy_map(field, *sorted, arrays, cells, padding),
        layout => copy_encoded_or_sequence(layout, arrays, cells, padding),
    }
}

fn copy_encoded_or_sequence(layout: &DataType, arrays: &[&dyn Array], cells: Selection<'_>, padding: Padding) -> Result<ArrayRef> {
    match layout {
        DataType::RunEndEncoded(ends, _) => copy_encoded(ends, arrays, cells, padding),
        DataType::Dictionary(..) => copy_dictionary(arrays, cells, padding),
        _ => copy_sequence_or_flat(arrays, cells, padding),
    }
}

fn copy_dense_union(fields: &UnionFields, arrays: &[&dyn Array], cells: Selection<'_>, padding: Padding) -> Result<ArrayRef> {
    match cells {
        Selection::Picks(picks) => interleave_union(fields, arrays, picks.iter().copied(), cells.len(), padding,
            |children, picks| copy_nested_cells(children, Selection::Picks(picks), padding)),
        _ => interleave_union(fields, arrays, cells.iter(), cells.len(), padding,
            |children, picks| copy_nested_cells(children, Selection::Nullable(picks), padding)),
    }
}

fn copy_struct(fields: &arrow_schema::Fields, arrays: &[&dyn Array], cells: Selection<'_>, padding: Padding) -> Result<ArrayRef> {
    use arrow_array::cast::AsArray;
    let structs: Vec<_> = arrays.iter().map(|array| array.as_struct()).collect();
    let copy = |visible: Selection<'_>| {
        let columns = (0..fields.len()).map(|position| {
            let inputs = structs.iter().map(|array| array.column(position).as_ref()).collect::<Vec<_>>();
            copy_nested_cells(&inputs, visible, padding.under_null_parent())
        }).collect::<Result<Vec<_>>>()?;
        crate::build_struct_array(fields.clone(), &columns, cells.len(), visible.validity())
    };
    if arrays.iter().all(|array| array.null_count() == 0) {
        return copy(cells);
    }
    copy_visible_struct(arrays, cells, copy)
}

fn copy_visible_struct(
    arrays: &[&dyn Array], cells: Selection<'_>, copy: impl Fn(Selection<'_>) -> Result<ArrayRef>,
) -> Result<ArrayRef> {
    match cells {
        Selection::Ranges(ranges) => {
            let mut visible = CellRanges::new();
            ranges.visit_visible(arrays, |span| add(&mut visible, span))?;
            copy(Selection::Ranges(&visible))
        }
        _ if selection_has_null(arrays, cells) => {
            let visible = visible_cells(arrays, cells).collect::<Vec<_>>();
            copy(Selection::Nullable(&visible))
        }
        _ => copy(cells),
    }
}

fn selection_has_null(arrays: &[&dyn Array], cells: Selection<'_>) -> bool {
    cells.iter().flatten().any(|(source, row)| arrays.get(source).is_some_and(|array| array.is_null(row)))
}


fn copy_map(field: &Arc<Field>, sorted: bool, arrays: &[&dyn Array], cells: Selection<'_>, padding: Padding) -> Result<ArrayRef> {
    use arrow_array::cast::AsArray;
    let maps = arrays.iter().map(|array| array.as_map()).map(|array| (array.value_offsets(), array.entries() as &dyn Array));
    let (offsets, values, validity) = interleave_list_values(maps, arrays, cells, padding)?;
    let entries = values.as_struct();
    check_map_keys(entries.column(0).as_ref())?;
    Ok(Arc::new(MapArray::try_new(Arc::clone(field), offsets, entries.clone(), validity, sorted).map_err(invalid)?))
}

fn check_map_keys(keys: &dyn Array) -> Result<()> {
    if !interleave_step::map_keys_valid(keys.logical_null_count()) { return Err(invalid("Arrow map keys cannot be null")); }
    Ok(())
}

fn copy_encoded(ends: &Field, arrays: &[&dyn Array], cells: Selection<'_>, padding: Padding) -> Result<ArrayRef> {
    match ends.data_type() {
        DataType::Int16 => copy_runs::<Int16Type>(arrays, cells, padding),
        DataType::Int32 => copy_runs::<Int32Type>(arrays, cells, padding),
        DataType::Int64 => copy_runs::<Int64Type>(arrays, cells, padding),
        _ => Err(invalid("A run-end array requires signed 16-, 32- or 64-bit run ends")),
    }
}

fn copy_sequence_or_flat(arrays: &[&dyn Array], cells: Selection<'_>, padding: Padding) -> Result<ArrayRef> {
    match source_layout(arrays)? {
        DataType::List(_) => copy_lists::<i32>(arrays, cells, padding),
        DataType::LargeList(_) => copy_lists::<i64>(arrays, cells, padding),
        layout => copy_views_or_flat(layout, arrays, cells, padding),
    }
}

fn copy_views_or_flat(layout: &DataType, arrays: &[&dyn Array], cells: Selection<'_>, padding: Padding) -> Result<ArrayRef> {
    match layout {
        DataType::ListView(_) => copy_list_views::<i32>(arrays, cells, padding),
        DataType::LargeListView(_) => copy_list_views::<i64>(arrays, cells, padding),
        DataType::FixedSizeList(_, width) => copy_fixed_list(*width, arrays, cells, padding),
        _ => copy_flat_storage(layout, arrays, cells),
    }
}

fn copy_flat_storage(layout: &DataType, arrays: &[&dyn Array], cells: Selection<'_>) -> Result<ArrayRef> {
    use arrow_array::cast::AsArray;
    match layout {
        // The views of a selection point into the buffers of its sources, so the texts are written anew.
        DataType::Utf8View => Ok(Arc::new(copy_flat_cells(arrays, cells)?.as_string_view().iter().collect::<StringViewArray>())),
        DataType::BinaryView => Ok(Arc::new(copy_flat_cells(arrays, cells)?.as_binary_view().iter().collect::<BinaryViewArray>())),
        _ => copy_flat_cells(arrays, cells),
    }
}

fn copy_fixed_list(width: i32, arrays: &[&dyn Array], cells: Selection<'_>, padding: Padding) -> Result<ArrayRef> {
    use arrow_array::cast::AsArray;
    let layout = arrays[0].data_type();
    let width = usize::try_from(width).map_err(|_| invalid("Negative fixed-size list width"))?;
    let lists = arrays.iter().map(|array| array.as_fixed_size_list().values().as_ref()).collect::<Vec<_>>();
    interleave_step::fixed_extent(cells.len(), width).ok_or_else(size_error)?;
    let mut ranges = CellRanges::new();
    let mut validity = NullBufferBuilder::new(cells.len());
    for cell in visible_cells(arrays, cells) {
        validity.append(cell.is_some());
        if let Some((source, row)) = cell {
            let start = interleave_step::fixed_extent(row, width).ok_or_else(size_error)?;
            let end = interleave_step::range_end(start, width).ok_or_else(size_error)?;
            add(&mut ranges, CellRange::Source { source, start, end })?;
        } else {
            add(&mut ranges, CellRange::Nulls(width))?;
        }
    }
    let values = copy_nested_cells(&lists, Selection::Ranges(&ranges), padding.under_null_parent())?;
    let data = ArrayData::builder(layout.clone()).len(cells.len()).nulls(validity.finish())
        .add_child_data(values.to_data()).build().map_err(invalid)?;
    Ok(make_array(data))
}

fn copy_lists<O: OffsetSizeTrait>(arrays: &[&dyn Array], cells: Selection<'_>, padding: Padding) -> Result<ArrayRef> {
    use arrow_array::cast::AsArray;
    let lists = arrays.iter().map(|array| array.as_list::<O>()).map(|array| (array.value_offsets(), array.values().as_ref()));
    let (offsets, values, validity) = interleave_list_values(lists, arrays, cells, padding)?;
    // A union's explicit null leg does not require a physical null bitmap on the list child.
    let data = ArrayData::builder(arrays[0].data_type().clone()).len(cells.len()).nulls(validity)
        .add_buffer(offsets.into_inner().into_inner()).add_child_data(values.to_data()).build().map_err(invalid)?;
    Ok(make_array(data))
}

/// The lists lie in the copy in the order of the rows.
fn copy_list_views<O: OffsetSizeTrait>(arrays: &[&dyn Array], cells: Selection<'_>, padding: Padding) -> Result<ArrayRef> {
    use arrow_array::cast::AsArray;
    let lists = arrays.iter().map(|array| array.as_list_view::<O>()).collect::<Vec<_>>();
    let mut ranges = CellRanges::new();
    let mut validity = NullBufferBuilder::new(cells.len());
    let (mut offsets, mut sizes) = (Vec::with_capacity(cells.len()), Vec::with_capacity(cells.len()));
    for cell in visible_cells(arrays, cells) {
        validity.append(cell.is_some());
        offsets.push(O::from_usize(ranges.len()).ok_or_else(size_error)?);
        let size = append_list_view(&lists, cell, &mut ranges)?;
        sizes.push(O::from_usize(size).ok_or_else(size_error)?);
    }
    let values = lists.iter().map(|list| list.values().as_ref()).collect::<Vec<_>>();
    let values = copy_nested_cells(&values, Selection::Ranges(&ranges), padding)?;
    let data = ArrayData::builder(source_layout(arrays)?.clone()).len(cells.len()).nulls(validity.finish())
        .add_buffer(ScalarBuffer::from(offsets).into_inner()).add_buffer(ScalarBuffer::from(sizes).into_inner())
        .add_child_data(values.to_data()).build().map_err(invalid)?;
    Ok(make_array(data))
}

fn append_list_view<O: OffsetSizeTrait>(
    lists: &[&arrow_array::GenericListViewArray<O>], cell: Cell, ranges: &mut CellRanges,
) -> Result<usize> {
    let Some((source, row)) = cell else { return Ok(0); };
    let list = lists.get(source).ok_or_else(|| invalid("Missing list view source"))?;
    let size = list.value_size(row).as_usize();
    if size != 0 {
        let start = list.value_offset(row).as_usize();
        let end = interleave_step::range_end(start, size).ok_or_else(size_error)?;
        add(ranges, CellRange::Source { source, start, end })?;
    }
    Ok(size)
}


/// Copies the cells with the entries that they name, and no others.
fn copy_dictionary(arrays: &[&dyn Array], cells: Selection<'_>, padding: Padding) -> Result<ArrayRef> {
    use arrow_array::cast::AsArray;
    let copied = copy_flat_cells(arrays, cells)?;
    let used = arrow_select::dictionary::garbage_collect_any_dictionary(copied.as_any_dictionary()).map_err(invalid)?;
    let dictionary = used.as_any_dictionary();
    let whole = |rows: usize| {
        let mut ranges = CellRanges::new();
        if rows != 0 { add(&mut ranges, CellRange::Source { source: 0, start: 0, end: rows })?; }
        Ok::<_, Anomaly>(ranges)
    };
    let keys = copy_nested_cells(&[dictionary.keys()], Selection::Ranges(&whole(used.len())?), padding)?.to_data();
    let entries = dictionary.values();
    let entries = copy_nested_cells(&[entries.as_ref()], Selection::Ranges(&whole(entries.len())?), padding)?;
    let data = ArrayData::builder(used.data_type().clone()).len(used.len()).nulls(keys.nulls().cloned())
        .buffers(keys.buffers().to_vec()).add_child_data(entries.to_data()).build().map_err(invalid)?;
    Ok(make_array(data))
}

/// Each leg of a sparse union has a slot for each row, and the slots of the rows that name another leg are null.
fn copy_sparse_union(fields: &UnionFields, arrays: &[&dyn Array], cells: Selection<'_>, padding: Padding) -> Result<ArrayRef> {
    use arrow_array::cast::AsArray;
    let unions = arrays.iter().map(|array| array.as_union()).collect::<Vec<_>>();
    let masked_leg = || padding.union_leg(fields).map(|(id, _)| id).ok_or_else(|| invalid("A masked union cell needs a leg"));
    let ids = cells.iter().map(|cell| match cell {
        Some((source, row)) => crate::parts::union_row(unions[source], row).map(|(id, _)| id),
        None => masked_leg(),
    }).collect::<Result<Vec<_>>>()?;
    let children = fields.iter().map(|(id, _)| {
        let legs = unions.iter().map(|union| union.child(id).as_ref()).collect::<Vec<_>>();
        let picks = cells.iter().zip(&ids).map(|(cell, named)| cell.filter(|_| interleave_step::sparse_pick(*named, id))).collect::<Vec<_>>();
        copy_nested_cells(&legs, Selection::Nullable(&picks), padding.under_null_parent())
    }).collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(UnionArray::try_new(fields.clone(), ScalarBuffer::from(ids), None, children).map_err(invalid)?))
}

pub(crate) fn run_selection_end<R: RunEndIndexType>(length: usize) -> Result<R::Native> {
    R::Native::from_usize(length).ok_or_else(|| {
        Anomaly::from_code(crate::errors::RUN_END_SELECTION_WIDTH, "Selected rows exceed the run-end width")
    })
}

fn copy_runs<R: RunEndIndexType>(arrays: &[&dyn Array], cells: Selection<'_>, padding: Padding) -> Result<ArrayRef> {
    let end = run_selection_end::<R>;
    end(cells.len())?;
    let runs = arrays.iter().map(|array| {
        array.as_any().downcast_ref::<RunArray<R>>().ok_or_else(|| invalid("A run-end source is not a run array"))
    }).collect::<Result<Vec<_>>>()?;
    let inputs = runs.iter().map(|array| array.values().as_ref()).collect::<Vec<_>>();
    let mut picks = Vec::new();
    let mut selected = crate::RunEnds::new();
    for cell in cells.iter() {
        let physical = cell.map(|(source, row)| (source, runs[source].get_physical_index(row)));
        if selected.row(picks.last() == Some(&physical)) { picks.push(physical); }
    }
    let ends = selected.ends().into_iter().map(end).collect::<Result<Vec<_>>>()?;
    let values = copy_nested_cells(&inputs, Selection::Nullable(&picks), padding)?;
    let ends = PrimitiveArray::<R>::new(ScalarBuffer::from(ends), None);
    let data = ArrayData::builder(arrays[0].data_type().clone()).len(cells.len())
        .add_child_data(ends.to_data()).add_child_data(values.to_data()).build().map_err(invalid)?;
    Ok(make_array(data))
}

fn interleave_union<C>(fields: &UnionFields, arrays: &[&dyn Array], cells: impl Iterator<Item = C>, len: usize, padding: Padding,
    select: impl Fn(&[&dyn Array], &[C]) -> Result<ArrayRef>) -> Result<ArrayRef>
where C: Copy + From<(usize, usize)> + Into<Cell> {
    let unions = arrays.iter().map(|array| array.as_any().downcast_ref::<UnionArray>().ok_or_else(|| invalid("A union source is not a union"))).collect::<Result<Vec<_>>>()?;
    let mut picks = LegPicks::new(crate::parts::id_count(fields), len);
    let masked_leg = padding.union_leg(fields).map(|(id, _)| id);
    for cell in cells {
        let (id, pick) = if let Some((source, row)) = cell.into() {
            let (id, row) = crate::parts::union_row(unions[source], row)?;
            (id, C::from((source, row)))
        } else {
            (masked_leg.ok_or_else(|| invalid("A masked union cell needs a leg"))?, cell)
        };
        if !picks.push(id, pick) { return Err(invalid("A union cell names no leg, or its leg exceeds i32 offsets")); }
    }
    let (picks, ids, offsets) = picks.finish();
    let children = fields.iter().map(|(id, _)| {
        let children: Vec<&dyn Array> = unions.iter().map(|union| union.child(id).as_ref()).collect();
        select(&children, &picks[id as usize])
    }).collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(UnionArray::try_new(fields.clone(), ScalarBuffer::from(ids), Some(ScalarBuffer::from(offsets)), children)
        .map_err(invalid)?))
}

fn picked_slice(
    arrays: &[&dyn Array],
    picks: &[Pick],
    accepts: impl FnOnce(usize, usize, usize) -> bool,
) -> Option<ArrayRef> {
    let (source, rows) = crate::picks::run_of(picks)?;
    let array = arrays.get(source)?;
    accepts(rows.start, rows.end, array.len()).then(|| array.slice(rows.start, rows.len()))
}

fn copy_flat_cells(arrays: &[&dyn Array], cells: Selection<'_>) -> Result<ArrayRef> {
    match cells {
        Selection::Picks(picks) if picks_visible(arrays, picks) => copy_valid_picks(arrays, picks),
        Selection::Ranges(ranges) => copy_flat_ranges(arrays, ranges)?
            .map_or_else(|| copy_visible_picks(arrays, cells), Ok),
        Selection::Nullable(_) | Selection::Picks(_) => copy_visible_picks(arrays, cells),
    }
}

fn copy_valid_picks(arrays: &[&dyn Array], picks: &[Pick]) -> Result<ArrayRef> {
    if let Some(slice) = picked_slice(arrays, picks, interleave_step::whole_run) {
        return Ok(slice);
    }
    interleave_scalars_fast(arrays, picks)
}

fn copy_visible_picks(arrays: &[&dyn Array], cells: Selection<'_>) -> Result<ArrayRef> {
    let mut picks = crate::picks::NullFilled::new(arrays.len(), cells.len());
    for cell in visible_cells(arrays, cells) {
        if !picks.push(cell) { return Err(invalid("A copied cell names no source")); }
    }
    let (picks, needs_null) = picks.finish();
    if needs_null {
        let null = new_null_array(arrays[0].data_type(), 1);
        let mut inputs = arrays.to_vec();
        inputs.push(null.as_ref());
        arrow_select::interleave::interleave(&inputs, &picks).map_err(invalid)
    } else {
        interleave_scalars_fast(arrays, &picks)
    }
}

fn picks_visible(arrays: &[&dyn Array], picks: &[Pick]) -> bool {
    arrays.iter().all(|array| array.null_count() == 0)
        || picks.iter().all(|&(source, row)| arrays[source].is_valid(row))
}

fn range_layout_supported(layout: &DataType, len: usize) -> Result<bool> {
    let width = match layout {
        DataType::Utf8 | DataType::Binary | DataType::LargeUtf8 | DataType::LargeBinary => return Ok(true),
        DataType::FixedSizeBinary(width) => usize::try_from(*width).map_err(|_| size_error())?,
        other => return primitive_range_supported(other, len),
    };
    check_buffer_size(interleave_step::fixed_extent(len, width).ok_or_else(size_error)?)?;
    Ok(true)
}

fn primitive_range_supported(layout: &DataType, len: usize) -> Result<bool> {
    let Some(width) = layout.primitive_width() else { return Ok(false); };
    check_buffer_size(interleave_step::fixed_extent(len, width).ok_or_else(size_error)?)?;
    Ok(true)
}

fn copy_flat_ranges(arrays: &[&dyn Array], ranges: &CellRanges) -> Result<Option<ArrayRef>> {
    let layout = arrays[0].data_type();
    let len = ranges.len();
    if len == 0 { return Ok(Some(arrow_array::new_empty_array(layout))); }
    if layout == &DataType::Null { return Ok(Some(new_null_array(layout, len))); }
    if layout == &DataType::Boolean { return copy_boolean_ranges(arrays, ranges).map(Some); }
    if !range_layout_supported(layout, len)? { return Ok(None); }
    copy_supported_ranges(arrays, ranges).map(Some)
}

fn copy_supported_ranges(arrays: &[&dyn Array], ranges: &CellRanges) -> Result<ArrayRef> {
    let layout = source_layout(arrays)?;
    let data = arrays.iter().map(|array| array.to_data()).collect::<Vec<_>>();
    let capacity = range_capacity(layout, arrays, &data, ranges)?;
    let padded = ranges.spans().iter().any(|span| matches!(span, CellRange::Nulls(_)));
    let mut output = MutableArrayData::with_capacities(data.iter().collect(), padded, capacity);
    // Extending through a source null would copy its hidden payload.
    ranges.visit_visible(arrays, |span| {
        match span {
            CellRange::Source { source, start, end } => output.extend(source, start, end),
            CellRange::Nulls(count) => output.extend_nulls(count),
        }
        Ok(())
    })?;
    Ok(make_array(output.freeze()))
}

fn range_capacity(layout: &DataType, arrays: &[&dyn Array], data: &[ArrayData], ranges: &CellRanges) -> Result<Capacities> {
    match layout {
        DataType::Utf8 | DataType::Binary => byte_range_capacity::<i32>(arrays, data, ranges),
        DataType::LargeUtf8 | DataType::LargeBinary => byte_range_capacity::<i64>(arrays, data, ranges),
        _ => Ok(Capacities::Array(ranges.len())),
    }
}


fn copy_boolean_ranges(arrays: &[&dyn Array], ranges: &CellRanges) -> Result<ArrayRef> {
    use arrow_array::cast::AsArray;

    let mut values = BooleanBufferBuilder::new(ranges.len());
    let mut validity = NullBufferBuilder::new(ranges.len());
    ranges.visit_visible(arrays, |span| {
        match span {
            CellRange::Source { source, start, end } => {
                let bits = arrays[source].as_boolean().values();
                let offset = bits.offset();
                values.append_packed_range(offset + start..offset + end, bits.values());
                validity.append_n_non_nulls(end - start);
            }
            CellRange::Nulls(count) => {
                values.append_n(count, false);
                validity.append_n_nulls(count);
            }
        }
        Ok(())
    })?;
    Ok(Arc::new(BooleanArray::new(values.finish(), validity.finish())))
}

fn byte_range_capacity<O: ArrowNativeType>(arrays: &[&dyn Array], data: &[ArrayData], ranges: &CellRanges) -> Result<Capacities> {
    // Arrow's extend reserves one extra offset for the source range's leading boundary.
    let capacity = interleave_step::offset_count(ranges.len()).ok_or_else(size_error)?;
    let offsets = interleave_step::offset_count(capacity).and_then(|count| count.checked_mul(std::mem::size_of::<O>())).ok_or_else(size_error)?;
    check_buffer_size(offsets)?;
    let mut bytes = 0usize;
    ranges.visit_visible(arrays, |span| {
        if let CellRange::Source { source, start, end } = span {
            let offsets = data[source].buffer::<O>(0);
            let len = interleave_step::byte_span(offsets[start].as_usize(), offsets[end].as_usize()).ok_or_else(size_error)?;
            bytes = bytes.checked_add(len).ok_or_else(size_error)?;
        }
        Ok(())
    })?;
    O::from_usize(bytes).ok_or_else(|| invalid(arrow_schema::ArrowError::OffsetOverflowError(bytes)))?;
    check_buffer_size(bytes)?;
    Ok(Capacities::Binary(capacity, Some(bytes)))
}

fn check_buffer_size(bytes: usize) -> Result<()> {
    let alignment = interleave_step::alignment(arrow_buffer::alloc::ALIGNMENT);
    std::alloc::Layout::from_size_align(bytes, alignment).map_err(|_| size_error())?;
    Ok(())
}

fn visible_cells<'a>(arrays: &'a [&'a dyn Array], cells: Selection<'a>) -> impl Iterator<Item = Cell> + 'a {
    cells.iter().map(move |cell| cell.filter(|&(source, row)| arrays[source].is_valid(row)))
}

fn interleave_list_values<'a, O: OffsetSizeTrait>(lists: impl Iterator<Item = (&'a [O], &'a dyn Array)>, arrays: &[&dyn Array],
    cells: Selection<'_>, padding: Padding) -> Result<(OffsetBuffer<O>, ArrayRef, Option<NullBuffer>)> {
    let (offsets, values): (Vec<_>, Vec<_>) = lists.unzip();
    let mut ranges = CellRanges::new();
    let mut validity = NullBufferBuilder::new(cells.len());
    let mut selected = Vec::with_capacity(interleave_step::offset_count(cells.len()).ok_or_else(size_error)?);
    selected.push(O::usize_as(0));
    for cell in visible_cells(arrays, cells) {
        validity.append(cell.is_some());
        if let Some((source, row)) = cell {
            let start = offsets[source][row].to_usize().ok_or_else(size_error)?;
            let end = offsets[source][row + 1].to_usize().ok_or_else(size_error)?;
            add(&mut ranges, CellRange::Source { source, start, end })?;
        }
        selected.push(O::from_usize(ranges.len()).ok_or_else(size_error)?);
    }
    let values = copy_nested_cells(&values, Selection::Ranges(&ranges), padding)?;
    Ok((OffsetBuffer::new(ScalarBuffer::from(selected)), values, validity.finish()))
}

fn invalid(error: impl Display) -> Anomaly { Anomaly::from_code(crate::errors::COLUMN_SELECTION, error.to_string()) }
fn size_error() -> Anomaly { invalid("Arrow selection exceeds addressable memory") }

#[test]
fn copying_fixed_width_cells_clears_invalid_payloads() {
    use arrow_array::{FixedSizeBinaryArray, Int64Array, cast::AsArray, types::Int64Type};

    let mask = NullBuffer::from(vec![false, true]);
    let binary = FixedSizeBinaryArray::try_new(2, vec![17u8, 18, 19, 20].into(), Some(mask.clone())).unwrap();
    let numbers = Int64Array::try_new(vec![123, 456].into(), Some(mask)).unwrap();

    let binary = copy_selected_cells(&[&binary], &[(0, 0), (0, 1)]).unwrap();
    let numbers = copy_selected_cells(&[&numbers], &[(0, 0), (0, 1)]).unwrap();

    assert!(binary.is_null(0));
    assert_eq!(binary.as_fixed_size_binary().value_data(), [0, 0, 19, 20]);
    assert!(numbers.is_null(0));
    assert_eq!(numbers.as_primitive::<Int64Type>().values().as_ref(), &[0, 456]);
}

#[test]
fn copying_contiguous_flat_cells_owns_the_values() {
    use arrow_array::{Int64Array, cast::AsArray};

    let source = Int64Array::from(vec![None, Some(10), Some(20)]);
    let picks = [(0, 1), (0, 2)];

    let retained = interleave(&[&source], &picks).unwrap();
    let copied = copy_selected_cells(&[&source], &picks).unwrap();

    let original = source.values()[1..].as_ptr();
    assert_eq!(retained.as_primitive::<Int64Type>().values().as_ptr(), original);
    let copied = copied.as_primitive::<Int64Type>();
    assert_eq!(copied.values().as_ref(), &[10, 20]);
    assert_ne!(copied.values().as_ptr(), original);
}

#[test]
fn copying_interval_ranges_accepts_arrow_alignment_and_extends_nulls() {
    use arrow_array::{IntervalDayTimeArray, IntervalMonthDayNanoArray};
    use arrow_buffer::{Buffer, IntervalDayTime, IntervalMonthDayNano, MutableBuffer};

    let day_time = IntervalDayTime::new(3, 7);
    let mut day_time_buffer = MutableBuffer::new(12);
    day_time_buffer.push(0_u32);
    day_time_buffer.push(day_time);
    let day_time_buffer = Buffer::from(day_time_buffer).slice(4);
    assert_eq!(day_time_buffer.as_ptr().align_offset(8), 4);
    let day_time_source = IntervalDayTimeArray::new(day_time_buffer.into(), None);

    let month_day = IntervalMonthDayNano::new(2, 5, 11);
    let mut month_day_buffer = MutableBuffer::new(24);
    month_day_buffer.push(0_u64);
    month_day_buffer.push(month_day);
    let month_day_buffer = Buffer::from(month_day_buffer).slice(8);
    assert_eq!(month_day_buffer.as_ptr().align_offset(16), 8);
    let month_day_source = IntervalMonthDayNanoArray::new(month_day_buffer.into(), None);

    let mut ranges = CellRanges::new();
    add(&mut ranges, CellRange::Source { source: 0, start: 0, end: 1 }).unwrap();
    add(&mut ranges, CellRange::Nulls(1)).unwrap();

    let day_time_copy = copy_flat_ranges(&[&day_time_source], &ranges).unwrap().unwrap();
    let month_day_copy = copy_flat_ranges(&[&month_day_source], &ranges).unwrap().unwrap();
    assert_eq!(day_time_copy.as_ref(), &IntervalDayTimeArray::from(vec![Some(day_time), None]));
    assert_eq!(month_day_copy.as_ref(), &IntervalMonthDayNanoArray::from(vec![Some(month_day), None]));
}

#[test]
fn copying_sliced_lists_rebases_offsets_and_omits_hidden_text() {
    use arrow_array::{ListArray, StringArray, cast::AsArray};

    let children = StringArray::new(OffsetBuffer::new(vec![0, 1, 2, 8, 9, 10, 11, 12].into()),
        b"zaSECRETbhcd".to_vec().into(), Some(NullBuffer::from(vec![true, true, false, true, true, true, true]))).slice(1, 6);
    let list = ListArray::new(Arc::new(Field::new("item", DataType::Utf8, true)),
        OffsetBuffer::new(vec![0, 1, 3, 4, 6, 6].into()), Arc::new(children),
        Some(NullBuffer::from(vec![true, true, false, true, true])));
    let slice = list.slice(1, 4);

    let copied = copy_selected_cells(&[&slice, &list], &[(0, 2), (0, 1), (0, 0), (0, 3), (1, 0), (0, 2)]).unwrap();
    let copied = copied.as_list::<i32>();
    assert_eq!(copied.value_offsets(), &[0, 2, 2, 4, 4, 5, 7]);
    assert!(copied.is_null(1));
    assert!(copied.is_valid(3));
    let values = copied.values().as_string::<i32>();
    assert_eq!(values.iter().collect::<Vec<_>>(), [Some("c"), Some("d"), None, Some("b"), Some("a"), Some("c"), Some("d")]);
    assert_eq!(values.value_data(), b"cdbacd");
}

#[test]
fn copying_sliced_fixed_lists_clears_masked_boolean_bits() {
    use arrow_array::{FixedSizeListArray, cast::AsArray};
    use arrow_buffer::BooleanBuffer;

    let children = BooleanArray::new(BooleanBuffer::from(vec![false, true, true, true, true, true, true]),
        Some(NullBuffer::from(vec![true, true, true, true, false, true, true]))).slice(1, 6);
    let list = FixedSizeListArray::new(Arc::new(Field::new("item", DataType::Boolean, true)), 2, Arc::new(children),
        Some(NullBuffer::from(vec![true, true, false]))).slice(1, 2);

    let copied = copy_selected_cells(&[&list], &[(0, 1), (0, 0), (0, 1)]).unwrap();
    let copied = copied.as_fixed_size_list();
    assert_eq!(copied.nulls().unwrap().iter().collect::<Vec<_>>(), [false, true, false]);
    let values = copied.values().as_boolean();
    assert_eq!(values.iter().collect::<Vec<_>>(), [None, None, Some(true), None, None, None]);
    assert_eq!(values.values().values(), &[0b00000100]);
}

#[test]
fn copying_fixed_list_padding_preserves_the_event_union_leg() {
    use arrow_array::{FixedSizeListArray, Int64Array, NullArray, cast::AsArray};

    let fields = UnionFields::try_new([4, 7], [Field::new("number", DataType::Int64, false), Field::new("null", DataType::Null, true)]).unwrap();
    let children = UnionArray::try_new(fields, vec![4, 4, 4, 7, 4, 4].into(), Some(vec![0, 1, 2, 0, 3, 4].into()),
        vec![Arc::new(Int64Array::from(vec![90, 91, 17, 98, 99])), Arc::new(NullArray::new(1))]).unwrap();
    let list = FixedSizeListArray::new(Arc::new(Field::new("item", children.data_type().clone(), true)), 2, Arc::new(children),
        Some(NullBuffer::from(vec![true, true, false]))).slice(1, 2);
    let picks = [Some((0, 1)), Some((0, 0)), None];

    let events = copy_event_cells(&[&list], &picks).unwrap();
    let defined = copy_nullable_cells(&[&list], &picks).unwrap();

    let events = events.as_fixed_size_list().values().as_union();
    assert_eq!(events.type_ids().as_ref(), &[4, 4, 4, 7, 4, 4]);
    assert_eq!(events.offsets().unwrap().as_ref(), &[0, 1, 2, 0, 3, 4]);
    let numbers = events.child(4).as_primitive::<Int64Type>();
    assert_eq!(numbers.iter().collect::<Vec<_>>(), [None, None, Some(17), None, None]);
    assert_eq!(numbers.values().as_ref(), &[0, 0, 17, 0, 0]);
    let defined = defined.as_fixed_size_list().values().as_union();
    assert_eq!(defined.type_ids().as_ref(), &[7, 7, 4, 7, 7, 7]);
    assert_eq!(defined.offsets().unwrap().as_ref(), &[0, 1, 0, 2, 3, 4]);
}

#[test]
fn copying_sliced_maps_detaches_the_visible_entries_and_rejects_null_keys() {
    use arrow_array::{Int64Array, StringArray, StructArray, cast::AsArray};

    let keys = Int64Array::from(vec![10, 20, 30, 40]);
    let entries = StructArray::new(vec![Field::new("key", DataType::Int64, false), Field::new("value", DataType::Utf8, true)].into(),
        vec![Arc::new(keys.clone()), Arc::new(StringArray::from(vec![Some("a"), Some("hidden"), None, Some("d")]))], None);
    let field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
    let offsets = OffsetBuffer::new(vec![0, 1, 2, 4].into());
    let map = MapArray::new(field, offsets, entries, Some(NullBuffer::from(vec![true, false, true])), true);
    let slice = map.slice(1, 2);

    let copied = copy_selected_cells(&[&slice], &[(0, 0), (0, 1)]).unwrap();
    let copied = copied.as_map();
    assert_eq!(copied.data_type(), map.data_type());
    assert_eq!(copied.value_offsets(), &[0, 0, 2]);
    assert!(copied.is_null(0));
    let copied_keys = copied.keys().as_primitive::<Int64Type>();
    assert_eq!(copied_keys.values().as_ref(), &[30, 40]);
    assert_ne!(copied_keys.values().as_ptr(), keys.values()[2..].as_ptr());
    assert_eq!(copied.values().as_string::<i32>().iter().collect::<Vec<_>>(), [None, Some("d")]);

    let error = check_map_keys(&Int64Array::from(vec![Some(10), None])).unwrap_err();
    assert_eq!(error.code.name, "rtdb/column-selection");
    assert_eq!(error.message.as_deref(), Some("Arrow map keys cannot be null"));
}

#[test]
fn copying_lists_rejects_child_counts_beyond_signed_offsets() {
    use arrow_array::{ListArray, NullArray};

    let values = Arc::new(NullArray::new(i32::MAX as usize));
    let list = ListArray::new(Arc::new(Field::new("item", DataType::Null, true)),
        OffsetBuffer::new(vec![0, i32::MAX].into()), values, None);

    let error = copy_selected_cells(&[&list], &[(0, 0), (0, 0)]).unwrap_err();
    assert_eq!(error.code.name, "rtdb/column-selection");
    assert_eq!(error.message.as_deref(), Some("Arrow selection exceeds addressable memory"));
}

#[test]
fn compact_selection_keeps_sliced_run_end_values_encoded() {
    use arrow_array::{Int16Array, Int64Array};

    let values = RunArray::<Int16Type>::try_new(
        &Int16Array::from(vec![3, 6, 10]), &Int64Array::from(vec![Some(11), None, Some(42)]),
    ).unwrap().slice(2, 7);
    let other = RunArray::<Int16Type>::try_new(&Int16Array::from(vec![2]), &Int64Array::from(vec![7])).unwrap();

    let selected = copy_selected_cells(&[&values, &other], &[(0, 0), (0, 3), (0, 2), (1, 1), (0, 6), (0, 4)]).unwrap();
    let selected = selected.as_any().downcast_ref::<RunArray<Int16Type>>().unwrap();

    assert_eq!(selected.run_ends().values(), &[1, 3, 4, 6]);
    let actual = selected.values().as_any().downcast_ref::<Int64Array>().unwrap().iter().collect::<Vec<_>>();
    assert_eq!(actual, [Some(11), None, Some(7), Some(42)]);
}


#[allow(clippy::indexing_slicing, reason = "Caller validated every `(src, row)` is strictly in bounds when `checked` is true.")]
fn gather_non_null_primitive<T: arrow_array::ArrowPrimitiveType>(
    arrays: &[&dyn Array],
    rows: &[(usize, usize)],
    data_type: &DataType,
    checked: bool,
) -> Option<Result<ArrayRef>> {
    if arrays.len() == 1 {
        let array = arrays[0];
        if array.null_count() != 0 {
            return None;
        }
        let slice = array.as_any().downcast_ref::<arrow_array::PrimitiveArray<T>>()?.values().as_ref();
        if !checked && !rows.iter().all(|&(src, row)| src == 0 && row < slice.len()) {
            return Some(Err(invalid("Row position is outside its source batch")));
        }
        let out: Vec<T::Native> = rows.iter().map(|&(_, row)| slice[row]).collect();
        let built = arrow_array::PrimitiveArray::<T>::new(arrow_buffer::ScalarBuffer::from(out), None)
            .with_data_type(data_type.clone());
        return Some(Ok(Arc::new(built)));
    }
    let mut slices: Vec<&[T::Native]> = Vec::with_capacity(arrays.len());
    for &array in arrays {
        if array.null_count() != 0 {
            return None;
        }
        let arr = array.as_any().downcast_ref::<arrow_array::PrimitiveArray<T>>()?;
        slices.push(arr.values().as_ref());
    }
    if !checked && !rows.iter().all(|&(src, row)| slices.get(src).is_some_and(|s| row < s.len())) {
        return Some(Err(invalid("Row position is outside its source batch")));
    }
    let out: Vec<T::Native> = rows.iter().map(|&(src, row)| slices[src][row]).collect();
    let built = arrow_array::PrimitiveArray::<T>::new(arrow_buffer::ScalarBuffer::from(out), None)
        .with_data_type(data_type.clone());
    Some(Ok(Arc::new(built)))
}

#[allow(clippy::indexing_slicing, reason = "Caller validated every `(src, row)` is strictly in bounds when `checked` is true.")]
fn interleave_scalars_inner(arrays: &[&dyn Array], rows: &[(usize, usize)], checked: bool) -> Result<ArrayRef> {
    use arrow_array::types::{
        Date32Type, Date64Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Int8Type,
        TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
        TimestampSecondType, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
    };
    use arrow_schema::TimeUnit;

    if let Some(&first) = arrays.first() {
        let ty = first.data_type();
        if arrays.len() == 1
            && *ty == DataType::Utf8
            && first.null_count() == 0
            && first.len() <= u32::MAX as usize
        {
            let len = first.len();
            if !checked && !rows.iter().all(|&(src, row)| src == 0 && row < len) {
                return Err(invalid("Row position is outside its source batch"));
            }
            let indices = arrow_array::UInt32Array::from(
                rows.iter().map(|&(_, row)| row as u32).collect::<Vec<_>>(),
            );
            return arrow_select::take::take(first, &indices, None).map_err(invalid);
        }
        let fast = match ty {
            DataType::Int64 => gather_non_null_primitive::<Int64Type>(arrays, rows, ty, checked),
            DataType::Int32 => gather_non_null_primitive::<Int32Type>(arrays, rows, ty, checked),
            DataType::Int16 => gather_non_null_primitive::<Int16Type>(arrays, rows, ty, checked),
            DataType::Int8 => gather_non_null_primitive::<Int8Type>(arrays, rows, ty, checked),
            DataType::UInt64 => gather_non_null_primitive::<UInt64Type>(arrays, rows, ty, checked),
            DataType::UInt32 => gather_non_null_primitive::<UInt32Type>(arrays, rows, ty, checked),
            DataType::UInt16 => gather_non_null_primitive::<UInt16Type>(arrays, rows, ty, checked),
            DataType::UInt8 => gather_non_null_primitive::<UInt8Type>(arrays, rows, ty, checked),
            DataType::Float64 => gather_non_null_primitive::<Float64Type>(arrays, rows, ty, checked),
            DataType::Float32 => gather_non_null_primitive::<Float32Type>(arrays, rows, ty, checked),
            DataType::Date32 => gather_non_null_primitive::<Date32Type>(arrays, rows, ty, checked),
            DataType::Date64 => gather_non_null_primitive::<Date64Type>(arrays, rows, ty, checked),
            DataType::Timestamp(TimeUnit::Second, _) => gather_non_null_primitive::<TimestampSecondType>(arrays, rows, ty, checked),
            DataType::Timestamp(TimeUnit::Millisecond, _) => gather_non_null_primitive::<TimestampMillisecondType>(arrays, rows, ty, checked),
            DataType::Timestamp(TimeUnit::Microsecond, _) => gather_non_null_primitive::<TimestampMicrosecondType>(arrays, rows, ty, checked),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => gather_non_null_primitive::<TimestampNanosecondType>(arrays, rows, ty, checked),
            _ => None,
        };
        if let Some(result) = fast {
            return result;
        }
    }
    arrow_select::interleave::interleave(arrays, rows)
        .map_err(|error| invalid(error))
}

/// Fast non-null typed primitive and UTF-8 gather avoiding generic `arrow_select::interleave` dispatch
/// and double-indirection on single-source gathers; falls back to `arrow_select::interleave`.
pub(crate) fn interleave_scalars_fast(arrays: &[&dyn Array], rows: &[(usize, usize)]) -> Result<ArrayRef> {
    interleave_scalars_inner(arrays, rows, false)
}

/// Same as [`interleave_scalars_fast`] when the caller has already verified every `(source, row)` is in bounds.
pub(crate) fn interleave_scalars_trusted(arrays: &[&dyn Array], rows: &[(usize, usize)]) -> Result<ArrayRef> {
    interleave_scalars_inner(arrays, rows, true)
}

#[cfg(test)]
mod fast_gather_tests {
    use super::*;

    #[test]
    fn interleave_scalars_fast_handles_single_multi_timestamp_and_nullable_fallback() {
        use arrow_array::{Int64Array, TimestampMicrosecondArray};
        let a = Int64Array::from(vec![10, 20, 30]);
        let b = Int64Array::from(vec![100, 200]);
        let single = interleave_scalars_fast(&[&a], &[(0, 2), (0, 0), (0, 2)]).unwrap();
        assert_eq!(single.as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[30, 10, 30]);

        let multi = interleave_scalars_fast(&[&a, &b], &[(1, 1), (0, 1), (1, 0)]).unwrap();
        assert_eq!(multi.as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[200, 20, 100]);

        let ts = TimestampMicrosecondArray::from(vec![1, 2, 3]).with_timezone("UTC");
        let ts_out = interleave_scalars_fast(&[&ts], &[(0, 2), (0, 0)]).unwrap();
        assert_eq!(ts_out.data_type(), ts.data_type());
        assert_eq!(ts_out.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().values().as_ref(), &[3, 1]);

        let with_null = Int64Array::from(vec![Some(5), None, Some(7)]);
        let null_out = interleave_scalars_fast(&[&with_null], &[(0, 1), (0, 2)]).unwrap();
        let arr = null_out.as_any().downcast_ref::<Int64Array>().unwrap();
        assert!(arr.is_null(0));
        assert_eq!(arr.value(1), 7);
    }
}
