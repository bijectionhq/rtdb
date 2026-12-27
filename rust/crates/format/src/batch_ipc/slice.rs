#[path = "slice_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod slice_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod slice_w45_step;
use slice_w45_step::starts_at_zero;

use std::{mem::{size_of, size_of_val}, ops::Range, sync::Arc};

use arrow_array::{Array, ArrayRef, make_array};
use arrow_buffer::{ArrowNativeType, BooleanBuffer, Buffer, NullBuffer};
use arrow_data::{ArrayData, ArrayDataBuilder, BufferSpec, layout};
use arrow_schema::{DataType, Field, UnionFields, UnionMode};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};

use super::IPC_ALIGNMENT;
use rtdb_ipc::slice_rules::{LEG_TABLES, cleaned_last_byte, leg_spans, moved_offset, partial_bitmap_span};
use rtdb_columnar::{nested_layout, run_ends_within, runs_of_rows};

pub(super) fn prepare(array: &dyn Array, field: &Field, rows: Range<usize>, memory: &Arc<MemoryBudget>)
    -> Option<(ArrayRef, Arc<MemoryReservation>, usize)> {
    if array.data_type() != field.data_type() { return None; }
    let mut reservation = memory.reserve(slice_step::scratch(field.size())?).ok()?;
    let work = Arc::get_mut(&mut reservation)?;
    let data = slice(&array.to_data(), rows, work, 0)?;
    let body = ipc_body_bytes(&data)?;
    Some((make_array(data), reservation, body))
}

fn slice(data: &ArrayData, rows: Range<usize>, work: &mut MemoryReservation, depth: usize) -> Option<ArrayData> {
    if !slice_step::allowed(rows.start, rows.end, data.len(), depth) { return None; }
    if !nested_layout(data.data_type()) { return scalar(data, rows, work); }
    let nulls = nested_nulls(data, rows.clone(), work)?;
    let builder = ArrayDataBuilder::new(data.data_type().clone()).len(rows.len()).nulls(nulls.clone());
    let depth = depth + 1;
    match data.data_type() {
        DataType::List(_) | DataType::Map(_, _) => list(data, rows, nulls.as_ref(), builder, work, depth),
        DataType::Struct(_) => structure(data, rows, nulls.as_ref(), builder, work, depth),
        DataType::FixedSizeList(field, width) => {
            fixed_list(data, rows, nulls.as_ref(), (*width, field.is_nullable()), builder, work, depth)
        }
        DataType::Union(fields, UnionMode::Dense) => dense_union(data, fields, rows, builder, work, depth),
        DataType::RunEndEncoded(ends, _) => encoded(data, ends, rows, builder, work, depth),
        _ => None,
    }
}

fn nested_nulls(data: &ArrayData, rows: Range<usize>, work: &mut MemoryReservation) -> Option<Option<NullBuffer>> {
    let nulls = data.nulls().map(|nulls| nulls.slice(rows.start, rows.len())).filter(|nulls| nulls.null_count() > 0);
    match nulls {
        Some(nulls) => Some(Some(trim_null_padding(&nulls, work)?.unwrap_or(nulls))),
        None => Some(None),
    }
}

fn list(data: &ArrayData, rows: Range<usize>, nulls: Option<&NullBuffer>, builder: ArrayDataBuilder,
    work: &mut MemoryReservation, depth: usize) -> Option<ArrayData> {
    let offsets = data.buffer::<i32>(0).get(rows.start..=rows.end)?;
    if nulls.is_some_and(|nulls| nulls.iter().zip(offsets.windows(2))
        .any(|(valid, pair)| !slice_step::clean_list(valid, pair[0], pair[1]))) {
        return None;
    }
    let selected = slice_step::list_range(offsets)?;
    let child = slice(data.child_data().first()?, selected.clone(), work, depth)?;
    if matches!(data.data_type(), DataType::Map(_, _)) {
        let keys = child.child_data().first()?;
        let unsupported = matches!(keys.data_type(), DataType::Null | DataType::Union(_, _) | DataType::RunEndEncoded(_, _));
        if !slice_step::map_keys(keys.null_count(), unsupported) { return None; }
    }
    let offsets = list_offsets(data, rows.start, offsets, selected.start, work)?;
    build_child(builder.add_buffer(offsets), child)
}

fn list_offsets(data: &ArrayData, row: usize, offsets: &[i32], start: usize, work: &mut MemoryReservation) -> Option<Buffer> {
    if start == 0 {
        return Some(data.buffers().first()?.slice_with_length((data.offset() + row) * size_of::<i32>(), size_of_val(offsets)));
    }
    reserve(work, size_of_val(offsets))?;
    let moved = offsets.iter().map(|offset| i32::try_from(moved_offset(usize::try_from(*offset).ok()?, start, 0)?).ok());
    Some(Buffer::from_vec(moved.collect::<Option<Vec<i32>>>()?))
}

fn build_child(builder: ArrayDataBuilder, child: ArrayData) -> Option<ArrayData> {
    builder.add_child_data(child).build().ok()
}

fn structure(data: &ArrayData, rows: Range<usize>, nulls: Option<&NullBuffer>, builder: ArrayDataBuilder,
    work: &mut MemoryReservation, depth: usize) -> Option<ArrayData> {
    let mut children = Vec::with_capacity(data.child_data().len());
    for child in data.child_data() {
        if nulls.is_some_and(|nulls| nulls.iter().zip(rows.clone()).any(|(valid, row)| !valid && !is_padding(child, row))) {
            return None;
        }
        children.push(slice(child, rows.clone(), work, depth)?);
    }
    builder.child_data(children).build().ok()
}

fn fixed_padding(nulls: Option<&NullBuffer>, child: &ArrayData, rows: Range<usize>, width: usize) -> bool {
    width == 0 || nulls.is_none_or(|nulls| {
        nulls.iter().zip(rows.step_by(width)).all(|(valid, row)| {
            valid || (row..row + width).all(|index| is_padding(child, index))
        })
    })
}

fn fixed_list(data: &ArrayData, rows: Range<usize>, nulls: Option<&NullBuffer>, layout: (i32, bool),
    builder: ArrayDataBuilder, work: &mut MemoryReservation, depth: usize) -> Option<ArrayData> {
    let (width, nullable) = layout;
    let width = usize::try_from(width).ok()?;
    let selected = slice_step::fixed_range(data.offset(), rows.start, rows.len(), width)?;
    let child = data.child_data().first()?;
    if !fixed_padding(nulls, child, selected.clone(), width) { return None; }
    let child = slice(child, selected, work, depth)?;
    let retained = work.bytes();
    if slice_step::copy_validity(nulls.is_some(), nullable) {
        reserve(work, aligned(slice_step::bitmap_bytes(child.len()))?)?;
    }
    let result = build_child(builder, child);
    work.settle_to(retained).ok()?;
    result
}

fn encoded(data: &ArrayData, ends: &Field, rows: Range<usize>, builder: ArrayDataBuilder,
    work: &mut MemoryReservation, depth: usize) -> Option<ArrayData> {
    match ends.data_type() {
        DataType::Int16 => run_ends::<i16>(data, rows, builder, work, depth),
        DataType::Int32 => run_ends::<i32>(data, rows, builder, work, depth),
        DataType::Int64 => run_ends::<i64>(data, rows, builder, work, depth),
        _ => None,
    }
}

fn dense_union(data: &ArrayData, fields: &UnionFields, rows: Range<usize>, builder: ArrayDataBuilder,
    work: &mut MemoryReservation, depth: usize) -> Option<ArrayData> {
    let tags = data.buffer::<i8>(0).get(rows.clone())?;
    let offsets = data.buffer::<i32>(1).get(rows.clone())?;
    // Arrow IPC 58.4.1 writes dense union buffers as supplied, including when a list encloses the union (#242).
    reserve(work, LEG_TABLES)?;
    let (starts, ends) = leg_spans(tags, offsets)?;
    let children = union_legs(data, fields, &starts, &ends, work, depth)?;
    let start = data.offset() + rows.start;
    let [tag_values, offset_values, ..] = data.buffers() else { return None };
    let tags_buffer = tag_values.slice_with_length(start, rows.len());
    let offsets_buffer = union_offsets(offset_values, start, tags, offsets, &starts, work)?;
    build_union(builder.add_buffer(tags_buffer).add_buffer(offsets_buffer).child_data(children), fields, work)
}

/// The rows of each leg that the slice names.
fn union_legs(data: &ArrayData, fields: &UnionFields, starts: &[usize], ends: &[usize],
    work: &mut MemoryReservation, depth: usize) -> Option<Vec<ArrayData>> {
    fields.iter().zip(data.child_data()).map(|((tag, _), child)| {
        let tag = usize::try_from(tag).ok()?;
        slice(child, *starts.get(tag)?..*ends.get(tag)?, work, depth)
    }).collect()
}

/// The offsets of the slice, borrowed where no leg moves.
fn union_offsets(values: &Buffer, start: usize, tags: &[i8], offsets: &[i32], starts: &[usize],
    work: &mut MemoryReservation) -> Option<Buffer> {
    if starts_at_zero(starts) {
        return Some(values.slice_with_length(start * size_of::<i32>(), size_of_val(offsets)));
    }
    reserve(work, size_of_val(offsets))?;
    let moved = tags.iter().zip(offsets).map(|(&tag, &offset)| {
        i32::try_from(moved_offset(usize::try_from(offset).ok()?, *starts.get(tag as usize)?, 0)?).ok()
    });
    Some(Buffer::from_vec(moved.collect::<Option<Vec<i32>>>()?))
}

/// Builds the union under the charge of the tables that Arrow keeps for its legs, and gives back what only the build takes.
fn build_union(builder: ArrayDataBuilder, fields: &UnionFields, work: &mut MemoryReservation) -> Option<ArrayData> {
    let id_slots = fields.iter().map(|(tag, _)| tag as usize + 1).max().unwrap_or(1);
    reserve(work, id_slots * size_of::<Option<ArrayRef>>())?;
    let retained = work.bytes().checked_sub(LEG_TABLES)?;
    reserve(work, 128 * size_of::<Option<usize>>())?;
    let result = builder.build();
    work.settle_to(retained).ok()?;
    result.ok()
}

fn run_ends<T: ArrowNativeType + Ord>(data: &ArrayData, rows: Range<usize>, builder: ArrayDataBuilder,
    work: &mut MemoryReservation, depth: usize) -> Option<ArrayData> {
    let [ends, values] = data.child_data() else { return None; };
    let run_ends = ends.buffer::<T>(0).get(..ends.len())?;
    let start = data.offset().checked_add(rows.start)?;
    let end = data.offset().checked_add(rows.end)?;
    let physical = runs_of_rows(run_ends, start, end, |run_end| run_end.as_usize())?;
    let selected = run_ends.get(physical.clone())?;
    let child = slice(values, physical.clone(), work, depth)?;
    let ends = if slice_step::reuse_ends(start, end, selected.last().map(|value| value.as_usize())) {
        ends.slice(physical.start, physical.len())
    } else {
        reserve(work, size_of_val(selected))?;
        let rebased = run_ends_within(selected, start, end, |run_end| run_end.as_usize(), T::from_usize)?;
        ArrayDataBuilder::new(ends.data_type().clone()).len(rebased.len()).add_buffer(Buffer::from_vec(rebased)).build().ok()?
    };
    builder.child_data(vec![ends, child]).build().ok()
}

fn is_padding(data: &ArrayData, row: usize) -> bool {
    match data.data_type() {
        DataType::Null => true,
        DataType::Union(fields, UnionMode::Dense) => fields.iter().find(|(_, field)| field.data_type() == &DataType::Null)
            .is_some_and(|(tag, _)| data.buffer::<i8>(0).get(row) == Some(&tag)),
        _ => data.is_null(row),
    }
}

fn scalar(data: &ArrayData, rows: Range<usize>, work: &mut MemoryReservation) -> Option<ArrayData> {
    let sliced = data.slice(rows.start, rows.len());
    if !scalar_padding(&sliced) { return None; }
    rebuild_scalar(sliced, work)
}

fn clean(sliced: &ArrayData, is_empty: impl Fn(usize) -> bool) -> bool {
    sliced.nulls().is_none_or(|nulls| nulls.null_count() == 0 || nulls.iter().enumerate().all(|(row, valid)| valid || is_empty(row)))
}

fn empty_value<T: ArrowNativeType + PartialEq>(sliced: &ArrayData) -> bool {
    let offsets = sliced.buffer::<T>(0);
    clean(sliced, |row| offsets.get(row).zip(offsets.get(row + 1)).is_some_and(|(start, end)| start == end))
}

fn scalar_padding(sliced: &ArrayData) -> bool {
    match sliced.data_type() {
        DataType::Null => true,
        DataType::Boolean => clean(sliced, |row| {
            sliced.buffers().first().is_some_and(|bits| slice_step::clear_bit(bits.as_slice(), sliced.offset(), row))
        }),
        DataType::Utf8 | DataType::Binary => empty_value::<i32>(sliced),
        DataType::LargeUtf8 | DataType::LargeBinary => empty_value::<i64>(sliced),
        DataType::FixedSizeBinary(width) => clean(sliced, |row| empty_slot(sliced, row, *width as usize)),
        ty => ty.primitive_width().is_some_and(|width| clean(sliced, |row| empty_slot(sliced, row, width))),
    }
}

fn rebuild_scalar(sliced: ArrayData, work: &mut MemoryReservation) -> Option<ArrayData> {
    let cleaned_nulls = match sliced.nulls().filter(|nulls| nulls.null_count() != 0) {
        Some(nulls) => trim_null_padding(nulls, work)?,
        None => None,
    };
    if sliced.data_type() == &DataType::Boolean
        && let Some(buffer) = trim_bitmap_padding(sliced.buffers().first()?, sliced.offset(), sliced.len(), work)? {
        return ArrayDataBuilder::new(DataType::Boolean).len(sliced.len())
            .nulls(cleaned_nulls.or_else(|| sliced.nulls().cloned())).add_buffer(buffer).build().ok();
    }
    restore_nulls(sliced, cleaned_nulls)
}

fn restore_nulls(sliced: ArrayData, cleaned_nulls: Option<NullBuffer>) -> Option<ArrayData> {
    match cleaned_nulls {
        Some(nulls) => sliced.into_builder().nulls(Some(nulls)).build().ok(),
        None => Some(sliced),
    }
}

fn empty_slot(data: &ArrayData, row: usize, width: usize) -> bool {
    data.buffers().first().and_then(|bytes| bytes.get(slice_step::fixed_range(data.offset(), row, 1, width)?))
        .is_some_and(super::frames::is_zero)
}

fn reserve(work: &mut MemoryReservation, bytes: usize) -> Option<()> {
    work.extend(bytes).ok()
}

fn trim_null_padding(nulls: &NullBuffer, work: &mut MemoryReservation) -> Option<Option<NullBuffer>> {
    Some(trim_bitmap_padding(nulls.buffer(), nulls.offset(), nulls.len(), work)?
        .map(|buffer| NullBuffer::new(BooleanBuffer::new(buffer, 0, nulls.len()))))
}

fn trim_bitmap_padding(buffer: &Buffer, offset: usize, len: usize, work: &mut MemoryReservation) -> Option<Option<Buffer>> {
    // Arrow IPC 58.4.1 writes the whole last byte when a bitmap starts on a byte boundary.
    let Some((first, last)) = partial_bitmap_span(offset, len) else { return Some(None) };
    let bytes = buffer.as_slice().get(first..=last)?;
    let Some(last) = cleaned_last_byte(*bytes.last()?, len) else { return Some(None) };
    reserve(work, bytes.len())?;
    let mut cleaned = bytes.to_vec();
    *cleaned.last_mut()? = last;
    Some(Some(Buffer::from_vec(cleaned)))
}

fn aligned(bytes: usize) -> Option<usize> {
    slice_step::aligned_bytes(bytes, IPC_ALIGNMENT - 1)
}

fn variable_bytes<T: ArrowNativeType>(data: &ArrayData) -> Option<usize> {
    if data.is_empty() { return Some(0); }
    let offsets = data.buffer::<T>(0);
    slice_step::payload_bytes(offsets.first()?.as_usize(), offsets.get(data.len())?.as_usize())
}

fn buffer_length(data: &ArrayData, spec: BufferSpec, bitmap: usize) -> Option<usize> {
    let ty = data.data_type();
    match spec {
        BufferSpec::FixedWidth { byte_width, .. } => {
            let offsets = matches!(ty, DataType::List(_) | DataType::Map(_, _) | DataType::Binary | DataType::Utf8 | DataType::LargeBinary | DataType::LargeUtf8);
            slice_step::buffer_bytes(slice_step::offset_count(data.len(), offsets)?, byte_width)
        }
        BufferSpec::VariableWidth if matches!(ty, DataType::LargeBinary | DataType::LargeUtf8) => variable_bytes::<i64>(data),
        BufferSpec::VariableWidth => variable_bytes::<i32>(data),
        BufferSpec::BitMap => Some(bitmap),
        BufferSpec::AlwaysNull => Some(0),
    }
}

fn ipc_body_bytes(data: &ArrayData) -> Option<usize> {
    let bitmap = slice_step::bitmap_bytes(data.len());
    let mut bytes = if data.null_count() > 0 { aligned(bitmap)? } else { 0 };
    for spec in layout(data.data_type()).buffers {
        bytes = slice_step::body_with(bytes, aligned(buffer_length(data, spec, bitmap)?)?)?;
    }
    for child in data.child_data() {
        bytes = slice_step::body_with(bytes, ipc_body_bytes(child)?)?;
    }
    Some(bytes)
}

#[cfg(test)]
mod tests {
    use std::{ops::Range, sync::Arc};
    use arrow_array::{Array, ArrayRef, FixedSizeListArray, Int16Array, Int64Array, ListArray, MapArray, NullArray, RecordBatch, RunArray, StringArray, StructArray, UnionArray, types::Int16Type};
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use rtdb_arrow_ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteOptions};
    use arrow_schema::{DataType, Field, Schema, UnionFields};
    use rtdb_columnar::copy_selected_cells;
    use rtdb_budget::memory::{MemoryBudget, MemoryReservation};

    use super::{prepare, slice_step};

    #[test]
    fn child_ranges_preserve_offsets_empty_selections_and_exact_ends() {
        assert_eq!(slice_step::list_range(&[3, 5, 9]), Some(3..9));
        assert_eq!(slice_step::list_range(&[7]), Some(7..7));
        assert_eq!(slice_step::list_range(&[]), None);
        assert_eq!(slice_step::list_range(&[-1, 0]), None);
        assert_eq!(slice_step::list_range(&[4, 3]), None);
        assert_eq!(slice_step::fixed_range(2, 1, 3, 4), Some(12..24));
        assert_eq!(slice_step::fixed_range(2, 1, 3, 0), Some(0..0));
        assert_eq!(slice_step::fixed_range(usize::MAX, 1, 0, 0), None);
        assert_eq!(slice_step::fixed_range(usize::MAX, 0, 0, 2), None);
        assert_eq!(slice_step::fixed_range(0, 0, usize::MAX, 2), None);
        assert_eq!(slice_step::fixed_range(usize::MAX, 0, 1, 1), None);
    }

    #[test]
    fn boolean_padding_checks_the_selected_bit_across_byte_boundaries() {
        let bytes = [0x80, 0x02];
        assert!(!slice_step::clear_bit(&bytes, 7, 0));
        assert!(slice_step::clear_bit(&bytes, 7, 1));
        assert!(!slice_step::clear_bit(&bytes, 7, 2));
        assert!(!slice_step::clear_bit(&bytes, 7, 9));
        assert!(!slice_step::clear_bit(&bytes, usize::MAX, 1));
    }

    fn compare_with_gather(source: &dyn Array, rows: Range<usize>) -> (ArrayRef, Arc<MemoryReservation>) {
        let memory = MemoryBudget::new(1 << 20);
        let field = Field::new("nested", source.data_type().clone(), source.is_nullable());
        let (borrowed, scratch, body) = prepare(source, &field, rows.clone(), &memory).unwrap();
        let picks = rows.map(|row| (0, row)).collect::<Vec<_>>();
        let gathered = copy_selected_cells(&[source], &picks).unwrap();
        assert_eq!(borrowed.as_ref(), gathered.as_ref());

        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![Arc::clone(&borrowed)]).unwrap();
        let (_, encoded) = IpcDataGenerator::default().encode(&batch, &mut DictionaryTracker::new(false),
            &IpcWriteOptions::default(), &mut Default::default()).unwrap();
        assert_eq!(body, encoded.arrow_data.len());
        (borrowed, scratch)
    }

    #[test]
    fn list_slices_rebase_dense_legs_and_keep_the_selected_tag_and_value_buffers() {
        let numbers = Int64Array::from(vec![90, 10, 42]);
        let fields = UnionFields::try_new([4, 7, 9], [Field::new("number", DataType::Int64, false),
            Field::new("null", DataType::Null, true), Field::new("text", DataType::Utf8, false)]).unwrap();
        let union = UnionArray::try_new(fields, vec![4, 9, 4, 7, 4].into(), Some(vec![0, 0, 1, 0, 2].into()),
            vec![Arc::new(numbers.clone()), Arc::new(NullArray::new(1)), Arc::new(StringArray::from(vec!["unselected"]))]).unwrap();
        let field = Arc::new(Field::new("item", union.data_type().clone(), true));
        let list = ListArray::new(field, OffsetBuffer::new(vec![0, 2, 4, 4, 4, 5].into()), Arc::new(union.clone()),
            Some(NullBuffer::from(vec![true, true, false, true, true])));

        let (borrowed, _scratch) = compare_with_gather(&list, 1..4);
        let borrowed = borrowed.as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(borrowed.value_offsets(), &[0, 2, 2, 2]);
        assert!(borrowed.is_null(1));
        assert!(borrowed.is_valid(2));
        let values = borrowed.values().as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(values.type_ids().as_ptr(), union.type_ids()[2..].as_ptr());
        assert_eq!(values.offsets().unwrap().as_ref(), &[0, 0]);
        assert!(values.child(9).is_empty());
        let numbers_out = values.child(4).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(numbers_out.values().as_ptr(), numbers.values()[1..].as_ptr());
    }

    #[test]
    fn sliced_struct_keeps_map_entries_and_fixed_list_run_values() {
        let keys = Int64Array::from(vec![10, 20, 30, 40]);
        let entries = StructArray::from(vec![
            (Arc::new(Field::new("key", DataType::Int64, false)), Arc::new(keys.clone()) as ArrayRef),
            (Arc::new(Field::new("value", DataType::Utf8, true)), Arc::new(StringArray::from(vec![Some("a"), None, Some("c"), Some("d")])) as ArrayRef),
        ]);
        let map = MapArray::new(Arc::new(Field::new("entries", entries.data_type().clone(), false)),
            OffsetBuffer::new(vec![0, 1, 2, 2, 4].into()), entries,
            Some(NullBuffer::from(vec![true, true, false, true])), true);
        let values = Int64Array::from(vec![Some(11), None, Some(42)]);
        let runs = RunArray::<Int16Type>::try_new(&Int16Array::from(vec![3, 5, 8]), &values).unwrap();
        let fixed = FixedSizeListArray::new(Arc::new(Field::new("item", runs.data_type().clone(), true)), 2, Arc::new(runs), None);
        let source = StructArray::from(vec![
            (Arc::new(Field::new("map", map.data_type().clone(), true)), Arc::new(map) as ArrayRef),
            (Arc::new(Field::new("fixed", fixed.data_type().clone(), false)), Arc::new(fixed) as ArrayRef),
        ]);

        let (borrowed, _scratch) = compare_with_gather(&source.slice(1, 3), 0..2);
        let borrowed = borrowed.as_any().downcast_ref::<StructArray>().unwrap();
        let map = borrowed.column(0).as_any().downcast_ref::<MapArray>().unwrap();
        assert_eq!(map.value_offsets(), &[0, 1, 1]);
        assert!(map.is_null(1));
        let keys_out = map.keys().as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(keys_out.values().as_ptr(), keys.values()[1..].as_ptr());
        let fixed = borrowed.column(1).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
        let runs = fixed.values().as_any().downcast_ref::<RunArray<Int16Type>>().unwrap();
        assert_eq!(runs.run_ends().values(), &[1, 3, 4]);
        let values_out = runs.values().as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(values_out.values().as_ptr(), values.values().as_ptr());
    }
}
