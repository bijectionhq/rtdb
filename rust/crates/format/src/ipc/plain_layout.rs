//! The plain Arrow layouts XTDB writes, for the layouts it never does: dictionaries, views, list views and run-end encoding.
//! A stream RTDB writes carries the same values in the plain layout, so a log record holding one stays XTDB-readable.

use std::{collections::{HashMap, hash_map::Entry}, sync::Arc};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int16Type, Int32Type, Int64Type, RunEndIndexType};
use arrow_array::{
    Array, ArrayRef, BinaryArray, GenericListViewArray, ListArray, OffsetSizeTrait, RecordBatch, RecordBatchOptions,
    RunArray, StringArray, UInt64Array, UnionArray, make_array, new_empty_array, new_null_array,
};
use arrow_buffer::{ArrowNativeType, OffsetBuffer};
use arrow_data::layout;
use arrow_schema::{DataType, Field, FieldRef, Schema, UnionFields, UnionMode};
use rtdb_columnar::{copy_nullable_cells, copy_selected_cells};
use rtdb_value::error::Result;

use super::{allocation_add, invalid};

/// Whether `data_type` holds a layout only at its leaves and in nesting XTDB writes.
pub(super) fn is_plain(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(..) | DataType::Utf8View | DataType::BinaryView | DataType::RunEndEncoded(..)
        | DataType::ListView(_) | DataType::LargeListView(_) => false,
        DataType::List(child) | DataType::LargeList(child) | DataType::FixedSizeList(child, _) | DataType::Map(child, _) => {
            is_plain(child.data_type())
        }
        DataType::Struct(fields) => fields.iter().all(|child| is_plain(child.data_type())),
        DataType::Union(fields, _) => fields.iter().all(|(_, child)| is_plain(child.data_type())),
        _ => true,
    }
}

fn contains_run_ends(data_type: &DataType) -> bool {
    match data_type {
        DataType::RunEndEncoded(..) => true,
        DataType::Dictionary(_, values) => contains_run_ends(values),
        DataType::List(child) | DataType::LargeList(child) | DataType::FixedSizeList(child, _) | DataType::Map(child, _)
        | DataType::ListView(child) | DataType::LargeListView(child) => contains_run_ends(child.data_type()),
        DataType::Struct(fields) => fields.iter().any(|field| contains_run_ends(field.data_type())),
        DataType::Union(fields, _) => fields.iter().any(|(_, field)| contains_run_ends(field.data_type())),
        _ => false,
    }
}

pub(super) fn plain_schema(schema: &Schema) -> Schema {
    let fields = schema.fields().iter().map(|field| plain_field(field, true)).collect::<Vec<_>>();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

/// `page` in `schema`'s plain layout; `schema` is the plain form of the page's own schema.
pub(super) fn plain_page(schema: &Arc<Schema>, page: &RecordBatch) -> Result<RecordBatch> {
    let columns = page.columns().iter().map(plain_array).collect::<Result<Vec<_>>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(page.num_rows()));
    RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options).map_err(invalid)
}

fn plain_field(field: &Field, top_level: bool) -> Field {
    match field.data_type() {
        // A run-end field is never null itself, and its values field carries the nulls and the value metadata (decimal scales).
        DataType::RunEndEncoded(_, values) => plain_field(values, false).with_name(field.name()).with_nullable(field.is_nullable() || values.is_nullable()),
        DataType::Dictionary(_, value) => {
            let DataType::RunEndEncoded(_, values) = value.as_ref() else {
                return field.clone().with_data_type(plain_dictionary_type(value)).with_nullable(top_level || field.is_nullable());
            };
            let values = plain_field(values, false);
            let mut metadata = field.metadata().clone();
            metadata.extend(values.metadata().clone());
            field.clone()
                .with_data_type(plain_dictionary_type(value))
                .with_nullable(field.is_nullable() || (top_level && values.is_nullable()))
                .with_metadata(metadata)
        }
        data_type => field.clone().with_data_type(plain_type(data_type)),
    }
}

fn plain_child(field: &FieldRef) -> FieldRef { Arc::new(plain_field(field, false)) }

fn plain_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Dictionary(_, values) => plain_dictionary_type(values),
        DataType::Utf8View => DataType::Utf8,
        DataType::BinaryView => DataType::Binary,
        DataType::RunEndEncoded(_, values) => plain_type(values.data_type()),
        DataType::List(child) | DataType::ListView(child) | DataType::LargeListView(child) => DataType::List(plain_child(child)),
        DataType::LargeList(child) => DataType::LargeList(plain_child(child)),
        DataType::FixedSizeList(child, width) => DataType::FixedSizeList(plain_child(child), *width),
        DataType::Map(entries, sorted) => DataType::Map(plain_child(entries), *sorted),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(plain_child).collect()),
        DataType::Union(fields, mode) => {
            DataType::Union(fields.iter().map(|(id, child)| (id, plain_child(child))).collect::<UnionFields>(), *mode)
        }
        other => other.clone(),
    }
}

fn plain_dictionary_type(values: &DataType) -> DataType {
    match values {
        DataType::RunEndEncoded(_, field) => plain_dictionary_type(field.data_type()),
        DataType::Union(fields, mode) => {
            let fields = dictionary_union_fields(fields);
            DataType::Union(fields.iter().map(|(id, child)| (id, plain_child(child))).collect(), *mode)
        }
        _ => plain_type(values),
    }
}

fn nullable_union_leg(fields: &UnionFields) -> Option<(i8, &FieldRef)> {
    fields.iter().find(|(_, field)| field.data_type() == &DataType::Null && field.is_nullable())
        .or_else(|| fields.iter().find(|(_, field)| field.is_nullable() && typed_union_leg_can_hold_null(field.data_type())))
}

fn typed_union_leg_can_hold_null(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(_, values) => dictionary_values_can_hold_null(values),
        _ => layout(data_type).can_contain_null_mask,
    }
}

fn dictionary_values_can_hold_null(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(_, values) => dictionary_values_can_hold_null(values),
        DataType::RunEndEncoded(_, values) => dictionary_values_can_hold_null(values.data_type()),
        DataType::Union(fields, _) => fields.len() <= i8::MAX as usize || fields.iter().any(|(_, field)| {
            (field.data_type() == &DataType::Null && field.is_nullable()) || typed_union_leg_can_hold_null(field.data_type())
        }),
        _ => true,
    }
}

fn dictionary_union_fields(fields: &UnionFields) -> UnionFields {
    if nullable_union_leg(fields).is_some() { return fields.clone(); }
    if let Some((nullable_id, _)) = fields.iter().find(|(_, field)| typed_union_leg_can_hold_null(field.data_type())) {
        return fields.iter().map(|(id, field)| {
            let field = if id == nullable_id { Arc::new(field.as_ref().clone().with_nullable(true)) } else { Arc::clone(field) };
            (id, field)
        }).collect();
    }
    let Some(id) = (0..=i8::MAX).find(|id| fields.find_by_type_id(*id).is_none()) else { return fields.clone(); };
    let name = std::iter::once("null".to_owned()).chain((1..).map(|suffix| format!("null_{suffix}")))
        .find(|name| fields.iter().all(|(_, field)| field.name() != name))
        .expect("a union with finitely many children has an unused field name");
    fields.iter().map(|(id, field)| (id, Arc::clone(field)))
        .chain([(id, Arc::new(Field::new(name, DataType::Null, true)))])
        .collect()
}

/// The same values with the same length, in `plain_type` of the array's type.
fn plain_array(array: &ArrayRef) -> Result<ArrayRef> {
    if is_plain(array.data_type()) { return Ok(Arc::clone(array)); }
    let plain = match array.data_type() {
        DataType::Union(fields, _) => return plain_union(array.as_union(), fields),
        DataType::Dictionary(..) => {
            let dictionary = array.as_any_dictionary();
            take_dictionary_values(dictionary.values(), dictionary.keys())?
        }
        DataType::Utf8View => {
            let views = array.as_string_view();
            check_byte_offsets(views.iter().flatten().map(str::len))?;
            Arc::new(views.iter().collect::<StringArray>()) as ArrayRef
        }
        DataType::BinaryView => {
            let views = array.as_binary_view();
            check_byte_offsets(views.iter().flatten().map(<[u8]>::len))?;
            Arc::new(views.iter().collect::<BinaryArray>()) as ArrayRef
        }
        DataType::RunEndEncoded(..) => take_run_values(array, (0..array.len()).map(Some), take_expanding_values)?,
        DataType::ListView(child) => return list_from_view(array.as_list_view::<i32>(), child),
        DataType::LargeListView(child) => return list_from_view(array.as_list_view::<i64>(), child),
        DataType::Struct(_) if array.null_count() > 0 => return plain_nested_children(array, Some(1)),
        DataType::FixedSizeList(_, width) if array.null_count() > 0 => return plain_nested_children(array, Some(*width as usize)),
        DataType::List(_) => return plain_variable_children(array, array.as_list::<i32>().value_offsets()),
        DataType::LargeList(_) => return plain_variable_children(array, array.as_list::<i64>().value_offsets()),
        DataType::Map(..) => return plain_variable_children(array, array.as_map().value_offsets()),
        _ => return plain_nested_children(array, None),
    };
    plain_array(&plain)
}

fn plain_nested_children(array: &ArrayRef, masked_width: Option<usize>) -> Result<ArrayRef> {
    let rows = masked_width.map(|width| {
        (0..array.len()).filter(|&row| array.is_valid(row))
            .flat_map(|row| row * width..(row + 1) * width)
            .map(|row| row as u64)
            .collect::<Vec<_>>()
    });
    let data = array.to_data();
    let children = data.child_data().iter().map(|child| {
        if is_plain(child.data_type()) { return Ok(child.clone()); }
        let values = make_array(child.clone());
        let values = match &rows {
            Some(rows) => plain_masked_rows(&values, rows, child.len())?,
            None => plain_array(&values)?,
        };
        Ok(values.to_data())
    }).collect::<Result<Vec<_>>>()?;
    let data = data.into_builder().data_type(plain_type(array.data_type())).child_data(children).build().map_err(invalid)?;
    Ok(make_array(data))
}

fn plain_variable_children<O: OffsetSizeTrait>(array: &ArrayRef, source_offsets: &[O]) -> Result<ArrayRef> {
    let data = array.to_data();
    let child = &data.child_data()[0];
    if array.null_count() == 0 && source_offsets[0].as_usize() == 0
        && source_offsets[array.len()].as_usize() == child.len()
    {
        return plain_nested_children(array, None);
    }

    let mut offsets = Vec::with_capacity(source_offsets.len());
    let mut rows = Vec::new();
    offsets.push(O::usize_as(0));
    for (row, bounds) in source_offsets.windows(2).enumerate() {
        if array.is_valid(row) {
            rows.extend((bounds[0].as_usize()..bounds[1].as_usize()).map(|index| index as u64));
        }
        offsets.push(O::from_usize(rows.len()).ok_or_else(|| invalid("Arrow list offsets overflow"))?);
    }
    let values = plain_selected_rows(&make_array(child.clone()), &rows)?;
    let offsets = OffsetBuffer::new(offsets.into()).into_inner().into_inner();
    let data = data.into_builder().data_type(plain_type(array.data_type()))
        .buffers(vec![offsets]).child_data(vec![values.to_data()]).build().map_err(invalid)?;
    Ok(make_array(data))
}

fn plain_union(array: &UnionArray, fields: &UnionFields) -> Result<ArrayRef> {
    let mut changed_offsets = None;
    let tags = array.type_ids();
    let children = fields.iter().map(|(tag, _)| {
        let child = array.child(tag);
        if is_plain(child.data_type()) { return Ok(Arc::clone(child)); }
        let rows = tags.iter().enumerate().filter(|(_, id)| **id == tag).map(|(row, _)| row);
        if let Some(offsets) = array.offsets() {
            let mut offset_map = HashMap::new();
            let mut reached = Vec::new();
            for row in rows {
                let source = offsets[row];
                let target = match offset_map.entry(source) {
                    Entry::Occupied(entry) => *entry.get(),
                    Entry::Vacant(entry) => {
                        let target = i32::try_from(reached.len()).map_err(|_| invalid("Arrow union offsets overflow"))?;
                        reached.push(source as u64);
                        *entry.insert(target)
                    }
                };
                if target != source {
                    changed_offsets.get_or_insert_with(|| offsets.to_vec())[row] = target;
                }
            }
            plain_selected_rows(child, &reached)
        } else {
            let reached = rows.map(|row| row as u64).collect::<Vec<_>>();
            plain_masked_rows(child, &reached, array.len())
        }
    }).collect::<Result<Vec<_>>>()?;
    let fields = fields.iter().map(|(tag, field)| (tag, plain_child(field))).collect();
    let offsets = changed_offsets.map(Into::into).or_else(|| array.offsets().cloned());
    let union = UnionArray::try_new(fields, tags.clone(), offsets, children).map_err(invalid)?;
    Ok(Arc::new(union))
}

fn plain_selected_rows(array: &ArrayRef, rows: &[u64]) -> Result<ArrayRef> {
    let first = rows.first().copied().unwrap_or(0);
    let selected = if rows.iter().enumerate().all(|(i, row)| first.checked_add(i as u64) == Some(*row)) {
        array.slice(first as usize, rows.len())
    } else {
        let indices = UInt64Array::from_iter_values(rows.iter().copied());
        take_plain_values(array, &indices)?
    };
    plain_array(&selected)
}

fn plain_masked_rows(array: &ArrayRef, active_rows: &[u64], length: usize) -> Result<ArrayRef> {
    let selected = plain_selected_rows(array, active_rows)?;
    if active_rows.len() == length { return Ok(selected); }
    if matches!(selected.data_type(), DataType::Union(fields, _) if fields.is_empty()) {
        return Err(invalid("An inactive Arrow union row needs a declared child"));
    }
    let mut picks = vec![None; length];
    for (index, row) in active_rows.iter().enumerate() { picks[*row as usize] = Some((0, index)); }
    copy_nullable_cells(&[selected.as_ref()], &picks)
}

fn take_dictionary_values(values: &ArrayRef, keys: &dyn Array) -> Result<ArrayRef> {
    if matches!(values.data_type(), DataType::RunEndEncoded(..)) {
        return arrow_array::downcast_integer_array!(
            keys => take_run_values(values, keys.iter().map(|key| key.map(|key| key.as_usize())), take_dictionary_values),
            other => Err(invalid(format!("Unsupported dictionary key type {other}")))
        );
    }
    let mut widened = None;
    if let DataType::Union(fields, mode) = values.data_type() {
        let output = dictionary_union_fields(fields);
        if keys.null_count() > 0 && nullable_union_leg(&output).is_none() {
            return Err(invalid("Arrow dictionary union has no nullable child or free type ID for an absent key"));
        }
        if output != *fields {
            let values = values.as_union();
            let children = output.iter().map(|(id, _)| {
                if fields.find_by_type_id(id).is_some() {
                    Arc::clone(values.child(id))
                } else {
                    new_null_array(&DataType::Null, if *mode == UnionMode::Sparse { values.len() } else { 0 })
                }
            }).collect();
            widened = Some(Arc::new(UnionArray::try_new(output, values.type_ids().clone(), values.offsets().cloned(), children)
                .map_err(invalid)?) as ArrayRef);
        }
    }
    let values = widened.as_ref().unwrap_or(values);
    take_expanding_values(values, keys)
}

fn take_expanding_values(values: &ArrayRef, keys: &dyn Array) -> Result<ArrayRef> {
    if !contains_run_ends(values.data_type()) { return take_plain_values(values, keys); }
    let mut null_tags = Vec::new();
    if keys.null_count() > 0 { union_null_tags(values.data_type(), &mut null_tags)?; }
    arrow_array::downcast_integer_array!(keys => {
        take_reached_values(values, keys.iter().map(|key| key.map(|key| key.as_usize() as u64)), &null_tags)
    }, other => Err(invalid(format!("Unsupported dictionary key type {other}"))))
}

/// The union tags an absent key reaches, outermost first, chosen from the declared layout rather than its plain form.
fn union_null_tags(data_type: &DataType, tags: &mut Vec<i8>) -> Result<()> {
    match data_type {
        DataType::Dictionary(_, values) => match run_values_type(values) {
            DataType::Union(fields, mode) => {
                let fields = dictionary_union_fields(fields);
                if nullable_union_leg(&fields).is_none() {
                    return Err(invalid("Arrow dictionary union has no nullable child or free type ID for an absent key"));
                }
                union_null_tags(&DataType::Union(fields, *mode), tags)
            }
            values => union_null_tags(values, tags),
        },
        DataType::RunEndEncoded(_, values) => union_null_tags(values.data_type(), tags),
        DataType::Union(fields, _) => match nullable_union_leg(fields) {
            Some((id, field)) => {
                tags.push(id);
                union_null_tags(field.data_type(), tags)
            }
            None => Ok(()),
        },
        _ => Ok(()),
    }
}

fn run_values_type(data_type: &DataType) -> &DataType {
    match data_type {
        DataType::RunEndEncoded(_, values) => run_values_type(values.data_type()),
        other => other,
    }
}

fn take_reached_values(values: &ArrayRef, rows: impl Iterator<Item = Option<u64>>, null_tags: &[i8]) -> Result<ArrayRef> {
    let mut reached = Vec::new();
    let mut compact_offsets = HashMap::new();
    let keys: UInt64Array = rows.map(|row| row.map(|row| *compact_offsets.entry(row).or_insert_with(|| {
        let index = reached.len() as u64;
        reached.push(row);
        index
    }))).collect();
    let plain = plain_selected_rows(values, &reached)?;
    if keys.null_count() == 0 {
        let cells = keys.values().iter().map(|&row| (0, row as usize)).collect::<Vec<_>>();
        return copy_selected_cells(&[plain.as_ref()], &cells);
    }
    if matches!(plain.data_type(), DataType::Union(..)) {
        return take_with_padding(&plain, &keys, false, null_tags);
    }
    let cells = keys.iter().map(|row| row.map(|row| (0, row as usize))).collect::<Vec<_>>();
    copy_nullable_cells(&[plain.as_ref()], &cells)
}

fn take_plain_values(values: &ArrayRef, keys: &dyn Array) -> Result<ArrayRef> {
    take_with_padding(values, keys, false, &[])
}

fn take_with_padding(values: &ArrayRef, keys: &dyn Array, inactive: bool, null_tags: &[i8]) -> Result<ArrayRef> {
    if keys.null_count() > 0
        && let DataType::Union(legs, mode) = values.data_type()
    {
        let nullable_leg = null_tags.first().and_then(|&tag| legs.find_by_type_id(tag))
            .or_else(|| nullable_union_leg(legs));
        let nested_null_tags = null_tags.get(1..).unwrap_or_default();
        let (null_tag, _) = match nullable_leg {
            Some(leg) => leg,
            None if inactive => legs.iter().next().ok_or_else(|| invalid("An inactive Arrow union row needs a declared child"))?,
            None => return Err(invalid("Arrow dictionary union has no nullable child or free type ID for an absent key")),
        };
        return arrow_array::downcast_integer_array!(keys => match mode {
            UnionMode::Dense if nullable_leg.is_none() => {
                let cells = keys.iter().map(|key| key.map(|row| (0, row.as_usize()))).collect::<Vec<_>>();
                copy_nullable_cells(&[values.as_ref()], &cells)
            }
            UnionMode::Dense => {
                let children = legs.iter().map(|(tag, leg)| {
                    if tag != null_tag { return Ok(new_empty_array(leg.data_type())); }
                    if nested_null_tags.is_empty() { return Ok(new_null_array(leg.data_type(), 1)); }
                    take_with_padding(values.as_union().child(tag), &UInt64Array::new_null(1), false, nested_null_tags)
                }).collect::<Result<Vec<_>>>()?;
                let missing = UnionArray::try_new(legs.clone(), vec![null_tag].into(), Some(vec![0].into()), children)
                    .map_err(invalid)?;
                let cells = keys.iter().map(|key| key.map_or((1, 0), |row| (0, row.as_usize()))).collect::<Vec<_>>();
                copy_selected_cells(&[values.as_ref(), &missing], &cells)
            }
            UnionMode::Sparse => {
                let values = values.as_union();
                let tags = keys.iter().map(|key| key.map_or(null_tag, |row| values.type_id(row.as_usize()))).collect();
                let children = legs.iter().map(|(tag, _)| {
                    let nested = if tag == null_tag { nested_null_tags } else { &[] };
                    take_with_padding(values.child(tag), keys, inactive || tag != null_tag, nested)
                })
                    .collect::<Result<Vec<_>>>()?;
                UnionArray::try_new(legs.clone(), tags, None, children).map(|array| Arc::new(array) as ArrayRef).map_err(invalid)
            }
        }, other => Err(invalid(format!("Unsupported dictionary key type {other}"))));
    }
    take_cells(values, keys)
}

fn take_cells(values: &ArrayRef, keys: &dyn Array) -> Result<ArrayRef> {
    if keys.null_count() == 0 {
        let cells = arrow_array::downcast_integer_array!(
            keys => keys.iter().map(|key| {
                let row = key.ok_or_else(|| invalid("Take index is null"))?;
                let row = usize::try_from(row).map_err(|_| invalid("Negative take index"))?;
                if row >= values.len() { return Err(invalid("Take index exceeds array length")); }
                Ok((0, row))
            }).collect::<Result<Vec<_>>>()?,
            other => return Err(invalid(format!("Unsupported dictionary key type {other}"))),
        );
        return copy_selected_cells(&[values.as_ref()], &cells);
    }
    let cells = arrow_array::downcast_integer_array!(
        keys => keys.iter().map(|key| match key {
            Some(row) => {
                let row = usize::try_from(row).map_err(|_| invalid("Negative take index"))?;
                if row >= values.len() { return Err(invalid("Take index exceeds array length")); }
                Ok(Some((0, row)))
            }
            None => Ok(None),
        }).collect::<Result<Vec<_>>>()?,
        other => return Err(invalid(format!("Unsupported dictionary key type {other}"))),
    );
    copy_nullable_cells(&[values.as_ref()], &cells)
}

fn take_run_values(array: &ArrayRef, rows: impl Iterator<Item = Option<usize>>,
    take_values: fn(&ArrayRef, &dyn Array) -> Result<ArrayRef>) -> Result<ArrayRef> {
    fn gather<R: RunEndIndexType>(array: &RunArray<R>, rows: impl Iterator<Item = Option<usize>>,
        take_values: fn(&ArrayRef, &dyn Array) -> Result<ArrayRef>) -> Result<ArrayRef> {
        let indices: UInt64Array = rows.map(|row| row.map(|row| array.get_physical_index(row) as u64)).collect();
        take_values(array.values(), &indices)
    }

    let DataType::RunEndEncoded(ends, _) = array.data_type() else {
        return Err(invalid("Arrow column has no run ends"));
    };
    match ends.data_type() {
        DataType::Int16 => gather(array.as_run::<Int16Type>(), rows, take_values),
        DataType::Int32 => gather(array.as_run::<Int32Type>(), rows, take_values),
        DataType::Int64 => gather(array.as_run::<Int64Type>(), rows, take_values),
        other => Err(invalid(format!("Unsupported run-end type {other}"))),
    }
}

fn check_byte_offsets(mut lengths: impl Iterator<Item = usize>) -> Result<()> {
    let length = lengths.try_fold(0, allocation_add)?;
    i32::try_from(length).map_err(|_| invalid("Arrow byte offsets overflow"))?;
    Ok(())
}

fn list_from_view<O: OffsetSizeTrait>(array: &GenericListViewArray<O>, child: &FieldRef) -> Result<ArrayRef> {
    let mut offsets = Vec::with_capacity(allocation_add(array.len(), 1)?);
    offsets.push(0i32);
    let mut length = 0;
    for row in 0..array.len() {
        if array.is_valid(row) {
            length = allocation_add(length, array.value_sizes()[row].as_usize())?;
        }
        offsets.push(i32::try_from(length).map_err(|_| invalid("Arrow list offsets overflow"))?);
    }
    let rows = (0..array.len()).filter(|&row| array.is_valid(row)).flat_map(|row| {
        let start = array.value_offsets()[row].as_usize();
        start..start + array.value_sizes()[row].as_usize()
    });
    let values = array.values();
    let selected = if matches!(values.data_type(), DataType::RunEndEncoded(..)) {
        take_run_values(values, rows.map(Some), take_expanding_values)?
    } else if !contains_run_ends(values.data_type()) {
        let cells = rows.map(|row| {
            if row >= values.len() { return Err(invalid("List view element index exceeds child length")); }
            Ok((0, row))
        }).collect::<Result<Vec<_>>>()?;
        copy_selected_cells(&[values.as_ref()], &cells)?
    } else {
        take_reached_values(values, rows.map(|row| Some(row as u64)), &[])?
    };
    let list = ListArray::try_new(plain_child(child), OffsetBuffer::new(offsets.into()), plain_array(&selected)?, array.nulls().cloned())
        .map_err(invalid)?;
    Ok(Arc::new(list))
}
