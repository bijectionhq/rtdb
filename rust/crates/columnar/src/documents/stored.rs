//! The form in which a page of puts is stored.
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, StructArray, cast::AsArray};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, Fields, Schema};
use rtdb_budget::{allocation::allocation_overflow as overflow, memory::MemoryBudget};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::logical::{ListKind, LogicalType}};

use crate::{FundedColumn, column_presence::{Presence, retype_column, visible_presence}, from_field, memory::sole_charge};
use crate::values_funded::values_funded_step::padding;
use super::batch::{canonical_mutation_scalar, ingest_layout};

/// `content`, which has no null row, as it is stored: each column in buffers that hold nothing but its rows, and typed by its
/// own cells ([`stored_field`]). Each page of puts passes here, whichever way it was gathered.
pub fn stored_page(content: &StructArray, memory: &Arc<MemoryBudget>) -> Result<StructArray> {
    let schema = Schema::new(content.fields().clone());
    let _schema = memory.reserve(crate::ipc::schema_translation_bound(&schema)?)?;
    let mut fields = Vec::with_capacity(content.num_columns());
    let mut columns = Vec::with_capacity(content.num_columns());
    for (field, column) in content.fields().iter().zip(content.columns()) {
        crate::validate_readable_column(field, column.as_ref(), &from_field(field)?, memory)?;
        let column = if canonical_mutation_scalar(column.as_ref()) { Arc::clone(column) } else { copied(field, column, memory)? };
        // The masks take one bit for each cell, and a cell that has cells within takes four bytes or more.
        let _masks = memory.reserve(column.get_array_memory_size())?;
        let field = stored_field(field, column.as_ref(), None)?;
        columns.push(ingest_layout(column, field.data_type())?);
        fields.push(field);
    }
    StructArray::try_new_with_length(Fields::from(fields), columns, None, content.len())
        .map_err(|error| Anomaly::from_code(crate::errors::DOCUMENT_SCHEMA, error.to_string()))
}

/// The bytes beneath a null and behind the last row are part of what a digest of the page covers, so a copy has neither.
fn copied(field: &Field, column: &ArrayRef, memory: &Arc<MemoryBudget>) -> Result<ArrayRef> {
    let bound = crate::rows_only::base_charge(field.size(), column.len()).ok_or_else(overflow)?;
    let bound = (0..column.len()).try_fold(bound, |bytes, row| {
        let estimate = crate::estimate_copy_cell_bytes(field, column.as_ref(), row)?;
        crate::rows_only::add_estimate(bytes, estimate).ok_or_else(overflow)
    })?;
    let mut reservation = memory.reserve(bound)?;
    let cells = (0..column.len()).map(|row| Some((0, row))).collect::<Vec<_>>();
    let copy = crate::copy_nullable_cells(&[column.as_ref()], &cells)?;
    drop(cells);
    sole_charge(&mut reservation)?.settle_to(copy.get_array_memory_size())?;
    Ok(Arc::clone(FundedColumn::admit_transport(copy, reservation, None)?.array()))
}

/// `field` as the cells of `array` type it, of which `shown` leaves out those beneath a null.
///
/// Two kinds of column keep what the query gave. One of several types, or of runs, has its nulls and its absent cells among
/// its legs, so another type is another layout of its rows. An absent column has no cell to go by. The parts of a map and of
/// a period, and those of a value that is one scalar to a reader, belong to their type, so only the column itself is typed.
fn stored_field(field: &Field, array: &dyn Array, shown: Option<&NullBuffer>) -> Result<Field> {
    let layout = field.data_type();
    let encoded = matches!(layout, DataType::Union(..) | DataType::RunEndEncoded(..));
    if !retype_column(layout == &DataType::Null, encoded) { return Ok(field.clone()); }
    visible_field(field, array, shown)
}

fn visible_field(field: &Field, array: &dyn Array, shown: Option<&NullBuffer>) -> Result<Field> {
    let layout = field.data_type();
    let logical = from_field(field)?;
    let own = array.logical_nulls();
    let both = NullBuffer::union(shown, own.as_ref());
    match stored_presence(array.len(), shown, both.as_ref()) {
        Presence::Unseen => Ok(Field::new(field.name(), DataType::Null, false)),
        Presence::Null => Ok(Field::new(field.name(), DataType::Null, true)),
        presence @ (Presence::Filled | Presence::Nullable) => {
            let layout = stored_layout(layout, &logical, array, both.as_ref())?;
            Ok(field.clone().with_data_type(layout).with_nullable(matches!(presence, Presence::Nullable)))
        }
    }
}

fn stored_presence(rows: usize, shown: Option<&NullBuffer>, combined: Option<&NullBuffer>) -> Presence {
    visible_presence(rows, masked_rows(combined), masked_rows(shown))
}

fn masked_rows(mask: Option<&NullBuffer>) -> usize {
    match mask { Some(mask) => mask.null_count(), None => 0 }
}

fn stored_layout(layout: &DataType, logical: &LogicalType, array: &dyn Array, shown: Option<&NullBuffer>) -> Result<DataType> {
    let logical = crate::nonnull(logical);
    match (layout, logical) {
        (DataType::Struct(fields), LogicalType::Struct(_)) => {
            Ok(DataType::Struct(fields.iter().zip(array.as_struct().columns())
                .map(|(field, column)| stored_field(field, column.as_ref(), shown)).collect::<Result<Fields>>()?))
        }
        (_, LogicalType::List { kind: ListKind::List | ListKind::FixedSizeList(_) | ListKind::Set, .. }) =>
            stored_items(layout, array, shown),
        _ => Ok(layout.clone()),
    }
}

fn stored_items(layout: &DataType, array: &dyn Array, shown: Option<&NullBuffer>) -> Result<DataType> {
    Ok(match layout {
        // A column in its own buffers has no item outside of its lists, and none in a list that is null.
        DataType::List(item) => {
            DataType::List(Arc::new(stored_field(item, array.as_list::<i32>().values().as_ref(), None)?))
        }
        DataType::FixedSizeList(item, width) => {
            let items = shown.map(|rows| rows.expand(padding(Some(*width))));
            DataType::FixedSizeList(Arc::new(stored_field(item, array.as_fixed_size_list().values().as_ref(), items.as_ref())?), *width)
        }
        layout => layout.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{FixedSizeListArray, Int64Array};

    #[test]
    fn a_masked_parent_hides_all_its_fixed_slots() {
        let item = Arc::new(Field::new("item", DataType::Int64, true));
        let values = Arc::new(Int64Array::from(vec![None, None, Some(1), Some(2)]));
        let lists = FixedSizeListArray::try_new(item, 2, values, Some(NullBuffer::from(vec![false, true]))).unwrap();
        let field = Field::new("items", lists.data_type().clone(), true);
        let stored = stored_field(&field, &lists, None).unwrap();
        assert!(stored.is_nullable());
        assert!(matches!(stored.data_type(), DataType::FixedSizeList(child, 2)
            if !child.is_nullable() && child.data_type() == &DataType::Int64));
        assert_eq!(padding(None), 0);
        assert_eq!(padding(Some(-1)), 0);
        assert_eq!(padding(Some(0)), 0);
        assert_eq!(padding(Some(i32::MAX)), i32::MAX as usize);
    }
}
