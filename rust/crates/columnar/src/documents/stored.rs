//! The form in which a page of puts is stored.
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, StructArray, cast::AsArray};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, Fields, Schema};
use rtdb_budget::{allocation::allocation_overflow as overflow, memory::MemoryBudget};
use rtdb_value::{error::{Anomaly, Result}, logical::{ListKind, LogicalType}};

use crate::{FundedColumn, column_presence::{Presence, presence}, from_field, memory::sole_charge};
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
    let bound = column.len().checked_mul(64).and_then(|bytes| bytes.checked_add(4096))
        .and_then(|bytes| bytes.checked_add(field.size().checked_mul(8)?)).ok_or_else(overflow)?;
    let bound = (0..column.len()).try_fold(bound, |bytes, row| {
        bytes.checked_add(crate::estimate_copy_cell_bytes(field, column.as_ref(), row)?).ok_or_else(overflow)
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
    if matches!(field.data_type(), DataType::Null | DataType::Union(..) | DataType::RunEndEncoded(..)) {
        return Ok(field.clone());
    }
    let logical = match from_field(field)? { LogicalType::Maybe(inner) => *inner, logical => logical };
    let own = array.logical_nulls();
    let both = NullBuffer::union(shown, own.as_ref());
    let hidden = shown.map_or(0, NullBuffer::null_count);
    let nulls = both.as_ref().map_or(0, NullBuffer::null_count).saturating_sub(hidden);
    let nullable = match presence(array.len().saturating_sub(hidden), nulls) {
        Presence::Unseen => return Ok(Field::new(field.name(), DataType::Null, false)),
        Presence::Null => return Ok(Field::new(field.name(), DataType::Null, true)),
        Presence::Filled => false,
        Presence::Nullable => true,
    };
    let own_items = matches!(logical, LogicalType::List { kind: ListKind::List | ListKind::FixedSizeList(_) | ListKind::Set, .. });
    let layout = match field.data_type() {
        DataType::Struct(fields) if matches!(logical, LogicalType::Struct(_)) => {
            DataType::Struct(fields.iter().zip(array.as_struct().columns())
                .map(|(field, column)| stored_field(field, column.as_ref(), both.as_ref())).collect::<Result<Fields>>()?)
        }
        // A column in its own buffers has no item outside of its lists, and none in a list that is null.
        DataType::List(item) if own_items => {
            DataType::List(Arc::new(stored_field(item, array.as_list::<i32>().values().as_ref(), None)?))
        }
        DataType::FixedSizeList(item, width) if own_items => {
            let items = both.as_ref().map(|rows| rows.expand(usize::try_from(*width).unwrap_or(0)));
            DataType::FixedSizeList(Arc::new(stored_field(item, array.as_fixed_size_list().values().as_ref(), items.as_ref())?), *width)
        }
        layout => layout.clone(),
    };
    Ok(field.clone().with_data_type(layout).with_nullable(nullable))
}
