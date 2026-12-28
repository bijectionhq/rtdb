//! The document normaliser's shaping (pass E §2, `DocumentBatch`): row and Arrow document pages as one Arrow document
//! column, with one layout, canonical floats and the reference writer's struct backfill.
use std::borrow::Cow;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, StructArray, cast::AsArray};
use arrow_schema::{DataType, Field, UnionMode};
use rtdb_budget::credit::{Credit, try_funded_vec_with_capacity};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{logical::LogicalType, ordered::{OrderedSet, StructFields}, value::Value}};

use super::{canonical, canonical_float_field, compatible_float_cell, copy_float_cells, float_field};
use crate::memory::sole_charge;
use crate::{ArrowCell, copy_funded_column_refs, from_field, struct_field_cell, to_field};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod shape_step;

/// One page of documents the normaliser shapes.
#[derive(Clone, Copy)]
pub enum DocumentPage<'a> {
    /// Submitted rows.
    Rows(RowDocuments<'a>),
    /// An Arrow document column whose columns `types` declares, in the order `columns` names them.
    Arrow { array: &'a StructArray, columns: &'a [String], types: &'a StructFields<LogicalType> },
}

/// Submitted document rows, their columns in first-seen order, with the types a decoded layout declares for them.
#[derive(Clone, Copy)]
pub struct RowDocuments<'a> {
    pub columns: &'a [String],
    pub rows: &'a [StructFields<Value>],
    pub declared: Option<&'a StructFields<LogicalType>>,
}

impl<'a> DocumentPage<'a> {
    fn columns(&self) -> &'a [String] {
        match self {
            Self::Rows(documents) => documents.columns,
            Self::Arrow { columns, .. } => *columns,
        }
    }
    fn len(&self) -> usize {
        match self { Self::Rows(documents) => documents.rows.len(), Self::Arrow { array, .. } => array.len() }
    }
}

/// Whether `layout` holds a fixed-size list at any depth, whose columns the normaliser copies cell by cell.
pub fn contains_fixed_size_list(layout: &DataType) -> bool {
    match layout {
        DataType::FixedSizeList(..) => true,
        DataType::Struct(fields) => fields.iter().any(|field| contains_fixed_size_list(field.data_type())),
        DataType::List(field) => contains_fixed_size_list(field.data_type()),
        DataType::Union(fields, UnionMode::Dense) => fields.iter().any(|(_, field)| contains_fixed_size_list(field.data_type())),
        _ => false,
    }
}

/// One Arrow document column of `pages`, `length` rows in all: Arrow pages keep their layouts where they align, and
/// submitted rows are copied into canonical columns.
pub fn document_struct(lists: Vec<DocumentPage<'_>>, length: usize, memory: &Arc<MemoryBudget>) -> Result<ArrayRef> {
    let arrow = lists.iter().map(|list| match list {
        DocumentPage::Arrow { array, .. } => Some(*array),
        DocumentPage::Rows(_) => None,
    }).collect::<Option<Vec<_>>>();
    if let Some(pages) = arrow
        && let Some(structs) = arrow_document_struct(&pages, length, memory)? {
        return Ok(structs);
    }
    if lists.iter().any(|list| matches!(list, DocumentPage::Arrow { .. }))
        && let Some(structs) = mixed_document_struct(&lists, length, memory)? {
        return Ok(structs);
    }
    canonical_document_struct(&lists, length, memory)
}

fn join_field(ty: &mut LogicalType, actual: &LogicalType) {
    if *ty != *actual { *ty = ty.join(actual); }
}

fn mixed_type(lists: &[DocumentPage<'_>], name: &str, length: usize) -> Result<Option<LogicalType>> {
    let mut ty = LogicalType::Nothing;
    let mut present = 0;
    for list in lists {
        match list {
            DocumentPage::Arrow { array, .. } => {
                if let Some((field, _)) = document_column(array, name) {
                    let Some(actual) = document_relayout_type(field)? else { return Ok(None); };
                    if !canonical_union_layouts(field) { return Ok(None); }
                    join_field(&mut ty, &actual);
                    present += list.len();
                }
            }
            DocumentPage::Rows(documents) => {
                present += join_rows(&mut ty, documents, name);
            }
        }
    }
    if shape_step::needs_nulls(present, length) { ty = ty.maybe(); }
    Ok(Some(ty))
}

fn join_rows(ty: &mut LogicalType, documents: &RowDocuments<'_>, name: &str) -> usize {
    if let Some(declared) = documents.declared.and_then(|columns| columns.get(name)) {
        join_field(ty, declared);
    }
    let mut present = 0;
    for value in documents.rows.iter().filter_map(|row| row.get(name)) {
        join_field(ty, &value.logical_type());
        present += 1;
    }
    present
}

fn backfill_mixed(lists: &[DocumentPage<'_>], name: &str, length: usize, mut ty: LogicalType, memory: &Arc<MemoryBudget>) -> Result<LogicalType> {
    let depth = struct_backfill_depth(&ty);
    if depth != 0 {
        let scratch = length.checked_mul(depth + 1).and_then(|cells| cells.checked_mul(std::mem::size_of::<WriterCell<'_>>())).ok_or_else(overflow)?;
        let _cells = memory.reserve(scratch)?;
        let mut cells = Vec::with_capacity(length);
        cells.extend(lists.iter().flat_map(|list| {
            let column = match list {
                DocumentPage::Arrow { array, .. } => document_column(array, name),
                DocumentPage::Rows(_) => None,
            };
            (0..list.len()).map(move |row| match list {
                DocumentPage::Rows(documents) => documents.rows.get(row).and_then(|row| row.get(name)).map_or(WriterCell::Null, WriterCell::of),
                DocumentPage::Arrow { .. } => column.map_or(WriterCell::Null, |(field, array)| WriterCell::arrow(field, array, row)),
            })
        }));
        ty = backfilled_nullability(ty, &cells);
    }
    Ok(ty)
}

fn mixed_document_struct(lists: &[DocumentPage<'_>], length: usize, memory: &Arc<MemoryBudget>) -> Result<Option<ArrayRef>> {
    let names = lists.iter().flat_map(DocumentPage::columns).collect::<OrderedSet<_>>();
    let mut layout = Vec::with_capacity(names.len());
    for name in names {
        let Some(ty) = mixed_type(lists, name, length)? else { return Ok(None); };
        let ty = backfill_mixed(lists, name, length, ty, memory)?;
        layout.push((to_field(name, &ty)?, ty));
    }

    let mut columns = Vec::with_capacity(layout.len());
    let mut fields = Vec::with_capacity(layout.len());
    for (field, ty) in layout {
        let bound = lists.iter().try_fold(4096usize, |bytes, list| {
            let size = match list {
                // Row cells are copied into funded columns that draw their own exact charge.
                DocumentPage::Rows(_) => 0,
                DocumentPage::Arrow { array, .. } => document_column_bound(array, &field)?,
            };
            bytes.checked_add(size).ok_or_else(overflow)
        })?;
        columns.push(write_document_column(memory, &field, bound, |selection, scratch| {
            lists.iter().map(|list| match list {
                DocumentPage::Rows(documents) => {
                    let values = documents.rows.iter().map(|row| struct_field_cell(row, field.name(), &ty)).collect::<Vec<_>>();
                    copy_funded_column_refs(&ty, &values, memory).map(|column| Arc::clone(column.array()))
                }
                DocumentPage::Arrow { array, .. } => align_document_column(array, &field, selection, scratch),
            }).collect()
        })?);
        fields.push(Arc::new(field));
    }
    crate::build_struct_array(fields.into(), &columns, length, None).map(Some)
}

fn canonical_union_layouts(field: &Field) -> bool {
    match field.data_type() {
        DataType::Union(fields, UnionMode::Dense) => {
            canonical_dense_legs(field, fields)
        }
        DataType::Struct(fields) => fields.iter().all(|field| canonical_union_layouts(field)),
        DataType::List(field) | DataType::FixedSizeList(field, _) => canonical_union_layouts(field),
        _ => true,
    }
}

fn canonical_dense_legs(field: &Field, fields: &arrow_schema::UnionFields) -> bool {
    let mut names = OrderedSet::with_capacity(fields.len());
    from_field(field).is_ok_and(|ty| matches!(ty, LogicalType::Union(_)))
        && fields.iter().all(|(_, field)| {
            canonical_union_layouts(field) && from_field(field)
                .and_then(|ty| crate::leg_name(&ty)).is_ok_and(|name| names.insert(name))
        })
}

/// One Arrow document column of Arrow `pages`, `length` rows in all, where their layouts align; `None` where a page's
/// layout does not.
pub fn arrow_document_struct(pages: &[&StructArray], length: usize, memory: &Arc<MemoryBudget>) -> Result<Option<ArrayRef>> {
    let Some(first) = pages.first() else { return Ok(None); };
    if pages.len() == 1 {
        let bound = first.get_array_memory_size().checked_add(4096).ok_or_else(overflow)?;
        return bounded_column(memory, bound, || Ok(Arc::new((*first).clone()))).map(Some);
    }

    let Some(layout) = merge_pages(pages)? else { return Ok(None); };
    let Some(output_layout) = output_fields(pages, layout)? else { return Ok(None); };
    let mut fields = Vec::with_capacity(output_layout.len());
    let mut columns = Vec::with_capacity(output_layout.len());
    for field in output_layout {
        from_field(&field)?;
        let bound = pages.iter().try_fold(4096usize, |bytes, page| {
            bytes.checked_add(document_column_bound(page, &field)?).ok_or_else(overflow)
        })?;
        columns.push(write_document_column(memory, &field, bound, |selection, scratch| {
            pages.iter().map(|page| align_document_column(page, &field, selection, scratch)).collect()
        })?);
        fields.push(Arc::new(field));
    }
    crate::build_struct_array(fields.into(), &columns, length, None).map(Some)
}

fn merge_pages(pages: &[&StructArray]) -> Result<Option<StructFields<Field>>> {
    let mut layout = StructFields::<Field>::new();
    for page in pages {
        for field in page.fields() {
            let Some(previous) = layout.get(field.name()) else {
                layout.insert(field.name().clone(), field.as_ref().clone());
                continue;
            };
            let Some(merged) = merge_page_field(previous, field)? else { return Ok(None); };
            layout.insert(field.name().clone(), merged);
        }
    }
    Ok(Some(layout))
}

fn merge_page_field(previous: &Field, field: &Arc<Field>) -> Result<Option<Field>> {
    let merged = if shape_step::same_layout(previous.data_type() == field.data_type(), previous.metadata() == field.metadata()) {
        previous.clone().with_nullable(shape_step::nullable_field(previous.is_nullable(), field.is_nullable()))
    } else if shape_step::null_placeholder(previous.data_type() == &DataType::Null, previous.is_nullable()) {
        field.as_ref().clone().with_nullable(true)
    } else if shape_step::null_placeholder(field.data_type() == &DataType::Null, field.is_nullable()) {
        previous.clone().with_nullable(true)
    } else if let Some(merged) = merge_document_fields(previous, field)? {
        merged
    } else {
        return Ok(None);
    };
    Ok(Some(merged))
}

fn output_fields(pages: &[&StructArray], layout: StructFields<Field>) -> Result<Option<Vec<Field>>> {
    let mut output_layout = Vec::with_capacity(layout.len());
    for (name, field) in layout {
        let nullable = field.is_nullable() || pages.iter().any(|page| page.column_by_name(&name).is_none());
        let field = if shape_step::rewrite_union(nullable, matches!(field.data_type(), DataType::Union(..))) {
            let Some(logical) = document_relayout_type(&field)? else { return Ok(None) };
            to_field(name, &logical.maybe())?
        } else {
            field.with_nullable(nullable)
        };
        if !sources_canonical(pages, &field) { return Ok(None); }
        output_layout.push(field);
    }
    Ok(Some(output_layout))
}

fn sources_canonical(pages: &[&StructArray], field: &Field) -> bool {
    !pages.iter().any(|page| document_column(page, field.name()).is_some_and(|(source, _)| {
        source.data_type() != field.data_type() && !canonical_union_layouts(source)
    }))
}

pub(super) fn document_column<'a>(page: &'a StructArray, name: &str) -> Option<(&'a Field, &'a ArrayRef)> {
    page.fields().iter().zip(page.columns()).find(|(field, _)| field.name() == name).map(|(field, array)| (field.as_ref(), array))
}

fn align_document_column(page: &StructArray, field: &Field, selection: Option<&Arc<MemoryBudget>>, scratch: &mut Vec<Arc<MemoryReservation>>) -> Result<ArrayRef> {
    let union = matches!(field.data_type(), DataType::Union(..));
    if let Some((source, column)) = document_column(page, field.name()) {
        if source.data_type() == field.data_type() { return Ok(Arc::clone(column)); }
        if let Some(selection) = selection && source.data_type() != &DataType::Null {
            return align_selection(column, source, field, selection, scratch);
        }
        if shape_step::relayout_source(source.data_type() == &DataType::Null, union) {
            return crate::relayout_arrow_column(Arc::clone(column), source, field).map(|(_, column)| column);
        }
    } else if union {
        let null = Field::new(field.name(), DataType::Null, true);
        let array = Arc::new(arrow_array::NullArray::new(page.len()));
        return crate::relayout_arrow_column(array, &null, field).map(|(_, column)| column);
    }
    Ok(arrow_array::new_null_array(field.data_type(), page.len()))
}

fn align_selection(
    column: &ArrayRef, source: &Field, field: &Field, selection: &Arc<MemoryBudget>, scratch: &mut Vec<Arc<MemoryReservation>>,
) -> Result<ArrayRef> {
    let base = source.size().checked_mul(8).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(overflow)?;
    let bound = (0..column.len()).try_fold(base, |bytes, row| {
        crate::estimate_copy_cell_bytes(source, column.as_ref(), row)?.checked_mul(2)
            .and_then(|cell| bytes.checked_add(cell)).ok_or_else(overflow)
    })?;
    scratch.push(selection.reserve(bound)?);
    let rows = (0..column.len()).map(|row| (0, row)).collect::<Vec<_>>();
    let column = crate::copy_selected_cells(&[column.as_ref()], &rows)?;
    scratch.push(selection.reserve(crate::arrow_relayout_bound(column.as_ref(), source, field)?)?);
    crate::relayout_arrow_column(column, source, field).map(|(_, column)| column)
}

fn document_column_bound(page: &StructArray, field: &Field) -> Result<usize> {
    let selected = contains_fixed_size_list(field.data_type());
    let bytes = match document_column(page, field.name()) {
        Some((source, _)) if shape_step::selection_funded(selected, source.data_type() == &DataType::Null, source.data_type() == field.data_type()) => 0,
        Some((source, column)) if source.data_type() == field.data_type() => column.get_array_memory_size(),
        Some((source, column)) if shape_step::relayout_source(source.data_type() == &DataType::Null, matches!(field.data_type(), DataType::Union(..))) => {
            column.get_array_memory_size()
                .checked_add(crate::arrow_relayout_bound(column.as_ref(), source, field)?).ok_or_else(overflow)?
        }
        _ => crate::estimate_null_copy_cell_bytes(field)?.checked_mul(page.len()).ok_or_else(overflow)?,
    };
    bytes.checked_mul(4).ok_or_else(overflow)
}

fn write_document_column(
    memory: &Arc<MemoryBudget>, field: &Field, alignment_bound: usize,
    prepare: impl FnOnce(Option<&Arc<MemoryBudget>>, &mut Vec<Arc<MemoryReservation>>) -> Result<Vec<ArrayRef>>,
) -> Result<ArrayRef> {
    if !contains_fixed_size_list(field.data_type()) {
        let alignment = memory.reserve(alignment_bound)?;
        let columns = prepare(None, &mut Vec::new())?;
        let inputs = columns.iter().map(|array| array.as_ref()).collect::<Vec<_>>();
        let combined = crate::kernel::concat_from_arrays(&inputs, memory)?;
        drop(inputs);
        drop((columns, alignment));
        return Ok(Arc::clone(combined.array()));
    }
    let _aligned = memory.reserve(alignment_bound)?;
    let mut scratch = Vec::new();
    let columns = prepare(Some(memory), &mut scratch)?;
    let rows = columns.iter().try_fold(0usize, |count, array| count.checked_add(array.len()).ok_or_else(overflow))?;
    let bound = columns.iter().try_fold(4096usize, |bytes, array| {
        (0..array.len()).try_fold(bytes, |bytes, row| {
            crate::estimate_event_copy_cell_bytes(field, array.as_ref(), row)?.checked_mul(2)
                .and_then(|cell| bytes.checked_add(cell)).ok_or_else(overflow)
        })
    })?;
    bounded_column(memory, bound, || {
        let inputs = columns.iter().map(|array| array.as_ref()).collect::<Vec<_>>();
        let mut cells = Vec::with_capacity(rows);
        cells.extend(inputs.iter().enumerate().flat_map(|(source, array)| (0..array.len()).map(move |row| Some((source, row)))));
        crate::copy_event_cells(&inputs, &cells)
    })
}

fn merge_document_fields(left: &Field, right: &Field) -> Result<Option<Field>> {
    let (Some(left), Some(right_type)) = (document_relayout_type(left)?, document_relayout_type(right)?) else {
        return Ok(None);
    };
    let joint = left.join(&right_type);
    to_field(right.name(), &joint).map(Some)
}

fn document_relayout_type(field: &Field) -> Result<Option<LogicalType>> {
    fn supported_field(field: &Field) -> bool {
        super::compatible_document_metadata(field) && match field.data_type() {
            DataType::Struct(fields) => fields.iter().all(|field| supported_field(field)),
            DataType::List(field) | DataType::FixedSizeList(field, _) | DataType::Map(field, _)
            | DataType::RunEndEncoded(_, field) => supported_field(field),
            DataType::Union(fields, UnionMode::Dense) => fields.iter().all(|(_, field)| {
                supported_field(field) && shape_step::leg_supported(field.is_nullable(), field.data_type() == &DataType::Null)
            }),
            _ => true,
        }
    }
    if !supported_field(field) { return Ok(None); }
    from_field(field).map(Some)
}

pub enum DocumentCell<'a> {
    Value(Cow<'a, Value>),
    Arrow { cell: ArrowCell<'a>, declared: Option<&'a LogicalType> },
}

impl DocumentCell<'_> {
    pub fn value(&self) -> Result<Cow<'_, Value>> {
        Ok(match self {
            Self::Value(value) => Cow::Borrowed(value.as_ref()),
            Self::Arrow { declared: Some(LogicalType::Nothing), .. } => Cow::Owned(Value::Undefined),
            Self::Arrow { cell, declared } => {
                let mut value = match declared {
                    Some(logical) => crate::read_value_as(logical, cell.field, cell.array, cell.row)?,
                    None => crate::read_value(cell.field, cell.array, cell.row)?,
                };
                value.admit_object_dates()?;
                Cow::Owned(value)
            }
        })
    }

    fn observed_type(&self, memory: &Arc<MemoryBudget>) -> Result<LogicalType> {
        if let Self::Arrow { cell, declared } = self && float_field(cell.field) {
            let _scratch = memory.reserve(cell.field.size().checked_mul(16).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(overflow)?)?;
            if compatible_float_cell(*cell, *declared) { return cell.observed_type(); }
        }
        if let Some(observed) = self.try_observed_type(memory) { return Ok(observed); }
        let _scratch = memory.reserve(self.bound()?)?;
        Ok(self.value()?.logical_type())
    }

    fn try_observed_type(&self, memory: &Arc<MemoryBudget>) -> Option<LogicalType> {
        if let Self::Arrow { cell, declared: Some(declared) } = self
            && **declared != LogicalType::Nothing
            && observable(*cell)
            && let Ok(scratch) = cell.observed_type_bytes().and_then(|bytes| memory.reserve(bytes))
            && crate::validate_readable_cell(cell.field, cell.array, declared, cell.row, memory).is_ok()
            && let Ok(observed) = cell.observed_type() {
            drop(scratch);
            return Some(observed);
        }
        None
    }

    pub fn bound(&self) -> Result<usize> {
        match self {
            Self::Value(value) => value.retained_bytes(),
            Self::Arrow { declared: Some(LogicalType::Nothing), .. } => Ok(0),
            Self::Arrow { cell, .. } => crate::estimate_read_cell_bytes(cell.field, cell.array, cell.row),
        }
    }

    fn writer(&self) -> WriterCell<'_> {
        match self {
            Self::Value(value) => WriterCell::of(value),
            Self::Arrow { cell, .. } => WriterCell::arrow(cell.field, cell.array, cell.row),
        }
    }
}

fn observable(cell: ArrowCell<'_>) -> bool {
    canonical::selectable(cell.field) || !cell.array.is_null(cell.row) && canonical::selectable_present_struct(cell.field)
}

fn canonical_cells_bound(rows: usize) -> Result<usize> {
    rows.checked_mul(std::mem::size_of::<Option<DocumentCell<'_>>>() + std::mem::size_of::<WriterCell<'_>>() + std::mem::size_of::<usize>())
        .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(overflow)
}

fn canonical_cells(
    name: &str, mut ty: LogicalType, cells: &[Option<&DocumentCell<'_>>],
    memory: &Arc<MemoryBudget>,
) -> Result<(Arc<Field>, ArrayRef)> {
    if struct_backfill_depth(&ty) != 0 {
        let writers = cells.iter().map(|cell| cell.map_or(WriterCell::Null, DocumentCell::writer)).collect::<Vec<_>>();
        ty = backfilled_nullability(ty, &writers);
    }
    let target = to_field(name, &ty)?;
    let (array, _writer) = if let Some(output) = copy_document_floats(&target, &ty, cells, memory)? {
        output
    } else if let Some(output) = gather_document_column(&target, &ty, cells, memory)? {
        output
    } else {
        let missing = if ty == LogicalType::Nothing { &Value::Undefined } else { &Value::Null };
        crate::copy_evaluated_cells(&ty, cells.len(), memory,
            |row| cell_at(cells, row)?.map_or(Ok(0), DocumentCell::bound),
            |row| cell_at(cells, row)?.map_or_else(|| Ok(missing.clone()), |cell| cell.value().map(Cow::into_owned)),
        )?
    };
    let column = bounded_column(memory, array.get_array_memory_size(), || Ok(array))?;
    Ok((Arc::new(target), column))
}

fn copy_document_floats(
    target: &Field, ty: &LogicalType, cells: &[Option<&DocumentCell<'_>>], memory: &Arc<MemoryBudget>,
) -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
    if !float_sources(target, cells) {
        return Ok(None);
    }
    let credit = Credit::new(memory);
    let mut row_values = try_funded_vec_with_capacity(cells.len(), credit.allocator())?;
    for cell in cells.iter().flatten() {
        if let DocumentCell::Value(value) = cell {
            row_values.push(value.as_ref());
        }
    }
    let (values, _rows) = crate::copy_evaluated_cells(ty, row_values.len(), memory,
        |row| cell_at(&row_values, row)?.retained_bytes(), |row| Ok(Value::clone(cell_at(&row_values, row)?)))?;
    let mut next_row = 0;
    let picks = cells.iter().map(|cell| match cell {
        None => None,
        Some(DocumentCell::Value(_)) => {
            let row = next_row;
            next_row += 1;
            Some(ArrowCell { field: target, array: values.as_ref(), row })
        }
        Some(DocumentCell::Arrow { cell, .. }) => Some(*cell),
    });
    copy_float_cells(target, picks, memory).map(Some)
}

fn float_sources(target: &Field, cells: &[Option<&DocumentCell<'_>>]) -> bool {
    canonical_float_field(target)
        && cells.iter().any(|cell| matches!(cell, Some(DocumentCell::Arrow { .. })))
        && !cells.iter().any(|cell| matches!(cell, Some(DocumentCell::Arrow { cell, declared }) if !compatible_float_cell(*cell, *declared)))
}

/// One Arrow document column of `pages`, `length` rows in all, each column copied cell by cell into its canonical
/// layout: the normaliser's reference path, which every other path matches.
pub fn canonical_document_struct(
    lists: &[DocumentPage<'_>], length: usize, memory: &Arc<MemoryBudget>,
) -> Result<ArrayRef> {
    let names = lists.iter().flat_map(DocumentPage::columns).collect::<OrderedSet<_>>();
    let _inventory = memory.reserve(canonical_cells_bound(length)?)?;
    let mut columns = Vec::with_capacity(names.len());
    let mut schema = Vec::with_capacity(names.len());
    for name in names {
        let mut ty = LogicalType::Nothing;
        let mut present = 0usize;
        let mut cells = Vec::with_capacity(length);
        for list in lists {
            let start = cells.len();
            append_page(list, name, &mut ty, &mut cells)?;
            for cell in cells.iter().skip(start).flatten() {
                let actual = cell.observed_type(memory)?;
                if ty != actual { ty = ty.join(&actual); }
                present = present.checked_add(1).ok_or_else(overflow)?;
            }
        }
        if shape_step::needs_nulls(present, length) { ty = ty.maybe(); }
        let cells = cells.iter().map(Option::as_ref).collect::<Vec<_>>();
        let (field, column) = canonical_cells(name, ty, &cells, memory)?;
        schema.push(field);
        columns.push(column);
    }
    crate::build_struct_array(schema.into(), &columns, length, None).map_err(|error| invalid(error.to_string()))
}

fn append_page<'a>(list: &'a DocumentPage<'a>, name: &str, ty: &mut LogicalType, cells: &mut Vec<Option<DocumentCell<'a>>>) -> Result<()> {
    match list {
        DocumentPage::Rows(documents) => {
            if let Some(declared) = documents.declared.and_then(|columns| columns.get(name)) {
                join_field(ty, declared);
            }
            cells.extend(documents.rows.iter().map(|row| row.get(name).map(|value| DocumentCell::Value(Cow::Borrowed(value)))));
        }
        DocumentPage::Arrow { array: page, types, .. } => {
            if let Some((field, array)) = document_column(page, name) {
                let declared = types.get(name).ok_or_else(|| invalid("Document column has no logical type"))?;
                join_field(ty, declared);
                for row in 0..array.len() {
                    cells.push(Some(DocumentCell::Arrow { cell: ArrowCell { field, array: array.as_ref(), row }, declared: Some(declared) }));
                }
            } else {
                cells.extend(std::iter::repeat_with(|| None).take(list.len()));
            }
        }
    }
    Ok(())
}

fn gatherable(field: &Field, ty: &LogicalType, cells: &[Option<&DocumentCell<'_>>]) -> bool {
    ty.is_unencoded() && cells.iter().flatten().any(|cell| matches!(cell, DocumentCell::Arrow { .. }))
        && (canonical::selectable(field) || exact_structs(field, cells))
}

fn exact_structs(field: &Field, cells: &[Option<&DocumentCell<'_>>]) -> bool {
    canonical::selectable_present_struct(field) && cells.iter().all(|cell| {
        matches!(cell, Some(DocumentCell::Arrow { cell, .. }) if cell.field == field && !cell.array.is_null(cell.row))
    })
}

type GatherSources = rtdb_budget::credit::FundedVec<(ArrayRef, Option<Arc<MemoryReservation>>)>;

fn gather_row_values(
    ty: &LogicalType, field: &Field, cells: &[Option<&DocumentCell<'_>>], packed_null_bytes: bool,
    credit: &Credit, memory: &Arc<MemoryBudget>, sources: &mut GatherSources,
) -> Result<bool> {
    let row_values = || cells.iter().flatten().filter_map(|cell| match cell { DocumentCell::Value(value) => Some(value.as_ref()), _ => None });
    if row_values().next().is_none() { return Ok(true); }
    let mut values = try_funded_vec_with_capacity(cells.len(), credit.allocator())?;
    values.extend(row_values());
    let array = Arc::clone(copy_funded_column_refs(ty, &values, memory)?.array());
    if !(0..array.len()).all(|row| canonical::selectable_cell(ArrowCell { field, array: array.as_ref(), row }, packed_null_bytes)) {
        return Ok(false);
    }
    sources.push((array, None));
    Ok(true)
}

fn gather_document_column(
    field: &Field, ty: &LogicalType, cells: &[Option<&DocumentCell<'_>>], memory: &Arc<MemoryBudget>,
) -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
    if !gatherable(field, ty, cells) { return Ok(None); }
    let credit = Credit::new(memory);
    let mut sources = try_funded_vec_with_capacity(cells.len(), credit.allocator())?;
    let mut picks = try_funded_vec_with_capacity(cells.len(), credit.allocator())?;
    // copy_evaluated_cells clears packed null payloads when it joins multiple chunks.
    let packed = shape_step::pack_null_bytes(cells.len());
    if !gather_row_values(ty, field, cells, packed, &credit, memory, &mut sources)? { return Ok(None); }
    if !gather_picks(field, cells, packed, memory, &mut sources, &mut picks)? { return Ok(None); }
    finish_gather(field, &sources, &picks, &credit, memory)
}

fn gather_picks(
    field: &Field, cells: &[Option<&DocumentCell<'_>>], packed_null_bytes: bool, memory: &Arc<MemoryBudget>,
    sources: &mut GatherSources, picks: &mut rtdb_budget::credit::FundedVec<Option<(usize, usize)>>,
) -> Result<bool> {
    let exact_present_structs = !canonical::selectable(field);
    let mut previous = None;
    let mut next_value = 0;
    for cell in cells {
        match cell {
            None => picks.push(None),
            Some(DocumentCell::Value(_)) => {
                picks.push(Some((0, next_value)));
                next_value += 1;
            }
            Some(DocumentCell::Arrow { cell: selected, .. }) => {
                if !selectable_source(*selected, exact_present_structs, packed_null_bytes) {
                    return Ok(false);
                }
                if !append_source(*selected, field, memory, &mut previous, sources)? { return Ok(false); }
                picks.push(Some((sources.len() - 1, selected.row)));
            }
        }
    }
    Ok(true)
}

fn append_source<'a>(
    cell: ArrowCell<'a>, field: &Field, memory: &Arc<MemoryBudget>,
    previous: &mut Option<&'a dyn Array>, sources: &mut GatherSources,
) -> Result<bool> {
    if previous.is_none_or(|prior| !std::ptr::eq(prior, cell.array)) {
        let column = arrow_array::make_array(cell.array.to_data());
        let Some(aligned) = canonical::align(&column, cell.field, field, memory)? else { return Ok(false); };
        sources.push(aligned);
        *previous = Some(cell.array);
    }
    Ok(true)
}

fn selectable_source(cell: ArrowCell<'_>, exact: bool, packed: bool) -> bool {
    (exact || canonical::selectable(cell.field)) && canonical::selectable_cell(cell, packed)
}

fn finish_gather(
    field: &Field, sources: &[(ArrayRef, Option<Arc<MemoryReservation>>)], picks: &[Option<(usize, usize)>],
    credit: &Credit, memory: &Arc<MemoryBudget>,
) -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
    use crate::{copy_nullable_cells, estimate_copy_cell_bytes, estimate_null_copy_cell_bytes};
    let mut inputs = try_funded_vec_with_capacity(sources.len(), credit.allocator())?;
    inputs.extend(sources.iter().map(|(array, _)| array.as_ref()));
    let null = estimate_null_copy_cell_bytes(field)?;
    let bound = picks.iter().try_fold(4096usize, |size, pick| {
        let cell = match pick {
            Some((page, row)) => estimate_copy_cell_bytes(field, *cell_at(&inputs, *page)?, *row)?,
            None => null,
        };
        size.checked_add(cell.checked_mul(4).ok_or_else(overflow)?).ok_or_else(overflow)
    })?;
    let mut scratch = memory.reserve(bound)?;
    let array = copy_nullable_cells(&inputs, picks)?;
    sole_charge(&mut scratch)?.settle_to(array.get_array_memory_size())?;
    Ok(Some((array, scratch)))
}

/// One row of a document column as the reference's struct writers see it.
#[derive(Clone, Copy)]
enum WriterCell<'a> { Undefined, Null, Value(&'a Value), ArrowStruct(&'a StructArray, usize), ArrowScalar }

impl<'a> WriterCell<'a> {
    fn of(value: &'a Value) -> Self { match value { Value::Null => Self::Null, Value::Undefined => Self::Undefined, value => Self::Value(value) } }
    #[allow(clippy::expect_used, clippy::unreachable, reason = "Arrow checked the column against its field and each tag against its legs when it built the page.")]
    fn arrow(field: &Field, array: &'a dyn Array, row: usize) -> Self {
        if field.data_type() == &DataType::Null {
            return if field.is_nullable() { Self::Null } else { Self::Undefined };
        }
        if array.as_union_opt().is_some() {
            let DataType::Union(legs, _) = field.data_type() else { unreachable!("Arrow union field has union legs"); };
            let leg = crate::parts::leg(legs, array, row).expect("Arrow union row names a cell of a leg");
            return Self::arrow(leg.field, leg.array, leg.row);
        }
        if array.is_null(row) { return Self::Null; }
        array.as_struct_opt().map_or(Self::ArrowScalar, |array| Self::ArrowStruct(array, row))
    }
    fn field(&self, name: &str) -> Option<Self> {
        match self {
            Self::Value(Value::Struct(fields)) => fields.get(name).map(Self::of),
            Self::ArrowStruct(array, row) => document_column(array, name).map(|(field, array)| Self::arrow(field, array.as_ref(), *row)),
            _ => None,
        }
    }
}

fn struct_backfill_depth(ty: &LogicalType) -> usize {
    match ty {
        LogicalType::Maybe(inner) => struct_backfill_depth(inner),
        LogicalType::Struct(children) => 1 + children.values().map(struct_backfill_depth).max().unwrap_or(0),
        _ => 0,
    }
}

/// The reference's writer backfills a struct key first written at row `r` into the struct's earlier rows: undefined where
/// `isNull` holds, null otherwise, and a null makes the field nullable. A non-nullable struct's undefined rows - written
/// because its own parent was null there - do not report `isNull`, so a key first seen after them becomes nullable although
/// its rows only lacked it (xtdb #4988). Union legs start empty and so have nothing to backfill; only single-typed struct
/// chains are adjusted, and only ever towards nullable.
fn backfilled_nullability(ty: LogicalType, cells: &[WriterCell<'_>]) -> LogicalType {
    let (nullable, inner) = match ty { LogicalType::Maybe(inner) => (true, *inner), other => (false, other) };
    let LogicalType::Struct(children) = inner else { return if nullable { inner.maybe() } else { inner }; };
    if cells.iter().any(non_struct_cell) {
        let inner = LogicalType::Struct(children);
        return if nullable { inner.maybe() } else { inner };
    }
    let adjusted = children.into_iter().map(|(name, child)| {
        let adjusted = backfill_child(cells, &name, child);
        (name, adjusted)
    }).collect();
    let inner = LogicalType::Struct(adjusted);
    if nullable { inner.maybe() } else { inner }
}

fn backfill_child(cells: &[WriterCell<'_>], name: &str, child: LogicalType) -> LogicalType {
    let Some(first) = cells.iter().position(|cell| cell.field(name).is_some()) else { return child; };
    let child_cells = backfill_cells(cells, name, first);
    widen_child(backfilled_nullability(child, &child_cells), &child_cells)
}

fn non_struct_cell(cell: &WriterCell<'_>) -> bool {
    matches!(cell, WriterCell::ArrowScalar) || matches!(cell, WriterCell::Value(value) if !matches!(value, Value::Struct(_)))
}

fn backfill_cells<'a>(cells: &[WriterCell<'a>], name: &str, first: usize) -> Vec<WriterCell<'a>> {
    let parent_nullable = cells.iter().take(first).any(|cell| matches!(cell, WriterCell::Null));
    cells.iter().enumerate().map(|(row, cell)| match cell {
        WriterCell::Value(Value::Struct(_)) | WriterCell::ArrowStruct(..) => cell.field(name).unwrap_or(WriterCell::Null),
        WriterCell::Undefined if shape_step::backfill_null(row, first, parent_nullable) => WriterCell::Null,
        WriterCell::Undefined | WriterCell::Null | WriterCell::Value(_) | WriterCell::ArrowScalar => WriterCell::Undefined,
    }).collect()
}

fn widen_child(child: LogicalType, cells: &[WriterCell<'_>]) -> LogicalType {
    let has_null = cells.iter().any(|cell| matches!(cell, WriterCell::Null));
    if shape_step::widen_child(has_null, matches!(child, LogicalType::Maybe(_))) { child.maybe() } else { child }
}

/// Builds a column through the kernel boundary: `bound` is drawn before `build` runs, and the new buffers are frozen under it.
fn bounded_column(memory: &Arc<MemoryBudget>, bound: usize, build: impl FnOnce() -> Result<ArrayRef>) -> Result<ArrayRef> {
    crate::kernel::run_bounded_array(&[], bound, memory, build).map(|column| Arc::clone(column.array()))
}

fn cell_at<T>(cells: &[T], row: usize) -> Result<&T> { cells.get(row).ok_or_else(|| invalid("Document cell is outside its column")) }
fn overflow() -> Anomaly { invalid("Transaction allocation exceeds address space") }
fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_SOURCE_TRANSACTION, message) }

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, StringArray, UnionArray};
    use arrow_schema::UnionFields;

    #[test]
    fn a_page_whose_union_legs_alias_one_kind_takes_the_canonical_path_not_the_mixed_one() {
        let memory = MemoryBudget::new(1 << 24);
        let alias = UnionArray::try_new(UnionFields::try_new([3, 4, 6], [
            Field::new("first", DataType::Int64, false),
            Field::new("second", DataType::Int64, false),
            Field::new("utf8", DataType::Utf8, false),
        ]).unwrap(), vec![4i8].into(), Some(vec![0i32].into()), vec![
            Arc::new(Int64Array::from(Vec::<i64>::new())),
            Arc::new(Int64Array::from(vec![7])),
            Arc::new(StringArray::from(Vec::<&str>::new())),
        ]).unwrap();
        let field = Field::new("alias", alias.data_type().clone(), false);
        let types = StructFields::from([("alias".to_owned(), from_field(&field).unwrap())]);
        let array = StructArray::new(vec![field].into(), vec![Arc::new(alias) as ArrayRef], None);
        let columns = ["alias".to_owned()];
        let rows = [StructFields::from([("alias".to_owned(), Value::I64(7))])];
        let pages = [
            DocumentPage::Arrow { array: &array, columns: &columns, types: &types },
            DocumentPage::Rows(RowDocuments { columns: &columns, rows: &rows, declared: None }),
        ];
        assert!(mixed_document_struct(&pages, 2, &memory).unwrap().is_none());
        let shaped = document_struct(pages.to_vec(), 2, &memory).unwrap();
        assert_eq!(shaped.len(), 2, "the canonical path shapes both pages");
    }
}
