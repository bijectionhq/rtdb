//! The document normaliser's shaping (pass E §2, `DocumentBatch`): row and Arrow document pages as one Arrow document
//! column, with one layout, canonical floats and the reference writer's struct backfill.
use std::borrow::Cow;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, StructArray, cast::AsArray};
use arrow_schema::{DataType, Field, UnionMode};
use rtdb_budget::credit::{Credit, try_funded_vec_with_capacity, try_push};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::{error::{Anomaly, Result}, logical::LogicalType, ordered::{OrderedSet, StructFields}, value::Value};

use super::{canonical, canonical_float_field, compatible_float_cell, copy_float_cells, float_field};
use crate::memory::sole_charge;
use crate::{ArrowCell, copy_funded_column_refs, from_field, struct_field_cell, to_field};

/// One page of documents the normaliser shapes.
#[derive(Clone, Copy)]
pub enum DocumentPage<'a> {
    /// Submitted rows.
    Rows(RowDocuments<'a>),
    /// An Arrow document column whose columns `types` declares, in the order `columns` names them; `submitted` holds the
    /// rows it was built from, where it was built from submitted rows.
    Arrow { array: &'a StructArray, columns: &'a [String], types: &'a StructFields<LogicalType>, submitted: Option<RowDocuments<'a>> },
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
            Self::Arrow { columns, submitted, .. } => submitted.map_or(*columns, |rows| rows.columns),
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
pub fn document_struct(mut lists: Vec<DocumentPage<'_>>, length: usize, memory: &Arc<MemoryBudget>) -> Result<ArrayRef> {
    let all_submitted = lists.len() > 1 && lists.iter().all(|list| {
        matches!(list, DocumentPage::Arrow { submitted: Some(_), .. })
    });
    if !all_submitted {
        if lists.len() > 1 {
            for list in &mut lists {
                if let DocumentPage::Arrow { submitted: Some(rows), .. } = *list {
                    *list = DocumentPage::Rows(rows);
                }
            }
        }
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
    }
    canonical_document_struct(&lists, length, memory)
}



fn mixed_document_struct(lists: &[DocumentPage<'_>], length: usize, memory: &Arc<MemoryBudget>) -> Result<Option<ArrayRef>> {
    let names = lists.iter().flat_map(DocumentPage::columns).collect::<OrderedSet<_>>();
    let mut layout = Vec::with_capacity(names.len());
    for name in names {
        let mut ty = LogicalType::Nothing;
        let mut present = 0;
        for list in lists {
            match list {
                DocumentPage::Arrow { array, .. } => {
                    if let Some((field, _)) = document_column(array, name) {
                        let Some(actual) = document_relayout_type(field)? else { return Ok(None); };
                        if !canonical_union_layouts(field) { return Ok(None); }
                        if ty != actual { ty = ty.join(&actual); }
                        present += list.len();
                    }
                }
                DocumentPage::Rows(documents) => {
                    if let Some(declared) = documents.declared.and_then(|columns| columns.get(name)) {
                        if &ty != declared { ty = ty.join(declared); }
                    }
                    for value in documents.rows.iter().filter_map(|row| row.get(name)) {
                        let actual = value.logical_type();
                        if ty != actual { ty = ty.join(&actual); }
                        present += 1;
                    }
                }
            }
        }
        if present < length || present == 0 { ty = ty.maybe(); }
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
            let mut names = OrderedSet::with_capacity(fields.len());
            from_field(field).is_ok_and(|ty| matches!(ty, LogicalType::Union(_)))
                && fields.iter().all(|(_, field)| {
                    canonical_union_layouts(field) && from_field(field)
                        .and_then(|ty| crate::leg_name(&ty)).is_ok_and(|name| names.insert(name))
                })
        }
        DataType::Struct(fields) => fields.iter().all(|field| canonical_union_layouts(field)),
        DataType::List(field) | DataType::FixedSizeList(field, _) => canonical_union_layouts(field),
        _ => true,
    }
}

/// One Arrow document column of Arrow `pages`, `length` rows in all, where their layouts align; `None` where a page's
/// layout does not.
pub fn arrow_document_struct(pages: &[&StructArray], length: usize, memory: &Arc<MemoryBudget>) -> Result<Option<ArrayRef>> {
    let Some(first) = pages.first() else { return Ok(None); };
    if pages.len() == 1 {
        let bound = first.get_array_memory_size().checked_add(4096).ok_or_else(overflow)?;
        return bounded_column(memory, bound, || Ok(Arc::new((*first).clone()))).map(Some);
    }

    let mut layout = StructFields::<Field>::new();
    for page in pages {
        for field in page.fields() {
            let Some(previous) = layout.get(field.name()) else {
                layout.insert(field.name().clone(), field.as_ref().clone());
                continue;
            };
            let merged = if previous.data_type() == field.data_type() && previous.metadata() == field.metadata() {
                previous.clone().with_nullable(previous.is_nullable() || field.is_nullable())
            } else if previous.data_type() == &DataType::Null && previous.is_nullable() {
                field.as_ref().clone().with_nullable(true)
            } else if field.data_type() == &DataType::Null && field.is_nullable() {
                previous.clone().with_nullable(true)
            } else if let Some(merged) = merge_document_fields(previous, field)? {
                merged
            } else {
                return Ok(None);
            };
            layout.insert(field.name().clone(), merged);
        }
    }
    let mut output_layout = Vec::with_capacity(layout.len());
    for (name, field) in layout {
        let nullable = field.is_nullable() || pages.iter().any(|page| page.column_by_name(&name).is_none());
        let field = if nullable && matches!(field.data_type(), DataType::Union(..)) {
            let Some(logical) = document_relayout_type(&field)? else { return Ok(None) };
            to_field(name, &logical.maybe())?
        } else {
            field.with_nullable(nullable)
        };
        if pages.iter().any(|page| document_column(page, field.name()).is_some_and(|(source, _)| {
            source.data_type() != field.data_type() && !canonical_union_layouts(source)
        })) {
            return Ok(None);
        }
        output_layout.push(field);
    }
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

pub(super) fn document_column<'a>(page: &'a StructArray, name: &str) -> Option<(&'a Field, &'a ArrayRef)> {
    page.fields().iter().zip(page.columns()).find(|(field, _)| field.name() == name).map(|(field, array)| (field.as_ref(), array))
}

fn align_document_column(page: &StructArray, field: &Field, selection: Option<&Arc<MemoryBudget>>, scratch: &mut Vec<Arc<MemoryReservation>>) -> Result<ArrayRef> {
    let union = matches!(field.data_type(), DataType::Union(..));
    match (document_column(page, field.name()), selection) {
        (Some((source, column)), _) if source.data_type() == field.data_type() => Ok(Arc::clone(column)),
        (Some((source, column)), Some(selection)) if source.data_type() != &DataType::Null => {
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
        (Some((source, column)), _) if source.data_type() != &DataType::Null || union => {
            crate::relayout_arrow_column(Arc::clone(column), source, field).map(|(_, column)| column)
        }
        (None, _) if union => {
            let null = Field::new(field.name(), DataType::Null, true);
            let array = Arc::new(arrow_array::NullArray::new(page.len()));
            crate::relayout_arrow_column(array, &null, field).map(|(_, column)| column)
        }
        _ => Ok(arrow_array::new_null_array(field.data_type(), page.len())),
    }
}

fn document_column_bound(page: &StructArray, field: &Field) -> Result<usize> {
    let selected = contains_fixed_size_list(field.data_type());
    let bytes = match document_column(page, field.name()) {
        Some((source, _)) if selected && (source.data_type() != &DataType::Null || source.data_type() == field.data_type()) => 0,
        Some((source, column)) if source.data_type() == field.data_type() => column.get_array_memory_size(),
        Some((source, column)) if source.data_type() != &DataType::Null || matches!(field.data_type(), DataType::Union(..)) => {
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
                supported_field(field) && (!field.is_nullable() || field.data_type() == &DataType::Null)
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
        if let Self::Arrow { cell, declared: Some(declared) } = self
            && **declared != LogicalType::Nothing
            && (canonical::selectable(cell.field)
                || !cell.array.is_null(cell.row) && canonical::selectable_present_struct(cell.field))
            && let Ok(scratch) = cell.observed_type_bytes().and_then(|bytes| memory.reserve(bytes))
            && crate::validate_readable_cell(cell.field, cell.array, declared, cell.row, memory).is_ok()
            && let Ok(observed) = cell.observed_type() {
            drop(scratch);
            return Ok(observed);
        }
        let _scratch = memory.reserve(self.bound()?)?;
        Ok(self.value()?.logical_type())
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
    if !canonical_float_field(target) || !cells.iter().any(|cell| matches!(cell, Some(DocumentCell::Arrow { .. }))) {
        return Ok(None);
    }
    if cells.iter().any(|cell| matches!(cell, Some(DocumentCell::Arrow { cell, declared }) if !compatible_float_cell(*cell, *declared))) {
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
            let submitted = match list {
                DocumentPage::Rows(documents) => Some(*documents),
                DocumentPage::Arrow { submitted, .. } => *submitted,
            };
            match (submitted, list) {
                (Some(documents), _) => {
                    if let Some(declared) = documents.declared.and_then(|columns| columns.get(name))
                        && ty != *declared {
                        ty = ty.join(declared);
                    }
                    cells.extend(documents.rows.iter().map(|row| row.get(name).map(|value| DocumentCell::Value(Cow::Borrowed(value)))));
                }
                (None, DocumentPage::Arrow { array: page, types, .. }) => {
                    if let Some((field, array)) = document_column(page, name) {
                        let declared = types.get(name).ok_or_else(|| invalid("Document column has no logical type"))?;
                        if &ty != declared {
                            ty = ty.join(declared);
                        }
                        for row in 0..array.len() {
                            cells.push(Some(DocumentCell::Arrow { cell: ArrowCell { field, array: array.as_ref(), row }, declared: Some(declared) }));
                        }
                    } else {
                        cells.extend(std::iter::repeat_with(|| None).take(list.len()));
                    }
                }
                (None, DocumentPage::Rows(_)) => return Err(invalid("Row documents retain their submitted layout")),
            }
            for cell in cells.iter().skip(start).flatten() {
                let actual = cell.observed_type(memory)?;
                if ty != actual { ty = ty.join(&actual); }
                present = present.checked_add(1).ok_or_else(overflow)?;
            }
        }
        if present < length || present == 0 { ty = ty.maybe(); }
        if struct_backfill_depth(&ty) == 0
            && let Ok(field) = to_field(name, &ty)
            && let Ok(Some((array, _writer))) = coalesce_submitted_numeric_lists(lists, &field, memory)
            && let Ok(column) = bounded_column(memory, array.get_array_memory_size(), || Ok(array)) {
            columns.push(column);
            schema.push(Arc::new(field));
            continue;
        }
        let cells = cells.iter().map(Option::as_ref).collect::<Vec<_>>();
        let (field, column) = canonical_cells(name, ty, &cells, memory)?;
        schema.push(field);
        columns.push(column);
    }
    crate::build_struct_array(schema.into(), &columns, length, None).map_err(|error| invalid(error.to_string()))
}

fn gather_document_column(
    field: &Field, ty: &LogicalType, cells: &[Option<&DocumentCell<'_>>], memory: &Arc<MemoryBudget>,
) -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
    use crate::{copy_nullable_cells, estimate_copy_cell_bytes, estimate_null_copy_cell_bytes};

    if !ty.is_unencoded()
        || !cells.iter().flatten().any(|cell| matches!(cell, DocumentCell::Arrow { .. })) {
        return Ok(None);
    }
    let exact_present_structs = !canonical::selectable(field);
    if exact_present_structs && (!canonical::selectable_present_struct(field) || !cells.iter().all(|cell| {
        matches!(cell, Some(DocumentCell::Arrow { cell, .. }) if cell.field == field && !cell.array.is_null(cell.row))
    })) {
        return Ok(None);
    }
    let credit = Credit::new(memory);
    let mut sources = try_funded_vec_with_capacity(cells.len(), credit.allocator())?;
    let mut picks = try_funded_vec_with_capacity(cells.len(), credit.allocator())?;
    let mut previous = None;
    // copy_evaluated_cells clears packed null payloads when it joins multiple chunks.
    let packed_null_bytes = cells.len() <= 128;
    let row_values = || cells.iter().flatten().filter_map(|cell| match cell { DocumentCell::Value(value) => Some(value.as_ref()), _ => None });
    if row_values().next().is_some() {
        let mut values = try_funded_vec_with_capacity(cells.len(), credit.allocator())?;
        values.extend(row_values());
        let array = Arc::clone(copy_funded_column_refs(ty, &values, memory)?.array());
        if !(0..array.len()).all(|row| canonical::selectable_cell(ArrowCell { field, array: array.as_ref(), row }, packed_null_bytes)) {
            return Ok(None);
        }
        sources.push((array, None));
    }
    let mut next_value = 0;
    for cell in cells {
        match cell {
            None => picks.push(None),
            Some(DocumentCell::Value(_)) => {
                picks.push(Some((0, next_value)));
                next_value += 1;
            }
            Some(DocumentCell::Arrow { cell: selected, .. }) => {
                let ArrowCell { field: source, array: column, row } = *selected;
                if (!exact_present_structs && !canonical::selectable(source)) || !canonical::selectable_cell(*selected, packed_null_bytes) {
                    return Ok(None);
                }
                if previous.is_none_or(|prior| !std::ptr::eq(prior, column)) {
                    let Some(aligned) = canonical::align(&arrow_array::make_array(column.to_data()), source, field, memory)? else {
                        return Ok(None);
                    };
                    sources.push(aligned);
                    previous = Some(column);
                }
                picks.push(Some((sources.len() - 1, row)));
            }
        }
    }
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
    let array = copy_nullable_cells(&inputs, &picks)?;
    sole_charge(&mut scratch)?.shrink_to(array.get_array_memory_size())?;
    Ok(Some((array, scratch)))
}




fn coalesce_submitted_numeric_lists(
    lists: &[DocumentPage<'_>], field: &Field, memory: &Arc<MemoryBudget>,
) -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
    let DataType::List(element) = field.data_type() else { return Ok(None); };
    if lists.len() < 2 || !field.metadata().is_empty()
        || !rtdb_value::list_value::ListValue::supports_numeric_arrow(element) {
        return Ok(None);
    }
    fn submitted_page<'a>(list: &DocumentPage<'a>) -> Option<&'a StructArray> {
        match *list {
            DocumentPage::Arrow { array, submitted: Some(_), .. } => Some(array),
            _ => None,
        }
    }
    let Some(pages) = lists.iter().map(submitted_page).collect::<Option<Vec<_>>>() else { return Ok(None); };
    from_field(field)?;
    let bound = pages.iter().try_fold(4096usize, |bytes, page| {
        bytes.checked_add(document_column_bound(page, field)?).ok_or_else(overflow)
    })?;
    let mut reservation = memory.reserve(bound)?;
    let columns = pages.iter().map(|page| align_document_column(page, field, None, &mut Vec::new()))
        .collect::<Result<Vec<_>>>()?;
    let counts = columns.iter().try_fold((0usize, 0i32), |(rows, children), column| {
        if column.data_type() != field.data_type() { return None; }
        let offsets = column.as_list::<i32>().value_offsets();
        Some((rows.checked_add(column.len())?, children.checked_add(offsets.last()? - offsets.first()?)?))
    });
    let Some((rows, _)) = counts else { return Ok(None); };
    let credit = Credit::new(memory);
    let mut inputs = try_funded_vec_with_capacity(columns.len(), credit.allocator())?;
    inputs.extend(columns.iter().map(|column| column.as_ref()));
    let mut picks = try_funded_vec_with_capacity(rows, credit.allocator())?;
    for (page, column) in inputs.iter().enumerate() {
        for row in 0..column.len() {
            try_push(&mut picks, (page, row))?;
        }
    }
    let selection_bound = crate::kernel::interleave_arrays_bound(&inputs, &picks)?;
    let selection = memory.reserve(selection_bound)?;
    let array = crate::copy_selected_cells(&inputs, &picks)?;
    drop(picks);
    drop(inputs);
    drop(columns);
    drop(selection);
    sole_charge(&mut reservation)?.shrink_to(array.get_array_memory_size())?;
    Ok(Some((array, reservation)))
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
        if let Some(union) = array.as_union_opt() {
            let id = union.type_id(row);
            let DataType::Union(legs, _) = field.data_type() else { unreachable!("Arrow union field has union legs"); };
            let leg = legs.iter().find(|(tag, _)| *tag == id).expect("Arrow union tag has a field").1;
            return Self::arrow(leg, union.child(id).as_ref(), union.value_offset(row));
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
    if cells.iter().any(|cell| matches!(cell, WriterCell::ArrowScalar) || matches!(cell, WriterCell::Value(value) if !matches!(value, Value::Struct(_)))) {
        let inner = LogicalType::Struct(children);
        return if nullable { inner.maybe() } else { inner };
    }
    let adjusted = children.into_iter().map(|(name, child)| {
        let first = cells.iter().position(|cell| cell.field(&name).is_some());
        let child_cells = match first {
            None => return (name, child),
            Some(first) => {
                let parent_nullable = cells.iter().take(first).any(|cell| matches!(cell, WriterCell::Null));
                cells.iter().enumerate().map(|(row, cell)| match (row < first, cell) {
                    (_, WriterCell::Value(Value::Struct(_)) | WriterCell::ArrowStruct(..)) => cell.field(&name).unwrap_or(WriterCell::Null),
                    (true, WriterCell::Undefined) if !parent_nullable => WriterCell::Null,
                    (_, WriterCell::Undefined | WriterCell::Null) => WriterCell::Undefined,
                    (_, WriterCell::Value(_) | WriterCell::ArrowScalar) => WriterCell::Undefined,
                }).collect::<Vec<_>>()
            }
        };
        let child = backfilled_nullability(child, &child_cells);
        let child = if child_cells.iter().any(|cell| matches!(cell, WriterCell::Null)) && !matches!(child, LogicalType::Maybe(_)) { child.maybe() } else { child };
        (name, child)
    }).collect();
    let inner = LogicalType::Struct(adjusted);
    if nullable { inner.maybe() } else { inner }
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
            DocumentPage::Arrow { array: &array, columns: &columns, types: &types, submitted: None },
            DocumentPage::Rows(RowDocuments { columns: &columns, rows: &rows, declared: None }),
        ];
        assert!(mixed_document_struct(&pages, 2, &memory).unwrap().is_none());
        let shaped = document_struct(pages.to_vec(), 2, &memory).unwrap();
        assert_eq!(shaped.len(), 2, "the canonical path shapes both pages");
    }
}
