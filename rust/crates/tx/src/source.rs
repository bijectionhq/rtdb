//! Document shaping: row and Arrow documents as one owned Arrow document column.
use rtdb_value::ordered::StructFields;
use std::borrow::Cow;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, StructArray, cast::AsArray};
use arrow_schema::{DataType, Field, UnionMode};
use rtdb_columnar::{ArrowCell, FundedBatch, copy_funded_column_refs, from_field, read_value, struct_field_cell, to_field};
use rtdb_budget::credit::{Credit, try_funded_vec_with_capacity, try_push};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::{error::{Anomaly, Result}, id::{EntityId, TableRef}, logical::LogicalType, ordered::OrderedSet, value::Value};

use crate::{ArrowDocuments, Documents};
use crate::values::{DecodedDocumentLayout, contains_fixed_size_list};
use rtdb_columnar::documents::{canonical_float_field, compatible_float_cell, copy_float_cells, float_field};

pub(crate) mod canonical;

#[derive(Clone, Copy)]
enum SourceDocuments<'a> {
    Rows(&'a Documents),
    Arrow(&'a ArrowDocuments),
}

impl SourceDocuments<'_> {
    fn columns(&self) -> &[String] {
        match self {
            Self::Rows(documents) => documents.columns(),
            Self::Arrow(documents) => documents.submitted_rows().map_or_else(|| documents.columns(), Documents::columns),
        }
    }
    fn len(&self) -> usize {
        match self { Self::Rows(documents) => documents.rows().len(), Self::Arrow(documents) => documents.array().len() }
    }
}


pub(crate) fn document_id(document: &StructFields<Value>, memory: &Arc<MemoryBudget>) -> Result<EntityId> {
    if let Some(id) = document.get("_id").filter(|id| !matches!(id, Value::Null | Value::Undefined)) {
        return id.entity_id();
    }
    let bound = document.iter().try_fold(4096usize, |bytes, (key, value)| {
        let key_bytes = key.len().checked_mul(8).ok_or_else(overflow)?;
        let value_bytes = value.text_allocation_bound()?;
        bytes.checked_add(key_bytes).and_then(|bytes| bytes.checked_add(value_bytes)).ok_or_else(overflow)
    })?;
    let _scratch = memory.reserve(bound)?;
    let doc = rtdb_value::canonical_size::document_to_diagnostic_json(document)?;
    Err(Anomaly::incorrect("missing-id", "missing '_id'").with_context("doc", doc))
}

fn document_struct(mut lists: Vec<SourceDocuments<'_>>, length: usize, memory: &Arc<MemoryBudget>) -> Result<ArrayRef> {
    let all_submitted = lists.len() > 1 && lists.iter().all(|list| {
        matches!(list, SourceDocuments::Arrow(documents) if documents.submitted_rows().is_some())
    });
    if !all_submitted {
        if lists.len() > 1 {
            for list in &mut lists {
                if let SourceDocuments::Arrow(documents) = list
                    && let Some(rows) = documents.submitted_rows() {
                    *list = SourceDocuments::Rows(rows);
                }
            }
        }
        let arrow = lists.iter().map(|list| match list {
            SourceDocuments::Arrow(documents) => Some(documents.array()),
            SourceDocuments::Rows(_) => None,
        }).collect::<Option<Vec<_>>>();
        if let Some(pages) = arrow
            && let Some(structs) = arrow_document_struct(&pages, length, memory)? {
            return Ok(structs);
        }
        if lists.iter().any(|list| matches!(list, SourceDocuments::Arrow(_)))
            && let Some(structs) = mixed_document_struct(&lists, length, memory)? {
            return Ok(structs);
        }
    }
    canonical_document_struct(&lists, length, memory)
}



fn mixed_document_struct(lists: &[SourceDocuments<'_>], length: usize, memory: &Arc<MemoryBudget>) -> Result<Option<ArrayRef>> {
    let names = lists.iter().flat_map(SourceDocuments::columns).collect::<OrderedSet<_>>();
    let mut layout = Vec::with_capacity(names.len());
    for name in names {
        let mut ty = LogicalType::Nothing;
        let mut present = 0;
        for list in lists {
            match list {
                SourceDocuments::Arrow(documents) => {
                    if let Some((field, _)) = document_column(documents.array(), name) {
                        let Some(actual) = document_relayout_type(field)? else { return Ok(None); };
                        if !canonical_union_layouts(field) { return Ok(None); }
                        if ty != actual { ty = ty.join(&actual); }
                        present += list.len();
                    }
                }
                SourceDocuments::Rows(documents) => {
                    if let Some(declared) = documents.declared_types().and_then(|columns| columns.get(name)) {
                        if &ty != declared { ty = ty.join(declared); }
                    }
                    for value in documents.rows().iter().filter_map(|row| row.get(name)) {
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
                    SourceDocuments::Arrow(documents) => document_column(documents.array(), name),
                    SourceDocuments::Rows(_) => None,
                };
                (0..list.len()).map(move |row| match list {
                    SourceDocuments::Rows(documents) => documents.rows()[row].get(name).map_or(WriterCell::Null, WriterCell::of),
                    SourceDocuments::Arrow(_) => column.map_or(WriterCell::Null, |(field, array)| WriterCell::arrow(field, array, row)),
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
                SourceDocuments::Rows(_) => 0,
                SourceDocuments::Arrow(documents) => document_column_bound(documents.array(), &field)?,
            };
            bytes.checked_add(size).ok_or_else(overflow)
        })?;
        columns.push(write_document_column(memory, &field, bound, |selection, scratch| {
            lists.iter().map(|list| match list {
                SourceDocuments::Rows(documents) => {
                    let values = documents.rows().iter().map(|row| struct_field_cell(row, field.name(), &ty)).collect::<Vec<_>>();
                    copy_funded_column_refs(&ty, &values, memory).map(|column| Arc::clone(column.array()))
                }
                SourceDocuments::Arrow(documents) => align_document_column(documents.array(), &field, selection, scratch),
            }).collect()
        })?);
        fields.push(Arc::new(field));
    }
    rtdb_columnar::build_struct_array(fields.into(), &columns, length, None).map(Some)
}

fn canonical_union_layouts(field: &Field) -> bool {
    match field.data_type() {
        DataType::Union(fields, UnionMode::Dense) => {
            let mut names = OrderedSet::with_capacity(fields.len());
            from_field(field).is_ok_and(|ty| matches!(ty, LogicalType::Union(_)))
                && fields.iter().all(|(_, field)| {
                    canonical_union_layouts(field) && from_field(field)
                        .and_then(|ty| rtdb_columnar::leg_name(&ty)).is_ok_and(|name| names.insert(name))
                })
        }
        DataType::Struct(fields) => fields.iter().all(|field| canonical_union_layouts(field)),
        DataType::List(field) | DataType::FixedSizeList(field, _) => canonical_union_layouts(field),
        _ => true,
    }
}

fn arrow_document_struct(pages: &[&StructArray], length: usize, memory: &Arc<MemoryBudget>) -> Result<Option<ArrayRef>> {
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
    rtdb_columnar::build_struct_array(fields.into(), &columns, length, None).map(Some)
}

fn document_column<'a>(page: &'a StructArray, name: &str) -> Option<(&'a Field, &'a ArrayRef)> {
    page.fields().iter().zip(page.columns()).find(|(field, _)| field.name() == name).map(|(field, array)| (field.as_ref(), array))
}

fn align_document_column(page: &StructArray, field: &Field, selection: Option<&Arc<MemoryBudget>>, scratch: &mut Vec<Arc<MemoryReservation>>) -> Result<ArrayRef> {
    let union = matches!(field.data_type(), DataType::Union(..));
    match document_column(page, field.name()) {
        Some((source, column)) if source.data_type() == field.data_type() => Ok(Arc::clone(column)),
        Some((source, column)) if selection.is_some() && source.data_type() != &DataType::Null => {
            let selection = selection.expect("selected source layout has an allocation budget");
            let base = source.size().checked_mul(8).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(overflow)?;
            let bound = (0..column.len()).try_fold(base, |bytes, row| {
                rtdb_columnar::estimate_copy_cell_bytes(source, column.as_ref(), row)?.checked_mul(2)
                    .and_then(|cell| bytes.checked_add(cell)).ok_or_else(overflow)
            })?;
            scratch.push(selection.reserve(bound)?);
            let rows = (0..column.len()).map(|row| (0, row)).collect::<Vec<_>>();
            let column = rtdb_columnar::copy_selected_cells(&[column.as_ref()], &rows)?;
            scratch.push(selection.reserve(rtdb_columnar::arrow_relayout_bound(column.as_ref(), source, field)?)?);
            rtdb_columnar::relayout_arrow_column(column, source, field).map(|(_, column)| column)
        }
        Some((source, column)) if source.data_type() != &DataType::Null || union => {
            rtdb_columnar::relayout_arrow_column(Arc::clone(column), source, field).map(|(_, column)| column)
        }
        None if union => {
            let null = Field::new(field.name(), DataType::Null, true);
            let array = Arc::new(arrow_array::NullArray::new(page.len()));
            rtdb_columnar::relayout_arrow_column(array, &null, field).map(|(_, column)| column)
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
                .checked_add(rtdb_columnar::arrow_relayout_bound(column.as_ref(), source, field)?).ok_or_else(overflow)?
        }
        _ => rtdb_columnar::estimate_null_copy_cell_bytes(field)?.checked_mul(page.len()).ok_or_else(overflow)?,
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
        let combined = rtdb_columnar::kernel::concat_from_arrays(&inputs, memory)?;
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
            rtdb_columnar::estimate_event_copy_cell_bytes(field, array.as_ref(), row)?.checked_mul(2)
                .and_then(|cell| bytes.checked_add(cell)).ok_or_else(overflow)
        })
    })?;
    bounded_column(memory, bound, || {
        let inputs = columns.iter().map(|array| array.as_ref()).collect::<Vec<_>>();
        let mut cells = Vec::with_capacity(rows);
        cells.extend(inputs.iter().enumerate().flat_map(|(source, array)| (0..array.len()).map(move |row| Some((source, row)))));
        rtdb_columnar::copy_event_cells(&inputs, &cells)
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
        rtdb_columnar::documents::compatible_document_metadata(field) && match field.data_type() {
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

pub fn owned_row_documents(documents: &Documents, memory: &Arc<MemoryBudget>) -> Result<ArrowDocuments> {
    let metadata = memory.reserve(4096)?;
    let array = canonical_document_struct(&[SourceDocuments::Rows(documents)], documents.rows().len(), memory)?;
    own_documents(array, metadata, memory)
}

pub fn coalesce_arrow_documents(mut pages: Vec<ArrowDocuments>, memory: &Arc<MemoryBudget>) -> Result<ArrowDocuments> {
    if pages.len() == 1 { return Ok(pages.pop().expect("The document group has one page")); }
    let metadata = memory.reserve(4096)?;
    let length = pages.iter().map(ArrowDocuments::row_count).try_fold(0, next_document_offset)? as usize;
    let documents = pages.iter().map(ArrowDocuments::array).collect::<Vec<_>>();
    let array = if let Some(array) = arrow_document_struct(&documents, length, memory)? {
        array
    } else {
        document_struct(pages.iter().map(SourceDocuments::Arrow).collect(), length, memory)?
    };
    own_documents(array, metadata, memory)
}

/// Its columns already own their funded buffers; `metadata` funds the document struct's own descriptors.
fn own_documents(array: ArrayRef, metadata: Arc<MemoryReservation>, memory: &Arc<MemoryBudget>) -> Result<ArrowDocuments> {
    let batch = FundedBatch::admit_transport(RecordBatch::from(array.as_struct().clone()), metadata, None)?;
    let array = StructArray::from(batch.as_record_batch().clone());
    let layout = DecodedDocumentLayout::new(array.fields(), memory)?;
    ArrowDocuments::from_source(&array, layout, batch.retained_bytes(), memory)?
        .ok_or_else(|| invalid("Document array contains a null row"))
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
                    Some(logical) => rtdb_columnar::read_value_as(logical, cell.field, cell.array, cell.row)?,
                    None => rtdb_columnar::read_value(cell.field, cell.array, cell.row)?,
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
            && rtdb_columnar::validate_readable_cell(cell.field, cell.array, declared, cell.row, memory).is_ok()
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
            Self::Arrow { cell, .. } => rtdb_columnar::estimate_read_cell_bytes(cell.field, cell.array, cell.row),
        }
    }

    fn writer(&self) -> WriterCell<'_> {
        match self {
            Self::Value(value) => WriterCell::of(value),
            Self::Arrow { cell, .. } => WriterCell::arrow(cell.field, cell.array, cell.row),
        }
    }
}

pub fn owned_projected_documents(
    names: &[String], rows: &[Vec<DocumentCell<'_>>], memory: &Arc<MemoryBudget>,
) -> Result<ArrowDocuments> {
    let metadata = memory.reserve(4096)?;
    let _inventory = memory.reserve(canonical_cells_bound(rows.len())?)?;
    let mut schema = Vec::with_capacity(names.len());
    let mut columns = Vec::with_capacity(names.len());
    for (position, name) in names.iter().enumerate() {
        let cells = rows.iter().map(|row| Some(&row[position])).collect::<Vec<_>>();
        let mut ty = LogicalType::Nothing;
        for cell in cells.iter().flatten() {
            let actual = cell.observed_type(memory)?;
            if ty != actual { ty = ty.join(&actual); }
        }
        let (field, column) = canonical_cells(name, ty, &cells, memory)?;
        schema.push(field);
        columns.push(column);
    }
    let array = rtdb_columnar::build_struct_array(schema.into(), &columns, rows.len(), None)?;
    own_documents(array, metadata, memory)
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
        rtdb_columnar::copy_evaluated_cells(&ty, cells.len(), memory,
            |row| cells[row].map_or(Ok(0), DocumentCell::bound),
            |row| cells[row].map_or_else(|| Ok(missing.clone()), |cell| cell.value().map(Cow::into_owned)),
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
    let (values, _rows) = rtdb_columnar::copy_evaluated_cells(ty, row_values.len(), memory,
        |row| row_values[row].retained_bytes(), |row| Ok(row_values[row].clone()))?;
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

fn canonical_document_struct(
    lists: &[SourceDocuments<'_>], length: usize, memory: &Arc<MemoryBudget>,
) -> Result<ArrayRef> {
    let names = lists.iter().flat_map(SourceDocuments::columns).collect::<OrderedSet<_>>();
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
                SourceDocuments::Rows(documents) => Some(*documents),
                SourceDocuments::Arrow(documents) => documents.submitted_rows(),
            };
            match (submitted, list) {
                (Some(documents), _) => {
                    if let Some(declared) = documents.declared_types().and_then(|columns| columns.get(name))
                        && ty != *declared {
                        ty = ty.join(declared);
                    }
                    cells.extend(documents.rows().iter().map(|row| row.get(name).map(|value| DocumentCell::Value(Cow::Borrowed(value)))));
                }
                (None, SourceDocuments::Arrow(documents)) => {
                    if let Some((field, array)) = document_column(documents.array(), name) {
                        let declared = documents.column_type(name).ok_or_else(|| invalid("Document column has no logical type"))?;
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
                (None, SourceDocuments::Rows(_)) => unreachable!("row documents retain their submitted layout"),
            }
            for cell in cells[start..].iter().flatten() {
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
    rtdb_columnar::build_struct_array(schema.into(), &columns, length, None).map_err(|error| invalid(error.to_string()))
}

fn gather_document_column(
    field: &Field, ty: &LogicalType, cells: &[Option<&DocumentCell<'_>>], memory: &Arc<MemoryBudget>,
) -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
    use rtdb_columnar::{copy_nullable_cells, estimate_copy_cell_bytes, estimate_null_copy_cell_bytes};

    if ty.unencoded() != *ty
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
            Some((page, row)) => estimate_copy_cell_bytes(field, inputs[*page], *row)?,
            None => null,
        };
        size.checked_add(cell.checked_mul(4).ok_or_else(overflow)?).ok_or_else(overflow)
    })?;
    let mut scratch = memory.reserve(bound)?;
    let array = copy_nullable_cells(&inputs, &picks)?;
    Arc::get_mut(&mut scratch).expect("The document gather owns its output")
        .shrink_to(array.get_array_memory_size())?;
    Ok(Some((array, scratch)))
}




fn coalesce_submitted_numeric_lists(
    lists: &[SourceDocuments<'_>], field: &Field, memory: &Arc<MemoryBudget>,
) -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
    let DataType::List(element) = field.data_type() else { return Ok(None); };
    if lists.len() < 2 || !field.metadata().is_empty()
        || !rtdb_value::list_value::ListValue::supports_numeric_arrow(element) {
        return Ok(None);
    }
    fn submitted_page<'a>(list: &SourceDocuments<'a>) -> Option<&'a StructArray> {
        match *list {
            SourceDocuments::Arrow(documents) if documents.submitted_rows().is_some() => Some(documents.array()),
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
    let selection_bound = rtdb_columnar::kernel::interleave_arrays_bound(&inputs, &picks)?;
    let selection = memory.reserve(selection_bound)?;
    let array = rtdb_columnar::copy_selected_cells(&inputs, &picks)?;
    drop(picks);
    drop(inputs);
    drop(columns);
    drop(selection);
    Arc::get_mut(&mut reservation).expect("Coalescing owns the column reservation").shrink_to(array.get_array_memory_size())?;
    Ok(Some((array, reservation)))
}

fn next_document_offset(offset: i32, length: usize) -> Result<i32> {
    let length = i32::try_from(length).map_err(|_| overflow())?;
    offset.checked_add(length).ok_or_else(overflow)
}

/// One row of a document column as the reference's struct writers see it.
#[derive(Clone, Copy)]
enum WriterCell<'a> { Undefined, Null, Value(&'a Value), ArrowStruct(&'a StructArray, usize), ArrowScalar }

impl<'a> WriterCell<'a> {
    fn of(value: &'a Value) -> Self { match value { Value::Null => Self::Null, Value::Undefined => Self::Undefined, value => Self::Value(value) } }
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
                let parent_nullable = cells[..first].iter().any(|cell| matches!(cell, WriterCell::Null));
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
    rtdb_columnar::kernel::run_bounded_array(&[], bound, memory, build).map(|column| Arc::clone(column.array()))
}

pub fn table_name(table: &TableRef) -> String { format!("{}/{}", table.schema, table.table) }
fn overflow() -> Anomaly { invalid("Transaction allocation exceeds address space") }
fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::incorrect("rtdb.tx/invalid-source-transaction", message) }

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ListArray, UnionArray};
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use arrow_schema::{Schema, UnionFields};
    use rtdb_columnar::{build_array, copy_array};
    use rtdb_value::logical::{ListKind, ScalarType};

    fn budget() -> Arc<MemoryBudget> { MemoryBudget::new(128 * 1024 * 1024) }

    #[test]
    fn a_tagged_null_in_a_uuid_id_column_reports_a_missing_id() {
        let memory = budget();
        let values = [Value::Uuid([3; 16]), Value::Null, Value::I64(1)];
        let logical = LogicalType::join_all(&values.iter().map(Value::logical_type).collect::<Vec<_>>());
        let fields = vec![to_field("_id", &logical).unwrap()].into();
        let array = rtdb_columnar::copy_array(&logical, &values).unwrap();
        let layout = DecodedDocumentLayout::new(&fields, &memory).unwrap();
        let array = rtdb_columnar::build_struct_array(fields, &[array], values.len(), None).unwrap();
        let documents = ArrowDocuments::from_source(array.as_struct(), layout, array.get_array_memory_size(), &memory).unwrap().unwrap();
        let reader = documents.id_reader().unwrap();

        let error = documents.with_entity_id(1, reader.as_ref(), &memory, |_| ()).unwrap_err();

        assert_eq!(error.code, "missing-id");
        assert!(error.context.contains_key("doc"));
    }

    #[test]
    fn arrow_document_batches_combine_missing_columns_in_first_seen_order() {
        let memory = budget();
        let first = StructArray::try_new(
            vec![Field::new("a", DataType::Utf8, false), Field::new("_id", DataType::Int64, false)].into(),
            vec![Arc::new(arrow_array::StringArray::from(vec!["left"])), Arc::new(arrow_array::Int64Array::from(vec![1]))],
            None,
        ).unwrap();
        let second = StructArray::try_new(
            vec![Field::new("_id", DataType::Int64, false), Field::new("b", DataType::Boolean, false)].into(),
            vec![Arc::new(arrow_array::Int64Array::from(vec![2, 3])), Arc::new(arrow_array::BooleanArray::from(vec![true, false]))],
            None,
        ).unwrap();
        let pages = [&first, &second].map(|page| {
            let layout = DecodedDocumentLayout::new(page.fields(), &memory).unwrap();
            ArrowDocuments::from_source(page, layout, page.get_array_memory_size(), &memory).unwrap().unwrap()
        });

        let result = coalesce_arrow_documents(pages.to_vec(), &memory).unwrap();

        assert_eq!(result.row_count(), 3);
        let values = result.array();
        assert_eq!(values.fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>(), ["a", "_id", "b"]);
        assert_eq!(read_value(&values.fields()[0], values.column(0).as_ref(), 0).unwrap(), Value::Utf8("left".into()));
        assert!(values.column(0).is_null(1));
        assert!(values.column(2).is_null(0));
        assert_eq!(read_value(&values.fields()[2], values.column(2).as_ref(), 1).unwrap(), Value::Bool(true));
    }

    #[test]
    fn mixed_documents_encode_under_a_budget_that_cannot_materialize_arrow_rows() {
        let memory = MemoryBudget::new(512 * 1024);
        let schema = Arc::new(Schema::new(vec![Field::new("flag", DataType::Boolean, false)]));
        let flag = Arc::new(arrow_array::BooleanArray::from(vec![true; 8192]));
        let batch = FundedBatch::admit_raw(RecordBatch::try_new(schema, vec![flag]).unwrap(), &memory).unwrap();
        let arrow = ArrowDocuments::from_batch(&batch, &memory).unwrap().unwrap();
        let rows = Documents::new(vec![StructFields::from([("flag".into(), Value::Bool(false))])], &memory).unwrap();
        assert!(arrow.to_rows(false, &memory).is_err());

        let documents = document_struct(vec![SourceDocuments::Arrow(&arrow), SourceDocuments::Rows(&rows)], 8193, &memory).unwrap();

        let values = documents.as_any().downcast_ref::<StructArray>().unwrap();
        let flags = values.column(0).as_any().downcast_ref::<arrow_array::BooleanArray>().unwrap();
        assert_eq!(values.len(), 8193);
        assert!(flags.iter().take(8192).all(|value| value == Some(true)));
        assert_eq!(flags.iter().last(), Some(Some(false)));
    }

    #[test]
    fn nullable_one_kind_union_inside_a_list_keeps_its_declared_nullability() {
        for (tags, expected) in [
            (vec![3i8, 8, 3], [Some(7), None, Some(7)]),
            (vec![3i8, 3, 3], [Some(7), Some(7), Some(7)]),
        ] {
            let memory = budget();
            let nullable = tags.contains(&8);
            let legs = UnionFields::try_new([3, 8], [Field::new("i64", DataType::Int64, false), Field::new("null", DataType::Null, true)]).unwrap();
            let items = UnionArray::try_new(legs, tags.into(), Some(vec![0i32, 0, 0].into()),
                vec![Arc::new(arrow_array::Int64Array::from(vec![7])), Arc::new(arrow_array::NullArray::new(usize::from(nullable)))]).unwrap();
            let item = Arc::new(Field::new("$data$", items.data_type().clone(), nullable));
            let list = ListArray::try_new(item, OffsetBuffer::new(vec![0i32, 3].into()), Arc::new(items), None).unwrap();
            let schema = Arc::new(Schema::new(vec![Field::new("v", list.data_type().clone(), false)]));
            let batch = FundedBatch::admit_raw(RecordBatch::try_new(schema, vec![Arc::new(list)]).unwrap(), &memory).unwrap();
            let documents = ArrowDocuments::from_batch(&batch, &memory).unwrap().unwrap();
            drop(batch);

            let (field, list) = document_column(documents.array(), "v").unwrap();
            let list = list.as_any().downcast_ref::<ListArray>().unwrap();
            let DataType::List(item) = field.data_type() else { panic!("Expected normalized Arrow list"); };
            assert!(item.is_nullable());
            assert_eq!(list.values().as_primitive::<arrow_array::types::Int64Type>().iter().collect::<Vec<_>>(), expected);
            drop(documents);
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn an_arrow_document_keeps_distinct_shapes_in_same_kind_union_children() {
        let memory = budget();
        let a = Value::Struct(StructFields::from([("a".into(), Value::I64(7))]));
        let b = Value::Struct(StructFields::from([("b".into(), Value::I64(9))]));
        let children = [&a, &b].map(|value| build_array(&value.logical_type(), std::slice::from_ref(value)).unwrap());
        let legs = UnionFields::try_new([3, 8], children.iter().zip(["a", "b"]).map(|(child, name)| Field::new(name, child.data_type().clone(), false))).unwrap();
        let array = UnionArray::try_new(legs, vec![3i8, 8].into(), Some(vec![0i32, 0].into()), Vec::from(children)).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("v", array.data_type().clone(), false)]));
        let batch = FundedBatch::admit_raw(RecordBatch::try_new(schema, vec![Arc::new(array)]).unwrap(), &memory).unwrap();

        let documents = ArrowDocuments::from_batch(&batch, &memory).unwrap().unwrap();

        let (field, array) = document_column(documents.array(), "v").unwrap();
        assert!(Arc::ptr_eq(array, batch.as_record_batch().column(0)));
        assert_eq!(read_value(field, array.as_ref(), 0).unwrap(), a);
        assert_eq!(read_value(field, array.as_ref(), 1).unwrap(), b);
    }

    #[test]
    fn joining_fixed_size_list_uploads_does_not_allocate_inactive_union_children() {
        let width = 1 << 20;
        let element = LogicalType::Scalar(ScalarType::I64).join(&LogicalType::Scalar(ScalarType::FixedSizeBinary(width)));
        let list = LogicalType::List { kind: rtdb_value::logical::ListKind::FixedSizeList(1), element: Box::new(element) };
        let field = Arc::new(to_field("items", &list).unwrap());
        let page = |value: i64| {
            let column = build_array(&list, &[Value::FixedSizeList(vec![Value::I64(value)].into())]).unwrap();
            StructArray::try_new(vec![Arc::clone(&field)].into(), vec![column], None).unwrap()
        };
        let (first, second) = (page(5), page(7));
        let memory = MemoryBudget::new(1 << 18);

        let result = arrow_document_struct(&[&first, &second], 2, &memory).unwrap().unwrap();

        let docs = result.as_struct();
        let (field, array) = document_column(docs, "items").unwrap();
        assert_eq!(read_value(field, array.as_ref(), 0).unwrap(), Value::FixedSizeList(vec![Value::I64(5)].into()));
        assert_eq!(read_value(field, array.as_ref(), 1).unwrap(), Value::FixedSizeList(vec![Value::I64(7)].into()));
        assert!(result.get_array_memory_size() < width as usize);
    }

    #[test]
    fn joining_fixed_size_lists_backfills_wide_fields_only_in_visible_entries() {
        use arrow_buffer::NullBuffer;
        let width = 1 << 16;
        let doc = |value| Value::Struct(StructFields::from([("n".into(), Value::I64(value))]));
        let entries = (0..1001).map(doc).collect::<Vec<_>>();
        let child = entries[0].logical_type();
        let child_field = Arc::new(to_field("$data$", &child).unwrap());
        let entries = build_array(&child, &entries).unwrap();
        let left = Arc::new(ListArray::try_new(child_field, OffsetBuffer::new(vec![0_i32, 1, 1001].into()), entries, None).unwrap());
        let item = Arc::new(Field::new("$data$", left.data_type().clone(), false));
        let left = arrow_array::FixedSizeListArray::try_new(item, 1, left, Some(NullBuffer::from(vec![true, false]))).unwrap();
        let right = Value::FixedSizeList(vec![Value::list(vec![Value::Struct(StructFields::from([
            ("n".into(), Value::I64(44)), ("payload".into(), Value::FixedSizeBinary(vec![8; width])),
        ]))])].into());
        let right = build_array(&right.logical_type(), &[right]).unwrap();
        let page = |input: ArrayRef, nullable| {
            let field = Field::new("items", input.data_type().clone(), nullable);
            StructArray::try_new(vec![field].into(), vec![input], None).unwrap()
        };
        let (first, second) = (page(Arc::new(left), true), page(right, false));
        let memory = MemoryBudget::new(2 << 20);

        let result = arrow_document_struct(&[&first, &second], first.len() + second.len(), &memory).unwrap().unwrap();

        let docs = result.as_struct();
        let (field, array) = document_column(docs, "items").unwrap();
        let expected = Value::FixedSizeList(vec![Value::list(vec![Value::Struct(StructFields::from([
            ("n".into(), Value::I64(0)), ("payload".into(), Value::Null),
        ]))])].into());
        assert_eq!(read_value(field, array.as_ref(), 0).unwrap(), expected);
        assert_eq!(read_value(field, array.as_ref(), 1).unwrap(), Value::Null);
        assert_eq!(array.as_fixed_size_list().values().as_list::<i32>().value_offsets(), &[0, 1, 1, 2]);
    }

    #[test]
    fn normalizing_nullable_fixed_size_lists_bounds_padding_by_its_null_leg() {
        let width = 1 << 20;
        let element = LogicalType::Scalar(ScalarType::FixedSizeBinary(width)).join(&LogicalType::Scalar(ScalarType::I64)).maybe();
        let list = LogicalType::List { kind: rtdb_value::logical::ListKind::FixedSizeList(1), element: Box::new(element) };
        let value = Value::FixedSizeList(vec![Value::I64(13)].into());
        let array = build_array(&list, std::slice::from_ref(&value)).unwrap();
        let legs = UnionFields::try_new([2, 4], [
            Field::new("fixed-size-list-1", array.data_type().clone(), false),
            Field::new("null", DataType::Null, true),
        ]).unwrap();
        let array = UnionArray::try_new(legs, vec![2_i8, 4].into(), Some(vec![0_i32, 0].into()), vec![
            array, Arc::new(arrow_array::NullArray::new(1)),
        ]).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("v", array.data_type().clone(), false)]));
        let memory = MemoryBudget::new(1 << 18);
        let batch = FundedBatch::admit_raw(RecordBatch::try_new(schema, vec![Arc::new(array)]).unwrap(), &memory).unwrap();

        let documents = ArrowDocuments::from_batch(&batch, &memory).unwrap().unwrap();

        let (field, array) = document_column(documents.array(), "v").unwrap();
        assert!(matches!(field.data_type(), DataType::FixedSizeList(_, 1)));
        assert_eq!(read_value(field, array.as_ref(), 0).unwrap(), value);
        assert_eq!(read_value(field, array.as_ref(), 1).unwrap(), Value::Null);
        assert!(memory.peak_bytes() < width as usize);
    }

    #[test]
    fn fixed_size_list_ingest_rejects_visible_bottom_children_and_accepts_masked_ones() {
        use arrow_buffer::NullBuffer;
        let ty = LogicalType::List { kind: rtdb_value::logical::ListKind::FixedSizeList(1), element: Box::new(LogicalType::Nothing) }.maybe();
        let field = to_field("items", &ty).unwrap();
        let batch = |nulls| {
            let array = arrow_array::new_empty_array(field.data_type()).to_data().into_builder().len(1)
                .nulls(nulls).child_data(vec![arrow_array::NullArray::new(1).to_data()]).build().unwrap();
            RecordBatch::try_new(Arc::new(Schema::new(vec![field.clone()])), vec![arrow_array::make_array(array)]).unwrap()
        };
        let memory = budget();
        let visible = FundedBatch::admit_raw(batch(None), &memory).unwrap();
        let masked = FundedBatch::admit_raw(batch(Some(NullBuffer::from(vec![false]))), &memory).unwrap();

        let error = ArrowDocuments::from_batch(&visible, &memory).unwrap_err();
        assert_eq!(error.code, "rtdb.columnar/zero-leg-read");
        let documents = ArrowDocuments::from_batch(&masked, &memory).unwrap().unwrap();
        assert_eq!(documents.array().column(0).data_type(), &DataType::Null);
    }

    #[test]
    fn ordered_documents_reject_duplicate_columns_and_unrepresented_fields() {
        let memory = budget();
        for names in [vec!["a", "a"], vec!["b"]] {
            let rows = vec![StructFields::from([("a".into(), Value::I64(1))])];
            let columns = names.into_iter().map(str::to_owned).collect();
            let error = Documents::with_column_order(rows, columns, &memory).unwrap_err();
            assert_eq!(error.code, "rtdb.tx/document-schema");
            assert_eq!(memory.used_bytes(), 0);
        }
    }


    #[test]
    fn float_cell_copies_match_the_row_writer_across_its_chunk_boundary() {
        let memory = MemoryBudget::new(1 << 24);
        let vector = Value::FixedSizeList(vec![Value::F32(-0.0), Value::F64(3.0), Value::Null].into());
        let ty = vector.logical_type().maybe();
        let field = to_field("embedding", &ty).unwrap();
        let values = copy_array(&ty, &[Value::Null, vector]).unwrap();
        let expected = read_value(&field, values.as_ref(), 1).unwrap();
        let schema = Arc::new(Schema::new(vec![field.clone()]));
        let encode = |array| {
            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![array]).unwrap();
            rtdb_format::ipc::funded::encode(&schema, [&batch], &memory).unwrap()
        };
        for len in [128, 129] {
            let array = (0..len).map(|row| Some(ArrowCell { field: &field, array: values.as_ref(), row: row % 2 }));
            let (fast, _fast) = copy_float_cells(&field, array, &memory).unwrap();
            let (slow, _slow) = rtdb_columnar::copy_evaluated_cells(&ty, len, &memory, |_| expected.retained_bytes(),
                |row| Ok(if row % 2 == 0 { Value::Null } else { expected.clone() })).unwrap();
            assert_eq!(encode(fast).as_slice(), encode(slow).as_slice());
        }
    }

    #[test]
    fn missing_arrow_id_transit_context_preserves_nullable_float_components() {
        let memory = MemoryBudget::new(1 << 24);
        let document = StructFields::from([
            ("_id".into(), Value::Null),
            ("vector".into(), Value::list(vec![Value::F32(-0.0), Value::Null, Value::F64(f64::INFINITY)])),
            ("label".into(), Value::Utf8("x".into())),
        ]);
        let documents = Documents::new(vec![document.clone()], &memory).unwrap();
        let arrow = owned_row_documents(&documents, &memory).unwrap();
        let expected = document_id(&document, &memory).unwrap_err();
        let direct = arrow.missing_float_document_id(0, &memory).unwrap().unwrap();
        assert_eq!(direct, expected);
        assert_eq!(arrow.with_entity_id(0, arrow.id_reader().unwrap().as_ref(), &memory, |_| ()).unwrap_err(), expected);
    }

    #[test]
    fn missing_arrow_id_uses_nested_float_positions_for_transit_context() {
        let memory = MemoryBudget::new(1 << 24);
        let document = StructFields::from([
            ("_id".into(), Value::Null),
            ("details".into(), Value::Struct(StructFields::from([
                ("embedding".into(), Value::list(vec![Value::F32(-0.0), Value::F64(f64::INFINITY), Value::Null])),
                ("label".into(), Value::I32(2)),
                ("empty".into(), Value::Null),
            ]))),
        ]);
        let documents = Documents::new(vec![document.clone()], &memory).unwrap();
        let arrow = owned_row_documents(&documents, &memory).unwrap();
        let expected = document_id(&document, &memory).unwrap_err();
        assert_eq!(arrow.missing_float_document_id(0, &memory).unwrap().unwrap(), expected);
        assert_eq!(arrow.with_entity_id(0, arrow.id_reader().unwrap().as_ref(), &memory, |_| ()).unwrap_err(), expected);
    }

    #[test]
    fn a_document_cell_can_charge_and_preserve_an_undefined_value() {
        let array: ArrayRef = Arc::new(arrow_array::NullArray::new(1));
        let field = Field::new("omitted", DataType::Null, false);
        let cell = DocumentCell::Arrow { cell: ArrowCell { field: &field, array: &array, row: 0 }, declared: Some(&LogicalType::Nothing) };
        assert_eq!(cell.bound().unwrap(), 0);
        assert_eq!(*cell.value().unwrap(), Value::Undefined);
    }

    #[test]
    fn canonical_source_coalescing_keeps_legacy_aliases_and_packed_null_bytes() {
        use arrow_array::{Int64Array, StringArray};
        use arrow_buffer::NullBuffer;

        let memory = budget();
        let uri = Value::Uri("https://example.test/retained".into());
        let uri_type = uri.logical_type();
        let alias = UnionArray::try_new(UnionFields::try_new([3, 4, 6], [
            Field::new("first", DataType::Int64, false),
            Field::new("second", DataType::Int64, false),
            Field::new("utf8", DataType::Utf8, false),
        ]).unwrap(), vec![4i8].into(), Some(vec![0i32].into()), vec![
            Arc::new(Int64Array::from(Vec::<i64>::new())),
            Arc::new(Int64Array::from(vec![7])),
            Arc::new(StringArray::from(Vec::<&str>::new())),
        ]).unwrap();
        let numbers = Arc::new(Int64Array::new(vec![91, 5].into(), Some(NullBuffer::from(vec![false, true]))));
        let numbers_type = LogicalType::list(LogicalType::Scalar(ScalarType::I64).maybe());
        let numbers_field = to_field("numbers", &numbers_type).unwrap();
        let DataType::List(item) = numbers_field.data_type() else { unreachable!() };
        let numbers = ListArray::new(Arc::clone(item), OffsetBuffer::new(vec![0, 2].into()), numbers, None);
        let fields = vec![
            Field::new("alias", alias.data_type().clone(), false),
            numbers_field,
            to_field("uri", &uri_type).unwrap(),
        ];
        let array = StructArray::new(fields.into(), vec![
            Arc::new(alias), Arc::new(numbers), copy_array(&uri_type, &[uri]).unwrap(),
        ], None);
        let layout = DecodedDocumentLayout::new(array.fields(), &memory).unwrap();
        let documents = ArrowDocuments::from_source(&array, layout, array.get_array_memory_size(), &memory).unwrap().unwrap();
        let legacy = documents.to_rows(false, &memory).unwrap();
        let row = SourceDocuments::Rows(&legacy);
        assert!(mixed_document_struct(&[SourceDocuments::Arrow(&documents), SourceDocuments::Rows(&legacy)], 2, &memory).unwrap().is_none());
        let actual = document_struct(vec![SourceDocuments::Arrow(&documents), row], 2, &memory).unwrap();
        let expected = document_struct(vec![SourceDocuments::Rows(&legacy), SourceDocuments::Rows(&legacy)], 2, &memory).unwrap();
        let ipc = |array: ArrayRef| {
            let field = Field::new("docs", array.data_type().clone(), false);
            let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).unwrap();
            rtdb_format::ipc::funded::encode(batch.schema_ref(), [&batch], &memory).unwrap()
        };
        assert_eq!(ipc(actual).as_slice(), ipc(expected).as_slice());
        assert!(!canonical::selectable(&array.fields()[0]));
        assert!(!canonical::selectable_cell(ArrowCell { field: &array.fields()[1], array: array.column(1).as_ref(), row: 0 }, true));
    }


}
