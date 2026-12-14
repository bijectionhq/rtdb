//! The transaction's document values: row documents (`Documents`) and Arrow documents (`ArrowDocuments`), each
//! admitted once through the document normaliser of this module.
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, StructArray, cast::AsArray};
use arrow_schema::{DataType, Field, Fields, Schema};
use rtdb_budget::allocation::allocation_overflow as overflow;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::{error::{Anomaly, Result}, id::EntityId, logical::{ListKind, LogicalType}, ordered::StructFields, value::Value};

use crate::{ArrowCell, ColumnReader, FundedBatch, FundedColumn, from_field};
use super::{DocumentPage, RowDocuments, compatible_document_field, compatible_float_cell, contains_fixed_size_list, normalized_document_array, normalized_field};

#[derive(Clone, Debug)]
pub struct Documents(Arc<DocumentBatch>);

#[derive(Debug)]
struct DocumentBatch {
    rows: Vec<StructFields<Value>>,
    layout: DocumentLayout,
    exact_presence: bool,
    _reservation: Arc<MemoryReservation>,
}

#[derive(Debug)]
enum DocumentLayout { Submitted(Vec<String>), Decoded(Arc<DecodedDocumentLayout>) }

/// Collects document cells in order while their decoded payloads and row storage are funded.
pub struct DocumentBuilder {
    rows: Vec<StructFields<Value>>,
    reservation: Arc<MemoryReservation>,
}

impl DocumentBuilder {
    pub fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { rows: Vec::new(), reservation: memory.reserve(0)? })
    }

    /// Appends a document with its absent fields omitted, returning false for a non-document cell.
    pub fn push_cell(&mut self, reader: &ColumnReader<'_>, array: &dyn Array, row: usize) -> Result<bool> {
        if array.data_type() == &DataType::Null { return Ok(false); }
        let mut cell = self.reservation.budget().reserve(reader.read_allocation_bound(array, row)?)?;
        let Value::Struct(mut document) = reader.read(array, row)? else { return Ok(false); };
        document.retain(|_, value| !matches!(value, Value::Undefined));
        let cell = Arc::get_mut(&mut cell).expect("The decoded document owns its charge");
        cell.shrink_to(Value::document_retained_bytes(&document)?)?;

        let lease = Arc::get_mut(&mut self.reservation).expect("The builder owns its rows");
        if self.rows.len() == self.rows.capacity() {
            let old = self.rows.capacity();
            let capacity = old.checked_mul(2).ok_or_else(overflow)?.max(4);
            let entry = std::mem::size_of::<StructFields<Value>>();
            let peak = capacity.checked_mul(entry).and_then(|bytes| lease.bytes().checked_add(bytes)).ok_or_else(overflow)?;
            lease.grow_to(peak)?;
            self.rows.reserve_exact(capacity - old);
            lease.shrink_to(peak - old * entry)?;
        }
        lease.absorb(cell)?;
        self.rows.push(document);
        Ok(true)
    }

    pub fn finish(self) -> Result<Documents> {
        let Self { mut rows, mut reservation } = self;
        let mut names = BTreeSet::new();
        let mut columns = Vec::new();
        let mut layout = reservation.budget().reserve(128)?;
        let layout_charge = Arc::get_mut(&mut layout).expect("The builder owns its layout");
        for name in rows.iter().flat_map(|row| row.keys()) {
            if names.contains(name) { continue; }
            let bytes = name.len().checked_add(256).and_then(|bytes| layout_charge.bytes().checked_add(bytes)).ok_or_else(overflow)?;
            layout_charge.grow_to(bytes)?;
            names.insert(name);
            columns.push(name.clone());
        }
        drop(names);
        let bytes = columns.iter().try_fold(
            columns.capacity().checked_mul(std::mem::size_of::<String>()).and_then(|bytes| bytes.checked_add(128)).ok_or_else(overflow)?,
            |bytes, name| bytes.checked_add(name.capacity()).ok_or_else(overflow),
        )?;
        layout_charge.shrink_to(bytes)?;
        Arc::get_mut(&mut reservation).expect("The builder owns its rows").absorb(layout_charge)?;
        for row in &mut rows { row.values_mut().try_for_each(Value::admit_object_dates)?; }
        Ok(Documents(Arc::new(DocumentBatch { rows, layout: DocumentLayout::Submitted(columns), exact_presence: true, _reservation: reservation })))
    }
}

#[derive(Debug)]
pub(crate) struct DecodedDocumentLayout {
    physical: Fields,
    columns: Vec<String>,
    types: StructFields<LogicalType>,
    _reservation: Arc<MemoryReservation>,
}

impl DecodedDocumentLayout {
    pub fn column_type(&self, name: &str) -> Option<&LogicalType> { self.types.get(name) }

    pub(crate) fn new(fields: &Fields, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let schema = Schema::new(fields.clone());
        let mut reservation = memory.reserve(crate::ipc::schema_translation_bound(&schema)?)?;
        let columns = fields.iter().map(|field| field.name().clone()).collect::<Vec<_>>();
        let types = fields.iter().map(|field| Ok((field.name().clone(), from_field(field)?))).collect::<Result<StructFields<_>>>()?;
        if types.len() != fields.len() {
            return Err(Anomaly::from_code(crate::errors::DOCUMENT_SCHEMA, "Document columns must be unique"));
        }
        let base = types.table_bytes_bound().and_then(|bytes| bytes.checked_add(fields.size()))
            .and_then(|bytes| bytes.checked_add(std::mem::size_of::<Self>() + 64))
            .and_then(|bytes| bytes.checked_add(columns.capacity().checked_mul(std::mem::size_of::<String>())?))
            .ok_or_else(overflow)?;
        let retained = types.iter().zip(&columns).try_fold(base, |bytes, ((name, ty), column)| {
            let type_bytes = ty.retained_bytes()?;
            bytes.checked_add(type_bytes).and_then(|bytes| bytes.checked_add(name.capacity()))
                .and_then(|bytes| bytes.checked_add(column.capacity())).ok_or_else(overflow)
        })?;
        let lease = Arc::get_mut(&mut reservation).expect("Document layout owns its reservation");
        if retained > lease.bytes() { lease.grow_to(retained)?; } else { lease.shrink_to(retained)?; }
        Ok(Arc::new(Self { physical: fields.clone(), columns, types, _reservation: reservation }))
    }
}

impl Documents {
    /// Columns take the order the rows first name them, as the reference's relation builds its vectors.
    pub fn new(rows: Vec<StructFields<Value>>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let mut reservations = Vec::new();
        let mut names = BTreeSet::new();
        let mut columns = Vec::new();
        for name in rows.iter().flat_map(|row| row.keys()) {
            if names.insert(name) {
                reservations.push(memory.reserve(name.len().checked_add(128).ok_or_else(overflow)?)?);
                columns.push(name.clone());
            }
        }
        Self::with_column_order(rows, columns, memory)
    }

    /// Adopts row values and their declared column order, including all-null or empty columns.
    pub fn with_column_order(
        mut rows: Vec<StructFields<Value>>,
        columns: Vec<String>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let row_bytes = rows.iter().try_fold(rows.capacity().checked_mul(std::mem::size_of::<StructFields<Value>>()).ok_or_else(overflow)?, |bytes, row| {
            bytes.checked_add(Value::document_retained_bytes(row)?).ok_or_else(overflow)
        })?;
        let column_bytes = columns.iter().try_fold(columns.capacity().checked_mul(std::mem::size_of::<String>()).ok_or_else(overflow)?, |bytes, name| {
            bytes.checked_add(name.capacity()).ok_or_else(overflow)
        })?;
        let bytes = row_bytes.checked_add(column_bytes).and_then(|bytes| bytes.checked_add(128)).ok_or_else(overflow)?;
        let reservation = memory.reserve(bytes)?;
        let _scratch = memory.reserve(columns.len().checked_mul(64).ok_or_else(overflow)?)?;
        let names: BTreeSet<&str> = columns.iter().map(String::as_str).collect();
        if names.len() != columns.len() || rows.iter().any(|row| row.keys().any(|name| !names.contains(name.as_str()))) {
            return Err(Anomaly::from_code(crate::errors::DOCUMENT_SCHEMA, "Document columns must be unique and cover every field in every row"));
        }
        for row in &mut rows { row.values_mut().try_for_each(Value::admit_object_dates)?; }
        Ok(Self(Arc::new(DocumentBatch { rows, layout: DocumentLayout::Submitted(columns), exact_presence: true, _reservation: reservation })))
    }

    pub fn rows(&self) -> &[StructFields<Value>] { &self.0.rows }

    pub(crate) fn has_exact_presence(&self) -> bool { self.0.exact_presence }

    /// Returns the source column order for this document batch.
    pub fn columns(&self) -> &[String] {
        match &self.0.layout { DocumentLayout::Submitted(columns) => columns, DocumentLayout::Decoded(layout) => &layout.columns }
    }

    pub(crate) fn declared_types(&self) -> Option<&StructFields<LogicalType>> {
        match &self.0.layout { DocumentLayout::Submitted(_) => None, DocumentLayout::Decoded(layout) => Some(&layout.types) }
    }

    /// The rows as a page of the document normaliser.
    fn page(&self) -> RowDocuments<'_> {
        RowDocuments { columns: self.columns(), rows: self.rows(), declared: self.declared_types() }
    }

    pub(crate) fn read_arrow(array: &StructArray, layout: Arc<DecodedDocumentLayout>, omit_nulls: bool, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::read_arrow_with_presence(array, layout, omit_nulls, None, memory)
    }

    pub(crate) fn read_arrow_with_presence(
        array: &StructArray, layout: Arc<DecodedDocumentLayout>, omit_nulls: bool,
        presence: Option<&[BTreeSet<String>]>, memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        if presence.is_some_and(|rows| rows.len() != array.len()) {
            return Err(Anomaly::from_code(crate::errors::DOCUMENT_PRESENCE, "Document presence must cover every row"));
        }
        if array.fields() != &layout.physical {
            return Err(Anomaly::from_code(crate::errors::DOCUMENT_SCHEMA, "Document arrays and their column layout differ"));
        }
        let mut retained = array.len().checked_mul(std::mem::size_of::<StructFields<Value>>())
            .and_then(|bytes| bytes.checked_add(128)).ok_or_else(overflow)?;
        let mut reservation = memory.reserve(retained)?;
        let entry = std::mem::size_of::<(String, Value)>() * 16 + 256;
        let bottom = |field: &arrow_schema::Field| field.data_type() == &DataType::Null && !field.is_nullable();
        let readers = array.fields().iter().map(|field| crate::ColumnReader::new(field)).collect::<Result<Vec<_>>>()?;
        let mut rows = Vec::with_capacity(array.len());
        for row in 0..array.len() {
            if array.is_null(row) { return Err(Anomaly::from_code(crate::errors::INVALID_IPC, "Document is not a struct")); }
            let explicit = presence.map(|rows| &rows[row]);
            let preserve_null = |field: &arrow_schema::Field| explicit.is_some() || !omit_nulls || field.name() == "_id";
            let children = || array.fields().iter().zip(array.columns()).zip(&readers).filter(|((field, column), _)| {
                explicit.map_or_else(
                    || preserve_null(field) || bottom(field) || (field.data_type() != &DataType::Null && column.is_valid(row)),
                    |fields| fields.contains(field.name()),
                )
            });
            let temporary = children().try_fold(4096usize, |bytes, ((field, column), _)| {
                let value = if bottom(field) { 0 } else { crate::estimate_read_cell_bytes(field, column.as_ref(), row)? };
                bytes.checked_add(value).and_then(|bytes| bytes.checked_add(field.name().len()))
                    .and_then(|bytes| bytes.checked_add(entry)).ok_or_else(overflow)
            })?;
            let reservation = Arc::get_mut(&mut reservation).expect("document decoding owns its reservation");
            reservation.grow_to(retained.checked_add(temporary).ok_or_else(overflow)?)?;
            let mut document = StructFields::new();
            for ((field, column), reader) in children() {
                let mut value = if bottom(field) { Value::Undefined } else { reader.read(column.as_ref(), row)? };
                if preserve_null(field) || !matches!(value, Value::Null) {
                    value.admit_object_dates()?;
                    document.insert(field.name().clone(), value);
                }
            }
            if explicit.is_some_and(|fields| document.len() != fields.len()) {
                return Err(Anomaly::from_code(crate::errors::DOCUMENT_PRESENCE, "Document presence names an unknown column"));
            }
            retained = retained.checked_add(Value::document_retained_bytes(&document)?).ok_or_else(overflow)?;
            reservation.shrink_to(retained)?;
            rows.push(document);
        }
        Ok(Self(Arc::new(DocumentBatch { rows, layout: DocumentLayout::Decoded(layout), exact_presence: presence.is_some(), _reservation: reservation })))
    }
}

#[derive(Clone, Debug)]
pub struct ArrowDocuments {
    array: StructArray,
    layout: Arc<DecodedDocumentLayout>,
    source_bytes: Option<usize>,
    input: DocumentInput,
}

#[derive(Clone, Debug)]
enum DocumentInput {
    Arrow,
    SubmittedRows(Documents),
}



#[derive(Clone, Copy)]
pub enum IngestMode { External, Mutation }

impl ArrowDocuments {
    pub fn from_batch(batch: &FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        Self::from_record_batch(batch.as_record_batch(), memory)
    }

    pub fn from_submitted_rows(documents: &Documents, memory: &Arc<MemoryBudget>) -> Option<Self> {
        // The row writer reports invalid or missing IDs using the original document.
        if documents.rows().is_empty() || documents.rows().iter().any(|row| {
            !row.get("_id").is_some_and(|id| id.entity_id().is_ok())
        }) {
            return None;
        }
        Self::from_rows(documents, memory).ok().map(|arrow| {
            Self { input: DocumentInput::SubmittedRows(documents.clone()), ..arrow }
        })
    }

    pub fn submitted_rows(&self) -> Option<&Documents> {
        match &self.input {
            DocumentInput::SubmittedRows(rows) => Some(rows),
            _ => None,
        }
    }

    /// Validates an upload and prepares its Arrow document columns for source storage.
    pub fn from_ingest_batch(batch: &FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::admit_external_pages(&[batch.as_record_batch()], memory)
    }

    pub fn from_external_pages(pages: &[&RecordBatch], memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        if pages.is_empty() { return Ok(None); }
        Self::admit_external_pages(pages, memory).map(Some)
    }

    fn admit_external_pages(pages: &[&RecordBatch], memory: &Arc<MemoryBudget>) -> Result<Self> {
        let Some(page) = pages.iter().copied().find(|page| page.num_rows() != 0) else {
            let fields = Fields::from(Vec::<Arc<arrow_schema::Field>>::new());
            let layout = DecodedDocumentLayout::new(&fields, memory)?;
            let array = StructArray::new_empty_fields(0, None);
            return Ok(Self { array, layout, source_bytes: None, input: DocumentInput::Arrow });
        };
        if let Some(documents) = Self::from_canonical_ingest_pages(pages, IngestMode::External, memory)? {
            return Ok(documents);
        }

        let original = page.schema_ref();
        let _schema = memory.reserve(crate::ipc::schema_translation_bound(original)?)?;
        let rows = pages.iter().try_fold(0usize, |rows, page| rows.checked_add(page.num_rows()).ok_or_else(overflow))?;
        let mut fields = Vec::with_capacity(original.fields().len());
        let mut columns = Vec::with_capacity(original.fields().len());
        for (index, field) in original.fields().iter().enumerate() {
            let logical = from_field(field)?;
            let canonical = crate::to_field(field.name(), &logical)?;
            let array = canonical_argument_column(pages, index, memory)?;
            fields.push(field.as_ref().clone().with_metadata(canonical.metadata().clone()));
            columns.push(array);
        }
        let schema = Arc::new(Schema::new(fields));
        let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(rows));
        let batch = RecordBatch::try_new_with_options(Arc::clone(&schema), columns, &options)
            .map_err(|error| Anomaly::from_code(crate::errors::DOCUMENT_SCHEMA, error.to_string()))?;
        Self::prepare_columns(&batch, &schema, memory)?
            .ok_or_else(|| Anomaly::from_code(crate::errors::DOCUMENT_SCHEMA, "Arrow upload cannot be aligned to a document layout"))
    }

    pub fn from_canonical_ingest(batch: &RecordBatch, mode: IngestMode, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        Self::from_canonical_ingest_pages(&[batch], mode, memory)
    }

    fn from_canonical_ingest_pages(pages: &[&RecordBatch], mode: IngestMode, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        let Some(batch) = pages.iter().copied().find(|page| page.num_rows() != 0) else { return Ok(None); };
        let schema = batch.schema();
        if batch.num_columns() == 0 { return Ok(None); }
        let _schema = memory.reserve(crate::ipc::schema_translation_bound(&schema)?)?;
        let mut fields = Vec::with_capacity(schema.fields().len());
        let mut columns = Vec::with_capacity(schema.fields().len());
        for (index, field) in schema.fields().iter().enumerate() {
            let known = if let [page] = pages {
                let Some(ty) = ingest_type(field, page.column(index).as_ref(), mode)? else { return Ok(None); };
                Some(ty)
            } else { None };
            let array = match mode {
                IngestMode::External => canonical_argument_column(pages, index, memory)?,
                IngestMode::Mutation => copy_argument_column(pages, index, memory)?,
            };
            let ty = match known {
                Some(ty) => ty,
                None => match ingest_type(field, array.as_ref(), mode)? {
                    Some(ty) => ty,
                    None => return Ok(None),
                },
            };
            let target = crate::to_field(field.name(), &ty)?;
            let array = if ty == LogicalType::Null {
                Arc::new(arrow_array::NullArray::new(array.len())) as ArrayRef
            } else {
                let Some(array) = normalized_document_array(&array, memory)? else { return Ok(None); };
                let Ok(array) = ingest_layout(array, target.data_type()) else { return Ok(None); };
                array
            };
            fields.push(target);
            columns.push(array);
        }
        let canonical = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .map_err(|error| Anomaly::from_code(crate::errors::DOCUMENT_SCHEMA, error.to_string()))?;
        Self::from_record_batch(&canonical, memory)
    }

    pub fn from_record_batch(batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        let schema = batch.schema();
        if batch.num_rows() == 0 || schema.fields().iter().any(|field| !compatible_document_field(field, true)) {
            return Ok(None);
        }
        for (field, array) in schema.fields().iter().zip(batch.columns()) {
            if contains_uuid(field) && (!uuid_field(field)
                || (array.is_null(0) && array.logical_null_count() != array.len())) {
                return Ok(None);
            }
        }
        let _schema = memory.reserve(crate::ipc::schema_translation_bound(&schema)?)?;
        let names = schema.fields().iter().map(|field| field.name()).collect::<BTreeSet<_>>();
        if names.len() != schema.fields().len() { return Ok(None); }
        Self::prepare_columns(batch, &schema, memory)
    }

    pub fn from_scalar_mutation_page(content: &StructArray, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        let batch = RecordBatch::from(content.clone());
        let columns = batch.columns().iter().enumerate().map(|(index, column)| {
            if canonical_mutation_scalar(column.as_ref()) { return Ok(Arc::clone(column)); }
            copy_argument_column(&[&batch], index, memory)
        }).collect::<Result<Vec<_>>>()?;
        let batch = RecordBatch::try_new(batch.schema(), columns)
            .map_err(|error| Anomaly::from_code(crate::errors::MUTATION_SCHEMA, error.to_string()))?;
        Self::from_record_batch(&batch, memory)
    }

    fn prepare_columns(batch: &RecordBatch, schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        let mut fields = Vec::with_capacity(schema.fields().len());
        let mut columns = Vec::with_capacity(schema.fields().len());
        for (field, array) in schema.fields().iter().zip(batch.columns()) {
            let logical = from_field(field)?;
            crate::validate_readable_column(field, array.as_ref(), &logical, memory)?;
            let nulls = array.logical_null_count();
            let array = if nulls == array.len() {
                Arc::new(arrow_array::NullArray::new(array.len())) as ArrayRef
            } else if uuid_field(field) && nulls != 0 {
                canonical_nullable_uuid(array, memory)?
            } else {
                let Some(array) = normalized_document_array(array, memory)? else { return Ok(None); };
                array
            };
            fields.push(normalized_field(&field.as_ref().clone().with_nullable(nulls != 0), &array));
            columns.push(array);
        }
        let fields = Fields::from(fields);
        let layout = DecodedDocumentLayout::new(&fields, memory)?;
        let array = StructArray::try_new_with_length(fields, columns, None, batch.num_rows())
            .map_err(|error| Anomaly::from_code(crate::errors::DOCUMENT_SCHEMA, error.to_string()))?;
        Ok(Some(Self { array, layout, source_bytes: None, input: DocumentInput::Arrow }))
    }

    pub(crate) fn from_source(array: &StructArray, layout: Arc<DecodedDocumentLayout>, source_bytes: usize, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        if array.null_count() != 0 { return Ok(None); }
        let fixed = || array.fields().iter().zip(array.columns()).filter(|(field, _)| contains_fixed_size_list(field.data_type()));
        if fixed().next().is_some() {
            let bound = fixed().try_fold(4096usize, |bytes, (field, _)| {
                field.size().checked_mul(8).and_then(|size| bytes.checked_add(size)).ok_or_else(overflow)
            })?;
            let _scratch = memory.reserve(bound)?;
            for (field, column) in fixed() {
                let logical = layout.types.get(field.name()).ok_or_else(|| Anomaly::from_code(crate::errors::REPLAYED_COLUMN_TYPE, "Replayed column has no type"))?;
                crate::validate_readable_column(field, column.as_ref(), logical, memory)?;
            }
        }
        Ok(Some(Self { array: array.clone(), layout, source_bytes: Some(source_bytes), input: DocumentInput::Arrow }))
    }

    pub fn patch_parameter(&self, iids: &[rtdb_value::id::Iid], memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
        use arrow_schema::Field;
        if iids.len() != self.array.len() {
            return Err(Anomaly::from_code(crate::errors::INVALID_IIDS, "Document and IID counts differ"));
        }
        let bound = self.array.get_array_memory_size().checked_add(iids.len().checked_mul(32).ok_or_else(overflow)?)
            .and_then(|bytes| bytes.checked_add(8192)).ok_or_else(overflow)?;
        let reservation = memory.reserve(bound)?;
        let iid_array = arrow_array::FixedSizeBinaryArray::try_from_sparse_iter_with_size(iids.iter().map(|iid| Some(iid.0.as_slice())), 16)
            .map_err(|error| Anomaly::from_code(crate::errors::DOCUMENT_SCHEMA, error.to_string()))?;
        let fields = vec![
            Field::new("_iid", DataType::FixedSizeBinary(16), false),
            Field::new("doc", self.array.data_type().clone(), false),
        ].into();
        let document = StructArray::new(fields, vec![Arc::new(iid_array), Arc::new(self.array.clone())], None);
        let item = Arc::new(Field::new("item", document.data_type().clone(), false));
        let count = i32::try_from(iids.len()).map_err(|_| overflow())?;
        let offsets = arrow_buffer::OffsetBuffer::new(vec![0, count].into());
        let list = ListArray::new(item, offsets, Arc::new(document), None);
        let schema = Arc::new(Schema::new(vec![Field::new("?_0", list.data_type().clone(), false)]));
        let parameter = RecordBatch::try_new(schema, vec![Arc::new(list)])
            .map_err(|error| Anomaly::from_code(crate::errors::DOCUMENT_SCHEMA, error.to_string()))?;
        FundedBatch::admit_transport(parameter, reservation, None)
    }

    pub fn from_owned_payload(batch: &FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        let batch = batch.as_record_batch();
        if batch.num_rows() == 0 || !batch.schema_ref().fields().iter().all(|field| compatible_document_field(field, false)) {
            return Ok(None);
        }
        if batch.schema_ref().fields().iter().map(|field| field.name()).collect::<BTreeSet<_>>().len() != batch.num_columns() {
            return Ok(None);
        }
        let layout = DecodedDocumentLayout::new(batch.schema_ref().fields(), memory)?;
        Ok(Some(Self { array: StructArray::from(batch.clone()), layout, source_bytes: None, input: DocumentInput::Arrow }))
    }




    /// The Arrow documents of `documents`' rows, each column copied into its canonical layout by the document normaliser.
    pub fn from_rows(documents: &Documents, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let metadata = memory.reserve(4096)?;
        let pages = [DocumentPage::Rows(documents.page())];
        let array = crate::documents::canonical_document_struct(&pages, documents.rows().len(), memory)?;
        Self::own(array, metadata, memory)
    }

    /// Combines ordered document pages into the payload of one source operation.
    pub fn coalesce_pages(mut pages: Vec<Self>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        if pages.len() == 1 { return Ok(pages.pop().expect("The document group has one page")); }
        let metadata = memory.reserve(4096)?;
        let length = pages.iter().map(Self::row_count).try_fold(0, next_document_offset)? as usize;
        let arrays = pages.iter().map(Self::array).collect::<Vec<_>>();
        let array = match crate::documents::arrow_document_struct(&arrays, length, memory)? {
            Some(array) => array,
            None => crate::documents::document_struct(pages.iter().map(Self::page).collect(), length, memory)?,
        };
        Self::own(array, metadata, memory)
    }

    /// The documents of a normalised document column `array`, whose columns already own their funded buffers;
    /// `metadata` funds the document struct's own descriptors.
    fn own(array: ArrayRef, metadata: Arc<MemoryReservation>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let batch = FundedBatch::admit_transport(RecordBatch::from(array.as_struct().clone()), metadata, None)?;
        let array = StructArray::from(batch.as_record_batch().clone());
        let layout = DecodedDocumentLayout::new(array.fields(), memory)?;
        Self::from_source(&array, layout, batch.retained_bytes(), memory)?
            .ok_or_else(|| invalid_documents("Document array contains a null row"))
    }

    /// The documents as a page of the document normaliser.
    fn page(&self) -> DocumentPage<'_> {
        DocumentPage::Arrow {
            array: &self.array, columns: &self.layout.columns, types: &self.layout.types,
            submitted: self.submitted_rows().map(Documents::page),
        }
    }




    pub fn row_count(&self) -> usize { self.array.len() }
    /// Row `row` as one document with every column present, nulls kept.
    pub fn document_at(&self, row: usize, memory: &Arc<MemoryBudget>) -> Result<Documents> {
        Documents::read_arrow(&self.array.slice(row, 1), Arc::clone(&self.layout), false, memory)
    }
    pub fn array(&self) -> &StructArray { &self.array }
    pub fn columns(&self) -> &[String] { &self.layout.columns }
    pub fn column_type(&self, name: &str) -> Option<&LogicalType> { self.layout.types.get(name) }
    pub(crate) fn declared_types(&self) -> &StructFields<LogicalType> { &self.layout.types }
    pub fn source_bytes(&self) -> Option<usize> { self.source_bytes }







    /// The documents as rows, for tests here and in the crates that resolve submissions.
    pub fn to_rows(&self, omit_nulls: bool, memory: &Arc<MemoryBudget>) -> Result<Documents> {
        Documents::read_arrow(&self.array, Arc::clone(&self.layout), omit_nulls, memory)
    }

    pub fn with_entity_id<T>(
        &self, row: usize, reader: Option<&(usize, ColumnReader)>, memory: &Arc<MemoryBudget>,
        visit: impl FnOnce(crate::EntityIdRef<'_>) -> T,
    ) -> Result<T> {
        if let Some((index, reader)) = reader {
            let column = self.array.column(*index);
            if column.data_type() != &DataType::Null && column.is_valid(row) {
                if let Some(id) = reader.borrow_entity_id(column.as_ref(), row) { return Ok(visit(id)); }
                let _scratch = memory.reserve(crate::estimate_read_cell_bytes(&self.array.fields()[*index], column.as_ref(), row)?)?;
                if let Some(id) = reader.read_entity_id(column.as_ref(), row)? { return Ok(visit(id)); }
            }
        }
        if let Ok(Some(error)) = self.missing_float_document_id(row, memory) {
            return Err(error);
        }
        let slice = self.array.slice(row, 1);
        let rows = Documents::read_arrow(&slice, Arc::clone(&self.layout), false, memory)?;
        document_id(&rows.rows()[0], memory).map(|id| visit((&id).into()))
    }

    pub(crate) fn missing_float_document_id(&self, row: usize, memory: &Arc<MemoryBudget>) -> Result<Option<Anomaly>> {
        use arrow_array::types::{Float32Type, Float64Type};
        use serde_json::Value as Json;
        const MAX_DEPTH: usize = 128;

        fn float_json(value: f64) -> Json {
            serde_json::Number::from_f64(value)
                .map(Json::Number)
                .unwrap_or_else(|| Json::String(if value.is_nan() { "NaN".into() } else if value.is_sign_positive() { "Infinity".into() } else { "-Infinity".into() }))
        }

        fn convert(cell: ArrowCell<'_>, depth: usize, allow_bottom: bool, found_float: &mut bool, lease: &mut MemoryReservation) -> Result<Option<Json>> {
            if depth > MAX_DEPTH { return Ok(None); }
            let physical = cell.physical()?;
            let bound = lease.bytes().checked_add(cell.field.name().len()).and_then(|bytes| bytes.checked_add(512)).ok_or_else(overflow)?;
            lease.grow_to(bound)?;
            Ok(Some(if let Some((field, array, range)) = physical.sequence_range()
                && physical.float_list_span().is_some() && compatible_float_cell(cell, None) {
                if depth == MAX_DEPTH && !range.is_empty() { return Ok(None); }
                *found_float = true;
                let bytes = range.len().checked_mul(std::mem::size_of::<Json>()).and_then(|bytes| lease.bytes().checked_add(bytes)).ok_or_else(overflow)?;
                lease.grow_to(bytes)?;
                let items = range.map(|row| {
                    let cell = (ArrowCell { field, array, row }).physical()?;
                    Ok(if cell.is_null()? {
                        Json::Null
                    } else if cell.field.data_type() == &DataType::Float32 {
                        float_json(f64::from(cell.array.as_primitive::<Float32Type>().value(cell.row)))
                    } else {
                        float_json(cell.array.as_primitive::<Float64Type>().value(cell.row))
                    })
                }).collect::<Result<_>>()?;
                Json::Array(items)
            } else if matches!(cell.field.data_type(), DataType::Struct(_)) && let Some(fields) = cell.structure() {
                let mut document = serde_json::Map::new();
                for child in fields {
                    let Some(value) = convert(child, depth + 1, true, found_float, lease)? else { return Ok(None); };
                    document.insert(child.field.name().clone(), value);
                }
                Json::Object(document)
            } else if matches!(cell.field.data_type(), DataType::List(_) | DataType::FixedSizeList(..))
                && cell.field.metadata().is_empty() && let Some(items) = cell.sequence() {
                let mut list = Vec::new();
                for child in items {
                    let Some(value) = convert(child, depth + 1, false, found_float, lease)? else { return Ok(None); };
                    list.push(value);
                }
                Json::Array(list)
            } else if cell.field.data_type() == &DataType::Null {
                if !cell.field.is_nullable() && !allow_bottom { return Ok(None); }
                Json::Null
            } else if cell.array.is_null(cell.row) || physical.is_null()? && compatible_float_cell(cell, None) {
                Json::Null
            } else {
                if !matches!(physical.logical_type()?, LogicalType::Scalar(_)) { return Ok(None); }
                let read_bound = crate::estimate_read_cell_bytes(cell.field, cell.array, cell.row)?;
                lease.grow_to(lease.bytes().checked_add(read_bound).ok_or_else(overflow)?)?;
                let mut value = crate::read_value(cell.field, cell.array, cell.row)?;
                value.admit_object_dates()?;
                let bytes = value.text_allocation_bound()?;
                lease.grow_to(lease.bytes().checked_add(bytes).ok_or_else(overflow)?)?;
                rtdb_value::canonical_size::value_to_diagnostic_json(&value)?
            }))
        }

        let cells = self.array.fields().iter().zip(self.array.columns())
            .map(|(field, array)| ArrowCell { field, array: array.as_ref(), row });
        let mut scratch = memory.reserve(4096)?;
        let lease = Arc::get_mut(&mut scratch).expect("Missing ID context owns its reservation");
        let mut document = serde_json::Map::new();
        let mut found_float = false;
        for cell in cells {
            let Some(value) = convert(cell, 1, true, &mut found_float, lease)? else { return Ok(None); };
            document.insert(cell.field.name().clone(), value);
        }
        if !found_float { return Ok(None); }
        Ok(Some(Anomaly::from_code(crate::errors::MISSING_ID, "missing '_id'").with_context("doc", Json::Object(document))))
    }

    /// The value of `column` in `row`: `None` where the documents have no such column or `row` holds it null.
    pub fn value_at(&self, row: usize, column: &str, memory: &Arc<MemoryBudget>) -> Result<Option<Value>> {
        let Some(index) = self.array.fields().iter().position(|field| field.name() == column) else { return Ok(None) };
        let (field, array) = (&self.array.fields()[index], self.array.column(index));
        if array.data_type() == &DataType::Null || array.is_null(row) { return Ok(None); }
        let _scratch = memory.reserve(crate::estimate_read_cell_bytes(field, array.as_ref(), row)?)?;
        crate::read_value(field, array.as_ref(), row).map(Some)
    }

    pub fn id_reader(&self) -> Result<Option<(usize, ColumnReader)>> {
        self.array.fields().iter().enumerate().find(|(_, field)| field.name() == "_id")
            .map(|(index, field)| Ok((index, ColumnReader::new(field)?))).transpose()
    }
}

fn ingest_type(field: &arrow_schema::Field, array: &dyn Array, mode: IngestMode) -> Result<Option<LogicalType>> {
    if !field.metadata().is_empty() || array.is_empty()
        || matches!(mode, IngestMode::Mutation) && !array.is_valid(0) {
        return Ok(None);
    }
    if matches!(mode, IngestMode::External) && array.logical_null_count() == array.len() {
        if field.data_type() == &DataType::Null && !field.is_nullable() { return Ok(None); }
        return Ok(Some(LogicalType::Null));
    }
    Ok(Some(match field.data_type() {
        DataType::Struct(fields) if array.null_count() == 0 => {
            let array = array.as_struct();
            let mut types = StructFields::new();
            for (field, column) in fields.iter().zip(array.columns()) {
                let Some(ty) = ingest_type(field, column.as_ref(), mode)? else { return Ok(None); };
                if types.insert(field.name().clone(), ty).is_some() { return Ok(None); }
            }
            LogicalType::Struct(types)
        }
        DataType::List(field) if array.null_count() == 0 => {
            let array = array.as_list::<i32>();
            let offsets = array.value_offsets();
            let start = offsets[0] as usize;
            let end = offsets[array.len()] as usize;
            let values = array.values().slice(start, end - start);
            let Some(element) = ingest_type(field, values.as_ref(), mode)? else { return Ok(None); };
            LogicalType::List { kind: ListKind::List, element: Box::new(element) }
        }
        DataType::FixedSizeList(field, width) if array.null_count() == 0 => {
            let array = array.as_fixed_size_list();
            let Some(element) = ingest_type(field, array.values().as_ref(), mode)? else { return Ok(None); };
            LogicalType::List { kind: ListKind::FixedSizeList(*width), element: Box::new(element) }
        }
        ty if ty != &DataType::Null && (plain_scalar_field(field) || field.metadata().is_empty() && matches!(
            ty, DataType::Date32 | DataType::Date64 | DataType::Time32(_) | DataType::Time64(_) | DataType::Duration(_)
        )) && (matches!(mode, IngestMode::External) || !matches!(ty, DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64)) => {
            crate::execution_field_type(&field.clone().with_nullable(array.null_count() != 0))?
        }
        _ => return Ok(None),
    }))
}

fn ingest_layout(array: ArrayRef, target: &DataType) -> Result<ArrayRef> {
    if array.data_type() == target { return Ok(array); }
    if *target == DataType::Null && array.logical_null_count() == array.len() {
        return Ok(Arc::new(arrow_array::NullArray::new(array.len())));
    }
    let data = array.to_data();
    let layout_error = |message| Anomaly::from_code(crate::errors::DOCUMENT_SCHEMA, message);
    let children = match target {
        DataType::Struct(fields) => fields.iter().collect::<Vec<_>>(),
        DataType::List(field) | DataType::FixedSizeList(field, _) => vec![field],
        _ => return Err(layout_error("Ingest leaf disagrees with its canonical layout")),
    };
    if children.len() != data.child_data().len() {
        return Err(layout_error("Ingest children disagree with their canonical layout"));
    }
    let children = children.into_iter().zip(data.child_data()).map(|(child, data)| {
        ingest_layout(arrow_array::make_array(data.clone()), child.data_type()).map(|array| array.to_data())
    }).collect::<Result<Vec<_>>>()?;
    let data = data.into_builder().data_type(target.clone()).child_data(children).build()
        .map_err(|error| Anomaly::from_code(crate::errors::DOCUMENT_SCHEMA, error.to_string()))?;
    Ok(arrow_array::make_array(data))
}

/// The `_id` of `document`, refusing `missing-id` with the document in its context where it names none.
pub(crate) fn document_id(document: &StructFields<Value>, memory: &Arc<MemoryBudget>) -> Result<EntityId> {
    if let Some(id) = document.get("_id").filter(|id| !matches!(id, Value::Null | Value::Undefined)) {
        return id.entity_id();
    }
    let too_large = || invalid_documents("Transaction allocation exceeds address space");
    let bound = document.iter().try_fold(4096usize, |bytes, (key, value)| {
        let key_bytes = key.len().checked_mul(8).ok_or_else(too_large)?;
        let value_bytes = value.text_allocation_bound()?;
        bytes.checked_add(key_bytes).and_then(|bytes| bytes.checked_add(value_bytes)).ok_or_else(too_large)
    })?;
    let _scratch = memory.reserve(bound)?;
    let doc = rtdb_value::canonical_size::document_to_diagnostic_json(document)?;
    Err(Anomaly::from_code(crate::errors::MISSING_ID, "missing '_id'").with_context("doc", doc))
}

fn next_document_offset(offset: i32, length: usize) -> Result<i32> {
    let too_large = || invalid_documents("Transaction allocation exceeds address space");
    let length = i32::try_from(length).map_err(|_| too_large())?;
    offset.checked_add(length).ok_or_else(too_large)
}

fn invalid_documents(message: impl Into<String>) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_SOURCE_TRANSACTION, message) }




fn uuid_field(field: &arrow_schema::Field) -> bool {
    let metadata = field.metadata();
    field.data_type() == &DataType::FixedSizeBinary(16)
        && metadata.len() == 2
        && metadata.get(crate::EXTENSION_NAME_KEY).is_some_and(|name| name == crate::ExtensionType::Uuid.name())
        && metadata.get(crate::EXTENSION_METADATA_KEY).is_some_and(String::is_empty)
}

fn contains_uuid(field: &arrow_schema::Field) -> bool {
    match field.data_type() {
        DataType::Struct(fields) => fields.iter().any(|field| contains_uuid(field)),
        DataType::List(field) | DataType::FixedSizeList(field, _) => contains_uuid(field),
        DataType::Union(fields, _) => fields.iter().any(|(_, field)| contains_uuid(field)),
        _ => uuid_field(field),
    }
}

fn canonical_nullable_uuid(array: &ArrayRef, memory: &Arc<MemoryBudget>) -> Result<ArrayRef> {
    use crate::builders::{FundedColumnBuilder, FundedFixedSizeBinaryBuilder};
    let values = array.as_any().downcast_ref::<arrow_array::FixedSizeBinaryArray>()
        .ok_or_else(|| Anomaly::from_code(crate::errors::ARRAY_LAYOUT, "Expected fixed-size UUID values"))?;
    let credit = rtdb_budget::credit::Credit::new(memory);
    let mut output = FundedFixedSizeBinaryBuilder::with_capacity(&credit, values.len(), 16)?;
    for value in values.iter() {
        output.append_option(value)?;
    }
    Ok(Arc::clone(output.finish()?.array()))
}

fn canonical_mutation_scalar(array: &dyn Array) -> bool {
    if array.data_type() == &DataType::Null { return true; }
    let nulls = array.nulls();
    if nulls.is_some_and(|nulls| nulls.null_count() == 0 || !canonical_bitmap(nulls.inner())) {
        return false;
    }
    let null_rows = || nulls.into_iter().flat_map(|nulls| nulls.iter().enumerate())
        .filter_map(|(row, valid)| (!valid).then_some(row));
    let data = array.to_data();
    if data.offset() != 0 { return false; }
    let len = array.len();
    match (array.data_type(), data.buffers()) {
        (DataType::Boolean, [_]) => {
            let values = array.as_boolean().values();
            canonical_bitmap(values) && null_rows().all(|row| !values.value(row))
        }
        (DataType::Utf8 | DataType::Binary, [offsets, values]) => {
            let offsets = offsets.typed_data::<i32>();
            offsets.len().checked_sub(1) == Some(len) && offsets.first() == Some(&0)
                && offsets.last().and_then(|&end| usize::try_from(end).ok()) == Some(values.len())
                && null_rows().all(|row| offsets[row] == offsets[row + 1])
        }
        (ty, [values]) => {
            let width = match ty {
                DataType::FixedSizeBinary(width) => usize::try_from(*width).ok(),
                ty => ty.primitive_width(),
            };
            width.is_some_and(|width| len.checked_mul(width) == Some(values.len())
                && null_rows().all(|row| values[row * width..(row + 1) * width].iter().all(|&byte| byte == 0)))
        }
        _ => false,
    }
}

fn canonical_bitmap(bitmap: &arrow_buffer::BooleanBuffer) -> bool {
    let values = bitmap.inner();
    let bits = bitmap.len() % 8;
    bitmap.offset() == 0 && values.len() == bitmap.len().div_ceil(8)
        && (bits == 0 || values.last().is_some_and(|byte| *byte >> bits == 0))
}

fn canonical_argument_column(pages: &[&RecordBatch], index: usize, memory: &Arc<MemoryBudget>) -> Result<ArrayRef> {
    if let [page] = pages {
        let array = page.column(index);
        let nulls = array.logical_null_count();
        let canonical_signed = matches!(array.data_type(), DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64)
            && canonical_mutation_scalar(array.as_ref());
        if canonical_signed || nulls == array.len() || (nulls == 0 && !matches!(array.data_type(), DataType::Boolean | DataType::Struct(_) | DataType::List(_) | DataType::FixedSizeList(..))) {
            return Ok(Arc::clone(array));
        }
    }
    copy_argument_column(pages, index, memory)
}

fn copy_argument_column(pages: &[&RecordBatch], index: usize, memory: &Arc<MemoryBudget>) -> Result<ArrayRef> {
    // The source body digest includes the payload beneath null slots and the padding on a Boolean vector.
    let rows = pages.iter().try_fold(0usize, |rows, page| rows.checked_add(page.num_rows()).ok_or_else(overflow))?;
    let base = rows.checked_mul(64).and_then(|bytes| bytes.checked_add(pages.len().checked_mul(64)?))
        .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(overflow)?;
    let bound = pages.iter().try_fold(base, |bytes, page| {
        let column = page.column(index);
        let field = page.schema_ref().field(index);
        if !matches!(field.data_type(), DataType::Struct(_) | DataType::List(_) | DataType::FixedSizeList(..)) {
            return bytes.checked_add(column.get_array_memory_size().checked_mul(4).ok_or_else(overflow)?).ok_or_else(overflow);
        }
        let bytes = bytes.checked_add(field.size().checked_mul(8).ok_or_else(overflow)?).ok_or_else(overflow)?;
        (0..page.num_rows()).try_fold(bytes, |bytes, row| {
            bytes.checked_add(crate::estimate_copy_cell_bytes(field, column.as_ref(), row)?).ok_or_else(overflow)
        })
    })?;
    let mut reservation = memory.reserve(bound)?;
    let mut cells = Vec::with_capacity(rows);
    let sources = pages.iter().enumerate().map(|(source, page)| {
        cells.extend((0..page.num_rows()).map(|row| Some((source, row))));
        page.column(index).as_ref()
    }).collect::<Vec<_>>();
    let column = crate::copy_nullable_cells(&sources, &cells)?;
    drop(sources);
    drop(cells);
    Arc::get_mut(&mut reservation).expect("argument selection owns its reservation").shrink_to(column.get_array_memory_size())?;
    Ok(Arc::clone(FundedColumn::admit_transport(column, reservation, None)?.array()))
}

pub fn plain_scalar_field(field: &arrow_schema::Field) -> bool {
    field.metadata().is_empty() && match field.data_type() {
        DataType::Boolean | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 |
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 |
        DataType::Float32 | DataType::Float64 | DataType::Utf8 | DataType::Binary | DataType::FixedSizeBinary(_) => true,
        DataType::Null => field.is_nullable(),
        _ => false,
    }
}

#[cfg(test)]
mod tests;
