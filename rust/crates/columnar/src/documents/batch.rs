//! The transaction's document values: row documents (`Documents`) and Arrow documents (`ArrowDocuments`), each
//! admitted once through the document normaliser of this module.
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, StructArray, cast::AsArray};
use arrow_schema::{DataType, Fields, Schema};
use rtdb_budget::allocation::allocation_overflow as overflow;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{id::EntityId, logical::{ListKind, LogicalType}, ordered::StructFields, value::Value}};

use crate::memory::sole_charge;
use crate::{ArrowCell, ColumnReader, FundedBatch, FundedColumn, column_presence::{Presence, presence}, from_field};
use super::{DocumentPage, RowDocuments, batch_step, compatible_document_field, compatible_float_cell, contains_fixed_size_list, normalized_document_array, normalized_field};

#[derive(Clone, Debug)]
pub struct Documents(Arc<DocumentBatch>);

#[derive(Debug)]
struct DocumentBatch {
    rows: Vec<StructFields<Value>>,
    layout: DocumentLayout,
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

    /// Appends the fields of a document that `named` holds, without the undefined ones. Returns false for a non-document
    /// cell.
    pub fn push_cell(&mut self, reader: &ColumnReader<'_>, array: &dyn Array, row: usize, named: &BTreeSet<String>) -> Result<bool> {
        if array.data_type() == &DataType::Null { return Ok(false); }
        let mut cell = self.reservation.budget().reserve(reader.read_allocation_bound(array, row)?)?;
        let Value::Struct(mut document) = reader.read(array, row)? else { return Ok(false); };
        document.retain(|name, value| batch_step::builder_cell_kept(matches!(value, Value::Undefined), named.contains(name)));
        let cell = sole_charge(&mut cell)?;
        cell.settle_to(Value::document_retained_bytes(&document)?)?;

        self.append_document(document, cell)?;
        Ok(true)
    }

    fn append_document(&mut self, document: StructFields<Value>, cell: &mut MemoryReservation) -> Result<()> {
        let lease = sole_charge(&mut self.reservation)?;
        if batch_step::rows_need_grow(self.rows.len(), self.rows.capacity()) {
            let old = self.rows.capacity();
            let capacity = batch_step::next_row_capacity(old).ok_or_else(overflow)?;
            let entry = std::mem::size_of::<StructFields<Value>>();
            lease.extend(capacity.checked_mul(entry).ok_or_else(overflow)?)?;
            self.rows.reserve_exact(capacity.checked_sub(old).ok_or_else(overflow)?);
            let held = old.checked_mul(entry).ok_or_else(overflow)?;
            lease.settle_to(lease.bytes().checked_sub(held).ok_or_else(overflow)?)?;
        }
        lease.absorb(cell)?;
        self.rows.push(document);
        Ok(())
    }

    pub fn finish(self) -> Result<Documents> {
        let Self { mut rows, mut reservation } = self;
        let mut layout = reservation.budget().reserve(128)?;
        let layout_charge = sole_charge(&mut layout)?;
        let columns = Self::column_names(&rows, layout_charge)?;
        sole_charge(&mut reservation)?.absorb(layout_charge)?;
        for row in &mut rows { row.values_mut().try_for_each(Value::admit_object_dates)?; }
        Ok(Documents(Arc::new(DocumentBatch { rows, layout: DocumentLayout::Submitted(columns), _reservation: reservation })))
    }

    fn column_names(rows: &[StructFields<Value>], layout_charge: &mut MemoryReservation) -> Result<Vec<String>> {
        let mut names = BTreeSet::new();
        let mut columns = Vec::new();
        for name in rows.iter().flat_map(|row| row.keys()) {
            if names.contains(name) { continue; }
            layout_charge.extend(name.len().checked_add(256).ok_or_else(overflow)?)?;
            names.insert(name);
            columns.push(name.clone());
        }
        drop(names);
        let bytes = columns.iter().try_fold(
            columns.capacity().checked_mul(std::mem::size_of::<String>()).and_then(|bytes| bytes.checked_add(128)).ok_or_else(overflow)?,
            |bytes, name| bytes.checked_add(name.capacity()).ok_or_else(overflow),
        )?;
        layout_charge.settle_to(bytes)?;
        Ok(columns)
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

    pub(crate) fn new(fields: &Fields, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let schema = Schema::new(fields.clone());
        let mut reservation = memory.reserve(crate::ipc::schema_translation_bound(&schema)?)?;
        let columns = fields.iter().map(|field| field.name().clone()).collect::<Vec<_>>();
        let types = fields.iter().map(|field| Ok((field.name().clone(), from_field(field)?))).collect::<Result<StructFields<_>>>()?;
        if !batch_step::unique_columns_match(types.len(), fields.len()) {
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
        let lease = sole_charge(&mut reservation)?;
        lease.settle_to(retained)?;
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
        Self::validate_order(&rows, &columns)?;
        for row in &mut rows { row.values_mut().try_for_each(Value::admit_object_dates)?; }
        Ok(Self(Arc::new(DocumentBatch { rows, layout: DocumentLayout::Submitted(columns), _reservation: reservation })))
    }

    fn validate_order(rows: &[StructFields<Value>], columns: &[String]) -> Result<()> {
        let names: BTreeSet<&str> = columns.iter().map(String::as_str).collect();
        let unique = batch_step::unique_columns_match(names.len(), columns.len());
        let covered = rows.iter().all(|row| row.keys().all(|name| names.contains(name.as_str())));
        if !batch_step::submitted_layout(unique, covered) {
            return Err(Anomaly::from_code(crate::errors::DOCUMENT_SCHEMA, "Document columns must be unique and cover every field in every row"));
        }
        Ok(())
    }

    pub fn rows(&self) -> &[StructFields<Value>] { &self.0.rows }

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

    fn row_temporary_bytes(
        array: &StructArray,
        row: usize,
        omit_nulls: bool,
        explicit: Option<&BTreeSet<String>>,
        entry: usize,
    ) -> Result<usize> {
        let mut temporary = 4096usize;
        for (field, column) in array.fields().iter().zip(array.columns()) {
            if !include_row_field(field, column.as_ref(), row, omit_nulls, explicit) { continue; }
            let value = if field_is_bottom(field) { 0 } else { crate::estimate_read_cell_bytes(field, column.as_ref(), row)? };
            temporary = temporary.checked_add(value)
                .and_then(|bytes| bytes.checked_add(field.name().len()))
                .and_then(|bytes| bytes.checked_add(entry))
                .ok_or_else(overflow)?;
        }
        Ok(temporary)
    }

    fn read_arrow_row_cell(
        field: &arrow_schema::Field,
        column: &dyn Array,
        reader: &crate::ColumnReader<'_>,
        row: usize,
        omit_nulls: bool,
        has_explicit: bool,
    ) -> Result<Option<Value>> {
        let mut value = if field_is_bottom(field) { Value::Undefined } else { reader.read(column, row)? };
        if !batch_step::preserve_null_cell(has_explicit, omit_nulls, field.name() == "_id") && matches!(value, Value::Null) {
            return Ok(None);
        }
        value.admit_object_dates()?;
        Ok(Some(value))
    }

    fn read_arrow_row(
        array: &StructArray,
        readers: &[crate::ColumnReader<'_>],
        row: usize,
        omit_nulls: bool,
        explicit: Option<&BTreeSet<String>>,
    ) -> Result<StructFields<Value>> {
        let mut document = StructFields::new();
        for ((field, column), reader) in array.fields().iter().zip(array.columns()).zip(readers) {
            if !include_row_field(field, column.as_ref(), row, omit_nulls, explicit) { continue; }
            if let Some(value) = Self::read_arrow_row_cell(field, column.as_ref(), reader, row, omit_nulls, explicit.is_some())? {
                document.insert(field.name().clone(), value);
            }
        }
        Self::check_presence(explicit, document.len())?;
        Ok(document)
    }

    fn check_presence(explicit: Option<&BTreeSet<String>>, count: usize) -> Result<()> {
        if explicit.is_some_and(|fields| !batch_step::unique_columns_match(count, fields.len())) {
            return Err(Anomaly::from_code(crate::errors::DOCUMENT_PRESENCE, "Document presence names an unknown column"));
        }
        Ok(())
    }

    pub(crate) fn read_arrow_with_presence(
        array: &StructArray, layout: Arc<DecodedDocumentLayout>, omit_nulls: bool,
        presence: Option<&[BTreeSet<String>]>, memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        if presence.is_some_and(|rows| !batch_step::presence_len_matches(rows.len(), array.len())) {
            return Err(Anomaly::from_code(crate::errors::DOCUMENT_PRESENCE, "Document presence must cover every row"));
        }
        if array.fields() != &layout.physical {
            return Err(Anomaly::from_code(crate::errors::DOCUMENT_SCHEMA, "Document arrays and their column layout differ"));
        }
        Self::decode_rows(array, layout, omit_nulls, presence, memory)
    }

    fn decode_rows(
        array: &StructArray, layout: Arc<DecodedDocumentLayout>, omit_nulls: bool,
        presence: Option<&[BTreeSet<String>]>, memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let mut retained = array.len().checked_mul(std::mem::size_of::<StructFields<Value>>())
            .and_then(|bytes| bytes.checked_add(128)).ok_or_else(overflow)?;
        let mut reservation = memory.reserve(retained)?;
        let entry = std::mem::size_of::<(String, Value)>() * 16 + 256;
        let readers = array.fields().iter().map(|field| crate::ColumnReader::new(field)).collect::<Result<Vec<_>>>()?;
        let mut rows = Vec::with_capacity(array.len());
        for row in 0..array.len() {
            if array.is_null(row) { return Err(Anomaly::from_code(crate::errors::INVALID_IPC, "Document is not a struct")); }
            let explicit = presence.map(|rows| rows.get(row).ok_or_else(|| {
                Anomaly::from_code(crate::errors::DOCUMENT_PRESENCE, "Document presence must cover every row")
            })).transpose()?;
            let temporary = Self::row_temporary_bytes(array, row, omit_nulls, explicit, entry)?;
            let lease = sole_charge(&mut reservation)?;
            lease.cover(retained.checked_add(temporary).ok_or_else(overflow)?)?;
            let document = Self::read_arrow_row(array, &readers, row, omit_nulls, explicit)?;
            retained = retained.checked_add(Value::document_retained_bytes(&document)?).ok_or_else(overflow)?;
            lease.settle_to(retained)?;
            rows.push(document);
        }
        Ok(Self(Arc::new(DocumentBatch { rows, layout: DocumentLayout::Decoded(layout), _reservation: reservation })))
    }
}

#[derive(Clone, Debug)]
pub struct ArrowDocuments {
    array: StructArray,
    layout: Arc<DecodedDocumentLayout>,
    source_bytes: Option<usize>,
}

impl ArrowDocuments {
    pub fn from_batch(batch: &FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        Self::from_record_batch(batch.as_record_batch(), memory)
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
            return Self::empty_upload(memory);
        };
        if let Some(documents) = Self::from_canonical_ingest_pages(pages, memory)? {
            return Ok(documents);
        }

        Self::align_upload(pages, page, memory)
    }

    fn empty_upload(memory: &Arc<MemoryBudget>) -> Result<Self> {
        let fields = Fields::from(Vec::<Arc<arrow_schema::Field>>::new());
        let layout = DecodedDocumentLayout::new(&fields, memory)?;
        Ok(Self { array: StructArray::new_empty_fields(0, None), layout, source_bytes: None })
    }

    fn align_upload(pages: &[&RecordBatch], page: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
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

    fn align_canonical_ingest_array(array: ArrayRef, ty: &LogicalType, target: &DataType, memory: &Arc<MemoryBudget>) -> Result<Option<ArrayRef>> {
        if *ty == LogicalType::Null {
            return Ok(Some(Arc::new(arrow_array::NullArray::new(array.len())) as ArrayRef));
        }
        let Some(array) = normalized_document_array(&array, memory)? else { return Ok(None); };
        let Ok(array) = ingest_layout(array, target) else { return Ok(None); };
        Ok(Some(array))
    }

    fn canonical_ingest_column(
        pages: &[&RecordBatch],
        index: usize,
        field: &arrow_schema::Field,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<(arrow_schema::Field, ArrayRef)>> {
        let known = if let [page] = pages {
            let source = argument_source(page, index)?;
            let Some(ty) = ingest_type(field, source.as_ref())? else { return Ok(None); };
            Some(ty)
        } else { None };
        let array = canonical_argument_column(pages, index, memory)?;
        Self::align_ingest_column(field, array, known, memory)
    }

    fn align_ingest_column(field: &arrow_schema::Field, array: ArrayRef, known: Option<LogicalType>, memory: &Arc<MemoryBudget>)
        -> Result<Option<(arrow_schema::Field, ArrayRef)>> {
        let Some(ty) = (match known { Some(ty) => Some(ty), None => ingest_type(field, array.as_ref())? }) else {
            return Ok(None);
        };
        let target = crate::to_field(field.name(), &ty)?;
        let Some(array) = Self::align_canonical_ingest_array(array, &ty, target.data_type(), memory)? else {
            return Ok(None);
        };
        Ok(Some((target, array)))
    }

    fn from_canonical_ingest_pages(pages: &[&RecordBatch], memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        let Some(batch) = pages.iter().copied().find(|page| page.num_rows() != 0) else { return Ok(None); };
        let schema = batch.schema();
        if batch.num_columns() == 0 { return Ok(None); }
        Self::canonical_pages(pages, &schema, memory)
    }

    fn canonical_pages(pages: &[&RecordBatch], schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        let _schema = memory.reserve(crate::ipc::schema_translation_bound(schema)?)?;
        let mut fields = Vec::with_capacity(schema.fields().len());
        let mut columns = Vec::with_capacity(schema.fields().len());
        for (index, field) in schema.fields().iter().enumerate() {
            let Some((target, array)) = Self::canonical_ingest_column(pages, index, field, memory)? else {
                return Ok(None);
            };
            fields.push(target);
            columns.push(array);
        }
        let canonical = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .map_err(|error| Anomaly::from_code(crate::errors::DOCUMENT_SCHEMA, error.to_string()))?;
        Self::from_record_batch(&canonical, memory)
    }

    fn uuid_column_compatible(field: &arrow_schema::Field, array: &ArrayRef) -> bool {
        if !contains_uuid(field) { return true; }
        uuid_field(field) && !(array.is_null(0) && !batch_step::all_null_column(array.logical_null_count(), array.len()))
    }

    pub fn from_record_batch(batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        let schema = batch.schema();
        if !Self::compatible_batch(batch, true) {
            return Ok(None);
        }
        if !Self::compatible_ids(batch) {
            return Ok(None);
        }
        let _schema = memory.reserve(crate::ipc::schema_translation_bound(&schema)?)?;
        if !Self::unique_names(&schema) { return Ok(None); }
        Self::prepare_columns(batch, &schema, memory)
    }

    fn compatible_ids(batch: &RecordBatch) -> bool {
        batch.schema_ref().fields().iter().zip(batch.columns()).all(|(field, array)| Self::uuid_column_compatible(field, array))
    }

    fn compatible_batch(batch: &RecordBatch, normalize: bool) -> bool {
        batch.num_rows() != 0 && batch.schema_ref().fields().iter().all(|field| compatible_document_field(field, normalize))
    }

    fn unique_names(schema: &Schema) -> bool {
        let names = schema.fields().iter().map(|field| field.name()).collect::<BTreeSet<_>>();
        batch_step::unique_columns_match(names.len(), schema.fields().len())
    }

    fn prepare_one_column(
        field: &arrow_schema::Field,
        array: &ArrayRef,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<(arrow_schema::Field, ArrayRef)>> {
        let logical = from_field(field)?;
        crate::validate_readable_column(field, array.as_ref(), &logical, memory)?;
        let presence = presence(array.len(), array.logical_null_count());
        let Some(array) = Self::prepare_array(array, field, presence, memory)? else { return Ok(None); };
        let normalized = normalized_field(&field.clone().with_nullable(!matches!(presence, Presence::Filled)), &array);
        Ok(Some((normalized, array)))
    }

    fn prepare_array(array: &ArrayRef, field: &arrow_schema::Field, presence: Presence, memory: &Arc<MemoryBudget>) -> Result<Option<ArrayRef>> {
        match presence {
            Presence::Unseen | Presence::Null => Ok(Some(Arc::new(arrow_array::NullArray::new(array.len())))),
            Presence::Nullable if uuid_field(field) => canonical_nullable_uuid(array, memory).map(Some),
            Presence::Nullable | Presence::Filled => normalized_document_array(array, memory),
        }
    }

    fn prepare_columns(batch: &RecordBatch, schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        let mut fields = Vec::with_capacity(schema.fields().len());
        let mut columns = Vec::with_capacity(schema.fields().len());
        for (field, array) in schema.fields().iter().zip(batch.columns()) {
            let Some((norm_field, norm_col)) = Self::prepare_one_column(field, array, memory)? else {
                return Ok(None);
            };
            fields.push(norm_field);
            columns.push(norm_col);
        }
        let fields = Fields::from(fields);
        let layout = DecodedDocumentLayout::new(&fields, memory)?;
        let array = StructArray::try_new_with_length(fields, columns, None, batch.num_rows())
            .map_err(|error| Anomaly::from_code(crate::errors::DOCUMENT_SCHEMA, error.to_string()))?;
        Ok(Some(Self { array, layout, source_bytes: None }))
    }

    pub(crate) fn from_source(array: &StructArray, layout: Arc<DecodedDocumentLayout>, source_bytes: usize, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        if array.null_count() != 0 { return Ok(None); }
        Self::validate_fixed(array, &layout, memory)?;
        Ok(Some(Self { array: array.clone(), layout, source_bytes: Some(source_bytes) }))
    }

    fn validate_fixed(array: &StructArray, layout: &DecodedDocumentLayout, memory: &Arc<MemoryBudget>) -> Result<()> {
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
        Ok(())
    }

    pub fn patch_parameter(&self, iids: &[rtdb_storage_encoding::id::Iid], memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
        use arrow_schema::Field;
        if !batch_step::presence_len_matches(iids.len(), self.array.len()) {
            return Err(Anomaly::from_code(crate::errors::INVALID_IIDS, "Document and IID counts differ"));
        }
        let bound = batch_step::patch_param_bound(self.array.get_array_memory_size(), iids.len()).ok_or_else(overflow)?;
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
        if !Self::compatible_batch(batch, false) || !Self::unique_names(batch.schema_ref()) {
            return Ok(None);
        }
        let layout = DecodedDocumentLayout::new(batch.schema_ref().fields(), memory)?;
        Ok(Some(Self { array: StructArray::from(batch.clone()), layout, source_bytes: None }))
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
        if pages.len() == 1 && let Some(page) = pages.pop() { return Ok(page); }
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
        DocumentPage::Arrow { array: &self.array, columns: &self.layout.columns, types: &self.layout.types }
    }




    pub fn row_count(&self) -> usize { self.array.len() }
    /// Row `row` as one document with every column present, nulls kept.
    pub fn document_at(&self, row: usize, memory: &Arc<MemoryBudget>) -> Result<Documents> {
        Documents::read_arrow(&self.array.slice(row, 1), Arc::clone(&self.layout), false, memory)
    }
    pub fn array(&self) -> &StructArray { &self.array }
    pub fn columns(&self) -> &[String] { &self.layout.columns }
    pub fn column_type(&self, name: &str) -> Option<&LogicalType> { self.layout.types.get(name) }
    pub fn source_bytes(&self) -> Option<usize> { self.source_bytes }







    /// The documents as rows.
    pub fn to_rows(&self, omit_nulls: bool, memory: &Arc<MemoryBudget>) -> Result<Documents> {
        Documents::read_arrow(&self.array, Arc::clone(&self.layout), omit_nulls, memory)
    }

    pub fn with_entity_id<T>(
        &self, row: usize, reader: Option<&(usize, ColumnReader)>, memory: &Arc<MemoryBudget>,
        visit: impl FnOnce(crate::EntityIdRef<'_>) -> T,
    ) -> Result<T> {
        if let Some((index, reader)) = reader {
            let column = self.array.columns().get(*index).ok_or_else(|| invalid_documents("Document column is outside its page"))?;
            if column.data_type() != &DataType::Null && column.is_valid(row) {
                return self.visit_id(*index, reader, column, row, memory, visit);
            }
        }
        self.visit_document_id(row, memory, visit)
    }

    fn visit_id<T>(&self, index: usize, reader: &ColumnReader<'_>, column: &ArrayRef, row: usize, memory: &Arc<MemoryBudget>,
        visit: impl FnOnce(crate::EntityIdRef<'_>) -> T) -> Result<T> {
        if let Some(id) = reader.borrow_entity_id(column.as_ref(), row) { return Ok(visit(id)); }
        let field = self.array.fields().get(index).ok_or_else(|| invalid_documents("Document column is outside its page"))?;
        {
            let _scratch = memory.reserve(crate::estimate_read_cell_bytes(field, column.as_ref(), row)?)?;
            if let Some(id) = reader.read_entity_id(column.as_ref(), row)? { return Ok(visit(id)); }
        }
        self.visit_document_id(row, memory, visit)
    }

    fn visit_document_id<T>(&self, row: usize, memory: &Arc<MemoryBudget>, visit: impl FnOnce(crate::EntityIdRef<'_>) -> T) -> Result<T> {
        if let Ok(Some(error)) = self.missing_float_document_id(row, memory) {
            return Err(error);
        }
        let slice = self.array.slice(row, 1);
        let rows = Documents::read_arrow(&slice, Arc::clone(&self.layout), false, memory)?;
        let document = rows.rows().first().ok_or_else(|| invalid_documents("Document row is outside its page"))?;
        document_id(document, memory).map(|id| visit((&id).into()))
    }

    pub(crate) fn missing_float_document_id(&self, row: usize, memory: &Arc<MemoryBudget>) -> Result<Option<Anomaly>> {
        use serde_json::Value as Json;

        let cells = self.array.fields().iter().zip(self.array.columns())
            .map(|(field, array)| ArrowCell { field, array: array.as_ref(), row });
        let mut scratch = memory.reserve(4096)?;
        let lease = sole_charge(&mut scratch)?;
        let mut document = serde_json::Map::new();
        let mut found_float = false;
        for cell in cells {
            let Some(value) = convert_diagnostic_cell(cell, 1, true, &mut found_float, lease)? else { return Ok(None); };
            document.insert(cell.field.name().clone(), value);
        }
        if !found_float { return Ok(None); }
        Ok(Some(Anomaly::from_code(crate::errors::MISSING_ID, "missing '_id'").with_context("doc", Json::Object(document))))
    }

    /// The value of `column` in `row`: `None` where the documents have no such column or `row` holds it null.
    pub fn value_at(&self, row: usize, column: &str, memory: &Arc<MemoryBudget>) -> Result<Option<Value>> {
        let mut columns = self.array.fields().iter().zip(self.array.columns());
        let Some((field, array)) = columns.find(|(field, _)| field.name() == column) else { return Ok(None) };
        if array.data_type() == &DataType::Null || array.is_null(row) { return Ok(None); }
        let _scratch = memory.reserve(crate::estimate_read_cell_bytes(field, array.as_ref(), row)?)?;
        crate::read_value(field, array.as_ref(), row).map(Some)
    }

    pub fn id_reader(&self) -> Result<Option<(usize, ColumnReader<'_>)>> {
        self.array.fields().iter().enumerate().find(|(_, field)| field.name() == "_id")
            .map(|(index, field)| Ok((index, ColumnReader::new(field)?))).transpose()
    }
}

fn field_is_bottom(field: &arrow_schema::Field) -> bool {
    batch_step::is_bottom_field(field.data_type() == &DataType::Null, field.is_nullable())
}

fn include_row_field(
    field: &arrow_schema::Field,
    column: &dyn Array,
    row: usize,
    omit_nulls: bool,
    explicit: Option<&BTreeSet<String>>,
) -> bool {
    if let Some(fields) = explicit {
        return fields.contains(field.name());
    }
    let preserve = batch_step::preserve_null_cell(false, omit_nulls, field.name() == "_id");
    batch_step::include_arrow_child(
        preserve,
        field_is_bottom(field),
        field.data_type() == &DataType::Null,
        column.is_valid(row),
    )
}

const DIAGNOSTIC_MAX_DEPTH: usize = 128;

fn diagnostic_float_json(value: f64) -> serde_json::Value {
    use serde_json::Value as Json;
    if let Some(num) = serde_json::Number::from_f64(value) {
        return Json::Number(num);
    }
    let text = if value.is_nan() { "NaN" } else if value.is_sign_positive() { "Infinity" } else { "-Infinity" };
    Json::String(text.into())
}

fn convert_diagnostic_float_list(
    field: &arrow_schema::Field,
    array: &dyn Array,
    range: std::ops::Range<usize>,
    depth: usize,
    found_float: &mut bool,
    lease: &mut MemoryReservation,
) -> Result<Option<serde_json::Value>> {
    use arrow_array::types::{Float32Type, Float64Type};
    use serde_json::Value as Json;
    if !batch_step::float_list_depth_ok(depth, DIAGNOSTIC_MAX_DEPTH, range.is_empty()) { return Ok(None); }
    *found_float = true;
    lease.extend(range.len().checked_mul(std::mem::size_of::<Json>()).ok_or_else(overflow)?)?;
    let items = range.map(|row| {
        let cell = (ArrowCell { field, array, row }).physical()?;
        Ok(if cell.is_null()? {
            Json::Null
        } else if cell.field.data_type() == &DataType::Float32 {
            diagnostic_float_json(f64::from(cell.array.as_primitive::<Float32Type>().value(cell.row)))
        } else {
            diagnostic_float_json(cell.array.as_primitive::<Float64Type>().value(cell.row))
        })
    }).collect::<Result<_>>()?;
    Ok(Some(Json::Array(items)))
}

fn convert_diagnostic_struct<'a>(
    fields: impl Iterator<Item = ArrowCell<'a>>,
    depth: usize,
    found_float: &mut bool,
    lease: &mut MemoryReservation,
) -> Result<Option<serde_json::Value>> {
    let mut document = serde_json::Map::new();
    for child in fields {
        let Some(value) = convert_diagnostic_cell(child, depth + 1, true, found_float, lease)? else { return Ok(None); };
        document.insert(child.field.name().clone(), value);
    }
    Ok(Some(serde_json::Value::Object(document)))
}

fn convert_diagnostic_list<'a>(
    items: impl Iterator<Item = ArrowCell<'a>>,
    depth: usize,
    found_float: &mut bool,
    lease: &mut MemoryReservation,
) -> Result<Option<serde_json::Value>> {
    let mut list = Vec::new();
    for child in items {
        let Some(value) = convert_diagnostic_cell(child, depth + 1, false, found_float, lease)? else { return Ok(None); };
        list.push(value);
    }
    Ok(Some(serde_json::Value::Array(list)))
}

fn convert_diagnostic_null_or_absent(cell: ArrowCell<'_>, physical: ArrowCell<'_>, allow_bottom: bool) -> Result<Option<Option<serde_json::Value>>> {
    use serde_json::Value as Json;
    if cell.field.data_type() == &DataType::Null {
        return Ok(Some(batch_step::diagnostic_null(cell.field.is_nullable(), allow_bottom).then_some(Json::Null)));
    }
    if cell.array.is_null(cell.row) || masked_float(cell, physical)? {
        return Ok(Some(Some(Json::Null)));
    }
    Ok(None)
}

fn masked_float(cell: ArrowCell<'_>, physical: ArrowCell<'_>) -> Result<bool> {
    Ok(physical.is_null()? && compatible_float_cell(cell, None))
}

fn convert_diagnostic_scalar(
    cell: ArrowCell<'_>,
    physical: ArrowCell<'_>,
    allow_bottom: bool,
    lease: &mut MemoryReservation,
) -> Result<Option<serde_json::Value>> {
    if let Some(early) = convert_diagnostic_null_or_absent(cell, physical, allow_bottom)? {
        return Ok(early);
    }
    if !matches!(physical.logical_type()?, LogicalType::Scalar(_)) { return Ok(None); }
    lease.extend(crate::estimate_read_cell_bytes(cell.field, cell.array, cell.row)?)?;
    let mut value = crate::read_value(cell.field, cell.array, cell.row)?;
    value.admit_object_dates()?;
    lease.extend(value.text_allocation_bound()?)?;
    Ok(Some(rtdb_storage_encoding::canonical_size::value_to_diagnostic_json(&value)?))
}

fn convert_diagnostic_container(
    cell: ArrowCell<'_>,
    depth: usize,
    found_float: &mut bool,
    lease: &mut MemoryReservation,
) -> Result<Option<Option<serde_json::Value>>> {
    if matches!(cell.field.data_type(), DataType::Struct(_)) && let Some(fields) = cell.structure() {
        return Ok(Some(convert_diagnostic_struct(fields, depth, found_float, lease)?));
    }
    diagnostic_sequence(cell, depth, found_float, lease)
}

fn diagnostic_sequence(cell: ArrowCell<'_>, depth: usize, found_float: &mut bool, lease: &mut MemoryReservation)
    -> Result<Option<Option<serde_json::Value>>> {
    let list = matches!(cell.field.data_type(), DataType::List(_) | DataType::FixedSizeList(..));
    if batch_step::diagnostic_sequence(list, cell.field.metadata().is_empty()) {
        if let Some(items) = cell.sequence() {
            return Ok(Some(convert_diagnostic_list(items, depth, found_float, lease)?));
        }
    }
    Ok(None)
}

fn convert_diagnostic_cell(
    cell: ArrowCell<'_>,
    depth: usize,
    allow_bottom: bool,
    found_float: &mut bool,
    lease: &mut MemoryReservation,
) -> Result<Option<serde_json::Value>> {
    if !batch_step::float_convert_depth_ok(depth, DIAGNOSTIC_MAX_DEPTH) { return Ok(None); }
    let physical = cell.physical()?;
    lease.extend(cell.field.name().len().checked_add(512).ok_or_else(overflow)?)?;
    diagnostic_value(cell, physical, depth, allow_bottom, found_float, lease)
}

fn diagnostic_value(cell: ArrowCell<'_>, physical: ArrowCell<'_>, depth: usize, allow_bottom: bool,
    found_float: &mut bool, lease: &mut MemoryReservation) -> Result<Option<serde_json::Value>> {
    if let Some((field, array, range)) = physical.sequence_range()
        && diagnostic_float(cell, physical)
    {
        return convert_diagnostic_float_list(field, array, range, depth, found_float, lease);
    }
    if let Some(container) = convert_diagnostic_container(cell, depth, found_float, lease)? {
        return Ok(container);
    }
    convert_diagnostic_scalar(cell, physical, allow_bottom, lease)
}

fn diagnostic_float(cell: ArrowCell<'_>, physical: ArrowCell<'_>) -> bool {
    batch_step::diagnostic_float(physical.float_list_span().is_some(), compatible_float_cell(cell, None))
}

fn ingest_struct_type(fields: &Fields, array: &dyn Array) -> Result<Option<LogicalType>> {
    if array.null_count() != 0 { return Ok(None); }
    let array = array.as_struct();
    let mut types = StructFields::new();
    for (field, column) in fields.iter().zip(array.columns()) {
        let Some(ty) = ingest_type(field, column.as_ref())? else { return Ok(None); };
        if types.insert(field.name().clone(), ty).is_some() { return Ok(None); }
    }
    Ok(Some(LogicalType::Struct(types)))
}

fn ingest_list_type(field: &arrow_schema::Field, array: &dyn Array) -> Result<Option<LogicalType>> {
    if array.null_count() != 0 { return Ok(None); }
    let array = array.as_list::<i32>();
    let offsets = array.value_offsets();
    let (Some(&start), Some(&end)) = (offsets.first(), offsets.last()) else { return Ok(None); };
    let (start, end) = (start as usize, end as usize);
    let values = array.values().slice(start, end - start);
    let Some(element) = ingest_type(field, values.as_ref())? else { return Ok(None); };
    Ok(Some(LogicalType::List { kind: ListKind::List, element: Box::new(element) }))
}

fn ingest_fixed_list_type(field: &arrow_schema::Field, width: i32, array: &dyn Array) -> Result<Option<LogicalType>> {
    if array.null_count() != 0 { return Ok(None); }
    let array = array.as_fixed_size_list();
    let Some(element) = ingest_type(field, array.values().as_ref())? else { return Ok(None); };
    Ok(Some(LogicalType::List { kind: ListKind::FixedSizeList(width), element: Box::new(element) }))
}

fn ingest_scalar_type(field: &arrow_schema::Field, array: &dyn Array) -> Result<Option<LogicalType>> {
    let ty = field.data_type();
    let temporal = field.metadata().is_empty() && matches!(
        ty, DataType::Date32 | DataType::Date64 | DataType::Time32(_) | DataType::Time64(_) | DataType::Duration(_)
    );
    if !batch_step::ingest_scalar(ty == &DataType::Null, plain_scalar_field(field), temporal) { return Ok(None); }
    Ok(Some(crate::execution_field_type(&field.clone().with_nullable(array.null_count() != 0))?))
}

fn ingest_type(field: &arrow_schema::Field, array: &dyn Array) -> Result<Option<LogicalType>> {
    if !batch_step::ingest_candidate(field.metadata().is_empty(), array.is_empty()) { return Ok(None); }
    if batch_step::all_null_column(array.logical_null_count(), array.len()) {
        return Ok((!field_is_bottom(field)).then_some(LogicalType::Null));
    }
    ingest_present(field, array)
}

fn ingest_present(field: &arrow_schema::Field, array: &dyn Array) -> Result<Option<LogicalType>> {
    match field.data_type() {
        DataType::Struct(fields) => ingest_struct_type(fields, array),
        DataType::List(child) => ingest_list_type(child, array),
        DataType::FixedSizeList(child, width) => ingest_fixed_list_type(child, *width, array),
        _ => ingest_scalar_type(field, array),
    }
}

pub(super) fn ingest_layout(array: ArrayRef, target: &DataType) -> Result<ArrayRef> {
    if array.data_type() == target { return Ok(array); }
    if *target == DataType::Null && batch_step::all_null_column(array.logical_null_count(), array.len()) {
        return Ok(Arc::new(arrow_array::NullArray::new(array.len())));
    }
    ingest_children(array, target)
}

fn ingest_children(array: ArrayRef, target: &DataType) -> Result<ArrayRef> {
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
    let doc = rtdb_storage_encoding::canonical_size::document_to_diagnostic_json(document)?;
    Err(Anomaly::from_code(crate::errors::MISSING_ID, "missing '_id'").with_context("doc", doc))
}

fn next_document_offset(offset: i32, length: usize) -> Result<i32> {
    batch_step::next_doc_offset(offset, length)
        .ok_or_else(|| invalid_documents("Transaction allocation exceeds address space"))
}

fn invalid_documents(message: impl rtdb_value::error::Wording) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_SOURCE_TRANSACTION, message) }




fn uuid_field(field: &arrow_schema::Field) -> bool {
    let metadata = field.metadata();
    batch_step::uuid_metadata(
        field.data_type() == &DataType::FixedSizeBinary(16), metadata.len(),
        metadata.get(crate::EXTENSION_NAME_KEY).is_some_and(|name| name == crate::ExtensionType::Uuid.name()),
        metadata.get(crate::EXTENSION_METADATA_KEY).is_some_and(String::is_empty),
    )
}

fn contains_uuid(field: &arrow_schema::Field) -> bool {
    match field.data_type() {
        DataType::Struct(fields) => fields.iter().any(|field| contains_uuid(field)),
        DataType::List(field) | DataType::FixedSizeList(field, _) => contains_uuid(field),
        DataType::Union(fields, _) => union_has_uuid(fields),
        _ => uuid_field(field),
    }
}

fn union_has_uuid(fields: &arrow_schema::UnionFields) -> bool {
    fields.iter().any(|(_, field)| contains_uuid(field))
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

fn canonical_scalar_width(ty: &DataType) -> Option<usize> {
    match ty {
        DataType::FixedSizeBinary(width) => usize::try_from(*width).ok(),
        ty => ty.primitive_width(),
    }
}

fn canonical_buffers_valid(array: &dyn Array, buffers: &[arrow_buffer::Buffer]) -> bool {
    let len = array.len();
    match (array.data_type(), buffers) {
        (DataType::Boolean, [_]) => whole_bitmap(array.as_boolean().values()),
        (DataType::Utf8 | DataType::Binary, [offsets, values]) => exact_bytes(len, offsets, values),
        (ty, [values]) => canonical_scalar_width(ty)
            .is_some_and(|width| batch_step::fixed_width_exact(len, width, values.len())),
        _ => false,
    }
}

fn exact_bytes(len: usize, offsets: &arrow_buffer::Buffer, values: &arrow_buffer::Buffer) -> bool {
    let offsets = offsets.typed_data::<i32>();
    let last_eq = offsets.last().and_then(|&end| usize::try_from(end).ok()) == Some(values.len());
    batch_step::offsets_exact(offsets.len(), len, offsets.first() == Some(&0), last_eq)
}

pub(super) fn canonical_mutation_scalar(array: &dyn Array) -> bool {
    if array.data_type() == &DataType::Null { return true; }
    if array.nulls().is_some_and(|nulls| !batch_step::canonical_nulls(nulls.null_count(), whole_bitmap(nulls.inner()))) {
        return false;
    }
    canonical_data(array)
}

fn canonical_data(array: &dyn Array) -> bool {
    let data = array.to_data();
    let Ok(only_rows) = crate::holds_only_rows(&data) else { return false };
    if !batch_step::canonical_storage(data.offset(), only_rows) { return false; }
    canonical_buffers_valid(array, data.buffers())
}

/// The bitmap begins and ends with its buffer.
fn whole_bitmap(bitmap: &arrow_buffer::BooleanBuffer) -> bool {
    batch_step::whole_bitmap_valid(bitmap.offset(), bitmap.inner().len(), bitmap.len())
}

fn argument_source(page: &RecordBatch, index: usize) -> Result<&ArrayRef> {
    page.columns().get(index).ok_or_else(|| invalid_documents("Document column is outside its page"))
}

fn lend_argument(array: &ArrayRef) -> bool {
    let nulls = array.logical_null_count();
    let canonical_signed = matches!(array.data_type(), DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64)
        && canonical_mutation_scalar(array.as_ref());
    let needs_copy = matches!(array.data_type(), DataType::Boolean | DataType::Struct(_) | DataType::List(_) | DataType::FixedSizeList(..));
    batch_step::single_page_passthrough(canonical_signed, batch_step::all_null_column(nulls, array.len()), nulls == 0, needs_copy)
}

fn canonical_argument_column(pages: &[&RecordBatch], index: usize, memory: &Arc<MemoryBudget>) -> Result<ArrayRef> {
    if let [page] = pages {
        let array = argument_source(page, index)?;
        if lend_argument(array) {
            return Ok(Arc::clone(array));
        }
    }
    copy_argument_column(pages, index, memory)
}

fn copy_argument_column(pages: &[&RecordBatch], index: usize, memory: &Arc<MemoryBudget>) -> Result<ArrayRef> {
    // The source body digest includes the payload beneath null slots and the padding on a Boolean vector.
    let rows = pages.iter().try_fold(0usize, |rows, page| rows.checked_add(page.num_rows()).ok_or_else(overflow))?;
    let base = batch_step::copy_column_base_bound(rows, pages.len()).ok_or_else(overflow)?;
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
    sole_charge(&mut reservation)?.settle_to(column.get_array_memory_size())?;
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
