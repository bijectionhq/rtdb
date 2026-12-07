use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, RunArray, UInt32Array, UnionArray, make_array, types::RunEndIndexType};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use arrow_data::ArrayData;
use rtdb_value::error::{Anomaly, Result};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};

/// The outcome of [BatchBuilder::try_funded_column].
pub enum ColumnBuildOutcome {
    Built(Option<ArrayRef>),
    Unfunded,
}

/// Holds the retained arrays of one batch while admitting only one column's construction scratch.
pub struct BatchBuilder { reservation: Arc<MemoryReservation> }

impl BatchBuilder {
    pub fn new(metadata: usize, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { reservation: memory.reserve(metadata)? })
    }

    pub fn budget(&self) -> &Arc<MemoryBudget> {
        self.reservation.budget()
    }

    pub fn reserve_scratch(&self, bytes: usize) -> Result<Arc<MemoryReservation>> {
        self.reservation.budget().reserve(bytes)
    }

    /// Reserves scratch if the budget has room for it, for a caller that picks a cheaper strategy otherwise.
    pub fn try_reserve_scratch(&self, bytes: usize) -> Option<Arc<MemoryReservation>> {
        self.reservation.budget().try_reserve(bytes)
    }

    /// Moves the charge for metadata discovered during column decoding to the batch.
    pub fn retain_metadata(&mut self, scratch: &mut MemoryReservation, bytes: usize) -> Result<()> {
        if !Arc::ptr_eq(self.reservation.budget(), scratch.budget()) {
            return Err(Anomaly::incorrect("rtdb/reservation-budget", "Reservations belong to different budgets"));
        }
        let mut metadata = scratch.split_off(bytes)?;
        Arc::get_mut(&mut self.reservation).expect("batch construction owns its reservation")
            .absorb(Arc::get_mut(&mut metadata).expect("metadata charge has a single owner"))
    }

    pub fn column(&mut self, temporary: usize, build: impl FnOnce() -> Result<ArrayRef>) -> Result<ArrayRef> {
        self.try_column(temporary, || build().map(Some)).map(|array| array.expect("Column construction returned an array"))
    }

    pub fn try_column(&mut self, temporary: usize, build: impl FnOnce() -> Result<Option<ArrayRef>>) -> Result<Option<ArrayRef>> {
        let reservation = Arc::get_mut(&mut self.reservation).expect("batch construction owns its reservation");
        let retained = reservation.bytes();
        reservation.grow_to(retained.checked_add(temporary).ok_or_else(allocation_overflow)?)?;
        let array = build()?;
        let added = array.as_ref().map_or(0, |array| array.get_array_memory_size());
        reservation.shrink_to(retained.checked_add(added).ok_or_else(allocation_overflow)?)?;
        Ok(array)
    }

    /// As `try_column`, but `Unfunded` when the budget has no room for the construction scratch, for a caller that
    /// picks a cheaper strategy then.
    pub fn try_funded_column(&mut self, temporary: usize, build: impl FnOnce() -> Result<Option<ArrayRef>>) -> Result<ColumnBuildOutcome> {
        let Some(mut scratch) = self.reservation.budget().try_reserve(temporary) else { return Ok(ColumnBuildOutcome::Unfunded); };
        let reservation = Arc::get_mut(&mut self.reservation).expect("batch construction owns its reservation");
        let retained = reservation.bytes();
        reservation.absorb(Arc::get_mut(&mut scratch).expect("column scratch has a single owner"))?;
        let array = build()?;
        let added = array.as_ref().map_or(0, |array| array.get_array_memory_size());
        reservation.shrink_to(retained.checked_add(added).ok_or_else(allocation_overflow)?)?;
        Ok(ColumnBuildOutcome::Built(array))
    }

    pub fn finish(self, batch: RecordBatch) -> Result<OwnedBatch> {
        OwnedBatch::with_reservation(batch, self.reservation)
    }

    pub fn finish_with_metadata(mut self, batch: RecordBatch, metadata: usize) -> Result<OwnedBatch> {
        let retained = batch.get_array_memory_size().checked_add(metadata).ok_or_else(allocation_overflow)?;
        Arc::get_mut(&mut self.reservation).expect("batch construction owns its reservation").shrink_to(retained)?;
        self.finish(batch)
    }
}

#[derive(Clone, Debug)]
pub struct OwnedBatch {
    batch: RecordBatch,
    reservation: Arc<MemoryReservation>,
    schema_reservation: Option<Arc<MemoryReservation>>,
    covers_buffer_backing: bool,
}

impl OwnedBatch {
    /// Adopts an existing allocation and charges its Arrow memory size to the budget.
    /// Callers allocating large batches should reserve before allocation and use `with_reservation`.
    pub fn new(batch: RecordBatch, budget: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = budget.reserve(batch.get_array_memory_size())?;
        let mut owned = Self::with_reservation(batch, reservation)?;
        // A foreign or previously wrapped array can report only its visible buffer size.
        owned.covers_buffer_backing = false;
        Ok(owned)
    }

    /// The reservation must cover all buffers retained by this batch.
    pub fn with_reservation(batch: RecordBatch, reservation: Arc<MemoryReservation>) -> Result<Self> {
        if batch.get_array_memory_size() > reservation.bytes() && batch_allocation_size(&batch)? > reservation.bytes() {
            return Err(Anomaly::incorrect("rtdb/undersized-reservation", "Batch allocation exceeds its reservation"));
        }
        let batch = attach_batch(batch, |buffer| retain_buffer(buffer, &reservation))?;
        Ok(Self { batch, reservation, schema_reservation: None, covers_buffer_backing: true })
    }

    /// Carries the owners through a layout change with already funded backing buffers.
    pub fn with_retained_buffers(&self, batch: RecordBatch) -> Self {
        Self { batch, reservation: Arc::clone(&self.reservation), schema_reservation: self.schema_reservation.clone(), covers_buffer_backing: false }
    }

    /// The reservation covers the batch's descriptors, including arrays without backing buffers.
    /// Each column with backing buffers already carries its allocation owners.
    pub fn with_funded_columns(batch: RecordBatch, reservation: Arc<MemoryReservation>) -> Self {
        Self { batch, reservation, schema_reservation: None, covers_buffer_backing: false }
    }

    /// The reservation covers the allocation of this batch's immutable schema.
    pub fn with_schema_reservation(mut self, reservation: Arc<MemoryReservation>) -> Self {
        self.schema_reservation = Some(reservation);
        self
    }

    /// Cloned Arrow arrays retain the reservation through their allocation owners.
    pub fn batch(&self) -> &RecordBatch { &self.batch }
    /// The batch's own charge. Shared buffers and the schema can carry separate charges.
    pub fn reservation(&self) -> &Arc<MemoryReservation> { &self.reservation }

    /// Bounds backing held by a cloned Arrow buffer, including bytes hidden by wrapped slices.
    pub fn buffer_backing(&self) -> Option<&Arc<MemoryReservation>> {
        (self.covers_buffer_backing && self.reservation.backing().is_empty()).then_some(&self.reservation)
    }

    pub fn owns_schema(&self) -> bool { self.schema_reservation.is_some() }

    pub fn with_appended_column(&self, field: arrow_schema::Field, column: arrow_array::ArrayRef,
        reservation: Arc<MemoryReservation>) -> Result<Self> {
        self.with_inserted_column(self.batch.num_columns(), field, column, reservation)
    }

    pub fn with_inserted_column(&self, index: usize, field: arrow_schema::Field,
        column: arrow_array::ArrayRef, reservation: Arc<MemoryReservation>) -> Result<Self> {
        if index > self.batch.num_columns() || column.get_array_memory_size() > reservation.bytes() {
            return Err(Anomaly::incorrect("rtdb/batch-column", "Inserted column is outside its batch or reservation"));
        }
        let schema = self.batch.schema();
        let mut fields = schema.fields().to_vec();
        fields.insert(index, Arc::new(field));
        let mut columns = self.batch.columns().to_vec();
        columns.insert(index, make_array(attach_data(column.to_data(), &reservation)?));
        let schema = Arc::new(arrow_schema::Schema::new_with_metadata(fields, schema.metadata().clone()));
        let batch = RecordBatch::try_new(schema, columns).map_err(super::arrow_error)?;
        Ok(self.with_retained_buffers(batch))
    }

    pub fn with_replaced_column(&self, index: usize, column: arrow_array::ArrayRef,
        reservation: Arc<MemoryReservation>) -> Result<Self> {
        if index >= self.batch.num_columns() || column.get_array_memory_size() > reservation.bytes() {
            return Err(Anomaly::incorrect("rtdb/batch-column", "Replacement column is outside its batch or reservation"));
        }
        let mut columns = self.batch.columns().to_vec();
        columns[index] = make_array(attach_data(column.to_data(), &reservation)?);
        let batch = RecordBatch::try_new(self.batch.schema(), columns).map_err(super::arrow_error)?;
        Ok(self.with_retained_buffers(batch))
    }

    /// Copies distinct rows from batches with the same physical schema, in the specified order.
    pub fn interleave_distinct_rows(
        sources: &[&Self], rows: &[(usize, usize)], memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let first = sources.first().ok_or_else(|| Anomaly::incorrect("rtdb/interleave", "Row selection has no input batch"))?;
        let schema = first.batch.schema();
        for source in sources.iter().skip(1) {
            if source.batch.schema() != schema { return Err(Anomaly::incorrect("rtdb/interleave", "Input batch schemas differ")); }
        }
        let bound = interleave_bound(sources, rows)?;
        let mut reservation = memory.reserve(bound)?;
        let mut seen = BTreeSet::new();
        for &(batch, row) in rows {
            if !seen.insert((batch, row)) {
                return Err(Anomaly::incorrect("rtdb/interleave", "Row selection contains an invalid or repeated position"));
            }
        }
        drop(seen);
        let batch = if schema.fields().is_empty() {
            let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
            RecordBatch::try_new_with_options(schema, Vec::new(), &options)
        } else {
            let batches = sources.iter().map(|source| &source.batch).collect::<Vec<_>>();
            arrow_select::interleave::interleave_record_batch(&batches, rows)
        }.map_err(super::arrow_error)?;
        let size = batch.get_array_memory_size().checked_add(4096).ok_or_else(allocation_overflow)?;
        // Interleaving a dense union can retain more than its sources' selected rows; charge what the copy holds.
        let reserved = Arc::get_mut(&mut reservation).expect("row copying owns its reservation");
        if size > reserved.bytes() { reserved.grow_to(size)?; } else { reserved.shrink_to(size)?; }
        Self::with_reservation(batch, reservation)
    }

    pub fn slice(&self, offset: usize, length: usize) -> Result<Self> {
        check_slice(offset, length, self.batch.num_rows())?;
        Ok(Self { batch: self.batch.slice(offset, length), ..self.clone() })
    }

    pub fn select(&self, selection: &Selection) -> Result<Self> {
        selection.validate(self.batch.num_rows())?;
        match selection {
            Selection::All => Ok(self.clone()),
            Selection::Range { offset, length } => self.slice(*offset, *length),
            Selection::Indices(indices) => {
                let bound = selection_bound(&self.batch, indices)?;
                let mut reservation = self.reservation.budget().reserve(bound)?;
                let indices = UInt32Array::from(indices.clone());
                let columns = self.batch.columns().iter().map(|array| {
                    arrow_select::take::take(array.as_ref(), &indices, None).map_err(super::arrow_error)
                }).collect::<Result<Vec<_>>>()?;
                let options = RecordBatchOptions::new().with_row_count(Some(indices.len()));
                let batch = RecordBatch::try_new_with_options(self.batch.schema(), columns, &options).map_err(super::arrow_error)?;
                let bytes = batch.get_array_memory_size();
                if bytes > reservation.bytes() {
                    return Err(Anomaly::fault("rtdb/selection-allocation-bound", "Arrow selection exceeded its reserved allocation bound"));
                }
                Arc::get_mut(&mut reservation).ok_or_else(|| Anomaly::fault("rtdb/shared-allocation-reservation", "Selection reservation escaped before allocation completed"))?.shrink_to(bytes)?;
                let mut owned = Self::with_reservation(batch, reservation)?;
                owned.schema_reservation = self.schema_reservation.clone();
                Ok(owned)
            }
        }
    }
}

fn batch_allocation_size(batch: &RecordBatch) -> Result<usize> {
    let mut buffers = BTreeMap::new();
    let mut descriptors = std::mem::size_of::<RecordBatch>();
    for array in batch.columns() {
        descriptors = descriptors
            .checked_add(array.get_array_memory_size().checked_sub(array.get_buffer_memory_size()).ok_or_else(allocation_overflow)?)
            .ok_or_else(allocation_overflow)?;
        collect_buffers(&array.to_data(), &mut buffers);
    }
    buffers.values().try_fold(descriptors, |size, capacity| size.checked_add(*capacity).ok_or_else(allocation_overflow))
}

fn collect_buffers(data: &ArrayData, buffers: &mut BTreeMap<usize, usize>) {
    for buffer in data.buffers().iter().chain(data.nulls().map(NullBuffer::buffer)) {
        buffers.entry(buffer.data_ptr().as_ptr() as usize)
            .and_modify(|capacity| *capacity = (*capacity).max(buffer.capacity()))
            .or_insert(buffer.capacity());
    }
    for child in data.child_data() {
        collect_buffers(child, buffers);
    }
}

/// An Arrow column paired with its memory charge (Pass I §3.2).
///
/// Built columns MUST go through [`ChargedColumn::built`] or [`ChargedColumn::with_reservation`],
/// making an uncharged built column unrepresentable; zero-copy borrowed inputs use [`ChargedColumn::shared`].
#[derive(Clone, Debug)]
pub struct ChargedColumn {
    array: ArrayRef,
    charge: Option<Arc<MemoryReservation>>,
}

impl ChargedColumn {
    /// Wraps a zero-copy shared/borrowed Arrow column whose backing is already funded by its owner.
    pub fn shared(array: ArrayRef) -> Self {
        Self { array, charge: None }
    }

    /// Charges a newly built Arrow column to `memory` and attaches the reservation to its buffers
    /// so clones and slices keep the allocation charged.
    pub fn built(array: ArrayRef, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bytes = array.get_array_memory_size();
        let reservation = memory.reserve(bytes)?;
        let column = crate::FundedColumn::admit_transport(array, Arc::clone(&reservation), None)?;
        Ok(Self { array: Arc::clone(column.array()), charge: Some(reservation) })
    }

    /// Adopts a built Arrow column under an existing reservation covering its buffers.
    pub fn with_reservation(array: ArrayRef, reservation: Arc<MemoryReservation>) -> Result<Self> {
        if array.get_array_memory_size() > reservation.bytes() {
            return Err(Anomaly::incorrect(
                "rtdb/undersized-reservation",
                "Charged column allocation exceeds its reservation",
            ));
        }
        let column = crate::FundedColumn::admit_transport(array, Arc::clone(&reservation), None)?;
        Ok(Self { array: Arc::clone(column.array()), charge: Some(reservation) })
    }

    pub fn array(&self) -> &ArrayRef { &self.array }
    pub fn into_array(self) -> ArrayRef { self.array }
    pub fn charge(&self) -> Option<&Arc<MemoryReservation>> { self.charge.as_ref() }
    pub fn len(&self) -> usize { self.array.len() }
    pub fn is_empty(&self) -> bool { self.array.is_empty() }

    pub fn slice(&self, offset: usize, length: usize) -> Result<Self> {
        check_slice(offset, length, self.array.len())?;
        Ok(Self {
            array: self.array.slice(offset, length),
            charge: self.charge.clone(),
        })
    }
}

/// A stored Arrow column paired with its Arrow field, optional logical type, and memory charge
/// (Pass I §3.2, cross-pass X4').
#[derive(Clone, Debug)]
pub struct StoredVector {
    pub column: ChargedColumn,
    pub field: Arc<arrow_schema::Field>,
    pub logical: Option<rtdb_value::logical::LogicalType>,
}

impl StoredVector {
    pub fn new(
        column: ChargedColumn,
        field: Arc<arrow_schema::Field>,
        logical: Option<rtdb_value::logical::LogicalType>,
    ) -> Self {
        Self { column, field, logical }
    }

    pub fn shared(
        array: ArrayRef,
        field: Arc<arrow_schema::Field>,
        logical: Option<rtdb_value::logical::LogicalType>,
    ) -> Self {
        Self::new(ChargedColumn::shared(array), field, logical)
    }

    pub fn built(
        array: ArrayRef,
        field: Arc<arrow_schema::Field>,
        logical: Option<rtdb_value::logical::LogicalType>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        Ok(Self::new(ChargedColumn::built(array, memory)?, field, logical))
    }

    pub fn array(&self) -> &ArrayRef { self.column.array() }
    pub fn field(&self) -> &Arc<arrow_schema::Field> { &self.field }
    pub fn logical(&self) -> Option<&rtdb_value::logical::LogicalType> { self.logical.as_ref() }
    pub fn charge(&self) -> Option<&Arc<MemoryReservation>> { self.column.charge() }
    pub fn len(&self) -> usize { self.column.len() }
    pub fn is_empty(&self) -> bool { self.column.is_empty() }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Selection {
    All,
    Range { offset: usize, length: usize },
    Indices(Vec<u32>),
}

impl Selection {
    pub fn validate(&self, row_count: usize) -> Result<()> {
        match self {
            Self::All => Ok(()),
            Self::Range { offset, length } => check_slice(*offset, *length, row_count),
            Self::Indices(indices) if indices.iter().all(|index| (*index as usize) < row_count) => Ok(()),
            Self::Indices(_) => Err(Anomaly::incorrect("rtdb/row-index", "Selection index exceeds batch length")),
        }
    }
}

fn check_slice(offset: usize, length: usize, total: usize) -> Result<()> {
    if offset.checked_add(length).is_some_and(|end| end <= total) { Ok(()) }
    else { Err(Anomaly::incorrect("rtdb/slice-bounds", "Slice exceeds retained batch length")) }
}

struct RetainedAllocation {
    _buffer: Buffer,
    _owner: std::panic::AssertUnwindSafe<Arc<dyn Send + Sync>>,
}

/// Retains an existing allocation and its charge through this exact byte view.
pub fn retain_buffer(buffer: &Buffer, reservation: &Arc<MemoryReservation>) -> Buffer {
    retain_buffer_with_owner(buffer, reservation.clone())
}

/// Retains an exact byte view along with a memory charge and any required custody.
pub fn retain_buffer_with_owner(buffer: &Buffer, owner: Arc<dyn Send + Sync>) -> Buffer {
    let start = std::ptr::NonNull::from(buffer.as_slice()).cast();
    // The erased owner only holds the allocation charge or permit until drop.
    let owner = Arc::new(RetainedAllocation {
        _buffer: buffer.clone(), _owner: std::panic::AssertUnwindSafe(owner),
    });
    // SAFETY: the owner keeps the original immutable buffer alive for this slice's address and length.
    unsafe { Buffer::from_custom_allocation(start, buffer.len(), owner) }
}

fn attach_batch(batch: RecordBatch, own: impl Fn(&Buffer) -> Buffer) -> Result<RecordBatch> {
    let arrays = batch.columns().iter().map(|array| attach_buffers(array.to_data(), &own).map(make_array))
        .collect::<Result<Vec<_>>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(batch.schema(), arrays, &options).map_err(super::arrow_error)
}

fn attach_buffers(data: ArrayData, own: &impl Fn(&Buffer) -> Buffer) -> Result<ArrayData> {
    let buffers = data.buffers().iter().map(own).collect::<Vec<_>>();
    let children = data.child_data().iter().map(|child| attach_buffers(child.clone(), own)).collect::<Result<Vec<_>>>()?;
    let nulls = data.nulls().map(|nulls| {
        let buffer = own(nulls.buffer());
        NullBuffer::new(BooleanBuffer::new(buffer, nulls.offset(), nulls.len()))
    });
    data.into_builder().buffers(buffers).child_data(children).nulls(nulls).build().map_err(super::arrow_error)
}

fn attach_data(data: ArrayData, reservation: &Arc<MemoryReservation>) -> Result<ArrayData> {
    attach_buffers(data, &|buffer| retain_buffer(buffer, reservation))
}

/// Keeps a copy's allocation charge with its Arrow buffers through moves and slices.
pub fn retain_array(array: ArrayRef, reservation: &Arc<MemoryReservation>) -> Result<ArrayRef> {
    attach_data(array.to_data(), reservation).map(make_array)
}

#[derive(Clone, Copy)]
pub enum ResultArrayFunding<'a> {
    Copy,
    Shared(&'a Arc<MemoryReservation>),
    Relayout(&'a ArrayRef, &'a Arc<MemoryReservation>),
}

/// Settles an exclusive construction grant, excluding backing covered by the source owner.
/// Arrow buffer clones carry their custody, while bufferless descriptors are charged to the page.
pub fn retain_result_array(
    array: ArrayRef, mut grant: Arc<MemoryReservation>, funding: ResultArrayFunding<'_>,
    page: &mut MemoryReservation, schema: &Arc<MemoryReservation>,
) -> Result<ArrayRef> {
    let mut source_buffers = BTreeSet::new();
    let source_charge = match funding {
        ResultArrayFunding::Copy => None,
        ResultArrayFunding::Shared(charge) => Some(charge),
        ResultArrayFunding::Relayout(source, charge) => {
            visit_buffers(&source.to_data(), &mut |buffer| {
                source_buffers.insert(buffer_key(buffer));
                Ok(())
            })?;
            Some(charge)
        }
    };
    let is_shared = |buffer| match funding {
        ResultArrayFunding::Shared(_) => true,
        ResultArrayFunding::Relayout(..) => source_buffers.contains(&buffer),
        ResultArrayFunding::Copy => false,
    };
    let data = array.to_data();
    let mut bytes = sum(256, array_descriptors(&array)?)?;
    let mut has_buffers = false;
    let mut new_buffers = BTreeMap::new();
    visit_buffers(&data, &mut |buffer| {
        has_buffers = true;
        let key = buffer_key(buffer);
        if is_shared(key) {
            bytes = sum(bytes, 128)?;
        } else {
            let entry = new_buffers.entry(key).or_insert(key.1);
            *entry = sum(*entry, 128)?;
        }
        Ok(())
    })?;
    let bytes = new_buffers.into_values().try_fold(bytes, sum)?;
    let lease = Arc::get_mut(&mut grant).ok_or_else(|| {
        Anomaly::fault("rtdb/shared-allocation-reservation", "Result column construction grant escaped")
    })?;
    if bytes > lease.bytes() { lease.grow_to(bytes)?; }
    else { lease.shrink_to(bytes)?; }
    if !has_buffers {
        page.absorb(lease)?;
        return Ok(array);
    }
    drop(array);
    let output_owner: Arc<dyn Send + Sync> = Arc::new((grant, Arc::clone(schema)));
    let shared_owner: Option<Arc<dyn Send + Sync>> = source_charge.map(|charge| {
        Arc::new((Arc::clone(charge), Arc::clone(&output_owner))) as Arc<dyn Send + Sync>
    });
    let data = attach_buffers(data, &|buffer| {
        let owner = if is_shared(buffer_key(buffer)) {
            shared_owner.as_ref().expect("Shared result buffers have a source charge")
        } else {
            &output_owner
        };
        retain_buffer_with_owner(buffer, Arc::clone(owner))
    })?;
    Ok(make_array(data))
}

fn buffer_key(buffer: &Buffer) -> (usize, usize) {
    (buffer.data_ptr().as_ptr() as usize, buffer.capacity())
}

fn visit_buffers(data: &ArrayData, visit: &mut impl FnMut(&Buffer) -> Result<()>) -> Result<()> {
    for buffer in data.buffers().iter().chain(data.nulls().map(NullBuffer::buffer)) { visit(buffer)?; }
    for child in data.child_data() { visit_buffers(child, visit)?; }
    Ok(())
}

fn array_descriptors(array: &ArrayRef) -> Result<usize> {
    array.get_array_memory_size().checked_sub(array.get_buffer_memory_size()).ok_or_else(allocation_overflow)
}

fn sum(left: usize, right: usize) -> Result<usize> { left.checked_add(right).ok_or_else(allocation_overflow) }

fn interleave_bound(sources: &[&OwnedBatch], rows: &[(usize, usize)]) -> Result<usize> {
    let first = &sources[0].batch;
    // Account for the index table, deduplication set, and output batch header plus one descriptor overhead per column.
    let mut bound = rows.len().checked_mul(std::mem::size_of::<(usize, usize)>().saturating_mul(4))
        .and_then(|bytes| bytes.checked_add(4096))
        .ok_or_else(allocation_overflow)?;
    for &(batch, row) in rows {
        if sources.get(batch).is_none_or(|source| row >= source.batch.num_rows()) {
            return Err(Anomaly::incorrect("rtdb/interleave", "Row selection contains an invalid or repeated position"));
        }
    }
    for column in 0..first.num_columns() {
        let overhead = allocation_overhead(&first.column(column).to_data())?;
        bound = bound.checked_add(overhead).ok_or_else(allocation_overflow)?;
        for &(batch, row) in rows {
            let slice = sources[batch].batch.column(column).slice(row, 1).to_data();
            let bytes = slice.get_slice_memory_size().map_err(super::arrow_error)?;
            bound = bound.checked_add(bytes).ok_or_else(allocation_overflow)?;
        }
    }
    Ok(bound)
}

fn selection_bound(batch: &RecordBatch, indices: &[u32]) -> Result<usize> {
    let mut bound = indices.len().checked_mul(std::mem::size_of::<u32>()).ok_or_else(allocation_overflow)?;
    for array in batch.columns() {
        let data = array.to_data();
        let overhead = allocation_overhead(&data)?;
        bound = bound.checked_add(overhead).ok_or_else(allocation_overflow)?;
        if matches!(data.data_type(), DataType::RunEndEncoded(..)) {
            let array = array.as_ref();
            let run_bound = arrow_array::downcast_run_array! {
                array => { run_selection_bound(array, indices, overhead) }
                _ => unreachable!(),
            }?;
            if let Some(run_bound) = run_bound {
                bound = sum(bound, run_bound)?;
                continue;
            }
        }
        let dense_union = array.as_any().downcast_ref::<UnionArray>().filter(|union| union.offsets().is_some());
        for index in indices {
            let row = *index as usize;
            let (array, row, union_bytes) = match dense_union {
                Some(union) => (union.child(union.type_id(row)), union.value_offset(row), size_of::<i8>() + size_of::<i32>()),
                None => (array, row, 0),
            };
            let slice = array.slice(row, 1).to_data();
            let bytes = slice.get_slice_memory_size().map_err(super::arrow_error)?;
            bound = sum(sum(bound, sum(bytes, union_bytes)?)?, overhead)?;
        }
    }
    bound.checked_mul(4).ok_or_else(allocation_overflow)
}

fn run_selection_bound<R: RunEndIndexType>(array: &RunArray<R>, indices: &[u32], overhead: usize) -> Result<Option<usize>> {
    crate::interleave::run_selection_end::<R>(indices.len())?;
    let values = array.values();
    let data_type = values.data_type();
    if !data_type.is_primitive() && !matches!(data_type,
        DataType::Boolean | DataType::FixedSizeBinary(_) | DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary) {
        return Ok(None);
    }

    // Arrow sorts the logical positions and records their physical indexes in two `usize` vectors.
    let mut bound = indices.len().checked_mul(2 * size_of::<usize>()).ok_or_else(allocation_overflow)?;
    let run_overhead = sum(overhead, size_of::<R::Native>() + size_of::<u32>())?;
    let mut previous = None;
    for &index in indices {
        let physical = array.get_physical_index(index as usize);
        if previous != Some(physical) {
            let bytes = values.slice(physical, 1).to_data().get_slice_memory_size().map_err(super::arrow_error)?;
            bound = sum(bound, sum(bytes, run_overhead)?)?;
            previous = Some(physical);
        }
    }
    Ok(Some(bound))
}

fn allocation_overhead(data: &ArrayData) -> Result<usize> {
    let mut size = 256usize.checked_add(std::mem::size_of::<ArrayData>()).ok_or_else(allocation_overflow)?;
    for child in data.child_data() { size = size.checked_add(allocation_overhead(child)?).ok_or_else(allocation_overflow)?; }
    Ok(size)
}

fn allocation_overflow() -> Anomaly { Anomaly::incorrect("rtdb/allocation-overflow", "Arrow allocation bound exceeds usize").with_kind(rtdb_value::error::AnomalyKind::ProgramLimitExceeded) }

#[cfg(test)]
mod charged_column_tests {
    use super::*;
    use arrow_array::Int64Array;
    use arrow_schema::Field;
    use rtdb_value::logical::{LogicalType, ScalarType};

    #[test]
    fn charged_column_built_charges_memory_and_releases_on_drop() {
        let budget = MemoryBudget::new(1 << 20);
        let array: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3, 4]));
        let charged = ChargedColumn::built(array, &budget).unwrap();
        assert_eq!(charged.len(), 4);
        assert!(budget.used_bytes() > 0);
        let slice = charged.slice(1, 2).unwrap();
        assert_eq!(slice.len(), 2);
        drop(charged);
        assert!(budget.used_bytes() > 0);
        drop(slice);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn stored_vector_wraps_charged_column_with_field_and_logical_type() {
        let budget = MemoryBudget::new(1 << 20);
        let array: ArrayRef = Arc::new(Int64Array::from(vec![10, 20]));
        let field = Arc::new(Field::new("x", DataType::Int64, false));
        let logical = LogicalType::Scalar(ScalarType::I64);
        let vec = StoredVector::built(array, Arc::clone(&field), Some(logical.clone()), &budget).unwrap();
        assert_eq!(vec.len(), 2);
        assert_eq!(vec.field().name(), "x");
        assert_eq!(vec.logical(), Some(&logical));
        assert!(vec.charge().is_some());
        drop(vec);
        assert_eq!(budget.used_bytes(), 0);
    }
}
