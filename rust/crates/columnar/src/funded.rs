use std::fmt::{self, Debug, Formatter};
use std::panic::RefUnwindSafe;
use std::ptr::NonNull;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, ListArray, RecordBatch, RecordBatchOptions, StructArray, UnionArray,
    make_array,
};
use arrow_buffer::{
    ArrowNativeType, BooleanBuffer, Buffer, MutableBuffer, NullBuffer, OffsetBuffer, ScalarBuffer,
    alloc::Allocation,
};
use arrow_data::ArrayData;
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema, SchemaRef, UnionFields};
use rtdb_budget::{
    credit::FundedVec,
    memory::MemoryReservation,
};
use rtdb_value::error::{Anomaly, AnomalyKind, Result};

/// 64-byte aligned storage unit for funded Arrow buffers whose alignment requirements exceed `u8`
/// (such as IPC decompression and alignment copies).
#[repr(C, align(64))]
#[derive(Clone, Copy)]
pub struct AlignedBlock64(pub [u8; 64]);

/// Typed custody payload carried alongside a [`FundedAllocation`] (for example, a read permit
/// or ciphertext/plaintext view). Requiring `RefUnwindSafe` avoids `AssertUnwindSafe` wrappers.
pub trait FundedCustody: Send + Sync + RefUnwindSafe + Debug + 'static {}

impl<T: Send + Sync + RefUnwindSafe + Debug + 'static> FundedCustody for T {}

trait FundedBufferBacking: Send + Sync + RefUnwindSafe + 'static {}

impl<T: Send + Sync + RefUnwindSafe + 'static> FundedBufferBacking for FundedVec<T> {}

enum AllocationBacking {
    FundedVec(Box<dyn FundedBufferBacking>),
    Adopted {
        _buffers: Vec<Buffer>,
        _reservation: Arc<MemoryReservation>,
    },
    External {
        _reservation: Arc<MemoryReservation>,
    },
}

/// Immutable owner of one Arrow buffer's backing memory, carrying both its exact byte charge
/// and any typed custody. Handed directly to `Buffer::from_custom_allocation` as `Arc<dyn Allocation>`
/// without `AssertUnwindSafe` or copying.
pub struct FundedAllocation {
    _backing: AllocationBacking,
    custody: Option<Arc<dyn FundedCustody>>,
    charged_bytes: usize,
}

impl Debug for FundedAllocation {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("FundedAllocation")
            .field("charged_bytes", &self.charged_bytes)
            .field("has_custody", &self.custody.is_some())
            .finish()
    }
}

impl FundedAllocation {
    /// Freezes a `BudgetAlloc`-backed vector into one Arrow [`Buffer`] and its sole [`FundedAllocation`] owner
    /// without copying. Empty vectors release their unused capacity immediately and return an aligned empty
    /// buffer with no owner.
    pub fn from_vec<T>(vec: FundedVec<T>) -> (Buffer, Option<Arc<Self>>)
    where
        T: ArrowNativeType + Send + Sync + RefUnwindSafe + 'static,
    {
        Self::from_vec_with_custody(vec, None)
    }

    /// As [`Self::from_vec`], attaching typed custody to the frozen allocation.
    pub fn from_vec_with_custody<T>(
        vec: FundedVec<T>,
        custody: Option<Arc<dyn FundedCustody>>,
    ) -> (Buffer, Option<Arc<Self>>)
    where
        T: ArrowNativeType + Send + Sync + RefUnwindSafe + 'static,
    {
        let elem_size = std::mem::size_of::<T>();
        let byte_len = vec.len().saturating_mul(elem_size);
        let charged_bytes = vec.capacity().saturating_mul(elem_size);
        if byte_len == 0 || charged_bytes == 0 {
            drop(vec);
            return (Buffer::from(MutableBuffer::new(0)), None);
        }
        let ptr = NonNull::new(vec.as_ptr() as *mut u8)
            .expect("non-empty funded vector has non-null allocation pointer");
        let owner = Arc::new(Self {
            _backing: AllocationBacking::FundedVec(Box::new(vec)),
            custody,
            charged_bytes,
        });
        let allocation: Arc<dyn Allocation> = Arc::clone(&owner);
        // SAFETY: `owner` keeps the heap backing of `vec` alive and immutable at `ptr` for `byte_len`
        // bytes until the last `Arc<FundedAllocation>` drops; moving `vec` into `Box` does not move its heap buffer.
        let buffer = unsafe { Buffer::from_custom_allocation(ptr, byte_len, allocation) };
        (buffer, Some(owner))
    }

    /// Freezes a 64-byte aligned `BudgetAlloc`-backed vector of [`AlignedBlock64`] blocks into one
    /// Arrow [`Buffer`] of `byte_len` bytes and its sole [`FundedAllocation`] owner without copying.
    /// Empty lengths release the vector immediately and return an aligned empty buffer with no owner.
    pub fn from_aligned_blocks(
        blocks: FundedVec<AlignedBlock64>,
        byte_len: usize,
        custody: Option<Arc<dyn FundedCustody>>,
    ) -> (Buffer, Option<Arc<Self>>) {
        let capacity_bytes = blocks.capacity().saturating_mul(std::mem::size_of::<AlignedBlock64>());
        let allocated_bytes = blocks.len().saturating_mul(std::mem::size_of::<AlignedBlock64>());
        assert!(
            byte_len <= allocated_bytes,
            "byte_len ({byte_len}) exceeds initialized aligned block bytes ({allocated_bytes})"
        );
        if byte_len == 0 || capacity_bytes == 0 {
            drop(blocks);
            return (Buffer::from(MutableBuffer::new(0)), None);
        }
        let ptr = NonNull::new(blocks.as_ptr() as *mut u8)
            .expect("non-empty aligned block vector has non-null allocation pointer");
        let owner = Arc::new(Self {
            _backing: AllocationBacking::FundedVec(Box::new(blocks)),
            custody,
            charged_bytes: capacity_bytes,
        });
        let allocation: Arc<dyn Allocation> = Arc::clone(&owner);
        // SAFETY: `owner` keeps `blocks` alive and immutable at `ptr` for `byte_len <= allocated_bytes`
        // bytes until the last `Arc<FundedAllocation>` drops; moving `blocks` into `Box` does not move its heap buffer.
        let buffer = unsafe { Buffer::from_custom_allocation(ptr, byte_len, allocation) };
        (buffer, Some(owner))
    }

    /// Adopts an existing Arrow [`Buffer`] under a pre-drawn [`MemoryReservation`] (for example from a
    /// bounded kernel output or transport/FFI admission) without copying. Zero-capacity buffers carry no owner.
    pub fn adopt_buffer(
        buffer: &Buffer,
        reservation: Arc<MemoryReservation>,
        custody: Option<Arc<dyn FundedCustody>>,
    ) -> (Buffer, Option<Arc<Self>>) {
        if buffer.capacity() == 0 {
            return (buffer.clone(), None);
        }
        let charged_bytes = reservation.bytes();
        let start = NonNull::from(buffer.as_slice()).cast::<u8>();
        let len = buffer.len();
        let owner = Arc::new(Self {
            _backing: AllocationBacking::Adopted {
                _buffers: vec![buffer.clone()],
                _reservation: reservation,
            },
            custody,
            charged_bytes,
        });
        let allocation: Arc<dyn Allocation> = Arc::clone(&owner);
        // SAFETY: `owner` retains the immutable backing buffer for the lifetime of the custom allocation,
        // keeping `start..start + len` valid until drop.
        let wrapped = unsafe { Buffer::from_custom_allocation(start, len, allocation) };
        (wrapped, Some(owner))
    }

    /// Creates one shared [`FundedAllocation`] owning a group of immutable [`Buffer`]s covered by one
    /// [`MemoryReservation`] (such as a transport payload or C Data import), returning a closure-friendly
    /// owner whose `charged_bytes()` counts `reservation.bytes()` once across every slice that shares it.
    pub(crate) fn adopt_group(
        buffers: Vec<Buffer>,
        reservation: Arc<MemoryReservation>,
        custody: Option<Arc<dyn FundedCustody>>,
    ) -> Arc<Self> {
        let charged_bytes = reservation.bytes();
        Arc::new(Self {
            _backing: AllocationBacking::Adopted {
                _buffers: buffers,
                _reservation: reservation,
            },
            custody,
            charged_bytes,
        })
    }

    /// Wraps `buffer` (which must be retained by `owner`) as a custom Arrow [`Buffer`] sharing `owner`.
    /// Zero-capacity buffers are returned unchanged without attaching an owner.
    pub(crate) fn wrap_slice(owner: &Arc<Self>, buffer: &Buffer) -> Buffer {
        if buffer.capacity() == 0 {
            return buffer.clone();
        }
        let start = NonNull::from(buffer.as_slice()).cast::<u8>();
        let allocation: Arc<dyn Allocation> = Arc::clone(owner);
        // SAFETY: caller guarantees `owner` retains `buffer`'s backing immutably until drop.
        unsafe { Buffer::from_custom_allocation(start, buffer.len(), allocation) }
    }

    /// Wraps a foreign/external byte region (such as a C Data FFI import or transport block) whose
    /// memory lifetime is owned by `custody` and whose declared byte size was admitted into `reservation`.
    ///
    /// # Safety
    /// `ptr` must remain valid and immutable for `len` bytes for as long as `custody` is kept alive.
    pub unsafe fn from_external(
        ptr: NonNull<u8>,
        len: usize,
        reservation: Arc<MemoryReservation>,
        custody: Arc<dyn FundedCustody>,
    ) -> (Buffer, Option<Arc<Self>>) {
        if len == 0 {
            return (Buffer::from(MutableBuffer::new(0)), None);
        }
        let charged_bytes = reservation.bytes();
        let owner = Arc::new(Self {
            _backing: AllocationBacking::External {
                _reservation: reservation,
            },
            custody: Some(custody),
            charged_bytes,
        });
        let allocation: Arc<dyn Allocation> = Arc::clone(&owner);
        // SAFETY: forwarded from caller's contract; `owner` keeps `custody` alive until drop.
        let buffer = unsafe { Buffer::from_custom_allocation(ptr, len, allocation) };
        (buffer, Some(owner))
    }

    /// Exact byte capacity charged for this allocation.
    pub fn charged_bytes(&self) -> usize {
        self.charged_bytes
    }

    /// Optional typed custody retained by this allocation.
    pub fn custody(&self) -> Option<&Arc<dyn FundedCustody>> {
        self.custody.as_ref()
    }
}

/// Deduplicates allocation owners by `Arc::ptr_eq`, preserving first-seen order.
pub fn dedup_owners(owners: impl IntoIterator<Item = Arc<FundedAllocation>>) -> Arc<[Arc<FundedAllocation>]> {
    let mut unique: Vec<Arc<FundedAllocation>> = Vec::new();
    for owner in owners {
        if !unique.iter().any(|existing| Arc::ptr_eq(existing, &owner)) {
            unique.push(owner);
        }
    }
    Arc::from(unique)
}

/// Sums `charged_bytes()` across distinct [`FundedAllocation`] owners identified by `Arc::ptr_eq`.
pub fn retained_bytes_of<'a>(owners: impl IntoIterator<Item = &'a Arc<FundedAllocation>>) -> usize {
    let mut seen: Vec<&'a Arc<FundedAllocation>> = Vec::new();
    let mut total = 0usize;
    for owner in owners {
        if !seen.iter().any(|existing| Arc::ptr_eq(existing, owner)) {
            seen.push(owner);
            total = total.saturating_add(owner.charged_bytes());
        }
    }
    total
}

/// Immutable Arrow column whose backing buffer owners are fixed at construction.
/// Slicing keeps its owners; dropping the column releases any owner no other column shares.
#[derive(Clone, Debug)]
pub struct FundedColumn {
    array: ArrayRef,
    owners: Arc<[Arc<FundedAllocation>]>,
}

impl FundedColumn {
    /// Constructs a [`FundedColumn`] from an Arrow array whose buffers are already owned by `owners`.
    pub(crate) fn from_parts(
        array: ArrayRef,
        owners: impl IntoIterator<Item = Arc<FundedAllocation>>,
    ) -> Self {
        Self {
            array,
            owners: dedup_owners(owners),
        }
    }

    /// Constructs a bufferless column (such as a `NullArray` or an empty array) with no owners.
    pub fn bufferless(array: ArrayRef) -> Result<Self> {
        let mut has_backing = false;
        visit_data_buffers(&array.to_data(), &mut |buffer| {
            if buffer.capacity() != 0 {
                has_backing = true;
            }
        });
        if has_backing {
            return Err(Anomaly::incorrect(
                "rtdb/batch-column",
                "Bufferless FundedColumn constructor received an array with backing buffers",
            ));
        }
        Ok(Self {
            array,
            owners: Arc::from([]),
        })
    }

    /// Assembles a struct column from already-funded child columns and an optional funded null buffer.
    pub fn from_struct(
        fields: Fields,
        children: Vec<FundedColumn>,
        nulls: Option<(NullBuffer, Option<Arc<FundedAllocation>>)>,
        row_count: usize,
    ) -> Result<Self> {
        let mut owners = Vec::new();
        let mut arrays = Vec::with_capacity(children.len());
        for child in children {
            owners.extend(child.owners.iter().cloned());
            arrays.push(child.array);
        }
        let null_buffer = match nulls {
            Some((nulls, owner)) => {
                if let Some(owner) = owner {
                    owners.push(owner);
                }
                Some(nulls)
            }
            None => None,
        };
        let array = StructArray::try_new_with_length(fields, arrays, null_buffer, row_count)
            .map_err(super::arrow_error)?;
        Ok(Self::from_parts(Arc::new(array), owners))
    }

    /// Assembles a union column from funded type-id/offset buffers and funded child columns.
    pub fn from_union(
        fields: UnionFields,
        type_ids: (ScalarBuffer<i8>, Option<Arc<FundedAllocation>>),
        offsets: Option<(ScalarBuffer<i32>, Option<Arc<FundedAllocation>>)>,
        children: Vec<FundedColumn>,
    ) -> Result<Self> {
        let mut owners = Vec::new();
        if let Some(owner) = type_ids.1 {
            owners.push(owner);
        }
        let offsets_buf = match offsets {
            Some((buf, owner)) => {
                if let Some(owner) = owner {
                    owners.push(owner);
                }
                Some(buf)
            }
            None => None,
        };
        let mut arrays = Vec::with_capacity(children.len());
        for child in children {
            owners.extend(child.owners.iter().cloned());
            arrays.push(child.array);
        }
        let array = UnionArray::try_new(fields, type_ids.0, offsets_buf, arrays)
            .map_err(super::arrow_error)?;
        Ok(Self::from_parts(Arc::new(array), owners))
    }

    /// Assembles a 32-bit list column from funded offsets, a funded values column, and an optional funded null buffer.
    pub fn from_list(
        field: FieldRef,
        offsets: (OffsetBuffer<i32>, Option<Arc<FundedAllocation>>),
        values: FundedColumn,
        nulls: Option<(NullBuffer, Option<Arc<FundedAllocation>>)>,
    ) -> Result<Self> {
        let mut owners = Vec::new();
        if let Some(owner) = offsets.1 {
            owners.push(owner);
        }
        owners.extend(values.owners.iter().cloned());
        let null_buffer = match nulls {
            Some((nulls, owner)) => {
                if let Some(owner) = owner {
                    owners.push(owner);
                }
                Some(nulls)
            }
            None => None,
        };
        let array = ListArray::try_new(field, offsets.0, Arc::clone(values.array()), null_buffer)
            .map_err(super::arrow_error)?;
        Ok(Self::from_parts(Arc::new(array), owners))
    }

    /// Adopts a foreign or transport-admitted Arrow array under `reservation` and optional `custody`.
    pub fn admit_transport(
        array: ArrayRef,
        reservation: Arc<MemoryReservation>,
        custody: Option<Arc<dyn FundedCustody>>,
    ) -> Result<Self> {
        let data = array.to_data();
        let mut retained = Vec::new();
        visit_data_buffers(&data, &mut |buffer| {
            if buffer.capacity() != 0 {
                retained.push(buffer.clone());
            }
        });
        if retained.is_empty() {
            return Ok(Self { array, owners: Arc::from([]) });
        }
        let owner = FundedAllocation::adopt_group(retained, reservation, custody);
        let wrapped = rewrap_array_data(data, &mut |buffer| FundedAllocation::wrap_slice(&owner, buffer))?;
        Ok(Self::from_parts(make_array(wrapped), [owner]))
    }

    pub fn array(&self) -> &ArrayRef {
        &self.array
    }

    pub fn owners(&self) -> &[Arc<FundedAllocation>] {
        &self.owners
    }

    pub fn len(&self) -> usize {
        self.array.len()
    }

    pub fn is_empty(&self) -> bool {
        self.array.is_empty()
    }

    pub fn data_type(&self) -> &DataType {
        self.array.data_type()
    }

    /// Exact retained byte charge across distinct [`FundedAllocation`] owners in this column.
    pub fn retained_bytes(&self) -> usize {
        retained_bytes_of(self.owners.iter())
    }

    /// Zero-copy slice keeping the column's allocation owners.
    pub fn slice(&self, offset: usize, length: usize) -> Result<Self> {
        check_slice(offset, length, self.array.len())?;
        Ok(Self {
            array: self.array.slice(offset, length),
            owners: Arc::clone(&self.owners),
        })
    }

    /// Extracts one child leg of a `UnionArray` column, keeping the column's allocation owners.
    pub fn union_child(&self, type_id: i8) -> Result<Self> {
        let union = self
            .array
            .as_any()
            .downcast_ref::<UnionArray>()
            .ok_or_else(|| Anomaly::incorrect("rtdb/invalid-arrow", "Expected UnionArray column"))?;
        Ok(Self {
            array: Arc::clone(union.child(type_id)),
            owners: Arc::clone(&self.owners),
        })
    }

    /// Extracts the flattened values array of a 32-bit `ListArray` column, keeping the column's allocation owners.
    pub fn list_values(&self) -> Result<Self> {
        let list = self
            .array
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| Anomaly::incorrect("rtdb/invalid-arrow", "Expected ListArray column"))?;
        Ok(Self {
            array: Arc::clone(list.values()),
            owners: Arc::clone(&self.owners),
        })
    }

    /// Unpacks a `StructArray` column into a [`FundedBatch`], keeping the column's allocation owners.
    pub fn struct_into_batch(&self) -> Result<FundedBatch> {
        let structure = self
            .array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| Anomaly::incorrect("rtdb/invalid-arrow", "Expected StructArray column"))?;
        let schema = Arc::new(Schema::new(structure.fields().clone()));
        let columns = structure
            .columns()
            .iter()
            .map(|child| Self {
                array: Arc::clone(child),
                owners: Arc::clone(&self.owners),
            })
            .collect();
        FundedBatch::from_columns(schema, columns, structure.len())
    }
}

/// Immutable Arrow record batch currency carried between operators, decoders and spill readers.
/// Every column carries constructor-fixed [`FundedAllocation`] owners; projection drops dropped
/// columns' owners, slicing keeps them, and export encoders borrow `&RecordBatch` via [`Self::as_record_batch`].
#[derive(Clone, Debug)]
pub struct FundedBatch {
    schema: SchemaRef,
    columns: Vec<FundedColumn>,
    record_batch: RecordBatch,
}

impl FundedBatch {
    /// Builds a [`FundedBatch`] from already-funded columns.
    pub fn from_columns(schema: SchemaRef, columns: Vec<FundedColumn>, row_count: usize) -> Result<Self> {
        if schema.fields().len() != columns.len() {
            return Err(Anomaly::incorrect(
                "rtdb/batch-column",
                "FundedBatch schema width does not match column count",
            ));
        }
        let arrays = columns.iter().map(|col| Arc::clone(col.array())).collect::<Vec<_>>();
        let options = RecordBatchOptions::new().with_row_count(Some(row_count));
        let record_batch = RecordBatch::try_new_with_options(Arc::clone(&schema), arrays, &options)
            .map_err(super::arrow_error)?;
        Ok(Self {
            schema,
            columns,
            record_batch,
        })
    }

    /// Creates a zero-row [`FundedBatch`] for `schema` with zero allocation owners.
    pub fn empty(schema: SchemaRef) -> Self {
        let record_batch = RecordBatch::new_empty(Arc::clone(&schema));
        let columns = record_batch
            .columns()
            .iter()
            .map(|array| FundedColumn {
                array: Arc::clone(array),
                owners: Arc::from([]),
            })
            .collect();
        Self {
            schema,
            columns,
            record_batch,
        }
    }

    /// Creates a zero-column [`FundedBatch`] carrying only a row count.
    pub fn zero_columns(schema: SchemaRef, row_count: usize) -> Result<Self> {
        Self::from_columns(schema, Vec::new(), row_count)
    }

    /// Admits a transport- or FFI-decoded [`RecordBatch`] whose backing bytes were reserved in `reservation`.
    pub fn admit_transport(
        batch: RecordBatch,
        reservation: Arc<MemoryReservation>,
        custody: Option<Arc<dyn FundedCustody>>,
    ) -> Result<Self> {
        let schema = batch.schema();
        let row_count = batch.num_rows();
        let mut retained = Vec::new();
        for array in batch.columns() {
            visit_data_buffers(&array.to_data(), &mut |buffer| {
                if buffer.capacity() != 0 {
                    retained.push(buffer.clone());
                }
            });
        }
        if retained.is_empty() {
            let columns = batch
                .columns()
                .iter()
                .map(|array| FundedColumn {
                    array: Arc::clone(array),
                    owners: Arc::from([]),
                })
                .collect();
            return Self::from_columns(schema, columns, row_count);
        }
        let owner = FundedAllocation::adopt_group(retained, reservation, custody);
        let mut columns = Vec::with_capacity(batch.num_columns());
        for array in batch.columns() {
            let data = array.to_data();
            let mut col_has_backing = false;
            visit_data_buffers(&data, &mut |buffer| {
                if buffer.capacity() != 0 {
                    col_has_backing = true;
                }
            });
            if col_has_backing {
                let wrapped = rewrap_array_data(data, &mut |buffer| FundedAllocation::wrap_slice(&owner, buffer))?;
                columns.push(FundedColumn::from_parts(make_array(wrapped), [Arc::clone(&owner)]));
            } else {
                columns.push(FundedColumn {
                    array: Arc::clone(array),
                    owners: Arc::from([]),
                });
            }
        }
        Self::from_columns(schema, columns, row_count)
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub fn columns(&self) -> &[FundedColumn] {
        &self.columns
    }

    pub fn column(&self, index: usize) -> Result<&FundedColumn> {
        self.columns.get(index).ok_or_else(|| {
            Anomaly::incorrect("rtdb/column-index", "Column index exceeds batch width")
        })
    }

    pub fn num_columns(&self) -> usize {
        self.columns.len()
    }

    pub fn num_rows(&self) -> usize {
        self.record_batch.num_rows()
    }

    pub fn is_empty(&self) -> bool {
        self.record_batch.num_rows() == 0
    }

    /// Borrows the underlying [`RecordBatch`] for export encoders (IPC, Flight, pgwire, C Data export).
    pub fn as_record_batch(&self) -> &RecordBatch {
        &self.record_batch
    }

    /// Exact retained byte charge summed across distinct [`FundedAllocation`] owners (by `Arc::ptr_eq`).
    pub fn retained_bytes(&self) -> usize {
        retained_bytes_of(self.columns.iter().flat_map(|col| col.owners().iter()))
    }

    /// Exact retained byte charge summed across distinct [`FundedAllocation`] owners,
    /// excluding `excluded` (identified by `Arc::ptr_eq`).
    pub fn retained_bytes_excluding(&self, excluded: &Arc<FundedAllocation>) -> usize {
        retained_bytes_of(
            self.columns
                .iter()
                .flat_map(|col| col.owners().iter())
                .filter(|owner| !Arc::ptr_eq(owner, excluded)),
        )
    }

    /// Projects the batch to `indices`, dropping allocation owners of unselected columns.
    pub fn project(&self, indices: &[usize]) -> Result<Self> {
        let mut fields = Vec::with_capacity(indices.len());
        let mut columns = Vec::with_capacity(indices.len());
        for &index in indices {
            let field = self.schema.fields().get(index).ok_or_else(|| {
                Anomaly::incorrect("rtdb/column-index", "Projection index exceeds batch width")
            })?;
            let column = self.columns.get(index).ok_or_else(|| {
                Anomaly::incorrect("rtdb/column-index", "Projection index exceeds batch width")
            })?;
            fields.push(Arc::clone(field));
            columns.push(column.clone());
        }
        let schema = Arc::new(Schema::new_with_metadata(fields, self.schema.metadata().clone()));
        Self::from_columns(schema, columns, self.num_rows())
    }

    /// Zero-copy slice across every column, keeping each column's allocation owners.
    pub fn slice(&self, offset: usize, length: usize) -> Result<Self> {
        check_slice(offset, length, self.num_rows())?;
        let columns = self
            .columns
            .iter()
            .map(|col| col.slice(offset, length))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            schema: Arc::clone(&self.schema),
            columns,
            record_batch: self.record_batch.slice(offset, length),
        })
    }

    pub fn with_appended_column(&self, field: Field, column: FundedColumn) -> Result<Self> {
        self.with_inserted_column(self.num_columns(), field, column)
    }

    pub fn with_inserted_column(&self, index: usize, field: Field, column: FundedColumn) -> Result<Self> {
        if index > self.num_columns() || column.len() != self.num_rows() {
            return Err(Anomaly::incorrect(
                "rtdb/batch-column",
                "Inserted column is outside batch bounds or row count",
            ));
        }
        let mut fields = self.schema.fields().to_vec();
        fields.insert(index, Arc::new(field));
        let mut columns = self.columns.clone();
        columns.insert(index, column);
        let schema = Arc::new(Schema::new_with_metadata(fields, self.schema.metadata().clone()));
        Self::from_columns(schema, columns, self.num_rows())
    }

    pub fn with_replaced_column(&self, index: usize, column: FundedColumn) -> Result<Self> {
        if index >= self.num_columns() || column.len() != self.num_rows() {
            return Err(Anomaly::incorrect(
                "rtdb/batch-column",
                "Replacement column is outside batch bounds or row count",
            ));
        }
        let mut columns = self.columns.clone();
        columns[index] = column;
        Self::from_columns(Arc::clone(&self.schema), columns, self.num_rows())
    }

    /// Selects rows through the bounded kernel boundary (`Selection::All` and `Selection::Range` stay zero-copy).
    pub fn select(&self, selection: &crate::Selection, budget: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<Self> {
        crate::kernel::select_batch(self, selection, budget)
    }
}

pub(crate) fn visit_data_buffers(data: &ArrayData, visit: &mut impl FnMut(&Buffer)) {
    for buffer in data.buffers() {
        visit(buffer);
    }
    if let Some(nulls) = data.nulls() {
        visit(nulls.buffer());
    }
    for child in data.child_data() {
        visit_data_buffers(child, visit);
    }
}

pub(crate) fn rewrap_array_data(
    data: ArrayData,
    wrap: &mut impl FnMut(&Buffer) -> Buffer,
) -> Result<ArrayData> {
    let buffers = data.buffers().iter().map(&mut *wrap).collect::<Vec<_>>();
    let nulls = data.nulls().map(|nulls| {
        let buffer = wrap(nulls.buffer());
        NullBuffer::new(BooleanBuffer::new(buffer, nulls.offset(), nulls.len()))
    });
    let children = data
        .child_data()
        .iter()
        .map(|child| rewrap_array_data(child.clone(), wrap))
        .collect::<Result<Vec<_>>>()?;
    data.into_builder()
        .buffers(buffers)
        .child_data(children)
        .nulls(nulls)
        .build()
        .map_err(super::arrow_error)
}

pub(crate) fn check_slice(offset: usize, length: usize, total: usize) -> Result<()> {
    if offset.checked_add(length).is_some_and(|end| end <= total) {
        Ok(())
    } else {
        Err(Anomaly::incorrect(
            "rtdb/slice-bounds",
            "Slice exceeds retained batch length",
        ))
    }
}

pub(crate) fn builder_overflow() -> Anomaly {
    Anomaly::incorrect("rtdb/allocation-overflow", "Arrow builder offset or size exceeds limit")
        .with_kind(AnomalyKind::ProgramLimitExceeded)
}
