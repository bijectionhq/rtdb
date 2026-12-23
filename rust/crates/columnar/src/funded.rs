#![allow(unsafe_code)]

use std::fmt::{self, Debug, Formatter};
use std::panic::RefUnwindSafe;
use std::ptr::NonNull;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, ListArray, MapArray, RecordBatch, RecordBatchOptions,
    StructArray, UnionArray, make_array,
};
use arrow_buffer::{
    ArrowNativeType, BooleanBuffer, Buffer, MutableBuffer, NullBuffer, OffsetBuffer, ScalarBuffer,
    alloc::Allocation,
};
use arrow_data::ArrayData;
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema, SchemaRef, UnionFields};
use rtdb_budget::{
    credit::{FundedVec, FrozenVec, freeze_funded_vec},
    memory::{MemoryBudget, MemoryReservation},
};
use rtdb_value::error::{Anomaly, Result};

/// 64-byte aligned storage unit for funded Arrow buffers whose alignment requirements exceed `u8`
/// (such as IPC decompression and alignment copies).
#[repr(C, align(64))]
#[derive(Clone, Copy)]
pub struct AlignedBlock64(pub [u8; 64]);

/// Typed custody payload carried alongside a [`FundedAllocation`] (for example, a read permit
/// or ciphertext/plaintext view). Requiring `RefUnwindSafe` avoids `AssertUnwindSafe` wrappers.
pub trait FundedCustody: Send + Sync + RefUnwindSafe + Debug + 'static {}

impl<T: Send + Sync + RefUnwindSafe + Debug + 'static> FundedCustody for T {}

trait FundedBufferBacking: Send + Sync + RefUnwindSafe + 'static {
    fn reservation(&self) -> &Arc<MemoryReservation>;
}

impl<T: Send + Sync + RefUnwindSafe + 'static> FundedBufferBacking for FrozenVec<T> {
    fn reservation(&self) -> &Arc<MemoryReservation> { self.reservation() }
}

enum AllocationBacking {
    Frozen(Box<dyn FundedBufferBacking>),
    Adopted {
        _buffers: Vec<Buffer>,
        reservation: Arc<MemoryReservation>,
    },
    External {
        reservation: Arc<MemoryReservation>,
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
            _backing: AllocationBacking::Frozen(Box::new(freeze_funded_vec(vec))),
            custody,
            charged_bytes,
        });
        let allocation: Arc<dyn Allocation> = owner.clone();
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
            _backing: AllocationBacking::Frozen(Box::new(freeze_funded_vec(blocks))),
            custody,
            charged_bytes: capacity_bytes,
        });
        let allocation: Arc<dyn Allocation> = owner.clone();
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
                reservation,
            },
            custody,
            charged_bytes,
        });
        let allocation: Arc<dyn Allocation> = owner.clone();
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
                reservation,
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
        let allocation: Arc<dyn Allocation> = owner.clone();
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
                reservation,
            },
            custody: Some(custody),
            charged_bytes,
        });
        let allocation: Arc<dyn Allocation> = owner.clone();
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

    /// The charge retained by this buffer, shared with any slices of its allocation.
    pub fn reservation(&self) -> &Arc<MemoryReservation> {
        match &self._backing {
            AllocationBacking::Frozen(storage) => storage.reservation(),
            AllocationBacking::Adopted { reservation, .. }
            | AllocationBacking::External { reservation } => reservation,
        }
    }

    /// The reservation that supplied an adopted transport or external buffer.
    pub fn adopted_reservation(&self) -> Option<&Arc<MemoryReservation>> {
        match &self._backing {
            AllocationBacking::Frozen(_) => None,
            AllocationBacking::Adopted { reservation, .. }
            | AllocationBacking::External { reservation } => Some(reservation),
        }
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

pub(crate) fn assemble_run_array(data_type: DataType, run_ends: &dyn Array, values: &dyn Array) -> Result<ArrayRef> {
    let run_len = run_ends.len();
    let logical_len = if run_len == 0 {
        0
    } else {
        match run_ends.data_type() {
            DataType::Int16 => run_ends
                .as_any()
                .downcast_ref::<arrow_array::Int16Array>()
                .and_then(|a| usize::try_from(a.value(run_len - 1)).ok())
                .ok_or_else(|| Anomaly::from_code(crate::errors::RTDB_INVALID_ARROW, "Invalid i16 run ends"))?,
            DataType::Int32 => run_ends
                .as_any()
                .downcast_ref::<arrow_array::Int32Array>()
                .and_then(|a| usize::try_from(a.value(run_len - 1)).ok())
                .ok_or_else(|| Anomaly::from_code(crate::errors::RTDB_INVALID_ARROW, "Invalid i32 run ends"))?,
            DataType::Int64 => run_ends
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .and_then(|a| usize::try_from(a.value(run_len - 1)).ok())
                .ok_or_else(|| Anomaly::from_code(crate::errors::RTDB_INVALID_ARROW, "Invalid i64 run ends"))?,
            _ => {
                return Err(Anomaly::from_code(crate::errors::RTDB_INVALID_ARROW, "Run-end array must have Int16, Int32, or Int64 type"));
            }
        }
    };
    let data = ArrayData::builder(data_type)
        .len(logical_len)
        .child_data(vec![run_ends.to_data(), values.to_data()])
        .build()
        .map_err(super::arrow_error)?;
    Ok(make_array(data))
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
            return Err(Anomaly::from_code(crate::errors::BATCH_COLUMN, "Bufferless FundedColumn constructor received an array with backing buffers"));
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
        let array = crate::values::build_struct_array(fields, &arrays, row_count, null_buffer)?;
        Ok(Self::from_parts(array, owners))
    }

    /// Builds a derived [`FundedColumn`] whose array is `array`, sharing `self`'s allocation owners
    /// plus an optional `extra` allocation owner covering any newly patched buffers.
    pub fn with_replaced_array(&self, array: ArrayRef, extra: Option<Arc<FundedAllocation>>) -> Self {
        match extra {
            Some(owner) => {
                let mut owners = Vec::with_capacity(self.owners.len() + 1);
                owners.extend(self.owners.iter().cloned());
                owners.push(owner);
                Self::from_parts(array, owners)
            }
            None => Self { array, owners: Arc::clone(&self.owners) },
        }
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

    /// Assembles a fixed-size list column from a funded values column and an optional funded null buffer.
    pub fn from_fixed_size_list(
        field: FieldRef,
        size: i32,
        values: FundedColumn,
        nulls: Option<(NullBuffer, Option<Arc<FundedAllocation>>)>,
    ) -> Result<Self> {
        let mut owners = values.owners.to_vec();
        let null_buffer = match nulls {
            Some((nulls, owner)) => {
                if let Some(owner) = owner {
                    owners.push(owner);
                }
                Some(nulls)
            }
            None => None,
        };
        let array = FixedSizeListArray::try_new(field, size, Arc::clone(values.array()), null_buffer)
            .map_err(super::arrow_error)?;
        Ok(Self::from_parts(Arc::new(array), owners))
    }

    /// Assembles a map column from funded offsets, funded struct entries, and an optional funded null buffer.
    pub fn from_map(
        field: FieldRef,
        offsets: (OffsetBuffer<i32>, Option<Arc<FundedAllocation>>),
        entries: FundedColumn,
        nulls: Option<(NullBuffer, Option<Arc<FundedAllocation>>)>,
        ordered: bool,
    ) -> Result<Self> {
        let mut owners = Vec::new();
        if let Some(owner) = offsets.1 {
            owners.push(owner);
        }
        owners.extend(entries.owners.iter().cloned());
        let null_buffer = match nulls {
            Some((nulls, owner)) => {
                if let Some(owner) = owner {
                    owners.push(owner);
                }
                Some(nulls)
            }
            None => None,
        };
        let entries_struct = entries
            .array()
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| Anomaly::from_code(crate::errors::RTDB_INVALID_ARROW, "Expected StructArray map entries"))?
            .clone();
        let array = MapArray::try_new(field, offsets.0, entries_struct, null_buffer, ordered)
            .map_err(super::arrow_error)?;
        Ok(Self::from_parts(Arc::new(array), owners))
    }

    /// Assembles a run-end encoded column from funded run-end and value arrays under `data_type`.
    pub fn from_run_end(data_type: DataType, run_ends: FundedColumn, values: FundedColumn) -> Result<Self> {
        let array = assemble_run_array(data_type, run_ends.array().as_ref(), values.array().as_ref())?;
        Ok(Self::from_parts(
            array,
            run_ends.owners.iter().chain(values.owners.iter()).cloned(),
        ))
    }

    /// Admits a newly constructed raw Arrow array by reserving its Arrow memory size from `budget`.
    pub fn admit_raw(array: ArrayRef, budget: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = budget.reserve(array.get_array_memory_size())?;
        Self::admit_transport(array, reservation, None)
    }

    /// Lends this column's owners to a reinterpretation of its covered buffer ranges.
    pub fn checked_view(&self, array: ArrayRef) -> Result<Self> {
        if !Arc::ptr_eq(&self.array, &array) {
            let source = self.array.to_data();
            if !view_buffers_covered(&array.to_data(), |buffer| covers_buffer(&source, buffer)) {
                return Err(Anomaly::from_code(crate::errors::ARRAY_LAYOUT, "Arrow view contains an uncovered buffer range"));
            }
        }
        Ok(Self {
            array,
            owners: Arc::clone(&self.owners),
        })
    }

    /// Wraps `array` whose every non-empty buffer was copied into one of `owners`, each a funded copy
    /// such as [`crate::ipc::copy_into_funded_ipc_body`] returns.
    pub fn from_funded_copies(array: ArrayRef, owners: impl IntoIterator<Item = Arc<FundedAllocation>>) -> Self {
        Self::from_parts(array, owners)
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

    /// Settles a newly constructed or relayouted Arrow array produced under `grant`, classifying
    /// non-zero-capacity buffers against `source_array` so pass-through buffers keep source
    /// ownership without double-charging while newly allocated buffers take ownership of the
    /// settled `grant`.
    ///
    /// Returns `(column, residual)` where `residual` is `Some(grant)` (shrunk to descriptor bytes)
    /// when no new buffers were allocated; callers attach `residual` to the batch's page reservation.
    pub fn admit_relayout(
        array: ArrayRef,
        mut grant: Arc<MemoryReservation>,
        source_array: Option<&ArrayRef>,
        source_owners: &[Arc<FundedAllocation>],
        source_reservation: Option<&Arc<MemoryReservation>>,
        share_all: bool,
    ) -> Result<(Self, Option<Arc<MemoryReservation>>)> {
        use std::collections::{BTreeMap, BTreeSet};

        let mut source_bases = BTreeSet::new();
        if !share_all && let Some(source) = source_array {
            visit_data_buffers(&source.to_data(), &mut |buffer| {
                if buffer.capacity() != 0 {
                    source_bases.insert(buffer.data_ptr().as_ptr() as usize);
                }
            });
        }
        let is_shared = |buffer: &Buffer| -> bool {
            share_all || source_bases.contains(&(buffer.data_ptr().as_ptr() as usize))
        };

        let data = array.to_data();
        let descriptors = array
            .get_array_memory_size()
            .saturating_sub(array.get_buffer_memory_size());
        let mut shared_bufs = Vec::new();
        let mut new_bufs = Vec::new();
        let mut new_allocs: BTreeMap<usize, usize> = BTreeMap::new();
        let mut metadata_extra = 0usize;
        visit_data_buffers(&data, &mut |buffer| {
            if buffer.capacity() == 0 {
                return;
            }
            if is_shared(buffer) {
                shared_bufs.push(buffer.clone());
                metadata_extra = metadata_extra.saturating_add(128);
            } else {
                new_bufs.push(buffer.clone());
                let base = buffer.data_ptr().as_ptr() as usize;
                let entry = new_allocs.entry(base).or_insert(0);
                *entry = (*entry).max(buffer.capacity());
                metadata_extra = metadata_extra.saturating_add(128);
            }
        });

        let new_buffer_bytes = new_allocs
            .into_values()
            .try_fold(0usize, |acc, cap| acc.checked_add(cap))
            .ok_or_else(builder_overflow)?;
        let settled_bytes = descriptors
            .checked_add(new_buffer_bytes)
            .and_then(|bytes| bytes.checked_add(metadata_extra))
            .and_then(|bytes| bytes.checked_add(256))
            .ok_or_else(builder_overflow)?;
        let lease = Arc::get_mut(&mut grant).ok_or_else(|| {
            Anomaly::from_code(crate::errors::SHARED_ALLOCATION_RESERVATION, "Result column construction grant escaped")
        })?;
        if settled_bytes > lease.bytes() {
            lease.grow_to(settled_bytes)?;
        } else {
            lease.shrink_to(settled_bytes)?;
        }

        if shared_bufs.is_empty() && new_bufs.is_empty() {
            return Ok((Self { array, owners: Arc::from([]) }, Some(grant)));
        }

        drop(array);
        let (new_owner, residual) = if !new_bufs.is_empty() {
            (Some(FundedAllocation::adopt_group(new_bufs, grant, None)), None)
        } else {
            (None, Some(grant))
        };
        let shared_owner = if !shared_bufs.is_empty() && source_owners.is_empty() {
            source_reservation.map(|res| FundedAllocation::adopt_group(shared_bufs, Arc::clone(res), None))
        } else {
            None
        };
        let wrapped = rewrap_array_data(data, &mut |buffer| {
            if buffer.capacity() == 0 {
                return buffer.clone();
            }
            if is_shared(buffer) {
                match &shared_owner {
                    Some(owner) => FundedAllocation::wrap_slice(owner, buffer),
                    None => buffer.clone(),
                }
            } else {
                FundedAllocation::wrap_slice(
                    new_owner.as_ref().expect("new buffers have a new owner"),
                    buffer,
                )
            }
        })?;
        let mut owners = Vec::new();
        if !source_owners.is_empty() && (share_all || !source_bases.is_empty()) {
            owners.extend(source_owners.iter().cloned());
        }
        if let Some(owner) = shared_owner {
            owners.push(owner);
        }
        if let Some(owner) = new_owner {
            owners.push(owner);
        }
        Ok((Self::from_parts(make_array(wrapped), owners), residual))
    }

    pub fn array(&self) -> &ArrayRef {
        &self.array
    }

    pub fn owners(&self) -> &[Arc<FundedAllocation>] {
        &self.owners
    }

    /// Links this column's buffer charges to independently funded column metadata.
    pub(crate) fn retain_backing(
        &self,
        memory: &Arc<MemoryBudget>,
        metadata: usize,
    ) -> Result<Arc<MemoryReservation>> {
        match &*self.owners {
            [] => memory.reserve(metadata),
            owners => memory.reserve_with_backing(
                metadata,
                owners.iter().map(|owner| Arc::clone(owner.reservation())),
            ),
        }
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

    /// The reservation funding this column when one adopted allocation owns all of its buffers.
    pub fn sole_adopted_reservation(&self) -> Option<&Arc<MemoryReservation>> {
        match &*self.owners {
            [owner] => owner.adopted_reservation(),
            _ => None,
        }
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
            .ok_or_else(|| Anomaly::from_code(crate::errors::RTDB_INVALID_ARROW, "Expected UnionArray column"))?;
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
            .ok_or_else(|| Anomaly::from_code(crate::errors::RTDB_INVALID_ARROW, "Expected ListArray column"))?;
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
            .ok_or_else(|| Anomaly::from_code(crate::errors::RTDB_INVALID_ARROW, "Expected StructArray column"))?;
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
    schema_reservation: Option<Arc<MemoryReservation>>,
}

impl FundedBatch {
    /// Builds a [`FundedBatch`] from already-funded columns.
    pub fn from_columns(schema: SchemaRef, columns: Vec<FundedColumn>, row_count: usize) -> Result<Self> {
        if schema.fields().len() != columns.len() {
            return Err(Anomaly::from_code(crate::errors::BATCH_COLUMN, "FundedBatch schema width does not match column count"));
        }
        let arrays = columns.iter().map(|col| Arc::clone(col.array())).collect::<Vec<_>>();
        let options = RecordBatchOptions::new().with_row_count(Some(row_count));
        let record_batch = RecordBatch::try_new_with_options(Arc::clone(&schema), arrays, &options)
            .map_err(super::arrow_error)?;
        Ok(Self {
            schema,
            columns,
            record_batch,
            schema_reservation: None,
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
            schema_reservation: None,
        }
    }

    /// Creates a zero-column [`FundedBatch`] carrying only a row count.
    pub fn zero_columns(schema: SchemaRef, row_count: usize) -> Result<Self> {
        Self::from_columns(schema, Vec::new(), row_count)
    }

    /// Admits a raw [`RecordBatch`] by charging its Arrow memory size to `budget`.
    pub fn admit_raw(batch: RecordBatch, budget: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = budget.reserve(batch.get_array_memory_size())?;
        Self::admit_transport(batch, reservation, None)
    }

    /// Attaches a reservation covering this batch's immutable Arrow schema allocation.
    pub fn with_schema_reservation(mut self, reservation: Arc<MemoryReservation>) -> Self {
        self.schema_reservation = Some(reservation);
        self
    }

    pub fn schema_reservation(&self) -> Option<&Arc<MemoryReservation>> {
        self.schema_reservation.as_ref()
    }

    pub fn owns_schema(&self) -> bool {
        self.schema_reservation.is_some()
    }

    /// Copies distinct `(batch_index, row_index)` positions from batches with identical schemas.
    pub fn interleave_distinct_rows(
        sources: &[&Self],
        rows: &[(usize, usize)],
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let first = sources.first().ok_or_else(|| {
            Anomaly::from_code(crate::errors::INTERLEAVE, "Row selection has no input batch")
        })?;
        let schema = first.schema();
        for source in sources.iter().skip(1) {
            if source.schema() != schema {
                return Err(Anomaly::from_code(crate::errors::INTERLEAVE, "Input batch schemas differ"));
            }
        }
        let mut seen = std::collections::BTreeSet::new();
        for &(batch, row) in rows {
            if sources.get(batch).is_none_or(|source| row >= source.num_rows())
                || !seen.insert((batch, row))
            {
                return Err(Anomaly::from_code(crate::errors::INTERLEAVE, "Row selection contains an invalid or repeated position"));
            }
        }
        drop(seen);
        if schema.fields().is_empty() {
            return Self::zero_columns(Arc::clone(schema), rows.len());
        }
        crate::kernel::interleave_batches(sources, rows, memory)
    }

    /// Admits a transport- or FFI-decoded [`RecordBatch`] whose backing bytes were reserved in `reservation`.
    pub fn admit_transport(
        batch: RecordBatch,
        reservation: Arc<MemoryReservation>,
        custody: Option<Arc<dyn FundedCustody>>,
    ) -> Result<Self> {
        let schema = batch.schema();
        let row_count = batch.num_rows();
        let num_columns = batch.num_columns();
        let mut retained = Vec::new();
        let mut column_datas = Vec::with_capacity(num_columns);
        for array in batch.columns() {
            let data = array.to_data();
            let before = retained.len();
            visit_data_buffers(&data, &mut |buffer| {
                if buffer.capacity() != 0 {
                    retained.push(buffer.clone());
                }
            });
            column_datas.push((data, retained.len() > before));
        }
        if retained.is_empty() {
            let empty = empty_owners();
            let columns = batch
                .columns()
                .iter()
                .map(|array| FundedColumn {
                    array: Arc::clone(array),
                    owners: Arc::clone(&empty),
                })
                .collect();
            return Self::from_columns(schema, columns, row_count);
        }
        let owner = FundedAllocation::adopt_group(retained, reservation, custody);
        let shared_owners: Arc<[Arc<FundedAllocation>]> = Arc::from([Arc::clone(&owner)]);
        let empty = empty_owners();
        let mut columns = Vec::with_capacity(num_columns);
        for (array, (data, col_has_backing)) in batch.columns().iter().zip(column_datas) {
            if col_has_backing {
                let wrapped = rewrap_array_data(data, &mut |buffer| FundedAllocation::wrap_slice(&owner, buffer))?;
                columns.push(FundedColumn {
                    array: make_array(wrapped),
                    owners: Arc::clone(&shared_owners),
                });
            } else {
                columns.push(FundedColumn {
                    array: Arc::clone(array),
                    owners: Arc::clone(&empty),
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
            Anomaly::from_code(crate::errors::COLUMN_INDEX, "Column index exceeds batch width")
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
                Anomaly::from_code(crate::errors::COLUMN_INDEX, "Projection index exceeds batch width")
            })?;
            let column = self.columns.get(index).ok_or_else(|| {
                Anomaly::from_code(crate::errors::COLUMN_INDEX, "Projection index exceeds batch width")
            })?;
            fields.push(Arc::clone(field));
            columns.push(column.clone());
        }
        let schema = Arc::new(Schema::new_with_metadata(fields, self.schema.metadata().clone()));
        let mut batch = Self::from_columns(schema, columns, self.num_rows())?;
        batch.schema_reservation = self.schema_reservation.clone();
        Ok(batch)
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
            schema_reservation: self.schema_reservation.clone(),
        })
    }

    pub fn with_appended_column(&self, field: Field, column: FundedColumn) -> Result<Self> {
        self.with_inserted_column(self.num_columns(), field, column)
    }

    pub fn with_inserted_column(&self, index: usize, field: Field, column: FundedColumn) -> Result<Self> {
        if index > self.num_columns() || column.len() != self.num_rows() {
            return Err(Anomaly::from_code(crate::errors::BATCH_COLUMN, "Inserted column is outside batch bounds or row count"));
        }
        let mut fields = self.schema.fields().to_vec();
        fields.insert(index, Arc::new(field));
        let mut columns = self.columns.clone();
        columns.insert(index, column);
        let schema = Arc::new(Schema::new_with_metadata(fields, self.schema.metadata().clone()));
        let mut batch = Self::from_columns(schema, columns, self.num_rows())?;
        batch.schema_reservation = self.schema_reservation.clone();
        Ok(batch)
    }

    pub fn with_replaced_column(&self, index: usize, column: FundedColumn) -> Result<Self> {
        if index >= self.num_columns() || column.len() != self.num_rows() {
            return Err(Anomaly::from_code(crate::errors::BATCH_COLUMN, "Replacement column is outside batch bounds or row count"));
        }
        let mut columns = self.columns.clone();
        columns[index] = column;
        let mut batch = Self::from_columns(Arc::clone(&self.schema), columns, self.num_rows())?;
        batch.schema_reservation = self.schema_reservation.clone();
        Ok(batch)
    }

    /// Lends the batch's owners when every buffer range of the view belongs to the batch.
    pub fn try_view_column(&self, array: ArrayRef) -> Option<FundedColumn> {
        if let Some(column) = self.columns.iter().find(|column| Arc::ptr_eq(column.array(), &array)) {
            return Some(column.clone());
        }
        view_buffers_covered(&array.to_data(), |buffer| {
            self.columns.iter().any(|column| covers_buffer(&column.array().to_data(), buffer))
        }).then(|| FundedColumn::from_parts(array, self.columns.iter().flat_map(|column| column.owners().iter().cloned())))
    }

    /// Selects rows through the bounded kernel boundary (`Selection::All` and `Selection::Range` stay zero-copy).
    pub fn select(&self, selection: &crate::Selection, budget: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<Self> {
        let mut batch = crate::kernel::select_batch(self, selection, budget)?;
        batch.schema_reservation = self.schema_reservation.clone();
        Ok(batch)
    }
}

fn view_buffers_covered(view: &ArrayData, mut includes: impl FnMut(&Buffer) -> bool) -> bool {
    let mut covered = true;
    visit_data_buffers(view, &mut |buffer| {
        if covered && buffer.capacity() != 0 { covered = includes(buffer); }
    });
    covered
}

fn covers_buffer(source: &ArrayData, view: &Buffer) -> bool {
    let includes = |buffer: &Buffer| {
        view.data_ptr() == buffer.data_ptr()
            && view.ptr_offset().checked_sub(buffer.ptr_offset())
                .and_then(|offset| offset.checked_add(view.len()))
                .is_some_and(|end| end <= buffer.len())
    };
    source.buffers().iter().any(includes)
        || source.nulls().is_some_and(|nulls| includes(nulls.buffer()))
        || source.child_data().iter().any(|child| covers_buffer(child, view))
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

fn empty_owners() -> Arc<[Arc<FundedAllocation>]> {
    static EMPTY: std::sync::OnceLock<Arc<[Arc<FundedAllocation>]>> = std::sync::OnceLock::new();
    Arc::clone(EMPTY.get_or_init(|| Arc::from([])))
}

fn data_has_nonempty_buffer(data: &ArrayData) -> bool {
    data.buffers().iter().any(|buffer| buffer.capacity() != 0)
        || data.nulls().is_some_and(|nulls| nulls.buffer().capacity() != 0)
        || data.child_data().iter().any(data_has_nonempty_buffer)
}

pub(crate) fn rewrap_array_data(
    data: ArrayData,
    wrap: &mut impl FnMut(&Buffer) -> Buffer,
) -> Result<ArrayData> {
    if !data_has_nonempty_buffer(&data) {
        return Ok(data);
    }
    let buffers = data.buffers().iter().map(&mut *wrap).collect::<Vec<_>>();
    let nulls = data.nulls().map(|nulls| {
        let buffer = wrap(nulls.buffer());
        NullBuffer::new(BooleanBuffer::new(buffer, nulls.offset(), nulls.len()))
    });
    let children = if data.child_data().is_empty() {
        Vec::new()
    } else {
        data.child_data()
            .iter()
            .map(|child| {
                if data_has_nonempty_buffer(child) {
                    rewrap_array_data(child.clone(), wrap)
                } else {
                    Ok(child.clone())
                }
            })
            .collect::<Result<Vec<_>>>()?
    };
    // SAFETY: `data` is already a validated `ArrayData` and `wrap` preserves every buffer's exact
    // pointer, byte length, alignment, and contents while replacing only its allocation owner.
    Ok(unsafe {
        data.into_builder()
            .buffers(buffers)
            .child_data(children)
            .nulls(nulls)
            .build_unchecked()
    })
}

/// Refuses a slice of `length` rows from `offset` that does not lie inside `total` rows
/// ([`rtdb_value::slice_bound::within`]).
pub(crate) fn check_slice(offset: usize, length: usize, total: usize) -> Result<()> {
    if rtdb_value::slice_bound::within(offset, length, total) {
        Ok(())
    } else {
        Err(Anomaly::from_code(crate::errors::SLICE_BOUNDS, "Slice exceeds retained batch length"))
    }
}

pub(crate) fn builder_overflow() -> Anomaly {
    Anomaly::from_code(rtdb_budget::errors::RTDB_ALLOCATION_OVERFLOW, "Arrow builder offset or size exceeds limit")
}
