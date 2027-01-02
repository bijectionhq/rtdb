use std::fmt::{self, Debug, Formatter};
use std::panic::RefUnwindSafe;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, BinaryArray, BooleanArray, FixedSizeBinaryArray,
    LargeBinaryArray, LargeStringArray, ListArray, MapArray, PrimitiveArray, RecordBatch,
    RecordBatchOptions, StringArray, StructArray, UnionArray, make_array,
    types::{
        Date32Type, Date64Type, Decimal128Type, Decimal256Type, DurationMicrosecondType,
        DurationMillisecondType, DurationNanosecondType, DurationSecondType, Float16Type,
        Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Int8Type,
        Time32MillisecondType, Time32SecondType, Time64MicrosecondType, Time64NanosecondType,
        TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
        TimestampSecondType, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
    },
};
use arrow_buffer::{
    ArrowNativeType, BooleanBuffer, Buffer, MutableBuffer, NullBuffer, OffsetBuffer, ScalarBuffer,
    ToByteSlice,
};
use arrow_data::ArrayData;
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema, SchemaRef, UnionFields};
use rtdb_budget::{
    credit::{FundedVec, FrozenVec, freeze_funded_vec},
    memory::{MemoryBudget, MemoryReservation},
};
use rtdb_value::error::{Anomaly, Result};
use zerocopy::IntoBytes;

use crate::{charge_step, funded_step, raw_cell::Raw};

/// 64-byte aligned storage unit for funded Arrow buffers whose alignment requirements exceed `u8`
/// (such as IPC decompression and alignment copies).
#[repr(C, align(64))]
#[derive(Clone, Copy, zerocopy::FromBytes, zerocopy::Immutable, zerocopy::IntoBytes)]
pub struct AlignedBlock64(pub [u8; 64]);

impl AlignedBlock64 {
    #[allow(clippy::expect_used, reason = "Callers must borrow enough initialized blocks for the requested prefix.")]
    pub(crate) fn prefix_mut(blocks: &mut [Self], len: usize) -> &mut [u8] {
        let bytes = funded_step::aligned_prefix_len(blocks.len(), len)
            .expect("prefix length exceeds initialized aligned block bytes");
        blocks.as_mut_bytes().split_at_mut(bytes).0
    }
}

/// Typed custody payload carried alongside a [`FundedAllocation`] (for example, a read permit
/// or ciphertext/plaintext view). Requiring `RefUnwindSafe` avoids `AssertUnwindSafe` wrappers.
pub trait FundedCustody: Send + Sync + RefUnwindSafe + Debug + 'static {}

impl<T: Send + Sync + RefUnwindSafe + Debug + 'static> FundedCustody for T {}

enum AllocationBacking {
    Frozen {
        _buffer: Buffer,
        reservation: Arc<MemoryReservation>,
    },
    AdoptedSingle {
        _buffer: Buffer,
        reservation: Arc<MemoryReservation>,
    },
    Adopted {
        _buffers: Vec<Buffer>,
        reservation: Arc<MemoryReservation>,
    },
}

/// Immutable owner of one Arrow buffer's backing memory, carrying both its exact byte charge
/// and any typed custody. Frozen vectors use this owner directly, while adopted slices retain
/// their own immutable view alongside the shared charge.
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
        let byte_len = funded_step::allocation_bytes(vec.len(), elem_size);
        Self::freeze(vec, byte_len, custody, |values| values.to_byte_slice())
    }

    /// Freezes a 64-byte aligned `BudgetAlloc`-backed vector of [`AlignedBlock64`] blocks into one
    /// Arrow [`Buffer`] of `byte_len` bytes and its sole [`FundedAllocation`] owner without copying.
    /// Empty lengths release the vector immediately and return an aligned empty buffer with no owner.
    pub fn from_aligned_blocks(
        blocks: FundedVec<AlignedBlock64>,
        byte_len: usize,
        custody: Option<Arc<dyn FundedCustody>>,
    ) -> (Buffer, Option<Arc<Self>>) {
        let allocated_bytes = funded_step::allocation_bytes(blocks.len(), std::mem::size_of::<AlignedBlock64>());
        assert!(
            funded_step::aligned_block_bytes_valid(byte_len, allocated_bytes),
            "byte_len ({byte_len}) exceeds initialized aligned block bytes ({allocated_bytes})"
        );
        Self::freeze(blocks, byte_len, custody, |blocks| blocks.as_bytes())
    }

    fn freeze<T: Send + Sync + RefUnwindSafe + 'static>(
        values: FundedVec<T>,
        byte_len: usize,
        custody: Option<Arc<dyn FundedCustody>>,
        bytes: fn(&[T]) -> &[u8],
    ) -> (Buffer, Option<Arc<Self>>) {
        let Some(charged_bytes) = funded_step::freeze_charge(byte_len, values.capacity(), size_of::<T>()) else {
            return (Buffer::from(MutableBuffer::new(0)), None);
        };

        // The typed handle owns the frozen vector and lends bytes to Arrow while retaining custody
        // for every Arrow slice. The public owner keeps the buffer alive independently.
        struct FrozenSlice<T> {
            values: FrozenVec<T>,
            bytes: fn(&[T]) -> &[u8],
            len: usize,
            _custody: Option<Arc<dyn FundedCustody>>,
        }
        impl<T> AsRef<[u8]> for FrozenSlice<T> {
            fn as_ref(&self) -> &[u8] {
                (self.bytes)(self.values.as_slice()).split_at(self.len).0
            }
        }

        let frozen = freeze_funded_vec(values);
        let reservation = Arc::clone(frozen.reservation());
        let buffer = Buffer::from(bytes::Bytes::from_owner(FrozenSlice {
            values: frozen,
            bytes,
            len: byte_len,
            _custody: custody.clone(),
        }));
        let owner = Arc::new(Self {
            _backing: AllocationBacking::Frozen {
                _buffer: buffer.clone(),
                reservation,
            },
            custody,
            charged_bytes,
        });
        (buffer, Some(owner))
    }

    /// Adopts an existing Arrow [`Buffer`] under a pre-drawn [`MemoryReservation`] (for example from a
    /// bounded kernel output or transport/FFI admission) without copying. Zero-capacity buffers carry no owner.
    pub fn adopt_buffer(
        buffer: &Buffer,
        reservation: Arc<MemoryReservation>,
        custody: Option<Arc<dyn FundedCustody>>,
    ) -> (Buffer, Option<Arc<Self>>) {
        if !funded_step::buffer_has_backing(buffer.capacity()) {
            return (buffer.clone(), None);
        }
        let charged_bytes = reservation.bytes();
        let owner = Arc::new(Self {
            _backing: AllocationBacking::AdoptedSingle {
                _buffer: buffer.clone(),
                reservation,
            },
            custody,
            charged_bytes,
        });
        (Self::wrap_slice(&owner, buffer), Some(owner))
    }

    /// Adopts a [`MutableBuffer`] under a pre-drawn [`MemoryReservation`] in a single ownership
    /// wrapper (`Bytes::from_owner`), avoiding the extra `FundedSlice` indirection of [`Self::adopt_buffer`].
    pub fn adopt_mutable(
        bytes: arrow_buffer::MutableBuffer,
        reservation: Arc<MemoryReservation>,
    ) -> (Buffer, Option<Arc<Self>>) {
        if !funded_step::buffer_has_backing(bytes.capacity()) {
            return (Buffer::from(bytes), None);
        }
        let charged_bytes = reservation.bytes();
        struct OwnedMutable {
            bytes: arrow_buffer::MutableBuffer,
            _reservation: Arc<MemoryReservation>,
        }
        impl AsRef<[u8]> for OwnedMutable {
            fn as_ref(&self) -> &[u8] { self.bytes.as_slice() }
        }
        let buffer = Buffer::from(bytes::Bytes::from_owner(OwnedMutable {
            bytes,
            _reservation: Arc::clone(&reservation),
        }));
        let owner = Arc::new(Self {
            _backing: AllocationBacking::AdoptedSingle {
                _buffer: buffer.clone(),
                reservation,
            },
            custody: None,
            charged_bytes,
        });
        (buffer, Some(owner))
    }

    /// Creates one [`FundedAllocation`] owning a single immutable [`Buffer`] covered by one
    /// [`MemoryReservation`] without allocating a backing `Vec`.
    pub(crate) fn adopt_single(
        buffer: Buffer,
        reservation: Arc<MemoryReservation>,
        custody: Option<Arc<dyn FundedCustody>>,
    ) -> Arc<Self> {
        let charged_bytes = reservation.bytes();
        Arc::new(Self {
            _backing: AllocationBacking::AdoptedSingle {
                _buffer: buffer,
                reservation,
            },
            custody,
            charged_bytes,
        })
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

    /// Creates one shared [`FundedAllocation`] for transport admission where every wrapped
    /// [`Buffer`] retains its own backing slice alongside the shared charge and custody,
    /// avoiding a duplicate `Vec<Buffer>` clone pass.
    pub(crate) fn adopt_reservation(
        reservation: Arc<MemoryReservation>,
        custody: Option<Arc<dyn FundedCustody>>,
    ) -> Arc<Self> {
        Self::adopt_group(Vec::new(), reservation, custody)
    }

    /// Retain the exact slice independently of which backing the charge owner holds.
    fn wrap_slice(owner: &Arc<Self>, buffer: &Buffer) -> Buffer {
        struct FundedSlice {
            view: Buffer,
            _owner: Arc<FundedAllocation>,
        }
        impl AsRef<[u8]> for FundedSlice {
            fn as_ref(&self) -> &[u8] { self.view.as_slice() }
        }
        Buffer::from(bytes::Bytes::from_owner(FundedSlice {
            view: buffer.clone(),
            _owner: Arc::clone(owner),
        }))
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
            AllocationBacking::Frozen { reservation, .. }
            | AllocationBacking::AdoptedSingle { reservation, .. }
            | AllocationBacking::Adopted { reservation, .. } => reservation,
        }
    }

    /// The reservation that supplied an adopted transport buffer.
    pub fn adopted_reservation(&self) -> Option<&Arc<MemoryReservation>> {
        match &self._backing {
            AllocationBacking::Frozen { .. } => None,
            AllocationBacking::AdoptedSingle { reservation, .. }
            | AllocationBacking::Adopted { reservation, .. } => Some(reservation),
        }
    }
}

pub(crate) fn retain_distinct_owner(owners: &mut Vec<Arc<FundedAllocation>>, owner: &Arc<FundedAllocation>) {
    if !owners.iter().any(|existing| Arc::ptr_eq(existing, owner)) {
        owners.push(Arc::clone(owner));
    }
}

fn collect_buffer<T>(owners: &mut Vec<Arc<FundedAllocation>>, (buffer, owner): (T, Option<Arc<FundedAllocation>>)) -> T {
    owners.extend(owner);
    buffer
}

/// Deduplicates allocation owners by `Arc::ptr_eq`, preserving first-seen order.
pub fn dedup_owners(owners: impl IntoIterator<Item = Arc<FundedAllocation>>) -> Arc<[Arc<FundedAllocation>]> {
    let mut iter = owners.into_iter();
    let Some(first) = iter.next() else {
        return empty_owners();
    };
    let Some(second) = iter.next() else {
        return Arc::from([first]);
    };
    let mut unique: Vec<Arc<FundedAllocation>> = Vec::with_capacity(iter.size_hint().0.saturating_add(2));
    unique.push(first);
    for owner in std::iter::once(second).chain(iter) {
        retain_distinct_owner(&mut unique, &owner);
    }
    Arc::from(unique)
}

/// Sums `charged_bytes()` across distinct [`FundedAllocation`] owners identified by `Arc::ptr_eq`.
pub fn retained_bytes_of<'a>(owners: impl IntoIterator<Item = &'a Arc<FundedAllocation>>) -> usize {
    use charge_step::OwnerCharge;
    let mut inline = [0usize; 16];
    let mut inline_len = 0usize;
    let mut spill = Vec::new();
    let mut total = 0usize;
    for owner in owners {
        let address = Arc::as_ptr(owner) as usize;
        let (seen, free) = inline.split_at_mut(inline_len);
        match charge_step::retained_owner_step(seen, &spill, address) {
            OwnerCharge::Counted => continue,
            OwnerCharge::Inline => record_inline(seen, free, &mut spill, address, &mut inline_len),
            OwnerCharge::Spilled => spill.push(address),
        }
        total = funded_step::retained_total(total, owner.charged_bytes());
    }
    total
}

fn record_inline(seen: &[usize], free: &mut [usize], spill: &mut Vec<usize>, address: usize, len: &mut usize) {
    if let Some(slot) = free.first_mut() {
        *slot = address;
        *len += 1;
    } else {
        spill.extend_from_slice(seen);
        spill.push(address);
    }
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
    let logical_len = if funded_step::run_array_is_empty(run_len) {
        0
    } else {
        run_array_end(run_ends, run_len - 1)?
    };
    let data = ArrayData::builder(data_type)
        .len(logical_len)
        .child_data(vec![run_ends.to_data(), values.to_data()])
        .build()
        .map_err(super::arrow_error)?;
    Ok(make_array(data))
}

fn run_array_end(run_ends: &dyn Array, index: usize) -> Result<usize> {
    let last = match crate::raw_cell::read(run_ends, index)? {
        Some((_, raw @ (Raw::I16(_) | Raw::I32(_) | Raw::I64(_)))) => raw.signed(),
        _ => return Err(Anomaly::from_code(crate::errors::RTDB_INVALID_ARROW, "Run-end array must have Int16, Int32, or Int64 type")),
    };
    last.and_then(|end| usize::try_from(end).ok())
        .ok_or_else(|| Anomaly::from_code(crate::errors::RTDB_INVALID_ARROW, "Invalid run ends"))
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
            if funded_step::buffer_has_backing(buffer.capacity()) {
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
        let array = crate::schema::build_struct_array_owned(fields, arrays, row_count, null_buffer)?;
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
        owners.extend(type_ids.1);
        let offsets_buf = offsets.map(|pair| collect_buffer(&mut owners, pair));
        let mut arrays = Vec::with_capacity(children.len());
        for child in children {
            owners.extend(child.owners.iter().cloned());
            arrays.push(child.array);
        }
        let array = UnionArray::try_new(fields, type_ids.0, offsets_buf, arrays)
            .map_err(super::arrow_error)?;
        Ok(Self::from_parts(Arc::new(array), owners))
    }

    /// Assembles a union column directly from child `ArrayRef`s whose buffers are covered by `shared_owners`.
    pub fn from_union_arrays_with_owners(
        fields: UnionFields,
        type_ids: ScalarBuffer<i8>,
        offsets: Option<ScalarBuffer<i32>>,
        arrays: Vec<ArrayRef>,
        shared_owners: Arc<[Arc<FundedAllocation>]>,
    ) -> Result<Self> {
        let array = UnionArray::try_new(fields, type_ids, offsets, arrays)
            .map_err(super::arrow_error)?;
        Ok(Self::from_shared_owners(Arc::new(array), shared_owners))
    }

    /// Assembles a union column whose type-id and offset buffers are owned by `shared_owners`,
    /// reusing `shared_owners` without re-deduplicating when no child carries extra owners.
    pub fn from_union_with_owners(
        fields: UnionFields,
        type_ids: ScalarBuffer<i8>,
        offsets: Option<ScalarBuffer<i32>>,
        children: Vec<FundedColumn>,
        shared_owners: Arc<[Arc<FundedAllocation>]>,
    ) -> Result<Self> {
        let extra_owners: usize = children.iter().map(|child| child.owners.len()).sum();
        let mut arrays = Vec::with_capacity(children.len());
        if funded_step::keeps_shared_owners(extra_owners) {
            for child in children {
                arrays.push(child.array);
            }
            let array = UnionArray::try_new(fields, type_ids, offsets, arrays)
                .map_err(super::arrow_error)?;
            return Ok(Self::from_shared_owners(Arc::new(array), shared_owners));
        }
        let mut owners = Vec::with_capacity(shared_owners.len() + extra_owners);
        owners.extend(shared_owners.iter().cloned());
        for child in children {
            owners.extend(child.owners.iter().cloned());
            arrays.push(child.array);
        }
        let array = UnionArray::try_new(fields, type_ids, offsets, arrays)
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

    /// Assembles a map column from funded offsets, funded struct entries, and an optional funded null buffer.
    pub fn from_map(
        field: FieldRef,
        offsets: (OffsetBuffer<i32>, Option<Arc<FundedAllocation>>),
        entries: FundedColumn,
        nulls: Option<(NullBuffer, Option<Arc<FundedAllocation>>)>,
        ordered: bool,
    ) -> Result<Self> {
        let mut owners = Vec::new();
        owners.extend(offsets.1);
        owners.extend(entries.owners.iter().cloned());
        let null_buffer = nulls.map(|pair| collect_buffer(&mut owners, pair));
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

    /// Admits a newly constructed raw Arrow array by reserving the memory it keeps from `budget` ([`kept_bytes`]).
    pub fn admit_raw(array: ArrayRef, budget: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = budget.reserve(kept_bytes(std::slice::from_ref(&array))?)?;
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

    /// Wraps `array` sharing an already-deduplicated owner slice (e.g. multiple columns sliced from one slab).
    pub fn from_shared_owners(array: ArrayRef, owners: Arc<[Arc<FundedAllocation>]>) -> Self {
        Self { array, owners }
    }

    /// Adopts a foreign or transport-admitted Arrow array under `reservation` and optional `custody`.
    pub fn admit_transport(
        array: ArrayRef,
        reservation: Arc<MemoryReservation>,
        custody: Option<Arc<dyn FundedCustody>>,
    ) -> Result<Self> {
        if !array_has_backing(array.as_ref()) {
            return Ok(Self { array, owners: empty_owners() });
        }
        let owner = FundedAllocation::adopt_reservation(reservation, custody);
        let wrapped = rewrap_array_with_owner(&array, &owner)?;
        Ok(Self::from_parts(wrapped, [owner]))
    }

    fn collect_relayout_source_bases(
        source_array: Option<&ArrayRef>,
        share_all: bool,
    ) -> std::collections::BTreeSet<usize> {
        let mut source_bases = std::collections::BTreeSet::new();
        if !share_all && let Some(source) = source_array {
            visit_data_buffers(&source.to_data(), &mut |buffer| {
                if funded_step::buffer_has_backing(buffer.capacity()) {
                    source_bases.insert(buffer.data_ptr().as_ptr() as usize);
                }
            });
        }
        source_bases
    }

    fn partition_relayout_buffers(
        data: &ArrayData,
        share_all: bool,
        source_bases: &std::collections::BTreeSet<usize>,
    ) -> Result<(Vec<Buffer>, Vec<Buffer>, usize, usize)> {
        let mut shared_bufs = Vec::new();
        let mut new_bufs = Vec::new();
        let mut new_allocs: std::collections::BTreeMap<usize, usize> = std::collections::BTreeMap::new();
        let mut buffers = 0usize;
        visit_data_buffers(data, &mut |buffer| {
            if !funded_step::buffer_has_backing(buffer.capacity()) {
                return;
            }
            let base = buffer.data_ptr().as_ptr() as usize;
            if funded_step::relayout_buffer_shared(share_all, source_bases.contains(&base)) {
                shared_bufs.push(buffer.clone());
            } else {
                new_bufs.push(buffer.clone());
                let entry = new_allocs.entry(base).or_insert(0);
                *entry = funded_step::relayout_max_capacity(*entry, buffer.capacity());
            }
            buffers = funded_step::next_buffer_count(buffers);
        });
        let new_buffer_bytes = new_allocs
            .into_values()
            .try_fold(0usize, funded_step::add_new_capacity)
            .ok_or_else(builder_overflow)?;
        Ok((shared_bufs, new_bufs, new_buffer_bytes, buffers))
    }

    fn relayout_grant(buffers: Vec<Buffer>, grant: Arc<MemoryReservation>) -> (Option<Arc<FundedAllocation>>, Option<Arc<MemoryReservation>>) {
        if buffers.is_empty() {
            (None, Some(grant))
        } else {
            (Some(FundedAllocation::adopt_group(buffers, grant, None)), None)
        }
    }

    fn finish_relayout_column(
        data: ArrayData,
        shared_bufs: Vec<Buffer>,
        new_bufs: Vec<Buffer>,
        grant: Arc<MemoryReservation>,
        source_owners: &[Arc<FundedAllocation>],
        source_reservation: Option<&Arc<MemoryReservation>>,
        share_all: bool,
        source_bases: &std::collections::BTreeSet<usize>,
    ) -> Result<(Self, Option<Arc<MemoryReservation>>)> {
        let (new_owner, residual) = Self::relayout_grant(new_bufs, grant);
        let shared_owner = if funded_step::relayout_needs_shared_owner(shared_bufs.is_empty(), source_owners.is_empty()) {
            source_reservation.map(|res| FundedAllocation::adopt_group(shared_bufs, Arc::clone(res), None))
        } else {
            None
        };
        let wrapped = wrap_relayout(data, share_all, source_bases, shared_owner.as_ref(), new_owner.as_ref())?;
        let mut owners = Vec::new();
        if funded_step::relayout_keep_source_owners(source_owners.is_empty(), share_all, source_bases.is_empty()) {
            owners.extend(source_owners.iter().cloned());
        }
        owners.extend(shared_owner);
        owners.extend(new_owner);
        Ok((Self::from_parts(make_array(wrapped), owners), residual))
    }

    fn settle_relayout_grant(
        grant: &mut Arc<MemoryReservation>, descriptors: usize, new_buffer_bytes: usize, buffers: usize,
    ) -> Result<()> {
        let settled_bytes = charge_step::settled(descriptors, new_buffer_bytes, buffers).ok_or_else(builder_overflow)?;
        let lease = Arc::get_mut(grant).ok_or_else(|| {
            Anomaly::from_code(crate::errors::SHARED_ALLOCATION_RESERVATION, "Result column construction grant escaped")
        })?;
        lease.settle_to(settled_bytes)
    }

    /// Every slice keeps its own immutable view and the same charge. Count backed buffers for the descriptor grant,
    /// without building a second collection of those views in the owner.
    fn admit_shared_relayout(
        array: ArrayRef, data: ArrayData, grant: &mut Arc<MemoryReservation>, source: &Arc<MemoryReservation>, descriptors: usize,
    ) -> Result<Self> {
        let mut buffers = 0;
        visit_data_buffers(&data, &mut |buffer| {
            if funded_step::buffer_has_backing(buffer.capacity()) {
                buffers = funded_step::next_buffer_count(buffers);
            }
        });
        Self::settle_relayout_grant(grant, descriptors, 0, buffers)?;
        if buffers == 0 { return Ok(Self { array, owners: empty_owners() }); }
        let owner = FundedAllocation::adopt_reservation(Arc::clone(source), None);
        let array = if array.data_type().is_primitive() || matches!(array.data_type(), DataType::Boolean | DataType::FixedSizeBinary(_)) {
            rewrap_array_with_owner(&array, &owner)?
        } else {
            make_array(rewrap_array_data(data, &mut |_| Some(&owner))?)
        };
        Ok(Self { array, owners: Arc::from([owner]) })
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
        let data = array.to_data();
        let descriptors = funded_step::relayout_descriptors_bytes(
            array.get_array_memory_size(),
            array.get_buffer_memory_size(),
        );
        if share_all && source_owners.is_empty() && let Some(source) = source_reservation {
            let column = Self::admit_shared_relayout(array, data, &mut grant, source, descriptors)?;
            return Ok((column, Some(grant)));
        }
        let source_bases = Self::collect_relayout_source_bases(source_array, share_all);
        let (shared_bufs, new_bufs, new_buffer_bytes, buffers) =
            Self::partition_relayout_buffers(&data, share_all, &source_bases)?;
        Self::settle_relayout_grant(&mut grant, descriptors, new_buffer_bytes, buffers)?;
        if !funded_step::relayout_has_any_buffers(shared_bufs.is_empty(), new_bufs.is_empty()) {
            return Ok((Self { array, owners: Arc::from([]) }, Some(grant)));
        }
        drop(array);
        Self::finish_relayout_column(data, shared_bufs, new_bufs, grant, source_owners, source_reservation, share_all, &source_bases)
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
        match funded_step::sole_owner_kind(self.owners.len()) {
            funded_step::SoleOwnerKind::Sole => self.owners.first().and_then(|owner| owner.adopted_reservation()),
            funded_step::SoleOwnerKind::Empty | funded_step::SoleOwnerKind::Multiple => None,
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
        if !funded_step::schema_width_matches(schema.fields().len(), columns.len()) {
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

    /// Admits a raw [`RecordBatch`] by charging the memory its columns keep to `budget` ([`kept_bytes`]).
    pub fn admit_raw(batch: RecordBatch, budget: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = budget.reserve(kept_bytes(batch.columns())?)?;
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

    /// Admits a transport- or FFI-decoded [`RecordBatch`] whose backing bytes were reserved in `reservation`.
    pub fn admit_transport(
        batch: RecordBatch,
        reservation: Arc<MemoryReservation>,
        custody: Option<Arc<dyn FundedCustody>>,
    ) -> Result<Self> {
        let schema = batch.schema();
        let row_count = batch.num_rows();
        let mut backed_count = 0usize;
        let mut col_backed = Vec::with_capacity(batch.num_columns());
        for array in batch.columns() {
            let has = array_has_backing(array.as_ref());
            if has { backed_count += 1; }
            col_backed.push(has);
        }
        let empty = empty_owners();
        if !funded_step::transport_has_backing(0, backed_count) {
            let columns = batch.columns().iter().map(|array| FundedColumn {
                array: Arc::clone(array),
                owners: Arc::clone(&empty),
            }).collect();
            return Self::from_columns(schema, columns, row_count);
        }
        let owner = FundedAllocation::adopt_reservation(reservation, custody);
        let shared_owners: Arc<[Arc<FundedAllocation>]> = Arc::from([Arc::clone(&owner)]);
        let mut columns = Vec::with_capacity(batch.num_columns());
        for (array, has_backing) in batch.columns().iter().zip(col_backed) {
            if has_backing {
                let wrapped = rewrap_array_with_owner(array, &owner)?;
                columns.push(FundedColumn { array: wrapped, owners: Arc::clone(&shared_owners) });
            } else {
                columns.push(FundedColumn { array: Arc::clone(array), owners: Arc::clone(&empty) });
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
        // The record batch holds the arrays of the columns, so each is sliced once.
        let record_batch = self.record_batch.slice(offset, length);
        let columns = self.columns.iter().zip(record_batch.columns())
            .map(|(column, array)| FundedColumn { array: Arc::clone(array), owners: Arc::clone(&column.owners) })
            .collect();
        Ok(Self {
            schema: Arc::clone(&self.schema),
            columns,
            record_batch,
            schema_reservation: self.schema_reservation.clone(),
        })
    }

    pub fn with_appended_column(&self, field: Field, column: FundedColumn) -> Result<Self> {
        self.with_inserted_column(self.num_columns(), field, column)
    }

    pub fn with_inserted_column(&self, index: usize, field: Field, column: FundedColumn) -> Result<Self> {
        if !funded_step::insert_column_valid(index, self.num_columns(), column.len(), self.num_rows()) {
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
        if !funded_step::replace_column_valid(index, self.num_columns(), column.len(), self.num_rows()) {
            return Err(Anomaly::from_code(crate::errors::BATCH_COLUMN, "Replacement column is outside batch bounds or row count"));
        }
        let mut columns = self.columns.clone();
        if let Some(slot) = columns.get_mut(index) { *slot = column; }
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
}

fn view_buffers_covered(view: &ArrayData, mut includes: impl FnMut(&Buffer) -> bool) -> bool {
    let mut covered = true;
    visit_data_buffers(view, &mut |buffer| {
        if covered && funded_step::buffer_has_backing(buffer.capacity()) { covered = includes(buffer); }
    });
    covered
}

fn wrap_relayout(
    data: ArrayData, share_all: bool, bases: &std::collections::BTreeSet<usize>,
    shared: Option<&Arc<FundedAllocation>>, new: Option<&Arc<FundedAllocation>>,
) -> Result<ArrayData> {
    let mut missing = false;
    let wrapped = rewrap_array_data(data, &mut |buffer| {
        let base = buffer.data_ptr().as_ptr() as usize;
        let inherits = funded_step::relayout_buffer_shared(share_all, bases.contains(&base));
        missing |= funded_step::missing_relayout_owner(inherits, new.is_some());
        if inherits { shared } else { new }
    })?;
    if missing {
        return Err(Anomaly::from_code(crate::errors::SHARED_ALLOCATION_RESERVATION, "New relayout buffer has no allocation owner"));
    }
    Ok(wrapped)
}

fn direct_buffers(data: &ArrayData) -> impl Iterator<Item = &Buffer> {
    data.buffers().iter().chain(data.nulls().map(|nulls| nulls.buffer()))
}

fn covers_buffer(source: &ArrayData, view: &Buffer) -> bool {
    let includes = |buffer: &Buffer| {
        view.data_ptr() == buffer.data_ptr()
            && charge_step::covers(buffer.ptr_offset(), buffer.len(), view.ptr_offset(), view.len())
    };
    direct_buffers(source).any(includes)
        || source.child_data().iter().any(|child| covers_buffer(child, view))
}

/// The memory that `arrays` keep: their descriptors and each allocation once. The columns of a decoded IPC message are
/// slices of its one body, and each of them reports the capacity of that whole body.
fn kept_bytes(arrays: &[ArrayRef]) -> Result<usize> {
    let mut descriptors = 0usize;
    let mut allocations: std::collections::BTreeMap<usize, usize> = std::collections::BTreeMap::new();
    for array in arrays {
        let own = funded_step::relayout_descriptors_bytes(array.get_array_memory_size(), array.get_buffer_memory_size());
        descriptors = funded_step::add_new_capacity(descriptors, own).ok_or_else(builder_overflow)?;
        visit_data_buffers(&array.to_data(), &mut |buffer| {
            if funded_step::buffer_has_backing(buffer.capacity()) {
                let held = allocations.entry(buffer.data_ptr().as_ptr() as usize).or_insert(0);
                *held = funded_step::relayout_max_capacity(*held, buffer.capacity());
            }
        });
    }
    allocations.into_values().try_fold(descriptors, funded_step::add_new_capacity).ok_or_else(builder_overflow)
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
    direct_buffers(data).any(|buffer| funded_step::buffer_has_backing(buffer.capacity()))
        || data.child_data().iter().any(data_has_nonempty_buffer)
}

fn wrap_buffer<'a>(buffer: &Buffer, owner_for: &mut impl FnMut(&Buffer) -> Option<&'a Arc<FundedAllocation>>) -> Buffer {
    if !funded_step::buffer_has_backing(buffer.capacity()) {
        return buffer.clone();
    }
    owner_for(buffer).map_or_else(|| buffer.clone(), |owner| FundedAllocation::wrap_slice(owner, buffer))
}

#[inline]
fn wrap_slice_if_backed(owner: &Arc<FundedAllocation>, buffer: &Buffer) -> Buffer {
    if !funded_step::buffer_has_backing(buffer.capacity()) {
        return buffer.clone();
    }
    FundedAllocation::wrap_slice(owner, buffer)
}

#[inline]
fn wrap_nulls_with_owner(nulls: Option<&NullBuffer>, owner: &Arc<FundedAllocation>) -> Option<NullBuffer> {
    nulls.map(|nulls| {
        let buffer = wrap_slice_if_backed(owner, nulls.buffer());
        NullBuffer::new(BooleanBuffer::new(buffer, nulls.offset(), nulls.len()))
    })
}

#[inline]
fn nulls_have_backing(nulls: Option<&NullBuffer>) -> bool {
    nulls.is_some_and(|n| funded_step::buffer_has_backing(n.buffer().capacity()))
}

fn primitive_has_backing<T: ArrowPrimitiveType>(array: &dyn Array) -> bool {
    let Some(arr) = array.as_any().downcast_ref::<PrimitiveArray<T>>() else {
        return data_has_nonempty_buffer(&array.to_data());
    };
    funded_step::buffer_has_backing(arr.values().inner().capacity()) || nulls_have_backing(arr.nulls())
}

fn array_has_backing(array: &dyn Array) -> bool {
    use arrow_schema::{IntervalUnit, TimeUnit};
    match array.data_type() {
        DataType::Null => false,
        DataType::Boolean => array.as_any().downcast_ref::<BooleanArray>().map_or_else(
            || data_has_nonempty_buffer(&array.to_data()),
            |arr| funded_step::buffer_has_backing(arr.values().inner().capacity()) || nulls_have_backing(arr.nulls()),
        ),
        DataType::Int8 => primitive_has_backing::<Int8Type>(array),
        DataType::Int16 => primitive_has_backing::<Int16Type>(array),
        DataType::Int32 => primitive_has_backing::<Int32Type>(array),
        DataType::Int64 => primitive_has_backing::<Int64Type>(array),
        DataType::UInt8 => primitive_has_backing::<UInt8Type>(array),
        DataType::UInt16 => primitive_has_backing::<UInt16Type>(array),
        DataType::UInt32 => primitive_has_backing::<UInt32Type>(array),
        DataType::UInt64 => primitive_has_backing::<UInt64Type>(array),
        DataType::Float16 => primitive_has_backing::<Float16Type>(array),
        DataType::Float32 => primitive_has_backing::<Float32Type>(array),
        DataType::Float64 => primitive_has_backing::<Float64Type>(array),
        DataType::Timestamp(TimeUnit::Second, _) => primitive_has_backing::<TimestampSecondType>(array),
        DataType::Timestamp(TimeUnit::Millisecond, _) => primitive_has_backing::<TimestampMillisecondType>(array),
        DataType::Timestamp(TimeUnit::Microsecond, _) => primitive_has_backing::<TimestampMicrosecondType>(array),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => primitive_has_backing::<TimestampNanosecondType>(array),
        DataType::Date32 => primitive_has_backing::<Date32Type>(array),
        DataType::Date64 => primitive_has_backing::<Date64Type>(array),
        DataType::Time32(TimeUnit::Second) => primitive_has_backing::<Time32SecondType>(array),
        DataType::Time32(TimeUnit::Millisecond) => primitive_has_backing::<Time32MillisecondType>(array),
        DataType::Time64(TimeUnit::Microsecond) => primitive_has_backing::<Time64MicrosecondType>(array),
        DataType::Time64(TimeUnit::Nanosecond) => primitive_has_backing::<Time64NanosecondType>(array),
        DataType::Duration(TimeUnit::Second) => primitive_has_backing::<DurationSecondType>(array),
        DataType::Duration(TimeUnit::Millisecond) => primitive_has_backing::<DurationMillisecondType>(array),
        DataType::Duration(TimeUnit::Microsecond) => primitive_has_backing::<DurationMicrosecondType>(array),
        DataType::Duration(TimeUnit::Nanosecond) => primitive_has_backing::<DurationNanosecondType>(array),
        DataType::Decimal128(_, _) => primitive_has_backing::<Decimal128Type>(array),
        DataType::Decimal256(_, _) => primitive_has_backing::<Decimal256Type>(array),
        DataType::FixedSizeBinary(_) => array.as_any().downcast_ref::<FixedSizeBinaryArray>().map_or_else(
            || data_has_nonempty_buffer(&array.to_data()),
            |arr| funded_step::buffer_has_backing(arr.values().capacity()) || nulls_have_backing(arr.nulls()),
        ),
        DataType::Utf8 => array.as_any().downcast_ref::<StringArray>().map_or_else(
            || data_has_nonempty_buffer(&array.to_data()),
            |arr| {
                funded_step::buffer_has_backing(arr.offsets().inner().inner().capacity())
                    || funded_step::buffer_has_backing(arr.values().capacity())
                    || nulls_have_backing(arr.nulls())
            },
        ),
        DataType::LargeUtf8 => array.as_any().downcast_ref::<LargeStringArray>().map_or_else(
            || data_has_nonempty_buffer(&array.to_data()),
            |arr| {
                funded_step::buffer_has_backing(arr.offsets().inner().inner().capacity())
                    || funded_step::buffer_has_backing(arr.values().capacity())
                    || nulls_have_backing(arr.nulls())
            },
        ),
        DataType::Binary => array.as_any().downcast_ref::<BinaryArray>().map_or_else(
            || data_has_nonempty_buffer(&array.to_data()),
            |arr| {
                funded_step::buffer_has_backing(arr.offsets().inner().inner().capacity())
                    || funded_step::buffer_has_backing(arr.values().capacity())
                    || nulls_have_backing(arr.nulls())
            },
        ),
        DataType::LargeBinary => array.as_any().downcast_ref::<LargeBinaryArray>().map_or_else(
            || data_has_nonempty_buffer(&array.to_data()),
            |arr| {
                funded_step::buffer_has_backing(arr.offsets().inner().inner().capacity())
                    || funded_step::buffer_has_backing(arr.values().capacity())
                    || nulls_have_backing(arr.nulls())
            },
        ),
        DataType::Struct(_) => array.as_any().downcast_ref::<StructArray>().map_or_else(
            || data_has_nonempty_buffer(&array.to_data()),
            |arr| nulls_have_backing(arr.nulls()) || arr.columns().iter().any(|c| array_has_backing(c.as_ref())),
        ),
        DataType::Union(_, _) => array.as_any().downcast_ref::<UnionArray>().map_or_else(
            || data_has_nonempty_buffer(&array.to_data()),
            |arr| {
                funded_step::buffer_has_backing(arr.type_ids().inner().capacity())
                    || arr.offsets().is_some_and(|o| funded_step::buffer_has_backing(o.inner().capacity()))
                    || matches!(arr.data_type(), DataType::Union(fields, _)
                        if fields.iter().any(|(tid, _)| array_has_backing(arr.child(tid).as_ref())))
            },
        ),
        DataType::Interval(IntervalUnit::YearMonth | IntervalUnit::DayTime | IntervalUnit::MonthDayNano) | _ => {
            data_has_nonempty_buffer(&array.to_data())
        }
    }
}

fn rewrap_binary<O: arrow_array::OffsetSizeTrait>(
    array: &ArrayRef,
    owner: &Arc<FundedAllocation>,
) -> Result<ArrayRef> {
    let Some(arr) = array.as_any().downcast_ref::<arrow_array::GenericBinaryArray<O>>() else {
        return rewrap_array_data(array.to_data(), &mut |_| Some(owner)).map(make_array);
    };
    let wrapped_offs = wrap_slice_if_backed(owner, arr.offsets().inner().inner());
    let offsets = OffsetBuffer::new(ScalarBuffer::<O>::new(wrapped_offs, 0, arr.offsets().len()));
    let values = wrap_slice_if_backed(owner, arr.values());
    let nulls = wrap_nulls_with_owner(arr.nulls(), owner);
    Ok(Arc::new(arrow_array::GenericBinaryArray::<O>::try_new(offsets, values, nulls).map_err(super::arrow_error)?))
}

fn rewrap_utf8<O: arrow_array::OffsetSizeTrait>(
    array: &ArrayRef,
    owner: &Arc<FundedAllocation>,
) -> Result<ArrayRef> {
    let Some(arr) = array.as_any().downcast_ref::<arrow_array::GenericStringArray<O>>() else {
        return rewrap_array_data(array.to_data(), &mut |_| Some(owner)).map(make_array);
    };
    let wrapped_offs = wrap_slice_if_backed(owner, arr.offsets().inner().inner());
    let offsets = OffsetBuffer::new(ScalarBuffer::<O>::new(wrapped_offs, 0, arr.offsets().len()));
    let values = wrap_slice_if_backed(owner, arr.values());
    let nulls = wrap_nulls_with_owner(arr.nulls(), owner);
    Ok(Arc::new(arrow_array::GenericStringArray::<O>::try_new(offsets, values, nulls).map_err(super::arrow_error)?))
}

fn rewrap_primitive<T: ArrowPrimitiveType>(
    array: &ArrayRef,
    owner: &Arc<FundedAllocation>,
) -> Result<ArrayRef> {
    let Some(arr) = array.as_any().downcast_ref::<PrimitiveArray<T>>() else {
        return rewrap_array_data(array.to_data(), &mut |_| Some(owner)).map(make_array);
    };
    let wrapped_buf = wrap_slice_if_backed(owner, arr.values().inner());
    let scalar = ScalarBuffer::<T::Native>::new(wrapped_buf, 0, arr.values().len());
    let nulls = wrap_nulls_with_owner(arr.nulls(), owner);
    let rebuilt = PrimitiveArray::<T>::new(scalar, nulls).with_data_type(arr.data_type().clone());
    Ok(Arc::new(rebuilt))
}

/// Rewraps an Arrow [`ArrayRef`] under one [`FundedAllocation`] owner, using typed O(1)
/// constructors for primitive, fixed-binary, boolean, struct, and union arrays so warm page
/// admission avoids `ArrayData::from` + `ArrayDataBuilder::build` O(N) revalidation overhead.
fn rewrap_array_with_owner(
    array: &ArrayRef,
    owner: &Arc<FundedAllocation>,
) -> Result<ArrayRef> {
    use arrow_schema::TimeUnit;
    if !array_has_backing(array.as_ref()) {
        return Ok(Arc::clone(array));
    }
    match array.data_type() {
        DataType::Null => Ok(Arc::clone(array)),
        DataType::Boolean => {
            let Some(arr) = array.as_any().downcast_ref::<BooleanArray>() else {
                return rewrap_array_data(array.to_data(), &mut |_| Some(owner)).map(make_array);
            };
            let wrapped = wrap_slice_if_backed(owner, arr.values().inner());
            let values = BooleanBuffer::new(wrapped, arr.values().offset(), arr.values().len());
            let nulls = wrap_nulls_with_owner(arr.nulls(), owner);
            Ok(Arc::new(BooleanArray::new(values, nulls)))
        }
        DataType::Int8 => rewrap_primitive::<Int8Type>(array, owner),
        DataType::Int16 => rewrap_primitive::<Int16Type>(array, owner),
        DataType::Int32 => rewrap_primitive::<Int32Type>(array, owner),
        DataType::Int64 => rewrap_primitive::<Int64Type>(array, owner),
        DataType::UInt8 => rewrap_primitive::<UInt8Type>(array, owner),
        DataType::UInt16 => rewrap_primitive::<UInt16Type>(array, owner),
        DataType::UInt32 => rewrap_primitive::<UInt32Type>(array, owner),
        DataType::UInt64 => rewrap_primitive::<UInt64Type>(array, owner),
        DataType::Float16 => rewrap_primitive::<Float16Type>(array, owner),
        DataType::Float32 => rewrap_primitive::<Float32Type>(array, owner),
        DataType::Float64 => rewrap_primitive::<Float64Type>(array, owner),
        DataType::Timestamp(TimeUnit::Second, _) => rewrap_primitive::<TimestampSecondType>(array, owner),
        DataType::Timestamp(TimeUnit::Millisecond, _) => rewrap_primitive::<TimestampMillisecondType>(array, owner),
        DataType::Timestamp(TimeUnit::Microsecond, _) => rewrap_primitive::<TimestampMicrosecondType>(array, owner),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => rewrap_primitive::<TimestampNanosecondType>(array, owner),
        DataType::Date32 => rewrap_primitive::<Date32Type>(array, owner),
        DataType::Date64 => rewrap_primitive::<Date64Type>(array, owner),
        DataType::Time32(TimeUnit::Second) => rewrap_primitive::<Time32SecondType>(array, owner),
        DataType::Time32(TimeUnit::Millisecond) => rewrap_primitive::<Time32MillisecondType>(array, owner),
        DataType::Time64(TimeUnit::Microsecond) => rewrap_primitive::<Time64MicrosecondType>(array, owner),
        DataType::Time64(TimeUnit::Nanosecond) => rewrap_primitive::<Time64NanosecondType>(array, owner),
        DataType::Duration(TimeUnit::Second) => rewrap_primitive::<DurationSecondType>(array, owner),
        DataType::Duration(TimeUnit::Millisecond) => rewrap_primitive::<DurationMillisecondType>(array, owner),
        DataType::Duration(TimeUnit::Microsecond) => rewrap_primitive::<DurationMicrosecondType>(array, owner),
        DataType::Duration(TimeUnit::Nanosecond) => rewrap_primitive::<DurationNanosecondType>(array, owner),
        DataType::Decimal128(_, _) => rewrap_primitive::<Decimal128Type>(array, owner),
        DataType::Decimal256(_, _) => rewrap_primitive::<Decimal256Type>(array, owner),
        DataType::Binary => rewrap_binary::<i32>(array, owner),
        DataType::LargeBinary => rewrap_binary::<i64>(array, owner),
        DataType::Utf8 => rewrap_utf8::<i32>(array, owner),
        DataType::LargeUtf8 => rewrap_utf8::<i64>(array, owner),
        DataType::FixedSizeBinary(size) => {
            let Some(arr) = array.as_any().downcast_ref::<FixedSizeBinaryArray>() else {
                return rewrap_array_data(array.to_data(), &mut |_| Some(owner)).map(make_array);
            };
            let width = usize::try_from(*size).map_err(|_| builder_overflow())?;
            let byte_offset = arr.offset().checked_mul(width).ok_or_else(builder_overflow)?;
            let byte_len = arr.len().checked_mul(width).ok_or_else(builder_overflow)?;
            let raw = if byte_offset == 0 && arr.values().len() == byte_len {
                arr.values().clone()
            } else {
                arr.values().slice_with_length(byte_offset, byte_len)
            };
            let wrapped = wrap_slice_if_backed(owner, &raw);
            let nulls = wrap_nulls_with_owner(arr.nulls(), owner);
            Ok(Arc::new(FixedSizeBinaryArray::try_new(*size, wrapped, nulls).map_err(super::arrow_error)?))
        }
        DataType::Struct(fields) => {
            let Some(arr) = array.as_any().downcast_ref::<StructArray>() else {
                return rewrap_array_data(array.to_data(), &mut |_| Some(owner)).map(make_array);
            };
            if arr.columns().is_empty() {
                return rewrap_array_data(array.to_data(), &mut |_| Some(owner)).map(make_array);
            }
            let children = arr.columns().iter()
                .map(|child| rewrap_array_with_owner(child, owner))
                .collect::<Result<Vec<_>>>()?;
            let nulls = wrap_nulls_with_owner(arr.nulls(), owner);
            Ok(Arc::new(StructArray::try_new(fields.clone(), children, nulls).map_err(super::arrow_error)?))
        }
        DataType::Union(fields, _) => {
            let Some(arr) = array.as_any().downcast_ref::<UnionArray>() else {
                return rewrap_array_data(array.to_data(), &mut |_| Some(owner)).map(make_array);
            };
            let type_ids_buf = wrap_slice_if_backed(owner, arr.type_ids().inner());
            let type_ids = ScalarBuffer::new(type_ids_buf, 0, arr.type_ids().len());
            let offsets = arr.offsets().map(|o| {
                let buf = wrap_slice_if_backed(owner, o.inner());
                ScalarBuffer::new(buf, 0, o.len())
            });
            let children = fields.iter()
                .map(|(tid, _)| rewrap_array_with_owner(arr.child(tid), owner))
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(UnionArray::try_new(fields.clone(), type_ids, offsets, children).map_err(super::arrow_error)?))
        }
        _ => rewrap_array_data(array.to_data(), &mut |_| Some(owner)).map(make_array),
    }
}

pub(crate) fn rewrap_array_data<'a>(
    data: ArrayData,
    owner_for: &mut impl FnMut(&Buffer) -> Option<&'a Arc<FundedAllocation>>,
) -> Result<ArrayData> {
    if !data_has_nonempty_buffer(&data) {
        return Ok(data);
    }
    let mut wrap = |buffer: &Buffer| wrap_buffer(buffer, owner_for);
    let buffers = data.buffers().iter().map(&mut wrap).collect::<Vec<_>>();
    let nulls = data.nulls().map(|nulls| {
        let buffer = wrap(nulls.buffer());
        NullBuffer::new(BooleanBuffer::new(buffer, nulls.offset(), nulls.len()))
    });
    let children = data.child_data().iter()
        .map(|child| rewrap_array_data(child.clone(), owner_for))
        .collect::<Result<Vec<_>>>()?;
    data.into_builder()
        .buffers(buffers)
        .child_data(children)
        .nulls(nulls)
        .build()
        .map_err(super::arrow_error)
}

/// Refuses a slice of `length` rows from `offset` that does not lie inside `total` rows
/// ([`rtdb_storage_encoding::slice_bound::within`]).
pub(crate) fn check_slice(offset: usize, length: usize, total: usize) -> Result<()> {
    if rtdb_storage_encoding::slice_bound::within(offset, length, total) {
        Ok(())
    } else {
        Err(Anomaly::from_code(crate::errors::SLICE_BOUNDS, "Slice exceeds retained batch length"))
    }
}

pub(crate) fn builder_overflow() -> Anomaly {
    Anomaly::from_code(rtdb_budget::errors::RTDB_ALLOCATION_OVERFLOW, "Arrow builder offset or size exceeds limit")
}

#[cfg(test)]
mod adopted_slice_tests {
    use super::*;
    use arrow_array::Int32Array;

    #[test]
    fn retained_bytes_count_shared_owners_once_across_the_inline_limit() {
        let budget = MemoryBudget::new(1024);
        let owners: Vec<_> = (1..=18).map(|size| {
            FundedAllocation::adopt_group(Vec::new(), budget.reserve(size).unwrap(), None)
        }).collect();
        assert_eq!(retained_bytes_of(owners.iter().take(16).cycle().take(32)), 136);
        assert_eq!(retained_bytes_of(owners.iter().chain(owners.iter().rev())), 171);
        assert_eq!(retained_bytes_of(owners.iter().flat_map(|owner| [owner, owner])), 171);
    }

    #[test]
    fn rewrapping_a_sliced_list_preserves_offsets_and_nullable_children() {
        let input = ListArray::from_iter_primitive::<arrow_array::types::Int32Type, _, _>([
            Some(vec![Some(1)]),
            None,
            Some(vec![None, Some(3)]),
        ]);
        let data = input.to_data().slice(1, 2);
        let budget = MemoryBudget::new(1024);
        let owner = FundedAllocation::adopt_group(
            data.buffers().to_vec(), budget.reserve(1024).unwrap(), None,
        );
        let wrapped = rewrap_array_data(data.clone(), &mut |_| Some(&owner)).unwrap();
        assert_eq!(wrapped.offset(), data.offset());
        assert_eq!(wrapped, data);
        assert!(wrapped.buffers()[0].ptr_eq(&data.buffers()[0]));
        let child = &wrapped.child_data()[0];
        assert!(child.buffers()[0].ptr_eq(&data.child_data()[0].buffers()[0]));
        let validity = child.nulls().unwrap().clone();
        drop((wrapped, data, input, owner));
        assert!(validity.is_null(1));
        assert_eq!(budget.used_bytes(), 1024);
        drop(validity);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn a_slice_retains_its_bytes_even_when_the_charge_owner_holds_another_view() {
        let budget = MemoryBudget::new(8);
        let owner = FundedAllocation::adopt_group(
            vec![Buffer::from_vec(vec![0u8; 4])], budget.reserve(8).unwrap(), None,
        );
        let view = Buffer::from_vec(vec![1u8, 2, 3, 4]).slice_with_length(1, 2);
        let wrapped = FundedAllocation::wrap_slice(&owner, &view);
        assert!(wrapped.ptr_eq(&view));
        assert_eq!(view.strong_count(), 2);
        drop((owner, view));
        assert_eq!(budget.used_bytes(), 8);
        assert_eq!(wrapped.as_slice(), &[2, 3]);
        drop(wrapped);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn a_sliced_validity_bitmap_alone_keeps_the_charge_live() {
        let budget = MemoryBudget::new(1024);
        let input = Int32Array::from(vec![Some(1), None, Some(3)]).slice(1, 2);
        let data = input.to_data();
        let owner = FundedAllocation::adopt_group(
            vec![data.buffers()[0].clone()], budget.reserve(1024).unwrap(), None,
        );
        let wrapped = rewrap_array_data(data, &mut |_| Some(&owner)).unwrap();
        let nulls = wrapped.nulls().unwrap().clone();
        assert!(nulls.buffer().ptr_eq(input.nulls().unwrap().buffer()));
        drop((wrapped, input, owner));
        assert!(nulls.is_null(0));
        assert!(nulls.is_valid(1));
        assert_eq!(budget.used_bytes(), 1024);
        drop(nulls);
        assert_eq!(budget.used_bytes(), 0);
    }
}

#[cfg(test)]
mod aligned_block_tests {
    use super::AlignedBlock64;

    #[test]
    fn a_prefix_can_consume_the_entire_borrow() {
        assert!(AlignedBlock64::prefix_mut(&mut [], 0).is_empty());
        let mut blocks = [AlignedBlock64([0; 64]); 2];
        AlignedBlock64::prefix_mut(&mut blocks[..1], 64).fill(7);
        assert_eq!(blocks[0].0, [7; 64]);
        assert_eq!(blocks[1].0, [0; 64]);
    }

    #[test]
    fn a_partial_final_block_exposes_only_the_requested_bytes() {
        let mut blocks = [AlignedBlock64([0; 64]); 2];
        AlignedBlock64::prefix_mut(&mut blocks, 65).fill(7);
        assert_eq!(blocks[0].0, [7; 64]);
        assert_eq!(blocks[1].0[0], 7);
        assert_eq!(&blocks[1].0[1..], &[0; 63]);
    }

    #[test]
    #[should_panic]
    fn a_prefix_cannot_extend_past_the_borrowed_blocks() {
        let mut blocks = [AlignedBlock64([0; 64]); 2];
        let _ = AlignedBlock64::prefix_mut(&mut blocks[..1], 65);
    }
}

#[cfg(test)]
mod shared_allocation_tests {
    use super::*;
    use arrow_array::Int64Array;

    fn int64s(buffer: &Buffer, offset: usize) -> ArrayRef {
        Arc::new(Int64Array::new(ScalarBuffer::new(buffer.clone(), offset, 4), None))
    }

    /// As the columns of a decoded IPC message, which are slices of its body.
    #[test]
    fn a_raw_batch_pays_once_for_the_allocation_that_its_columns_share() {
        let body = Buffer::from_vec(vec![7i64; 1024]);
        let columns: Vec<_> = (0..8).map(|column| int64s(&body, column * 4)).collect();
        let descriptors: usize = columns.iter().map(|c| c.get_array_memory_size() - c.get_buffer_memory_size()).sum();
        let fields: Vec<_> = (0..8).map(|column| Field::new(format!("c{column}"), DataType::Int64, false)).collect();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        assert!(batch.get_array_memory_size() >= 8 * body.capacity());

        let budget = MemoryBudget::new(body.capacity() + descriptors);
        let funded = FundedBatch::admit_raw(batch.clone(), &budget).unwrap();
        assert_eq!(funded.retained_bytes(), body.capacity() + descriptors);

        let slice = funded.slice(1, 2).unwrap();
        assert_eq!(slice.as_record_batch(), &batch.slice(1, 2));
        assert!(slice.columns().iter().zip(slice.as_record_batch().columns()).all(|(column, array)| Arc::ptr_eq(column.array(), array)));
        assert_eq!(slice.retained_bytes(), funded.retained_bytes(), "a slice keeps the owners of its columns");
        assert!(funded.slice(3, 2).is_err());
        assert!(FundedBatch::admit_raw(batch, &MemoryBudget::new(body.capacity() + descriptors - 1)).is_err());
    }

    #[test]
    fn raw_columns_with_their_own_allocations_pay_for_each() {
        let columns = [int64s(&Buffer::from_vec(vec![1i64; 4]), 0), int64s(&Buffer::from_vec(vec![2i64; 4]), 0)];
        let each: usize = columns.iter().map(|column| column.get_array_memory_size()).sum();
        assert_eq!(kept_bytes(&columns).unwrap(), each);
    }

    #[test]
    fn typed_transport_rewrap_preserves_sliced_primitives_fixed_binary_struct_and_dense_union() {
        use arrow_array::{Int64Array, TimestampMicrosecondArray};
        use arrow_schema::{TimeUnit, UnionMode};

        let budget = MemoryBudget::new(1 << 20);
        let ints = Int64Array::from(vec![Some(10), None, Some(30), Some(40)]).slice(1, 3);
        let ts = TimestampMicrosecondArray::from(vec![100, 200, 300, 400])
            .with_timezone("UTC")
            .slice(1, 3);
        let iids = FixedSizeBinaryArray::try_from_iter(
            [[1u8; 16], [2u8; 16], [3u8; 16], [4u8; 16]].into_iter(),
        ).unwrap().slice(1, 3);
        let flags = BooleanArray::from(vec![Some(true), Some(false), None, Some(true)]).slice(1, 3);
        let put_fields = Fields::from(vec![
            Arc::new(Field::new("id", DataType::Int64, true)),
            Arc::new(Field::new("flag", DataType::Boolean, true)),
        ]);
        let put_struct: ArrayRef = Arc::new(StructArray::try_new(
            put_fields.clone(),
            vec![Arc::new(ints.clone()), Arc::new(flags.clone())],
            None,
        ).unwrap());
        let union_fields = UnionFields::try_new(
            vec![0i8, 1i8],
            vec![
                Field::new("put", DataType::Struct(put_fields), false),
                Field::new("del", DataType::Null, true),
            ],
        ).unwrap();
        let op = UnionArray::try_new(
            union_fields.clone(),
            ScalarBuffer::from(vec![0i8, 1, 0]),
            Some(ScalarBuffer::from(vec![0i32, 0, 2])),
            vec![put_struct, Arc::new(arrow_array::NullArray::new(1))],
        ).unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("iid", DataType::FixedSizeBinary(16), false),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false),
            Field::new("op", DataType::Union(union_fields, UnionMode::Dense), false),
        ]));
        let raw = RecordBatch::try_new(schema, vec![
            Arc::new(iids.clone()),
            Arc::new(ts.clone()),
            Arc::new(op.clone()),
        ]).unwrap();

        let reservation = budget.reserve(4096).unwrap();
        let funded = FundedBatch::admit_transport(raw.clone(), reservation, None).unwrap();
        assert_eq!(funded.retained_bytes(), 4096);
        assert_eq!(funded.as_record_batch(), &raw);

        // Export one column and drop the batch: reservation stays alive until the column drops.
        let exported = Arc::clone(funded.as_record_batch().column(2));
        drop(funded);
        assert_eq!(budget.used_bytes(), 4096);
        drop(exported);
        assert_eq!(budget.used_bytes(), 0);
    }
}
