use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::panic::RefUnwindSafe;
use std::sync::Arc;

use arrow_array::{
    ArrowPrimitiveType, BooleanArray, DictionaryArray, FixedSizeBinaryArray,
    GenericByteArray, GenericListArray, MapArray, NullArray, OffsetSizeTrait, PrimitiveArray,
    RunArray, StructArray,
    types::{
        ArrowDictionaryKeyType, BinaryType, ByteArrayType, Date32Type, Date64Type,
        Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, DurationMicrosecondType,
        DurationMillisecondType, DurationNanosecondType, DurationSecondType, Float16Type,
        Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
        IntervalDayTimeType, IntervalMonthDayNanoType, IntervalYearMonthType,
        RunEndIndexType, Time32MillisecondType, Time32SecondType,
        Time64MicrosecondType, Time64NanosecondType, TimestampMicrosecondType,
        TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt8Type,
        UInt16Type, UInt32Type, UInt64Type, Utf8Type,
    },
};
use arrow_buffer::{
    ArrowNativeType, BooleanBuffer, Buffer, MutableBuffer, NullBuffer, OffsetBuffer, ScalarBuffer,
};
use arrow_schema::{DataType, FieldRef, Fields, UnionFields};
use rtdb_budget::credit::{
    Credit, FundedVec, try_extend_from_slice, try_funded_vec_with_capacity, try_push, try_reserve,
    try_resize,
};
use rtdb_value::error::{Anomaly, Result};

use crate::{funded::{FundedAllocation, FundedColumn, builder_overflow}, page::Page};

pub use crate::bit_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod builder_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod row_ends;
use bit_run::Filled;

/// Common interface implemented by RTDB-owned funded Arrow column builders.
pub trait FundedColumnBuilder {
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn finish(self) -> Result<FundedColumn>;
}

/// Typed growable buffer backed by `Vec<T, BudgetAlloc>` on a [`Credit`].
/// Every growth step charges via fallible `try_reserve` before allocation, and freezing moves
/// the vector directly into an `Arc<FundedAllocation>` with native alignment for `T`.
pub struct FundedBufferBuilder<T: ArrowNativeType + Send + Sync + RefUnwindSafe + 'static> {
    values: FundedVec<T>,
}

impl<T: ArrowNativeType + Send + Sync + RefUnwindSafe + 'static> FundedBufferBuilder<T> {
    pub fn new(credit: &Credit) -> Self {
        Self {
            values: FundedVec::new_in(credit.allocator()),
        }
    }

    pub fn with_capacity(credit: &Credit, capacity: usize) -> Result<Self> {
        Ok(Self {
            values: try_funded_vec_with_capacity(capacity, credit.allocator())?,
        })
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    pub fn capacity(&self) -> usize {
        self.values.capacity()
    }

    pub fn as_slice(&self) -> &[T] {
        &self.values
    }

    pub fn reserve(&mut self, additional: usize) -> Result<()> {
        try_reserve(&mut self.values, additional)
    }

    pub fn append(&mut self, value: T) -> Result<()> {
        try_push(&mut self.values, value)
    }

    pub fn append_slice(&mut self, slice: &[T]) -> Result<()> {
        try_extend_from_slice(&mut self.values, slice)
    }

    pub fn append_n(&mut self, count: usize, value: T) -> Result<()> {
        let new_len = builder_step::buffer_new_len(self.values.len(), count).ok_or_else(builder_overflow)?;
        try_resize(&mut self.values, new_len, value)
    }

    /// Freezes the accumulated values into an Arrow [`Buffer`] and its sole [`FundedAllocation`] owner.
    pub fn finish(self) -> (Buffer, Option<Arc<FundedAllocation>>) {
        FundedAllocation::from_vec(self.values)
    }

    /// Freezes the accumulated values into a natively aligned [`ScalarBuffer<T>`] and its owner.
    pub fn finish_scalar(self) -> (ScalarBuffer<T>, Option<Arc<FundedAllocation>>) {
        let len = self.values.len();
        let (buffer, owner) = self.finish();
        (ScalarBuffer::new(buffer, 0, len), owner)
    }
}

/// Bit-packed growable bitmap backed by `Vec<u8, BudgetAlloc>` on a [`Credit`].
/// Serves both boolean value buffers and Arrow null validity bitmaps.
pub struct FundedBitmapBuilder {
    bytes: FundedVec<u8>,
    filled: Filled,
    /// When true, all `filled.len()` bits so far are `true` and `bytes` stays unallocated
    /// until a `false` bit arrives (used for validity bitmaps that omit all-valid buffers).
    lazy_true: bool,
}

pub type FundedNullBufferBuilder = FundedBitmapBuilder;

impl FundedBitmapBuilder {
    pub fn new(credit: &Credit) -> Self {
        Self {
            bytes: FundedVec::new_in(credit.allocator()),
            filled: Filled::none(),
            lazy_true: false,
        }
    }

    pub fn with_capacity(credit: &Credit, bits: usize) -> Result<Self> {
        Ok(Self {
            bytes: try_funded_vec_with_capacity(bit_run::bytes_for(bits), credit.allocator())?,
            filled: Filled::none(),
            lazy_true: false,
        })
    }

    /// Null validity bitmap builder that defers allocating its backing buffer until the first null bit.
    pub(crate) fn for_nulls(credit: &Credit) -> Self {
        Self {
            bytes: FundedVec::new_in(credit.allocator()),
            filled: Filled::none(),
            lazy_true: true,
        }
    }

    fn materialize_lazy(&mut self, bits: usize) -> Result<()> {
        let prev = self.filled.len();
        let Some(reach) = builder_step::lazy_reach(self.lazy_true, prev, bits) else {
            return Ok(());
        };
        let needed = bit_run::bytes_for(reach);
        if builder_step::bitmap_growth_needed(self.bytes.len(), needed) {
            try_resize(&mut self.bytes, needed, 0)?;
        }
        if prev > 0 {
            bit_run::set_run(&mut self.bytes, 0, prev);
        }
        self.lazy_true = false;
        Ok(())
    }

    pub fn len(&self) -> usize {
        self.filled.len()
    }

    pub fn is_empty(&self) -> bool {
        self.filled.len() == 0
    }

    pub fn false_count(&self) -> usize {
        self.filled.clear()
    }

    pub fn append(&mut self, value: bool) -> Result<()> {
        let at = self.filled.len();
        let clear = builder_step::bitmap_clear_count(1, value);
        let filled = self.filled.after(1, clear, builder_overflow)?;
        if builder_step::materialize_bit(self.lazy_true, value) {
            self.materialize_lazy(filled.len())?;
        } else if !self.lazy_true {
            self.write_bit(at, value)?;
        }
        self.filled = filled;
        Ok(())
    }

    fn write_bit(&mut self, at: usize, value: bool) -> Result<()> {
        if builder_step::bitmap_needs_byte(at) {
            try_push(&mut self.bytes, 0)?;
        }
        if value {
            bit_run::set(&mut self.bytes, at);
        }
        Ok(())
    }

    /// Grows the bitmap to `bits` bits. The new ones are clear.
    fn reach(&mut self, bits: usize) -> Result<()> {
        self.materialize_lazy(bits)?;
        let needed = bit_run::bytes_for(bits);
        if builder_step::bitmap_growth_needed(self.bytes.len(), needed) {
            try_resize(&mut self.bytes, needed, 0)?;
        }
        Ok(())
    }

    pub fn append_n(&mut self, count: usize, value: bool) -> Result<()> {
        let from = self.filled.len();
        let clear = builder_step::bitmap_clear_count(count, value);
        let filled = self.filled.after(count, clear, builder_overflow)?;
        if self.lazy_true && value {
            self.filled = filled;
            return Ok(());
        }
        self.reach(filled.len())?;
        if value {
            bit_run::set_run(&mut self.bytes, from, filled.len());
        }
        self.filled = filled;
        Ok(())
    }

    pub fn append_slice(&mut self, bits: &[bool]) -> Result<()> {
        if self.lazy_true && bits.iter().all(|&b| b) {
            self.filled = self.filled.after(bits.len(), 0, builder_overflow)?;
            return Ok(());
        }
        let from = self.filled.len();
        self.reach(self.filled.after(bits.len(), 0, builder_overflow)?.len())?;
        let clear = bit_run::set_flags(&mut self.bytes, from, bits);
        self.filled = self.filled.after(bits.len(), clear, builder_overflow)?;
        Ok(())
    }

    pub fn finish_boolean_buffer(self) -> (BooleanBuffer, Option<Arc<FundedAllocation>>) {
        if self.is_empty() {
            drop(self.bytes);
            return (BooleanBuffer::new(Buffer::from(MutableBuffer::new(0)), 0, 0), None);
        }
        let (buffer, owner) = FundedAllocation::from_vec(self.bytes);
        (BooleanBuffer::new(buffer, 0, self.filled.len()), owner)
    }

    /// Freezes the validity bitmap into an optional Arrow [`NullBuffer`].
    /// When every appended slot is valid (`false_count == 0`), drops the bitmap immediately and returns `(None, None)`.
    pub fn finish_null_buffer(self) -> (Option<NullBuffer>, Option<Arc<FundedAllocation>>) {
        if builder_step::bitmap_null_buffer_omitted(self.false_count()) {
            drop(self.bytes);
            return (None, None);
        }
        let (bools, owner) = self.finish_boolean_buffer();
        (Some(NullBuffer::new(bools)), owner)
    }
}

/// Funded builder for Arrow `NullArray`.
pub struct FundedNullBuilder {
    filled: Filled,
}

impl Default for FundedNullBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl FundedNullBuilder {
    pub fn new() -> Self {
        Self { filled: Filled::none() }
    }

    pub fn append_null(&mut self) -> Result<()> {
        self.filled = self.filled.after(1, 1, builder_overflow)?;
        Ok(())
    }

    pub fn append_nulls(&mut self, count: usize) -> Result<()> {
        self.filled = self.filled.after(count, count, builder_overflow)?;
        Ok(())
    }
}

impl FundedColumnBuilder for FundedNullBuilder {
    fn len(&self) -> usize {
        self.filled.len()
    }

    fn finish(self) -> Result<FundedColumn> {
        Ok(FundedColumn::from_parts(Arc::new(NullArray::new(self.filled.len())), []))
    }
}

/// Funded builder for Arrow `BooleanArray`.
pub struct FundedBooleanBuilder {
    values: FundedBitmapBuilder,
    nulls: FundedBitmapBuilder,
}

impl FundedBooleanBuilder {
    pub fn new(credit: &Credit) -> Self {
        Self {
            values: FundedBitmapBuilder::new(credit),
            nulls: FundedBitmapBuilder::for_nulls(credit),
        }
    }

    pub fn with_capacity(credit: &Credit, capacity: usize) -> Result<Self> {
        Ok(Self {
            values: FundedBitmapBuilder::with_capacity(credit, capacity)?,
            nulls: FundedBitmapBuilder::for_nulls(credit),
        })
    }

    pub fn append_value(&mut self, value: bool) -> Result<()> {
        self.values.append(value)?;
        self.nulls.append(true)
    }

    pub fn append_null(&mut self) -> Result<()> {
        self.values.append(false)?;
        self.nulls.append(false)
    }

    pub fn append_nulls(&mut self, count: usize) -> Result<()> {
        self.values.append_n(count, false)?;
        self.nulls.append_n(count, false)
    }

    pub fn append_option(&mut self, value: Option<bool>) -> Result<()> {
        match value {
            Some(v) => self.append_value(v),
            None => self.append_null(),
        }
    }

    pub fn append_slice(&mut self, values: &[bool]) -> Result<()> {
        self.values.append_slice(values)?;
        self.nulls.append_n(values.len(), true)
    }
}

impl FundedColumnBuilder for FundedBooleanBuilder {
    fn len(&self) -> usize {
        self.values.len()
    }

    fn finish(self) -> Result<FundedColumn> {
        let (values, values_owner) = self.values.finish_boolean_buffer();
        let (nulls, nulls_owner) = self.nulls.finish_null_buffer();
        let array = BooleanArray::new(values, nulls);
        Ok(FundedColumn::from_parts(
            Arc::new(array),
            values_owner.into_iter().chain(nulls_owner),
        ))
    }
}

/// Funded builder for every Arrow [`PrimitiveArray<T>`] layout.
pub struct FundedPrimitiveBuilder<T: ArrowPrimitiveType>
where
    T::Native: Send + Sync + RefUnwindSafe + 'static,
{
    values: FundedBufferBuilder<T::Native>,
    nulls: FundedBitmapBuilder,
    data_type: DataType,
}

impl<T: ArrowPrimitiveType> FundedPrimitiveBuilder<T>
where
    T::Native: Send + Sync + RefUnwindSafe + 'static,
{
    pub fn new(credit: &Credit) -> Self {
        Self {
            values: FundedBufferBuilder::new(credit),
            nulls: FundedBitmapBuilder::for_nulls(credit),
            data_type: T::DATA_TYPE,
        }
    }

    pub fn with_capacity(credit: &Credit, capacity: usize) -> Result<Self> {
        Ok(Self {
            values: FundedBufferBuilder::with_capacity(credit, capacity)?,
            nulls: FundedBitmapBuilder::for_nulls(credit),
            data_type: T::DATA_TYPE,
        })
    }

    pub fn with_data_type(mut self, data_type: DataType) -> Self {
        self.data_type = data_type;
        self
    }

    pub fn append_value(&mut self, value: T::Native) -> Result<()> {
        self.values.append(value)?;
        self.nulls.append(true)
    }

    pub fn append_null(&mut self) -> Result<()> {
        self.values.append(T::default_value())?;
        self.nulls.append(false)
    }

    pub fn append_nulls(&mut self, count: usize) -> Result<()> {
        self.values.append_n(count, T::default_value())?;
        self.nulls.append_n(count, false)
    }

    pub fn append_option(&mut self, value: Option<T::Native>) -> Result<()> {
        match value {
            Some(v) => self.append_value(v),
            None => self.append_null(),
        }
    }

    pub fn append_slice(&mut self, values: &[T::Native]) -> Result<()> {
        self.values.append_slice(values)?;
        self.nulls.append_n(values.len(), true)
    }

    /// Appends the rows of a page. The slot under a null holds the default value.
    pub fn append_page(&mut self, page: Page<'_, T::Native>) -> Result<()> {
        let at = self.values.len();
        self.nulls.reach(self.nulls.filled.after(page.len(), 0, builder_overflow)?.len())?;
        self.values.append_n(page.len(), T::default_value())?;
        let missing = page.put(&mut self.values.values, &mut self.nulls.bytes, at, |value| value);
        self.nulls.filled = self.nulls.filled.after(page.len(), missing, builder_overflow)?;
        Ok(())
    }

    pub fn finish_primitive(self) -> Result<(PrimitiveArray<T>, Vec<Arc<FundedAllocation>>)> {
        let (values, values_owner) = self.values.finish_scalar();
        let (nulls, nulls_owner) = self.nulls.finish_null_buffer();
        let array = PrimitiveArray::<T>::try_new(values, nulls)
            .map_err(super::arrow_error)?
            .with_data_type(self.data_type);
        let owners = values_owner.into_iter().chain(nulls_owner).collect();
        Ok((array, owners))
    }
}

impl<T: ArrowPrimitiveType> FundedColumnBuilder for FundedPrimitiveBuilder<T>
where
    T::Native: Send + Sync + RefUnwindSafe + 'static,
{
    fn len(&self) -> usize {
        self.values.len()
    }

    fn finish(self) -> Result<FundedColumn> {
        let (array, owners) = self.finish_primitive()?;
        Ok(FundedColumn::from_parts(Arc::new(array), owners))
    }
}

pub type FundedInt8Builder = FundedPrimitiveBuilder<Int8Type>;
pub type FundedInt16Builder = FundedPrimitiveBuilder<Int16Type>;
pub type FundedInt32Builder = FundedPrimitiveBuilder<Int32Type>;
pub type FundedInt64Builder = FundedPrimitiveBuilder<Int64Type>;
pub type FundedUInt8Builder = FundedPrimitiveBuilder<UInt8Type>;
pub type FundedUInt16Builder = FundedPrimitiveBuilder<UInt16Type>;
pub type FundedUInt32Builder = FundedPrimitiveBuilder<UInt32Type>;
pub type FundedUInt64Builder = FundedPrimitiveBuilder<UInt64Type>;
pub type FundedFloat16Builder = FundedPrimitiveBuilder<Float16Type>;
pub type FundedFloat32Builder = FundedPrimitiveBuilder<Float32Type>;
pub type FundedFloat64Builder = FundedPrimitiveBuilder<Float64Type>;
pub type FundedDate32Builder = FundedPrimitiveBuilder<Date32Type>;
pub type FundedDate64Builder = FundedPrimitiveBuilder<Date64Type>;
pub type FundedTime32SecondBuilder = FundedPrimitiveBuilder<Time32SecondType>;
pub type FundedTime32MillisecondBuilder = FundedPrimitiveBuilder<Time32MillisecondType>;
pub type FundedTime64MicrosecondBuilder = FundedPrimitiveBuilder<Time64MicrosecondType>;
pub type FundedTime64NanosecondBuilder = FundedPrimitiveBuilder<Time64NanosecondType>;
pub type FundedTimestampSecondBuilder = FundedPrimitiveBuilder<TimestampSecondType>;
pub type FundedTimestampMillisecondBuilder = FundedPrimitiveBuilder<TimestampMillisecondType>;
pub type FundedTimestampMicrosecondBuilder = FundedPrimitiveBuilder<TimestampMicrosecondType>;
pub type FundedTimestampNanosecondBuilder = FundedPrimitiveBuilder<TimestampNanosecondType>;
pub type FundedDurationSecondBuilder = FundedPrimitiveBuilder<DurationSecondType>;
pub type FundedDurationMillisecondBuilder = FundedPrimitiveBuilder<DurationMillisecondType>;
pub type FundedDurationMicrosecondBuilder = FundedPrimitiveBuilder<DurationMicrosecondType>;
pub type FundedDurationNanosecondBuilder = FundedPrimitiveBuilder<DurationNanosecondType>;
pub type FundedIntervalYearMonthBuilder = FundedPrimitiveBuilder<IntervalYearMonthType>;
pub type FundedIntervalDayTimeBuilder = FundedPrimitiveBuilder<IntervalDayTimeType>;
pub type FundedIntervalMonthDayNanoBuilder = FundedPrimitiveBuilder<IntervalMonthDayNanoType>;
pub type FundedDecimal32Builder = FundedPrimitiveBuilder<Decimal32Type>;
pub type FundedDecimal64Builder = FundedPrimitiveBuilder<Decimal64Type>;
pub type FundedDecimal128Builder = FundedPrimitiveBuilder<Decimal128Type>;
pub type FundedDecimal256Builder = FundedPrimitiveBuilder<Decimal256Type>;

/// Funded builder for variable-width string and binary Arrow arrays (`Utf8`, `LargeUtf8`, `Binary`, `LargeBinary`).
pub struct FundedGenericByteBuilder<T: ByteArrayType>
where
    T::Offset: Send + Sync + RefUnwindSafe + 'static,
{
    offsets: FundedVec<T::Offset>,
    values: FundedVec<u8>,
    nulls: FundedBitmapBuilder,
    _marker: PhantomData<T>,
}

impl<T: ByteArrayType> FundedGenericByteBuilder<T>
where
    T::Offset: Send + Sync + RefUnwindSafe + 'static,
{
    pub fn new(credit: &Credit) -> Self {
        Self {
            offsets: FundedVec::new_in(credit.allocator()),
            values: FundedVec::new_in(credit.allocator()),
            nulls: FundedBitmapBuilder::for_nulls(credit),
            _marker: PhantomData,
        }
    }

    pub fn with_capacity(credit: &Credit, item_capacity: usize, data_capacity: usize) -> Result<Self> {
        let offset_cap = builder_step::buffer_new_len(item_capacity, 1).ok_or_else(builder_overflow)?;
        let mut offsets = try_funded_vec_with_capacity(offset_cap, credit.allocator())?;
        try_push(&mut offsets, T::Offset::usize_as(0))?;
        Ok(Self {
            offsets,
            values: try_funded_vec_with_capacity(data_capacity, credit.allocator())?,
            nulls: FundedBitmapBuilder::for_nulls(credit),
            _marker: PhantomData,
        })
    }

    /// The offset of the next cell, after writing the leading zero of a new builder.
    fn ensure_initial_offset(&mut self) -> Result<T::Offset> {
        if let Some(&last) = self.offsets.last() { return Ok(last); }
        let first = T::Offset::usize_as(0);
        try_push(&mut self.offsets, first)?;
        Ok(first)
    }

    pub fn append_value(&mut self, value: impl AsRef<T::Native>) -> Result<()> {
        self.append_value_parts([value.as_ref()])
    }

    /// Appends one cell assembled from borrowed pieces.
    pub fn append_value_parts<const N: usize>(&mut self, parts: [&T::Native; N]) -> Result<()> {
        let parts: [&[u8]; N] = parts.map(|part| part.as_ref());
        let end = parts.iter().try_fold(self.values.len(), |end, part| {
            row_ends::grown(end, part.len(), T::Offset::MAX_OFFSET).ok_or_else(builder_overflow)
        })?;
        let next_offset = T::Offset::usize_as(end);
        self.ensure_initial_offset()?;
        for part in parts {
            try_extend_from_slice(&mut self.values, part)?;
        }
        try_push(&mut self.offsets, next_offset)?;
        self.nulls.append(true)
    }

    pub fn append_null(&mut self) -> Result<()> {
        let current = self.ensure_initial_offset()?;
        try_push(&mut self.offsets, current)?;
        self.nulls.append(false)
    }

    pub fn append_nulls(&mut self, count: usize) -> Result<()> {
        if count == 0 {
            return Ok(());
        }
        let current = self.ensure_initial_offset()?;
        let new_len = builder_step::buffer_new_len(self.offsets.len(), count).ok_or_else(builder_overflow)?;
        try_resize(&mut self.offsets, new_len, current)?;
        self.nulls.append_n(count, false)
    }

    pub fn append_option(&mut self, value: Option<impl AsRef<T::Native>>) -> Result<()> {
        match value {
            Some(v) => self.append_value(v),
            None => self.append_null(),
        }
    }
}

impl<T: ByteArrayType> FundedColumnBuilder for FundedGenericByteBuilder<T>
where
    T::Offset: Send + Sync + RefUnwindSafe + 'static,
{
    fn len(&self) -> usize {
        self.nulls.len()
    }

    fn finish(mut self) -> Result<FundedColumn> {
        self.ensure_initial_offset()?;
        let offset_len = self.offsets.len();
        let (offsets_buf, offsets_owner) = FundedAllocation::from_vec(self.offsets);
        let offsets = OffsetBuffer::new(ScalarBuffer::new(offsets_buf, 0, offset_len));
        let (values_buf, values_owner) = FundedAllocation::from_vec(self.values);
        let (nulls, nulls_owner) = self.nulls.finish_null_buffer();
        let array = GenericByteArray::<T>::try_new(offsets, values_buf, nulls)
            .map_err(super::arrow_error)?;
        Ok(FundedColumn::from_parts(
            Arc::new(array),
            offsets_owner
                .into_iter()
                .chain(values_owner)
                .chain(nulls_owner),
        ))
    }
}

pub type FundedStringBuilder = FundedGenericByteBuilder<Utf8Type>;
pub type FundedBinaryBuilder = FundedGenericByteBuilder<BinaryType>;

/// Funded builder for Arrow `FixedSizeBinaryArray`.
pub struct FundedFixedSizeBinaryBuilder {
    byte_width: i32,
    values: FundedVec<u8>,
    nulls: FundedBitmapBuilder,
}

impl FundedFixedSizeBinaryBuilder {
    pub fn new(credit: &Credit, byte_width: i32) -> Result<Self> {
        if builder_step::fixed_binary_width_valid(byte_width).is_none() {
            return Err(Anomaly::from_code(crate::errors::RTDB_INVALID_ARROW, "FixedSizeBinary width must be non-negative"));
        }
        Ok(Self {
            byte_width,
            values: FundedVec::new_in(credit.allocator()),
            nulls: FundedBitmapBuilder::for_nulls(credit),
        })
    }

    pub fn with_capacity(credit: &Credit, capacity: usize, byte_width: i32) -> Result<Self> {
        let width = builder_step::fixed_binary_width_valid(byte_width).ok_or_else(|| {
            Anomaly::from_code(crate::errors::RTDB_INVALID_ARROW, "FixedSizeBinary width must be non-negative")
        })?;
        let byte_cap = builder_step::fixed_binary_byte_capacity(capacity, width).ok_or_else(builder_overflow)?;
        Ok(Self {
            byte_width,
            values: try_funded_vec_with_capacity(byte_cap, credit.allocator())?,
            nulls: FundedBitmapBuilder::for_nulls(credit),
        })
    }

    pub fn append_value(&mut self, value: &[u8]) -> Result<()> {
        let width = self.byte_width as usize;
        if !builder_step::fixed_binary_value_fits(value.len(), width) {
            return Err(Anomaly::from_code(crate::errors::RTDB_INVALID_ARROW, format!("FixedSizeBinary expected {width} bytes, got {}", value.len())));
        }
        try_extend_from_slice(&mut self.values, value)?;
        self.nulls.append(true)
    }

    pub fn append_null(&mut self) -> Result<()> {
        let width = self.byte_width as usize;
        let new_len = builder_step::buffer_new_len(self.values.len(), width).ok_or_else(builder_overflow)?;
        try_resize(&mut self.values, new_len, 0)?;
        self.nulls.append(false)
    }

    pub fn append_nulls(&mut self, count: usize) -> Result<()> {
        if count == 0 {
            return Ok(());
        }
        let width = self.byte_width as usize;
        let new_len = builder_step::fixed_binary_nulls_end(self.values.len(), count, width).ok_or_else(builder_overflow)?;
        try_resize(&mut self.values, new_len, 0)?;
        self.nulls.append_n(count, false)
    }

    pub fn append_option(&mut self, value: Option<&[u8]>) -> Result<()> {
        match value {
            Some(bytes) => self.append_value(bytes),
            None => self.append_null(),
        }
    }
}

impl FundedColumnBuilder for FundedFixedSizeBinaryBuilder {
    fn len(&self) -> usize {
        self.nulls.len()
    }

    fn finish(self) -> Result<FundedColumn> {
        let rows = self.len();
        let (values_buf, values_owner) = FundedAllocation::from_vec(self.values);
        let (nulls, nulls_owner) = self.nulls.finish_null_buffer();
        let array = FixedSizeBinaryArray::try_new_with_len(self.byte_width, values_buf, nulls, rows)
            .map_err(super::arrow_error)?;
        Ok(FundedColumn::from_parts(
            Arc::new(array),
            values_owner.into_iter().chain(nulls_owner),
        ))
    }
}

#[test]
fn zero_width_binary_keeps_rows_with_and_without_a_validity_buffer() {
    use arrow_array::Array;

    let memory = rtdb_budget::memory::MemoryBudget::new(1024);
    let credit = Credit::with_chunk(&memory, 0);
    for valid in [&[][..], &[true, true], &[true, false, true]] {
        let mut builder = FundedFixedSizeBinaryBuilder::with_capacity(&credit, valid.len(), 0).unwrap();
        for &present in valid {
            if present { builder.append_value(&[]).unwrap(); } else { builder.append_null().unwrap(); }
        }
        let column = builder.finish().unwrap();
        let array = column.array().as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap();
        assert_eq!(array.len(), valid.len());
        assert_eq!(array.nulls().is_none(), valid.iter().all(|&bit| bit));
        for (row, &present) in valid.iter().enumerate() {
            assert_eq!(array.is_valid(row), present);
            assert!(array.value(row).is_empty());
        }
    }
}

/// Funded builder for Arrow `ListArray` (`O = i32`) and `LargeListArray` (`O = i64`).
pub struct FundedListBuilder<O, B>
where
    O: OffsetSizeTrait + Send + Sync + RefUnwindSafe + 'static,
    B: FundedColumnBuilder,
{
    field: FieldRef,
    offsets: FundedVec<O>,
    values: B,
    nulls: FundedBitmapBuilder,
}

pub type FundedList32Builder<B> = FundedListBuilder<i32, B>;

impl<O, B> FundedListBuilder<O, B>
where
    O: OffsetSizeTrait + Send + Sync + RefUnwindSafe + 'static,
    B: FundedColumnBuilder,
{
    pub fn new(credit: &Credit, field: FieldRef, values: B) -> Self {
        Self {
            field,
            offsets: FundedVec::new_in(credit.allocator()),
            values,
            nulls: FundedBitmapBuilder::for_nulls(credit),
        }
    }

    /// Fund the leading zero and one end offset per list before reading the children.
    pub fn with_capacity(credit: &Credit, field: FieldRef, values: B, rows: usize) -> Result<Self> {
        let capacity = builder_step::buffer_new_len(rows, 1).ok_or_else(builder_overflow)?;
        let mut offsets = try_funded_vec_with_capacity(capacity, credit.allocator())?;
        try_push(&mut offsets, O::usize_as(0))?;
        Ok(Self { field, offsets, values, nulls: FundedBitmapBuilder::for_nulls(credit) })
    }

    pub fn values(&mut self) -> &mut B {
        &mut self.values
    }

    fn ensure_initial_offset(&mut self) -> Result<()> {
        if self.offsets.is_empty() {
            try_push(&mut self.offsets, O::usize_as(0))?;
        }
        Ok(())
    }

    pub fn append(&mut self, is_valid: bool) -> Result<()> {
        let before = self.offsets.last().map_or(0, |end| end.as_usize());
        let next_offset = O::usize_as(row_ends::reached(before, self.values.len(), O::MAX_OFFSET).ok_or_else(builder_overflow)?);
        self.ensure_initial_offset()?;
        try_push(&mut self.offsets, next_offset)?;
        self.nulls.append(is_valid)
    }

    pub fn append_null(&mut self) -> Result<()> {
        self.append(false)
    }
}

impl<O, B> FundedColumnBuilder for FundedListBuilder<O, B>
where
    O: OffsetSizeTrait + Send + Sync + RefUnwindSafe + 'static,
    B: FundedColumnBuilder,
{
    fn len(&self) -> usize {
        self.nulls.len()
    }

    fn finish(mut self) -> Result<FundedColumn> {
        self.ensure_initial_offset()?;
        let offset_len = self.offsets.len();
        let (offsets_buf, offsets_owner) = FundedAllocation::from_vec(self.offsets);
        let offsets = OffsetBuffer::new(ScalarBuffer::new(offsets_buf, 0, offset_len));
        let values = self.values.finish()?;
        let (nulls, nulls_owner) = self.nulls.finish_null_buffer();
        let array = GenericListArray::<O>::try_new(
            self.field,
            offsets,
            Arc::clone(values.array()),
            nulls,
        )
        .map_err(super::arrow_error)?;
        Ok(FundedColumn::from_parts(
            Arc::new(array),
            offsets_owner
                .into_iter()
                .chain(values.owners().iter().cloned())
                .chain(nulls_owner),
        ))
    }
}

/// Funded builder for Arrow `MapArray`.
pub struct FundedMapBuilder<K: FundedColumnBuilder, V: FundedColumnBuilder> {
    field: FieldRef,
    entry_fields: Fields,
    ordered: bool,
    offsets: FundedVec<i32>,
    keys: K,
    values: V,
    nulls: FundedBitmapBuilder,
}

impl<K: FundedColumnBuilder, V: FundedColumnBuilder> FundedMapBuilder<K, V> {
    pub fn new(
        credit: &Credit,
        field: FieldRef,
        ordered: bool,
        keys: K,
        values: V,
    ) -> Result<Self> {
        let DataType::Struct(entry_fields) = field.data_type() else {
            return Err(Anomaly::from_code(crate::errors::RTDB_INVALID_ARROW, "Map entries field must have a Struct data type"));
        };
        Ok(Self {
            entry_fields: entry_fields.clone(),
            field,
            ordered,
            offsets: FundedVec::new_in(credit.allocator()),
            keys,
            values,
            nulls: FundedBitmapBuilder::new(credit),
        })
    }

    pub fn keys(&mut self) -> &mut K {
        &mut self.keys
    }

    pub fn values(&mut self) -> &mut V {
        &mut self.values
    }

    fn ensure_initial_offset(&mut self) -> Result<()> {
        if self.offsets.is_empty() {
            try_push(&mut self.offsets, 0)?;
        }
        Ok(())
    }

    pub fn append(&mut self, is_valid: bool) -> Result<()> {
        if !builder_step::map_lengths_equal(self.keys.len(), self.values.len()) {
            return Err(Anomaly::from_code(crate::errors::RTDB_INVALID_ARROW, "Map keys and values builders must have equal length"));
        }
        let before = self.offsets.last().map_or(0, |&end| end as usize);
        let next_offset = row_ends::reached(before, self.keys.len(), i32::MAX as usize).ok_or_else(builder_overflow)? as i32;
        self.ensure_initial_offset()?;
        try_push(&mut self.offsets, next_offset)?;
        self.nulls.append(is_valid)
    }
}

impl<K: FundedColumnBuilder, V: FundedColumnBuilder> FundedColumnBuilder for FundedMapBuilder<K, V> {
    fn len(&self) -> usize {
        self.nulls.len()
    }

    fn finish(mut self) -> Result<FundedColumn> {
        self.ensure_initial_offset()?;
        let offset_len = self.offsets.len();
        let (offsets_buf, offsets_owner) = FundedAllocation::from_vec(self.offsets);
        let offsets = OffsetBuffer::new(ScalarBuffer::new(offsets_buf, 0, offset_len));
        let keys = self.keys.finish()?;
        let values = self.values.finish()?;
        let entries = StructArray::try_new(
            self.entry_fields,
            vec![Arc::clone(keys.array()), Arc::clone(values.array())],
            None,
        )
        .map_err(super::arrow_error)?;
        let (nulls, nulls_owner) = self.nulls.finish_null_buffer();
        let array = MapArray::try_new(self.field, offsets, entries, nulls, self.ordered)
            .map_err(super::arrow_error)?;
        Ok(FundedColumn::from_parts(
            Arc::new(array),
            offsets_owner
                .into_iter()
                .chain(keys.owners().iter().cloned())
                .chain(values.owners().iter().cloned())
                .chain(nulls_owner),
        ))
    }
}

/// Funded builder for Arrow dense or sparse `UnionArray`.
pub struct FundedUnionBuilder {
    fields: UnionFields,
    type_ids: FundedBufferBuilder<i8>,
    offsets: Option<FundedBufferBuilder<i32>>,
}

impl FundedUnionBuilder {
    pub fn dense(credit: &Credit, fields: UnionFields) -> Self {
        Self {
            fields,
            type_ids: FundedBufferBuilder::new(credit),
            offsets: Some(FundedBufferBuilder::new(credit)),
        }
    }

    pub fn sparse(credit: &Credit, fields: UnionFields) -> Self {
        Self {
            fields,
            type_ids: FundedBufferBuilder::new(credit),
            offsets: None,
        }
    }

    pub fn len(&self) -> usize {
        self.type_ids.len()
    }

    pub fn is_empty(&self) -> bool {
        self.type_ids.is_empty()
    }

    pub fn append_dense(&mut self, type_id: i8, offset: i32) -> Result<()> {
        let offsets = self.offsets.as_mut().ok_or_else(|| {
            Anomaly::from_code(crate::errors::RTDB_INVALID_ARROW, "Cannot append dense offset to sparse union")
        })?;
        self.type_ids.append(type_id)?;
        offsets.append(offset)
    }

    pub fn finish(self, children: Vec<FundedColumn>) -> Result<FundedColumn> {
        let type_ids = self.type_ids.finish_scalar();
        let offsets = self.offsets.map(FundedBufferBuilder::finish_scalar);
        FundedColumn::from_union(self.fields, type_ids, offsets, children)
    }
}

/// Funded builder for Arrow `RunArray<R>`.
pub struct FundedRunBuilder<R: RunEndIndexType, V: FundedColumnBuilder>
where
    R::Native: Send + Sync + RefUnwindSafe + 'static,
{
    run_ends: FundedPrimitiveBuilder<R>,
    values: V,
    logical_len: usize,
}

impl<R: RunEndIndexType, V: FundedColumnBuilder> FundedRunBuilder<R, V>
where
    R::Native: Send + Sync + RefUnwindSafe + 'static,
{
    pub fn new(credit: &Credit, values: V) -> Self {
        Self {
            run_ends: FundedPrimitiveBuilder::new(credit),
            values,
            logical_len: 0,
        }
    }

    pub fn values(&mut self) -> &mut V {
        &mut self.values
    }

    /// Closes a run of `run_length` logical rows corresponding to the value just appended to `values()`.
    pub fn append_run(&mut self, run_length: usize) -> Result<()> {
        if run_length == 0 {
            return Err(Anomaly::from_code(crate::errors::RTDB_INVALID_ARROW, "Run-end run length must be positive"));
        }
        let next = builder_step::run_next_len(self.logical_len, run_length).ok_or_else(builder_overflow)?;
        let end = R::Native::from_usize(next).ok_or_else(builder_overflow)?;
        self.run_ends.append_value(end)?;
        self.logical_len = next;
        Ok(())
    }
}

impl<R: RunEndIndexType, V: FundedColumnBuilder> FundedColumnBuilder for FundedRunBuilder<R, V>
where
    R::Native: Send + Sync + RefUnwindSafe + 'static,
{
    fn len(&self) -> usize {
        self.logical_len
    }

    fn finish(self) -> Result<FundedColumn> {
        let (run_ends, run_owners) = self.run_ends.finish_primitive()?;
        let values = self.values.finish()?;
        let array = RunArray::<R>::try_new(&run_ends, values.array().as_ref())
            .map_err(super::arrow_error)?;
        Ok(FundedColumn::from_parts(
            Arc::new(array),
            run_owners.into_iter().chain(values.owners().iter().cloned()),
        ))
    }
}

/// Funded builder for Arrow string-valued `DictionaryArray<K>`.
pub struct FundedStringDictionaryBuilder<K: ArrowDictionaryKeyType>
where
    K::Native: Send + Sync + RefUnwindSafe + 'static,
{
    keys: FundedPrimitiveBuilder<K>,
    values: FundedStringBuilder,
    interned: BTreeMap<String, K::Native>,
    credit: Credit,
    interner_bytes: usize,
}

impl<K: ArrowDictionaryKeyType> FundedStringDictionaryBuilder<K>
where
    K::Native: Send + Sync + RefUnwindSafe + 'static,
{
    pub fn new(credit: &Credit) -> Self {
        Self {
            keys: FundedPrimitiveBuilder::new(credit),
            values: FundedStringBuilder::new(credit),
            interned: BTreeMap::new(),
            credit: credit.clone(),
            interner_bytes: 0,
        }
    }

    pub fn append_value(&mut self, value: &str) -> Result<K::Native> {
        if let Some(&key) = self.interned.get(value) {
            self.keys.append_value(key)?;
            return Ok(key);
        }
        let next_index = self.values.len();
        let key = K::Native::from_usize(next_index).ok_or_else(builder_overflow)?;
        // A tree node may be less than half full, so an entry takes at most three times its own size.
        let entry_bytes = builder_step::buffer_new_len(
            value.len(),
            std::mem::size_of::<(String, K::Native)>() * 3,
        ).ok_or_else(builder_overflow)?;
        self.credit.charge(entry_bytes)?;
        self.interner_bytes = builder_step::dict_interner_accumulate(self.interner_bytes, entry_bytes);
        self.values.append_value(value)?;
        self.interned.insert(value.to_owned(), key);
        self.keys.append_value(key)?;
        Ok(key)
    }

    pub fn append_null(&mut self) -> Result<()> {
        self.keys.append_null()
    }

    pub fn append_option(&mut self, value: Option<&str>) -> Result<()> {
        match value {
            Some(v) => {
                self.append_value(v)?;
                Ok(())
            }
            None => self.append_null(),
        }
    }
}

impl<K: ArrowDictionaryKeyType> Drop for FundedStringDictionaryBuilder<K>
where
    K::Native: Send + Sync + RefUnwindSafe + 'static,
{
    fn drop(&mut self) {
        if builder_step::dict_release_needed(self.interner_bytes) {
            self.credit.release(self.interner_bytes);
            self.interner_bytes = 0;
        }
    }
}

impl<K: ArrowDictionaryKeyType> FundedColumnBuilder for FundedStringDictionaryBuilder<K>
where
    K::Native: Send + Sync + RefUnwindSafe + 'static,
{
    fn len(&self) -> usize {
        self.keys.len()
    }

    fn finish(mut self) -> Result<FundedColumn> {
        let credit = self.credit.clone();
        let released = std::mem::take(&mut self.interner_bytes);
        self.interned.clear();
        if builder_step::dict_release_needed(released) {
            credit.release(released);
        }
        let keys = std::mem::replace(&mut self.keys, FundedPrimitiveBuilder::new(&credit));
        let values = std::mem::replace(&mut self.values, FundedStringBuilder::new(&credit));
        let (keys_array, key_owners) = keys.finish_primitive()?;
        let values_col = values.finish()?;
        let array = DictionaryArray::<K>::try_new(keys_array, Arc::clone(values_col.array()))
            .map_err(super::arrow_error)?;
        Ok(FundedColumn::from_parts(
            Arc::new(array),
            key_owners.into_iter().chain(values_col.owners().iter().cloned()),
        ))
    }
}
