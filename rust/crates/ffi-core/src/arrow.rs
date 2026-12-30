use std::{borrow::Cow, ffi::{CString, c_char, c_void}, mem::size_of, sync::Arc};
#[cfg(test)]
use std::mem::MaybeUninit;
use arrow_array::{
    Array, StructArray, cast::AsArray,
    ffi::{FFI_ArrowArray, from_ffi_and_data_type},
    types::{BinaryViewType, Int16Type, Int32Type, Int64Type, StringViewType},
};
use arrow_buffer::Buffer;
#[cfg(feature = "ephemeral")]
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_data::ArrayData;
use arrow_schema::{DataType, FieldRef, Fields, Schema, UnionFields, ffi::{FFI_ArrowSchema, Flags}};
use {rtdb_storage_encoding::decimal_arrow::DecimalParameters, rtdb_columnar::{DeclaredBatch, FundedBatch}};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
#[cfg(feature = "ephemeral")]
use {arrow_array::{RecordBatch, RecordBatchOptions, make_array}, rtdb_columnar::{FundedColumn, to_field}, rtdb_storage_encoding::logical::LogicalType};
#[cfg(feature = "ephemeral")]
use rtdb_session::{ReadableSqlArgumentSchema, Schema as SqlSchema, UploadedSqlArguments};
#[cfg(feature = "ephemeral")]
use rtdb_value::error::Anomaly;
use rtdb_value::error::Result;
use crate::errors::arrow_error;
use super::boundary::Output;

#[cfg(feature = "ephemeral")]
pub(crate) fn logical_schema(schema: &SqlSchema) -> Result<Schema> {
    Ok(Schema::new(schema.fields().iter().map(|field| to_field(&field.name, &field.data_type)).collect::<Result<Vec<_>>>()?))
}
#[cfg(feature = "ephemeral")]
pub(crate) struct OwnedSchema { pub schema: Schema, _reservation: Arc<MemoryReservation> }
#[cfg(feature = "ephemeral")]
impl OwnedSchema {
    pub(crate) fn logical(schema: &SqlSchema, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bound = schema.fields().iter().try_fold(4096, |bytes, field| super::add(bytes, super::add(super::mul(field.name.len(), 4)?, super::mul(field.data_type.retained_bytes()?, 16)?)?))?;
        let reservation = memory.reserve(bound)?;
        Ok(Self { schema: logical_schema(schema)?, _reservation: reservation })
    }
    pub(crate) fn parameters(count: usize, memory: &Arc<MemoryBudget>) -> Result<Self> {
        u32::try_from(count.saturating_sub(1))
            .map_err(|_| Anomaly::from_code(rtdb_session::errors::PREPARATION_SIZE, "Prepared statement retained size exceeds usize"))?;
        let unknown = LogicalType::Null;
        let field_bytes = super::mul(unknown.retained_bytes()?, 16)?;
        let reservation = memory.reserve(super::add(4096, super::mul(count, field_bytes)?)?)?;
        let fields = (0..count).map(|_| to_field("", &unknown)).collect::<Result<Vec<_>>>()?;
        Ok(Self { schema: Schema::new(fields), _reservation: reservation })
    }
    pub(crate) fn empty(memory: &Arc<MemoryBudget>) -> Result<Self> { Self::logical(&Default::default(), memory) }
}

pub(crate) fn schema_bound(schema: &Schema) -> Result<usize> {
    fn field(field: &arrow_schema::Field) -> Result<usize> {
        let mut bytes = data_type(field.data_type())?;
        bytes = super::add(bytes, super::mul(field.name().len(), 4)?)?;
        for (key, value) in field.metadata() { bytes = super::add(bytes, super::mul(super::add(key.len(), value.len())?, 4)?)?; }
        Ok(bytes)
    }
    fn data_type(ty: &DataType) -> Result<usize> {
        let mut bytes = 4096;
        match ty {
            DataType::Struct(fields) => for child in fields { bytes = super::add(bytes, field(child)?)?; },
            DataType::Union(fields, _) => for (_, child) in fields.iter() { bytes = super::add(bytes, field(child)?)?; },
            DataType::List(child) | DataType::LargeList(child) | DataType::ListView(child) | DataType::LargeListView(child) | DataType::FixedSizeList(child, _) | DataType::Map(child, _) => bytes = super::add(bytes, field(child)?)?,
            DataType::RunEndEncoded(ends, values) => bytes = super::add(bytes, super::add(field(ends)?, field(values)?)?)?,
            DataType::Dictionary(key, value) => bytes = super::add(bytes, super::add(data_type(key)?, data_type(value)?)?)?,
            DataType::Timestamp(_, Some(zone)) => bytes = super::add(bytes, super::mul(zone.len(), 4)?)?,
            _ => {}
        }
        Ok(bytes)
    }
    let mut bytes = schema.fields().iter().try_fold(4096, |bytes, next| super::add(bytes, field(next)?))?;
    for (key, value) in schema.metadata() { bytes = super::add(bytes, super::mul(super::add(key.len(), value.len())?, 4)?)?; }
    Ok(bytes)
}

pub(crate) fn export_schema(schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<FFI_ArrowSchema> {
    let reservation = memory.reserve(schema_bound(schema)?)?;
    if schema.metadata().keys().any(|key| reserved_decimal_key(key)) { return Err(super::invalid("Decimal annotation cannot appear on a schema")); }
    let mut annotations = Vec::new();
    let clean = prepare_export_schema(schema, &mut annotations)?;
    let mut annotations = annotations.into_iter();
    let exported = export_tree::<SchemaHeader>(clean.as_ref(), |schema| {
        schema_attachment(schema, Arc::clone(&reservation), &mut annotations)
    })?;
    if annotations.next().is_some() { return Err(super::invalid("Unused Arrow C export annotations")); }
    Ok(exported)
}

enum ExportAnnotation {
    Decimal(DecimalParameters),
    MapKeysSorted(bool),
}

fn prepare_export_schema<'a>(
    schema: &'a Schema, annotations: &mut Vec<ExportAnnotation>,
) -> Result<Cow<'a, Schema>> {
    /// Replaces the children that change, and answers whether any did.
    fn replace(children: &mut [FieldRef], annotations: &mut Vec<ExportAnnotation>) -> Result<bool> {
        let mut changed = false;
        for child in children {
            if let Some(updated) = field(child, annotations)? {
                *child = updated;
                changed = true;
            }
        }
        Ok(changed)
    }

    fn fields(original: &Fields, annotations: &mut Vec<ExportAnnotation>) -> Result<Option<Fields>> {
        let mut children = original.to_vec();
        Ok(replace(&mut children, annotations)?.then(|| Fields::from(children)))
    }

    fn field(original: &FieldRef, annotations: &mut Vec<ExportAnnotation>) -> Result<Option<FieldRef>> {
        let updated_type = data_type(original.data_type(), annotations)?;
        let strip = if let Some(parameters) = rtdb_storage_encoding::decimal_arrow::decimal_field_parameters(original)? {
            annotations.push(ExportAnnotation::Decimal(parameters));
            decimal_needs_extended_format(parameters)
        } else { false };
        if updated_type.is_none() && !strip { return Ok(None); }
        let mut updated = original.as_ref().clone();
        if let Some(data_type) = updated_type { updated.set_data_type(data_type); }
        if strip {
            updated.metadata_mut().remove(rtdb_storage_encoding::decimal_arrow::INTERNAL_DECIMAL_PRECISION_KEY);
            updated.metadata_mut().remove(rtdb_storage_encoding::decimal_arrow::INTERNAL_DECIMAL_SCALE_KEY);
        }
        Ok(Some(Arc::new(updated)))
    }

    fn data_type(original: &DataType, annotations: &mut Vec<ExportAnnotation>) -> Result<Option<DataType>> {
        use DataType::*;
        Ok(match original {
            Struct(children) => fields(children, annotations)?.map(Struct),
            Union(children, mode) => {
                let mut updated: Vec<_> = children.iter().map(|(_, child)| Arc::clone(child)).collect();
                let changed = replace(&mut updated, annotations)?;
                let mut seen = 0u128;
                let mut invalid_ids = false;
                for (id, _) in children.iter() {
                    let bit = 1u128.checked_shl(id as u32).unwrap_or(0);
                    invalid_ids |= bit == 0 || seen & bit != 0;
                    seen |= bit;
                }
                if invalid_ids || changed {
                    let ids = children.iter().map(|(id, _)| id);
                    Some(Union(UnionFields::try_new(ids, updated).map_err(rtdb_columnar::arrow_error)?, *mode))
                } else { None }
            }
            List(child) => field(child, annotations)?.map(List),
            LargeList(child) => field(child, annotations)?.map(LargeList),
            ListView(child) => field(child, annotations)?.map(ListView),
            LargeListView(child) => field(child, annotations)?.map(LargeListView),
            FixedSizeList(child, size) => field(child, annotations)?.map(|child| FixedSizeList(child, *size)),
            Map(child, sorted) => {
                let child = field(child, annotations)?;
                annotations.push(ExportAnnotation::MapKeysSorted(*sorted));
                child.map(|child| Map(child, *sorted))
            }
            RunEndEncoded(ends, values) => {
                let next_ends = field(ends, annotations)?;
                let next_values = field(values, annotations)?;
                if next_ends.is_none() && next_values.is_none() { None } else {
                    Some(RunEndEncoded(next_ends.unwrap_or_else(|| Arc::clone(ends)), next_values.unwrap_or_else(|| Arc::clone(values))))
                }
            }
            Dictionary(key, value) => {
                let next_key = data_type(key, annotations)?;
                let next_value = data_type(value, annotations)?;
                if next_key.is_none() && next_value.is_none() { None } else {
                    Some(Dictionary(
                        Box::new(next_key.unwrap_or_else(|| key.as_ref().clone())),
                        Box::new(next_value.unwrap_or_else(|| value.as_ref().clone())),
                    ))
                }
            }
            _ => None,
        })
    }

    Ok(match fields(schema.fields(), annotations)? {
        Some(fields) => Cow::Owned(Schema::new_with_metadata(fields, schema.metadata().clone())),
        None => Cow::Borrowed(schema),
    })
}

pub(crate) fn export_batch(batch: FundedBatch, memory: &Arc<MemoryBudget>) -> Result<(FFI_ArrowArray, FFI_ArrowSchema)> {
    let schema = Arc::clone(batch.schema());
    export_declared_batch(rtdb_columnar::conform_batch(batch, &schema, memory)?, memory)
}

pub(crate) fn export_declared_batch(batch: DeclaredBatch, memory: &Arc<MemoryBudget>) -> Result<(FFI_ArrowArray, FFI_ArrowSchema)> {
    let schema = export_schema(batch.declared_schema(), memory)?;
    Ok((export_declared_array(batch, memory)?, schema))
}

pub(crate) fn export_declared_array(batch: DeclaredBatch, memory: &Arc<MemoryBudget>) -> Result<FFI_ArrowArray> {
    rtdb_ipc::funded::check_declared_nulls(&batch)?;
    let scratch = batch.batch().columns().iter().try_fold(512, |bytes, column| {
        super::add(bytes, array_data_scratch_bound(column.as_ref())?)
    })?;
    let _scratch = memory.reserve(scratch)?;
    let data = StructArray::from(batch.batch().clone()).into_data();
    let reservation = memory.reserve(super::add(size_of::<ArrayExport>() + 64, c_array_bound(&data)?)?)?;
    let owner = Arc::new(ArrayExport { _batch: batch, _reservation: reservation });
    export_tree::<ArrayHeader>(&data, |_| Ok(Arc::clone(&owner)))
}

fn array_data_scratch_bound(array: &dyn Array) -> Result<usize> {
    fn columns_bound(columns: &[arrow_array::ArrayRef]) -> Result<usize> {
        columns.iter().try_fold(0, |bytes, column| super::add(bytes, array_data_scratch_bound(column.as_ref())?))
    }

    // Arrow's built-in arrays reuse backing on to_data(). A byte view clones a
    // variable number of Buffer handles, and a dictionary clones boxed types.
    let nested = match array.data_type() {
        DataType::Struct(_) => columns_bound(array.as_struct().columns())?,
        DataType::Union(fields, _) => fields.iter().try_fold(0, |bytes, (id, _)| {
            super::add(bytes, array_data_scratch_bound(array.as_union().child(id).as_ref())?)
        })?,
        DataType::List(_) => array_data_scratch_bound(array.as_list::<i32>().values().as_ref())?,
        DataType::LargeList(_) => array_data_scratch_bound(array.as_list::<i64>().values().as_ref())?,
        DataType::ListView(_) => array_data_scratch_bound(array.as_list_view::<i32>().values().as_ref())?,
        DataType::LargeListView(_) => array_data_scratch_bound(array.as_list_view::<i64>().values().as_ref())?,
        DataType::FixedSizeList(_, _) => array_data_scratch_bound(array.as_fixed_size_list().values().as_ref())?,
        DataType::Map(_, _) => array_data_scratch_bound(array.as_map().entries())?,
        DataType::RunEndEncoded(ends, _) => {
            let values = match ends.data_type() {
                DataType::Int16 => array.as_run::<Int16Type>().values(),
                DataType::Int32 => array.as_run::<Int32Type>().values(),
                DataType::Int64 => array.as_run::<Int64Type>().values(),
                _ => return Err(super::invalid("Arrow run-end type is invalid")),
            };
            super::add(512, array_data_scratch_bound(values.as_ref())?)?
        }
        DataType::Dictionary(_, _) => {
            let mut bytes = array_data_scratch_bound(array.as_any_dictionary().values().as_ref())?;
            let mut data_type = array.data_type();
            while let DataType::Dictionary(_, values) = data_type {
                bytes = super::add(bytes, 2 * size_of::<DataType>())?;
                data_type = values;
            }
            bytes
        }
        DataType::Utf8View => super::mul(array.as_byte_view::<StringViewType>().data_buffers().len(), 2 * size_of::<Buffer>())?,
        DataType::BinaryView => super::mul(array.as_byte_view::<BinaryViewType>().data_buffers().len(), 2 * size_of::<Buffer>())?,
        _ => 0,
    };
    super::add(512, nested)
}

fn c_array_bound(data: &ArrayData) -> Result<usize> {
    // FFI_ArrowArray::new allocates per-node private data, buffer slots and child
    // pointers. Its only new payloads are validity alignment and view lengths.
    let mut bytes = 256 + size_of::<FFI_ArrowArray>() + size_of::<ExportLease<ArrayHeader>>();
    let slots = super::add(data.buffers().len(), 2)?;
    bytes = super::add(bytes, super::mul(slots, 2 * (size_of::<Option<Buffer>>() + size_of::<*const c_void>()))?)?;
    bytes = super::add(bytes, super::mul(data.child_data().len(), size_of::<*mut FFI_ArrowArray>())?)?;
    if matches!(data.data_type(), DataType::Utf8View | DataType::BinaryView) {
        let entries = data.buffers().len().saturating_sub(1);
        bytes = super::add(bytes, super::mul(entries, 2 * size_of::<i64>())?.max(4 * size_of::<i64>()))?;
    }
    if let Some(nulls) = data.nulls() {
        let bitmap = if data.offset() == nulls.offset() {
            0
        } else if data.offset() != 0 {
            super::add(data.offset(), nulls.len())?.div_ceil(8)
        } else if nulls.offset() % 8 != 0 {
            super::mul(nulls.len().div_ceil(64).max(4), size_of::<u64>())?
        } else {
            0
        };
        bytes = super::add(bytes, bitmap)?;
    }
    data.child_data().iter().try_fold(bytes, |bytes, child| super::add(bytes, c_array_bound(child)?))
}

type Release<T> = unsafe extern "C" fn(*mut T);

struct ArrayExport { _batch: DeclaredBatch, _reservation: Arc<MemoryReservation> }

// The C Data Interface in include/rtdb.h. Arrow exposes shared children but no mutable
// traversal, raw metadata span or replacement format. Keep those borrows local to the ABI.
#[repr(C)]
pub(super) struct ArrayHeader {
    pub(super) length: i64,
    pub(super) null_count: i64,
    pub(super) offset: i64,
    n_buffers: i64,
    n_children: i64,
    buffers: *mut *const c_void,
    pub(super) children: *mut *mut FFI_ArrowArray,
    pub(super) dictionary: *mut FFI_ArrowArray,
    release: Option<Release<FFI_ArrowArray>>,
    private_data: *mut c_void,
}

#[repr(C)]
pub(super) struct SchemaHeader {
    format: *const c_char,
    name: *const c_char,
    metadata: *const c_char,
    flags: i64,
    n_children: i64,
    pub(super) children: *mut *mut FFI_ArrowSchema,
    pub(super) dictionary: *mut FFI_ArrowSchema,
    release: Option<Release<FFI_ArrowSchema>>,
    private_data: *mut c_void,
}

const _: () = {
    assert!(size_of::<ArrayHeader>() == size_of::<FFI_ArrowArray>());
    assert!(align_of::<ArrayHeader>() == align_of::<FFI_ArrowArray>());
    assert!(size_of::<SchemaHeader>() == size_of::<FFI_ArrowSchema>());
    assert!(align_of::<SchemaHeader>() == align_of::<FFI_ArrowSchema>());
};

pub(crate) use outputs::ReleaseField;

#[forbid(unsafe_code)]
mod outputs {
    use super::{ArrayHeader, ExportHeader, FFI_ArrowArray, FFI_ArrowSchema, Output, Release, Result, SchemaHeader};

    /// Only the initialized callback is readable while the output is borrowed.
    pub(crate) struct ReleaseField<'a, T>(*const T, std::marker::PhantomData<&'a T>);

    impl<T> ReleaseField<'_, T> {
        pub(crate) fn into_ptr(self) -> *const T { self.0 }
    }

    fn release_field<'a, H: ExportHeader>(slot: &'a Output<'_, H::Arrow>) -> ReleaseField<'a, Option<Release<H::Arrow>>> {
        let release = slot.as_ptr().wrapping_byte_add(H::RELEASE_OFFSET).cast::<Option<Release<H::Arrow>>>();
        ReleaseField(release, std::marker::PhantomData)
    }

    fn output_owned<H: ExportHeader>(slot: &Output<'_, H::Arrow>) -> Result<bool> {
        let callback = release_field::<H>(slot).borrow()?;
        Ok(callback.is_some())
    }

    impl Output<'_, FFI_ArrowArray> {
        pub(crate) fn is_owned(&self) -> Result<bool> { output_owned::<ArrayHeader>(self) }
    }

    impl Output<'_, FFI_ArrowSchema> {
        pub(crate) fn is_owned(&self) -> Result<bool> { output_owned::<SchemaHeader>(self) }
    }
}

#[cfg(test)]
#[allow(unsafe_code)]
pub(super) fn empty_outputs() -> (MaybeUninit<FFI_ArrowArray>, MaybeUninit<FFI_ArrowSchema>) {
    let mut array = MaybeUninit::<FFI_ArrowArray>::uninit();
    let mut schema = MaybeUninit::<FFI_ArrowSchema>::uninit();
    // SAFETY: the slots have the C header layouts and only release needs initialization.
    unsafe {
        (&raw mut (*array.as_mut_ptr().cast::<ArrayHeader>()).release).write(None);
        (&raw mut (*schema.as_mut_ptr().cast::<SchemaHeader>()).release).write(None);
    }
    (array, schema)
}

#[cfg(test)]
#[test]
#[allow(unsafe_code)]
fn output_ownership_reads_only_the_initialized_callback_of_each_header() {
    extern "C" fn release_array(_: *mut FFI_ArrowArray) {}
    extern "C" fn release_schema(_: *mut FFI_ArrowSchema) {}

    let (mut array, mut schema) = empty_outputs();
    for (array_owned, schema_owned) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut result = None;
        let mut separate = None;
        // SAFETY: each slot has its matching C layout. Initialize only the
        // release callbacks before lending the two slots exclusively.
        let statuses = unsafe {
            (&raw mut (*array.as_mut_ptr().cast::<ArrayHeader>()).release).write(array_owned.then_some(release_array));
            (&raw mut (*schema.as_mut_ptr().cast::<SchemaHeader>()).release).write(schema_owned.then_some(release_schema));
            let args = (0_u64, array.as_mut_ptr(), schema.as_mut_ptr(), std::ptr::null_mut::<u32>());
            let batch = super::call::<super::RtdbEmbeddedAbi, _>(args, std::ptr::null_mut(), |_, args| {
                let (_, array, schema, _) = args.split();
                let array = array.output()?;
                let schema = schema.output()?;
                let owned = (array.is_owned()?, schema.is_owned()?);
                result = Some((owned, array.empty_batch(Some(schema)).is_ok()));
                Ok(())
            });
            let individual = super::call::<super::RtdbEmbeddedAbi, _>(args, std::ptr::null_mut(), |_, args| {
                let (_, array, schema, _) = args.split();
                separate = Some((array.output()?.empty_batch(None).is_ok(), schema.output()?.empty_schema().is_ok()));
                Ok(())
            });
            (batch, individual)
        };
        assert_eq!(statuses, (0, 0));
        assert_eq!(separate, Some((!array_owned, !schema_owned)));
        assert_eq!(result, Some(((array_owned, schema_owned), !array_owned && !schema_owned)));
    }
}

fn header<H: ExportHeader>(arrow: &H::Arrow) -> &H {
    // SAFETY: the two private ExportHeader implementations pair each repr(C)
    // header with its matching Arrow layout. The view borrows the original.
    #[allow(unsafe_code)]
    unsafe { &*std::ptr::from_ref(arrow).cast::<H>() }
}

pub(super) fn array_header(array: &FFI_ArrowArray) -> &ArrayHeader {
    header::<ArrayHeader>(array)
}

impl ArrayHeader {
    #[forbid(unsafe_code)]
    fn borrowed(&self) -> Self {
        Self { release: None, private_data: std::ptr::null_mut(), ..*self }
    }
}

pub(super) fn schema_header(schema: &FFI_ArrowSchema) -> &SchemaHeader {
    header::<SchemaHeader>(schema)
}

/// Visit child slots in annotation order, then the optional dictionary slot.
/// Only freshly constructed arrow-rs exports own every target exclusively.
#[forbid(unsafe_code)]
fn export_slots<T>(children: *mut *mut T, count: usize, dictionary: &*mut T) -> impl Iterator<Item = *const *mut T> + '_ {
    let children = (0..count).map(move |index| children.wrapping_add(index).cast_const());
    children.chain((!dictionary.is_null()).then_some(std::ptr::from_ref(dictionary)))
}

#[cfg(test)]
#[test]
fn export_slots_preserve_child_order_and_skip_absent_dictionaries() {
    let mut values = [1, 2, 3];
    let [first, second, last] = values.each_mut().map(std::ptr::from_mut);
    let mut children = [first, second];
    let slots = children.as_mut_ptr();
    let absent = std::ptr::null_mut::<i32>();
    assert!(export_slots(std::ptr::null_mut(), 0, &absent).next().is_none());
    assert!(export_slots(std::ptr::null_mut(), 0, &last).eq([std::ptr::from_ref(&last)]));
    assert!(export_slots(slots, 2, &absent).eq(children.each_ref().map(std::ptr::from_ref)));
    assert!(export_slots(slots, 2, &last).eq([
        std::ptr::from_ref(&children[0]), std::ptr::from_ref(&children[1]), std::ptr::from_ref(&last),
    ]));
}

/// Install leases in postorder on a fresh arrow-rs export.
/// On error the root still owns all nodes, including those already leased.
fn export_tree<H: ExportHeader>(source: &H::Source, mut prepare: impl FnMut(&H::Arrow) -> Result<H::Attachment>) -> Result<H::Arrow> {
    // Only the root returned by H::export and its unvisited descendants qualify.
    struct Fresh<'a, H: ExportHeader>(&'a mut H::Arrow);

    impl<H: ExportHeader> Fresh<'_, H> {
        fn children(&mut self) -> impl Iterator<Item = Fresh<'_, H>> {
            header::<H>(self.0).slots().map(|slot| {
                // SAFETY: each slot in this fresh export points to a distinct,
                // exclusively owned subtree and occurs once, including the
                // dictionary. The parent stays borrowed for every child loan.
                #[allow(unsafe_code)]
                let child = unsafe { &mut **slot };
                Fresh::<H>(child)
            })
        }

        #[forbid(unsafe_code)]
        fn visit(mut self, prepare: &mut impl FnMut(&H::Arrow) -> Result<H::Attachment>) -> Result<()> {
            for child in self.children() {
                child.visit(prepare)?;
            }
            let attachment = prepare(self.0)?;
            ExportLease::<H>::install(self.0, attachment);
            Ok(())
        }
    }

    let mut root = H::export(source)?;
    Fresh::<H>(&mut root).visit(&mut prepare)?;
    Ok(root)
}

struct SchemaAttachment {
    flags: i64,
    full_format: Option<CString>,
    _reservation: Arc<MemoryReservation>,
}

fn schema_attachment(
    schema: &FFI_ArrowSchema, reservation: Arc<MemoryReservation>, annotations: &mut impl Iterator<Item = ExportAnnotation>,
) -> Result<SchemaAttachment> {
    let mut flags = schema_header(schema).flags;
    let full_format = if schema.format() == "+m" {
        let Some(ExportAnnotation::MapKeysSorted(sorted)) = annotations.next() else {
            return Err(super::invalid("Map C schema traversal disagrees with native schema"));
        };
        if sorted { flags |= Flags::MAP_KEYS_SORTED.bits(); }
        None
    } else if decimal_format(schema.format())?.is_some() {
        let Some(ExportAnnotation::Decimal(parameters)) = annotations.next() else {
            return Err(super::invalid("Decimal C schema traversal disagrees with native schema"));
        };
        if decimal_needs_extended_format(parameters) {
            let DecimalParameters { precision, scale, bit_width } = parameters;
            let text = if bit_width == 128 { format!("d:{precision},{scale}") } else { format!("d:{precision},{scale},{bit_width}") };
            Some(CString::new(text).map_err(|_| super::invalid("Invalid decimal C format"))?)
        } else { None }
    } else { None };
    Ok(SchemaAttachment { flags, full_format, _reservation: reservation })
}

/// # Safety
/// Self must have the layout and valid bit patterns of Arrow, including its release callback.
/// `RELEASE_OFFSET` must locate the aligned `Option<Release<Self::Arrow>>` field in that layout.
/// On a fresh export, slots must enumerate each child and present dictionary exactly once.
/// Each slot must stay readable and point to a distinct, exclusively owned Arrow subtree
/// that remains live while other subtrees are visited.
/// Empty must produce a released slot whose destructor does nothing.
/// View must preserve the original tree and borrow all backing from the original
/// or attachment, even when moved to another thread after its parent is gone.
/// It must leave release and private_data empty. Their accessors must return
/// the actual C fields without unwinding. The header itself must have no drop glue.
#[allow(unsafe_code)]
unsafe trait ExportHeader: Sized + 'static {
    const RELEASE_OFFSET: usize;
    type Source;
    type Arrow: Send + 'static;
    type Attachment: Send + 'static;

    fn export(source: &Self::Source) -> Result<Self::Arrow>;
    fn slots(&self) -> impl Iterator<Item = *const *mut Self::Arrow> + '_;
    fn release(&mut self) -> &mut Option<Release<Self::Arrow>>;
    fn empty() -> Self::Arrow;
    fn view(&self, attachment: &Self::Attachment) -> Self;
    fn private_data(&mut self) -> &mut *mut c_void;
}

// SAFETY: ArrayHeader mirrors ArrowArray field for field. FFI_ArrowArray::new
// owns its children and dictionary. The view copies only the data fields
// of that live tree. Empty owns nothing and the accessors borrow direct fields.
#[allow(unsafe_code)]
unsafe impl ExportHeader for ArrayHeader {
    const RELEASE_OFFSET: usize = std::mem::offset_of!(Self, release);
    type Source = ArrayData;
    type Arrow = FFI_ArrowArray;
    type Attachment = Arc<ArrayExport>;

    #[forbid(unsafe_code)]
    fn export(source: &ArrayData) -> Result<FFI_ArrowArray> { Ok(FFI_ArrowArray::new(source)) }

    #[forbid(unsafe_code)]
    fn slots(&self) -> impl Iterator<Item = *const *mut FFI_ArrowArray> + '_ {
        export_slots(self.children, self.n_children as usize, &self.dictionary)
    }

    #[forbid(unsafe_code)]
    fn release(&mut self) -> &mut Option<Release<Self::Arrow>> { &mut self.release }

    #[forbid(unsafe_code)]
    fn private_data(&mut self) -> &mut *mut c_void { &mut self.private_data }

    #[forbid(unsafe_code)]
    fn empty() -> Self::Arrow { FFI_ArrowArray::empty() }

    #[forbid(unsafe_code)]
    fn view(&self, _: &Self::Attachment) -> Self { self.borrowed() }
}

// SAFETY: SchemaHeader mirrors ArrowSchema field for field. Conversion from
// Schema owns its children and dictionary. The view's only replacement pointer
// comes from the attached CString, whose allocation stays put across moves.
// Empty owns nothing and the accessors borrow direct fields.
#[allow(unsafe_code)]
unsafe impl ExportHeader for SchemaHeader {
    const RELEASE_OFFSET: usize = std::mem::offset_of!(Self, release);
    type Source = Schema;
    type Arrow = FFI_ArrowSchema;
    type Attachment = SchemaAttachment;

    #[forbid(unsafe_code)]
    fn export(source: &Schema) -> Result<FFI_ArrowSchema> { FFI_ArrowSchema::try_from(source).map_err(arrow_error) }

    #[forbid(unsafe_code)]
    fn slots(&self) -> impl Iterator<Item = *const *mut FFI_ArrowSchema> + '_ {
        export_slots(self.children, self.n_children as usize, &self.dictionary)
    }

    #[forbid(unsafe_code)]
    fn release(&mut self) -> &mut Option<Release<Self::Arrow>> { &mut self.release }

    #[forbid(unsafe_code)]
    fn private_data(&mut self) -> &mut *mut c_void { &mut self.private_data }

    #[forbid(unsafe_code)]
    fn empty() -> Self::Arrow { FFI_ArrowSchema::empty() }

    #[forbid(unsafe_code)]
    fn view(&self, attachment: &Self::Attachment) -> Self {
        Self {
            flags: attachment.flags,
            format: attachment.full_format.as_ref().map_or(self.format, |text| text.as_ptr()),
            release: None,
            private_data: std::ptr::null_mut(),
            ..*self
        }
    }
}

#[cfg(test)]
#[test]
fn export_headers_match_arrow_release_and_private_fields() {
    let values = arrow_array::Int64Array::from(vec![1, 2]);
    let array = ArrayHeader::export(&values.to_data()).unwrap();
    let schema = SchemaHeader::export(&Schema::new(vec![
        arrow_schema::Field::new("values", DataType::Int64, false),
    ])).unwrap();
    let array_view = array_header(&array);
    let schema_view = schema_header(&schema);
    assert_eq!(array_view.private_data, array.private_data());
    assert_eq!(schema_view.private_data, schema.private_data());
    assert!(std::ptr::fn_addr_eq(array_view.release.unwrap(), array.release().unwrap()));
    assert!(std::ptr::fn_addr_eq(schema_view.release.unwrap(), schema.release().unwrap()));
    assert_eq!(array_view.slots().count(), 0);
    assert_eq!(schema_view.slots().count(), 1);
}

mod foreign {
    use std::ffi::CStr;
    use super::{FFI_ArrowSchema, Result, schema_header};
    use crate::boundary::check_extent;
    use super::super::{add, invalid};

    /// Only a producer borrow or a descendant of that borrow can supply this view.
    ///
    /// # Invariant
    /// The producer keeps the C Data tree immutable for `'a`.
    /// Each non-null format or name with an addressable first byte is readable
    /// through its first NUL in one immutable allocation within isize::MAX bytes.
    /// For non-null metadata the producer lends each addressable prefix and
    /// payload in one allocation, stopping at a negative count or length
    /// or before the first impossible extent.
    /// For an addressable child range, a non-null aligned slot array must
    /// contain that many readable pointers in one allocation.
    /// Every aligned non-null child and dictionary with an addressable header
    /// must satisfy this contract recursively.
    #[derive(Clone, Copy)]
    pub(super) struct ForeignSchema<'a>(&'a FFI_ArrowSchema);

    /// Validate the header address before lookup, then inspect release only
    /// after the statement and operation have been admitted.
    #[cfg(feature = "ephemeral")]
    pub(crate) struct ParameterInput<'a>(&'a FFI_ArrowSchema);

    #[cfg(feature = "ephemeral")]
    #[forbid(unsafe_code)]
    impl<'a> ParameterInput<'a> {
        pub(crate) fn new(pointer: crate::boundary::Argument<'a, *const FFI_ArrowSchema>) -> Result<Self> {
            pointer.input().map(Self)
        }

        pub(super) fn live(self) -> Result<ForeignSchema<'a>> {
            if self.0.release().is_none() {
                return Err(invalid("Arrow parameter schema has already been released"));
            }
            // Only the call boundary can supply the argument. Its live schema contract
            // covers the full immutable tree for the lifetime of this borrow.
            Ok(ForeignSchema(self.0))
        }
    }

    pub(super) use views::ExportLease;
    #[cfg(all(test, feature = "ephemeral"))]
    pub(crate) use views::ImportedRows;

    mod views {
        use super::{ForeignSchema, Result, invalid};
        #[cfg(feature = "ephemeral")]
        use crate::arrow::{BoundArguments, FFI_ArrowSchema, FundedBatch, copy_foreign_data_funded, declared_foreign_buffer_bytes};
        #[cfg(feature = "ephemeral")]
        use crate::arrow::{Array, FundedColumn, ReadableSqlArgumentSchema, RecordBatch, RecordBatchOptions, make_array};
        use crate::arrow::{Arc, DataType, ExportHeader, FFI_ArrowArray, MemoryBudget, MemoryReservation, Schema, StructArray};
        use crate::arrow::{array_header, arrow_error, charge_schema, checked_rows, from_ffi_and_data_type};
        use crate::arrow::{header, import_foreign_schema};
        use crate::boundary::{Headers, Rows};

        // Only a lease or a live array from Rows can supply a view.
        // Keep the lifetime-erasing conversion private to these two paths.
        struct View<H: ExportHeader>(H);

        impl<H: ExportHeader> View<H> {
            fn into_arrow(self) -> H::Arrow {
                const { assert!(!std::mem::needs_drop::<H>()); }
                // SAFETY: ExportHeader guarantees identical layout and validity.
                // H has no drop glue. Consuming the view transfers its sole lease
                // callback, or no ownership for a borrow held by Producer.
                #[allow(unsafe_code)]
                unsafe { std::ptr::from_ref(&self.0).cast::<H::Arrow>().read() }
            }
        }

        // Field order keeps the attachment funded until Arrow has released the entire subtree.
        pub(in crate::arrow) struct ExportLease<H: ExportHeader> {
            original: H::Arrow,
            attachment: H::Attachment,
        }

        impl<H: ExportHeader> ExportLease<H> {
            #[forbid(unsafe_code)]
            pub(in crate::arrow) fn install(slot: &mut H::Arrow, attachment: H::Attachment) {
                let original = std::mem::replace(slot, H::empty());
                let lease = Box::new(Self { original, attachment });
                let mut view = header::<H>(&lease.original).view(&lease.attachment);
                *view.release() = Some(Self::release);
                *view.private_data() = Box::into_raw(lease).cast();
                *slot = View(view).into_arrow();
            }

            #[forbid(unsafe_code)]
            fn detach(header: &mut H) -> Option<*mut Self> {
                header.release().take()?;
                Some(std::mem::replace(header.private_data(), std::ptr::null_mut()).cast())
            }

            #[forbid(unsafe_code)]
            fn release_once(reclaim: impl FnOnce() -> Option<Box<Self>>) {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(reclaim())));
            }

            /// # Safety
            /// A non-null pointer lends exclusive access to a header installed by this lease.
            /// While release is set, private_data still owns the unique box installed with it.
            #[allow(unsafe_code)]
            unsafe extern "C" fn release(pointer: *mut H::Arrow) {
                // SAFETY: H matches the exclusive C header. Only a live callback
                // owns the Box::into_raw pointer installed with it. Detachment
                // clears both fields before any destructor can reenter release.
                Self::release_once(move || unsafe {
                    let header = pointer.cast::<H>().as_mut()?;
                    let owner = Self::detach(header)?;
                    Some(Box::from_raw(owner))
                });
            }
        }

        #[cfg(test)]
        #[test]
        fn borrowed_view_preserves_storage_and_leaves_the_lease_on_the_export() {
            use arrow_array::{ArrayRef, Int64Array, RecordBatch};
            use crate::arrow::{FundedBatch, export_batch};

            let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None, Some(3)]));
            let batch = RecordBatch::try_from_iter([("values", values)]).unwrap();
            let memory = MemoryBudget::new(1 << 20);
            let funded = FundedBatch::admit_raw(batch, &memory).unwrap();
            let (array, schema) = export_batch(funded, &memory).unwrap();
            drop(schema);
            let owner = array.private_data();
            assert!(!owner.is_null());
            let release = array.release().unwrap();
            let charged = memory.used_bytes();
            assert!(charged > 0);

            let borrowed = View(array_header(&array).borrowed()).into_arrow();
            assert!(borrowed.release().is_none());
            assert!(borrowed.private_data().is_null());
            assert_eq!(borrowed.len(), 3);
            assert_eq!(borrowed.num_children(), 1);
            assert_eq!(array_header(&borrowed).children, array_header(&array).children);
            assert_eq!(array_header(&borrowed).buffers, array_header(&array).buffers);
            drop(borrowed);

            assert_eq!(array.private_data(), owner);
            assert!(std::ptr::fn_addr_eq(array.release().unwrap(), release));
            assert_eq!(memory.used_bytes(), charged);
            drop(array);
            assert_eq!(memory.used_bytes(), 0);
        }

        enum Producer<'a> {
            Borrowed { _array: &'a FFI_ArrowArray },
            #[cfg(feature = "ephemeral")]
            Retained,
        }

        /// Arrow's StructArray carries no lifetime for the buffers behind a borrowed header.
        /// Keep its views private and record how they may leave the call.
        pub(crate) struct ImportedRows<'a> {
            schema: Arc<Schema>,
            rows: StructArray,
            charge: Arc<MemoryReservation>,
            producer: Producer<'a>,
        }

        #[forbid(unsafe_code)]
        impl ImportedRows<'_> {
            pub(crate) fn write_to(self, write: &crate::durable::Write, table: &str) -> crate::fault::Answer<()> {
                let Self { schema, rows, charge: _charge, producer: _producer } = self;
                write.rows(table, &schema, rows)
            }

            #[cfg(feature = "ephemeral")]
            pub(crate) fn into_arguments(self) -> Result<BoundArguments> {
                let Self { schema, rows, charge, producer } = self;
                let memory = charge.budget();
                let arguments = ReadableSqlArgumentSchema::admit(Arc::clone(&schema), rows.columns(), memory)?;
                let batch = match producer {
                    Producer::Borrowed { .. } => {
                        let columns = rows.columns().iter().map(|column| {
                            let mut owners = Vec::new();
                            let data = copy_foreign_data_funded(column.to_data(), memory, &mut owners)?;
                            Ok(FundedColumn::from_funded_copies(make_array(data), owners))
                        }).collect::<Result<Vec<_>>>()?;
                        FundedBatch::from_columns(schema, columns, rows.len())?
                    }
                    Producer::Retained => {
                        let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
                        let reservation = memory.reserve(declared_foreign_buffer_bytes(rows.columns())?)?;
                        let batch = RecordBatch::try_new_with_options(schema, rows.columns().to_vec(), &options).map_err(arrow_error)?;
                        FundedBatch::admit_transport(batch, reservation, None)?
                    }
                };
                drop(rows);
                Ok(BoundArguments { arguments: arguments.bind(batch)?, _reservation: charge })
            }
        }

        impl<'a> Rows<'a, '_> {
            pub(crate) fn import(self, memory: &Arc<MemoryBudget>) -> Result<ImportedRows<'a>> {
                #[forbid(unsafe_code)]
                let (headers, charge, converted) = {
                    let headers = self.into_headers()?;
                    let (array, schema) = match &headers {
                        Headers::Borrowed(array, schema) => (*array, *schema),
                        #[cfg(feature = "ephemeral")]
                        Headers::Retained(array, schema) => (&**array, &**schema),
                    };
                    if array.release().is_none() || schema.release().is_none() {
                        return Err(invalid("Arrow bind inputs have already been released"));
                    }
                    // Only Rows can enter import. Its intact call signature guarantees
                    // a matching immutable producer tree while both headers are live.
                    let view = ForeignSchema(schema);
                    let charge = charge_schema(view, memory)?;
                    // Admission commits a retained pair even if conversion fails or unwinds.
                    // End the borrow and take both headers before propagating either outcome.
                    let converted = std::panic::catch_unwind(|| import_foreign_schema(view));
                    (headers, charge, converted)
                };

                #[cfg(feature = "ephemeral")]
                let _owned_schema;
                #[forbid(unsafe_code)]
                let (array, producer) = match headers {
                    Headers::Borrowed(array, _) => {
                        let view = View(array_header(array).borrowed());
                        (view.into_arrow(), Producer::Borrowed { _array: array })
                    }
                    #[cfg(feature = "ephemeral")]
                    Headers::Retained(array, schema) => {
                        let array = std::mem::replace(array, FFI_ArrowArray::empty());
                        _owned_schema = std::mem::replace(schema, FFI_ArrowSchema::empty());
                        (array, Producer::Retained)
                    }
                };
                #[forbid(unsafe_code)]
                let schema = Arc::new(converted.unwrap_or_else(|panic| std::panic::resume_unwind(panic))?);
                #[forbid(unsafe_code)]
                let data_type = DataType::Struct(schema.fields().clone());
                // SAFETY: Rows supplies a matched Arrow pair. The struct fields come
                // from that schema. The producer keeps the tree and buffers immutable
                // and live through the borrow or until Arrow invokes the transferred
                // release callback. ImportedRows keeps borrowed data within the call.
                #[allow(unsafe_code)]
                let imported = unsafe { from_ffi_and_data_type(array, data_type) };
                #[forbid(unsafe_code)]
                {
                    let rows = checked_rows(imported.map_err(arrow_error)?)?;
                    Ok(ImportedRows { schema, rows, charge, producer })
                }
            }
        }
    }

    impl<'a> ForeignSchema<'a> {
        /// # Safety
        /// The fixture must uphold the ForeignSchema invariant for the entire borrow.
        #[cfg(test)]
        #[allow(unsafe_code)]
        pub(super) unsafe fn borrow(schema: &'a FFI_ArrowSchema) -> Self {
            Self(schema)
        }

        pub(super) fn as_ffi(&self) -> &'a FFI_ArrowSchema { self.0 }

        fn strings(self) -> Result<[Option<&'a CStr>; 2]> {
            let header = schema_header(self.0);
            let pointers = [header.format, header.name];
            for pointer in pointers {
                check_extent(pointer, 1, "Arrow schema string exceeds addressable memory")?;
            }
            Ok(pointers.map(|pointer| {
                if pointer.is_null() { return None; }
                // SAFETY: after the first byte passes the extent check, the producer
                // lends the string through its NUL in one immutable allocation of
                // at most isize::MAX bytes for the tree borrow.
                #[allow(unsafe_code)]
                let text: &'a CStr = unsafe { CStr::from_ptr(pointer) };
                Some(text)
            }))
        }

        #[forbid(unsafe_code)]
        pub(super) fn string_lengths(self) -> Result<[usize; 2]> {
            Ok(self.strings()?.map(|text| text.map_or(0, |s| s.to_bytes().len())))
        }

        #[forbid(unsafe_code)]
        pub(super) fn format_and_name(self) -> Result<(&'a str, Option<&'a str>)> {
            let [format, name] = self.strings()?;
            let format = format.ok_or_else(|| invalid("Arrow schema format is null"))?;
            let format = format.to_str().map_err(|_| invalid("Arrow schema format is not UTF-8"))?;
            let name = name.map(CStr::to_str).transpose().map_err(|_| invalid("Arrow schema name is not UTF-8"))?;
            Ok((format, name))
        }

        pub(super) fn dictionary(self) -> Result<Option<Self>> {
            let dictionary = schema_header(self.0).dictionary;
            if dictionary.is_null() { return Ok(None); }
            if !dictionary.is_aligned() {
                return Err(invalid("Arrow schema dictionary is not aligned"));
            }
            check_extent(dictionary, 1, "Arrow schema dictionary exceeds addressable memory")?;
            Ok(self.0.dictionary().map(Self))
        }
    }

    pub(crate) use ranges::SchemaPrefix;

    #[forbid(unsafe_code)]
    mod ranges {
        use super::{FFI_ArrowSchema, ForeignSchema, Result, add, check_extent, invalid, schema_header};

        /// A prefix of one allocation in the borrowed tree. Only the child count
        /// and the sequential metadata decoder supply extents, never a visitor.
        pub(crate) struct SchemaPrefix<'a, T> {
            _owner: ForeignSchema<'a>,
            base: *const T,
            count: usize,
        }

        impl<T> SchemaPrefix<'_, T> {
            pub(crate) fn into_parts(self) -> (*const T, usize) { (self.base, self.count) }
        }

        impl<'a> ForeignSchema<'a> {
            pub(in super::super) fn visit_metadata(self, mut visit: impl FnMut(&[u8], bool) -> Result<()>) -> Result<()> {
                let base = schema_header(self.0).metadata.cast::<u8>();
                if base.is_null() { return Ok(()); }
                let mut offset = 0;
                let mut take = |length: usize| -> Result<&'a [u8]> {
                    const RANGE: &str = "Arrow metadata exceeds addressable memory";
                    let next = add(offset, length)?;
                    let prefix = SchemaPrefix { _owner: self, base, count: next }.borrow(RANGE)?;
                    let bytes = prefix.get(offset..).ok_or_else(|| invalid(RANGE))?;
                    offset = next;
                    Ok(bytes)
                };
                let prefix = |bytes: &[u8], error: &'static str| -> Result<usize> {
                    let word = i32::from_ne_bytes(bytes.try_into().map_err(|_| invalid(error))?);
                    usize::try_from(word).map_err(|_| invalid(error))
                };
                let count = prefix(take(size_of::<i32>())?, "Arrow metadata has a negative entry count")?;
                for _ in 0..count {
                    for is_key in [true, false] {
                        let length = prefix(take(size_of::<i32>())?, "Arrow metadata has a negative string length")?;
                        visit(take(length)?, is_key)?;
                    }
                }
                Ok(())
            }

            pub(in super::super) fn children(self) -> Result<impl Iterator<Item = Result<Self>> + 'a> {
                let header = schema_header(self.0);
                let count = usize::try_from(header.n_children)
                    .map_err(|_| invalid("Arrow schema nesting or child count is invalid"))?;
                let children = SchemaPrefix { _owner: self, base: header.children.cast_const(), count }
                    .borrow("Arrow schema child array exceeds addressable memory")?;
                Ok(children.iter().copied().enumerate().map(move |(index, child)| {
                    if child.is_null() { return Err(invalid("Arrow schema child is null")); }
                    if !child.is_aligned() { return Err(invalid("Arrow schema child is not aligned")); }
                    check_extent(child, 1, "Arrow schema child exceeds addressable memory")?;
                    Ok(Self(self.0.child(index)))
                }))
            }
        }
    }
}

use foreign::{ExportLease, ForeignSchema};
#[cfg(all(test, feature = "ephemeral"))]
pub(crate) use foreign::ImportedRows;
pub(crate) use foreign::SchemaPrefix;
#[cfg(feature = "ephemeral")]
pub(crate) use foreign::ParameterInput;

fn charge_schema(schema: ForeignSchema<'_>, memory: &Arc<MemoryBudget>) -> Result<Arc<MemoryReservation>> {
    memory.reserve(foreign_schema_bound(schema, 0)?)
}

#[forbid(unsafe_code)]
fn foreign_schema_bound(schema: ForeignSchema<'_>, depth: usize) -> Result<usize> {
    let header = schema_header(schema.as_ffi());
    if depth > 64 || header.n_children < 0 { return Err(super::invalid("Arrow schema nesting or child count is invalid")); }
    let mut bytes = 4096;
    for length in schema.string_lengths()? {
        bytes = super::add(bytes, super::mul(length, 8)?)?;
    }
    schema.visit_metadata(|text, _| {
        bytes = super::add(bytes, super::add(super::mul(text.len(), 8)?, 256)?)?;
        Ok(())
    })?;
    for child in schema.children()? {
        bytes = super::add(bytes, foreign_schema_bound(child?, depth + 1)?)?;
    }
    if let Some(dictionary) = schema.dictionary()? {
        bytes = super::add(bytes, foreign_schema_bound(dictionary, depth + 1)?)?;
    }
    Ok(bytes)
}

/// Arrow's schema parser can skip metadata on dictionary value nodes.
fn foreign_schema_needs_carrier(schema: ForeignSchema<'_>, dictionary_order: &mut Vec<bool>) -> Result<bool> {
    schema.visit_metadata(|text, is_key| {
        let text = std::str::from_utf8(text).map_err(|error| arrow_error(error.into()))?;
        if is_key && reserved_decimal_key(text) {
            return Err(super::invalid("External Arrow metadata uses a reserved decimal key"));
        }
        Ok(())
    })?;
    let (format, _) = schema.format_and_name()?;
    let mut needs_carrier = decimal_format(format)?.is_some_and(|decimal| {
        u8::try_from(decimal.precision).is_err()
            || i8::try_from(decimal.scale).is_err()
            || format.split(',').nth(2).is_some_and(|width| !matches!(width, "32" | "64" | "128" | "256"))
    });
    for child in schema.children()? {
        let child = child?;
        needs_carrier |= foreign_schema_needs_carrier(child, dictionary_order)?;
        if child.dictionary()?.is_some() { dictionary_order.push(child.as_ffi().dictionary_ordered()); }
    }
    if let Some(dictionary) = schema.dictionary()? {
        needs_carrier |= foreign_schema_needs_carrier(dictionary, dictionary_order)?;
    }
    Ok(needs_carrier)
}

#[cfg(feature = "ephemeral")]
pub(crate) struct BoundArguments {
    pub arguments: UploadedSqlArguments,
    pub _reservation: Arc<MemoryReservation>,
}

#[cfg(feature = "ephemeral")]
pub(crate) struct ParameterTypes {
    pub(crate) types: Vec<LogicalType>,
    _reservation: Arc<MemoryReservation>,
}

#[cfg(feature = "ephemeral")]
#[forbid(unsafe_code)]
impl ParameterInput<'_> {
    pub(crate) fn read_types(self, memory: &Arc<MemoryBudget>) -> Result<ParameterTypes> {
        let schema = self.live()?;
        let _import = charge_schema(schema, memory)?;
        let schema = import_foreign_schema(schema)?;
        let reservation = memory.reserve(rtdb_columnar::ipc::schema_translation_bound(&schema)?)?;
        let types = schema.fields().iter().map(|field| rtdb_columnar::from_field(field)).collect::<Result<_>>()?;
        Ok(ParameterTypes { types, _reservation: reservation })
    }
}

#[forbid(unsafe_code)]
fn checked_rows(imported: ArrayData) -> Result<StructArray> {
    let imported = normalize_foreign_rows(imported)?;
    imported.validate_full().map_err(arrow_error)?;
    let rows = StructArray::from(imported);
    if rows.null_count() > 0 { return Err(super::invalid("The bound record batch may not contain null rows")); }
    Ok(rows)
}

fn normalize_foreign_rows(data: ArrayData) -> Result<ArrayData> {
    if foreign_rows_need_selection(&data) {
        let rows = data.len();
        select_foreign_rows(data, 0, rows)
    } else {
        Ok(data)
    }
}

fn foreign_rows_need_selection(data: &ArrayData) -> bool {
    let needs_selection = match data.data_type() {
        DataType::Struct(_) => data.offset() != 0 || data.child_data().iter().any(|child| child.len() != data.len()),
        DataType::FixedSizeList(_, width) => {
            let expected = usize::try_from(*width).ok().and_then(|width| data.len().checked_mul(width));
            data.offset() != 0 || data.child_data().iter().any(|child| Some(child.len()) != expected)
        }
        _ => false,
    };
    needs_selection || data.child_data().iter().any(foreign_rows_need_selection)
}

fn select_foreign_rows(data: ArrayData, start: usize, len: usize) -> Result<ArrayData> {
    let (ty, rows, nulls, offset, buffers, children) = data.into_parts();
    if super::add(start, len)? > rows {
        return Err(super::invalid("Arrow record selection exceeds a child array"));
    }
    let offset = super::add(offset, start)?;
    let nulls = if start == 0 && len == rows { nulls } else { nulls.map(|nulls| nulls.slice(start, len)) };
    let child_window = match &ty {
        DataType::Struct(_) => Some((offset, len)),
        DataType::FixedSizeList(_, width) => {
            let width = usize::try_from(*width).map_err(|_| super::invalid("Arrow fixed-size list width is negative"))?;
            Some((super::mul(offset, width)?, super::mul(len, width)?))
        }
        _ => None,
    };
    let (offset, children) = if let Some((start, len)) = child_window {
        (0, children.into_iter().map(|child| select_foreign_rows(child, start, len)).collect::<Result<_>>()?)
    } else {
        (offset, children.into_iter().map(normalize_foreign_rows).collect::<Result<_>>()?)
    };
    ArrayData::builder(ty).len(len).nulls(nulls).buffers(buffers).offset(offset).child_data(children).build().map_err(arrow_error)
}

#[forbid(unsafe_code)]
fn import_foreign_schema(schema: ForeignSchema<'_>) -> Result<Schema> {
    let mut dictionary_order = Vec::new();
    let needs_carrier = foreign_schema_needs_carrier(schema, &mut dictionary_order)?;
    let mut decimals = Vec::new();
    let mut fields = Vec::new();
    let imported = if needs_carrier {
        let carrier = foreign_carrier(schema, &mut decimals, &mut fields)?;
        Schema::try_from(&carrier).map_err(arrow_error)?.with_metadata(schema.as_ffi().metadata().map_err(arrow_error)?)
    } else {
        Schema::try_from(schema.as_ffi()).map_err(arrow_error)?
    };
    if !needs_carrier && dictionary_order.iter().all(|&ordered| !ordered) { return Ok(imported); }

    let mut decimals = decimals.into_iter();
    let mut fields = fields.into_iter();
    let mut dictionary_order = dictionary_order.into_iter();
    let imported = rtdb_columnar::map_schema_fields(&imported, |mut field| {
        if needs_carrier {
            let source = fields.next().ok_or_else(|| super::invalid("Arrow C field traversal disagrees with native schema"))?;
            field.set_metadata(source.as_ffi().metadata().map_err(arrow_error)?);
        }
        if needs_carrier && rtdb_storage_encoding::decimal_arrow::decimal_parameters(field.data_type()).is_some() {
            let parameters = decimals.next().ok_or_else(|| super::invalid("Decimal C schema traversal disagrees with native schema"))?;
            field = rtdb_storage_encoding::decimal_arrow::with_decimal_parameters(field, parameters)?;
        }
        if field.dict_is_ordered().is_some() {
            let ordered = dictionary_order.next().ok_or_else(|| super::invalid("Dictionary C schema traversal disagrees with native schema"))?;
            field = field.with_dict_is_ordered(ordered);
        }
        Ok(field)
    })?;
    if fields.next().is_some() || decimals.next().is_some() || dictionary_order.next().is_some() {
        return Err(super::invalid("Unused Arrow C import annotations"));
    }
    Ok(imported)
}

#[cfg(feature = "ephemeral")]
fn declared_foreign_buffer_bytes(columns: &[arrow_array::ArrayRef]) -> Result<usize> {
    fn visit(data: &ArrayData, seen: &mut Vec<(usize, usize)>, total: &mut usize) -> Result<()> {
        let mut add_buf = |buffer: &Buffer| -> Result<()> {
            if buffer.capacity() == 0 {
                return Ok(());
            }
            let key = (buffer.data_ptr().as_ptr() as usize, buffer.capacity());
            if !seen.contains(&key) {
                seen.push(key);
                *total = super::add(*total, buffer.capacity())?;
            }
            Ok(())
        };
        for buffer in data.buffers() {
            add_buf(buffer)?;
        }
        if let Some(nulls) = data.nulls() {
            add_buf(nulls.buffer())?;
        }
        for child in data.child_data() {
            visit(child, seen, total)?;
        }
        Ok(())
    }
    let mut seen = Vec::new();
    let mut total = 0usize;
    for column in columns {
        visit(&column.to_data(), &mut seen, &mut total)?;
    }
    Ok(total)
}

/// Copies foreign buffers into funded allocations, collecting each copy's owner.
#[cfg(feature = "ephemeral")]
fn copy_foreign_data_funded(
    data: ArrayData, memory: &Arc<MemoryBudget>, owners: &mut Vec<Arc<rtdb_columnar::FundedAllocation>>,
) -> Result<ArrayData> {
    let mut copy = |bytes: &[u8]| -> Result<Buffer> {
        let (buffer, owner) = rtdb_columnar::ipc::copy_into_funded_ipc_body(bytes, memory, None)?;
        owners.extend(owner);
        Ok(buffer)
    };
    let buffers = data.buffers().iter().map(|buffer| copy(buffer.as_slice())).collect::<Result<Vec<_>>>()?;
    let nulls = data
        .nulls()
        .map(|nulls| -> Result<NullBuffer> {
            let buffer = copy(nulls.buffer().as_slice())?;
            Ok(NullBuffer::new(BooleanBuffer::new(buffer, nulls.offset(), nulls.len())))
        })
        .transpose()?;
    let children = data
        .child_data()
        .iter()
        .map(|child| copy_foreign_data_funded(child.clone(), memory, owners))
        .collect::<Result<Vec<_>>>()?;
    data.into_builder()
        .buffers(buffers)
        .child_data(children)
        .nulls(nulls)
        .build()
        .map_err(arrow_error)
}

fn decimal_format(format: &str) -> Result<Option<DecimalParameters>> {
    let Some(decimal) = format.strip_prefix("d:") else { return Ok(None); };
    let mut parts = decimal.split(',');
    let precision = parts.next().and_then(|part| part.parse::<i32>().ok()).ok_or_else(|| super::invalid("Invalid decimal C precision"))?;
    let scale = parts.next().and_then(|part| part.parse::<i32>().ok()).ok_or_else(|| super::invalid("Invalid decimal C scale"))?;
    let width = parts.next().map(|part| part.parse::<u16>().map_err(|_| super::invalid("Invalid decimal C width"))).transpose()?.unwrap_or(128);
    if parts.next().is_some() || !matches!(width, 32 | 64 | 128 | 256) { return Err(super::invalid("Invalid decimal C format")); }
    Ok(Some(DecimalParameters { precision, scale, bit_width: width }))
}

fn decimal_needs_extended_format(parameters: DecimalParameters) -> bool {
    u8::try_from(parameters.precision).is_err() || i8::try_from(parameters.scale).is_err()
}

/// The carrier supplies only the physical schema. Keep the producer fields in
/// map_schema_fields order so metadata goes directly onto the native fields.
/// A dictionary value is a data type, but its children are fields.
#[forbid(unsafe_code)]
fn foreign_carrier<'a>(
    schema: ForeignSchema<'a>, decimals: &mut Vec<DecimalParameters>, fields: &mut Vec<ForeignSchema<'a>>,
) -> Result<FFI_ArrowSchema> {
    let children = schema.children()?.map(|child| {
        let child = child?;
        let carrier = foreign_carrier(child, decimals, fields)?;
        fields.push(child);
        Ok(carrier)
    }).collect::<Result<Vec<_>>>()?;
    let dictionary = schema.dictionary()?.map(|dictionary| foreign_carrier(dictionary, decimals, fields)).transpose()?;
    let (format, name) = schema.format_and_name()?;
    let format = match decimal_format(format)? {
        Some(parameters) => {
            decimals.push(parameters);
            let precision = rtdb_storage_encoding::decimal_arrow::decimal_storage_precision(parameters.precision);
            let scale = rtdb_storage_encoding::decimal_arrow::decimal_storage_scale(parameters.scale);
            if parameters.bit_width == 128 { format!("d:{precision},{scale}") }
            else { format!("d:{precision},{scale},{}", parameters.bit_width) }
        }
        None => format.to_owned(),
    };
    let mut carrier = FFI_ArrowSchema::try_new(&format, children, dictionary).map_err(arrow_error)?;
    if let Some(name) = name { carrier = carrier.with_name(name).map_err(arrow_error)?; }
    if let Some(flags) = schema.as_ffi().flags() { carrier = carrier.with_flags(flags).map_err(arrow_error)?; }
    Ok(carrier)
}
fn reserved_decimal_key(key: &str) -> bool { matches!(key, rtdb_storage_encoding::decimal_arrow::INTERNAL_DECIMAL_PRECISION_KEY | rtdb_storage_encoding::decimal_arrow::INTERNAL_DECIMAL_SCALE_KEY) }

#[cfg(test)]
#[test]
#[allow(unsafe_code)]
fn c_schema_rejects_impossible_extents_and_invalid_pointers_before_borrowing_descendants() {
    let mut missing = std::ptr::null_mut::<FFI_ArrowSchema>();
    let mut unaligned = std::ptr::without_provenance_mut::<FFI_ArrowSchema>(1);
    let mut wrapping = std::ptr::without_provenance_mut::<FFI_ArrowSchema>(usize::MAX - (align_of::<FFI_ArrowSchema>() - 1));
    let wrapping_slots = std::ptr::without_provenance_mut(usize::MAX - (align_of::<*mut FFI_ArrowSchema>() - 1));
    let null = std::ptr::null_mut();
    let too_many = (isize::MAX as usize / size_of::<*mut FFI_ArrowSchema>()) as i64 + 1;
    for (count, slots, dictionary) in [
        (-1, &raw mut missing, null),
        (too_many, &raw mut missing, null),
        (1, std::ptr::null_mut(), null),
        (1, std::ptr::without_provenance_mut(1), null),
        (1, wrapping_slots, null),
        (1, &raw mut wrapping, null),
        (1, &raw mut missing, null),
        (1, &raw mut unaligned, null),
        (0, std::ptr::null_mut(), unaligned),
        (0, std::ptr::null_mut(), wrapping),
    ] {
        let mut schema = FFI_ArrowSchema::empty();
        // SAFETY: the empty C header has no release callback. Every addressable,
        // aligned, non-null slot array has one live slot and no live descendants.
        let root = unsafe {
            let header = &mut *std::ptr::from_mut(&mut schema).cast::<SchemaHeader>();
            header.n_children = count;
            header.children = slots;
            header.dictionary = dictionary;
            ForeignSchema::borrow(&schema)
        };
        assert!(foreign_schema_bound(root, 0).is_err());
        assert!(foreign_carrier(root, &mut Vec::new(), &mut Vec::new()).is_err());
    }
}

#[cfg(test)]
#[test]
#[allow(unsafe_code)]
fn c_schema_checks_child_extent_before_nullness_and_alignment() {
    let too_many = (isize::MAX as usize / size_of::<*mut FFI_ArrowSchema>()) as i64 + 1;
    let extent = "Arrow schema child array exceeds addressable memory";
    for (count, slots, expected) in [
        (too_many, std::ptr::null_mut(), extent),
        (1, std::ptr::without_provenance_mut(usize::MAX), extent),
        (1, std::ptr::null_mut(), "Arrow schema children pointer is null"),
        (1, std::ptr::without_provenance_mut(1), "Arrow schema children pointer is not aligned"),
    ] {
        let mut schema = FFI_ArrowSchema::empty();
        // SAFETY: the empty header owns nothing. None of the slot ranges
        // is simultaneously addressable, aligned and non-null.
        let root = unsafe {
            let header = &mut *std::ptr::from_mut(&mut schema).cast::<SchemaHeader>();
            header.n_children = count;
            header.children = slots;
            ForeignSchema::borrow(&schema)
        };
        let error = root.children().err().unwrap();
        assert_eq!(error.code, crate::errors::INVALID_ARGUMENT);
        assert_eq!(error.message.as_deref(), Some(expected));
    }
}

#[cfg(test)]
#[test]
#[allow(unsafe_code)]
fn c_schema_empty_ranges_ignore_unused_child_addresses_and_stop_after_the_count() {
    let zero = 0i32.to_ne_bytes();
    for slots in [std::ptr::null_mut(), std::ptr::without_provenance_mut(usize::MAX)] {
        let mut schema = FFI_ArrowSchema::empty();
        // SAFETY: the empty header has no release callback or child slots.
        // The live count word is the entire metadata allocation.
        let root = unsafe {
            let header = &mut *std::ptr::from_mut(&mut schema).cast::<SchemaHeader>();
            header.n_children = 0;
            header.children = slots;
            header.metadata = zero.as_ptr().cast();
            ForeignSchema::borrow(&schema)
        };
        assert!(root.children().unwrap().next().is_none());
        root.visit_metadata(|_, _| panic!("zero entries")).unwrap();
        assert!(foreign_schema_bound(root, 0).is_ok());
    }
}

#[cfg(test)]
#[test]
#[allow(unsafe_code)]
fn c_schema_children_borrow_each_slot_in_order_and_stop_at_leaves() {
    let children = ["i", "u"].map(|format| FFI_ArrowSchema::try_new(format, vec![], None).unwrap());
    let schema = FFI_ArrowSchema::try_new("+s", children.into(), None).unwrap();
    // SAFETY: the live root owns both leaves and their pointer array throughout traversal.
    let root = unsafe { ForeignSchema::borrow(&schema) };
    let mut children = root.children().unwrap();
    for index in 0..2 {
        let child = children.next().unwrap().unwrap();
        assert!(std::ptr::eq(child.as_ffi(), schema.child(index)));
        assert!(child.children().unwrap().next().is_none());
    }
    assert!(children.next().is_none());
}

#[cfg(test)]
#[test]
#[allow(unsafe_code)]
fn c_schema_depth_counts_both_the_child_and_its_dictionary() {
    let memory = MemoryBudget::new(1 << 20);
    let field = arrow_schema::Field::new_dictionary("key", DataType::Int8, DataType::Utf8, false);
    let schema = Schema::new(vec![field]);
    let exported = export_schema(&schema, &memory).unwrap();
    // SAFETY: the live export owns the child and its dictionary through both traversals.
    let root = unsafe { ForeignSchema::borrow(&exported) };
    assert!(foreign_schema_bound(root, 62).is_ok());
    assert!(foreign_schema_bound(root, 63).is_err());
    assert_eq!(import_foreign_schema(root).unwrap(), schema);
}

#[cfg(test)]
#[test]
#[allow(unsafe_code)]
fn c_schema_rejects_wrapping_metadata_before_reading_the_count() {
    let mut schema = FFI_ArrowSchema::empty();
    // SAFETY: the empty header has no release callback and the first
    // four-byte prefix already exceeds the address space.
    let root = unsafe {
        (*std::ptr::from_mut(&mut schema).cast::<SchemaHeader>()).metadata = std::ptr::without_provenance(usize::MAX - 2);
        ForeignSchema::borrow(&schema)
    };
    assert!(foreign_schema_bound(root, 0).is_err());
}

#[cfg(test)]
#[test]
#[allow(unsafe_code)]
fn c_schema_metadata_stops_at_the_first_negative_prefix() {
    let one = 1i32.to_ne_bytes();
    let negative = (-1i32).to_ne_bytes();
    for (metadata, expected_keys) in [
        (negative.to_vec(), 0),
        ([one.as_slice(), negative.as_slice()].concat(), 0),
        ([one.as_slice(), one.as_slice(), b"k".as_slice(), negative.as_slice()].concat(), 1),
    ] {
        let mut schema = FFI_ArrowSchema::empty();
        // SAFETY: the empty header has no release callback. The live byte vector
        // contains every declared field through the invalid prefix, inclusive.
        let root = unsafe {
            (*std::ptr::from_mut(&mut schema).cast::<SchemaHeader>()).metadata = metadata.as_ptr().cast();
            ForeignSchema::borrow(&schema)
        };
        let mut keys = 0;
        let result = root.visit_metadata(|text, is_key| {
            assert!(is_key);
            assert_eq!(text, b"k");
            keys += 1;
            Ok(())
        });
        assert!(result.is_err());
        assert_eq!(keys, expected_keys);
    }
}

#[cfg(test)]
#[test]
#[allow(unsafe_code)]
fn c_schema_metadata_visits_binary_and_empty_fields_in_wire_order() {
    let mut metadata = 2i32.to_ne_bytes().to_vec();
    let fields = [b"a".as_slice(), b"\0\xff", b"xyz", b""];
    for field in fields {
        metadata.extend_from_slice(&(field.len() as i32).to_ne_bytes());
        metadata.extend_from_slice(field);
    }
    let mut schema = FFI_ArrowSchema::empty();
    // SAFETY: the empty header has no release callback and the immutable vector
    // holds both complete entries for the entire visit.
    let root = unsafe {
        (*std::ptr::from_mut(&mut schema).cast::<SchemaHeader>()).metadata = metadata.as_ptr().cast();
        ForeignSchema::borrow(&schema)
    };
    let mut expected = fields.into_iter().enumerate();
    root.visit_metadata(|bytes, is_key| {
        let (index, field) = expected.next().unwrap();
        assert_eq!(is_key, index % 2 == 0);
        assert_eq!(bytes, field);
        Ok(())
    }).unwrap();
    assert!(expected.next().is_none());
}

#[cfg(test)]
#[test]
#[allow(unsafe_code)]
fn c_schema_rejects_wrapping_strings_before_charging_or_conversion() {
    let wrapping = std::ptr::without_provenance::<c_char>(usize::MAX);
    for (format, name) in [(wrapping, std::ptr::null()), (c"+s".as_ptr(), wrapping)] {
        let mut schema = FFI_ArrowSchema::empty();
        // SAFETY: the empty header owns nothing. Each string is absent, static
        // or has no addressable first byte.
        let root = unsafe {
            let header = &mut *std::ptr::from_mut(&mut schema).cast::<SchemaHeader>();
            header.format = format;
            header.name = name;
            ForeignSchema::borrow(&schema)
        };
        assert_eq!(foreign_schema_bound(root, 0).unwrap_err().code, crate::errors::INVALID_ARGUMENT);
        assert_eq!(import_foreign_schema(root).unwrap_err().code, crate::errors::INVALID_ARGUMENT);
    }
}

#[cfg(test)]
#[test]
#[allow(unsafe_code)]
fn c_schema_charges_raw_strings_then_refuses_missing_format_or_invalid_utf8() {
    let bad = c"\xff".as_ptr();
    let absent = std::ptr::null();
    for (format, name) in [(absent, absent), (bad, absent), (c"+s".as_ptr(), bad)] {
        let mut schema = FFI_ArrowSchema::empty();
        // SAFETY: both pointers are null or static NUL-terminated strings.
        // The empty header has no release callback or descendants.
        let root = unsafe {
            let header = &mut *std::ptr::from_mut(&mut schema).cast::<SchemaHeader>();
            header.format = format;
            header.name = name;
            ForeignSchema::borrow(&schema)
        };
        assert!(foreign_schema_bound(root, 0).is_ok());
        assert_eq!(import_foreign_schema(root).unwrap_err().code, crate::errors::INVALID_ARGUMENT);
        assert_eq!(foreign_carrier(root, &mut Vec::new(), &mut Vec::new()).unwrap_err().code, crate::errors::INVALID_ARGUMENT);
    }
}

#[cfg(test)]
#[test]
#[allow(unsafe_code)]
fn c_schema_bound_charges_format_and_name_bytes_without_terminators() {
    let empty = FFI_ArrowSchema::empty();
    let unnamed = FFI_ArrowSchema::try_new("i", vec![], None).unwrap();
    let named = FFI_ArrowSchema::try_new("i", vec![], None).unwrap().with_name("é").unwrap();
    let charge = |schema: &FFI_ArrowSchema| {
        // SAFETY: the three local headers own their strings or have null
        // pointers, and none has metadata, children or a dictionary.
        let view = unsafe { ForeignSchema::borrow(schema) };
        foreign_schema_bound(view, 0).unwrap()
    };
    assert_eq!(charge(&unnamed) - charge(&empty), 8);
    assert_eq!(charge(&named) - charge(&unnamed), 2 * 8);
}

#[cfg(test)]
#[test]
#[allow(unsafe_code)]
fn c_schema_bound_counts_empty_and_unaligned_metadata_across_entries() {
    let memory = MemoryBudget::new(1 << 20);
    let plain = export_schema(&Schema::empty(), &memory).unwrap();
    let schema = Schema::empty().with_metadata([("a", ""), ("xyz", "value")]);
    let exported = export_schema(&schema, &memory).unwrap();

    // SAFETY: both exported schemas own their metadata for the duration of the reads.
    let baseline = foreign_schema_bound(unsafe { ForeignSchema::borrow(&plain) }, 0).unwrap();
    // SAFETY: the export is still live and immutable.
    let bound = foreign_schema_bound(unsafe { ForeignSchema::borrow(&exported) }, 0).unwrap();
    assert_eq!(bound - baseline, 4 * 256 + (1 + 3 + 5) * 8);
}

#[cfg(test)]
#[test]
#[allow(unsafe_code)]
fn c_schema_projection_borrows_ordinary_schemas_and_shares_unedited_fields() {
    use arrow_schema::Field;

    let standard = Arc::new(Field::new("standard", DataType::Decimal64(5, -2), false)
        .with_metadata([("units", "USD")]));
    let ordinary = Schema::new(vec![Arc::clone(&standard)]);
    let mut annotations = Vec::new();
    let projected = prepare_export_schema(&ordinary, &mut annotations).unwrap();
    assert!(matches!(projected, Cow::Borrowed(schema) if std::ptr::eq(schema, &ordinary)));

    let dict_type = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Decimal256(1, 1)));
    let dictionary = rtdb_storage_encoding::decimal_arrow::with_decimal_parameters(
        Field::new("dictionary", dict_type, true).with_dict_is_ordered(true)
            .with_metadata([("units", "EUR")]),
        DecimalParameters { precision: 256, scale: -129, bit_width: 256 },
    ).unwrap();
    let nested = Field::new_struct("nested", vec![Arc::clone(&standard), Arc::new(dictionary)], false)
        .with_metadata([("group", "prices")]);
    let schema = Schema::new_with_metadata(vec![nested], [("source", "test")]);
    annotations.clear();
    let projected = prepare_export_schema(&schema, &mut annotations).unwrap();
    let DataType::Struct(children) = projected.field(0).data_type() else { panic!("Expected a struct"); };
    assert!(Arc::ptr_eq(&children[0], &standard));

    let memory = MemoryBudget::new(1 << 20);
    let exported = export_schema(&schema, &memory).unwrap();
    // SAFETY: the export owns every node until after import finishes.
    let root = unsafe { ForeignSchema::borrow(&exported) };
    let mut fields = Vec::new();
    let carrier = foreign_carrier(root, &mut Vec::new(), &mut fields).unwrap();
    assert!(carrier.metadata().unwrap().is_empty());
    assert!(carrier.child(0).metadata().unwrap().is_empty());
    assert!(carrier.child(0).child(1).metadata().unwrap().is_empty());
    assert_eq!(import_foreign_schema(root).unwrap(), schema);
    assert_eq!(exported.metadata().unwrap(), std::collections::HashMap::from(schema.metadata()));
    let nested = exported.child(0);
    assert_eq!(nested.child(0).format(), "d:5,-2,64");
    assert_eq!(nested.child(0).metadata().unwrap(), std::collections::HashMap::from(standard.metadata()));
    let dictionary = nested.child(1);
    assert_eq!(dictionary.name(), Some("dictionary"));
    assert!(dictionary.dictionary_ordered() && dictionary.nullable());
    assert_eq!(dictionary.metadata().unwrap(), std::collections::HashMap::from([("units".to_owned(), "EUR".to_owned())]));
    // SAFETY: the live export owns this dictionary slot exclusively until the move.
    let values = unsafe { FFI_ArrowSchema::from_raw(schema_header(dictionary).dictionary) };
    drop(exported);
    assert!(memory.used_bytes() > 0);
    std::thread::spawn(move || {
        assert_eq!(values.format(), "d:256,-129,256");
        drop(values);
    }).join().unwrap();
    assert_eq!(memory.used_bytes(), 0);
}

#[cfg(test)]
#[test]
#[allow(unsafe_code)]
fn c_schema_import_preserves_dictionary_ordering() {
    use arrow_schema::Field;

    let memory = MemoryBudget::new(1 << 20);
    let unordered = Field::new_dictionary("unordered", DataType::Int8, DataType::Utf8, false);
    let text = Field::new_dictionary("ordered", DataType::Int8, DataType::Utf8, true).with_dict_is_ordered(true);
    let decimal = rtdb_storage_encoding::decimal_arrow::with_decimal_parameters(
        Field::new_dictionary("ordered", DataType::Int8, DataType::Decimal256(1, 1), true).with_dict_is_ordered(true),
        DecimalParameters { precision: 300, scale: -129, bit_width: 256 },
    ).unwrap();
    for ordered in [text, decimal] {
        let schema = Schema::new(vec![Field::new_struct("record", vec![unordered.clone(), ordered], false)]);
        let exported = export_schema(&schema, &memory).unwrap();

        // SAFETY: the export owns the complete schema tree throughout import.
        let imported = import_foreign_schema(unsafe { ForeignSchema::borrow(&exported) }).unwrap();

        assert_eq!(imported, schema);
        let DataType::Struct(fields) = imported.field(0).data_type() else { panic!("Expected imported record"); };
        assert_eq!(fields[0].dict_is_ordered(), Some(false));
        assert_eq!(fields[1].dict_is_ordered(), Some(true));
        let reexported = export_schema(&imported, &memory).unwrap();
        assert!(!reexported.child(0).child(0).dictionary_ordered());
        assert!(reexported.child(0).child(1).dictionary_ordered());
    }
    assert_eq!(memory.used_bytes(), 0);
}

#[cfg(test)]
#[test]
#[allow(unsafe_code)]
fn c_schema_preserves_nested_map_key_ordering() {
    use arrow_schema::Field;

    let value = rtdb_storage_encoding::decimal_arrow::with_decimal_parameters(
        Field::new("value", DataType::Decimal128(1, 1), true),
        DecimalParameters { precision: 300, scale: -129, bit_width: 128 },
    ).unwrap();
    let inner = Field::new_map("inner", "entries", Field::new("key", DataType::Utf8, false), value, true, true);
    let outer = Field::new_map("outer", "entries", Field::new("key", DataType::Int64, false), inner, false, false);
    let schema = Schema::new(vec![Field::new_struct("record", vec![outer], true)]);
    let memory = MemoryBudget::new(1 << 20);

    let exported = export_schema(&schema, &memory).unwrap();

    let outer = exported.child(0).child(0);
    assert!(!outer.map_keys_sorted());
    assert!(!outer.nullable());
    let inner = outer.child(0).child(1);
    assert!(inner.map_keys_sorted());
    assert!(inner.nullable());
    assert_eq!(inner.child(0).child(1).format(), "d:300,-129");
    // SAFETY: the export owns the complete schema tree throughout import.
    assert_eq!(import_foreign_schema(unsafe { ForeignSchema::borrow(&exported) }).unwrap(), schema);
    drop(exported);
    assert_eq!(memory.used_bytes(), 0);
}

#[cfg(test)]
#[test]
fn refused_parent_releases_children_with_replaced_decimal_formats() {
    let schema = Schema::new(vec![arrow_schema::Field::new("amount", DataType::Decimal256(5, 2), false)]);
    let memory = MemoryBudget::new(1 << 20);
    let reservation = memory.reserve(schema_bound(&schema).unwrap()).unwrap();
    let mut annotations = std::iter::once(ExportAnnotation::Decimal(DecimalParameters {
        precision: 300, scale: -129, bit_width: 256,
    }));
    let mut reached_parent = false;
    let result = export_tree::<SchemaHeader>(&schema, |node| {
        if node.format() == "+s" {
            reached_parent = true;
            assert_eq!(node.child(0).format(), "d:300,-129,256");
            assert_eq!(Arc::strong_count(&reservation), 2);
            return Err(super::invalid("Refused parent"));
        }
        schema_attachment(node, Arc::clone(&reservation), &mut annotations)
    });
    assert!(reached_parent);
    assert!(result.is_err());
    assert_eq!(Arc::strong_count(&reservation), 1);
    drop(reservation);
    assert_eq!(memory.used_bytes(), 0);
}

#[cfg(test)]
#[test]
fn refused_dictionary_releases_its_values_and_the_preceding_sibling() {
    use arrow_schema::Field;

    let schema = Schema::new(vec![
        Field::new("first", DataType::Int64, false),
        Field::new_dictionary("codes", DataType::Int8, DataType::Utf8, false),
        Field::new("last", DataType::Int64, false),
    ]);
    let memory = MemoryBudget::new(1 << 20);
    let reservation = memory.reserve(schema_bound(&schema).unwrap()).unwrap();
    let mut formats = Vec::new();
    let result = export_tree::<SchemaHeader>(&schema, |node| {
        formats.push(node.format().to_owned());
        if node.name() == Some("codes") {
            assert_eq!(Arc::strong_count(&reservation), 3);
            assert_eq!(node.dictionary().unwrap().format(), "u");
            return Err(super::invalid("Refused dictionary"));
        }
        schema_attachment(node, Arc::clone(&reservation), &mut std::iter::empty())
    });
    assert!(result.is_err());
    assert_eq!(formats, ["l", "u", "c"]);
    assert_eq!(Arc::strong_count(&reservation), 1);
    drop(reservation);
    assert_eq!(memory.used_bytes(), 0);
}

#[cfg(test)]
#[test]
fn failed_schema_export_releases_earlier_leases_and_stops_before_the_parent() {
    use arrow_schema::Field;

    let schema = Schema::new(vec![
        Field::new("first", DataType::Int64, false),
        Field::new("missing", DataType::Decimal128(5, 2), false),
        Field::new("last", DataType::Int64, false),
    ]);
    let memory = MemoryBudget::new(1 << 20);
    let reservation = memory.reserve(schema_bound(&schema).unwrap()).unwrap();
    let mut visited = Vec::new();
    let result = export_tree::<SchemaHeader>(&schema, |node| {
        visited.push(node.name().unwrap_or_default().to_owned());
        if node.name() == Some("missing") {
            assert_eq!(Arc::strong_count(&reservation), 2);
        }
        schema_attachment(node, Arc::clone(&reservation), &mut std::iter::empty())
    });
    assert!(result.is_err());
    assert_eq!(visited, ["first", "missing"]);
    drop(reservation);
    assert_eq!(memory.used_bytes(), 0);
}

#[cfg(test)]
#[test]
fn c_schema_export_rejects_reserved_decimal_annotations_on_non_decimal_fields() {
    use arrow_schema::Field;

    let memory = MemoryBudget::new(1 << 20);
    let child = Field::new("item", DataType::Int64, false).with_metadata([
        (rtdb_storage_encoding::decimal_arrow::INTERNAL_DECIMAL_SCALE_KEY, "-129"),
    ]);
    let schema = Schema::new(vec![Field::new_list("values", child, false)]);
    assert_eq!(export_schema(&schema, &memory).unwrap_err().code.name, "rtdb/decimal-metadata");
    assert_eq!(memory.used_bytes(), 0);
}

#[cfg(test)]
#[test]
fn borrowed_header_shares_storage_without_copying_release_ownership() {
    let values = arrow_array::Int64Array::from(vec![Some(1), None, Some(3)]);
    let array = FFI_ArrowArray::new(&values.to_data());
    let original = array_header(&array);
    let borrowed = array_header(&array).borrowed();
    assert!(original.release.is_some());
    assert!(!original.private_data.is_null());
    assert!(borrowed.release.is_none());
    assert!(borrowed.private_data.is_null());
    assert_eq!((borrowed.length, borrowed.null_count, borrowed.offset), (3, 1, 0));
    assert_eq!(borrowed.n_buffers, original.n_buffers);
    assert_eq!(borrowed.buffers, original.buffers);
}

#[cfg(test)]
#[test]
#[cfg(feature = "ephemeral")]
#[allow(unsafe_code)]
fn c_data_import_funds_copied_and_retained_buffers_and_releases_on_drop() {
    use arrow_array::{ArrayRef, Int64Array, StringArray};
    use arrow_schema::Field;

    let schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int64, false),
        Field::new("s", DataType::Utf8, true),
    ]));
    let source = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![10, 20, 30])) as ArrayRef,
            Arc::new(StringArray::from(vec![Some("a"), None, Some("ccc")])) as ArrayRef,
        ],
    )
    .unwrap();

    for retain in [false, true] {
        let export_memory = MemoryBudget::new(1 << 20);
        let import_memory = MemoryBudget::new(1 << 20);
        let owned = FundedBatch::admit_raw(source.clone(), &export_memory).unwrap();
        let (mut c_array, mut c_schema) = export_batch(owned, &export_memory).unwrap();

        // SAFETY: the pair comes from one live export and owns its buffers through release.
        let input = unsafe {
            if retain {
                crate::boundary::Rows::retained(&mut c_array, &mut c_schema)
            } else {
                crate::boundary::Rows::borrowed(&c_array, &c_schema)
            }
        };
        let bound = input.import(&import_memory).unwrap().into_arguments().unwrap();
        assert_eq!((c_array.release().is_none(), c_schema.release().is_none()), (retain, retain));
        drop((c_array, c_schema));
        assert_eq!(bound.arguments.single_page().unwrap().as_record_batch().schema_ref(), &schema);
        assert!(import_memory.used_bytes() > 0);
        if !retain {
            assert_eq!(export_memory.used_bytes(), 0);
        } else {
            assert!(export_memory.used_bytes() > 0);
        }
        drop(bound);
        assert_eq!(export_memory.used_bytes(), 0);
        assert_eq!(import_memory.used_bytes(), 0);
    }
}
