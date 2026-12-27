use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_buffer::{Buffer, MutableBuffer};
use rtdb_arrow_ipc::reader::{
    BufferAllocator, read_dictionary_values_funded, read_record_batch_funded,
};
use arrow_schema::{ArrowError, Schema, SchemaRef};
use rtdb_budget::credit::{Credit, FundedVec, try_funded_vec_with_capacity, try_resize};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::error::{Anomaly, Result};

use crate::charge_step::{self, Keeper};
use crate::funded::{
    AlignedBlock64, FundedAllocation, FundedBatch, FundedColumn, FundedCustody, visit_data_buffers,
};

pub mod framing;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod ipc_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod message_frame;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod message_place;

use ipc_step::Request;

// `charge_step` counts and aligns by these blocks.
const _: () = assert!(size_of::<AlignedBlock64>() == charge_step::BLOCK && align_of::<AlignedBlock64>() == charge_step::BLOCK);

/// Funded [`BufferAllocator`] for `rtdb-arrow-ipc` decoding.
///
/// Every decompressed, realigned, or synthesized empty buffer is allocated in 64-byte aligned
/// `BudgetAlloc`-backed blocks, charged before bytes are written, and frozen into an
/// `Arc<FundedAllocation>` without copying.
pub struct FundedIpcAllocator {
    budget: Arc<MemoryBudget>,
    custody: Option<Arc<dyn FundedCustody>>,
    allocated: Vec<(usize, Arc<FundedAllocation>)>,
    budget_error: Option<Anomaly>,
}

impl FundedIpcAllocator {
    pub fn new(budget: &Arc<MemoryBudget>, custody: Option<Arc<dyn FundedCustody>>) -> Self {
        Self {
            budget: Arc::clone(budget),
            custody,
            allocated: Vec::new(),
            budget_error: None,
        }
    }

    pub fn take_budget_error(&mut self) -> Option<Anomaly> {
        self.budget_error.take()
    }

    pub fn allocated_owners(&self) -> &[(usize, Arc<FundedAllocation>)] {
        &self.allocated
    }
}

impl BufferAllocator for FundedIpcAllocator {
    #[allow(unsafe_code)]
    fn allocate_aligned(
        &mut self,
        len: usize,
        align: usize,
        init: &mut dyn FnMut(&mut [u8]) -> std::result::Result<(), ArrowError>,
    ) -> std::result::Result<Buffer, ArrowError> {
        match ipc_step::request(charge_step::aligned(align), len) {
            Request::Misaligned => {
                let block_align = std::mem::align_of::<AlignedBlock64>();
                return Err(ArrowError::InvalidArgumentError(format!(
                    "IPC buffer alignment {align} is unsupported (maximum {block_align})"
                )));
            }
            Request::Empty => {
                init(&mut [])?;
                return Ok(Buffer::from(MutableBuffer::new(0)));
            }
            Request::Blocks => {}
        }
        let mut blocks = match zeroed_blocks(&self.budget, charge_step::blocks_for(len)) {
            Ok(blocks) => blocks,
            Err(error) => {
                self.budget_error = Some(error);
                return Err(ArrowError::MemoryError(
                    "RTDB memory budget exceeded during IPC decode".to_string(),
                ));
            }
        };
        // SAFETY: `blocks` holds a whole number of initialized `AlignedBlock64([0u8; 64])` elements
        // with no padding, and `64 * blocks_for(len) >= len`.
        let dst = unsafe { std::slice::from_raw_parts_mut(blocks.as_mut_ptr().cast::<u8>(), len) };
        init(dst)?;
        let (buffer, owner) =
            FundedAllocation::from_aligned_blocks(blocks, len, self.custody.clone());
        if let Some(owner) = owner {
            self.allocated.push((buffer.data_ptr().as_ptr() as usize, owner));
        }
        Ok(buffer)
    }
}

/// `block_count` blocks of zeros, charged to `budget` before they are allocated.
fn zeroed_blocks(budget: &Arc<MemoryBudget>, block_count: usize) -> Result<FundedVec<AlignedBlock64>> {
    let credit = Credit::with_chunk(budget, 0);
    let mut blocks = try_funded_vec_with_capacity::<AlignedBlock64>(block_count, credit.allocator())?;
    try_resize(&mut blocks, block_count, AlignedBlock64([0u8; 64]))?;
    Ok(blocks)
}

/// Adopts an existing IPC body [`Buffer`] under `reservation` and optional `custody` without copying,
/// returning a buffer and its [`FundedAllocation`] owner ready for zero-copy IPC decoding.
pub fn fund_ipc_body(
    body: &Buffer,
    reservation: Arc<MemoryReservation>,
    custody: Option<Arc<dyn FundedCustody>>,
) -> (Buffer, Option<Arc<FundedAllocation>>) {
    FundedAllocation::adopt_buffer(body, reservation, custody)
}

/// Copies `bytes` into a 64-byte aligned `BudgetAlloc`-backed IPC body buffer and returns its
/// [`FundedAllocation`] owner.
#[allow(unsafe_code)]
pub fn copy_into_funded_ipc_body(
    bytes: &[u8],
    budget: &Arc<MemoryBudget>,
    custody: Option<Arc<dyn FundedCustody>>,
) -> Result<(Buffer, Option<Arc<FundedAllocation>>)> {
    if bytes.is_empty() {
        return Ok((Buffer::from(MutableBuffer::new(0)), None));
    }
    let mut blocks = zeroed_blocks(budget, charge_step::blocks_for(bytes.len()))?;
    // SAFETY: `blocks` holds a whole number of initialized `AlignedBlock64([0u8; 64])` elements
    // with no padding, and `64 * blocks_for(bytes.len()) >= bytes.len()`.
    let dst = unsafe { std::slice::from_raw_parts_mut(blocks.as_mut_ptr().cast::<u8>(), bytes.len()) };
    dst.copy_from_slice(bytes);
    Ok(FundedAllocation::from_aligned_blocks(blocks, bytes.len(), custody))
}

/// Why a message was not decoded: the refusal of the budget, where there was one, else what Arrow's reader says.
fn decode_refusal(allocator: &mut FundedIpcAllocator, error: ArrowError) -> Anomaly {
    allocator.take_budget_error().unwrap_or_else(|| crate::arrow_error(error))
}

/// Decodes one Arrow IPC record batch directly into a [`FundedBatch`].
///
/// Uncompressed aligned slices stay zero-copy on `body` and inherit `body_owner`; compressed or
/// misaligned buffers are allocated through [`FundedIpcAllocator`] and receive their own
/// [`FundedAllocation`]s; dictionary columns inherit their dictionary's owners.
#[allow(clippy::too_many_arguments)]
pub fn decode_funded_record_batch(
    body: &Buffer,
    body_owner: Option<&Arc<FundedAllocation>>,
    batch: rtdb_arrow_ipc::RecordBatch<'_>,
    schema: SchemaRef,
    dictionaries: &BTreeMap<i64, FundedColumn>,
    projection: Option<&[usize]>,
    metadata: &rtdb_arrow_ipc::MetadataVersion,
    budget: &Arc<MemoryBudget>,
    custody: Option<Arc<dyn FundedCustody>>,
) -> Result<FundedBatch> {
    let mut allocator = FundedIpcAllocator::new(budget, custody);
    let dict_arrays = dict_array_map(dictionaries);
    let decoded = read_record_batch_funded(
        body,
        batch,
        schema,
        &dict_arrays,
        projection,
        metadata,
        &mut allocator,
    )
    .map_err(|error| decode_refusal(&mut allocator, error))?;
    assemble_funded_batch(decoded, body, body_owner, allocator.allocated_owners(), dictionaries)
}

/// Decodes one Arrow IPC dictionary batch's values column directly into a [`FundedColumn`].
#[allow(clippy::too_many_arguments)]
pub fn decode_funded_dictionary_values(
    body: &Buffer,
    body_owner: Option<&Arc<FundedAllocation>>,
    batch: rtdb_arrow_ipc::DictionaryBatch<'_>,
    schema: &Schema,
    dictionaries: &BTreeMap<i64, FundedColumn>,
    metadata: &rtdb_arrow_ipc::MetadataVersion,
    budget: &Arc<MemoryBudget>,
    custody: Option<Arc<dyn FundedCustody>>,
) -> Result<FundedColumn> {
    let mut allocator = FundedIpcAllocator::new(budget, custody);
    let dict_arrays = dict_array_map(dictionaries);
    let array = read_dictionary_values_funded(
        body,
        batch,
        schema,
        &dict_arrays,
        metadata,
        &mut allocator,
    )
    .map_err(|error| decode_refusal(&mut allocator, error))?;
    let body_ptr = ipc_step::held_address(body.capacity(), body.data_ptr().as_ptr() as usize);
    let dict_owners = dict_owner_map(dictionaries);
    attribute_column(array, body_ptr, body_owner, allocator.allocated_owners(), &dict_owners)
}

fn assemble_funded_batch(
    decoded: arrow_array::RecordBatch,
    body: &Buffer,
    body_owner: Option<&Arc<FundedAllocation>>,
    allocated: &[(usize, Arc<FundedAllocation>)],
    dictionaries: &BTreeMap<i64, FundedColumn>,
) -> Result<FundedBatch> {
    let body_ptr = ipc_step::held_address(body.capacity(), body.data_ptr().as_ptr() as usize);
    let dict_owners = dict_owner_map(dictionaries);
    let schema = decoded.schema();
    let row_count = decoded.num_rows();
    let columns = decoded
        .columns()
        .iter()
        .map(|array| attribute_column(Arc::clone(array), body_ptr, body_owner, allocated, &dict_owners))
        .collect::<Result<Vec<_>>>()?;
    FundedBatch::from_columns(schema, columns, row_count)
}

#[allow(clippy::disallowed_types, reason = "Arrow's reader takes its dictionaries in this type, which it looks up by id")]
fn dict_array_map(dictionaries: &BTreeMap<i64, FundedColumn>) -> std::collections::HashMap<i64, ArrayRef> {
    dictionaries
        .iter()
        .map(|(&id, column)| (id, Arc::clone(column.array())))
        .collect()
}

/// The owners of each dictionary buffer, in the order of the dictionary ids.
fn dict_owner_map(dictionaries: &BTreeMap<i64, FundedColumn>) -> BTreeMap<usize, Vec<Arc<FundedAllocation>>> {
    let mut map: BTreeMap<usize, Vec<Arc<FundedAllocation>>> = BTreeMap::new();
    for column in dictionaries.values() {
        visit_data_buffers(&column.array().to_data(), &mut |buffer| {
            if ipc_step::has_memory(buffer.capacity()) {
                add_owners(map.entry(buffer.data_ptr().as_ptr() as usize).or_default(), column.owners());
            }
        });
    }
    map
}

/// Adds the owners that `known` does not hold yet.
fn add_owners(known: &mut Vec<Arc<FundedAllocation>>, owners: &[Arc<FundedAllocation>]) {
    for owner in owners {
        if !known.iter().any(|existing| Arc::ptr_eq(existing, owner)) { known.push(Arc::clone(owner)); }
    }
}

fn attribute_column(
    array: ArrayRef,
    body_ptr: Option<usize>,
    body_owner: Option<&Arc<FundedAllocation>>,
    allocated: &[(usize, Arc<FundedAllocation>)],
    dict_owners: &BTreeMap<usize, Vec<Arc<FundedAllocation>>>,
) -> Result<FundedColumn> {
    let mut owners = Vec::new();
    let mut missing = false;
    visit_data_buffers(&array.to_data(), &mut |buffer| {
        if !ipc_step::has_memory(buffer.capacity()) { return; }
        let ptr = buffer.data_ptr().as_ptr() as usize;
        let own = ipc_step::owner_at(allocated, ptr).and_then(|at| allocated.get(at)).map(|(_, owner)| owner);
        let body = body_owner.filter(|_| ipc_step::begins_at(body_ptr, ptr));
        let dictionary = dict_owners.get(&ptr);
        match charge_step::keeper(own.is_some(), body.is_some(), dictionary.is_some()) {
            Keeper::Own => owners.extend(own.cloned()),
            Keeper::Body => owners.extend(body.cloned()),
            Keeper::Dictionary => owners.extend(dictionary.into_iter().flatten().cloned()),
            Keeper::Nobody => missing = true,
        }
    });
    if missing {
        return Err(Anomaly::from_code(crate::errors::SHARED_ALLOCATION_RESERVATION, "Decoded IPC column contains a buffer without a funded allocation owner"));
    }
    Ok(FundedColumn::from_parts(array, owners))
}

fn invalid_schema(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_ARROW, message)
}

fn bound_add(left: usize, right: usize) -> Result<usize> {
    rtdb_value::byte_sum::ByteSum::of(left).plus(right).bytes_or(oversized)
}

fn text_bound(length: usize) -> Result<usize> {
    ipc_step::text_bound(length).ok_or_else(oversized)
}

/// The metrics of a part of a schema with those of its next part.
fn with_part(total: (usize, usize), part: (usize, usize)) -> Result<(usize, usize)> {
    ipc_step::together(total, part).ok_or_else(oversized)
}

fn oversized() -> Anomaly {
    invalid_schema("Arrow allocation exceeds addressable memory")
}

/// The deepest data type of a schema that an Arrow message can carry. The FlatBuffers verifier of every reader refuses a table
/// more than 64 levels down, and the type of a field `depth` levels below the schema's own fields is table `depth + 4`: the
/// message or footer, the schema, one table for each field on the way, and the type itself.
pub const DEEPEST_TYPE: usize = 60;

/// Bounds schema clones, decimal translation tables and encoded schema/footer scratch without allocating.
/// Refuses a schema that no reader would open. Reserve before encoding, and retain the guard until the derived schema objects are released.
pub fn schema_translation_bound(schema: &Schema) -> Result<usize> { Ok(schema_metrics(schema, DEEPEST_TYPE)?.0) }

#[allow(clippy::disallowed_types, reason = "Arrow's metadata type; a sum does not depend on the walk")]
pub fn schema_metadata_bound(entries: &std::collections::HashMap<String, String>) -> Result<usize> {
    entries.iter().try_fold(0, |bytes, (key, value)| bound_add(bytes, ipc_step::entry_bound(key.len(), value.len()).ok_or_else(oversized)?))
}

pub fn field_metadata_bound(field: &arrow_schema::Field) -> Result<usize> {
    bound_add(text_bound(field.name().len())?, schema_metadata_bound(field.metadata())?)
}

/// The schema's translation bound and its dictionary count, refusing a schema nested deeper than `max_depth`.
pub fn schema_metrics(schema: &Schema, max_depth: usize) -> Result<(usize, usize)> {
    let own = (bound_add(65_536, schema_metadata_bound(schema.metadata())?)?, 0);
    schema.fields().iter().try_fold(own, |total, value| with_part(total, field_metrics(value, 0, max_depth)?))
}

fn field_metrics(value: &arrow_schema::Field, depth: usize, max_depth: usize) -> Result<(usize, usize)> {
    let part = type_metrics(value.data_type(), depth, max_depth)?;
    with_part(part, (field_metadata_bound(value)?, 0))
}

/// The bytes and dictionaries of a type `depth` levels below the schema's own fields: 4096 bytes and what its parts take.
fn type_metrics(value: &arrow_schema::DataType, depth: usize, max_depth: usize) -> Result<(usize, usize)> {
    use arrow_schema::DataType;
    if ipc_step::is_too_deep(depth, max_depth) { return Err(invalid_schema("Arrow schema exceeds the encoding depth limit")); }
    let (own, below) = ((4096, 0), ipc_step::below(depth));
    match value {
        DataType::Struct(fields) => fields.iter().try_fold(own, |total, value| with_part(total, field_metrics(value, below, max_depth)?)),
        DataType::Union(fields, _) => fields.iter().try_fold(own, |total, (_, value)| with_part(total, field_metrics(value, below, max_depth)?)),
        DataType::List(value) | DataType::LargeList(value) | DataType::ListView(value) | DataType::LargeListView(value) | DataType::FixedSizeList(value, _) | DataType::Map(value, _) => with_part(own, field_metrics(value, below, max_depth)?),
        DataType::RunEndEncoded(ends, values) => with_part(with_part(own, field_metrics(ends, below, max_depth)?)?, field_metrics(values, below, max_depth)?),
        DataType::Dictionary(key, value) => with_part(with_part(with_part(own, type_metrics(key, below, max_depth)?)?, type_metrics(value, below, max_depth)?)?, (0, 1)),
        DataType::Timestamp(_, Some(zone)) => with_part(own, (text_bound(zone.len())?, 0)),
        _ => Ok(own),
    }
}

#[cfg(test)]
mod schema_bound_tests {
    use super::*;
    use arrow_schema::{DataType, Field};

    #[test]
    fn a_schema_bound_counts_dictionaries_and_grows_with_nesting_and_metadata() {
        let plain = Schema::new(vec![Field::new("a", DataType::Int64, true)]);
        let dictionary = Schema::new(vec![Field::new("a", DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)), true)]);
        let nested = Schema::new(vec![Field::new_list("a", Field::new_list_field(DataType::Int64, true), true)]);
        let described = Schema::new(vec![Field::new("a", DataType::Int64, true)])
            .with_metadata([("key".to_string(), "value".to_string())].into());
        let (plain_bytes, plain_dictionaries) = schema_metrics(&plain, 64).unwrap();
        assert_eq!(plain_dictionaries, 0);
        assert_eq!(schema_metrics(&dictionary, 64).unwrap().1, 1);
        assert!(schema_translation_bound(&nested).unwrap() > plain_bytes);
        assert!(schema_translation_bound(&described).unwrap() > plain_bytes);
        assert_eq!(schema_translation_bound(&plain).unwrap(), plain_bytes);
    }

    #[test]
    fn a_schema_deeper_than_the_limit_is_refused() {
        let mut field = Field::new("leaf", DataType::Int64, true);
        for _ in 0..3 {
            field = Field::new_list("a", field, true);
        }
        let schema = Schema::new(vec![field]);
        assert!(schema_metrics(&schema, 3).is_ok());
        assert_eq!(schema_metrics(&schema, 2).unwrap_err().code.name, "rtdb.format/invalid-arrow");
    }
}
