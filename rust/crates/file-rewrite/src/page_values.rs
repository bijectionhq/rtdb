//! An erased data page re-encoded for its patch: every version an erase hides becomes a payload-free slot at the same
//! row, so the page keeps its row count and every address into it, and the page's leaf statistics are rebuilt from what
//! survives. A version its entity's erase hides becomes an erase over all valid time; a version an erase by unit named
//! exactly becomes a delete over its own valid-time slice, so what it overlaid stays overlaid.

use std::{collections::BTreeMap, io::Cursor, sync::Arc};

use arrow_array::{
    Array, ArrayRef, BinaryArray, RecordBatch, TimestampMicrosecondArray, UInt32Array, UnionArray, new_null_array,
};
use arrow_buffer::{Buffer, ScalarBuffer};
use arrow_schema::{DataType, SchemaRef, UnionFields, UnionMode};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use bytes::Bytes;
use rtdb_fold_core::erasure::Slot;
use {
    rtdb_value::{error::{Anomaly, Result}, time::Interval, id::{Iid, StatsSeed}, timestamp::Timestamp, value::Value},
    rtdb_columnar::frame_digest::frame_digest,
};

use rtdb_format::{LeafTimes, event::{ENTITY_KEY_FIELD, EVIDENCE_FIELDS}, batch::EventBatch, ipc::PageDecoder, metadata::{LeafColumns, MetadataFile, MetadataNode}, page_directory::PageDirectory, run_index::RunIndexRef};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_step;
use page_step::Patched;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod slot_step;
use slot_step::slot_for;

fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::PAGE_PATCH, message.to_string())
}

/// One event page with the versions an erase hides replaced by erase slots.
#[derive(Debug)]
pub struct PageRedaction {
    /// The page under the original's schema, row for row.
    pub batch: RecordBatch,
    /// The rows that became slots.
    pub slots: Vec<usize>,
    /// The page's leaf statistics, rebuilt from `batch`: bounds, byte bounds and blooms over the surviving rows.
    pub leaf: Vec<Value>,
}

/// `batch`, an event page, with each non-erase version `hides` names, by iid, system time and event ordinal, replaced by
/// an erase of the same iid at the same system time over all valid time; `None` where it hides none.
///
/// A slot keeps the row's iid, system time, recency, commit position, origin and event position, the coordinates the
/// trie and the reader order by, and nothing of its document: the put leg loses the row, so no offset, validity bit or
/// byte of the value is left, a governed row's entity key is emptied, and its admission and delete units are cleared.
pub fn redact_event_page(
    batch: &RecordBatch, hides: impl Fn(Iid, Timestamp, u64, u64) -> bool, calculate_blooms: bool, seed: StatsSeed,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<PageRedaction>> {
    slot_event_page(batch, |iid, at, version, ordinal| hides(iid, at, version, ordinal).then_some(Slot::Erased), calculate_blooms, seed, memory)
}

/// `batch`, an event page, with each non-erase version `slot` names, by iid, system time and event ordinal, replaced by
/// the slot it names: an erase over all valid time, or a delete over the version's own valid-time slice; `None` where it
/// names none. Either slot keeps what [`redact_event_page`] says a slot keeps, and nothing of the document.
pub fn slot_event_page(
    batch: &RecordBatch, slot: impl Fn(Iid, Timestamp, u64, u64) -> Option<Slot>, calculate_blooms: bool, seed: StatsSeed,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<PageRedaction>> {
    let events = EventBatch::new(batch.clone())?;
    let (slots, kinds) = named_slots(batch.num_rows(), &events, slot)?;
    if slots.is_empty() { return Ok(None); }
    let slotted: Vec<bool> = kinds.iter().map(Option::is_some).collect();
    let erased: Vec<bool> = kinds.iter().map(|kind| *kind == Some(Slot::Erased)).collect();

    let schema = batch.schema();
    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
    let index = |name: &str| schema.index_of(name).map_err(invalid);
    replace(&mut columns, index("op")?, |column| slotted_operations(column, &kinds, memory))?;
    replace(&mut columns, index("_valid_from")?, |column| with_slot_time(column, &erased, Interval::ALL.lower()))?;
    replace(&mut columns, index("_valid_to")?, |column| with_slot_time(column, &erased, Interval::ALL.upper()))?;
    if let Ok(entity_keys) = schema.index_of(ENTITY_KEY_FIELD) {
        replace(&mut columns, entity_keys, |column| without_entity_keys(column, &slotted))?;
    }
    for evidence in EVIDENCE_FIELDS {
        if let Ok(index) = schema.index_of(evidence) {
            replace(&mut columns, index, |column| without_evidence(column, &slotted))?;
        }
    }
    let batch = same_rows(batch, RecordBatch::try_new(schema, columns).map_err(invalid)?)?;
    EventBatch::new(batch.clone())?;
    let leaf = rtdb_format::columns_for_event_page(&batch, calculate_blooms, seed)?;
    Ok(Some(PageRedaction { batch, slots, leaf }))
}

/// The rows of an event page that become slots, and for each row the slot that it becomes.
fn named_slots(
    rows: usize, events: &EventBatch, slot: impl Fn(Iid, Timestamp, u64, u64) -> Option<Slot>,
) -> Result<(Vec<usize>, Vec<Option<Slot>>)> {
    let mut slots = Vec::new();
    let mut kinds = Vec::with_capacity(rows);
    for row in 0..rows {
        let header = events.header(row)?;
        let named = slot(header.iid, header.system_from, header.version().transaction_version().0, header.ordinal());
        let evidence = named.is_some() && events.holds_evidence(row);
        let kind = slot_for(header.op, named, evidence);
        if kind.is_some() { slots.push(row); }
        kinds.push(kind);
    }
    Ok((slots, kinds))
}

/// The column at `index` of `columns` becomes what `slotted` makes of it.
fn replace(columns: &mut [ArrayRef], index: usize, slotted: impl FnOnce(&dyn Array) -> Result<ArrayRef>) -> Result<()> {
    let column = columns.get_mut(index).ok_or_else(|| invalid("An event page lacks a column of its schema"))?;
    let made = slotted(&**column)?;
    *column = made;
    Ok(())
}

/// `patched`, which takes the place of the page `original`, where it holds as many rows under the same ids. A published
/// descriptor records the rows of its file once, a patch does not change it, and every rewrite of the file is held to it. A
/// patch that changed the number would leave the file refused by every rewrite. The patched file keeps the block of ids of
/// each page, so a patch that changed an id would hide the row from a point read. The erase stops here, before anything
/// names the patch.
fn same_rows(original: &RecordBatch, patched: RecordBatch) -> Result<RecordBatch> {
    let same_ids = match (original.column_by_name("_iid"), patched.column_by_name("_iid")) {
        (Some(before), Some(after)) => Arc::ptr_eq(before, after) || before == after,
        _ => false,
    };
    match page_step::patched_as(original.num_rows(), patched.num_rows(), same_ids) {
        Patched::Fits => Ok(patched),
        Patched::OtherCount => Err(invalid(format!("A page of {} rows was patched to {}", original.num_rows(), patched.num_rows()))),
        Patched::OtherIds => Err(invalid("A patch changed the row ids of a page")),
    }
}

/// The dense operation union with each slotted row moved to its slot's payload-free leg, erase or delete, and every
/// other leg rebuilt from the rows it keeps, so a leg's child holds no row the union no longer names.
fn slotted_operations(op: &dyn Array, slotted: &[Option<Slot>], memory: &Arc<MemoryBudget>) -> Result<ArrayRef> {
    let op = op.as_any().downcast_ref::<UnionArray>().ok_or_else(|| invalid("Event operations must be a union"))?;
    let DataType::Union(fields, UnionMode::Dense) = op.data_type() else { return Err(invalid("Event operations must be a dense union")) };
    let leg = |name: &str| fields.iter().find(|(_, field)| field.name() == name)
        .filter(|(_, field)| field.data_type() == &DataType::Null)
        .map(|(id, _)| id).ok_or_else(|| invalid(format!("Event operations lack a payload-free {name} leg")));
    let erase = leg("erase")?;
    let delete = if slotted.contains(&Some(Slot::Tombstone)) { Some(leg("delete")?) } else { None };
    let Placed { type_ids, leg_offsets, kept } = placed_rows(op, fields, slotted, erase, delete)?;
    let children = kept_children(op, fields, kept, memory)?;
    let union = UnionArray::try_new(fields.clone(), ScalarBuffer::from(type_ids), Some(ScalarBuffer::from(leg_offsets)), children)
        .map_err(invalid)?;
    Ok(Arc::new(union))
}

/// The rows of a dense union after some of them became slots.
struct Placed {
    /// The leg of each row.
    type_ids: Vec<i8>,
    /// The place of each row in its leg.
    leg_offsets: Vec<i32>,
    /// The stored places that each leg keeps, in their new order.
    kept: Vec<(i8, Vec<u32>)>,
}

fn placed_rows(op: &UnionArray, fields: &UnionFields, slotted: &[Option<Slot>], erase: i8, delete: Option<i8>) -> Result<Placed> {
    let offsets = op.offsets().ok_or_else(|| invalid("A dense union carries offsets"))?;
    let mut kept: Vec<(i8, Vec<u32>)> = fields.iter().map(|(id, _)| (id, Vec::new())).collect();
    let mut places = rtdb_columnar::UnionPlaces::new(kept.len());
    let mut type_ids = Vec::with_capacity(slotted.len());
    let mut leg_offsets = Vec::with_capacity(slotted.len());
    for (row, slot) in slotted.iter().enumerate() {
        let id = match slot {
            Some(Slot::Erased) => erase,
            Some(Slot::Tombstone) => delete.ok_or_else(|| invalid("A tombstone slot needs a delete leg"))?,
            None => op.type_id(row),
        };
        let (leg, (_, rows)) = kept.iter_mut().enumerate().find(|(_, leg)| leg.0 == id).ok_or_else(|| invalid("An operation names no leg"))?;
        leg_offsets.push(places.place(leg).ok_or_else(|| invalid("An operation leg exceeds i32 offsets"))?);
        rows.push(if slot.is_some() { 0 } else {
            let offset = offsets.get(row).ok_or_else(|| invalid("An event operation has no offset"))?;
            u32::try_from(*offset).map_err(invalid)?
        });
        type_ids.push(id);
    }
    Ok(Placed { type_ids, leg_offsets, kept })
}

/// The child of each leg, of the rows that it keeps.
fn kept_children(
    op: &UnionArray, fields: &UnionFields, kept: Vec<(i8, Vec<u32>)>, memory: &Arc<MemoryBudget>,
) -> Result<Vec<ArrayRef>> {
    fields.iter().zip(kept).map(|((id, field), (_, rows))| {
        if field.data_type() == &DataType::Null { return Ok(new_null_array(&DataType::Null, rows.len())) }
        let child = rtdb_columnar::kernel::take_from_array(op.child(id).as_ref(), &UInt32Array::from(rows), memory)?;
        Ok(Arc::clone(child.array()))
    }).collect()
}

/// One data block re-encoded for its patch: the block's bytes, of its original's exact metadata and body lengths.
#[derive(Debug)]
pub struct PatchedBlock {
    /// The block's index in its file's footer: the `data_page_index` its leaf names.
    pub block: usize,
    pub bytes: Vec<u8>,
    pub metadata_length: i32,
    pub body_length: i64,
    /// The schema the block was encoded under, which a patch file of it declares.
    pub schema: SchemaRef,
    /// The block's leaf statistics, rebuilt from what survives.
    pub leaf: Vec<Value>,
    /// The digest of `bytes`, which replaces the original's in the file's page directory.
    pub digest: [u8; 32],
}

/// Block `block` of the file `decoder` reads, held in `bytes`, with every version `hides` names replaced by an erase slot
/// and re-encoded to the original block's lengths; `None` where it hides none.
pub fn patch_block(
    decoder: &PageDecoder, block: usize, bytes: Vec<u8>, hides: impl Fn(Iid, Timestamp, u64, u64) -> bool, calculate_blooms: bool, seed: StatsSeed,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<PatchedBlock>> {
    patch_block_slots(decoder, block, bytes, |iid, at, version, ordinal| hides(iid, at, version, ordinal).then_some(Slot::Erased), |_| (), calculate_blooms, seed, memory)
}

/// [`patch_block`] with every version `slot` names replaced by the slot it names ([`slot_event_page`]). `read` sees the page as stored.
pub fn patch_block_slots(
    decoder: &PageDecoder, block: usize, bytes: Vec<u8>, slot: impl Fn(Iid, Timestamp, u64, u64) -> Option<Slot>,
    read: impl FnOnce(&RecordBatch), calculate_blooms: bool, seed: StatsSeed, memory: &Arc<MemoryBudget>,
) -> Result<Option<PatchedBlock>> {
    let (range, metadata) = (decoder.page_range(block)?, decoder.page_metadata_range(block)?);
    if !page_step::is_whole_block(bytes.len(), range.start, range.end) {
        return Err(invalid("A block read for its patch differs from its footer length"));
    }
    let metadata_length = i32::try_from(metadata.end - metadata.start).map_err(invalid)?;
    let body_length = i64::try_from(range.end - metadata.end).map_err(invalid)?;
    let batch = decoder.decode_page(block, Buffer::from_vec(bytes))?;
    read(&batch);
    let Some(redaction) = slot_event_page(&batch, slot, calculate_blooms, seed, memory)? else { return Ok(None) };
    let schema = redaction.batch.schema();
    let bytes = rtdb_format::ipc::encode_padded_page(schema.as_ref(), &redaction.batch, metadata_length, body_length, memory)?;
    let digest = frame_digest([bytes.as_slice()]);
    Ok(Some(PatchedBlock { block, bytes, metadata_length, body_length, schema, leaf: redaction.leaf, digest }))
}

/// What a patch takes from the metadata of the file it patches.
pub struct PatchBasis {
    /// The blocks whose leaves carry blooms beyond `_iid`'s: a leaf rebuilt in the place of one of them carries them too.
    pub blooming: std::collections::BTreeSet<usize>,
    /// The time bounds that the file records of each page.
    times: BTreeMap<usize, LeafTimes>,
    pages: Option<(Arc<PageDirectory>, Arc<PageDecoder>)>,
}

impl PatchBasis {
    /// How many rows of `batch`, the page `page` as stored, lie outside the time bounds that the file records of it. A page
    /// without a leaf has no bounds, and an erase must not stop at it.
    pub fn passed_over(&self, page: usize, batch: &RecordBatch) -> Result<usize> {
        let Some(times) = self.times.get(&page) else { return Ok(0) };
        let events = EventBatch::new(batch.clone())?;
        let mut outside = 0;
        for row in 0..batch.num_rows() {
            let header = events.header(row)?;
            let within = times.hold(header.valid_time.lower(), header.valid_time.upper(), header.system_from);
            outside = page_step::outside_after(outside, within);
        }
        Ok(outside)
    }

    /// The published directory of the Arrow data file, `length` bytes long, and its decoder. A block is re-encoded only
    /// from bytes this directory verifies, since the patch gives it a new digest.
    pub fn pages(&self, length: u64) -> Result<(Arc<PageDirectory>, Arc<PageDecoder>)> {
        let (directory, decoder) = self.pages.as_ref().ok_or_else(|| invalid("A patched file's metadata records no page directory"))?;
        if !page_step::is_recorded_length(directory.file_size(), length) { return Err(invalid("A patched file differs in length from its page directory")); }
        Ok((Arc::clone(directory), Arc::clone(decoder)))
    }
}

/// Reads `bytes`, a trie's metadata published with `run_index`, for a patch of its data file.
pub fn patch_basis(bytes: Bytes, run_index: Option<&RunIndexRef>, memory: &Arc<MemoryBudget>) -> Result<PatchBasis> {
    let length = u64::try_from(bytes.len()).map_err(invalid)?;
    let opened = MetadataFile::read_reserved(Cursor::new(bytes), run_index.map(|index| (index, length)), memory)?;
    let mut blooming = std::collections::BTreeSet::new();
    let mut times = BTreeMap::new();
    for node in opened.file.nodes() {
        let MetadataNode::Leaf { data_page_index, columns } = node else { continue };
        let statistics = columns.statistics()?;
        if statistics.has_blooms() { blooming.insert(*data_page_index); }
        times.insert(*data_page_index, statistics.times());
    }
    let pages = match &opened.point {
        Some(point) => Some((Arc::clone(&point.directory.pages), Arc::clone(&point.directory.decoder))),
        None => opened.file.page_directory(|bytes| memory.reserve(bytes))?
            .map(|(directory, decoder)| (Arc::new(directory), Arc::new(decoder))),
    };
    Ok(PatchBasis { blooming, times, pages })
}

/// A trie's metadata rebuilt over its patched blocks, in the form it was stored in: its run index where it had one.
pub struct PatchedMetadata {
    pub bytes: Bytes,
    pub run_index: Option<RunIndexRef>,
}

/// The statistics of the rewritten row groups of one file. Each is paid for while it is kept, since a file can have very many
/// row groups.
pub struct RebuiltLeaves {
    leaves: BTreeMap<usize, LeafColumns>,
    held: Arc<MemoryReservation>,
}

impl RebuiltLeaves {
    /// What one place in the map takes, with the head of its summaries.
    const PLACE_BYTES: usize = 512;

    pub fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { leaves: BTreeMap::new(), held: memory.reserve(0)? })
    }

    /// Keeps `statistics` for the row group `page`. Their size is known only once they are made, so they are paid for then,
    /// and those that find no room are not kept.
    pub fn insert(&mut self, page: usize, statistics: Vec<Value>) -> Result<()> {
        let spare = page_step::spare_places(statistics.capacity(), statistics.len()).saturating_mul(std::mem::size_of::<Value>());
        let bytes = statistics.iter().try_fold(page_step::charge_with(Self::PLACE_BYTES, spare), |bytes, value| {
            Ok::<_, Anomaly>(page_step::charge_with(bytes, value.retained_bytes()?))
        })?;
        Arc::get_mut(&mut self.held).ok_or_else(|| invalid("The charge of rebuilt statistics is shared"))?.extend(bytes)?;
        self.leaves.insert(page, LeafColumns::new(statistics));
        Ok(())
    }
}

/// Cold metadata has no Arrow directory. Preserve leaf indices and drop sketches.
pub fn rewrite_parquet_metadata(
    bytes: Bytes, rebuilt_leaves: &RebuiltLeaves, memory: &Arc<MemoryBudget>,
) -> Result<PatchedMetadata> {
    let leaves = &rebuilt_leaves.leaves;
    let opened = MetadataFile::read_reserved(Cursor::new(bytes), None, memory)?;
    let mut rebuilt = 0;
    let nodes = opened.file.nodes().iter().map(|node| {
        if let MetadataNode::Leaf { data_page_index, .. } = node && let Some(columns) = leaves.get(data_page_index) {
            rebuilt += 1;
            return MetadataNode::Leaf { data_page_index: *data_page_index, columns: columns.clone() };
        }
        node.clone()
    }).collect();
    if page_step::lacks_leaf(rebuilt, leaves.len()) { return Err(invalid("A rewritten Row Group has no metadata leaf")); }
    // The writer builds every leaf again as a column: at most what they hold now, twice while a column grows.
    let _columns = memory.reserve(page_step::columns_charge(opened.file.stored_bytes(), rebuilt_leaves.held.bytes()))?;
    let file = MetadataFile::from_nodes(nodes, opened.file.recency_branches())?;
    let mut sink = rtdb_ipc::ArrowFileBuffer::new(memory)?;
    let written = file.write_to(&mut sink, memory).map(drop);
    let (bytes, _) = sink.finish(written)?;
    Ok(PatchedMetadata { bytes, run_index: None })
}

/// `bytes`, a trie's metadata published with `run_index`, with each leaf `blocks` names rebuilt from its patched block's
/// statistics and that block's digest replaced in the page directory, and without the file's column sketches, which a
/// register that cannot forget a value would carry; every other leaf and digest is carried as it was. A patch does not read
/// the pages of those leaves, so nobody asks here whether their time bounds hold. The merge that rewrites the file does.
pub fn patch_metadata(
    bytes: Bytes, run_index: Option<&RunIndexRef>, blocks: &BTreeMap<usize, (Vec<Value>, [u8; 32])>, memory: &Arc<MemoryBudget>,
) -> Result<PatchedMetadata> {
    let length = u64::try_from(bytes.len()).map_err(invalid)?;
    let opened = MetadataFile::read_reserved(Cursor::new(bytes.clone()), run_index.map(|index| (index, length)), memory)?;
    let mut sink = rtdb_ipc::ArrowFileBuffer::new(memory)?;
    let digests = blocks.iter().map(|(block, (_, digest))| (*block, *digest));
    let directory = match &opened.point {
        Some(point) => point.directory.pages.patched(digests)?,
        None => opened.file.page_directory(|bytes| memory.reserve(bytes))?
            .ok_or_else(|| invalid("A patched file's metadata records no page directory"))?.0.patched(digests)?,
    };
    let mut rebuilt = 0;
    let nodes = opened.file.nodes().iter().map(|node| match node {
        MetadataNode::Leaf { data_page_index, .. } => match blocks.get(data_page_index) {
            Some((leaf, _)) => {
                rebuilt += 1;
                MetadataNode::Leaf { data_page_index: *data_page_index, columns: LeafColumns::new(leaf.clone()) }
            }
            None => node.clone(),
        },
        node => node.clone(),
    }).collect();
    if page_step::lacks_leaf(rebuilt, blocks.len()) { return Err(invalid("A patched block has no leaf in its file's metadata")) }
    let file = MetadataFile::from_nodes(nodes, opened.file.recency_branches())?;
    let written = match opened.point {
        Some(point) => file.write_slot_overlay(&directory, &point.directory, &bytes, &mut sink, memory).map(|(_, index)| Some(index)),
        None => file.with_page_directory(&directory)?.write_to(&mut sink, memory).map(|_| None),
    };
    let (bytes, run_index) = sink.finish(written)?;
    Ok(PatchedMetadata { bytes, run_index })
}

fn with_slot_time(column: &dyn Array, slotted: &[bool], slot: Timestamp) -> Result<ArrayRef> {
    let times = column.as_any().downcast_ref::<TimestampMicrosecondArray>().ok_or_else(|| invalid("Valid time must be microsecond timestamps"))?;
    let values: Vec<i64> = slotted.iter().enumerate().map(|(row, slotted)| page_step::valid_time(*slotted, slot.0, times.value(row))).collect();
    Ok(Arc::new(TimestampMicrosecondArray::from(values).with_data_type(times.data_type().clone())))
}

fn without_entity_keys(column: &dyn Array, slotted: &[bool]) -> Result<ArrayRef> {
    let keys = column.as_any().downcast_ref::<BinaryArray>().ok_or_else(|| invalid("Entity keys must be binary"))?;
    let values = slotted.iter().enumerate().map(|(row, slotted)| if *slotted { &[][..] } else { keys.value(row) });
    Ok(Arc::new(BinaryArray::from_iter_values(values)))
}

fn without_evidence(column: &dyn Array, slotted: &[bool]) -> Result<ArrayRef> {
    let evidence = column.as_any().downcast_ref::<BinaryArray>().ok_or_else(|| invalid("Event evidence must be binary"))?;
    Ok(Arc::new(evidence.iter().zip(slotted).map(|(held, slotted)| page_step::kept_evidence(*slotted, held)).collect::<BinaryArray>()))
}

#[cfg(test)]
mod tests {
    use rtdb_value::{logical::{LogicalType, ScalarType}, ordered::StructFields, time::EventOp};

    use super::*;
    use rtdb_format::event::{StoredEvent, StoredOperation};
    use rtdb_format::batch::build_event_batch;

    const ERASED: Iid = Iid([7; 16]);

    #[test]
    fn page_redaction_refuses_a_gather_that_cannot_be_funded() {
        let batch = page("secret");
        let budget = MemoryBudget::new(0);
        let error = redact_event_page(
            &batch, |iid, _, _, _| iid == ERASED, false, rtdb_keys::memory::stats_seed(), &budget,
        ).unwrap_err();
        assert_eq!(error.kind, rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted));
        assert_eq!(budget.used_bytes(), 0);
    }

    fn fields() -> StructFields<LogicalType> {
        StructFields::from([("name".into(), LogicalType::Scalar(ScalarType::Utf8))])
    }

    fn event(iid: Iid, at: i64, operation: StoredOperation) -> StoredEvent {
        StoredEvent {
            admission: None,
            position: None, origin: None, entity_key: None, iid, system_from: Timestamp(at), commit_position: 0,
            valid_time: Interval::from_micros(at, at + 100).unwrap(), operation, recency: None,
        }
    }

    fn put(iid: Iid, at: i64, name: &str) -> StoredEvent {
        event(iid, at, StoredOperation::Put(StructFields::from([("name".into(), Value::Utf8(name.into()))])))
    }

    /// A page holding `secret` as the erased iid's only version, between two versions of other iids.
    fn page(secret: &str) -> RecordBatch {
        build_event_batch(&[put(Iid([1; 16]), 10, "alpha"), put(ERASED, 20, secret), put(Iid([9; 16]), 30, "omega")], Some(fields()), None)
            .unwrap()
    }

    /// The page as if the erased version had been written as the erase that slots it.
    fn slotted_page() -> RecordBatch {
        let slot = StoredEvent { valid_time: Interval::ALL, ..event(ERASED, 20, StoredOperation::Erase) };
        build_event_batch(&[put(Iid([1; 16]), 10, "alpha"), slot, put(Iid([9; 16]), 30, "omega")], Some(fields()), None).unwrap()
    }

    fn redact(batch: &RecordBatch) -> PageRedaction {
        redact_event_page(batch, |iid, at, _, _| iid == ERASED && at <= Timestamp(25), true, rtdb_keys::memory::stats_seed(), &MemoryBudget::new(1 << 20)).unwrap()
            .expect("the page holds an erased version")
    }

    fn encoded(batch: &RecordBatch) -> Vec<u8> {
        rtdb_ipc::write_file_pages(batch.schema().as_ref(), [batch], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap()
    }

    #[test]
    fn rebuilt_statistics_are_paid_for_as_long_as_they_are_kept() {
        let leaf = redact(&page("secret")).leaf;
        let one = leaf.iter().map(|value| value.retained_bytes().unwrap()).sum::<usize>();
        let memory = MemoryBudget::new(1 << 20);
        let mut kept = RebuiltLeaves::new(&memory).unwrap();
        for page in 0..3 { kept.insert(page, leaf.clone()).unwrap(); }
        assert!(memory.used_bytes() >= 3 * one);
        let others = memory.reserve(memory.available_bytes()).unwrap();
        assert!(kept.insert(3, leaf).unwrap_err().is_memory_exhausted());
        assert_eq!(kept.leaves.len(), 3);
        drop((others, kept));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn an_erased_version_becomes_a_slot_at_its_own_row_and_the_page_keeps_its_row_count() {
        let redacted = redact(&page("secret"));
        assert_eq!(redacted.slots, vec![1]);
        assert_eq!(redacted.batch.num_rows(), 3);
        let events = EventBatch::new(redacted.batch.clone()).unwrap();
        let slot = events.header(1).unwrap();
        assert_eq!((slot.op, slot.iid, slot.system_from, slot.valid_time), (EventOp::Erase, ERASED, Timestamp(20), Interval::ALL));
        assert_eq!(events.read_event(0).unwrap(), put(Iid([1; 16]), 10, "alpha"));
        assert_eq!(events.read_event(2).unwrap(), put(Iid([9; 16]), 30, "omega"));
    }

    #[test]
    fn a_tombstone_slot_clears_the_evidence_of_a_delete_once_and_keeps_the_delete() {
        use rtdb_format::event::DeleteUnits;
        use rtdb_schema_vocab::event::EventAdmission;

        let delete = StoredEvent {
            admission: Some(EventAdmission::from_encoded(b"admission").unwrap()),
            ..event(ERASED, 20, StoredOperation::Delete(DeleteUnits::of([b"closed".as_slice()]).unwrap()))
        };
        let batch = build_event_batch(&[put(Iid([1; 16]), 10, "alpha"), delete.clone()], Some(fields()), None).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let slot = |batch: &RecordBatch| slot_event_page(
            batch, |iid, _, _, _| (iid == ERASED).then_some(Slot::Tombstone), true, rtdb_keys::memory::stats_seed(), &memory,
        ).unwrap();
        let slotted = slot(&batch).expect("the delete still stores its evidence");
        assert_eq!(slotted.slots, [1]);
        assert_eq!(slotted.batch.schema(), batch.schema());
        let events = EventBatch::new(slotted.batch.clone()).unwrap();
        assert_eq!(events.read_event(0).unwrap(), put(Iid([1; 16]), 10, "alpha"));
        assert_eq!(events.read_event(1).unwrap(), StoredEvent { admission: None, operation: StoredOperation::DELETE, ..delete });
        assert!(slot(&slotted.batch).is_none());
        let original = rtdb_ipc::write_file_pages(batch.schema().as_ref(), [&batch], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        assert!(encoded(&slotted.batch).len() <= original.len());
    }

    #[test]
    fn a_page_patched_by_either_slot_and_patched_again_keeps_its_rows() {
        let batch = page("secret");
        let memory = MemoryBudget::new(1 << 20);
        let patch = |batch: &RecordBatch, erased: Iid, kind: Slot| slot_event_page(
            batch, |iid, _, _, _| (iid == erased).then_some(kind), true, rtdb_keys::memory::stats_seed(), &memory,
        ).unwrap().expect("the page holds the version").batch;
        for (first, second) in [(Slot::Erased, Slot::Tombstone), (Slot::Tombstone, Slot::Erased)] {
            let once = patch(&batch, ERASED, first);
            assert_eq!(once.num_rows(), batch.num_rows());
            assert_eq!(patch(&once, Iid([9; 16]), second).num_rows(), batch.num_rows());
        }
        let fewer = same_rows(&batch, batch.slice(0, 2)).unwrap_err();
        assert_eq!(fewer.code, crate::errors::PAGE_PATCH);
        let other = build_event_batch(
            &[put(Iid([1; 16]), 10, "alpha"), put(Iid([8; 16]), 20, "secret"), put(Iid([9; 16]), 30, "omega")], Some(fields()), None,
        ).unwrap();
        let moved = same_rows(&batch, other).unwrap_err();
        assert_eq!(moved.code, crate::errors::PAGE_PATCH);
    }

    #[test]
    fn a_page_the_erase_does_not_reach_is_left_unpatched() {
        let hides_none = redact_event_page(&page("secret"), |iid, _, _, _| iid == Iid([3; 16]), true, rtdb_keys::memory::stats_seed(), &MemoryBudget::new(1 << 20)).unwrap();
        assert!(hides_none.is_none());
        let after = redact_event_page(&page("secret"), |iid, at, _, _| iid == ERASED && at <= Timestamp(15), true, rtdb_keys::memory::stats_seed(), &MemoryBudget::new(1 << 20)).unwrap();
        assert!(after.is_none(), "a version written after t_e is new data");
    }

    #[test]
    fn a_slot_carries_no_length_hash_or_type_of_the_erased_value() {
        let short = redact(&page("s"));
        let long = redact(&page("a much longer erased value that would shift every offset after it"));
        assert_eq!(encoded(&short.batch), encoded(&long.batch),
            "two pages differing only in the erased value encode the same once redacted: no offset, validity bit or byte keeps it");
        assert_eq!(short.batch, slotted_page());
        let bytes = encoded(&redact(&page("SECRET-ERASED-VALUE")).batch);
        assert!(!bytes.windows(19).any(|window| window == b"SECRET-ERASED-VALUE"));
    }

    #[test]
    fn a_patched_pages_bloom_and_bounds_are_rebuilt_from_the_surviving_rows() {
        let seed = rtdb_keys::memory::stats_seed();
        let original = rtdb_format::columns_for_event_page(&page("zzz-erased-maximum"), true, seed).unwrap();
        let rebuilt = redact(&page("zzz-erased-maximum")).leaf;
        assert_eq!(rebuilt, rtdb_format::columns_for_event_page(&slotted_page(), true, seed).unwrap(),
            "a bloom cannot drop an element, so the rebuilt statistics are those of a page that never held the value");
        assert_ne!(rebuilt, original, "the erased value set the page's maximum and was in its bloom");
    }

    fn hides(iid: Iid, at: Timestamp, _: u64, _: u64) -> bool { iid == ERASED && at <= Timestamp(25) }

    /// A three-block file whose middle block holds the erased version.
    fn three_blocks() -> (Vec<RecordBatch>, Vec<u8>) {
        let pages = vec![
            build_event_batch(&[put(Iid([1; 16]), 10, "alpha")], Some(fields()), None).unwrap(),
            page("secret"),
            build_event_batch(&[put(Iid([9; 16]), 30, "omega"), put(Iid([9; 16]), 40, "omega again")], Some(fields()), None).unwrap(),
        ];
        let file = rtdb_ipc::write_file_pages(pages[0].schema().as_ref(), &pages, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        (pages, file)
    }

    fn decoder_of(file: &[u8]) -> PageDecoder {
        let tail = file.len() - 10;
        let length = usize::try_from(i32::from_le_bytes(file[tail..tail + 4].try_into().unwrap())).unwrap();
        PageDecoder::from_footer(&file[tail - length..tail], (tail - length) as u64, None).unwrap()
    }

    fn block(decoder: &PageDecoder, file: &[u8], block: usize) -> Vec<u8> {
        let range = decoder.page_range(block).unwrap();
        file[range.start as usize..range.end as usize].to_vec()
    }

    #[test]
    fn a_patched_block_keeps_its_lengths_and_every_other_byte_of_the_file() {
        let (_, file) = three_blocks();
        let decoder = decoder_of(&file);
        let seed = rtdb_keys::memory::stats_seed();
        assert!(patch_block(&decoder, 0, block(&decoder, &file, 0), hides, true, seed, &MemoryBudget::new(1 << 20)).unwrap().is_none());
        assert!(patch_block(&decoder, 2, block(&decoder, &file, 2), hides, true, seed, &MemoryBudget::new(1 << 20)).unwrap().is_none());
        let patched = patch_block(&decoder, 1, block(&decoder, &file, 1), hides, true, seed, &MemoryBudget::new(1 << 20)).unwrap().expect("block 1 holds the erased version");
        let range = decoder.page_range(1).unwrap();
        assert_eq!(patched.bytes.len() as u64, range.end - range.start, "the patched block keeps its original's length");
        let mut overlaid = file.clone();
        overlaid[range.start as usize..range.end as usize].copy_from_slice(&patched.bytes);
        assert_eq!(overlaid[..range.start as usize], file[..range.start as usize]);
        assert_eq!(overlaid[range.end as usize..], file[range.end as usize..], "every other block and the footer stand");
        let read = decoder.decode_page(1, Buffer::from_vec(block(&decoder, &overlaid, 1))).unwrap();
        assert_eq!(read, slotted_page(), "the original footer reads the patched block as the slotted page");
        assert_eq!(patched.digest, frame_digest([block(&decoder, &overlaid, 1).as_slice()]));
        assert_eq!(patched.leaf, rtdb_format::columns_for_event_page(&slotted_page(), true, seed).unwrap());
    }

    fn leaf_of(file: &MetadataFile, block: usize) -> Vec<Value> {
        let mut values = file.nodes().iter().find_map(|node| match node {
            MetadataNode::Leaf { data_page_index, columns } if *data_page_index == block => Some(columns.values().unwrap().into_owned()),
            _ => None,
        }).expect("the block has a leaf");
        for value in &mut values {
            let Value::Struct(fields) = value else { panic!("a column statistic is a struct") };
            fields.retain(|name, value| !matches!(name.as_str(), "bytes" | "date-times") || !matches!(value, Value::Null));
        }
        values
    }

    fn metadata_of(pages: &[RecordBatch]) -> MetadataFile {
        let mut builder = rtdb_format::metadata::MetadataBuilder::new(false, true, rtdb_keys::memory::stats_seed()).sketching();
        let leaves: Vec<usize> = pages.iter().map(|page| builder.write_leaf(page).unwrap()).collect();
        builder.write_iid_branch([Some(leaves[0]), Some(leaves[1]), Some(leaves[2]), None]).unwrap();
        builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap().0
    }

    #[test]
    fn a_patched_metadata_rebuilds_the_patched_leaf_replaces_its_digest_and_drops_the_column_sketches() {
        let (pages, file) = three_blocks();
        let memory = MemoryBudget::new(1 << 24);
        let directory = rtdb_format::page_directory::PageDirectory::capture_bytes(&file, &memory).unwrap();
        let original = metadata_of(&pages).with_page_directory(&directory).unwrap();
        assert!(original.column_sketches().unwrap().is_some());
        let decoder = decoder_of(&file);
        let patched = patch_block(&decoder, 1, block(&decoder, &file, 1), hides, true, rtdb_keys::memory::stats_seed(), &MemoryBudget::new(1 << 20)).unwrap().unwrap();
        let blocks = BTreeMap::from([(1, (patched.leaf.clone(), patched.digest))]);

        let basis = patch_basis(original.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().into(), None, &memory).unwrap();
        assert_eq!(basis.passed_over(0, &pages[0]).unwrap(), 0);
        assert_eq!(basis.passed_over(pages.len(), &pages[0]).unwrap(), 0, "no leaf records that page");
        let narrow = PatchBasis { times: BTreeMap::from([(0, LeafTimes { most_system_from: Some(Timestamp(i64::MIN)), ..LeafTimes::default() })]),
            ..patch_basis(original.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().into(), None, &memory).unwrap() };
        assert_eq!(narrow.passed_over(0, &pages[0]).unwrap(), pages[0].num_rows());
        let (published, footer) = basis.pages(file.len() as u64).unwrap();
        let mut taken = block(&footer, &file, 1);
        published.verify(1, &taken).unwrap();
        *taken.last_mut().unwrap() ^= 1;
        assert_eq!(published.verify(1, &taken).unwrap_err().code.name, "rtdb.format/frame-digest");
        assert!(basis.pages(file.len() as u64 + 1).is_err());
        assert!(patch_basis(metadata_of(&pages).write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().into(), None, &memory).unwrap().pages(file.len() as u64).is_err());
        let rebuilt = patch_metadata(original.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().into(), None, &blocks, &memory).unwrap();
        assert!(rebuilt.run_index.is_none());
        let read = MetadataFile::read_reader(Cursor::new(rebuilt.bytes)).unwrap();
        assert_eq!(read.column_sketches().unwrap(), None, "a register cannot forget a value, so the sketches go");
        assert_eq!(leaf_of(&read, 1), patched.leaf);
        assert_eq!(leaf_of(&read, 0), leaf_of(&original, 0));
        assert_eq!(leaf_of(&read, 2), leaf_of(&original, 2));
        let (patched_directory, _) = read.page_directory(|bytes| memory.reserve(bytes)).unwrap().unwrap();
        assert_eq!(patched_directory.digest(1).unwrap(), patched.digest);
        assert_eq!(patched_directory.digest(0).unwrap(), directory.digest(0).unwrap());
        assert_eq!(patched_directory.digest(2).unwrap(), directory.digest(2).unwrap());

        let (indexed, index) = metadata_of(&pages).write_run_index(&directory, Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let rebuilt = patch_metadata(indexed.into(), Some(&index), &blocks, &memory).unwrap();
        let index = rebuilt.run_index.expect("a run index is patched as a run index");
        let length = rebuilt.bytes.len() as u64;
        let bytes = rebuilt.bytes;
        let opened = MetadataFile::read_reserved(Cursor::new(bytes.clone()), Some((&index, length)), &memory).unwrap();
        let point = opened.point.expect("a point prefix").directory;
        assert_eq!(point.pages.digest(1).unwrap(), patched.digest);
        for (page, iid) in [(0, Iid([1; 16])), (1, ERASED), (2, Iid([9; 16]))] {
            let block = point.iid_block(page).unwrap().unwrap();
            let range = block.range();
            let keys = block.verify(&bytes[range.start as usize..range.end as usize]).unwrap();
            assert!(keys.contains(iid));
            assert!(!keys.contains(Iid::MAX));
        }
        assert_eq!(leaf_of(&opened.file, 1), patched.leaf);
        assert_eq!(opened.file.column_sketches().unwrap(), None);
    }

    #[test]
    fn a_block_patched_past_its_original_lengths_is_refused() {
        let (_, file) = three_blocks();
        let decoder = decoder_of(&file);
        let batch = slotted_page();
        let metadata = decoder.page_metadata_range(1).unwrap();
        let refused = rtdb_format::ipc::encode_padded_page(batch.schema().as_ref(), &batch, i32::try_from(metadata.end - metadata.start).unwrap(), 8, &MemoryBudget::new(1 << 20))
            .unwrap_err();
        assert_eq!(refused.code.name, "rtdb.format/patched-page-outgrown");
    }

    /// The page as one block of a file, and what its patch puts into that block.
    fn patched_in_place(batch: &RecordBatch, slot: impl Fn(Iid, Timestamp, u64, u64) -> Option<Slot>) -> Option<PatchedBlock> {
        let file = rtdb_ipc::write_file_pages(batch.schema().as_ref(), [batch], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let decoder = decoder_of(&file);
        let memory = MemoryBudget::new(1 << 28);
        patch_block_slots(&decoder, 0, block(&decoder, &file, 0), slot, |_| (), false, rtdb_keys::memory::stats_seed(), &memory).unwrap()
    }

    fn numbered(row: usize) -> Iid {
        let mut iid = [0; 16];
        iid[14..].copy_from_slice(&u16::try_from(row).unwrap().to_be_bytes());
        Iid(iid)
    }

    /// Every row has an admission, so the column has no null. One small row gives back less than a bitmap of all rows takes.
    #[test]
    fn one_erased_row_of_a_large_page_fits_the_page() {
        use rtdb_format::event::DeleteUnits;
        use rtdb_schema_vocab::event::EventAdmission;

        let admission = Some(EventAdmission::from_encoded(b"a").unwrap());
        let puts: Vec<_> = (0..8192).map(|row| StoredEvent { admission: admission.clone(), ..put(numbered(row), 20, "x") }).collect();
        let deletes: Vec<_> = (0..8192).map(|row| StoredEvent {
            admission: admission.clone(), ..event(numbered(row), 20, StoredOperation::Delete(DeleteUnits::of([b"u".as_slice()]).unwrap()))
        }).collect();
        for (events, kind) in [(&puts, Slot::Erased), (&puts, Slot::Tombstone), (&deletes, Slot::Erased), (&deletes, Slot::Tombstone)] {
            let batch = build_event_batch(events, Some(fields()), None).unwrap();
            assert!(patched_in_place(&batch, |iid, _, _, _| (iid == numbered(4000)).then_some(kind)).is_some());
            assert!(patched_in_place(&batch, |_, _, _, _| Some(kind)).is_some());
        }
    }

    /// Each set of the rows of a page with nested values, nulls and evidence, erased and turned into deletes.
    #[test]
    fn a_page_without_any_of_its_rows_fits_the_page() {
        use rtdb_format::event::DeleteUnits;
        use rtdb_schema_vocab::event::EventAdmission;
        use rtdb_value::logical::ListKind;

        let text = || LogicalType::Scalar(ScalarType::Utf8);
        let list = |element| LogicalType::List { kind: ListKind::List, element: Box::new(element) };
        let inner = StructFields::from([("text".into(), text().maybe()), ("texts".into(), list(text().maybe()).maybe())]);
        let types = StructFields::from([
            ("flag".into(), LogicalType::Scalar(ScalarType::Bool).maybe()),
            ("mixed".into(), LogicalType::Scalar(ScalarType::Int64).join(&text())),
            ("nested".into(), LogicalType::Struct(inner).maybe()),
        ]);
        let rows = 9;
        let events: Vec<_> = (0..rows).map(|row| {
            let texts = Value::List(vec![Value::Utf8("in a list".into()), Value::Null].into());
            let nested = StructFields::from([
                ("text".into(), if row % 2 == 0 { Value::Null } else { Value::Utf8("held".into()) }),
                ("texts".into(), if row % 4 == 1 { Value::Null } else { texts }),
            ]);
            let operation = if row % 4 == 3 {
                StoredOperation::Delete(DeleteUnits::of([b"unit".as_slice()]).unwrap())
            } else {
                StoredOperation::Put(StructFields::from([
                    ("flag".into(), if row == 0 { Value::Null } else { Value::Bool(true) }),
                    ("mixed".into(), if row % 2 == 0 { Value::Int64(1) } else { Value::Utf8("one".into()) }),
                    ("nested".into(), if row == 4 { Value::Null } else { Value::Struct(nested) }),
                ]))
            };
            StoredEvent { admission: Some(EventAdmission::from_encoded(b"admission").unwrap()), ..event(numbered(row), 20, operation) }
        }).collect();
        let batch = build_event_batch(&events, Some(types), None).unwrap();
        for chosen in 1u16..1 << rows {
            for kind in [Slot::Erased, Slot::Tombstone] {
                let slot = |iid: Iid, _, _, _| ((chosen >> iid.0[15]) & 1 == 1).then_some(kind);
                assert!(patched_in_place(&batch, slot).is_some(), "rows {chosen:b}");
            }
        }
    }

    #[test]
    fn a_governed_slot_keeps_no_entity_key() {
        let governed = |entity: &'static [u8], iid: Iid, at: i64, name: &str| StoredEvent {
            entity_key: Some(Arc::from(entity)), origin: Some(rtdb_value::time::EventOrigin::at([2; 16], 1, rtdb_value::coord::Version(u64::try_from(at).unwrap()))),
            ..put(iid, at, name)
        };
        let batch = build_event_batch(&[governed(b"kept", Iid([1; 16]), 10, "alpha"), governed(b"erased identity", ERASED, 20, "secret")],
            Some(fields()), None).unwrap();
        let redacted = redact(&batch);
        let events = EventBatch::new(redacted.batch.clone()).unwrap();
        assert_eq!(events.entity_key(1).unwrap(), Some(&[][..]));
        assert_eq!(events.entity_key(0).unwrap(), Some(&b"kept"[..]));
        let bytes = encoded(&redacted.batch);
        assert!(!bytes.windows(15).any(|window| window == b"erased identity"));
    }
}
