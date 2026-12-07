use std::sync::{Arc, OnceLock, Weak};

use arrow_array::{Array, RecordBatch, StructArray, UnionArray};
use rtdb_columnar::{ArrowCell, OwnedBatch, estimate_read_value_bytes, from_field, read_entity_id, read_execution_value, to_field};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_format::batch::{EventBatch, owned_event_batch};
use {
    rtdb_value::{error::{Anomaly, Result}, time::{EventHeader, EventOp}, logical::LogicalType, ordered::{OrderedSet, StructFields}, timestamp::Timestamp, value::Value},
    rtdb_keys::lineage::TableIids,
    rtdb_format::relation_types::{absent_type, declare_column_types},
};

#[derive(Debug)]
pub struct IndexBatch {
    owned: OwnedBatch,
    funded_buffer_bytes: usize,
    events: EventBatch,
    put_types: StructFields<LogicalType>,
    /// The exact logical type of each put struct child, in field order, for reading cells without re-deriving it.
    put_field_types: Vec<LogicalType>,
    system_times: Option<(Timestamp, Timestamp)>,
    /// The first canonical-iid proof made, with the iids it was made under.
    canonical_iids: OnceLock<(TableIids, bool)>,
    packing_level: u8,
    /// Every row's header, decoded once with the batch: a scan reads each row's several times, and a batch is shared by every query.
    headers: (Box<[EventHeader]>, Arc<MemoryReservation>),
}

#[derive(Clone, Copy)]
enum EventBuild { Write, CopyInferred, CopyCaptured }

const MAX_PACKED_LIVE_ROWS: usize = 128;
const MAX_PACKED_LIVE_INPUT_BYTES: usize = 256 << 10;
const PACK_FAN_IN: usize = 8;

impl IndexBatch {
    pub fn new(batch: RecordBatch, budget: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::from_owned(OwnedBatch::new(batch, budget)?)
    }
    pub fn from_owned(owned: OwnedBatch) -> Result<Arc<Self>> {
        let headers = owned.reservation().budget().reserve(Self::header_bytes(owned.batch().num_rows())?)?;
        Self::from_owned_with_headers(owned, headers)
    }
    /// The bytes `from_owned` charges for the decoded headers of a batch of `rows` events.
    pub fn header_bytes(rows: usize) -> Result<usize> {
        rows.checked_mul(std::mem::size_of::<EventHeader>()).ok_or_else(|| invalid("Event headers exceed addressable memory"))
    }
    /// As `from_owned`, with the headers charged to a reservation the caller already holds for `header_bytes`.
    pub fn from_owned_with_headers(owned: OwnedBatch, header_reservation: Arc<MemoryReservation>) -> Result<Arc<Self>> {
        let events = EventBatch::new(owned.batch().clone())?;
        let headers = (0..events.len()).map(|row| events.header(row)).collect::<Result<Vec<_>>>()?;
        Self::with_decoded_headers(owned, events, headers, header_reservation)
    }
    /// As `from_owned`, for `owned` written from events whose headers are `headers`, in row order: the writer stores each
    /// header's fields as they are, so decoding them again gives the same headers.
    pub fn from_written_headers(owned: OwnedBatch, headers: Vec<EventHeader>) -> Result<Arc<Self>> {
        let header_reservation = owned.reservation().budget().reserve(Self::header_bytes(headers.len())?)?;
        let events = EventBatch::new(owned.batch().clone())?;
        Self::with_decoded_headers(owned, events, headers, header_reservation)
    }
    fn with_decoded_headers(
        owned: OwnedBatch, events: EventBatch, headers: Vec<EventHeader>, header_reservation: Arc<MemoryReservation>,
    ) -> Result<Arc<Self>> {
        if headers.len() != events.len() { return Err(invalid("Event headers and rows disagree")); }
        let schema = owned.batch().schema();
        let index = schema.index_of("op").map_err(invalid)?;
        let ty = from_field(schema.field(index))?;
        let put_types = ty.legs().into_iter().find_map(|leg| match leg { LogicalType::Struct(fields) => Some(fields), _ => None }).unwrap_or_default();
        let put_field_types = match schema.field(index).data_type() {
            arrow_schema::DataType::Union(legs, _) => match legs.iter().find(|(_, leg)| leg.name() == "put").map(|(_, leg)| leg.data_type()) {
                Some(arrow_schema::DataType::Struct(fields)) => fields.iter().map(|field| from_field(field)).collect::<Result<Vec<_>>>()?,
                _ => Vec::new(),
            },
            _ => Vec::new(),
        };
        let system_times = headers.iter().map(|header| header.system_from)
            .fold(None, |times: Option<(Timestamp, Timestamp)>, time| Some(times.map_or((time, time), |(first, last)| (first.min(time), last.max(time)))));
        Ok(Arc::new(Self { owned, funded_buffer_bytes: 0, events, put_types, put_field_types, system_times, canonical_iids: OnceLock::new(), packing_level: 0, headers: (headers.into_boxed_slice(), header_reservation) }))
    }
    /// As `from_owned`, for `owned` holding the rows of `parts` in order with their event columns unchanged, such as their
    /// concatenation or a copy with a column added: the parts' decoded headers and put types are taken rather than derived again.
    /// An operation layout or row count that differs from the parts' is derived afresh.
    pub fn from_owned_rows_of<'a>(owned: OwnedBatch, parts: impl Iterator<Item = &'a IndexBatch> + Clone) -> Result<Arc<Self>> {
        let rows = owned.batch().num_rows();
        let same_rows = parts.clone().try_fold(0usize, |count, part| count.checked_add(part.len())) == Some(rows);
        let same_layout = {
            let schema = owned.batch().schema_ref();
            schema.index_of("op").is_ok_and(|index| {
                let op = schema.field(index);
                parts.clone().all(|part| {
                    let schema = part.arrow().schema_ref();
                    schema.index_of("op").is_ok_and(|index| schema.field(index) == op)
                })
            })
        };
        let Some(first) = parts.clone().next().filter(|_| same_rows && same_layout) else { return Self::from_owned(owned); };
        let header_reservation = owned.reservation().budget().reserve(Self::header_bytes(rows)?)?;
        let events = EventBatch::new(owned.batch().clone())?;
        let mut system_times: Option<(Timestamp, Timestamp)> = None;
        let mut headers = Vec::with_capacity(rows);
        for part in parts {
            headers.extend_from_slice(&part.headers.0);
            if let Some((low, high)) = part.system_times {
                system_times = Some(system_times.map_or((low, high), |(first, last)| (first.min(low), last.max(high))));
            }
        }
        Ok(Arc::new(Self {
            owned, funded_buffer_bytes: 0, events, put_types: first.put_types.clone(), put_field_types: first.put_field_types.clone(), system_times,
            canonical_iids: OnceLock::new(), packing_level: 0, headers: (headers.into_boxed_slice(), header_reservation),
        }))
    }
    pub fn from_events(events: &[StoredEvent], declared: &StructFields<LogicalType>, budget: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::build_events(events, declared, EventBuild::Write, budget)
    }
    /// Copies typed event cells, joining their exact types with declarations without numeric coercion.
    /// Raw decimal coefficients retain their parameters; returned arrays retain their reservation independently.
    pub fn copy_events(events: &[StoredEvent], declared: &StructFields<LogicalType>, budget: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::build_events(events, declared, EventBuild::CopyInferred, budget)
    }
    /// Reconstructs stored event rows with the captured put schema and unchanged decimal parameters and coefficients.
    /// The returned arrays retain their reservation independently of this index batch.
    pub fn copy_events_with_put_schema(events: &[StoredEvent], declared: &StructFields<LogicalType>, budget: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::build_events(events, declared, EventBuild::CopyCaptured, budget)
    }
    /// Infers the put layout used by `copy_events` without declarations.
    /// The caller must fund schema inference scratch before calling.
    pub fn inferred_event_put_types(events: &[StoredEvent]) -> Option<StructFields<LogicalType>> {
        event_column_types(events)
    }
    /// Infers the put layout from exact document types in event order, with one entry per put.
    /// The caller funds schema inference scratch.
    pub fn inferred_document_put_types(documents: &[StructFields<LogicalType>]) -> Option<StructFields<LogicalType>> {
        row_column_types(documents)
    }
    fn build_events(events: &[StoredEvent], declared: &StructFields<LogicalType>, mode: EventBuild, budget: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let mut schema_bytes = 4096usize;
        for (name, ty) in declared {
            schema_bytes = schema_bytes.checked_add(name.len()).and_then(|bytes| bytes.checked_add(ty.retained_bytes().ok()?)).ok_or_else(|| invalid("Put schema allocation size overflow"))?;
        }
        for event in events {
            if let StoredOperation::Put(document) = &event.operation {
                schema_bytes = schema_bytes.checked_add(Value::document_retained_bytes(document)?).ok_or_else(|| invalid("Put schema allocation size overflow"))?;
            }
        }
        let _schema_scratch = budget.reserve(schema_bytes.checked_mul(4).ok_or_else(|| invalid("Put schema allocation size overflow"))?)?;
        let captured = matches!(mode, EventBuild::CopyCaptured);
        let rows = if captured { None } else { Self::inferred_event_put_types(events) };
        let has_put = captured || rows.is_some() || !declared.is_empty();
        let fields = match rows { Some(rows) => declare_column_types(&rows, declared), None => declared.clone() };
        let copy = !matches!(mode, EventBuild::Write);
        let owned = owned_event_batch(events, has_put.then_some(fields), copy, budget)?;
        Self::from_written_headers(owned, events.iter().map(StoredEvent::header).collect())
    }
    pub fn has_system_time(&self, system_time: Timestamp) -> bool {
        self.system_times.is_none_or(|times| times == (system_time, system_time))
    }
    /// Whether every put's iid is the one `iids` derives from its document ID; the answer is kept for those `iids`.
    pub fn has_canonical_iids(&self, iids: &TableIids) -> Option<bool> {
        self.verify_canonical_iids(iids, self.arrow_reservation().budget(), &mut None)
    }
    fn verify_canonical_iids(
        &self, iids: &TableIids, budget: &Arc<MemoryBudget>, scratch: &mut Option<Arc<MemoryReservation>>,
    ) -> Option<bool> {
        if let Some((proven, proof)) = self.canonical_iids.get() && proven == iids { return Some(*proof); }
        let mut puts = self.headers.0.iter().enumerate().filter(|(_, header)| header.op == EventOp::Put);
        if let Some(first) = puts.next() {
            let operations = self.arrow().column_by_name("op")?.as_any().downcast_ref::<UnionArray>()?;
            let arrow_schema::DataType::Union(legs, _) = operations.data_type() else { return None; };
            let (put_tag, _) = legs.iter().find(|(_, leg)| leg.name() == "put")?;
            let put = operations.child(put_tag).as_any().downcast_ref::<StructArray>()?;
            let (index, field) = put.fields().iter().enumerate().find(|(_, field)| field.name() == "_id")?;
            let array = put.column(index).as_ref();
            if scratch.is_none() { *scratch = Some(budget.reserve(0).ok()?); }
            let charge = Arc::get_mut(scratch.as_mut()?)?;
            let mut typed = None;
            for (row, header) in std::iter::once(first).chain(puts) {
                let offset = operations.value_offset(row);
                let bound = estimate_read_value_bytes(field, array, offset).ok()?
                    .checked_mul(3)?.checked_add(1024)?;
                if bound > charge.bytes() { charge.grow_to(bound).ok()?; }
                let typed = *typed.get_or_insert_with(|| self.put_field_types.get(index)
                    .and_then(|logical| to_field(field.name(), logical).ok())
                    .is_some_and(|canonical| canonical.data_type() == field.data_type() && canonical.metadata() == field.metadata()));
                let iid = if typed {
                    let cell = ArrowCell { field, array, row: offset }.physical().ok()?;
                    cell.signed_integer().map(rtdb_columnar::EntityIdRef::Integer)
                        .or_else(|| read_entity_id(cell.field, cell.array, cell.row).ok())?.iid_in(iids)
                } else {
                    iids.of(&read_execution_value(field, array, offset).ok()?.entity_id().ok()?)
                };
                if iid != header.iid {
                    let _ = self.canonical_iids.set((iids.clone(), false));
                    return Some(false);
                }
            }
        }
        let _ = self.canonical_iids.set((iids.clone(), true));
        Some(true)
    }
    pub fn view(&self) -> &EventBatch { &self.events }
    pub fn headers(&self) -> &[EventHeader] { &self.headers.0 }

    pub fn header_charge(&self) -> usize { self.headers.1.bytes() }

    pub fn system_times(&self) -> Option<(Timestamp, Timestamp)> { self.system_times }

    pub fn header(&self, row: usize) -> Result<EventHeader> {
        self.headers.0.get(row).copied().ok_or_else(|| Anomaly::incorrect("rtdb.index/event-row", "Event row exceeds batch length"))
    }
    pub fn retained_bytes(&self) -> u64 {
        (self.owned.reservation().bytes() as u64).saturating_add(self.headers.1.bytes() as u64)
            .saturating_add(self.funded_buffer_bytes as u64)
    }

    pub fn try_join_live_run(run: &[&Self]) -> Option<Arc<Self>> {
        let (first, rest) = run.split_first()?;
        let rows = run.iter().try_fold(0usize, |rows, batch| rows.checked_add(batch.len()))?;
        if rest.is_empty() || rows > MAX_PACKED_LIVE_ROWS
            || first.events.has_entity_keys() || first.events.has_commit_positions() || first.events.has_origin_column()
        {
            return None;
        }
        let budget = first.arrow_reservation().budget().snapshot_budget()?;
        for batch in rest {
            if batch.packing_level != first.packing_level || batch.arrow().schema_ref() != first.arrow().schema_ref()
                || batch.events.has_entity_keys() || batch.events.has_commit_positions() || batch.events.has_origin_column()
                || !Arc::ptr_eq(budget, batch.arrow_reservation().budget().snapshot_budget()?)
            {
                return None;
            }
        }
        let reserved_input = run.iter().try_fold(0usize, |bytes, batch| bytes.checked_add(batch.arrow().get_array_memory_size()))?;
        if reserved_input > MAX_PACKED_LIVE_INPUT_BYTES { return None; }
        let mut packed = Self::concat_rows_of(run.iter().copied(), budget).ok()?;
        Arc::get_mut(&mut packed)?.packing_level = first.packing_level.checked_add(1)?;
        Some(packed)
    }

    pub(super) fn concat_rows_of<'a>(
        parts: impl Iterator<Item = &'a IndexBatch> + Clone, budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        let first = parts.clone().next().ok_or_else(|| invalid("Live batch concatenation requires an input"))?;
        let schema = first.arrow().schema_ref();
        let descriptors = schema.fields().iter().try_fold(std::mem::size_of::<RecordBatch>(), |bytes, field| {
            bytes.checked_add(field.size()).ok_or_else(|| invalid("Live batch descriptor size overflow"))
        })?;
        let descriptors = first.arrow().columns().iter().try_fold(descriptors, |bytes, array| {
            let array_descriptor_bytes = array.get_array_memory_size().saturating_sub(array.get_buffer_memory_size());
            bytes.checked_add(array_descriptor_bytes).ok_or_else(|| invalid("Live batch descriptor size overflow"))
        })?;
        let reservation = budget.reserve(descriptors)?;
        let inputs = parts.clone().map(IndexBatch::arrow).collect::<Vec<_>>();
        let funded = rtdb_columnar::kernel::concat_from_batches(schema, &inputs, budget)?;
        let funded_buffer_bytes = funded.retained_bytes();
        let owned = OwnedBatch::with_funded_columns(funded.as_record_batch().clone(), reservation);
        let mut packed = Self::from_owned_rows_of(owned, parts)?;
        Arc::get_mut(&mut packed).expect("concatenated batch has a single owner").funded_buffer_bytes = funded_buffer_bytes;
        Ok(packed)
    }

    pub fn owned(&self) -> &OwnedBatch { &self.owned }

    pub fn arrow(&self) -> &RecordBatch { self.owned.batch() }
    /// The batch's legacy reservation, which may cover descriptors alone when the columns own their memory.
    pub fn arrow_reservation(&self) -> &Arc<MemoryReservation> { self.owned.reservation() }
    pub fn len(&self) -> usize { self.events.len() }
    pub fn is_empty(&self) -> bool { self.events.is_empty() }
    pub fn put_types(&self) -> &StructFields<LogicalType> { &self.put_types }
    pub fn put_field_types(&self) -> &[LogicalType] { &self.put_field_types }

    /// The logical type of the put struct's `index`th child field, as `from_field` derives it.
    pub fn put_field_type(&self, index: usize) -> Option<&LogicalType> { self.put_field_types.get(index) }
}

#[derive(Clone, Debug)]
pub struct RowSource { pub batch: Arc<IndexBatch>, pub row: usize }
impl RowSource {
    pub fn header(&self) -> Result<EventHeader> { self.batch.header(self.row) }
    pub fn event(&self) -> Result<StoredEvent> { self.batch.view().read_event(self.row) }
}

#[derive(Clone, Debug)]
pub struct LiveRowLineage {
    generation: Arc<()>,
    revision: Option<Arc<LiveRowRevision>>,
}

#[derive(Clone)]
pub struct LiveRowProof {
    generation: Weak<()>,
    revision: Option<Weak<LiveRowRevision>>,
}

impl LiveRowProof {
    pub fn admits(&self, lineage: &LiveRowLineage) -> bool {
        self.descends_from(lineage) || self.is_prefix_of(lineage)
    }

    pub fn is_prefix_of(&self, lineage: &LiveRowLineage) -> bool {
        if !std::ptr::eq(self.generation.as_ptr(), Arc::as_ptr(&lineage.generation)) { return false; }
        match &self.revision {
            None => true,
            Some(revision) => revision.upgrade().is_some_and(|prefix| is_prefix(&prefix, lineage.revision.as_ref())),
        }
    }

    pub fn descends_from(&self, lineage: &LiveRowLineage) -> bool {
        if !std::ptr::eq(self.generation.as_ptr(), Arc::as_ptr(&lineage.generation)) { return false; }
        let Some(prefix) = lineage.revision.as_ref() else { return true; };
        let current = self.revision.as_ref().and_then(Weak::upgrade);
        is_prefix(prefix, current.as_ref())
    }
}

fn is_prefix(prefix: &Arc<LiveRowRevision>, mut current: Option<&Arc<LiveRowRevision>>) -> bool {
    while let Some(revision) = current {
        if revision.rows <= prefix.rows { return Arc::ptr_eq(revision, prefix); }
        current = revision.parent.as_ref();
    }
    false
}

struct LiveRowRevision {
    rows: u32,
    parent: Option<Arc<LiveRowRevision>>,
    depth: u16,
}

impl std::fmt::Debug for LiveRowRevision {
    fn fmt(&self, format: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        format.debug_struct("LiveRowRevision").field("rows", &self.rows).finish_non_exhaustive()
    }
}

impl Drop for LiveRowRevision {
    fn drop(&mut self) {
        let mut parent = self.parent.take();
        while let Some(mut revision) = parent {
            let Some(unique) = Arc::get_mut(&mut revision) else { break; };
            parent = unique.parent.take();
        }
    }
}

impl LiveRowLineage {
    pub fn empty() -> Self { Self { generation: Arc::new(()), revision: None } }

    pub fn append(&mut self, rows: u32) {
        const MAX_REVISIONS: u16 = 4096;
        let depth = self.revision.as_ref().map_or(0, |revision| revision.depth + 1);
        if depth == MAX_REVISIONS {
            *self = Self::empty();
        }
        let parent = self.revision.take();
        let depth = parent.as_ref().map_or(0, |revision| revision.depth + 1);
        self.revision = Some(Arc::new(LiveRowRevision { rows, parent, depth }));
    }

    pub fn generation_address(&self) -> usize { Arc::as_ptr(&self.generation) as usize }

    pub fn proof(&self) -> LiveRowProof {
        LiveRowProof { generation: Arc::downgrade(&self.generation), revision: self.revision.as_ref().map(Arc::downgrade) }
    }
}

/// A live table's growing relation: an append-only sequence of immutable batches, each paired with the row address it
/// starts at.
///
/// Backed by a persistent vector so every `LiveTable` version shares its prefix structurally with later versions,
/// snapshot readers see only their own stable prefix with no locks and no partially written rows, and discarded
/// optimistic applies or forked appends leave no orphaned slots and have no fixed slot limit.
#[derive(Clone, Debug, Default)]
pub struct LiveRelation {
    batches: imbl::Vector<(u32, Arc<IndexBatch>)>,
    /// Each batch's start row, in batch order. Every trie comparison looks a row up, and a binary search over
    /// contiguous starts costs a fraction of one that indexes the persistent vector at each step.
    starts: Arc<Vec<u32>>,
    retained_bytes: u64,
}

impl LiveRelation {
    pub fn starts(&self) -> &[u32] { &self.starts }

    pub fn retained_bytes(&self) -> u64 { self.retained_bytes }

    pub fn len(&self) -> usize { self.batches.len() }
    pub fn is_empty(&self) -> bool { self.batches.is_empty() }
    pub fn get(&self, index: usize) -> Option<&(u32, Arc<IndexBatch>)> { self.batches.get(index) }
    pub fn first(&self) -> Option<&(u32, Arc<IndexBatch>)> { self.batches.front() }
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &(u32, Arc<IndexBatch>)> + Clone + '_ {
        self.batches.iter()
    }
    fn partition_point(&self, mut pred: impl FnMut(&(u32, Arc<IndexBatch>)) -> bool) -> usize {
        let mut focus = self.batches.focus();
        let (mut low, mut high) = (0, focus.len());
        while low < high {
            let middle = low + (high - low) / 2;
            if pred(focus.index(middle)) { low = middle + 1; } else { high = middle; }
        }
        low
    }
    /// The batches holding `row` or any later row.
    pub fn from_row(&self, row: u32) -> impl Iterator<Item = &(u32, Arc<IndexBatch>)> + '_ {
        let first = self.partition_point(|(start, batch)| u64::from(*start) + batch.len() as u64 <= u64::from(row));
        self.batches.focus().narrow(first..).into_iter()
    }
    /// The last batch starting at or before `row`, and `row`'s offset in it.
    pub fn last_started(&self, row: u32) -> Option<(usize, u32)> {
        let index = self.starts.partition_point(|start| *start <= row).checked_sub(1)?;
        Some((index, row - self.starts[index]))
    }
    pub fn push(&mut self, start: u32, batch: Arc<IndexBatch>, pack: bool) {
        self.push_back(start, batch);
        while pack && self.pack_tail() {}
    }
    fn push_back(&mut self, start: u32, batch: Arc<IndexBatch>) {
        self.retained_bytes += batch.retained_bytes();
        self.batches.push_back((start, batch));
        Arc::make_mut(&mut self.starts).push(start);
    }
    fn pack_tail(&mut self) -> bool {
        let Some((_, last)) = self.batches.back() else { return false; };
        if last.is_empty() || last.len() > MAX_PACKED_LIVE_ROWS / 2 { return false; }

        let mut rows = 0;
        let mut largest = 0;
        let mut fan_in = None;
        for (index, (_, batch)) in self.batches.iter().rev().take(PACK_FAN_IN).enumerate() {
            if batch.packing_level != last.packing_level || batch.len() > MAX_PACKED_LIVE_ROWS - rows { break; }
            rows += batch.len();
            largest = largest.max(batch.len());
            let count = index + 1;
            let target = (MAX_PACKED_LIVE_ROWS / largest).min(PACK_FAN_IN);
            if count >= target && rows >= largest * 2 {
                fan_in = Some(count);
                break;
            }
        }
        let Some(fan_in) = fan_in else { return false; };
        let first = self.batches.len() - fan_in;
        let mut run = [last.as_ref(); PACK_FAN_IN];
        for ((_, batch), part) in self.batches.focus().narrow(first..).into_iter().zip(&mut run) {
            *part = batch.as_ref();
        }
        let Some(joined) = IndexBatch::try_join_live_run(&run[..fan_in]) else { return false; };
        let start = self.batches[first].0;
        for _ in 0..fan_in {
            if let Some((_, batch)) = self.batches.pop_back() { self.retained_bytes -= batch.retained_bytes(); }
            Arc::make_mut(&mut self.starts).pop();
        }
        self.push_back(start, joined);
        true
    }
}

/// `row_column_types` of the events' put documents, without collecting each document's types when they all match the first's.
fn event_column_types(events: &[StoredEvent]) -> Option<StructFields<LogicalType>> {
    let mut documents = events.iter().filter_map(|event| match &event.operation {
        StoredOperation::Put(document) => Some(document),
        _ => None,
    });
    let column_types = |document: &StructFields<Value>| {
        document.iter().map(|(name, value)| (name.clone(), value.logical_type())).collect::<StructFields<_>>()
    };
    let first = column_types(documents.next()?);
    if documents.clone().all(|document| {
        document.len() == first.len()
            && document.iter().zip(&first).all(|((name, value), (first_name, ty))| name == first_name && value.logical_type() == *ty)
    }) {
        return Some(first);
    }
    let types: Vec<_> = std::iter::once(first).chain(documents.map(column_types)).collect();
    row_column_types(&types)
}

/// Joins every document's column types once per column, which equals folding `merge_column_types` over the documents
/// in order: each document lacking a column contributes its own absence.
fn row_column_types(documents: &[StructFields<LogicalType>]) -> Option<StructFields<LogicalType>> {
    let (first, rest) = documents.split_first()?;
    if rest.iter().all(|document| document == first) { return Some(first.clone()); }
    let absences: Vec<_> = documents.iter().map(absent_type).collect();
    let names: OrderedSet<&String> = documents.iter().flat_map(|document| document.keys()).collect();
    Some(names.into_iter().map(|name| {
        let joined = LogicalType::join_all(documents.iter().zip(&absences).map(|(document, absent)| document.get(name).unwrap_or(absent)));
        (name.clone(), joined)
    }).collect())
}

fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::incorrect("rtdb.index/invalid-live-index", message.to_string())
}
