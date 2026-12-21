use std::sync::{Arc, OnceLock, Weak};

use arrow_array::{Array, RecordBatch, StructArray, UnionArray};
use rtdb_columnar::{ArrowCell, FundedBatch, estimate_read_value_bytes, from_field, read_entity_id, read_execution_value, to_field};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::event::{EncodedEvent, StoredEvent, StoredOperation};
use rtdb_format::batch::{EventBatch, owned_event_batch};
use {
    rtdb_value::{error::{Anomaly, Result}, id::TableIids, time::{EventHeader, EventOp}, logical::LogicalType, ordered::{OrderedSet, StructFields}, timestamp::Timestamp, value::Value},
    rtdb_format::relation_types::{absent_type, declare_column_types},
};

/// Open the deadline on a receipt before any masking, removal or summary.
/// A readable key must agree with the column. A redacted row has only the
/// column. Deletion and erasure markers carry no authority to retire a key.
pub fn receipt_horizon(event: &impl EncodedEvent) -> Result<Option<Timestamp>> {
    use rtdb_fold_core::temporal::time_map::RECEIPT_KEY;
    use rtdb_value::{logical::ScalarType, retry_identity::ReceiptKey};

    match event.header().op {
        EventOp::Put => {
            let key = event.put_cell(RECEIPT_KEY, &LogicalType::Scalar(ScalarType::Binary))?;
            let source = match key.as_ref() {
                Value::Binary(bytes) => ReceiptKey::Visible(bytes),
                _ => ReceiptKey::Missing,
            };
            source.horizon(event.retry_horizon())
        }
        EventOp::Redacted => ReceiptKey::Redacted.horizon(event.retry_horizon()),
        EventOp::Delete | EventOp::Erase => Ok(None),
    }
}

#[derive(Debug)]
pub struct IndexBatch {
    funded: FundedBatch,
    events: EventBatch,
    put_types: Arc<StructFields<LogicalType>>,
    /// The exact logical type of each put struct child, in field order, for reading cells without re-deriving it.
    put_field_types: Arc<[LogicalType]>,
    system_times: Option<(Timestamp, Timestamp)>,
    retained_bytes: u64,
    /// The first canonical-iid proof made, with the iids it was made under.
    canonical_iids: OnceLock<(TableIids, bool)>,
    // At most one hot text projection per immutable batch. A rebound batch
    // always starts cold, even when it shares the Arrow schema.
    text: OnceLock<(usize, Box<rtdb_format::fsst::FsstStringColumn>, Arc<MemoryReservation>)>,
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
        Self::from_funded(FundedBatch::admit_raw(batch, budget)?, budget)
    }
    pub fn from_funded(funded: FundedBatch, budget: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let headers = budget.reserve(Self::header_bytes(funded.num_rows())?)?;
        Self::from_funded_with_headers(funded, headers)
    }
    /// The bytes `from_funded` charges for the decoded headers of a batch of `rows` events.
    pub fn header_bytes(rows: usize) -> Result<usize> {
        rows.checked_mul(std::mem::size_of::<EventHeader>()).ok_or_else(|| invalid("Event headers exceed addressable memory"))
    }
    /// As `from_funded`, with the headers charged to a reservation the caller already holds for `header_bytes`.
    pub fn from_funded_with_headers(funded: FundedBatch, header_reservation: Arc<MemoryReservation>) -> Result<Arc<Self>> {
        let events = EventBatch::new(funded.as_record_batch().clone())?;
        let headers = (0..events.len()).map(|row| events.header(row)).collect::<Result<Vec<_>>>()?;
        Self::with_decoded_headers(funded, events, headers, header_reservation)
    }
    /// As `from_funded`, for `funded` written from events whose headers are `headers`, in row order: the writer stores each
    /// header's fields as they are, so decoding them again gives the same headers.
    pub fn from_written_headers(funded: FundedBatch, headers: Vec<EventHeader>, budget: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let header_reservation = budget.reserve(Self::header_bytes(headers.len())?)?;
        let events = EventBatch::new(funded.as_record_batch().clone())?;
        Self::with_decoded_headers(funded, events, headers, header_reservation)
    }
    /// As `from_written_headers`, reusing `original`'s derived put column types when the Arrow schema is unchanged.
    pub fn from_rebound(
        original: &Self,
        funded: FundedBatch,
        headers: Vec<EventHeader>,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        if !Arc::ptr_eq(funded.schema(), original.arrow().schema_ref())
            && funded.schema() != original.arrow().schema_ref()
        {
            return Self::from_written_headers(funded, headers, budget);
        }
        if headers.len() != funded.num_rows() {
            return Err(invalid("Event headers and rows disagree"));
        }
        let header_reservation = budget.reserve(Self::header_bytes(headers.len())?)?;
        let events = original.events.with_same_schema(funded.as_record_batch().clone())?;
        let system_times = headers.iter().map(|header| header.system_from)
            .fold(None, |times: Option<(Timestamp, Timestamp)>, time| Some(times.map_or((time, time), |(first, last)| (first.min(time), last.max(time)))));
        let retained_bytes = (funded.retained_bytes() as u64).saturating_add(header_reservation.bytes() as u64);
        Ok(Arc::new(Self {
            funded,
            events,
            put_types: Arc::clone(&original.put_types),
            put_field_types: Arc::clone(&original.put_field_types),
            system_times,
            retained_bytes,
            canonical_iids: OnceLock::new(), text: OnceLock::new(),
            packing_level: 0,
            headers: (headers.into_boxed_slice(), header_reservation),
        }))
    }
    fn with_decoded_headers(
        funded: FundedBatch, events: EventBatch, headers: Vec<EventHeader>, header_reservation: Arc<MemoryReservation>,
    ) -> Result<Arc<Self>> {
        if headers.len() != events.len() { return Err(invalid("Event headers and rows disagree")); }
        let schema = funded.schema();
        let index = schema.index_of("op").map_err(invalid)?;
        let ty = from_field(schema.field(index))?;
        let put_types = Arc::new(ty.legs().into_iter().find_map(|leg| match leg { LogicalType::Struct(fields) => Some(fields), _ => None }).unwrap_or_default());
        let put_field_types: Arc<[LogicalType]> = match schema.field(index).data_type() {
            arrow_schema::DataType::Union(legs, _) => match legs.iter().find(|(_, leg)| leg.name() == "put").map(|(_, leg)| leg.data_type()) {
                Some(arrow_schema::DataType::Struct(fields)) => fields.iter().map(|field| from_field(field)).collect::<Result<Vec<_>>>()?.into(),
                _ => Arc::from([]),
            },
            _ => Arc::from([]),
        };
        let system_times = headers.iter().map(|header| header.system_from)
            .fold(None, |times: Option<(Timestamp, Timestamp)>, time| Some(times.map_or((time, time), |(first, last)| (first.min(time), last.max(time)))));
        let retained_bytes = (funded.retained_bytes() as u64).saturating_add(header_reservation.bytes() as u64);
        Ok(Arc::new(Self { funded, events, put_types, put_field_types, system_times, retained_bytes, canonical_iids: OnceLock::new(), text: OnceLock::new(), packing_level: 0, headers: (headers.into_boxed_slice(), header_reservation) }))
    }
    /// As `from_funded`, for `funded` holding the rows of `parts` in order with their event columns unchanged, such as their
    /// concatenation or a copy with a column added: the parts' decoded headers and put types are taken rather than derived again.
    /// An operation layout or row count that differs from the parts' is derived afresh.
    pub fn from_funded_rows_of<'a>(funded: FundedBatch, parts: impl Iterator<Item = &'a IndexBatch> + Clone, budget: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let rows = funded.num_rows();
        let same_rows = parts.clone().try_fold(0usize, |count, part| count.checked_add(part.len())) == Some(rows);
        let same_layout = {
            let schema = funded.schema();
            schema.index_of("op").is_ok_and(|index| {
                let op = schema.field(index);
                parts.clone().all(|part| {
                    let schema = part.arrow().schema_ref();
                    schema.index_of("op").is_ok_and(|index| schema.field(index) == op)
                })
            })
        };
        let Some(first) = parts.clone().next().filter(|_| same_rows && same_layout) else { return Self::from_funded(funded, budget); };
        let header_reservation = budget.reserve(Self::header_bytes(rows)?)?;
        let events = EventBatch::new(funded.as_record_batch().clone())?;
        let mut system_times: Option<(Timestamp, Timestamp)> = None;
        let mut headers = Vec::with_capacity(rows);
        for part in parts {
            headers.extend_from_slice(&part.headers.0);
            if let Some((low, high)) = part.system_times {
                system_times = Some(system_times.map_or((low, high), |(first, last)| (first.min(low), last.max(high))));
            }
        }
        let retained_bytes = (funded.retained_bytes() as u64).saturating_add(header_reservation.bytes() as u64);
        Ok(Arc::new(Self {
            funded, events, put_types: Arc::clone(&first.put_types), put_field_types: Arc::clone(&first.put_field_types), system_times,
            retained_bytes, canonical_iids: OnceLock::new(), text: OnceLock::new(), packing_level: 0, headers: (headers.into_boxed_slice(), header_reservation),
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
    /// Copies stored events and attaches bounded retry horizons when any row carries one.
    pub fn copy_events_with_retry_horizons(
        events: &[StoredEvent],
        declared: &StructFields<LogicalType>,
        horizons: &[Option<Timestamp>],
        budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        let batch = Self::copy_events(events, declared, budget)?;
        batch.with_retry_horizons(horizons, budget)
    }
    /// Attaches bounded retry horizons to this batch when any row carries one or the column is already present.
    pub fn with_retry_horizons(self: &Arc<Self>, horizons: &[Option<Timestamp>], budget: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        if horizons.len() != self.len() {
            return Err(invalid("Retry horizon count disagrees with event batch length"));
        }
        if !horizons.iter().any(Option::is_some)
            && self.arrow().column_by_name(rtdb_format::event::RETRY_HORIZON_FIELD).is_none()
        {
            return Ok(Arc::clone(self));
        }
        let funded = rtdb_format::batch::append_retry_horizons(self.funded(), horizons.iter().copied(), budget)?;
        Self::from_funded_rows_of(funded, std::iter::once(self.as_ref()), budget)
    }
    /// Derives bounded retry horizons from receipt keys on `rtdb$receipts` puts and attaches them as a column.
    pub fn with_receipt_retry_horizons(self: &Arc<Self>, budget: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let mut horizons = Vec::with_capacity(self.len());
        for row in 0..self.len() {
            let event = self.view().event_ref(row, self.put_field_types())?;
            horizons.push(receipt_horizon(&event)?);
        }
        self.with_retry_horizons(&horizons, budget)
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
        let funded = owned_event_batch(events, has_put.then_some(fields), copy, budget)?;
        Self::from_written_headers(funded, events.iter().map(StoredEvent::header).collect(), budget)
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
    /// Optional physical put-column acceleration. The batch owns both the
    /// compressed bytes and their budget lease, independently of query lifetime.
    pub fn compressed_text(&self, name: &str) -> Option<&rtdb_format::fsst::FsstStringColumn> {
        use rtdb_value::logical::ScalarType;
        let put = self.events.put_document().ok()??;
        let index = put.fields().iter().position(|field| field.name() == name)?;
        if let Some((cached, column, _)) = self.text.get() {
            return (*cached == index).then_some(column.as_ref());
        }
        let ty = self.put_field_type(index)?;
        let scalar = match ty { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
        if *scalar != LogicalType::Scalar(ScalarType::Utf8) { return None; }
        let strings = put.column(index).as_any().downcast_ref::<arrow_array::StringArray>()?;
        if strings.null_count() != 0 || strings.len() < 128 { return None; }
        // Cover the bounded training map and ranking vector, borrowed slices,
        // offsets, and worst-case escaped payload including Vec growth.
        let bytes = strings.value_data().len().checked_mul(4)?
            .checked_add(strings.len().checked_mul(32)?)?.checked_add(2 << 20)?;
        let mut lease = self.arrow_reservation().budget().try_reserve(bytes)?;
        let rows: Vec<_> = (0..strings.len()).map(|i| strings.value(i).as_bytes()).collect();
        let column = rtdb_format::fsst::FsstStringColumn::new(&rows);
        drop(rows);
        Arc::get_mut(&mut lease)?.shrink_to(column.retained_bound()).ok()?;
        let (cached, column, _) = self.text.get_or_init(|| (index, Box::new(column), lease));
        (*cached == index).then_some(column.as_ref())
    }

    pub fn view(&self) -> &EventBatch { &self.events }
    pub fn headers(&self) -> &[EventHeader] { &self.headers.0 }

    pub fn header_charge(&self) -> usize { self.headers.1.bytes() }

    pub fn system_times(&self) -> Option<(Timestamp, Timestamp)> { self.system_times }

    pub fn header(&self, row: usize) -> Result<EventHeader> {
        self.headers.0.get(row).copied().ok_or_else(|| Anomaly::from_code(crate::errors::EVENT_ROW, "Event row exceeds batch length"))
    }
    pub fn retained_bytes(&self) -> u64 {
        self.retained_bytes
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
        let inputs = parts.clone().map(IndexBatch::funded).collect::<Vec<_>>();
        let funded = rtdb_columnar::kernel::concat_batches(schema, &inputs, budget)?;
        Self::from_funded_rows_of(funded, parts, budget)
    }

    pub fn funded(&self) -> &FundedBatch { &self.funded }

    pub fn arrow(&self) -> &RecordBatch { self.funded.as_record_batch() }
    /// The batch's header reservation, which carries the owning memory budget.
    pub fn arrow_reservation(&self) -> &Arc<MemoryReservation> { &self.headers.1 }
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
    /// Appends a contiguous group of `(start_row, batch)` entries in one `starts` mutation,
    /// coalescing compatible level-0 runs in one concatenation pass when `pack` is true.
    pub fn push_group(&mut self, incoming: &[(u32, Arc<IndexBatch>)], pack: bool) {
        if incoming.is_empty() { return; }
        if !pack || incoming.len() == 1 {
            let starts = Arc::make_mut(&mut self.starts);
            starts.reserve(incoming.len());
            for (start, batch) in incoming {
                self.retained_bytes += batch.retained_bytes();
                self.batches.push_back((*start, Arc::clone(batch)));
                starts.push(*start);
            }
            while pack && self.pack_tail() {}
            return;
        }
        // Coalesce contiguous compatible level-0 runs inside the incoming group into single level-1 batches
        // before pushing, avoiding repeated 8-row concatenations during a burst group commit.
        let mut cursor = 0usize;
        while cursor < incoming.len() {
            let first = &incoming[cursor];
            if first.1.packing_level == 0 && !first.1.is_empty() && first.1.len() <= MAX_PACKED_LIVE_ROWS / 2 {
                let mut end = cursor + 1;
                let mut rows = first.1.len();
                let mut bytes = first.1.arrow().get_array_memory_size();
                while end < incoming.len() {
                    let next = &incoming[end].1;
                    if next.packing_level != 0 || next.is_empty()
                        || rows + next.len() > MAX_PACKED_LIVE_ROWS
                        || next.arrow().schema_ref() != first.1.arrow().schema_ref()
                    {
                        break;
                    }
                    let next_bytes = next.arrow().get_array_memory_size();
                    if bytes.saturating_add(next_bytes) > MAX_PACKED_LIVE_INPUT_BYTES {
                        break;
                    }
                    rows += next.len();
                    bytes += next_bytes;
                    end += 1;
                }
                if end - cursor >= PACK_FAN_IN {
                    let run: Vec<&IndexBatch> = incoming[cursor..end].iter().map(|(_, b)| b.as_ref()).collect();
                    if let Some(joined) = IndexBatch::try_join_live_run(&run) {
                        self.push_back(first.0, joined);
                        while self.pack_tail() {}
                        cursor = end;
                        continue;
                    }
                }
            }
            self.push_back(first.0, Arc::clone(&first.1));
            while self.pack_tail() {}
            cursor += 1;
        }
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
    Anomaly::from_code(crate::errors::INVALID_LIVE_INDEX, message.to_string())
}
