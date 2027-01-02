mod compact;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rows_step;
use rows_step::BatchStorage;

pub use compact::{CompactBinaryList, CompactCellRef};
use compact::CompactPuts;

use std::{convert::Infallible, sync::{Arc, OnceLock}};

use arrow_array::{Array, RecordBatch, StructArray, UnionArray};
use rtdb_columnar::{ArrowCell, FundedBatch, estimate_read_value_bytes, from_field, read_entity_id, read_execution_value, to_field};
use rtdb_storage_encoding::byte_sum::ByteSum;
use crate::unread_cell::{judged_row, told};
use super::relation::{self, BatchStore, Packing, Part};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::event::{EncodedEvent, PageEvent, StoredEvent, StoredOperation};
use rtdb_format::batch::{EventBatch, EventHeaderReader, EventSchema, owned_event_batch, owned_event_batch_ref, owned_event_batch_sharing};
use rtdb_unit_store::decoded_page::{CachedEventPage, CachedPageSummary};
use rtdb_storage_encoding::{id::{Iid, TableIids, TableRef}, time::{EventHeader, EventOp, EventOrigin}};
use {rtdb_value::{
    error::{Anomaly, Result},
    timestamp::Timestamp,
}, rtdb_storage_encoding::{
    logical::LogicalType,
    ordered::{OrderedSet, StructFields},
    value::Value,
}};
use rtdb_schema_vocab::relation_types::{absent_type, declare_column_types_into};

/// Open the deadline on a receipt before any masking, removal or summary.
/// A readable key must agree with the column. A redacted row has only the
/// column. Deletion and erasure markers carry no authority to retire a key.
pub fn receipt_horizon(event: &impl EncodedEvent) -> Result<Option<Timestamp>> {
    use rtdb_fold_core::temporal::time_map::RECEIPT_KEY;
    use {rtdb_storage_encoding::logical::ScalarType, rtdb_domain::retry_identity::ReceiptKey};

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

/// Zero-allocation receipt horizon check directly over a `CompactPuts` batch.
pub fn compact_receipt_horizon(batch: &IndexBatch, row: usize) -> Result<Option<Timestamp>> {
    use rtdb_fold_core::temporal::time_map::RECEIPT_KEY;

    compact_receipt_horizon_at(batch, row, batch.compact_col_index(RECEIPT_KEY))
}

/// As [`compact_receipt_horizon`], using a pre-resolved column ordinal for `RECEIPT_KEY`.
pub fn compact_receipt_horizon_at(batch: &IndexBatch, row: usize, key_col: Option<usize>) -> Result<Option<Timestamp>> {
    use rtdb_domain::retry_identity::ReceiptKey;

    let source = match key_col.and_then(|col| batch.compact_cell_at(row, col)) {
        Some(CompactCellRef::Binary(bytes)) => ReceiptKey::Visible(bytes),
        _ => ReceiptKey::Missing,
    };
    source.horizon(batch.compact_retry_horizon(row))
}

#[derive(Debug)]
pub(super) enum Headers {
    One([EventHeader; 1]),
    Many(Box<[EventHeader]>),
    Page {
        summary: Arc<CachedPageSummary>,
        materialized: OnceLock<Box<[EventHeader]>>,
    },
}

/// Zero-allocation header access over either a live slice or a persisted Arrow event page.
pub enum BatchHeaders<'a> {
    Slice(&'a [EventHeader]),
    Arrow(EventHeaderReader<'a>),
}

impl BatchHeaders<'_> {
    #[inline]
    pub fn len(&self) -> usize {
        match self { Self::Slice(slice) => slice.len(), Self::Arrow(reader) => reader.len() }
    }
    #[inline]
    pub fn is_empty(&self) -> bool { self.len() == 0 }

    #[inline]
    pub fn iid(&self, row: usize) -> Result<Iid> {
        match self {
            Self::Slice(slice) => slice.get(row).map(|h| h.iid)
                .ok_or_else(|| Anomaly::from_code(crate::errors::EVENT_ROW, "Event row exceeds batch length")),
            Self::Arrow(reader) => reader.iid(row),
        }
    }

    #[inline]
    pub fn iid_u128(&self, row: usize) -> Result<u128> {
        match self {
            Self::Slice(slice) => slice.get(row).map(|h| u128::from_be_bytes(h.iid.0))
                .ok_or_else(|| Anomaly::from_code(crate::errors::EVENT_ROW, "Event row exceeds batch length")),
            Self::Arrow(reader) => reader.iid_u128(row),
        }
    }

    #[inline]
    pub fn plain_iids(&self) -> Option<&[[u8; 16]]> {
        match self {
            Self::Slice(_) => None,
            Self::Arrow(reader) => reader.plain_iids(),
        }
    }

    #[inline]
    pub fn slice(&self) -> Option<&[EventHeader]> {
        match self {
            Self::Slice(slice) => Some(slice),
            Self::Arrow(_) => None,
        }
    }

    #[inline]
    pub fn get(&self, row: usize) -> Result<EventHeader> {
        match self {
            Self::Slice(slice) => slice.get(row).copied()
                .ok_or_else(|| Anomaly::from_code(crate::errors::EVENT_ROW, "Event row exceeds batch length")),
            Self::Arrow(reader) => reader.get(row),
        }
    }
}

impl Headers {
    fn from_vec(headers: Vec<EventHeader>) -> Self {
        match headers.as_slice() {
            [one] => Self::One([*one]),
            _ => Self::Many(headers.into_boxed_slice()),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::One(_) => 1,
            Self::Many(many) => many.len(),
            Self::Page { summary, .. } => summary.len,
        }
    }

    fn system_times(&self) -> Option<(Timestamp, Timestamp)> {
        match self {
            Self::One(one) => header_times(one),
            Self::Many(many) => header_times(many),
            Self::Page { summary, .. } => summary.system_times,
        }
    }
}

#[derive(Debug)]
enum ArrowPageStorage {
    Funded {
        funded: FundedBatch,
        events: EventBatch,
    },
    /// A warm `CachedEventPage` whose buffers are already validated and immutable.
    /// Holds `charge` and `backing` for the lifetime of the `IndexBatch`, materializing
    /// a full `FundedBatch` only if a caller explicitly requests `IndexBatch::funded()`.
    Cached {
        batch: Arc<RecordBatch>,
        events: Arc<EventBatch>,
        charge: Arc<MemoryReservation>,
        backing: Option<Arc<dyn rtdb_columnar::FundedCustody>>,
        funded: OnceLock<FundedBatch>,
    },
}

impl ArrowPageStorage {
    #[inline]
    fn from_funded(funded: FundedBatch, events: EventBatch) -> Box<Self> {
        Box::new(Self::Funded { funded, events })
    }

    #[inline]
    fn events(&self) -> &EventBatch {
        match self {
            Self::Funded { events, .. } => events,
            Self::Cached { events, .. } => events.as_ref(),
        }
    }

    #[inline]
    fn record_batch(&self) -> &RecordBatch {
        match self {
            Self::Funded { funded, .. } => funded.as_record_batch(),
            Self::Cached { batch, .. } => batch.as_ref(),
        }
    }

    #[inline]
    fn schema(&self) -> &arrow_schema::SchemaRef {
        match self {
            Self::Funded { funded, .. } => funded.schema(),
            Self::Cached { batch, .. } => batch.schema_ref(),
        }
    }

    #[inline]
    fn schema_reservation(&self) -> Option<&Arc<MemoryReservation>> {
        match self {
            Self::Funded { funded, .. } => funded.schema_reservation(),
            Self::Cached { .. } => None,
        }
    }

    #[allow(clippy::expect_used, reason = "CachedEventPage holds an already-validated Arrow RecordBatch whose buffer rewrapping cannot fail.")]
    fn funded(&self) -> &FundedBatch {
        match self {
            Self::Funded { funded, .. } => funded,
            Self::Cached { batch, charge, backing, funded, .. } => funded.get_or_init(|| {
                FundedBatch::admit_transport(batch.as_ref().clone(), Arc::clone(charge), backing.clone())
                    .expect("CachedEventPage holds an already-validated Arrow RecordBatch")
            }),
        }
    }
}

#[derive(Debug)]
pub struct IndexBatch {
    storage: BatchStorage<Box<ArrowPageStorage>, CompactPuts>,
    put_types: Arc<StructFields<LogicalType>>,
    /// The exact logical type of each put struct child, in field order, for reading cells without re-deriving it.
    put_field_types: Arc<[LogicalType]>,
    /// The schema that this batch shares with the others of its table, with the charge for it.
    schema: Option<Arc<EventSchema>>,
    system_times: Option<(Timestamp, Timestamp)>,
    retained_bytes: u64,
    /// The first canonical-iid proof made, with the iids it was made under.
    canonical_iids: OnceLock<Box<(TableIids, bool)>>,
    // At most one hot text projection per immutable batch. A rebound batch
    // always starts cold, even when it shares the Arrow schema.
    text: OnceLock<Box<(usize, rtdb_format::fsst::FsstStringColumn, Arc<MemoryReservation>)>>,
    packing_level: u8,
    /// Every row's header, decoded once with the batch: a scan reads each row's several times, and a batch is shared by every query.
    headers: (Headers, Arc<MemoryReservation>),
}

#[derive(Clone, Copy)]
enum EventBuild { Write, CopyInferred, CopyCaptured }

fn reserve_iid(charge: &mut MemoryReservation, cell: &ArrowCell<'_>) -> Option<()> {
    let estimate = estimate_read_value_bytes(cell.field, cell.array, cell.row).ok()?;
    charge.cover(rows_step::iid_reservation(estimate)?).ok()
}

fn cell_iid(cell: ArrowCell<'_>, typed: bool, iids: &TableIids) -> Option<rtdb_storage_encoding::id::Iid> {
    if typed {
        let cell = cell.physical().ok()?;
        let id = cell.signed_integer().map(rtdb_columnar::EntityIdRef::Integer)
            .or_else(|| read_entity_id(cell.field, cell.array, cell.row).ok())?;
        Some(id.iid_in(iids))
    } else {
        execution_iid(cell, iids).ok()
    }
}

fn execution_iid(cell: ArrowCell<'_>, iids: &TableIids) -> Result<rtdb_storage_encoding::id::Iid> {
    let value = read_execution_value(cell.field, cell.array, cell.row)?;
    Ok(iids.of(&value.entity_id()?))
}

fn extract_put_types(op: &arrow_schema::Field) -> Result<(Arc<StructFields<LogicalType>>, Arc<[LogicalType]>)> {
    let put_leg = match op.data_type() {
        arrow_schema::DataType::Union(legs, _) => Some(legs.iter()
            .find(|(_, leg)| leg.name() == "put")
            .map(|(_, leg)| leg.as_ref())),
        _ => None,
    };
    let Some(source) = rows_step::put_source(op, put_leg) else {
        return Ok((Arc::new(StructFields::new()), Arc::from([])));
    };
    let (Some(_), arrow_schema::DataType::Struct(fields)) = (put_leg, source.data_type()) else {
        return logical_put_types(source);
    };
    let mut physical = Vec::with_capacity(fields.len());
    let mut logical = StructFields::with_capacity(fields.len());
    for field in fields {
        let ty = from_field(field)?;
        let unencoded = if ty.is_unencoded() { ty.clone() } else { ty.unencoded() };
        logical.insert(field.name().clone(), unencoded);
        physical.push(ty);
    }
    Ok((Arc::new(logical), physical.into()))
}

fn logical_put_types(source: &arrow_schema::Field) -> Result<(Arc<StructFields<LogicalType>>, Arc<[LogicalType]>)> {
    let ty = from_field(source)?;
    let logical = ty.legs().into_iter().find_map(|leg| match leg {
        LogicalType::Struct(fields) => Some(fields),
        _ => None,
    }).unwrap_or_default();
    Ok((Arc::new(logical), Arc::from([])))
}

fn same_operation_layout<'a>(funded: &FundedBatch, mut parts: impl Iterator<Item = &'a IndexBatch>) -> bool {
    let schema = funded.schema();
    schema.index_of("op").is_ok_and(|index| {
        let op = schema.field(index);
        parts.all(|part| {
            let schema = part.schema_ref();
            schema.index_of("op").is_ok_and(|index| schema.field(index) == op)
        })
    })
}

fn header_times(headers: &[EventHeader]) -> Option<(Timestamp, Timestamp)> {
    headers.iter().fold(None, |times, header| Some(extend_times(times, header.system_from, header.system_from)))
}

fn extend_times(times: Option<(Timestamp, Timestamp)>, low: Timestamp, high: Timestamp) -> (Timestamp, Timestamp) {
    let Some((first, last)) = times else { return (low, high) };
    let (start, end) = rows_step::time_span(first.0, last.0, low.0, high.0);
    (Timestamp(start), Timestamp(end))
}

fn summarize_page(events: &EventBatch) -> Result<CachedPageSummary> {
    if let Some(summary) = summarize_page_puts_fast(events)? {
        return Ok(summary);
    }
    summarize_page_general(events)
}

/// Fast raw-slice summary for the common persisted page shape: ordered plain-IID puts with
/// no event positions or commit positions. Decodes at most 4 `EventHeader`s instead of one per row.
fn summarize_page_puts_fast(events: &EventBatch) -> Result<Option<CachedPageSummary>> {
    let len = events.len();
    if len == 0 {
        return Ok(Some(CachedPageSummary {
            len: 0, system_times: None, ordered: true, consecutive_operations: true,
            first: None, last: None, puts: None,
        }));
    }
    let reader = events.header_reader()?;
    if reader.has_event_positions() || reader.has_commits() {
        return Ok(None);
    }
    let Some(iids) = reader.plain_iids() else { return Ok(None); };
    let operations = reader.operations();
    let type_ids: &[i8] = operations.type_ids().as_ref();
    let sys = reader.system_from_values();
    let vf = reader.valid_from_values();
    let vt = reader.valid_to_values();
    if iids.len() < len || type_ids.len() < len || sys.len() < len || vf.len() < len || vt.len() < len {
        return Ok(None);
    }
    let first = reader.get(0)?;
    if first.op != EventOp::Put {
        return Ok(None);
    }
    let first_type = type_ids[0];
    let first_offset = operations.value_offset(0);
    let offsets = operations.offsets().map(|o| o.as_ref());
    let first_vf = vf[0];
    let first_vt = vt[0];
    let mut min_sys = sys[0];
    let mut max_sys = sys[0];
    let mut oldest_idx = 0usize;
    let mut newest_idx = 0usize;
    let mut iid_count = 1usize;
    let mut strict_times = true;
    let mut consecutive_operations = true;
    let mut overlap: Option<rtdb_value::time::Interval> = None;
    let mut puts_valid = true;

    for at in 1..len {
        if type_ids[at] != first_type {
            return Ok(None);
        }
        if consecutive_operations {
            let val_off = match offsets {
                Some(offs) => usize::try_from(offs[at]).unwrap_or(usize::MAX),
                None => operations.value_offset(at),
            };
            consecutive_operations = rows_step::operation_at_offset(true, first_offset, at, val_off);
        }
        match iids[at].cmp(&iids[at - 1]) {
            std::cmp::Ordering::Greater => {
                iid_count = iid_count.saturating_add(1);
            }
            std::cmp::Ordering::Equal => {
                if sys[at] > sys[at - 1] {
                    return Ok(None);
                }
                if sys[at] == sys[at - 1] {
                    strict_times = false;
                }
            }
            std::cmp::Ordering::Less => return Ok(None),
        }
        let s = sys[at];
        if s < min_sys {
            min_sys = s;
            oldest_idx = at;
        }
        if s > max_sys {
            max_sys = s;
            newest_idx = at;
        }
        let row_vf = vf[at];
        let row_vt = vt[at];
        if row_vf != first_vf || row_vt != first_vt {
            let row_valid = rtdb_value::time::Interval::new(Timestamp(row_vf), Timestamp(row_vt))?;
            if puts_valid {
                match overlap.unwrap_or(first.valid_time).intersection(row_valid) {
                    Some(inter) => overlap = Some(inter),
                    None => puts_valid = false,
                }
            }
        }
    }

    let last = if len == 1 { first } else { reader.get(len - 1)? };
    let oldest = if oldest_idx == 0 { first } else if oldest_idx == len - 1 { last } else { reader.get(oldest_idx)? };
    let newest = if newest_idx == 0 { first } else if newest_idx == len - 1 { last } else { reader.get(newest_idx)? };
    let puts = puts_valid.then_some(rtdb_unit_store::decoded_page::CachedPutBounds {
        oldest, newest, through: 0, iid_count, overlap, strict_times,
    });
    Ok(Some(CachedPageSummary {
        len,
        system_times: Some((Timestamp(min_sys), Timestamp(max_sys))),
        ordered: true,
        consecutive_operations,
        first: Some(first),
        last: Some(last),
        puts,
    }))
}

fn summarize_page_general(events: &EventBatch) -> Result<CachedPageSummary> {
    use rtdb_storage_encoding::time::row_rank::precedes;
    let len = events.len();
    let mut system_times = None;
    let mut ordered = true;
    let mut previous = None;
    let mut first = None;
    let mut last = None;
    let mut puts = None;
    let operations = events.operations()?;
    let reader = events.header_reader()?;
    let mut consecutive_operations = true;
    for at in 0..len {
        let header = reader.get(at)?;
        if at == 0 { first = Some(header); }
        last = Some(header);
        if at != 0 && consecutive_operations {
            consecutive_operations = rows_step::operation_at_offset(
                operations.type_id(at) == operations.type_id(0),
                operations.value_offset(0), at, operations.value_offset(at),
            );
        }
        system_times = Some(extend_times(system_times, header.system_from, header.system_from));
        let rank = header.rank((0, 0, 0));
        ordered = rows_step::extend_page_order(ordered, previous.is_some_and(|last| precedes(rank, last)));
        previous = Some(rank);
        super::PagePuts::summarize_put(&mut puts, at, header);
    }
    let puts = if ordered { puts.and_then(|accum| accum.finish()) } else { None };
    Ok(CachedPageSummary {
        len, system_times, ordered, consecutive_operations, first, last, puts,
    })
}

pub(crate) trait PutEvent: EncodedEvent {
    fn put_document(&self) -> Option<&StructFields<Value>>;
}

impl PutEvent for StoredEvent {
    fn put_document(&self) -> Option<&StructFields<Value>> {
        match &self.operation {
            StoredOperation::Put(document) => Some(document),
            _ => None,
        }
    }
}

fn schema_charge<E: PutEvent>(events: &[E], declared: &StructFields<LogicalType>) -> Result<usize> {
    let overflow = || invalid("Put schema allocation size overflow");
    let mut schema_bytes = ByteSum::of(4096);
    for (name, ty) in declared {
        schema_bytes = schema_bytes.plus(name.len()).plus(ty.retained_bytes().map_err(|_| overflow())?);
    }
    for event in events {
        if let Some(document) = event.put_document() {
            schema_bytes = schema_bytes.plus(Value::document_retained_bytes(document)?);
        }
    }
    schema_bytes.times(4).get().ok_or_else(overflow)
}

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
        ByteSum::of(std::mem::size_of::<EventHeader>()).times(rows).get()
            .ok_or_else(|| invalid("Event headers exceed addressable memory"))
    }
    /// As `from_funded`, with the headers charged to a reservation the caller already holds for `header_bytes`.
    pub fn from_funded_with_headers(funded: FundedBatch, header_reservation: Arc<MemoryReservation>) -> Result<Arc<Self>> {
        let events = EventBatch::new(funded.as_record_batch().clone())?;
        let headers = (0..events.len()).map(events.prepare_headers()?).collect::<Result<Vec<_>>>()?;
        Self::with_decoded_headers(funded, events, Headers::from_vec(headers), header_reservation)
    }

    /// Rebind the Arrow buffers to this read's grant. Only decoded values, never
    /// a grant or a visibility decision, are shared across queries.
    pub(crate) fn from_page(
        page: &CachedEventPage, mut charge: Arc<MemoryReservation>, budget: &Arc<MemoryBudget>,
        backing: Option<Arc<dyn rtdb_columnar::FundedCustody>>,
    ) -> Result<Arc<Self>> {
        let Some(original) = &page.events else {
            let funded = FundedBatch::admit_transport(page.batch.as_ref().clone(), charge, backing)?;
            return Self::from_funded(funded, budget);
        };
        let summary_bytes = std::mem::size_of::<CachedPageSummary>();
        let charge_bytes = charge.bytes();
        let header_reservation = if let Some(lease) = Arc::get_mut(&mut charge) {
            lease.cover(charge_bytes.saturating_add(summary_bytes))?;
            Arc::clone(&charge)
        } else {
            budget.reserve(summary_bytes)?
        };
        let summary = match page.summary.get() {
            Some(summary) => Arc::clone(summary),
            None => {
                let decoded = summarize_page(original.as_ref())?;
                Arc::clone(page.summary.get_or_init(|| Arc::new(decoded)))
            }
        };
        let headers = Headers::Page { summary, materialized: OnceLock::new() };
        if !rows_step::headers_match(headers.len(), original.len()) {
            return Err(invalid("Event headers and rows disagree"));
        }
        let (put_types, put_field_types) = match original.cached_put_types() {
            Some(cached) => cached,
            None => {
                let schema = page.batch.schema_ref();
                let index = schema.index_of("op").map_err(invalid)?;
                let (put_types, put_field_types) = extract_put_types(schema.field(index))?;
                original.seed_put_types_shared(&put_types, &put_field_types);
                (put_types, put_field_types)
            }
        };
        let system_times = headers.system_times();
        let retained_bytes = rows_step::batch_charge(charge_bytes as u64, summary_bytes as u64);
        let storage = Box::new(ArrowPageStorage::Cached {
            batch: Arc::clone(&page.batch),
            events: Arc::clone(original),
            charge,
            backing,
            funded: OnceLock::new(),
        });
        Ok(Arc::new(Self {
            storage: BatchStorage::Arrow(storage),
            schema: None,
            put_types,
            put_field_types,
            system_times,
            retained_bytes,
            canonical_iids: OnceLock::new(),
            text: OnceLock::new(),
            packing_level: 0,
            headers: (headers, header_reservation),
        }))
    }

    /// Whether a stored page has already been checked in IID and descending system-position order.
    pub fn known_ordered(&self) -> bool {
        rows_step::known_page_order(match &self.headers.0 {
            Headers::Page { summary, .. } => Some(summary.ordered),
            Headers::One(_) | Headers::Many(_) => None,
        })
    }

    pub fn page_puts(&self) -> Option<super::PagePuts<'_>> {
        match &self.headers.0 {
            Headers::Page { summary, .. } if self.known_ordered() => summary.puts.as_ref().map(super::PagePuts::from_cached),
            Headers::Page { .. } | Headers::One(_) | Headers::Many(_) => None,
        }
    }

    /// True only when the events point at consecutive offsets of a single union leg.
    pub fn consecutive_operations(&self) -> bool {
        match &self.headers.0 {
            Headers::Page { summary, .. } => summary.consecutive_operations,
            Headers::One(_) | Headers::Many(_) => false,
        }
    }

    /// As `from_funded`, for `funded` written from events whose headers are `headers`, in row order: the writer stores each
    /// header's fields as they are, so decoding them again gives the same headers.
    pub fn from_written_headers(funded: FundedBatch, headers: Vec<EventHeader>, budget: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let header_reservation = budget.reserve(Self::header_bytes(headers.len())?)?;
        let events = EventBatch::new(funded.as_record_batch().clone())?;
        Self::with_decoded_headers(funded, events, Headers::from_vec(headers), header_reservation)
    }
    /// As `from_written_headers`, reusing `original`'s derived put column types when the Arrow schema is unchanged.
    pub fn from_rebound(
        original: &Self,
        funded: FundedBatch,
        headers: Vec<EventHeader>,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        if !Arc::ptr_eq(funded.schema(), original.schema_ref())
            && funded.schema() != original.schema_ref()
        {
            return Self::from_written_headers(funded, headers, budget);
        }
        if !rows_step::headers_match(headers.len(), funded.num_rows()) {
            return Err(invalid("Event headers and rows disagree"));
        }
        let header_reservation = budget.reserve(Self::header_bytes(headers.len())?)?;
        let events = match &original.storage {
            BatchStorage::Arrow(arrow) => arrow.events().with_same_schema(funded.as_record_batch().clone())?,
            BatchStorage::Compact(_) => {
                let events = EventBatch::new(funded.as_record_batch().clone())?;
                events.seed_put_types(&original.put_types, &original.put_field_types);
                events
            }
        };
        let system_times = header_times(&headers);
        let retained_bytes = rows_step::batch_charge(funded.retained_bytes() as u64, header_reservation.bytes() as u64);
        let (funded, schema) = original.share_schema(funded);
        Ok(Arc::new(Self {
            storage: BatchStorage::Arrow(ArrowPageStorage::from_funded(funded, events)),
            schema,
            put_types: Arc::clone(&original.put_types),
            put_field_types: Arc::clone(&original.put_field_types),
            system_times,
            retained_bytes,
            canonical_iids: OnceLock::new(), text: OnceLock::new(),
            packing_level: 0,
            headers: (Headers::from_vec(headers), header_reservation),
        }))
    }
    /// The rows `rows` of this batch, lying where they lie: the slice shares the schema, the types and the allocations, and
    /// pays only for its own headers. It counts its share of the retained bytes, so the slices of a batch sum to the batch.
    pub fn slice(&self, rows: std::ops::Range<usize>, budget: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let outside = || invalid("Event slice exceeds its batch");
        let headers = self.headers().get(rows.clone()).ok_or_else(outside)?.to_vec();
        let header_reservation = budget.reserve(Self::header_bytes(headers.len())?)?;
        let funded = self.funded().slice(rows.start, headers.len())?;
        let events = self.view().with_same_schema(funded.as_record_batch().clone())?;
        let share = u128::from(self.retained_bytes) * headers.len() as u128 / self.len().max(1) as u128;
        Ok(Arc::new(Self {
            storage: BatchStorage::Arrow(ArrowPageStorage::from_funded(funded, events)),
            schema: self.schema.clone(),
            put_types: Arc::clone(&self.put_types),
            put_field_types: Arc::clone(&self.put_field_types),
            system_times: header_times(&headers),
            retained_bytes: u64::try_from(share).map_err(|_| outside())?,
            canonical_iids: OnceLock::new(), text: OnceLock::new(),
            packing_level: 0,
            headers: (Headers::from_vec(headers), header_reservation),
        }))
    }
    fn with_decoded_headers(
        funded: FundedBatch, events: EventBatch, headers: Headers, header_reservation: Arc<MemoryReservation>,
    ) -> Result<Arc<Self>> {
        if !rows_step::headers_match(headers.len(), events.len()) { return Err(invalid("Event headers and rows disagree")); }
        let (put_types, put_field_types) = match events.cached_put_types() {
            Some(cached) => cached,
            None => {
                let schema = funded.schema();
                let index = schema.index_of("op").map_err(invalid)?;
                let (put_types, put_field_types) = extract_put_types(schema.field(index))?;
                events.seed_put_types_shared(&put_types, &put_field_types);
                (put_types, put_field_types)
            }
        };
        let system_times = headers.system_times();
        let retained_bytes = rows_step::batch_charge(funded.retained_bytes() as u64, header_reservation.bytes() as u64);
        Ok(Arc::new(Self { storage: BatchStorage::Arrow(ArrowPageStorage::from_funded(funded, events)), schema: None, put_types, put_field_types, system_times, retained_bytes, canonical_iids: OnceLock::new(), text: OnceLock::new(), packing_level: 0, headers: (headers, header_reservation) }))
    }
    /// As `from_funded`, for `funded` holding the rows of `parts` in order with their event columns unchanged, such as their
    /// concatenation or a copy with a column added: the parts' decoded headers and put types are taken rather than derived again.
    /// An operation layout or row count that differs from the parts' is derived afresh.
    pub fn from_funded_rows_of<'a>(funded: FundedBatch, parts: impl Iterator<Item = &'a IndexBatch> + Clone, budget: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let rows = funded.num_rows();
        let same_rows = parts.clone().try_fold(0usize, |count, part| count.checked_add(part.len())) == Some(rows);
        let same_layout = same_operation_layout(&funded, parts.clone());
        let Some(first) = parts.clone().next().filter(|_| rows_step::reuse_headers(same_rows, same_layout)) else { return Self::from_funded(funded, budget); };
        let header_reservation = budget.reserve(Self::header_bytes(rows)?)?;
        let events = EventBatch::new(funded.as_record_batch().clone())?;
        events.seed_put_types(&first.put_types, &first.put_field_types);
        let mut system_times: Option<(Timestamp, Timestamp)> = None;
        let mut headers = Vec::with_capacity(rows);
        for part in parts {
            headers.extend_from_slice(part.headers());
            if let Some((low, high)) = part.system_times {
                system_times = Some(extend_times(system_times, low, high));
            }
        }
        let retained_bytes = rows_step::batch_charge(funded.retained_bytes() as u64, header_reservation.bytes() as u64);
        let (funded, schema) = first.share_schema(funded);
        Ok(Arc::new(Self {
            storage: BatchStorage::Arrow(ArrowPageStorage::from_funded(funded, events)), schema, put_types: Arc::clone(&first.put_types), put_field_types: Arc::clone(&first.put_field_types), system_times,
            retained_bytes, canonical_iids: OnceLock::new(), text: OnceLock::new(), packing_level: 0, headers: (Headers::from_vec(headers), header_reservation),
        }))
    }
    #[cfg(test)]
    pub fn from_events(events: &[StoredEvent], declared: &StructFields<LogicalType>, budget: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::build_events(events, declared, EventBuild::Write, budget)
    }
    /// `funded` with the charge for its schema where that is the shared one of this batch.
    fn share_schema(&self, funded: FundedBatch) -> (FundedBatch, Option<Arc<EventSchema>>) {
        match &self.schema {
            Some(schema) if Arc::ptr_eq(schema.schema(), funded.schema()) => {
                (funded.with_schema_reservation(Arc::clone(schema.reservation())), Some(Arc::clone(schema)))
            }
            // The columns still hold the fields of this batch.
            _ => match self.schema_reservation() {
                Some(charge) if !funded.owns_schema() => (funded.with_schema_reservation(Arc::clone(charge)), None),
                _ => (funded, None),
            },
        }
    }
    /// Copies typed event cells, joining their exact types with declarations without numeric coercion.
    /// Raw decimal coefficients retain their parameters; returned arrays retain their reservation independently.
    pub fn copy_events(events: &[StoredEvent], declared: &StructFields<LogicalType>, budget: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::build_events_with_template(events, declared, None, None, EventBuild::CopyInferred, budget)
    }

    /// As [`Self::copy_events`], reusing the put layout and Arrow schema of `template` when compatible
    /// and optionally writing `retry_horizons` in the single batch build pass.
    pub(crate) fn copy_events_with_template<E: PutEvent>(
        events: &[E],
        declared: &StructFields<LogicalType>,
        template: Option<&IndexBatch>,
        retry_horizons: Option<&[Option<Timestamp>]>,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        Self::build_events_with_template_and_time(events, declared, template, retry_horizons, None, EventBuild::CopyInferred, budget)
    }

    pub(crate) fn copy_events_with_template_and_time<E: PutEvent>(
        events: &[E],
        declared: &StructFields<LogicalType>,
        template: Option<&IndexBatch>,
        retry_horizons: Option<&[Option<Timestamp>]>,
        shared_time: Option<(Timestamp, &rtdb_columnar::FundedColumn)>,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        Self::build_events_with_template_and_time(events, declared, template, retry_horizons, shared_time, EventBuild::CopyInferred, budget)
    }
    /// As [`Self::copy_events`], reusing `hint`'s precomputed `put_types`, `put_field_types`, and Arrow schema when compatible.
    pub(crate) fn copy_events_with_hint(
        events: &[StoredEvent], declared: &StructFields<LogicalType>, hint: Option<&IndexBatch>, budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        Self::copy_events_with_template(events, declared, hint, None, budget)
    }
    /// Reconstructs stored event rows with the captured put schema and unchanged decimal parameters and coefficients.
    /// The returned arrays retain their reservation independently of this index batch.
    pub fn copy_events_with_put_schema(events: &[StoredEvent], declared: &StructFields<LogicalType>, budget: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::build_events(events, declared, EventBuild::CopyCaptured, budget)
    }
    /// Copies the rows of pages as they lie, with their admissions, delete units and retry horizons. No cell is decoded.
    pub fn copy_page_events(events: &[PageEvent], put_fields: &StructFields<LogicalType>, budget: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let (funded, headers) = rtdb_format::batch::owned_event_batch_with_template_and_headers(
            events, Some(put_fields), true, None, None, budget,
        )?;
        Self::from_written_headers_with_known_types(funded, headers, Some(put_fields.clone()), budget)
    }

    /// As [`Self::copy_page_events`], reusing `template`'s Arrow schema and `put_fields` when compatible.
    pub(crate) fn copy_page_events_with_template(
        events: &[PageEvent],
        put_fields: &Arc<StructFields<LogicalType>>,
        template: Option<&arrow_schema::SchemaRef>,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        Self::copy_encoded_events_with_template(events, put_fields, None, template, budget)
    }

    pub(crate) fn copy_stored_events_with_template(
        events: &[StoredEvent],
        put_fields: &Arc<StructFields<LogicalType>>,
        retry_horizons: Option<&[Option<Timestamp>]>,
        template: Option<&arrow_schema::SchemaRef>,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        Self::copy_encoded_events_with_template(events, put_fields, retry_horizons, template, budget)
    }

    fn copy_encoded_events_with_template<E: EncodedEvent>(
        events: &[E],
        put_fields: &Arc<StructFields<LogicalType>>,
        retry_horizons: Option<&[Option<Timestamp>]>,
        template: Option<&arrow_schema::SchemaRef>,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        let (funded, headers) = rtdb_format::batch::owned_event_batch_with_template_and_headers(
            events, Some(put_fields.as_ref()), true, retry_horizons, template, budget,
        )?;
        if put_fields.values().all(Self::is_direct_roundtrip_type) && !put_fields.is_empty() {
            if !rows_step::headers_match(headers.len(), funded.num_rows()) {
                return Err(invalid("Event headers and rows disagree"));
            }
            let header_reservation = budget.reserve(Self::header_bytes(headers.len())?)?;
            let batch_events = EventBatch::new(funded.as_record_batch().clone())?;
            let put_field_types: Arc<[LogicalType]> = put_fields.values().cloned().collect();
            batch_events.seed_put_types(put_fields, &put_field_types);
            let system_times = header_times(&headers);
            let retained_bytes = rows_step::batch_charge(funded.retained_bytes() as u64, header_reservation.bytes() as u64);
            return Ok(Arc::new(Self {
                storage: BatchStorage::Arrow(ArrowPageStorage::from_funded(funded, batch_events)),
                schema: None,
                put_types: Arc::clone(put_fields),
                put_field_types,
                system_times,
                retained_bytes,
                canonical_iids: OnceLock::new(),
                text: OnceLock::new(),
                packing_level: 0,
                headers: (Headers::from_vec(headers), header_reservation),
            }));
        }
        Self::from_written_headers(funded, headers, budget)
    }
    /// Attaches bounded retry horizons to this batch when any row carries one or the column is already present.
    pub fn with_retry_horizons(self: &Arc<Self>, horizons: &[Option<Timestamp>], budget: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        if !rows_step::headers_match(horizons.len(), self.len()) {
            return Err(invalid("Retry horizon count disagrees with event batch length"));
        }
        if rows_step::retry_column_unchanged(
            horizons.iter().any(Option::is_some),
            self.schema_ref().index_of(rtdb_format::event::RETRY_HORIZON_FIELD).is_ok(),
        ) {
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
    fn is_direct_roundtrip_type(ty: &LogicalType) -> bool {
        use rtdb_storage_encoding::logical::{ListKind, ScalarType, TimeUnit};
        fn is_simple_scalar(s: &ScalarType) -> bool {
            matches!(
                s,
                ScalarType::Binary
                    | ScalarType::Utf8
                    | ScalarType::Bool
                    | ScalarType::I64
                    | ScalarType::U64
                    | ScalarType::F64
                    | ScalarType::FixedSizeBinary(_)
                    | ScalarType::Timestamp { unit: TimeUnit::Microsecond, .. }
            )
        }
        fn is_simple_binary_list(kind: &ListKind, element: &LogicalType) -> bool {
            matches!(kind, ListKind::List | ListKind::Set)
                && match element {
                    LogicalType::Scalar(ScalarType::Binary) | LogicalType::Nothing => true,
                    LogicalType::Maybe(inner) => matches!(inner.as_ref(), LogicalType::Scalar(ScalarType::Binary)),
                    _ => false,
                }
        }
        match ty {
            LogicalType::Scalar(s) => is_simple_scalar(s),
            LogicalType::Maybe(inner) => match inner.as_ref() {
                LogicalType::Scalar(s) => is_simple_scalar(s),
                LogicalType::List { kind, element } => is_simple_binary_list(kind, element),
                _ => false,
            },
            LogicalType::List { kind, element } => is_simple_binary_list(kind, element),
            _ => false,
        }
    }
    /// As `from_written_headers`, reusing `put_types` when every field roundtrips directly without re-parsing Arrow fields.
    fn from_written_headers_with_known_types(
        funded: FundedBatch,
        headers: Vec<EventHeader>,
        known_put_types: Option<StructFields<LogicalType>>,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        let Some(fields) = known_put_types.filter(|fields| fields.values().all(Self::is_direct_roundtrip_type)) else {
            return Self::from_written_headers(funded, headers, budget);
        };
        if !rows_step::headers_match(headers.len(), funded.num_rows()) {
            return Err(invalid("Event headers and rows disagree"));
        }
        let header_reservation = budget.reserve(Self::header_bytes(headers.len())?)?;
        let events = EventBatch::new(funded.as_record_batch().clone())?;
        let put_field_types: Arc<[LogicalType]> = fields.values().cloned().collect();
        let put_types = Arc::new(fields);
        events.seed_put_types(&put_types, &put_field_types);
        let system_times = header_times(&headers);
        let retained_bytes = rows_step::batch_charge(funded.retained_bytes() as u64, header_reservation.bytes() as u64);
        Ok(Arc::new(Self {
            storage: BatchStorage::Arrow(ArrowPageStorage::from_funded(funded, events)),
            schema: None,
            put_types,
            put_field_types,
            system_times,
            retained_bytes,
            canonical_iids: OnceLock::new(),
            text: OnceLock::new(),
            packing_level: 0,
            headers: (Headers::from_vec(headers), header_reservation),
        }))
    }
    fn value_absorbed_by_declared(value: &Value, declared: &LogicalType) -> bool {
        use rtdb_storage_encoding::logical::{ListKind, ScalarType, TimeUnit};
        let (allow_null, inner) = match declared {
            LogicalType::Maybe(inner) => (true, inner.as_ref()),
            other => (false, other),
        };
        if allow_null && matches!(value, Value::Null) {
            return true;
        }
        match (value, inner) {
            (Value::Binary(_), LogicalType::Scalar(ScalarType::Binary))
            | (Value::Utf8(_), LogicalType::Scalar(ScalarType::Utf8))
            | (Value::Bool(_), LogicalType::Scalar(ScalarType::Bool))
            | (Value::I64(_), LogicalType::Scalar(ScalarType::I64))
            | (Value::U64(_), LogicalType::Scalar(ScalarType::U64))
            | (Value::F64(_), LogicalType::Scalar(ScalarType::F64)) => true,
            (Value::FixedSizeBinary(bytes), LogicalType::Scalar(ScalarType::FixedSizeBinary(w))) => {
                rows_step::has_width(*w, bytes.len())
            }
            (Value::Timestamp { unit: TimeUnit::Microsecond, timezone: tz, .. }, LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone })) => {
                tz == timezone
            }
            (Value::List(list), LogicalType::List { kind: ListKind::List | ListKind::Set, element }) => {
                let item_ok = match element.as_ref() {
                    LogicalType::Scalar(ScalarType::Binary) => true,
                    LogicalType::Maybe(e) => matches!(e.as_ref(), LogicalType::Scalar(ScalarType::Binary)),
                    LogicalType::Nothing => list.is_empty(),
                    _ => false,
                };
                item_ok && (0..list.len()).all(|i| list.view().binary(i).is_some())
            }
            (Value::Set(items), LogicalType::List { kind: ListKind::Set, element }) => {
                let item_ok = match element.as_ref() {
                    LogicalType::Scalar(ScalarType::Binary) => true,
                    LogicalType::Maybe(e) => matches!(e.as_ref(), LogicalType::Scalar(ScalarType::Binary)),
                    LogicalType::Nothing => items.is_empty(),
                    _ => false,
                };
                item_ok && items.iter().all(|v| matches!(v, Value::Binary(_)))
            }
            _ => false,
        }
    }

    fn puts_match_declared<E: PutEvent>(events: &[E], declared: &StructFields<LogicalType>) -> bool {
        let mut puts = 0usize;
        for event in events {
            let Some(doc) = event.put_document() else { continue; };
            puts = puts.saturating_add(1);
            if doc.len() != declared.len()
                || !doc.iter().zip(declared.iter()).all(|((k, v), (dk, dt))| k == dk && Self::value_absorbed_by_declared(v, dt))
            {
                return false;
            }
        }
        rows_step::written_as_declared(declared.len(), puts)
    }

    fn value_matches_exact_type(value: &Value, expected: &LogicalType) -> bool {
        use rtdb_storage_encoding::logical::{ListKind, ScalarType, TimeUnit};
        match (value, expected) {
            (Value::Null, LogicalType::Null)
            | (Value::Binary(_), LogicalType::Scalar(ScalarType::Binary))
            | (Value::Utf8(_), LogicalType::Scalar(ScalarType::Utf8))
            | (Value::Bool(_), LogicalType::Scalar(ScalarType::Bool))
            | (Value::I64(_), LogicalType::Scalar(ScalarType::I64))
            | (Value::U64(_), LogicalType::Scalar(ScalarType::U64))
            | (Value::F64(_), LogicalType::Scalar(ScalarType::F64)) => true,
            (Value::FixedSizeBinary(bytes), LogicalType::Scalar(ScalarType::FixedSizeBinary(w))) => {
                rows_step::has_width(*w, bytes.len())
            }
            (Value::Timestamp { unit: TimeUnit::Microsecond, timezone: tz, .. }, LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone })) => {
                tz == timezone
            }
            (Value::List(list), LogicalType::List { kind: ListKind::List | ListKind::Set, element }) => {
                let element = element.as_ref();
                let (nothing, binary) = (*element == LogicalType::Nothing, *element == LogicalType::Scalar(ScalarType::Binary));
                rows_step::exact_items(list.len(), nothing, binary) && (0..list.len()).all(|i| list.view().binary(i).is_some())
            }
            _ => false,
        }
    }

    fn puts_match_exact_types<E: PutEvent>(events: &[E], expected: &StructFields<LogicalType>) -> bool {
        let mut puts = 0usize;
        for event in events {
            let Some(doc) = event.put_document() else { continue; };
            puts = puts.saturating_add(1);
            if doc.len() != expected.len()
                || !doc.iter().zip(expected.iter()).all(|((k, v), (ek, et))| k == ek && Self::value_matches_exact_type(v, et))
            {
                return false;
            }
        }
        rows_step::written_as_declared(expected.len(), puts)
    }

    fn from_written_headers_with_hint(
        funded: FundedBatch,
        headers: Vec<EventHeader>,
        hint: &IndexBatch,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        if !hint.put_types.values().all(Self::is_direct_roundtrip_type) {
            return Self::from_written_headers(funded, headers, budget);
        }
        if !rows_step::headers_match(headers.len(), funded.num_rows()) {
            return Err(invalid("Event headers and rows disagree"));
        }
        let header_reservation = budget.reserve(Self::header_bytes(headers.len())?)?;
        let events = EventBatch::new(funded.as_record_batch().clone())?;
        events.seed_put_types(&hint.put_types, &hint.put_field_types);
        let system_times = header_times(&headers);
        let retained_bytes = rows_step::batch_charge(funded.retained_bytes() as u64, header_reservation.bytes() as u64);
        Ok(Arc::new(Self {
            storage: BatchStorage::Arrow(ArrowPageStorage::from_funded(funded, events)),
            schema: None,
            put_types: Arc::clone(&hint.put_types),
            put_field_types: Arc::clone(&hint.put_field_types),
            system_times,
            retained_bytes,
            canonical_iids: OnceLock::new(),
            text: OnceLock::new(),
            packing_level: 0,
            headers: (Headers::from_vec(headers), header_reservation),
        }))
    }

    fn build_events(events: &[StoredEvent], declared: &StructFields<LogicalType>, mode: EventBuild, budget: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::build_events_with_template(events, declared, None, None, mode, budget)
    }

    fn build_events_with_template<E: PutEvent>(
        events: &[E],
        declared: &StructFields<LogicalType>,
        template: Option<&IndexBatch>,
        retry_horizons: Option<&[Option<Timestamp>]>,
        mode: EventBuild,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        Self::build_events_with_template_and_time(events, declared, template, retry_horizons, None, mode, budget)
    }

    fn try_build_compact_fresh<E: PutEvent>(
        events: &[E],
        fields: &Arc<StructFields<LogicalType>>,
        retry_horizons: Option<&[Option<Timestamp>]>,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Option<Arc<Self>>> {
        if !rows_step::compact_shape(events.len(), retry_horizons.map(<[_]>::len))
            || fields.is_empty()
            || !fields.values().all(Self::is_direct_roundtrip_type)
        {
            return Ok(None);
        }
        for event in events {
            let header = event.header();
            if !rows_step::compact_event(
                header.op == EventOp::Put,
                header.position.is_some(),
                header.commit_position != 0,
                event.origin().is_some(),
                event.entity_key().is_some(),
                event.recency().is_some(),
                event.put_document().is_some(),
            ) {
                return Ok(None);
            }
        }
        let with_retry_horizon = retry_horizons.is_some()
            || events.iter().any(|event| event.retry_horizon().is_some());
        let Some(event_schema) = EventSchema::plain_positioned_put(fields, with_retry_horizon, budget)? else {
            return Ok(None);
        };
        let Ok(header_bytes) = Self::header_bytes(events.len()) else { return Ok(None); };
        let put_field_types: Arc<[LogicalType]> = fields.values().cloned().collect();
        let Some((compact, headers, reservation, slab_upper)) = CompactPuts::try_new(
            events, fields, &put_field_types, retry_horizons, &event_schema, header_bytes, budget,
        )? else {
            return Ok(None);
        };
        let system_times = headers.system_times();
        let retained_bytes = rows_step::batch_charge(slab_upper as u64, header_bytes as u64);
        Ok(Some(Arc::new(Self {
            storage: BatchStorage::Compact(compact),
            schema: Some(event_schema),
            put_types: Arc::clone(fields),
            put_field_types,
            system_times,
            retained_bytes,
            canonical_iids: OnceLock::new(),
            text: OnceLock::new(),
            packing_level: 0,
            headers: (headers, reservation),
        })))
    }

    fn build_events_with_template_and_time<E: PutEvent>(
        events: &[E],
        declared: &StructFields<LogicalType>,
        template: Option<&IndexBatch>,
        retry_horizons: Option<&[Option<Timestamp>]>,
        shared_time: Option<(Timestamp, &rtdb_columnar::FundedColumn)>,
        mode: EventBuild,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        let captured = matches!(mode, EventBuild::CopyCaptured);
        let copy = !matches!(mode, EventBuild::Write);
        if let Some(prev) = template {
            let direct = prev.put_types.values().all(Self::is_direct_roundtrip_type);
            let same = declared.iter().all(|(name, ty)| prev.put_types.get(name) == Some(ty));
            let matched = match rows_step::template_match(
                captured,
                direct,
                prev.put_types.len(),
                declared.len(),
                same,
            ) {
                rows_step::TemplateMatch::Refused => false,
                rows_step::TemplateMatch::Exact => Self::puts_match_exact_types(events, &prev.put_types),
                rows_step::TemplateMatch::Absorbed | rows_step::TemplateMatch::Subset => {
                    Self::puts_match_declared(events, &prev.put_types)
                }
            };
            if matched {
                if let Some(event_schema) = prev.schema.as_ref()
                    && let Ok(header_bytes) = Self::header_bytes(events.len())
                    && let Some((compact, headers, reservation, slab_upper)) = CompactPuts::try_new(
                        events, &prev.put_types, &prev.put_field_types, retry_horizons, event_schema, header_bytes, budget,
                    )?
                {
                    let system_times = headers.system_times();
                    let retained_bytes = rows_step::batch_charge(slab_upper as u64, header_bytes as u64);
                    return Ok(Arc::new(Self {
                        storage: BatchStorage::Compact(compact),
                        schema: Some(Arc::clone(event_schema)),
                        put_types: Arc::clone(&prev.put_types),
                        put_field_types: Arc::clone(&prev.put_field_types),
                        system_times,
                        retained_bytes,
                        canonical_iids: OnceLock::new(),
                        text: OnceLock::new(),
                        packing_level: 0,
                        headers: (headers, reservation),
                    }));
                }
                return Self::write_events(events, &prev.put_types, copy, retry_horizons, Some(prev), shared_time, budget);
            }
        }
        let _schema_scratch = budget.reserve_owned(schema_charge(events, declared)?)?;
        if !captured && Self::puts_match_declared(events, declared) {
            let fields = Arc::new(declared.clone());
            if let Some(compact) = Self::try_build_compact_fresh(events, &fields, retry_horizons, budget)? {
                return Ok(compact);
            }
            return Self::write_events(events, &fields, copy, retry_horizons, template, shared_time, budget);
        }
        let rows = if captured { None } else { event_column_types(events) };
        let has_put = rows_step::include_put(captured, rows.is_some(), !declared.is_empty());
        let fields = match rows {
            Some(rows) if declared.is_empty() => rows,
            Some(rows) => declare_column_types_into(rows, declared),
            None => declared.clone(),
        };
        let any_put = events.iter().any(|event| event.header().op == EventOp::Put);
        if rows_step::writes_put_columns(has_put, fields.len(), any_put) {
            let fields = Arc::new(fields);
            if !captured && let Some(compact) = Self::try_build_compact_fresh(events, &fields, retry_horizons, budget)? {
                return Ok(compact);
            }
            return Self::write_events(events, &fields, copy, retry_horizons, template, shared_time, budget);
        }
        let (funded, headers) = rtdb_format::batch::owned_event_batch_with_template_and_headers(
            events, None, copy, retry_horizons, template.map(Self::schema_ref), budget,
        )?;
        Self::from_written_headers(funded, headers, budget)
    }

    /// Writes `events` with the put columns `fields`, under the schema of `hint` where that has the same ones.
    fn write_events<E: PutEvent>(
        events: &[E],
        fields: &Arc<StructFields<LogicalType>>,
        copy: bool,
        retry_horizons: Option<&[Option<Timestamp>]>,
        hint: Option<&Self>,
        shared_time: Option<(Timestamp, &rtdb_columnar::FundedColumn)>,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        let (funded, headers, schema) = rtdb_format::batch::owned_event_batch_sharing_with_headers(
            events, fields, copy, retry_horizons, hint.and_then(|batch| batch.schema.as_ref()), shared_time, budget,
        )?;
        let mut batch = match hint {
            Some(hint) if Arc::ptr_eq(funded.schema(), hint.schema_ref()) => return Self::from_rebound(hint, funded, headers, budget),
            Some(hint) if Arc::ptr_eq(fields, &hint.put_types) => Self::from_written_headers_with_hint(funded, headers, hint, budget)?,
            _ => Self::from_written_headers_with_known_types(funded, headers, Some((**fields).clone()), budget)?,
        };
        Arc::get_mut(&mut batch).ok_or_else(|| invalid("A new event batch is shared"))?.schema = schema;
        Ok(batch)
    }
    pub fn has_system_time(&self, system_time: Timestamp) -> bool {
        self.system_times.is_none_or(|(first, last)| rows_step::uniform_time(first.0, last.0, system_time.0))
    }
    /// Whether every put's iid is the one `iids` derives from its document ID; the answer is kept for those `iids`.
    pub fn has_canonical_iids(&self, iids: &TableIids) -> Option<bool> {
        self.verify_canonical_iids(iids, self.arrow_reservation().budget(), &mut None)
    }
    fn verify_canonical_iids(
        &self, iids: &TableIids, budget: &Arc<MemoryBudget>, scratch: &mut Option<Arc<MemoryReservation>>,
    ) -> Option<bool> {
        if let Some(entry) = self.canonical_iids.get() && entry.0 == *iids { return Some(entry.1); }
        let mut puts = self.headers().iter().enumerate().filter(|(_, header)| header.op == EventOp::Put);
        let proof = match puts.next() {
            Some(first) => self.check_puts(iids, budget, scratch, std::iter::once(first).chain(puts))?,
            None => true,
        };
        let _ = self.canonical_iids.set(Box::new((iids.clone(), proof)));
        Some(proof)
    }

    fn check_puts<'a>(
        &self, iids: &TableIids, budget: &Arc<MemoryBudget>, scratch: &mut Option<Arc<MemoryReservation>>,
        puts: impl Iterator<Item = (usize, &'a EventHeader)>,
    ) -> Option<bool> {
        if scratch.is_none() { *scratch = Some(budget.reserve(0).ok()?); }
        let charge = Arc::get_mut(scratch.as_mut()?)?;
        if let BatchStorage::Compact(compact) = &self.storage {
            let index = self.put_types.get_index_of("_id")?;
            let ty = self.put_field_type(index)?;
            for (row, header) in puts {
                // Compact puts have no keyword or UUID annotations. Plain binary keys
                // belong to ordered byte tables and cannot attest an entity IID.
                let (id, bytes) = match compact.cell_at(row, index, ty)? {
                    CompactCellRef::I64(value) => (rtdb_columnar::EntityIdRef::Integer(value), size_of::<i64>()),
                    CompactCellRef::Utf8(text) => (rtdb_columnar::EntityIdRef::String(text), text.len()),
                    CompactCellRef::Null | CompactCellRef::Bool(_) | CompactCellRef::U64(_) | CompactCellRef::F64(_) | CompactCellRef::Timestamp { .. }
                    | CompactCellRef::Binary(_) | CompactCellRef::FixedSizeBinary(_)
                    | CompactCellRef::BinaryList(_) | CompactCellRef::BinarySet(_) => return None,
                };
                charge.cover(rows_step::iid_reservation(bytes)?).ok()?;
                if id.iid_in(iids) != header.iid { return Some(false); }
            }
            return Some(true);
        }
        let (operations, put) = self.put_arrays()?;
        let (index, field) = put.fields().iter().enumerate().find(|(_, field)| field.name() == "_id")?;
        let array = put.column(index).as_ref();
        let mut typed = None;
        for (row, header) in puts {
            let cell = ArrowCell { field, array, row: operations.value_offset(row) };
            reserve_iid(charge, &cell)?;
            let typed = *typed.get_or_insert_with(|| self.canonical_id_field(index, field));
            if cell_iid(cell, typed, iids)? != header.iid { return Some(false); }
        }
        Some(true)
    }

    fn put_arrays(&self) -> Option<(&UnionArray, &StructArray)> {
        let operations = self.arrow().column_by_name("op")?.as_any().downcast_ref::<UnionArray>()?;
        let arrow_schema::DataType::Union(legs, _) = operations.data_type() else { return None; };
        let (put_tag, _) = legs.iter().find(|(_, leg)| leg.name() == "put")?;
        let put = operations.child(put_tag).as_any().downcast_ref::<StructArray>()?;
        Some((operations, put))
    }

    fn canonical_id_field(&self, index: usize, field: &arrow_schema::Field) -> bool {
        self.put_field_types.get(index)
            .and_then(|logical| to_field(field.name(), logical).ok())
            .is_some_and(|canonical| rows_step::canonical_field(
                canonical.data_type() == field.data_type(), canonical.metadata() == field.metadata(),
            ))
    }
    /// Optional physical put-column acceleration. The batch owns both the
    /// compressed bytes and their budget lease, independently of query lifetime.
    pub fn compressed_text(&self, name: &str) -> Option<&rtdb_format::fsst::FsstStringColumn> {
        let put = self.view().put_document().ok()??;
        let index = put.fields().iter().position(|field| field.name() == name)?;
        if let Some(entry) = self.text.get() {
            return rows_step::cached_column(entry.0, index).then_some(&entry.1);
        }
        let strings = self.text_input(put, index)?;
        self.train_column(index, strings)
    }

    fn text_input<'a>(&self, put: &'a StructArray, index: usize) -> Option<&'a arrow_array::StringArray> {
        use rtdb_storage_encoding::logical::ScalarType;

        let ty = self.put_field_type(index)?;
        let scalar = match ty { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
        if *scalar != LogicalType::Scalar(ScalarType::Utf8) { return None; }
        let strings = put.column(index).as_any().downcast_ref::<arrow_array::StringArray>()?;
        rows_step::compressible(strings.null_count(), strings.len()).then_some(strings)
    }

    fn train_column(&self, index: usize, strings: &arrow_array::StringArray) -> Option<&rtdb_format::fsst::FsstStringColumn> {
        // Cover the bounded training map and ranking vector, borrowed slices,
        // offsets, and worst-case escaped payload including Vec growth.
        let bytes = ByteSum::of(strings.value_data().len()).times(4)
            .with(ByteSum::of(strings.len()).times(32)).plus(2 << 20).get()?;
        let mut lease = self.arrow_reservation().budget().try_reserve(bytes)?;
        let rows: Vec<_> = (0..strings.len()).map(|i| strings.value(i).as_bytes()).collect();
        let column = rtdb_format::fsst::FsstStringColumn::new(&rows);
        drop(rows);
        Arc::get_mut(&mut lease)?.settle_to(column.retained_bound()).ok()?;
        let entry = self.text.get_or_init(|| Box::new((index, column, lease)));
        rows_step::cached_column(entry.0, index).then_some(&entry.1)
    }

    /// Borrows an existing Arrow view without expanding a compact batch.
    pub fn resident_view(&self) -> Option<&EventBatch> {
        match &self.storage {
            BatchStorage::Arrow(arrow) => Some(arrow.events()),
            BatchStorage::Compact(compact) => compact.resident_view(),
        }
    }

    pub fn view(&self) -> &EventBatch {
        match &self.storage {
            BatchStorage::Arrow(arrow) => arrow.events(),
            BatchStorage::Compact(compact) => {
                &compact.materialized(self.headers(), &self.put_types, &self.put_field_types, &self.headers.1).1
            }
        }
    }
    pub fn headers(&self) -> &[EventHeader] {
        match &self.headers.0 {
            Headers::One(one) => one,
            Headers::Many(many) => many,
            Headers::Page { materialized, .. } => materialized.get_or_init(|| {
                let events = self.view();
                match events.header_reader() {
                    Ok(reader) => (0..reader.len()).filter_map(|i| reader.get(i).ok()).collect::<Vec<_>>().into_boxed_slice(),
                    Err(_) => Box::new([]),
                }
            }),
        }
    }

    pub fn header_reader(&self) -> Result<BatchHeaders<'_>> {
        match &self.headers.0 {
            Headers::One(one) => Ok(BatchHeaders::Slice(one)),
            Headers::Many(many) => Ok(BatchHeaders::Slice(many)),
            Headers::Page { .. } => self.view().header_reader().map(BatchHeaders::Arrow),
        }
    }

    pub fn first_header(&self) -> Option<EventHeader> {
        match &self.headers.0 {
            Headers::One([one]) => Some(*one),
            Headers::Many(many) => many.first().copied(),
            Headers::Page { summary, .. } => summary.first,
        }
    }

    pub fn last_header(&self) -> Option<EventHeader> {
        match &self.headers.0 {
            Headers::One([one]) => Some(*one),
            Headers::Many(many) => many.last().copied(),
            Headers::Page { summary, .. } => summary.last,
        }
    }

    pub fn header_charge(&self) -> usize {
        match &self.headers.0 {
            Headers::Page { .. } => std::mem::size_of::<CachedPageSummary>(),
            Headers::One(_) | Headers::Many(_) => Self::header_bytes(self.len()).unwrap_or(0),
        }
    }

    pub fn system_times(&self) -> Option<(Timestamp, Timestamp)> { self.system_times }

    #[inline]
    pub fn iid_at(&self, row: usize) -> Result<Iid> {
        match &self.headers.0 {
            Headers::One(one) => one.get(row).map(|h| h.iid)
                .ok_or_else(|| Anomaly::from_code(crate::errors::EVENT_ROW, "Event row exceeds batch length")),
            Headers::Many(many) => many.get(row).map(|h| h.iid)
                .ok_or_else(|| Anomaly::from_code(crate::errors::EVENT_ROW, "Event row exceeds batch length")),
            // A lazy page must pass the same header validation as a decoded batch.
            Headers::Page { .. } => self.view().header(row).map(|h| h.iid),
        }
    }

    pub fn header(&self, row: usize) -> Result<EventHeader> {
        match &self.headers.0 {
            Headers::One(one) => one.get(row).copied()
                .ok_or_else(|| Anomaly::from_code(crate::errors::EVENT_ROW, "Event row exceeds batch length")),
            Headers::Many(many) => many.get(row).copied()
                .ok_or_else(|| Anomaly::from_code(crate::errors::EVENT_ROW, "Event row exceeds batch length")),
            Headers::Page { .. } => self.view().header(row),
        }
    }

    /// Compact puts carry neither entity keys nor origins. Check the row without expanding their documents.
    pub fn entity_key(&self, row: usize) -> Result<Option<&[u8]>> {
        match rows_step::metadata_source(&self.storage) {
            Some(arrow) => arrow.events().entity_key(row),
            None => self.header(row).map(|_| None),
        }
    }

    pub fn origin(&self, row: usize) -> Result<Option<EventOrigin>> {
        match rows_step::metadata_source(&self.storage) {
            Some(arrow) => arrow.events().origin(row),
            None => self.header(row).map(|_| None),
        }
    }

    pub fn retained_bytes(&self) -> u64 {
        self.retained_bytes
    }

    pub fn is_compact(&self) -> bool {
        rows_step::is_compact(&self.storage)
    }

    pub fn has_entity_keys(&self) -> bool {
        match &self.storage {
            BatchStorage::Arrow(arrow) => arrow.events().has_entity_keys(),
            BatchStorage::Compact(_) => false,
        }
    }

    pub fn has_commit_positions(&self) -> bool {
        match &self.storage {
            BatchStorage::Arrow(arrow) => arrow.events().has_commit_positions(),
            BatchStorage::Compact(_) => false,
        }
    }

    pub fn has_origin_column(&self) -> bool {
        match &self.storage {
            BatchStorage::Arrow(arrow) => arrow.events().has_origin_column(),
            BatchStorage::Compact(_) => false,
        }
    }

    pub fn has_redacted_leg(&self) -> bool {
        match &self.storage {
            BatchStorage::Arrow(arrow) => arrow.events().has_redacted_leg(),
            BatchStorage::Compact(_) => false,
        }
    }

    pub fn has_position_column(&self) -> bool {
        match &self.storage {
            BatchStorage::Arrow(arrow) => arrow.events().has_position_column(),
            BatchStorage::Compact(_) => true,
        }
    }

    pub fn has_delete_units(&self) -> bool {
        match &self.storage {
            BatchStorage::Arrow(arrow) => arrow.events().has_delete_units(),
            BatchStorage::Compact(_) => false,
        }
    }

    pub fn schema_ref(&self) -> &arrow_schema::SchemaRef {
        match &self.storage {
            BatchStorage::Arrow(arrow) => arrow.schema(),
            BatchStorage::Compact(compact) => compact.schema().schema(),
        }
    }

    pub(super) fn schema_reservation(&self) -> Option<&Arc<MemoryReservation>> {
        match &self.storage {
            BatchStorage::Arrow(arrow) => arrow.schema_reservation(),
            BatchStorage::Compact(compact) => Some(compact.schema().reservation()),
        }
    }

    pub(super) fn approx_array_memory_size(&self) -> usize {
        match &self.storage {
            BatchStorage::Arrow(arrow) => arrow.record_batch().get_array_memory_size(),
            BatchStorage::Compact(compact) => compact.approx_array_memory_size(self.headers().len()),
        }
    }

    /// Reads the `_id` binary slice directly from compact storage without materializing Arrow.
    /// Returns `None` if this batch is Arrow-backed or `_id` is not a compact binary column.
    pub fn compact_binary_id(&self, row: usize) -> Option<&[u8]> {
        match &self.storage {
            BatchStorage::Compact(compact) => compact.put_binary_id(row),
            BatchStorage::Arrow(_) => None,
        }
    }

    /// Borrows one compact row as an `EncodedEvent` without materializing Arrow.
    pub fn compact_event(&self, row: usize) -> Option<compact::CompactRowRef<'_>> {
        match &self.storage {
            BatchStorage::Compact(compact) => compact.row_ref(self.headers(), &self.put_types, &self.put_field_types, row),
            BatchStorage::Arrow(_) => None,
        }
    }

    /// Returns exact `PageEvent::stored_bytes` for one compact row without materializing Arrow.
    pub fn compact_stored_bytes(&self, row: usize) -> Option<usize> {
        rows_step::compact_source(&self.storage)?.stored_bytes(&self.put_field_types, row)
    }

    /// Returns the stored retry horizon for one compact row without materializing Arrow.
    pub fn compact_retry_horizon(&self, row: usize) -> Option<Timestamp> {
        rows_step::compact_source(&self.storage)?.retry_horizon(row)
    }

    /// Returns true if this batch is compact and holds zero list items across every row and column.
    pub fn compact_list_spans_empty(&self) -> bool {
        match &self.storage {
            BatchStorage::Compact(compact) => compact.list_spans_empty(),
            BatchStorage::Arrow(_) => false,
        }
    }

    /// Resolves a put column name to its compact ordinal once per batch.
    pub fn compact_col_index(&self, name: &str) -> Option<usize> {
        self.put_types.get_index_of(name)
    }

    /// Borrows one cell by column name from compact storage without materializing Arrow.
    pub fn compact_cell(&self, row: usize, name: &str) -> Option<CompactCellRef<'_>> {
        match &self.storage {
            BatchStorage::Compact(compact) => compact.cell_by_name(&self.put_types, &self.put_field_types, row, name),
            BatchStorage::Arrow(_) => None,
        }
    }

    /// Borrows one cell by column ordinal from compact storage without materializing Arrow.
    pub fn compact_cell_at(&self, row: usize, col: usize) -> Option<CompactCellRef<'_>> {
        match &self.storage {
            BatchStorage::Compact(compact) => {
                let ty = self.put_field_types.get(col)?;
                compact.cell_at(row, col, ty)
            }
            BatchStorage::Arrow(_) => None,
        }
    }

    /// Decodes one put document directly from compact storage without materializing Arrow.
    pub fn compact_read_put_document(&self, row: usize) -> Option<Result<StructFields<Value>>> {
        match &self.storage {
            BatchStorage::Compact(compact) => Some(compact.read_put_document(&self.put_types, &self.put_field_types, row)),
            BatchStorage::Arrow(_) => None,
        }
    }

    /// Decodes one event directly from compact storage when available, falling back to `EventBatch::read_event`.
    pub fn read_event(&self, row: usize) -> Result<StoredEvent> {
        match &self.storage {
            BatchStorage::Compact(compact) => compact.read_event(self.headers(), &self.put_types, &self.put_field_types, row, None),
            BatchStorage::Arrow(arrow) => arrow.events().read_event(row),
        }
    }

    /// Decodes one event with optional put-column projection directly from compact storage when available.
    pub fn read_event_with_put_columns(&self, row: usize, columns: Option<&[String]>) -> Result<StoredEvent> {
        match &self.storage {
            BatchStorage::Compact(compact) => compact.read_event(self.headers(), &self.put_types, &self.put_field_types, row, columns),
            BatchStorage::Arrow(arrow) => arrow.events().read_event_with_put_columns(row, columns),
        }
    }

    /// Reads one named put cell without materializing Arrow on compact batches.
    pub fn read_put_cell(&self, row: usize, name: &str) -> Result<Option<Value>> {
        match &self.storage {
            BatchStorage::Compact(compact) => compact.read_put_cell(&self.put_types, &self.put_field_types, row, name),
            BatchStorage::Arrow(arrow) => arrow.events().read_put_cell_with_types(row, name, &self.put_field_types),
        }
    }

    /// Reads a binary put cell slice without materializing Arrow on compact batches.
    pub fn put_binary_cell(&self, row: usize, name: &str) -> Result<Option<&[u8]>> {
        match &self.storage {
            BatchStorage::Compact(compact) => {
                if name == "_id" {
                    return Ok(compact.put_binary_id(row));
                }
                Ok(match compact.cell_by_name(&self.put_types, &self.put_field_types, row, name) {
                    Some(CompactCellRef::Binary(b)) | Some(CompactCellRef::FixedSizeBinary(b)) => Some(b),
                    _ => None,
                })
            }
            BatchStorage::Arrow(arrow) => arrow.events().put_binary_cell(row, name),
        }
    }

    /// Reserves read memory for one event without materializing Arrow on compact batches.
    pub fn reserve_event_read(&self, row: usize, columns: Option<&[String]>, memory: &Arc<MemoryBudget>) -> Result<Arc<MemoryReservation>> {
        match &self.storage {
            BatchStorage::Compact(compact) => compact.reserve_event_read(columns, memory),
            BatchStorage::Arrow(arrow) => arrow.events().reserve_event_read(row, columns, memory),
        }
    }

    pub fn try_join_live_run(run: &[&Self]) -> Option<Arc<Self>> {
        let first = run.first()?;
        let budget = first.arrow_reservation().budget().snapshot_budget()?;
        let first_schema = first.schema_ref();
        let make_part = |batch: &Self| Part {
            rows: batch.len(),
            level: batch.packing_level,
            bytes: batch.approx_array_memory_size(),
            plain: rows_step::plain_batch(batch.has_entity_keys(), batch.has_commit_positions(), batch.has_origin_column()),
            alike: rows_step::joinable(
                Arc::ptr_eq(batch.schema_ref(), first_schema) || batch.schema_ref() == first_schema,
                batch.arrow_reservation().budget().snapshot_budget().is_some_and(|other| Arc::ptr_eq(budget, other)),
            ),
        };
        let level = if run.len() <= relation::FAN_IN {
            let stack: [Part; relation::FAN_IN] = std::array::from_fn(|idx| match run.get(idx) {
                Some(&batch) => make_part(batch),
                None => Part { rows: 0, level: 0, bytes: 0, plain: false, alike: false },
            });
            relation::joined_level(stack.get(..run.len())?)?
        } else {
            let parts: Vec<Part> = run.iter().map(|&batch| make_part(batch)).collect();
            relation::joined_level(&parts)?
        };
        let mut packed = Self::concat_rows_of(run.iter().copied(), budget).ok()?;
        Arc::get_mut(&mut packed)?.packing_level = level;
        Some(packed)
    }

    /// Copies a non-empty subset of rows from a compact batch into a new compact batch
    /// without materializing Arrow. Returns `Ok(None)` for Arrow-backed batches or if the
    /// subset cannot stay compact.
    pub(crate) fn filter_compact_rows(
        &self,
        kept_rows: &[usize],
        budget: &Arc<MemoryBudget>,
    ) -> Result<Option<Arc<Self>>> {
        let BatchStorage::Compact(compact) = &self.storage else { return Ok(None); };
        let Some(event_schema) = self.schema.as_ref() else { return Ok(None); };
        let header_bytes = Self::header_bytes(kept_rows.len())?;
        let Some((filtered, headers, reservation, slab_upper)) =
            compact.filter_rows(self.headers(), kept_rows, header_bytes, budget)?
        else {
            return Ok(None);
        };
        let system_times = headers.system_times();
        let retained_bytes = rows_step::batch_charge(slab_upper as u64, header_bytes as u64);
        Ok(Some(Arc::new(Self {
            storage: BatchStorage::Compact(filtered),
            put_types: Arc::clone(&self.put_types),
            put_field_types: Arc::clone(&self.put_field_types),
            schema: Some(Arc::clone(event_schema)),
            system_times,
            retained_bytes,
            canonical_iids: OnceLock::new(),
            text: OnceLock::new(),
            packing_level: 0,
            headers: (headers, reservation),
        })))
    }

    pub(super) fn concat_rows_of<'a>(
        parts: impl Iterator<Item = &'a IndexBatch> + Clone, budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        let first = parts.clone().next().ok_or_else(|| invalid("Live batch concatenation requires an input"))?;
        if let Some(joined) = Self::try_concat_compact(first, parts.clone(), budget)? {
            return Ok(joined);
        }
        let schema = first.schema_ref();
        let inputs = parts.clone().map(IndexBatch::funded).collect::<Vec<_>>();
        let funded = rtdb_columnar::kernel::concat_batches(schema, &inputs, budget)?;
        Self::from_funded_rows_of(funded, parts, budget)
    }

    fn try_concat_compact<'a>(
        first: &'a IndexBatch,
        parts: impl Iterator<Item = &'a IndexBatch>,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Option<Arc<Self>>> {
        let Some(event_schema) = first.schema.as_ref() else { return Ok(None); };
        let mut compact_parts = Vec::new();
        let mut total_rows = 0usize;
        for part in parts {
            let BatchStorage::Compact(compact) = &part.storage else { return Ok(None); };
            let compatible = Arc::ptr_eq(&part.put_types, &first.put_types) || part.put_types == first.put_types;
            let Some(next) = rows_step::concat_rows(compatible, total_rows, part.headers().len()) else {
                return Ok(None);
            };
            total_rows = next;
            compact_parts.push((compact, part.headers()));
        }
        let Ok(header_bytes) = Self::header_bytes(total_rows) else { return Ok(None); };
        let Some((compact, headers, reservation, slab_upper)) =
            CompactPuts::try_concat(&compact_parts, header_bytes, budget)?
        else {
            return Ok(None);
        };
        let system_times = headers.system_times();
        let retained_bytes = rows_step::batch_charge(slab_upper as u64, header_bytes as u64);
        Ok(Some(Arc::new(Self {
            storage: BatchStorage::Compact(compact),
            schema: Some(Arc::clone(event_schema)),
            put_types: Arc::clone(&first.put_types),
            put_field_types: Arc::clone(&first.put_field_types),
            system_times,
            retained_bytes,
            canonical_iids: OnceLock::new(),
            text: OnceLock::new(),
            packing_level: 0,
            headers: (headers, reservation),
        })))
    }

    pub fn funded(&self) -> &FundedBatch {
        match &self.storage {
            BatchStorage::Arrow(arrow) => arrow.funded(),
            BatchStorage::Compact(compact) => {
                &compact.materialized(self.headers(), &self.put_types, &self.put_field_types, &self.headers.1).0
            }
        }
    }

    pub fn arrow(&self) -> &RecordBatch {
        match &self.storage {
            BatchStorage::Arrow(arrow) => arrow.record_batch(),
            BatchStorage::Compact(_) => self.funded().as_record_batch(),
        }
    }

    /// Admits one borrowed leaf column from this batch under the batch's reservation and custody.
    /// For a warm cached page this rewraps only the requested column (avoiding full-batch `op`
    /// union revalidation); for an already-funded batch the column buffers already carry ownership.
    pub fn lend_column(
        &self,
        array: arrow_array::ArrayRef,
        column_name: &str,
        memory: &Arc<MemoryBudget>,
    ) -> Result<(arrow_array::ArrayRef, Arc<MemoryReservation>)> {
        if let BatchStorage::Arrow(arrow) = &self.storage
            && let ArrowPageStorage::Cached { charge, backing, .. } = arrow.as_ref()
        {
            let funded = rtdb_columnar::FundedColumn::admit_transport(
                array,
                Arc::clone(charge),
                backing.clone(),
            )?;
            return Ok((Arc::clone(funded.array()), Arc::clone(charge)));
        }
        let funded = self.funded();
        let index = funded.schema().index_of(column_name).map_err(invalid)?;
        let owners = funded.column(index)?.owners();
        let owner = match owners {
            [only] => Arc::clone(only.reservation()),
            _ => memory.reserve_with_backing(0, owners.iter().map(|owner| Arc::clone(owner.reservation())))?,
        };
        Ok((array, owner))
    }
    /// The batch's header reservation, which carries the owning memory budget.
    pub fn arrow_reservation(&self) -> &Arc<MemoryReservation> { &self.headers.1 }
    pub fn len(&self) -> usize { self.headers.0.len() }
    pub fn is_empty(&self) -> bool { self.len() == 0 }
    pub fn put_types(&self) -> &StructFields<LogicalType> { &self.put_types }
    pub(crate) fn put_types_arc(&self) -> &Arc<StructFields<LogicalType>> { &self.put_types }
    pub fn put_field_types(&self) -> &[LogicalType] { &self.put_field_types }

    /// The logical type of the put struct's `index`th child field, as `from_field` derives it.
    pub fn put_field_type(&self, index: usize) -> Option<&LogicalType> { self.put_field_types.get(index) }
}

#[derive(Clone, Debug)]
pub struct RowSource { pub batch: Arc<IndexBatch>, pub row: usize }
impl RowSource {
    pub fn header(&self) -> Result<EventHeader> { self.batch.header(self.row) }
    pub fn event(&self) -> Result<StoredEvent> { self.batch.read_event(self.row) }

    /// The row, which is one of `table`, for a work over the whole table.
    pub fn whole_row(&self, table: &TableRef) -> Result<StoredEvent> {
        if self.batch.is_compact() {
            return self.event();
        }
        told(table, judged_row(self.batch.view(), self.row, None, self.event(), Ok::<_, Infallible>))
            .map(|row| match row { Ok(event) => event })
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
    batches: Batches,
    /// Each batch's start row, in batch order. Every trie comparison looks a row up, and a binary search over
    /// contiguous starts costs a fraction of one that indexes the persistent vector at each step.
    starts: Arc<Vec<u32>>,
    /// Lazily materialized flat mirror of `batches.held` for O(1) random lookup on read-heavy tables
    /// (e.g. `PointIids::iid`), reset without allocation when `append`/`append_one`/`replacing_batches` mutates.
    flat: Arc<OnceLock<Box<[(u32, Arc<IndexBatch>)]>>>,
}

/// The batches of a [`LiveRelation`] with the bytes they retain. Only [`relation::add_group`] edits them.
#[derive(Clone, Debug, Default)]
struct Batches {
    held: imbl::Vector<(u32, Arc<IndexBatch>)>,
    retained_bytes: u64,
}

impl Batches {
    /// What `batch` adds as the last one: its own bytes, and the schema where the batch before it does not share that.
    fn added_by(&self, batch: &IndexBatch) -> u64 {
        let schema = batch.schema_reservation();
        let shared = self.held.back().and_then(|(_, before)| before.schema_reservation())
            .is_some_and(|before| schema.is_some_and(|schema| Arc::ptr_eq(before, schema)));
        batch.retained_bytes() + if shared { 0 } else { schema.map_or(0, |schema| schema.bytes() as u64) }
    }
}

#[allow(clippy::indexing_slicing, reason = "The contract of `BatchStore` requires an index below `len`.")]
fn batch_store() -> BatchStore<
    impl Copy + Fn(&Batches) -> usize,
    impl Copy + Fn(&Batches, usize) -> (usize, u8),
    impl Copy + Fn(&Batches, usize) -> (u32, Arc<IndexBatch>),
    impl Copy + Fn(Batches, (u32, Arc<IndexBatch>)) -> Batches,
    impl Copy + Fn(Batches) -> Batches,
> {
    BatchStore {
        len: |b: &Batches| b.held.len(),
        weigh_at: |b: &Batches, index: usize| {
            let batch = &b.held[index].1;
            (batch.len(), batch.packing_level)
        },
        get_at: |b: &Batches, index: usize| {
            let (start, batch) = &b.held[index];
            (*start, Arc::clone(batch))
        },
        push: |mut b: Batches, item: (u32, Arc<IndexBatch>)| {
            b.retained_bytes += b.added_by(&item.1);
            b.held.push_back(item);
            b
        },
        pop: |mut b: Batches| {
            if let Some((_, batch)) = b.held.pop_back() { b.retained_bytes -= b.added_by(&batch); }
            b
        },
    }
}

/// How the relation reads and joins its batches.
fn packing() -> Packing<
    impl Copy + Fn(&Arc<IndexBatch>) -> (usize, u8), impl Copy + Fn(&Arc<IndexBatch>) -> usize,
    impl Copy + Fn(&Arc<IndexBatch>, &Arc<IndexBatch>) -> bool,
    impl Copy + Fn(&[(u32, Arc<IndexBatch>)]) -> Option<Arc<IndexBatch>>,
    impl Copy + Fn(&Arc<IndexBatch>) -> Arc<IndexBatch>,
> {
    Packing {
        weigh: |batch: &Arc<IndexBatch>| (batch.len(), batch.packing_level),
        bytes: |batch: &Arc<IndexBatch>| batch.approx_array_memory_size(),
        alike: |one: &Arc<IndexBatch>, other: &Arc<IndexBatch>| {
            Arc::ptr_eq(one.schema_ref(), other.schema_ref()) || one.schema_ref() == other.schema_ref()
        },
        join: |run: &[(u32, Arc<IndexBatch>)]| {
            if let Some((_, first)) = run.first()
                && run.len() <= relation::FAN_IN
            {
                let mut stack = [first.as_ref(); relation::FAN_IN];
                for (slot, (_, batch)) in stack.iter_mut().zip(run.iter()) {
                    *slot = batch.as_ref();
                }
                return IndexBatch::try_join_live_run(stack.get(..run.len())?);
            }
            let parts: Vec<&IndexBatch> = run.iter().map(|(_, batch)| batch.as_ref()).collect();
            IndexBatch::try_join_live_run(&parts)
        },
        share: |batch: &Arc<IndexBatch>| Arc::clone(batch),
    }
}

impl LiveRelation {
    pub fn starts(&self) -> &[u32] { &self.starts }

    pub fn retained_bytes(&self) -> u64 { self.batches.retained_bytes }

    pub fn len(&self) -> usize { self.batches.held.len() }
    pub fn is_empty(&self) -> bool { self.batches.held.is_empty() }
    #[inline]
    pub fn get(&self, index: usize) -> Option<&(u32, Arc<IndexBatch>)> {
        if self.batches.held.len() <= 1 {
            return self.batches.held.get(index);
        }
        self.flat.get_or_init(|| self.batches.held.iter().cloned().collect()).get(index)
    }
    pub fn first(&self) -> Option<&(u32, Arc<IndexBatch>)> { self.batches.held.front() }
    pub fn last(&self) -> Option<&(u32, Arc<IndexBatch>)> { self.batches.held.back() }
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &(u32, Arc<IndexBatch>)> + Clone + '_ {
        self.batches.held.iter()
    }
    /// The end of the relation's rows: where its last batch ends.
    fn end(&self) -> u64 {
        self.batches.held.back().map_or(0, |(start, batch)| u64::from(*start) + batch.len() as u64)
    }
    /// The batches holding `row` or any later row ([`relation::first_from`]).
    pub fn from_row(&self, row: u32) -> impl Iterator<Item = &(u32, Arc<IndexBatch>)> + '_ {
        let first = relation::first_from(&self.starts, row, self.end());
        self.batches.held.focus().narrow(first..).into_iter()
    }
    /// The last batch starting at or before `row`, and `row`'s offset in it.
    pub fn last_started(&self, row: u32) -> Option<(usize, u32)> {
        relation::locate(&self.starts, row)
    }
    /// Puts the batches of `writes` after the `count` rows of the relation, as [`relation::append`] says.
    pub(super) fn append<W>(
        &mut self, count: u32, writes: &[W], batch: impl Fn(&W) -> Option<(usize, Arc<IndexBatch>)>, pack: bool,
    ) -> Option<(Vec<(u32, Arc<IndexBatch>)>, u32)> {
        let batches = std::mem::take(&mut self.batches);
        let (batches, out) = relation::append(
            batches, Arc::make_mut(&mut self.starts), count, writes, batch, pack, packing(), batch_store(),
        );
        self.batches = batches;
        self.flat = Arc::new(OnceLock::new());
        out
    }

    /// Single-batch fast path of [`Self::append`] avoiding the temporary `incoming` vector allocation.
    pub(super) fn append_one(&mut self, count: u32, batch: Arc<IndexBatch>, pack: bool) -> Option<u32> {
        let len = u32::try_from(batch.len()).ok()?;
        let (end, add) = rows_step::append_extent(count, len)?;
        if !add {
            return Some(end);
        }
        let batches = std::mem::take(&mut self.batches);
        let incoming = [(count, batch)];
        self.batches = relation::add_group(
            batches, Arc::make_mut(&mut self.starts), &incoming, pack, packing(), batch_store(),
        );
        self.flat = Arc::new(OnceLock::new());
        Some(end)
    }

    /// Replaces batches in place where each replacement has the exact same row count as the
    /// existing batch at the same slot, preserving `starts` without rebuilding.
    pub(super) fn replacing_batches(&self, replacements: Vec<Arc<IndexBatch>>) -> Self {
        debug_assert_eq!(self.batches.held.len(), replacements.len());
        let mut batches = Batches::default();
        for ((start, old), new_batch) in self.batches.held.iter().zip(replacements) {
            debug_assert_eq!(old.len(), new_batch.len());
            batches.retained_bytes += batches.added_by(&new_batch);
            batches.held.push_back((*start, new_batch));
        }
        Self {
            batches,
            starts: Arc::clone(&self.starts),
            flat: Arc::new(OnceLock::new()),
        }
    }
}

/// `row_column_types` of the events' put documents, without collecting each document's types when they all match the first's.
fn event_column_types<E: PutEvent>(events: &[E]) -> Option<StructFields<LogicalType>> {
    let mut documents = events.iter().filter_map(PutEvent::put_document);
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

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::{id::Iid, position::TxId, time::EventPosition};
    use rtdb_value::time::Interval;

    #[test]
    fn selected_extent_accepts_the_arena_end_but_rejects_overrun_and_offset_wrap() {
        use super::rows_step::selected_extent_end;

        assert_eq!(selected_extent_end(3, 5, 8), Some(8));
        assert_eq!(selected_extent_end(8, 0, 8), Some(8));
        assert_eq!(selected_extent_end(3, 6, 8), None);
        assert_eq!(selected_extent_end(u32::MAX, 1, usize::MAX), None);
    }

    fn event(at: u8, bytes: usize) -> StoredEvent {
        StoredEvent {
            position: Some(EventPosition { transaction: TxId(i64::from(at)), ordinal: 0 }),
            origin: None, entity_key: None, commit_position: 0, iid: Iid([at; 16]), system_from: Timestamp(i64::from(at)),
            valid_time: Interval::ALL, recency: None, operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(i64::from(at))), ("payload".into(), Value::Utf8("x".repeat(bytes))),
            ])),
        }
    }

    #[test]
    fn canonical_iid_evidence_reads_compact_ids_only_and_never_caches_a_refusal() {
        use rtdb_storage_encoding::id::EntityId;

        let budget = MemoryBudget::new(1 << 20);
        let keys = rtdb_keys::memory::lineage_keys();
        let iids = keys.table(&TableRef::new("public", "docs"));
        let other = keys.table(&TableRef::new("public", "other"));
        let fields = StructFields::new();
        for value in [Value::I64(-7), Value::Utf8("café".into()), Value::Binary(vec![1]), Value::FixedSizeBinary(vec![1; 16])] {
            let id = value.entity_id().ok();
            let mut row = event(1, 8192);
            row.iid = iids.of(id.as_ref().unwrap_or(&EntityId::Integer(1)));
            let StoredOperation::Put(doc) = &mut row.operation else { panic!() };
            doc.insert("_id".into(), value);
            let events = [row];
            let arrow = IndexBatch::copy_events(&events, &fields, &budget).unwrap();
            let compact = IndexBatch::copy_events_with_hint(&events, &fields, Some(&arrow), &budget).unwrap();
            assert!(compact.is_compact());
            let blocker = budget.reserve(budget.limit_bytes() - budget.used_bytes()).unwrap();
            assert_eq!(compact.has_canonical_iids(&iids), None);
            drop(blocker);
            let expected = id.as_ref().map(|_| true);
            assert_eq!(arrow.has_canonical_iids(&iids), expected);
            assert_eq!(compact.has_canonical_iids(&iids), expected);
            assert_eq!(compact.has_canonical_iids(&other), arrow.has_canonical_iids(&other));
            let blocker = budget.reserve(budget.limit_bytes() - budget.used_bytes()).unwrap();
            assert_eq!(compact.has_canonical_iids(&iids), expected);
            drop(blocker);
            assert!(compact.resident_view().is_none());
        }
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn point_identity_does_not_expand_a_compact_put() {
        let budget = MemoryBudget::new(1 << 20);
        let events = [event(1, 8192)];
        let fields = StructFields::new();
        let arrow = IndexBatch::copy_events(&events, &fields, &budget).unwrap();
        let compact = IndexBatch::copy_events_with_hint(&events, &fields, Some(&arrow), &budget).unwrap();
        assert!(compact.is_compact());
        for batch in [&compact, &arrow] {
            assert_eq!(batch.entity_key(0).unwrap(), None);
            assert_eq!(batch.origin(0).unwrap(), None);
            assert!(batch.entity_key(1).is_err());
            assert!(batch.origin(1).is_err());
        }
        assert!(compact.resident_view().is_none());
    }

    #[test]
    fn reading_and_rebinding_a_schema_never_expands_a_compact_document() {
        let budget = MemoryBudget::new(1 << 20);
        let events = [event(1, 8192)];
        let fields = StructFields::new();
        let template = IndexBatch::copy_events(&events, &fields, &budget).unwrap();
        let compact = IndexBatch::copy_events_with_hint(&events, &fields, Some(&template), &budget).unwrap();
        assert!(compact.is_compact());
        assert!(Arc::ptr_eq(compact.schema_ref(), template.schema_ref()));
        assert!(same_operation_layout(template.funded(), std::iter::once(compact.as_ref())));
        let rebound = IndexBatch::from_rebound(&compact, template.funded().clone(), compact.headers().to_vec(), &budget).unwrap();
        assert_eq!(rebound.resident_view().unwrap().arrow(), template.arrow());
        assert!(compact.resident_view().is_none());
        assert_eq!(compact.arrow(), template.arrow());
        assert!(std::ptr::eq(compact.resident_view().unwrap(), compact.view()));
        drop((compact, rebound, template));
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn compact_stored_bytes_matches_page_event_stored_bytes() {
        use rtdb_storage_encoding::{
            list_value::ListValue,
            logical::{ListKind, ScalarType, TimeUnit},
        };
        let budget = MemoryBudget::new(1 << 20);
        let declared = StructFields::from([
            ("_id".into(), LogicalType::Scalar(ScalarType::Binary)),
            ("flag".into(), LogicalType::Scalar(ScalarType::Bool).maybe()),
            ("count".into(), LogicalType::Scalar(ScalarType::I64).maybe()),
            ("ratio".into(), LogicalType::Scalar(ScalarType::F64).maybe()),
            ("at".into(), LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: None }).maybe()),
            ("label".into(), LogicalType::Scalar(ScalarType::Utf8).maybe()),
            ("fixed".into(), LogicalType::Scalar(ScalarType::FixedSizeBinary(16)).maybe()),
            ("_units".into(), LogicalType::List { kind: ListKind::List, element: Box::new(LogicalType::Scalar(ScalarType::Binary)) }.maybe()),
            ("tags".into(), LogicalType::List { kind: ListKind::Set, element: Box::new(LogicalType::Scalar(ScalarType::Binary)) }.maybe()),
        ]);
        let make_row = |ord: u64, units: Vec<&[u8]>, nulls: bool| StoredEvent {
            position: Some(EventPosition { transaction: TxId(1), ordinal: ord }),
            origin: None,
            entity_key: None,
            iid: Iid([ord as u8; 16]),
            system_from: Timestamp(10),
            commit_position: 0,
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(vec![1, 2, 3, ord as u8])),
                ("flag".into(), if nulls { Value::Null } else { Value::Bool(true) }),
                ("count".into(), if nulls { Value::Null } else { Value::I64(42) }),
                ("ratio".into(), if nulls { Value::Null } else { Value::F64(3.5) }),
                ("at".into(), if nulls { Value::Null } else { Value::timestamp(99, TimeUnit::Microsecond, None).unwrap() }),
                ("label".into(), if nulls { Value::Null } else { Value::Utf8("hello world".into()) }),
                ("fixed".into(), if nulls { Value::Null } else { Value::FixedSizeBinary(vec![7u8; 16]) }),
                ("_units".into(), if nulls { Value::Null } else { Value::List(ListValue::from_binary_slices(units.iter().copied())) }),
                ("tags".into(), if nulls { Value::Null } else { Value::Set(units.iter().map(|b| Value::Binary(b.to_vec())).collect()) }),
            ])),
            recency: None,
        };
        let nine_units: Vec<&[u8]> = vec![b"u0", b"u1", b"u2", b"u3", b"u4", b"u5", b"u6", b"u7", b"u8"];
        let eight_units: Vec<&[u8]> = vec![b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h"];
        let events = [
            make_row(0, vec![], false),
            make_row(1, eight_units, false),
            make_row(2, nine_units, false),
            make_row(3, vec![], true),
        ];
        let template = IndexBatch::copy_events(&events, &declared, &budget).unwrap();
        let compact = IndexBatch::copy_events_with_hint(&events, &declared, Some(&template), &budget).unwrap();
        assert!(compact.is_compact());
        let compact_bytes: Vec<usize> = (0..events.len()).map(|row| compact.compact_stored_bytes(row).unwrap()).collect();
        assert!(compact.resident_view().is_none(), "compact_stored_bytes must not materialize Arrow");
        let page_events = template.view().page_events().unwrap();
        let arrow_bytes: Vec<usize> = page_events.iter().map(|e| e.stored_bytes().unwrap()).collect();
        assert_eq!(compact_bytes, arrow_bytes);
    }

    #[test]
    fn first_write_and_live_run_join_stay_compact_and_match_arrow() {
        let budget = MemoryBudget::new(4 << 20);
        let declared = StructFields::from([
            ("_id".into(), LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::I64)),
            ("payload".into(), LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Utf8)),
        ]);
        let mut batches = Vec::with_capacity(relation::FAN_IN);
        for i in 1..=(relation::FAN_IN as u8) {
            let events = [event(i, 32)];
            let prev = batches.last().map(Arc::as_ref);
            let batch = IndexBatch::copy_events_with_hint(&events, &declared, prev, &budget).unwrap();
            assert!(batch.is_compact(), "write {i} must start compact");
            assert!(batch.resident_view().is_none(), "write {i} must not materialize Arrow");
            if let Some(first) = batches.first() {
                assert!(Arc::ptr_eq(batch.schema_ref(), first.schema_ref()));
            }
            batches.push(batch);
        }
        let refs: Vec<&IndexBatch> = batches.iter().map(Arc::as_ref).collect();
        let joined = IndexBatch::try_join_live_run(&refs).expect("8-batch compact run joins");
        assert!(joined.is_compact(), "level-1 joined batch must stay compact");
        assert!(joined.resident_view().is_none(), "joining compact batches must not materialize Arrow");
        for batch in &batches {
            assert!(batch.resident_view().is_none(), "inputs must not be materialized during compact join");
        }
        let expected_events: Vec<StoredEvent> = (1..=(relation::FAN_IN as u8)).map(|i| event(i, 32)).collect();
        let expected_arrow = IndexBatch::copy_events_with_put_schema(&expected_events, &declared, &budget).unwrap();
        assert!(!expected_arrow.is_compact());
        assert_eq!(joined.arrow(), expected_arrow.arrow());
    }

    #[test]
    fn batches_table_u64_set_row_stays_compact_and_matches_arrow() {
        use rtdb_fold_core::temporal::time_map::{BATCH_LABELS, BATCH_POS, BATCH_T, batches_columns};
        use rtdb_storage_encoding::logical::TimeUnit;

        let budget = MemoryBudget::new(4 << 20);
        let declared = batches_columns();
        let make = |pos: u64| StoredEvent {
            position: Some(EventPosition { transaction: TxId(pos as i64), ordinal: 0 }),
            origin: None,
            entity_key: None,
            commit_position: 0,
            iid: Iid([pos as u8; 16]),
            system_from: Timestamp(pos as i64 * 10),
            valid_time: Interval::ALL,
            recency: None,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(pos.to_be_bytes().to_vec())),
                (BATCH_POS.into(), Value::U64(pos)),
                (BATCH_T.into(), Value::timestamp(pos as i64 * 10, TimeUnit::Microsecond, Some("UTC".into())).unwrap()),
                (BATCH_LABELS.into(), Value::Set(vec![Value::Binary(vec![pos as u8; 32])])),
            ])),
        };
        let mut batches = Vec::new();
        for pos in 1..=(relation::FAN_IN as u64) {
            let events = [make(pos)];
            let prev = batches.last().map(Arc::as_ref);
            let batch = IndexBatch::copy_events_with_hint(&events, &declared, prev, &budget).unwrap();
            assert!(batch.is_compact(), "rtdb$batches write {pos} must stay compact");
            assert!(batch.resident_view().is_none());
            batches.push(batch);
        }
        let refs: Vec<&IndexBatch> = batches.iter().map(Arc::as_ref).collect();
        let joined = IndexBatch::try_join_live_run(&refs).expect("rtdb$batches compact join");
        assert!(joined.is_compact());
        assert!(joined.resident_view().is_none());
        let expected_events: Vec<StoredEvent> = (1..=(relation::FAN_IN as u64)).map(make).collect();
        let expected_arrow = IndexBatch::copy_events_with_put_schema(&expected_events, &joined.put_types(), &budget).unwrap();
        assert_eq!(joined.arrow(), expected_arrow.arrow());
    }

    #[test]
    fn empty_units_list_nothing_stays_compact_joins_and_matches_arrow() {
        use rtdb_storage_encoding::list_value::ListValue;

        let budget = MemoryBudget::new(4 << 20);
        let declared = StructFields::new();
        let make = |pos: u8| StoredEvent {
            position: Some(EventPosition { transaction: TxId(i64::from(pos)), ordinal: 0 }),
            origin: None,
            entity_key: None,
            commit_position: 0,
            iid: Iid([pos; 16]),
            system_from: Timestamp(i64::from(pos) * 10),
            valid_time: Interval::ALL,
            recency: None,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(vec![pos])),
                ("_units".into(), Value::List(ListValue::from_binary_slices(std::iter::empty()))),
                ("payload".into(), Value::Binary(vec![pos; 8])),
            ])),
        };
        let mut batches = Vec::new();
        for pos in 1..=(relation::FAN_IN as u8) {
            let events = [make(pos)];
            let prev = batches.last().map(Arc::as_ref);
            let batch = IndexBatch::copy_events_with_hint(&events, &declared, prev, &budget).unwrap();
            assert!(batch.is_compact(), "empty _units write {pos} must stay compact");
            assert!(batch.resident_view().is_none());
            batches.push(batch);
        }
        let refs: Vec<&IndexBatch> = batches.iter().map(Arc::as_ref).collect();
        let joined = IndexBatch::try_join_live_run(&refs).expect("empty _units compact join");
        assert!(joined.is_compact());
        assert!(joined.resident_view().is_none());
        let compact_bytes: Vec<usize> = (0..joined.len()).map(|row| joined.compact_stored_bytes(row).unwrap()).collect();
        let expected_events: Vec<StoredEvent> = (1..=(relation::FAN_IN as u8)).map(make).collect();
        let expected_arrow = IndexBatch::copy_events_with_put_schema(&expected_events, &joined.put_types(), &budget).unwrap();
        let arrow_bytes: Vec<usize> = expected_arrow.view().page_events().unwrap().iter().map(|e| e.stored_bytes().unwrap()).collect();
        assert_eq!(compact_bytes, arrow_bytes);
        assert_eq!(joined.arrow(), expected_arrow.arrow());
    }

    #[test]
    fn fast_page_summary_matches_general_summary_across_put_shapes() {
        let budget = MemoryBudget::new(4 << 20);
        let declared = StructFields::from([("_id".into(), LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::I64))]);
        let put = |iid_byte: u8, sys: i64, valid: Interval| StoredEvent {
            position: None,
            origin: None,
            entity_key: None,
            commit_position: 0,
            iid: Iid([iid_byte; 16]),
            system_from: Timestamp(sys),
            valid_time: valid,
            recency: None,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(i64::from(iid_byte)))])),
        };
        let v1 = Interval::from_micros(0, 100).unwrap();
        let v2 = Interval::from_micros(50, 200).unwrap();
        let v3 = Interval::from_micros(300, 400).unwrap();

        let cases = [
            // Distinct IIDs, uniform valid_time
            vec![put(1, 30, Interval::ALL), put(2, 10, Interval::ALL), put(3, 20, Interval::ALL)],
            // Duplicate IID descending system_from (strict_times = true)
            vec![put(1, 30, v1), put(1, 10, v2), put(2, 20, v1)],
            // Duplicate IID equal system_from (strict_times = false)
            vec![put(1, 20, v1), put(1, 20, v1), put(2, 10, v1)],
            // Disjoint valid_time intervals (puts = None)
            vec![put(1, 10, v1), put(2, 20, v3)],
        ];
        for events in cases {
            let batch = IndexBatch::copy_events_with_put_schema(&events, &declared, &budget).unwrap();
            let view = batch.view();
            let fast = summarize_page_puts_fast(view).unwrap().expect("fast path should apply");
            let general = summarize_page_general(view).unwrap();
            assert_eq!(fast.len, general.len);
            assert_eq!(fast.system_times, general.system_times);
            assert_eq!(fast.ordered, general.ordered);
            assert_eq!(fast.consecutive_operations, general.consecutive_operations);
            assert_eq!(fast.first, general.first);
            assert_eq!(fast.last, general.last);
            match (&fast.puts, &general.puts) {
                (None, None) => {}
                (Some(a), Some(b)) => {
                    assert_eq!(a.oldest, b.oldest);
                    assert_eq!(a.newest, b.newest);
                    assert_eq!(a.through, b.through);
                    assert_eq!(a.iid_count, b.iid_count);
                    assert_eq!(a.overlap, b.overlap);
                    assert_eq!(a.strict_times, b.strict_times);
                }
                _ => panic!("puts mismatch: fast={:?} general={:?}", fast.puts, general.puts),
            }
        }
    }

    #[test]
    fn cached_page_defers_full_funded_admission_and_retains_custody_through_lent_column() {
        use std::sync::atomic::{AtomicBool, Ordering};
        #[derive(Debug)]
        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) { self.0.store(true, Ordering::SeqCst); }
        }
        let source_budget = MemoryBudget::new(4 << 20);
        let built = IndexBatch::from_events(&[event(1, 8)], &StructFields::new(), &source_budget).unwrap();
        let raw = Arc::new(built.arrow().clone());
        let events = Arc::new(EventBatch::new(raw.as_ref().clone()).unwrap());
        let cached = CachedEventPage {
            batch: raw,
            events: Some(events),
            iids_sorted: true,
            summary: OnceLock::new(),
            rows_only: true,
        };
        drop(built);

        let budget = MemoryBudget::new(4 << 20);
        let dropped = Arc::new(AtomicBool::new(false));
        let backing: Arc<dyn rtdb_columnar::FundedCustody> = Arc::new(DropFlag(Arc::clone(&dropped)));
        let charge = budget.reserve(4096).unwrap();
        let batch = IndexBatch::from_page(&cached, charge, &budget, Some(backing)).unwrap();
        assert_eq!(batch.len(), 1);
        if let BatchStorage::Arrow(arrow) = &batch.storage {
            assert!(matches!(arrow.as_ref(), ArrowPageStorage::Cached { funded, .. } if funded.get().is_none()));
        } else {
            panic!("expected cached Arrow storage");
        }
        let put_doc = batch.view().put_document().unwrap().unwrap();
        let leaf = Arc::clone(put_doc.column(0));
        let (wrapped, owner) = batch.lend_column(leaf, "op", &budget).unwrap();
        drop(batch);
        assert!(!dropped.load(Ordering::SeqCst));
        assert!(budget.used_bytes() >= 4096);
        drop(owner);
        assert!(!dropped.load(Ordering::SeqCst));
        drop(wrapped);
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(budget.used_bytes(), 0);
    }
}
