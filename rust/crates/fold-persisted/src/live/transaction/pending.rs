#![allow(unexpected_cfgs)]

#[path = "pending_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pending_step;

use super::*;
use super::write_order::{self, Piece};
use rtdb_format::event::{DeleteUnits, EncodedEvent, Operation};
use rtdb_storage_encoding::time::EventOrigin;
use crate::live::PutEvent;

/// Document storage for a buffered transaction put (owned [`StructFields<Value>`] or borrowed [`std::borrow::Cow`]).
pub trait PutDocument: Sized {
    fn from_owned(fields: StructFields<Value>) -> Self;
    fn as_fields(&self) -> &StructFields<Value>;
    fn admit_object_dates(&mut self) -> Result<()>;
}

impl PutDocument for StructFields<Value> {
    fn from_owned(fields: StructFields<Value>) -> Self { fields }
    fn as_fields(&self) -> &StructFields<Value> { self }
    fn admit_object_dates(&mut self) -> Result<()> {
        self.values_mut().try_for_each(Value::admit_object_dates)
    }
}

impl<'a> PutDocument for std::borrow::Cow<'a, StructFields<Value>> {
    fn from_owned(fields: StructFields<Value>) -> Self { std::borrow::Cow::Owned(fields) }
    fn as_fields(&self) -> &StructFields<Value> { self.as_ref() }
    fn admit_object_dates(&mut self) -> Result<()> {
        if self.as_ref().values().any(Value::has_calendar_object) {
            self.to_mut().values_mut().try_for_each(Value::admit_object_dates)?;
        }
        Ok(())
    }
}

pub(super) struct PendingEvent<P> {
    pub(super) position: Option<EventPosition>,
    pub(super) origin: Option<EventOrigin>,
    pub(super) entity_key: Option<Arc<[u8]>>,
    pub(super) iid: Iid,
    pub(super) system_from: Timestamp,
    pub(super) commit_position: u32,
    pub(super) valid_time: Interval,
    pub(super) operation: Operation<P, DeleteUnits>,
    pub(super) recency: Option<Timestamp>,
}

impl<P> PendingEvent<P> {
    pub(super) fn header(&self) -> EventHeader {
        let op = match &self.operation {
            Operation::Put(_) => EventOp::Put,
            Operation::Delete(_) => EventOp::Delete,
            Operation::Erase => EventOp::Erase,
            Operation::Redacted => EventOp::Redacted,
        };
        EventHeader {
            position: self.position,
            commit_position: self.commit_position,
            iid: self.iid,
            system_from: self.system_from,
            valid_time: self.valid_time,
            op,
        }
    }
}

impl<P: PutDocument> From<StoredEvent> for PendingEvent<P> {
    fn from(event: StoredEvent) -> Self {
        let operation = match event.operation {
            StoredOperation::Put(doc) => Operation::Put(P::from_owned(doc)),
            StoredOperation::Delete(units) => Operation::Delete(units),
            StoredOperation::Erase => Operation::Erase,
            StoredOperation::Redacted => Operation::Redacted,
        };
        Self {
            position: event.position,
            origin: event.origin,
            entity_key: event.entity_key,
            iid: event.iid,
            system_from: event.system_from,
            commit_position: event.commit_position,
            valid_time: event.valid_time,
            operation,
            recency: event.recency,
        }
    }
}

impl<P: PutDocument> EncodedEvent for PendingEvent<P> {
    fn header(&self) -> EventHeader { PendingEvent::header(self) }
    fn recency(&self) -> Option<Timestamp> { self.recency }
    fn entity_key(&self) -> Option<&[u8]> { self.entity_key.as_deref() }
    fn origin(&self) -> Option<EventOrigin> { self.origin }
    fn delete_units(&self) -> Option<&[u8]> {
        match &self.operation { Operation::Delete(units) => units.encoded(), _ => None }
    }
    fn put_within(&self, fields: &StructFields<LogicalType>) -> bool {
        match &self.operation {
            Operation::Put(doc) => {
                let map = doc.as_fields();
                if map.len() == fields.len()
                    && map.keys().zip(fields.keys()).all(|(a, b)| a == b)
                {
                    return true;
                }
                map.keys().all(|name| fields.contains_key(name))
            }
            _ => true,
        }
    }
    fn put_cell(&self, name: &str, ty: &LogicalType) -> Result<std::borrow::Cow<'_, Value>> {
        match &self.operation {
            Operation::Put(doc) => Ok(std::borrow::Cow::Borrowed(rtdb_columnar::struct_field_cell(doc.as_fields(), name, ty))),
            _ => Err(invalid("Only a put event has document cells")),
        }
    }
    #[inline]
    fn put_cell_at(&self, index: usize, name: &str, ty: &LogicalType) -> Result<std::borrow::Cow<'_, Value>> {
        match &self.operation {
            Operation::Put(doc) => Ok(std::borrow::Cow::Borrowed(rtdb_columnar::struct_field_cell_at(doc.as_fields(), index, name, ty))),
            _ => Err(invalid("Only a put event has document cells")),
        }
    }
}

impl<P: PutDocument> PutEvent for PendingEvent<P> {
    fn put_document(&self) -> Option<&StructFields<Value>> {
        match &self.operation {
            Operation::Put(doc) => Some(doc.as_fields()),
            _ => None,
        }
    }
}

pub(super) struct PendingExtras {
    pub(super) declared: std::borrow::Cow<'static, StructFields<LogicalType>>,
    pub(super) sql_declarations: Option<StructFields<LogicalType>>,
    /// The placement class this transaction declares for the table; `Home` declares none.
    pub(super) placement: PlacementClass,
    pub(super) batches: Vec<PendingBatch>,
}

impl Default for PendingExtras {
    fn default() -> Self {
        Self {
            declared: std::borrow::Cow::Borrowed(empty_declared()),
            sql_declarations: None,
            placement: PlacementClass::default(),
            batches: Vec::new(),
        }
    }
}

fn empty_declared() -> &'static StructFields<LogicalType> {
    static EMPTY: std::sync::OnceLock<StructFields<LogicalType>> = std::sync::OnceLock::new();
    EMPTY.get_or_init(StructFields::default)
}

use pending_step::PendingEvents;

impl<T> PendingEvents<T> {
    pub(super) fn as_slice(&self) -> &[T] {
        match self {
            Self::Empty => &[],
            Self::One(one) => std::slice::from_ref(one),
            Self::Many(many) => many,
        }
    }

    pub(super) fn len(&self) -> usize { self.as_slice().len() }

    pub(super) fn last(&self) -> Option<&T> { self.as_slice().last() }

    pub(super) fn last_mut(&mut self) -> Option<&mut T> {
        match self {
            Self::Empty => None,
            Self::One(one) => Some(one),
            Self::Many(many) => many.last_mut(),
        }
    }

    pub(super) fn push(&mut self, event: T) {
        *self = pending_step::append_event(std::mem::replace(self, Self::Empty), event);
    }
}

pub(super) struct PendingTable<P> {
    pub(super) events: PendingEvents<PendingEvent<P>>,
    pub(super) extras: Option<Box<PendingExtras>>,
}

impl<P> Default for PendingTable<P> {
    fn default() -> Self {
        Self { events: PendingEvents::Empty, extras: None }
    }
}

impl<P> PendingTable<P> {
    pub(super) fn with_first_event(event: PendingEvent<P>) -> Self {
        Self { events: PendingEvents::One(event), extras: None }
    }

    pub(super) fn extras_mut(&mut self) -> &mut PendingExtras {
        self.extras.get_or_insert_with(|| Box::new(PendingExtras::default()))
    }

    pub(super) fn declared(&self) -> &StructFields<LogicalType> {
        match self.extras.as_deref() {
            Some(e) => &e.declared,
            None => empty_declared(),
        }
    }

    pub(super) fn sql_declarations(&self) -> &StructFields<LogicalType> {
        match self.extras.as_deref().and_then(|e| e.sql_declarations.as_ref()) {
            Some(d) => d,
            None => empty_declared(),
        }
    }

    pub(super) fn placement(&self) -> &PlacementClass {
        static HOME: PlacementClass = PlacementClass::Home;
        self.extras.as_deref().map_or(&HOME, |e| &e.placement)
    }

    pub(super) fn batches(&self) -> &[PendingBatch] {
        self.extras.as_deref().map_or(&[], |e| e.batches.as_slice())
    }
}

pub(super) struct PendingBatch {
    pub(super) preceding_events: usize,
    pub(super) batch: Arc<IndexBatch>,
    pub(super) can_concat: bool,
}

impl<P: PutDocument> PendingTable<P> {
    pub(super) fn position(&self) -> WritePosition {
        WritePosition { events: self.events.len(), batches: self.batches().len() }
    }

    pub(super) fn last_batch(&self) -> Option<&IndexBatch> {
        self.batches().last().filter(|batch| write_order::ends_in_batch(batch.preceding_events, self.events.len()))
            .map(|batch| batch.batch.as_ref())
    }

    pub(super) fn compatible_runs_since(&self, written: WritePosition) -> Option<&[PendingBatch]> {
        let runs = self.batches().get(written.batches..)?;
        if !pending_step::join_candidate(runs.len(), write_order::only_batches(self.events.len(), written)) {
            return None;
        }
        let first = &runs.first()?.batch;
        let schema = first.schema_ref();
        let matches_declared = self.declared().iter().all(|(name, ty)| first.put_types().get(name) == Some(ty));
        (matches_declared && runs.iter().all(|run| {
            let run_schema = run.batch.schema_ref();
            pending_step::compatible(run.can_concat, Arc::ptr_eq(run_schema, schema) || run_schema == schema)
        })).then_some(runs)
    }

    pub(super) fn concat_runs(runs: &[PendingBatch], budget: &Arc<MemoryBudget>) -> Result<Arc<IndexBatch>> {
        IndexBatch::concat_rows_of(runs.iter().map(|run| run.batch.as_ref()), budget)
    }

    pub(super) fn copy_since_with_base(
        &self, written: WritePosition, template: Option<&IndexBatch>, retry_horizons: Option<&[Option<Timestamp>]>,
        shared_time: Option<(Timestamp, &rtdb_columnar::FundedColumn)>, budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<IndexBatch>> {
        if retry_horizons.is_none() && let Some(runs) = self.compatible_runs_since(written) {
            return Self::concat_runs(runs, budget);
        }
        self.assemble_since_with_base(written, template, retry_horizons, shared_time, budget)
    }

    pub(super) fn append_since(
        &self, written: WritePosition, segment: &LiveTable, system_time: Timestamp, budget: &Arc<MemoryBudget>,
    ) -> Result<LiveTable> {
        let now = self.position();
        let write = if pending_step::changed(now.events, now.batches, written.events, written.batches) {
            let batch = self.copy_since_with_base(written, segment.latest_batch().map(Arc::as_ref), None, None, budget)?;
            TableWrite::from_batch_with_types(batch, self.declared())
        } else {
            TableWrite::new(self.declared().clone(), None)
        };
        segment.append(&write, system_time)
    }

    pub(super) fn assemble_since_with_base(
        &self, written: WritePosition, template: Option<&IndexBatch>, retry_horizons: Option<&[Option<Timestamp>]>,
        shared_time: Option<(Timestamp, &rtdb_columnar::FundedColumn)>, budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<IndexBatch>> {
        let unwritten = || invalid("A write position is past the rows of its table");
        let events = self.events.as_slice().get(written.events..).ok_or_else(unwritten)?;
        let all_batches = self.batches();
        let batches = all_batches.get(written.batches..).ok_or_else(unwritten)?;
        if pending_step::events_only(batches.len()) {
            return IndexBatch::copy_events_with_template_and_time(events, self.declared(), template, retry_horizons, shared_time, budget);
        }
        if let Some(batch) = self.reusable_batch(batches, written) { return Ok(batch); }
        let (event_count, _scratch) = Self::reserve_assembly(events, batches, budget)?;
        let preceding: Vec<usize> = all_batches.iter().map(|page| page.preceding_events).collect();
        let pieces = write_order::since(&preceding, self.events.len(), written).ok_or_else(unwritten)?;
        let fields = self.fields_for(&pieces)?;
        let mut ordered = Vec::with_capacity(event_count);
        for piece in pieces {
            match piece {
                Piece::Events { from, upto } => {
                    let rows = self.events.as_slice().get(from..upto).ok_or_else(unwritten)?;
                    let batch = owned_event_batch(rows, fields.clone(), true, budget)?;
                    EventBatch::new(batch.as_record_batch().clone())?.extend_page_events(&mut ordered)?;
                }
                Piece::Batch(at) => all_batches.get(at).ok_or_else(unwritten)?.batch.view().extend_page_events(&mut ordered)?,
            }
        }
        IndexBatch::from_funded(owned_event_batch(&ordered, fields, true, budget)?, budget)
    }

    fn reserve_assembly(
        events: &[PendingEvent<P>], batches: &[PendingBatch], budget: &Arc<MemoryBudget>,
    ) -> Result<(usize, MemoryReservation)> {
        let size_error = || invalid("Write batch size overflow");
        let event_count = batches.iter().try_fold(events.len(), |count, page| {
            pending_step::total(count, page.batch.len()).ok_or_else(size_error)
        })?;
        let mut scratch = ByteSum::of(event_count).times(512).plus(4096);
        for event in events {
            if let Some(document) = event.put_document() {
                scratch = scratch.with(ByteSum::of(Value::document_retained_bytes(document)?).times(4));
            }
        }
        for page in batches {
            for (name, ty) in page.batch.put_types() {
                scratch = scratch.with(ByteSum::of(ty.retained_bytes()?).plus(name.len()).times(4));
            }
        }
        Ok((event_count, budget.reserve_owned(scratch.get().ok_or_else(size_error)?)?))
    }

    fn fields_for(&self, pieces: &[Piece]) -> Result<Option<StructFields<LogicalType>>> {
        let mut document_types = Vec::new();
        for &piece in pieces {
            self.add_types(piece, &mut document_types)?;
        }
        let declared = self.declared();
        let fields = IndexBatch::inferred_document_put_types(&document_types).map_or_else(|| declared.clone(), |types| {
            declare_column_types(&types, declared)
        });
        Ok(pending_step::include_fields(document_types.len(), declared.len()).then_some(fields))
    }

    fn reusable_batch(&self, batches: &[PendingBatch], written: WritePosition) -> Option<Arc<IndexBatch>> {
        if !pending_step::reuse_candidate(batches.len(), write_order::only_batches(self.events.len(), written)) {
            return None;
        }
        let batch = &batches.first()?.batch;
        self.declared().iter().all(|(name, ty)| batch.put_types().get(name) == Some(ty)).then(|| Arc::clone(batch))
    }

    fn add_types(&self, piece: Piece, document_types: &mut Vec<StructFields<LogicalType>>) -> Result<()> {
        let unwritten = || invalid("A write position is past the rows of its table");
        match piece {
            Piece::Events { from, upto } => for event in self.events.as_slice().get(from..upto).ok_or_else(unwritten)? {
                if let Some(document) = event.put_document() {
                    document_types.push(document.iter().map(|(name, value)| (name.clone(), value.logical_type())).collect());
                }
            },
            Piece::Batch(at) => {
                let batch = &self.batches().get(at).ok_or_else(unwritten)?.batch;
                if batch.headers().iter().any(|header| header.op == EventOp::Put) {
                    document_types.push(batch.put_types().clone());
                }
            }
        }
        Ok(())
    }
}
