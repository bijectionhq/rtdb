use super::*;
use super::write_order::{self, Piece};

#[derive(Default)]
pub(super) struct PendingTable {
    pub(super) declared: StructFields<LogicalType>,
    pub(super) sql_declarations: StructFields<LogicalType>,
    /// The placement class this transaction declares for the table; `Home` declares none.
    pub(super) placement: PlacementClass,
    pub(super) events: Vec<StoredEvent>,
    pub(super) batches: Vec<PendingBatch>,
    pub(super) reservations: Vec<Arc<MemoryReservation>>,
}

pub(super) struct PendingBatch {
    pub(super) preceding_events: usize,
    pub(super) batch: Arc<IndexBatch>,
    pub(super) can_concat: bool,
}

impl PendingTable {
    pub(super) fn position(&self) -> WritePosition {
        WritePosition { events: self.events.len(), batches: self.batches.len() }
    }

    pub(super) fn last_batch(&self) -> Option<&IndexBatch> {
        self.batches.last().filter(|batch| write_order::ends_in_batch(batch.preceding_events, self.events.len()))
            .map(|batch| batch.batch.as_ref())
    }

    pub(super) fn compatible_runs_since(&self, written: WritePosition) -> Option<&[PendingBatch]> {
        let runs = self.batches.get(written.batches..)?;
        let [PendingBatch { batch: first, .. }, _, ..] = runs else { return None; };
        if !write_order::only_batches(self.events.len(), written) { return None; }
        let schema = first.arrow().schema_ref();
        (first.put_types() == &self.declared && runs.iter().all(|run| {
            run.can_concat && run.batch.arrow().schema_ref() == schema
        })).then_some(runs)
    }

    pub(super) fn concat_runs(runs: &[PendingBatch], budget: &Arc<MemoryBudget>) -> Result<Arc<IndexBatch>> {
        IndexBatch::concat_rows_of(runs.iter().map(|run| run.batch.as_ref()), budget)
    }

    pub(super) fn copy_since(&self, written: WritePosition, budget: &Arc<MemoryBudget>) -> Result<Arc<IndexBatch>> {
        if let Some(runs) = self.compatible_runs_since(written) {
            return Self::concat_runs(runs, budget);
        }
        self.assemble_since(written, budget)
    }

    pub(super) fn append_since(
        &self, written: WritePosition, segment: &LiveTable, system_time: Timestamp, budget: &Arc<MemoryBudget>,
    ) -> Result<LiveTable> {
        let batch = if written == self.position() { None } else { Some(self.copy_since(written, budget)?) };
        segment.append(&TableWrite::new(self.declared.clone(), batch), system_time)
    }

    pub(super) fn assemble_since(&self, written: WritePosition, budget: &Arc<MemoryBudget>) -> Result<Arc<IndexBatch>> {
        let unwritten = || invalid("A write position is past the rows of its table");
        let events = self.events.get(written.events..).ok_or_else(unwritten)?;
        let batches = self.batches.get(written.batches..).ok_or_else(unwritten)?;
        if batches.is_empty() {
            return IndexBatch::copy_events(events, &self.declared, budget);
        }
        if let [only] = batches && write_order::only_batches(self.events.len(), written)
            && self.declared.iter().all(|(name, ty)| only.batch.put_types().get(name) == Some(ty))
        {
            return Ok(Arc::clone(&only.batch));
        }
        let size_error = || invalid("Write batch size overflow");
        let event_count = batches.iter().try_fold(events.len(), |count, page| {
            count.checked_add(page.batch.len()).ok_or_else(size_error)
        })?;
        let mut scratch = ByteSum::of(event_count).times(512).plus(4096);
        for event in events {
            if let StoredOperation::Put(document) = &event.operation {
                scratch = scratch.with(ByteSum::of(Value::document_retained_bytes(document)?).times(4));
            }
        }
        for page in batches {
            for (name, ty) in page.batch.put_types() {
                scratch = scratch.with(ByteSum::of(ty.retained_bytes()?).plus(name.len()).times(4));
            }
        }
        let _scratch = budget.reserve(scratch.get().ok_or_else(size_error)?)?;
        let mut document_types = Vec::new();
        let preceding: Vec<usize> = self.batches.iter().map(|page| page.preceding_events).collect();
        let pieces = write_order::since(&preceding, self.events.len(), written).ok_or_else(unwritten)?;
        for &piece in &pieces {
            match piece {
                Piece::Events { from, upto } => for event in self.events.get(from..upto).ok_or_else(unwritten)? {
                    if let StoredOperation::Put(document) = &event.operation {
                        document_types.push(document.iter().map(|(name, value)| (name.clone(), value.logical_type())).collect());
                    }
                },
                Piece::Batch(at) => {
                    let batch = &self.batches.get(at).ok_or_else(unwritten)?.batch;
                    if batch.headers().iter().any(|header| header.op == EventOp::Put) {
                        document_types.push(batch.put_types().clone());
                    }
                }
            }
        }
        let fields = IndexBatch::inferred_document_put_types(&document_types).map_or_else(|| self.declared.clone(), |types| {
            declare_column_types(&types, &self.declared)
        });
        let has_put = !document_types.is_empty() || !self.declared.is_empty();

        let mut ordered = Vec::with_capacity(event_count);
        for piece in pieces {
            match piece {
                Piece::Events { from, upto } => {
                    let rows = self.events.get(from..upto).ok_or_else(unwritten)?;
                    let batch = owned_event_batch(rows, has_put.then(|| fields.clone()), true, budget)?;
                    EventBatch::new(batch.as_record_batch().clone())?.extend_page_events(&mut ordered)?;
                }
                Piece::Batch(at) => self.batches.get(at).ok_or_else(unwritten)?.batch.view().extend_page_events(&mut ordered)?,
            }
        }
        IndexBatch::from_funded(owned_event_batch(&ordered, has_put.then_some(fields), true, budget)?, budget)
    }
}
