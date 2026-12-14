use super::*;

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
        self.batches.last().filter(|batch| batch.preceding_events == self.events.len())
            .map(|batch| batch.batch.as_ref())
    }

    pub(super) fn compatible_runs_since(&self, written: WritePosition) -> Option<&[PendingBatch]> {
        let runs = &self.batches[written.batches..];
        if written.events != self.events.len() || runs.len() < 2 { return None; }
        let first = &runs[0].batch;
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
        let events = &self.events[written.events..];
        let batches = &self.batches[written.batches..];
        if batches.is_empty() {
            return IndexBatch::copy_events(events, &self.declared, budget);
        }
        if let [only] = batches && events.is_empty()
            && self.declared.iter().all(|(name, ty)| only.batch.put_types().get(name) == Some(ty))
        {
            return Ok(Arc::clone(&only.batch));
        }
        let size_error = || invalid("Write batch size overflow");
        let positions = || batches.iter().map(|page| (page.preceding_events, Some(&page.batch)))
            .chain(std::iter::once((self.events.len(), None)));
        let event_count = batches.iter().try_fold(events.len(), |count, page| {
            count.checked_add(page.batch.len()).ok_or_else(size_error)
        })?;
        let scratch = event_count.checked_mul(512).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
        let scratch = events.iter().try_fold(scratch, |bytes, event| match &event.operation {
            StoredOperation::Put(document) => Value::document_retained_bytes(document)?.checked_mul(4)
                .and_then(|size| bytes.checked_add(size)).ok_or_else(size_error),
            _ => Ok(bytes),
        })?;
        let scratch = batches.iter().try_fold(scratch, |bytes, page| {
            page.batch.put_types().iter().try_fold(bytes, |bytes, (name, ty)| {
                ty.retained_bytes()?.checked_add(name.len()).and_then(|size| size.checked_mul(4))
                    .and_then(|size| bytes.checked_add(size)).ok_or_else(size_error)
            })
        })?;
        let _scratch = budget.reserve(scratch)?;
        let mut document_types = Vec::new();
        let mut next_event = written.events;
        for (upto, batch) in positions() {
            for event in &self.events[next_event..upto] {
                if let StoredOperation::Put(document) = &event.operation {
                    document_types.push(document.iter().map(|(name, value)| (name.clone(), value.logical_type())).collect());
                }
            }
            if let Some(batch) = batch
                && batch.headers().iter().any(|header| header.op == EventOp::Put) {
                document_types.push(batch.put_types().clone());
            }
            next_event = upto;
        }
        let fields = IndexBatch::inferred_document_put_types(&document_types).map_or_else(|| self.declared.clone(), |types| {
            declare_column_types(&types, &self.declared)
        });
        let has_put = !document_types.is_empty() || !self.declared.is_empty();

        let mut next_event = written.events;
        let mut ordered = Vec::with_capacity(event_count);
        for (upto, batch) in positions() {
            if next_event != upto {
                let rows = &self.events[next_event..upto];
                let batch = owned_event_batch(rows, has_put.then(|| fields.clone()), true, budget)?;
                EventBatch::new(batch.as_record_batch().clone())?.extend_page_events(&mut ordered)?;
            }
            if let Some(batch) = batch {
                batch.view().extend_page_events(&mut ordered)?;
            }
            next_event = upto;
        }
        IndexBatch::from_funded(owned_event_batch(&ordered, has_put.then_some(fields), true, budget)?, budget)
    }
}
