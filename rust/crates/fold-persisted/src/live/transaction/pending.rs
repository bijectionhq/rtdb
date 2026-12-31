#![allow(unexpected_cfgs)]

#[path = "pending_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pending_step;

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
    pub(super) reservation: Option<Arc<MemoryReservation>>,
}

impl PendingTable {
    /// Adds `bytes` to this table's single retained reservation, avoiding per-event `Arc` and `Vec` allocations.
    pub(super) fn charge(&mut self, budget: &Arc<MemoryBudget>, bytes: usize) -> Result<()> {
        if let Some(res) = self.reservation.as_mut().and_then(Arc::get_mut) {
            res.extend(bytes)
        } else {
            self.reservation = Some(budget.reserve(bytes)?);
            Ok(())
        }
    }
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
        if !pending_step::join_candidate(runs.len(), write_order::only_batches(self.events.len(), written)) {
            return None;
        }
        let first = &runs.first()?.batch;
        let schema = first.arrow().schema_ref();
        let matches_declared = self.declared.iter().all(|(name, ty)| first.put_types().get(name) == Some(ty));
        (matches_declared && runs.iter().all(|run| {
            pending_step::compatible(run.can_concat, run.batch.arrow().schema_ref() == schema)
        })).then_some(runs)
    }

    pub(super) fn concat_runs(runs: &[PendingBatch], budget: &Arc<MemoryBudget>) -> Result<Arc<IndexBatch>> {
        IndexBatch::concat_rows_of(runs.iter().map(|run| run.batch.as_ref()), budget)
    }

    pub(super) fn copy_since(&self, written: WritePosition, budget: &Arc<MemoryBudget>) -> Result<Arc<IndexBatch>> {
        self.copy_since_with_hint(written, None, budget)
    }

    pub(super) fn copy_since_with_hint(
        &self, written: WritePosition, hint: Option<&IndexBatch>, budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<IndexBatch>> {
        if let Some(runs) = self.compatible_runs_since(written) {
            return Self::concat_runs(runs, budget);
        }
        self.assemble_since(written, hint, budget)
    }

    pub(super) fn append_since(
        &self, written: WritePosition, segment: &LiveTable, system_time: Timestamp, budget: &Arc<MemoryBudget>,
    ) -> Result<LiveTable> {
        let now = self.position();
        let batch = if pending_step::changed(now.events, now.batches, written.events, written.batches) {
            Some(self.copy_since(written, budget)?)
        } else { None };
        segment.append(&TableWrite::new(self.declared.clone(), batch), system_time)
    }

    pub(super) fn assemble_since(&self, written: WritePosition, hint: Option<&IndexBatch>, budget: &Arc<MemoryBudget>) -> Result<Arc<IndexBatch>> {
        let unwritten = || invalid("A write position is past the rows of its table");
        let events = self.events.get(written.events..).ok_or_else(unwritten)?;
        let batches = self.batches.get(written.batches..).ok_or_else(unwritten)?;
        if pending_step::events_only(batches.len()) {
            return IndexBatch::copy_events_with_hint(events, &self.declared, hint, budget);
        }
        if let Some(batch) = self.reusable_batch(batches, written) { return Ok(batch); }
        let (event_count, _scratch) = Self::reserve_assembly(events, batches, budget)?;
        let preceding: Vec<usize> = self.batches.iter().map(|page| page.preceding_events).collect();
        let pieces = write_order::since(&preceding, self.events.len(), written).ok_or_else(unwritten)?;
        let fields = self.fields_for(&pieces)?;
        let mut ordered = Vec::with_capacity(event_count);
        for piece in pieces {
            match piece {
                Piece::Events { from, upto } => {
                    let rows = self.events.get(from..upto).ok_or_else(unwritten)?;
                    let batch = owned_event_batch(rows, fields.clone(), true, budget)?;
                    EventBatch::new(batch.as_record_batch().clone())?.extend_page_events(&mut ordered)?;
                }
                Piece::Batch(at) => self.batches.get(at).ok_or_else(unwritten)?.batch.view().extend_page_events(&mut ordered)?,
            }
        }
        IndexBatch::from_funded(owned_event_batch(&ordered, fields, true, budget)?, budget)
    }

    fn reserve_assembly(
        events: &[StoredEvent], batches: &[PendingBatch], budget: &Arc<MemoryBudget>,
    ) -> Result<(usize, Arc<MemoryReservation>)> {
        let size_error = || invalid("Write batch size overflow");
        let event_count = batches.iter().try_fold(events.len(), |count, page| {
            pending_step::total(count, page.batch.len()).ok_or_else(size_error)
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
        Ok((event_count, budget.reserve(scratch.get().ok_or_else(size_error)?)?))
    }

    fn fields_for(&self, pieces: &[Piece]) -> Result<Option<StructFields<LogicalType>>> {
        let mut document_types = Vec::new();
        for &piece in pieces {
            self.add_types(piece, &mut document_types)?;
        }
        let fields = IndexBatch::inferred_document_put_types(&document_types).map_or_else(|| self.declared.clone(), |types| {
            declare_column_types(&types, &self.declared)
        });
        Ok(pending_step::include_fields(document_types.len(), self.declared.len()).then_some(fields))
    }

    fn reusable_batch(&self, batches: &[PendingBatch], written: WritePosition) -> Option<Arc<IndexBatch>> {
        if !pending_step::reuse_candidate(batches.len(), write_order::only_batches(self.events.len(), written)) {
            return None;
        }
        let batch = &batches.first()?.batch;
        self.declared.iter().all(|(name, ty)| batch.put_types().get(name) == Some(ty)).then(|| Arc::clone(batch))
    }

    fn add_types(&self, piece: Piece, document_types: &mut Vec<StructFields<LogicalType>>) -> Result<()> {
        let unwritten = || invalid("A write position is past the rows of its table");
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
        Ok(())
    }
}
