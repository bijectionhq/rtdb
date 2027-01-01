//! A read can settle the first put per IID if every version passes its cut and no older version can contribute.
//! Keep page order in the output even when resolving two overlapping runs in IID order.

use rtdb_storage_encoding::time::row_rank::precedes;

use super::{
    ActiveRows, ColumnBatch, EventHeader, Head, Iid, PageHide, PartitionScan, ResolvedGroups, ResolvedRow,
    ResolvedScanTask, Result, ScanEvaluator, TemporalBounds, invalid, partition_step, row_past_page,
};

pub(super) struct PutRun<'a> {
    rows: &'a ActiveRows,
    priority: usize,
    place: usize,
    at: usize,
    end: usize,
    iid_count: usize,
    fragment: TemporalBounds,
    one_time: bool,
    handles: Vec<u32>,
}

impl PutRun<'_> {
    fn distinct(&self) -> bool { partition_step::distinct_puts(self.iid_count, self.rows.len()) }

    fn first(&self) -> Option<&EventHeader> {
        let index = partition_step::put_cursor(self.at, self.end)?;
        self.rows.headers().get(index)
    }

    fn advance(&mut self) -> Result<usize> {
        let at = self.at;
        if self.distinct() {
            self.at = at.checked_add(1).ok_or_else(row_past_page)?;
        } else {
            let header = self.first().ok_or_else(row_past_page)?;
            self.at = self.rows.after_iid_index(at, u128::from_be_bytes(header.iid.0))?.unwrap_or(self.end);
        }
        Ok(at)
    }

    /// Only a shared IID needs the complete version, source and position comparison.
    fn take_first<'a>(left: &'a mut Self, right: &'a mut Self) -> Result<Option<(&'a mut Self, usize)>> {
        let winner = match (left.first(), right.first()) {
            (None, None) => return Ok(None),
            (Some(_), None) => left,
            (None, Some(_)) => right,
            (Some(a), Some(b)) => match partition_step::put_order(u128::from_be_bytes(a.iid.0), u128::from_be_bytes(b.iid.0)) {
                Some(true) => left,
                Some(false) => right,
                None => {
                    let earlier = precedes(a.rank((left.priority, left.at, left.place)), b.rank((right.priority, right.at, right.place)));
                    let (winner, other) = if earlier { (left, right) } else { (right, left) };
                    other.advance()?;
                    winner
                }
            },
        };
        let at = winner.advance()?;
        Ok(Some((winner, at)))
    }
}

impl<W: ScanEvaluator> PartitionScan<W> {
    pub(super) fn put_run<'a>(
        &self, active: &[&'a ActiveRows], caps: &[PageHide], head: &Head, upper: Iid,
    ) -> Result<Option<PutRun<'a>>> {
        let (_, _, _, priority, at, place) = head.rank;
        if caps.get(place).ok_or_else(row_past_page)?.cap.is_some() { return Ok(None); }
        let rows = *active.get(place).ok_or_else(row_past_page)?;
        let Some(puts) = rows.puts() else { return Ok(None); };
        let Some(fragment) = self.visible_put_span(puts.newest, puts.through, partition_step::distinct_puts(puts.iid_count, rows.len()))? else { return Ok(None); };
        let upper = u128::from_be_bytes(upper.0);
        let within = |header: &EventHeader| partition_step::within_put_bound(u128::from_be_bytes(header.iid.0), upper);
        let end = if rows.headers().last().is_some_and(|last| !within(last)) {
            rows.seek(at, |header| within(&header))?
        } else { rows.len() };
        let one_time = partition_step::shared_system_time(puts.oldest.system_from.0, puts.newest.system_from.0);
        Ok(Some(PutRun { rows, priority, place, at, end, iid_count: puts.iid_count, fragment, one_time, handles: Vec::new() }))
    }

    pub(super) fn resolve_put_run(&self, mut run: PutRun<'_>, mut task: ResolvedGroups) -> Result<ResolvedScanTask> {
        let full = partition_step::full_run(run.at, run.end, run.rows.len());
        let limit = self.unfiltered_limit();
        if full || run.distinct() {
            let end = if full { run.iid_count } else { run.end };
            let end = end.min(run.at.saturating_add(limit));
            let (count, bytes) = partition_step::put_reservation(run.at, end, size_of::<ResolvedRow<(u32, u32)>>())
                .ok_or_else(|| invalid(crate::errors::SCAN_ROW_SIZE, "Scan rows exceed addressable memory"))?;
            if self.filter.is_none() {
                if self.read.scan.columns.is_empty() { return count_rows(task, count); }
                if partition_step::direct_puts(full, count, run.iid_count,
                    !self.read.scan.nullness.is_empty()) && !self.observation.observes_projection() {
                    let columns = &self.read.scan.columns;
                    let memory = self.read.evaluator.memory();
                    let output = match run.rows {
                        ActiveRows::Live { rows, table } => crate::projection::gather_live_puts(
                            table, rows, count, columns, memory, |at| self.read.evaluator.check_cancelled_at(at),
                        )?,
                        ActiveRows::File(batch) => crate::projection::gather_file_puts(batch, count, columns, memory)?,
                        ActiveRows::Absent => None,
                    };
                    if let Some(output) = output { return Ok(ResolvedScanTask::Projected(output)); }
                }
            }
            task.group_reservations.push(self.read.evaluator.memory().reserve(bytes)?);
            task.groups.get_mut(run.place).ok_or_else(row_past_page)?.reserve_exact(count);
        }
        let mut visited = 0;
        while run.at < run.end && visited < limit {
            self.read.evaluator.check_cancelled_at(visited)?;
            let at = run.advance()?;
            self.emit_put(&mut run, at, &mut task)?;
            visited += 1;
        }
        Ok(ResolvedScanTask::Groups(task))
    }

    pub(super) fn resolve_put_pair<'a>(
        &self, mut left: PutRun<'a>, mut right: PutRun<'a>, mut task: ResolvedGroups,
    ) -> Result<ResolvedScanTask> {
        let count_only = partition_step::count_only(self.filter.is_some(), self.read.scan.columns.len());
        let mut visited = 0;
        while let Some((run, at)) = PutRun::take_first(&mut left, &mut right)? {
            self.read.evaluator.check_cancelled_at(visited)?;
            if !count_only { self.emit_put(run, at, &mut task)?; }
            visited += 1;
        }
        if count_only { return count_rows(task, visited); }
        Ok(ResolvedScanTask::Groups(task))
    }

    fn emit_put(&self, run: &mut PutRun<'_>, at: usize, task: &mut ResolvedGroups) -> Result<()> {
        let (slot, row) = run.rows.location(at)?;
        let source = match partition_step::cached_handle(run.handles.get(slot as usize).copied()) {
            Some(handle) => (handle, row),
            None => self.resolve_batch_source(run.rows, at, &mut run.handles, &mut task.batches)?.2,
        };
        let system_time = if run.one_time { run.fragment.system_time } else {
            let from = run.rows.headers().get(at).ok_or_else(row_past_page)?.system_from;
            rtdb_value::time::Interval::new(from, run.fragment.system_time.upper())?
        };
        let group = task.groups.get_mut(run.place).ok_or_else(row_past_page)?;
        self.push_resolved_row(source, run.fragment.valid_time, system_time, group, &mut task.group_reservations)
    }
}

fn count_rows(mut task: ResolvedGroups, count: usize) -> Result<ResolvedScanTask> {
    let charge = task.group_reservations.pop().ok_or_else(row_past_page)?;
    Ok(ResolvedScanTask::Projected(ColumnBatch::sharing(Vec::new(), count, charge)))
}
