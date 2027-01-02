//! Puts over one valid span contribute either the winner per IID or each strict system interval.
//! Keep page order in the output even when resolving overlapping runs in IID order.

use std::{cmp::Reverse, collections::{BinaryHeap, binary_heap::PeekMut}, sync::Arc};

use crate::partition_step::PutWindow;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::PredicateSelection;
use rtdb_storage_encoding::time::row_rank::precedes;

use super::{
    ActiveRows, ColumnBatch, EventHeader, Field, Head, Iid, PageHide, PartitionFilter, PartitionScan, ResolvedGroups, ResolvedRow,
    ResolvedScanTask, Result, ScanEvaluator, TemporalBounds, invalid, partition_step, row_past_page,
};

pub(super) struct PutRun<'a> {
    rows: &'a ActiveRows,
    headers: rtdb_fold_persisted::live::BatchHeaders<'a>,
    priority: usize,
    place: usize,
    at: usize,
    end: usize,
    next_iid: Option<u128>,
    winners: usize,
    history: bool,
    fragment: TemporalBounds,
    one_time: bool,
    row_valid_time: bool,
    handles: Vec<u32>,
}

/// One source's admitted physical positions, in its original output order.
pub(super) struct StoredGroup {
    rows: ActiveRows,
    range: std::ops::Range<usize>,
    mask: Option<PredicateSelection>,
}

impl ResolvedScanTask {
    pub(super) fn stored_histories(left: PutRun<'_>, right: PutRun<'_>, reservation: Arc<MemoryReservation>) -> Self {
        let (first, last) = if left.place < right.place { (left, right) } else { (right, left) };
        let group = |run: PutRun<'_>| StoredGroup { rows: run.rows.clone(), range: run.at..run.end, mask: None };
        let groups = vec![group(first), group(last)].into_iter();
        Self::Stored { groups, _reservation: reservation }
    }
}

impl PutRun<'_> {
    #[inline]
    fn every_row(&self) -> bool { self.winners == self.rows.len() }

    #[inline]
    fn first_iid(&self) -> Option<u128> { self.next_iid }

    #[inline]
    fn load_iid(headers: &rtdb_fold_persisted::live::BatchHeaders<'_>, at: usize, end: usize) -> Result<Option<u128>> {
        let Some(index) = partition_step::put_cursor(at, end) else { return Ok(None); };
        headers.iid_u128(index).map(Some)
    }

    #[inline]
    fn advance(&mut self) -> Result<usize> {
        let at = self.at;
        if self.every_row() {
            self.at = at.checked_add(1).ok_or_else(row_past_page)?;
        } else {
            let iid = self.next_iid.ok_or_else(row_past_page)?;
            self.at = super::row_heads::later_row(at, self.headers.len(), iid, |pos| self.headers.iid_u128(pos))?
                .unwrap_or(self.end);
        }
        self.next_iid = Self::load_iid(&self.headers, self.at, self.end)?;
        Ok(at)
    }

    /// Only a shared IID needs the complete version, source and position comparison.
    #[inline]
    fn take_first<'a>(left: &'a mut Self, right: &'a mut Self) -> Result<Option<(&'a mut Self, usize)>> {
        let winner = match (left.first_iid(), right.first_iid()) {
            (None, None) => return Ok(None),
            (Some(_), None) => left,
            (None, Some(_)) => right,
            (Some(a), Some(b)) => match partition_step::put_order(a, b) {
                Some(true) => left,
                Some(false) => right,
                None => {
                    let left_h = left.headers.get(left.at)?;
                    let right_h = right.headers.get(right.at)?;
                    let earlier = precedes(
                        left_h.rank((left.priority, left.at, left.place)),
                        right_h.rank((right.priority, right.at, right.place)),
                    );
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

/// One cursor per admitted page. The heap moves just an IID and a cursor index, keeping
/// the headers, projection handles and time bounds in place. Only ties need a full rank.
pub(super) struct PutMerge<'a> {
    runs: Vec<PutRun<'a>>,
    order: BinaryHeap<Reverse<(u128, usize)>>,
    _reservation: Arc<MemoryReservation>,
}

impl PutMerge<'_> {
    fn advance_first(&mut self) -> Result<(usize, usize)> {
        let mut first = self.order.peek_mut().ok_or_else(row_past_page)?;
        let Reverse((_, index)) = *first;
        let run = self.runs.get_mut(index).ok_or_else(row_past_page)?;
        let at = run.advance()?;
        if let Some(next) = run.first_iid() {
            *first = Reverse((next, index));
        } else {
            PeekMut::pop(first);
        }
        Ok((index, at))
    }

    fn earlier(&self, best: (usize, usize), next: (usize, usize)) -> Result<(usize, usize)> {
        let rank = |(index, at): (usize, usize)| -> Result<_> {
            let run = self.runs.get(index).ok_or_else(row_past_page)?;
            let header = run.headers.get(at)?;
            Ok(header.rank((run.priority, at, run.place)))
        };
        Ok(if precedes(rank(next)?, rank(best)?) { next } else { best })
    }
}

impl<W: ScanEvaluator> PartitionScan<W> {
    /// With identical valid extents and separated starts, one system instant
    /// selects at most one fragment per IID. A complete history selects every
    /// put once, though its system end can depend on the other page.
    pub(super) fn shared_valid_span(&self, active: &[&ActiveRows], left: &Head, right: &Head) -> bool {
        if self.read.policy.range_event_positions { return false; }
        let puts = |head: &Head| active.get(head.rank.5).and_then(|rows| rows.puts());
        let (Some(a), Some(b)) = (puts(left), puts(right)) else { return false; };
        if a.overlap.is_some() || b.overlap.is_some() || a.newest.valid_time != b.newest.valid_time
            || !a.strict_times || !b.strict_times
            || (a.newest.system_from >= b.oldest.system_from && b.newest.system_from >= a.oldest.system_from)
        { return false; }
        let system = self.read.bounds.system_time;
        system.is_point() || (system.lower() <= a.oldest.system_from.min(b.oldest.system_from)
            && system.upper() > a.newest.system_from.max(b.newest.system_from)
            && self.filter.is_none() && self.read.scan.nullness.is_empty()
            && !self.observation.observes_projection() && crate::projection::stored_only(&self.read.scan.columns))
    }

    pub(super) async fn gather_stored_group(&mut self, group: StoredGroup) -> Result<Option<ColumnBatch>> {
        let StoredGroup { rows, range, mask } = group;
        if range.is_empty() { return Ok(None); }
        if let Some(filter) = self.filter.as_deref() {
            let fields = filter.schema().fields();
            let input = match self.put_columns(&rows, PutWindow::Rows(range.start), range.len(), fields)? {
                Some(batch) => batch,
                None => self.gather_put_positions_for(&rows, range.len(), range.clone().enumerate().map(|(i, at)| {
                    self.read.evaluator.check_cancelled_at(i)?;
                    rows.location(at)
                }), fields)?,
            };
            return self.filter_puts_with_mask(&rows, PutWindow::Rows(range.start), input, mask.as_ref()).await;
        }
        let memory = self.read.evaluator.memory();
        let columns = &self.read.scan.columns;
        let Some(mask) = mask else {
            let count = range.len().min(self.output_limit());
            if count == 0 { return Ok(None); }
            if columns.is_empty() {
                return Ok(Some(ColumnBatch::sharing(Vec::new(), count, memory.reserve(256)?)));
            }
            if let Some(output) = self.put_columns(&rows, PutWindow::Rows(range.start), count, columns)? {
                return Ok(Some(output));
            }
            return self.gather_put_positions(&rows, count, range.take(count).enumerate().map(|(i, at)| {
                self.read.evaluator.check_cancelled_at(i)?;
                rows.location(at)
            })).map(Some);
        };
        mask.validate_len(range.len())?;
        let count = mask.count().min(self.output_limit());
        if count == 0 { return Ok(None); }
        if columns.is_empty() {
            return Ok(Some(ColumnBatch::sharing(Vec::new(), count, memory.reserve(256)?)));
        }
        let span = mask.contiguous_prefix(count);
        if let Some(span) = &span
            && let Some(start) = range.start.checked_add(span.start)
            && let Some(output) = self.put_columns(&rows, PutWindow::Rows(start), count, columns)?
        {
            return Ok(Some(output));
        }
        if count == mask.count()
            && let Some(batch) = self.put_columns(&rows, PutWindow::Rows(range.start), range.len(), columns)?
        {
            return batch.select_predicate(&mask, memory).map(Some);
        }
        self.gather_put_positions(&rows, count, mask.mask().values().set_indices().take(count).enumerate().map(|(i, offset)| {
            self.read.evaluator.check_cancelled_at(i)?;
            rows.location(range.start.checked_add(offset).ok_or_else(row_past_page)?)
        })).map(Some)
    }

    /// The other page already passed the cut. A strictly ordered page of
    /// unmasked puts wholly beyond it cannot change any of those winners.
    pub(super) fn future_puts(&self, active: &[&ActiveRows], caps: &[PageHide], head: &Head) -> bool {
        let read = &self.read;
        if read.policy.range_event_positions || !read.bounds.system_time.is_point()
            || caps.get(head.rank.5).is_none_or(|hide| hide.cap.is_some())
        { return false; }
        let Some(puts) = active.get(head.rank.5).and_then(|rows| rows.puts()) else { return false; };
        puts.strict_times && puts.oldest.system_from >= read.bounds.system_time.upper()
            && self.visibility.admits_every_winner()
            && read.snapshot.admits_unmasked_puts_through(&read.scan.table.name.table, puts.through)
    }

    pub(super) fn put_run<'a>(
        &self, active: &[&'a ActiveRows], caps: &[PageHide], head: &Head, upper: Iid,
    ) -> Result<Option<PutRun<'a>>> {
        let (_, _, _, priority, at, place) = head.rank;
        if caps.get(place).ok_or_else(row_past_page)?.cap.is_some() { return Ok(None); }
        let rows = *active.get(place).ok_or_else(row_past_page)?;
        let Some(puts) = rows.puts() else { return Ok(None); };
        let system = self.read.bounds.system_time;
        let distinct = partition_step::distinct_puts(puts.iid_count, rows.len());
        let history = !distinct && partition_step::whole_history(
            puts.strict_times, system.lower().0, system.upper().0, puts.oldest.system_from.0, puts.newest.system_from.0,
        );
        let Some(fragment) = self.visible_put_span(puts.newest, puts.through, puts.overlap, distinct || history)? else { return Ok(None); };
        let winners = if history { rows.len() } else { puts.iid_count };
        let upper = u128::from_be_bytes(upper.0);
        let within = |iid: Iid| partition_step::within_put_bound(u128::from_be_bytes(iid.0), upper);
        let end = if rows.last_header().is_some_and(|last| !within(last.iid)) {
            rows.seek_iid(at, within)?
        } else { rows.len() };
        let one_time = partition_step::shared_system_time(puts.oldest.system_from.0, puts.newest.system_from.0);
        let row_valid_time = puts.overlap.is_some() && !self.read.scan.clamp_valid_time;
        let headers = rows.header_reader()?;
        let next_iid = PutRun::load_iid(&headers, at, end)?;
        Ok(Some(PutRun { rows, headers, priority, place, at, end, next_iid, winners, history, fragment, one_time, row_valid_time, handles: Vec::new() }))
    }

    /// A cut inside an ordered put history still needs only the first admitted
    /// position per IID. Strict starts exclude ties that require coordinate validation.
    pub(super) fn past_puts(
        &self, active: &[&ActiveRows], caps: &[PageHide], head: &Head, upper: Iid,
    ) -> Result<Option<ColumnBatch>> {
        let read = &self.read;
        if self.filter.is_some() || !read.bounds.valid_time.is_point() || !read.bounds.system_time.is_point()
            || read.policy.range_event_positions || !read.scan.nullness.is_empty()
            || self.observation.observes_projection() || !crate::projection::stored_only(&read.scan.columns)
        { return Ok(None); }
        let (_, _, _, _, start, place) = head.rank;
        if start != 0 || caps.get(place).ok_or_else(row_past_page)?.cap.is_some() { return Ok(None); }
        let rows = *active.get(place).ok_or_else(row_past_page)?;
        let Some(puts) = rows.puts() else { return Ok(None); };
        let cut = read.bounds.system_time.upper();
        if !puts.strict_times || puts.newest.system_from < cut || puts.oldest.system_from >= cut
            || rows.last_header().is_none_or(|last| last.iid > upper)
            || self.visible_put_span(puts.oldest, puts.through, puts.overlap, false)?.is_none()
        { return Ok(None); }

        let memory = read.evaluator.memory();
        let count_only = read.scan.columns.is_empty();
        let limit = puts.iid_count.min(self.output_limit());
        let capacity = if count_only { 0 } else { limit };
        let Some((_, bytes)) = partition_step::put_reservation(0, capacity, size_of::<(u32, u32)>()) else { return Ok(None); };
        let Some(_work) = memory.try_reserve(bytes) else { return Ok(None); };
        let headers = rows.header_reader()?;
        let mut positions = Vec::with_capacity(capacity);
        let (mut previous, mut count) = (None, 0);
        for at in 0..headers.len() {
            read.evaluator.check_cancelled_at(at)?;
            let header = headers.get(at)?;
            if header.system_from >= cut || previous == Some(header.iid) { continue; }
            if read.policy.basis.is_some_and(|basis| matches!(
                basis.admit(header.system_from, false, false), rtdb_fold_core::temporal::basis::Admission::Skip
            )) { continue; }
            previous = Some(header.iid);
            if !count_only { positions.push(rows.location(at)?); }
            count += 1;
            if count == limit { break; }
        }
        if count == 0 { return Ok(None); }
        if count_only { return Ok(Some(ColumnBatch::sharing(Vec::new(), count, memory.reserve(256)?))); }
        self.gather_put_positions(rows, count, positions.into_iter().map(Ok)).map(Some)
    }

    pub(super) fn resolve_put_run(
        &self, mut run: PutRun<'_>, groups: usize, reservation: Arc<MemoryReservation>,
    ) -> Result<ResolvedScanTask> {
        let full = partition_step::full_run(run.at, run.end, run.rows.len());
        let limit = self.unfiltered_limit();
        let output_size = if full || run.every_row() {
            let end = if full { run.winners } else { run.end };
            let end = end.min(run.at.saturating_add(limit));
            let (count, bytes) = partition_step::put_reservation(run.at, end, size_of::<ResolvedRow<(u32, u32)>>())
                .ok_or_else(|| invalid(crate::errors::SCAN_ROW_SIZE, "Scan rows exceed addressable memory"))?;
            let columns = &self.read.scan.columns;
            if partition_step::count_only(self.filter.is_some(), columns.len()) {
                return Ok(ResolvedScanTask::Projected(ColumnBatch::sharing(Vec::new(), count, reservation)));
            }
            let nullness = !self.read.scan.nullness.is_empty();
            if let Some(window) = partition_step::direct_puts(run.at, end, run.winners, run.rows.len(), nullness)
                && !self.observation.observes_projection() && crate::projection::stored_only(columns)
            {
                if let Some(filter) = self.filter.as_deref() {
                    if filter.text_predicate().is_none()
                        && let Some(input) = self.put_columns(run.rows, window, count, filter.schema().fields())?
                    {
                        return Ok(ResolvedScanTask::Predicate {
                            rows: run.rows.clone(), window, input, _reservation: reservation,
                        });
                    }
                } else if let Some(output) = self.put_columns(run.rows, window, count, columns)? {
                    return Ok(ResolvedScanTask::Projected(output));
                }
            }
            Some((count, bytes))
        } else { None };
        let mut task = self.empty_groups(groups, reservation)?;
        if let Some((count, bytes)) = output_size {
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

    fn put_columns(
        &self, active: &ActiveRows, window: PutWindow, count: usize, columns: &[Field],
    ) -> Result<Option<ColumnBatch>> {
        let memory = self.read.evaluator.memory();
        match (active, window) {
            (ActiveRows::Live { rows, table }, _) => crate::projection::gather_live_puts(
                table, rows, window, count, columns, memory, |at| self.read.evaluator.check_cancelled_at(at),
            ),
            (ActiveRows::File(batch), PutWindow::Rows(first)) => crate::projection::gather_file_puts(batch, first, count, columns, memory),
            (ActiveRows::File(_), PutWindow::Heads) | (ActiveRows::Absent, _) => Ok(None),
        }
    }

    /// Only the parent evaluates a predicate. Its set bits name admitted winners
    /// in order, even on a page prepared before the prefix changed.
    pub(super) async fn filter_puts(
        &mut self, active: &ActiveRows, window: PutWindow, input: ColumnBatch,
    ) -> Result<Option<ColumnBatch>> {
        self.filter_puts_with_mask(active, window, input, None).await
    }

    async fn filter_puts_with_mask(
        &mut self, active: &ActiveRows, window: PutWindow, input: ColumnBatch, mask: Option<&PredicateSelection>,
    ) -> Result<Option<ColumnBatch>> {
        let filter = self.filter.as_deref().ok_or_else(|| {
            invalid(crate::errors::FRAGMENT_PREDICATE, "A scan lost the predicate for a prepared page")
        })?;
        let evaluator = &self.read.evaluator;
        let selection = evaluator.select_filter(filter, &input).await?;
        evaluator.check_cancelled()?;
        let winners = input.len;
        selection.validate_len(winners)?;
        let selection = match mask {
            Some(mask) => selection.intersect(mask, evaluator.memory())?,
            None => selection,
        };
        let count = selection.count().min(self.output_limit());
        if count == 0 { return Ok(None); }
        let columns = &self.read.scan.columns;
        let memory = evaluator.memory();
        if columns.is_empty() {
            return Ok(Some(ColumnBatch::sharing(Vec::new(), count, memory.reserve(256)?)));
        }
        let same_fields = filter.schema().fields() == columns.as_slice();
        if same_fields && count == selection.count() {
            return input.select_predicate(&selection, memory).map(Some);
        }
        let span = selection.contiguous_prefix(count);
        if same_fields && let Some(rows) = &span && input.filter_slice_fits(rows.clone(), memory) {
            return input.slice(rows.start, count, memory).map(Some);
        }
        drop(input);
        let selected = match (window, span) {
            (PutWindow::Rows(first), Some(rows)) => Some(PutWindow::Rows(first.checked_add(rows.start).ok_or_else(row_past_page)?)),
            (PutWindow::Heads, _) => (count == winners).then_some(PutWindow::Heads),
            (PutWindow::Rows(_), None) => None,
        };
        if let Some(kept) = selected && let Some(output) = self.put_columns(active, kept, count, columns)? {
            return Ok(Some(output));
        }
        // Physical rows are relative to the admitted range. For a point cut, advance
        // once through the IID heads to translate winner ranks, skipping older versions.
        let headers = active.header_reader()?;
        let total = headers.len();
        let mut cursor = 0usize;
        let mut prev_iid: Option<Iid> = None;
        let mut next = 0usize;
        let positions = selection.mask().values().set_indices().take(count).enumerate().map(|(at, row)| {
            evaluator.check_cancelled_at(at)?;
            if let PutWindow::Rows(first) = window {
                return active.location(first.checked_add(row).ok_or_else(row_past_page)?);
            }
            let mut advance = row.checked_sub(next).ok_or_else(row_past_page)?;
            next = row + 1;
            loop {
                if cursor >= total { return Err(row_past_page()); }
                let iid = headers.iid(cursor)?;
                let pos = cursor;
                cursor += 1;
                if prev_iid == Some(iid) { continue; }
                prev_iid = Some(iid);
                if advance == 0 { return active.location(pos); }
                advance -= 1;
            }
        });
        self.gather_put_positions(active, count, positions).map(Some)
    }

    fn gather_put_positions(
        &self, active: &ActiveRows, count: usize, positions: impl Iterator<Item = Result<(u32, u32)>>,
    ) -> Result<ColumnBatch> {
        self.gather_put_positions_for(active, count, positions, &self.read.scan.columns)
    }

    fn gather_put_positions_for(
        &self, active: &ActiveRows, count: usize, positions: impl Iterator<Item = Result<(u32, u32)>>,
        columns: &[Field],
    ) -> Result<ColumnBatch> {
        let batches = match active {
            ActiveRows::Live { table, .. } => table.relation().len(),
            ActiveRows::File(_) => 1,
            ActiveRows::Absent => return Err(row_past_page()),
        };
        crate::projection::gather_matching_puts(count, batches, positions, |slot| match active {
            ActiveRows::Live { table, .. } => table.relation().get(slot).map(|(_, batch)| batch.as_ref()),
            ActiveRows::File(batch) if slot == 0 => Some(batch.as_ref()),
            _ => None,
        }, columns, self.read.evaluator.memory())
    }

    pub(super) fn resolve_put_pair<'a>(
        &self, mut left: PutRun<'a>, mut right: PutRun<'a>, groups: usize, reservation: Arc<MemoryReservation>,
    ) -> Result<ResolvedScanTask> {
        let count_only = partition_step::count_only(self.filter.is_some(), self.read.scan.columns.len());
        if count_only {
            let count = self.count_put_pair(left, right)?;
            return Ok(ResolvedScanTask::Projected(ColumnBatch::sharing(Vec::new(), count, reservation)));
        }
        if let Some(stored) = self.stored_put_pair(&left, &right, Arc::clone(&reservation))? {
            return Ok(stored);
        }
        let mut task = self.empty_groups(groups, reservation)?;
        let mut visited = 0;
        while let Some((run, at)) = PutRun::take_first(&mut left, &mut right)? {
            self.read.evaluator.check_cancelled_at(visited)?;
            self.emit_put(run, at, &mut task)?;
            visited += 1;
        }
        Ok(ResolvedScanTask::Groups(task))
    }

    /// Two distinct put runs with strictly separated system times admit every row of the newer run
    /// and every non-superseded row of the older run directly from their backing Arrow columns.
    fn stored_put_pair(
        &self, left: &PutRun<'_>, right: &PutRun<'_>, reservation: Arc<MemoryReservation>,
    ) -> Result<Option<ResolvedScanTask>> {
        if !left.every_row() || !right.every_row() || left.history || right.history
            || !self.read.scan.nullness.is_empty()
            || self.observation.observes_projection()
            || !crate::projection::stored_only(&self.read.scan.columns)
        {
            return Ok(None);
        }
        if let Some(filter) = self.filter.as_deref()
            && (filter.text_predicate().is_some() || !crate::projection::stored_only(filter.schema().fields()))
        {
            return Ok(None);
        }
        let (Some(left_puts), Some(right_puts)) = (left.rows.puts(), right.rows.puts()) else {
            return Ok(None);
        };
        let left_newer = if left_puts.oldest.system_from > right_puts.newest.system_from {
            true
        } else if right_puts.oldest.system_from > left_puts.newest.system_from {
            false
        } else {
            return Ok(None);
        };
        let (Some(left_iids), Some(right_iids)) = (DistinctIids::of(left), DistinctIids::of(right)) else {
            return Ok(None);
        };
        let (older_iids, newer_iids) = if left_newer { (right_iids, left_iids) } else { (left_iids, right_iids) };
        let older_survivors = surviving_older_mask(
            older_iids, newer_iids, self.read.evaluator.memory(),
            |step| self.read.evaluator.check_cancelled_at(step),
        )?;
        let (left_keep, right_keep) = if left_newer {
            (OlderSurvivors::All, older_survivors)
        } else {
            (older_survivors, OlderSurvivors::All)
        };
        let mut groups = Vec::with_capacity(2);
        let push_group = |groups: &mut Vec<StoredGroup>, run: &PutRun<'_>, keep: OlderSurvivors| {
            if run.at == run.end { return; }
            match keep {
                OlderSurvivors::None => {}
                OlderSurvivors::All => groups.push(StoredGroup {
                    rows: run.rows.clone(),
                    range: run.at..run.end,
                    mask: None,
                }),
                OlderSurvivors::Some(mask) => groups.push(StoredGroup {
                    rows: run.rows.clone(),
                    range: run.at..run.end,
                    mask: Some(mask),
                }),
            }
        };
        if left.place < right.place {
            push_group(&mut groups, left, left_keep);
            push_group(&mut groups, right, right_keep);
        } else {
            push_group(&mut groups, right, right_keep);
            push_group(&mut groups, left, left_keep);
        }
        Ok(Some(ResolvedScanTask::Stored { groups: groups.into_iter(), _reservation: reservation }))
    }

    fn count_put_pair(&self, mut left: PutRun<'_>, mut right: PutRun<'_>) -> Result<usize> {
        if left.every_row() && right.every_row()
            && let (Some(a), Some(b)) = (DistinctIids::of(&left), DistinctIids::of(&right))
        {
            return count_distinct_union(a, b, |step| self.read.evaluator.check_cancelled_at(step));
        }
        let mut visited = 0;
        loop {
            match (left.first_iid(), right.first_iid()) {
                (None, None) => return Ok(visited),
                (Some(_), None) => { left.advance()?; }
                (None, Some(_)) => { right.advance()?; }
                (Some(a), Some(b)) => match partition_step::put_order(a, b) {
                    Some(true) => { left.advance()?; }
                    Some(false) => { right.advance()?; }
                    None => {
                        left.advance()?;
                        right.advance()?;
                    }
                },
            }
            self.read.evaluator.check_cancelled_at(visited)?;
            visited += 1;
        }
    }

    /// Open every competing page before consuming a row. A cap, a mask, a history window or
    /// insufficient scratch leaves all the original heads available to the temporal resolver.
    pub(super) fn put_merge<'a>(
        &self, active: &[&'a ActiveRows], caps: &[PageHide], heads: &[Head], upper: Iid,
    ) -> Result<Option<PutMerge<'a>>> {
        let width = size_of::<PutRun<'_>>() + size_of::<Reverse<(u128, usize)>>();
        let Some((count, bytes)) = partition_step::put_reservation(0, heads.len(), width) else { return Ok(None); };
        let Some(reservation) = self.read.evaluator.memory().try_reserve(bytes) else { return Ok(None); };
        let mut runs = Vec::with_capacity(count);
        let mut order = BinaryHeap::with_capacity(count);
        for head in heads {
            let Some(run) = self.put_run(active, caps, head, upper)? else { return Ok(None); };
            order.push(Reverse((head.rank.0, runs.len())));
            runs.push(run);
        }
        Ok(Some(PutMerge { runs, order, _reservation: reservation }))
    }

    pub(super) fn resolve_put_merge(&self, mut merge: PutMerge<'_>, mut task: ResolvedGroups) -> Result<ResolvedScanTask> {
        let count_only = partition_step::count_only(self.filter.is_some(), self.read.scan.columns.len());
        let (mut visited, mut count) = (0, 0);
        while let Some(&Reverse((iid, _))) = merge.order.peek() {
            let mut winner = None;
            while merge.order.peek().is_some_and(|&Reverse((next, _))| next == iid) {
                self.read.evaluator.check_cancelled_at(visited)?;
                visited += 1;
                let candidate = merge.advance_first()?;
                if !count_only {
                    winner = Some(match winner {
                        Some(best) => merge.earlier(best, candidate)?,
                        None => candidate,
                    });
                }
            }
            if let Some((index, at)) = winner {
                self.emit_put(merge.runs.get_mut(index).ok_or_else(row_past_page)?, at, &mut task)?;
            }
            count += 1;
        }
        if count_only { return count_rows(task, count); }
        Ok(ResolvedScanTask::Groups(task))
    }

    fn emit_put(&self, run: &mut PutRun<'_>, at: usize, task: &mut ResolvedGroups) -> Result<()> {
        let (slot, row) = run.rows.location(at)?;
        let source = match partition_step::cached_handle(run.handles.get(slot as usize).copied()) {
            Some(handle) => (handle, row),
            None => self.resolve_batch_source(run.rows, at, &mut run.handles, &mut task.batches)?.2,
        };
        let system_time = if run.one_time { run.fragment.system_time } else {
            let header = run.headers.get(at)?;
            let until = if run.history && let Some(prev_at) = at.checked_sub(1) {
                let previous = run.headers.get(prev_at)?;
                if previous.iid == header.iid { previous.system_from } else { run.fragment.system_time.upper() }
            } else { run.fragment.system_time.upper() };
            rtdb_value::time::Interval::new(header.system_from, until)?
        };
        let valid_time = if run.row_valid_time {
            run.headers.get(at)?.valid_time
        } else { run.fragment.valid_time };
        let group = task.groups.get_mut(run.place).ok_or_else(row_past_page)?;
        self.push_resolved_row(source, valid_time, system_time, group, &mut task.group_reservations)
    }
}

fn count_rows(mut task: ResolvedGroups, count: usize) -> Result<ResolvedScanTask> {
    let charge = task.group_reservations.pop().ok_or_else(row_past_page)?;
    Ok(ResolvedScanTask::Projected(ColumnBatch::sharing(Vec::new(), count, charge)))
}

#[derive(Clone, Copy)]
enum DistinctIids<'a> {
    Plain(&'a [[u8; 16]]),
    Headers(&'a [EventHeader]),
}

impl<'a> DistinctIids<'a> {
    fn of(run: &'a PutRun<'a>) -> Option<Self> {
        let range = run.at..run.end;
        if let Some(iids) = run.headers.plain_iids() {
            iids.get(range).map(Self::Plain)
        } else {
            run.headers.slice().and_then(|slice| slice.get(range)).map(Self::Headers)
        }
    }

    #[inline]
    fn len(self) -> usize {
        match self {
            Self::Plain(iids) => iids.len(),
            Self::Headers(headers) => headers.len(),
        }
    }

    #[inline(always)]
    fn get_u128(self, index: usize) -> Option<u128> {
        match self {
            Self::Plain(iids) => iids.get(index).map(|iid| u128::from_be_bytes(*iid)),
            Self::Headers(headers) => headers.get(index).map(|header| u128::from_be_bytes(header.iid.0)),
        }
    }

    #[inline(always)]
    fn slice_from(self, start: usize) -> Self {
        match self {
            Self::Plain(iids) => Self::Plain(iids.get(start..).unwrap_or(&[])),
            Self::Headers(headers) => Self::Headers(headers.get(start..).unwrap_or(&[])),
        }
    }

    #[inline(always)]
    fn gallop_partition_point(self, target: u128) -> usize {
        match self {
            Self::Plain(iids) => gallop_plain_iids(iids, target),
            Self::Headers(headers) => gallop_header_iids(headers, target),
        }
    }
}

#[inline(always)]
fn gallop_plain_iids(iids: &[[u8; 16]], target: u128) -> usize {
    let Some(first) = iids.first() else { return 0 };
    if u128::from_be_bytes(*first) >= target {
        return 0;
    }
    let len = iids.len();
    let mut lo = 0usize;
    let mut step = 1usize;
    while let Some(hi) = lo.checked_add(step).filter(|&idx| idx < len) {
        let Some(val) = iids.get(hi) else { break };
        if u128::from_be_bytes(*val) < target {
            lo = hi;
            step = step.saturating_mul(2);
        } else {
            let end = hi + 1;
            let slice = iids.get(lo + 1..end).unwrap_or(&[]);
            return lo + 1 + slice.partition_point(|iid| u128::from_be_bytes(*iid) < target);
        }
    }
    let slice = iids.get(lo + 1..).unwrap_or(&[]);
    lo + 1 + slice.partition_point(|iid| u128::from_be_bytes(*iid) < target)
}

#[inline(always)]
fn gallop_header_iids(headers: &[EventHeader], target: u128) -> usize {
    let Some(first) = headers.first() else { return 0 };
    if u128::from_be_bytes(first.iid.0) >= target {
        return 0;
    }
    let len = headers.len();
    let mut lo = 0usize;
    let mut step = 1usize;
    while let Some(hi) = lo.checked_add(step).filter(|&idx| idx < len) {
        let Some(val) = headers.get(hi) else { break };
        if u128::from_be_bytes(val.iid.0) < target {
            lo = hi;
            step = step.saturating_mul(2);
        } else {
            let end = hi + 1;
            let slice = headers.get(lo + 1..end).unwrap_or(&[]);
            return lo + 1 + slice.partition_point(|header| u128::from_be_bytes(header.iid.0) < target);
        }
    }
    let slice = headers.get(lo + 1..).unwrap_or(&[]);
    lo + 1 + slice.partition_point(|header| u128::from_be_bytes(header.iid.0) < target)
}

#[allow(clippy::indexing_slicing, reason = "Loop bounds guarantee `i < small_slice.len()` and `j < large_slice.len()`.")]
fn count_distinct_union(
    a: DistinctIids<'_>,
    b: DistinctIids<'_>,
    mut check_cancelled: impl FnMut(usize) -> Result<()>,
) -> Result<usize> {
    let (small, mut large) = if a.len() <= b.len() { (a, b) } else { (b, a) };
    let (small_len, large_len) = (small.len(), large.len());
    if small_len == 0 {
        return Ok(large_len);
    }
    if let (Some(s_first), Some(s_last), Some(l_first), Some(l_last)) = (
        small.get_u128(0),
        small.get_u128(small_len - 1),
        large.get_u128(0),
        large.get_u128(large_len - 1),
    ) && (s_last < l_first || l_last < s_first)
    {
        return Ok(small_len + large_len);
    }
    if small_len.saturating_mul(6) < large_len {
        let mut overlap = 0usize;
        if let (DistinctIids::Plain(small_slice), DistinctIids::Plain(mut large_slice)) = (small, large) {
            for (i, key_bytes) in small_slice.iter().enumerate() {
                check_cancelled(i)?;
                let key = u128::from_be_bytes(*key_bytes);
                let offset = gallop_plain_iids(large_slice, key);
                if large_slice.get(offset).is_some_and(|v| u128::from_be_bytes(*v) == key) {
                    overlap += 1;
                    large_slice = large_slice.get(offset + 1..).unwrap_or(&[]);
                } else {
                    large_slice = large_slice.get(offset..).unwrap_or(&[]);
                }
                if large_slice.is_empty() {
                    break;
                }
            }
            return Ok(small_len + large_len - overlap);
        }
        for i in 0..small_len {
            check_cancelled(i)?;
            let Some(key) = small.get_u128(i) else { break };
            let offset = large.gallop_partition_point(key);
            if large.get_u128(offset) == Some(key) {
                overlap += 1;
                large = large.slice_from(offset + 1);
            } else {
                large = large.slice_from(offset);
            }
            if large.len() == 0 {
                break;
            }
        }
        return Ok(small_len + large_len - overlap);
    }
    let (mut i, mut j, mut count) = (0usize, 0usize, 0usize);
    if let (DistinctIids::Plain(small_slice), DistinctIids::Plain(large_slice)) = (small, large) {
        let (n, m) = (small_slice.len(), large_slice.len());
        while i < n && j < m {
            check_cancelled(count)?;
            let mut step = 0usize;
            while step < 1024 && i < n && j < m {
                let a = u128::from_be_bytes(small_slice[i]);
                let b = u128::from_be_bytes(large_slice[j]);
                i += usize::from(a <= b);
                j += usize::from(a >= b);
                step += 1;
            }
            count += step;
        }
        return Ok(count + (n - i) + (m - j));
    }
    while let (Some(left), Some(right)) = (small.get_u128(i), large.get_u128(j)) {
        check_cancelled(count)?;
        match left.cmp(&right) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                i += 1;
                j += 1;
            }
        }
        count += 1;
    }
    Ok(count + (small_len - i) + (large_len - j))
}

enum OlderSurvivors {
    All,
    None,
    Some(PredicateSelection),
}

#[allow(clippy::indexing_slicing, reason = "Loop bounds guarantee `i < older_slice.len()`, `j < newer_slice.len()`, and `i >> 6 < words.len()`.")]
fn surviving_older_mask(
    older: DistinctIids<'_>,
    newer: DistinctIids<'_>,
    memory: &Arc<MemoryBudget>,
    mut check_cancelled: impl FnMut(usize) -> Result<()>,
) -> Result<OlderSurvivors> {
    let (older_len, newer_len) = (older.len(), newer.len());
    if older_len == 0 {
        return Ok(OlderSurvivors::None);
    }
    if newer_len == 0 {
        return Ok(OlderSurvivors::All);
    }
    let (Some(old_first), Some(old_last)) = (older.get_u128(0), older.get_u128(older_len - 1)) else {
        return Ok(OlderSurvivors::None);
    };
    let (Some(new_first), Some(new_last)) = (newer.get_u128(0), newer.get_u128(newer_len - 1)) else {
        return Ok(OlderSurvivors::All);
    };
    if new_last < old_first || new_first > old_last {
        return Ok(OlderSurvivors::All);
    }
    let reservation = memory.reserve(PredicateSelection::bitmap_bound(older_len))?;
    let mut words = vec![u64::MAX; older_len.div_ceil(64)];
    let mut superseded = 0usize;
    if newer_len.saturating_mul(6) < older_len {
        let mut base = 0usize;
        if let (DistinctIids::Plain(older_slice), DistinctIids::Plain(newer_slice)) = (older, newer) {
            for (i, key_bytes) in newer_slice.iter().enumerate() {
                check_cancelled(i)?;
                let key = u128::from_be_bytes(*key_bytes);
                let tail = older_slice.get(base..).unwrap_or(&[]);
                let offset = gallop_plain_iids(tail, key);
                let pos = base + offset;
                if older_slice.get(pos).is_some_and(|v| u128::from_be_bytes(*v) == key) {
                    if let Some(word) = words.get_mut(pos >> 6) { *word &= !(1u64 << (pos & 63)); }
                    superseded += 1;
                    base = pos + 1;
                } else {
                    base = pos;
                }
                if base >= older_len {
                    break;
                }
            }
        } else {
            for i in 0..newer_len {
                check_cancelled(i)?;
                let Some(key) = newer.get_u128(i) else { break };
                let tail = older.slice_from(base);
                let offset = tail.gallop_partition_point(key);
                let pos = base + offset;
                if older.get_u128(pos) == Some(key) {
                    if let Some(word) = words.get_mut(pos >> 6) { *word &= !(1u64 << (pos & 63)); }
                    superseded += 1;
                    base = pos + 1;
                } else {
                    base = pos;
                }
                if base >= older_len {
                    break;
                }
            }
        }
    } else if let (DistinctIids::Plain(older_slice), DistinctIids::Plain(newer_slice)) = (older, newer) {
        let (n, m) = (older_slice.len(), newer_slice.len());
        let (mut i, mut j, mut total_steps) = (0usize, 0usize, 0usize);
        while i < n && j < m {
            check_cancelled(total_steps)?;
            let mut step = 0usize;
            while step < 1024 && i < n && j < m {
                let a = u128::from_be_bytes(older_slice[i]);
                let b = u128::from_be_bytes(newer_slice[j]);
                if a == b {
                    words[i >> 6] &= !(1u64 << (i & 63));
                    superseded += 1;
                }
                i += usize::from(a <= b);
                j += usize::from(a >= b);
                step += 1;
            }
            total_steps += step;
        }
    } else {
        let (mut i, mut j, mut step) = (0usize, 0usize, 0usize);
        while let (Some(old_key), Some(new_key)) = (older.get_u128(i), newer.get_u128(j)) {
            check_cancelled(step)?;
            step += 1;
            match old_key.cmp(&new_key) {
                std::cmp::Ordering::Less => i += 1,
                std::cmp::Ordering::Greater => j += 1,
                std::cmp::Ordering::Equal => {
                    if let Some(word) = words.get_mut(i >> 6) { *word &= !(1u64 << (i & 63)); }
                    superseded += 1;
                    i += 1;
                    j += 1;
                }
            }
        }
    }
    if superseded == 0 {
        return Ok(OlderSurvivors::All);
    }
    if superseded == older_len {
        return Ok(OlderSurvivors::None);
    }
    let bits = arrow_buffer::BooleanBuffer::new(arrow_buffer::Buffer::from_vec(words), 0, older_len);
    let selection = PredicateSelection::settled(bits, reservation)?;
    selection.validate_len(older_len)?;
    Ok(OlderSurvivors::Some(selection))
}

#[cfg(test)]
mod count_distinct_tests {
    use std::collections::BTreeSet;

    use rtdb_storage_encoding::time::EventOp;
    use rtdb_value::{time::Interval, timestamp::Timestamp};

    use super::*;

    fn iid_bytes(value: u128) -> [u8; 16] { value.to_be_bytes() }

    fn header(value: u128) -> EventHeader {
        EventHeader {
            position: None,
            commit_position: 0,
            iid: Iid(iid_bytes(value)),
            system_from: Timestamp(1),
            valid_time: Interval::ALL,
            op: EventOp::Put,
        }
    }

    #[test]
    fn distinct_union_counts_match_set_union_for_both_merge_and_search_paths() {
        let cases: &[(&[u128], &[u128])] = &[
            (&[], &[]),
            (&[], &[1, 2, 3]),
            (&[1, 3, 5], &[2, 4, 6]),
            (&[1, 2, 3], &[1, 2, 3]),
            (&[1, 5, 9], &[2, 5, 8, 9, 10]),
        ];
        for &(left, right) in cases {
            let expected: BTreeSet<u128> = left.iter().chain(right).copied().collect();
            let plain_l: Vec<_> = left.iter().copied().map(iid_bytes).collect();
            let plain_r: Vec<_> = right.iter().copied().map(iid_bytes).collect();
            let hdr_l: Vec<_> = left.iter().copied().map(header).collect();
            let hdr_r: Vec<_> = right.iter().copied().map(header).collect();
            assert_eq!(count_distinct_union(DistinctIids::Plain(&plain_l), DistinctIids::Plain(&plain_r), |_| Ok(())).unwrap(), expected.len());
            assert_eq!(count_distinct_union(DistinctIids::Plain(&plain_l), DistinctIids::Headers(&hdr_r), |_| Ok(())).unwrap(), expected.len());
            assert_eq!(count_distinct_union(DistinctIids::Headers(&hdr_l), DistinctIids::Plain(&plain_r), |_| Ok(())).unwrap(), expected.len());
        }
        let large: Vec<_> = (0u128..1000).map(|v| iid_bytes(v * 2)).collect();
        let small_hits: Vec<_> = (0u128..100).map(|v| header(v * 20)).collect();
        let small_mixed: Vec<_> = (0u128..100).map(|v| header(v * 10 + 1)).collect();
        assert_eq!(count_distinct_union(DistinctIids::Plain(&large), DistinctIids::Headers(&small_hits), |_| Ok(())).unwrap(), 1000);
        assert_eq!(count_distinct_union(DistinctIids::Plain(&large), DistinctIids::Headers(&small_mixed), |_| Ok(())).unwrap(), 1100);
    }

    #[test]
    fn surviving_older_mask_matches_set_difference_across_all_paths() {
        let memory = MemoryBudget::new(1 << 20);
        let check_case = |older_ids: &[u128], newer_ids: &[u128]| {
            let older_plain: Vec<_> = older_ids.iter().copied().map(iid_bytes).collect();
            let newer_hdr: Vec<_> = newer_ids.iter().copied().map(header).collect();
            let newer_set: BTreeSet<u128> = newer_ids.iter().copied().collect();
            let expected: Vec<bool> = older_ids.iter().map(|id| !newer_set.contains(id)).collect();
            let result = surviving_older_mask(
                DistinctIids::Plain(&older_plain),
                DistinctIids::Headers(&newer_hdr),
                &memory,
                |_| Ok(()),
            ).unwrap();
            match result {
                OlderSurvivors::All => assert!(expected.iter().all(|&keep| keep)),
                OlderSurvivors::None => assert!(expected.iter().all(|&keep| !keep)),
                OlderSurvivors::Some(mask) => {
                    let actual: Vec<bool> = (0..older_ids.len()).map(|i| mask.contains(i)).collect();
                    assert_eq!(actual, expected);
                }
            }
        };
        check_case(&[], &[1, 2]);
        check_case(&[1, 2, 3], &[]);
        check_case(&[1, 2, 3], &[10, 11]);
        check_case(&[10, 11], &[1, 2, 3]);
        check_case(&[1, 2, 3], &[1, 2, 3]);
        check_case(&[1, 3, 5, 7], &[2, 3, 6, 7, 8]);
        let large: Vec<u128> = (0..500).map(|v| v * 2).collect();
        let small_overlap: Vec<u128> = (0..25).map(|v| v * 20).collect();
        let small_disjoint: Vec<u128> = (0..25).map(|v| v * 20 + 1).collect();
        check_case(&large, &small_overlap);
        check_case(&large, &small_disjoint);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn surviving_older_mask_gallop_and_merge_match_set_difference() {
        let memory = MemoryBudget::new(1 << 20);
        let older_vals: Vec<u128> = (0..500u128).map(|i| i * 3 + 10).collect();
        let older_plain: Vec<[u8; 16]> = older_vals.iter().copied().map(iid_bytes).collect();
        let older_headers: Vec<EventHeader> = older_vals.iter().copied().map(header).collect();

        for newer_vals in [
            vec![],
            vec![1, 2, 3],
            vec![10, 40, 100, 101, 499 * 3 + 10, 9999],
            (0..200u128).map(|i| i * 6 + 10).collect::<Vec<_>>(),
            older_vals.clone(),
        ] {
            let newer_plain: Vec<[u8; 16]> = newer_vals.iter().copied().map(iid_bytes).collect();
            let newer_headers: Vec<EventHeader> = newer_vals.iter().copied().map(header).collect();
            let newer_set: BTreeSet<u128> = newer_vals.iter().copied().collect();
            let expected: Vec<bool> = older_vals.iter().map(|v| !newer_set.contains(v)).collect();

            for (o, n) in [
                (DistinctIids::Plain(&older_plain), DistinctIids::Plain(&newer_plain)),
                (DistinctIids::Headers(&older_headers), DistinctIids::Plain(&newer_plain)),
                (DistinctIids::Plain(&older_plain), DistinctIids::Headers(&newer_headers)),
            ] {
                let got = surviving_older_mask(o, n, &memory, |_| Ok(())).unwrap();
                let bits: Vec<bool> = match got {
                    OlderSurvivors::All => vec![true; older_vals.len()],
                    OlderSurvivors::None => vec![false; older_vals.len()],
                    OlderSurvivors::Some(sel) => (0..older_vals.len()).map(|i| sel.contains(i)).collect(),
                };
                assert_eq!(bits, expected);
            }
        }
    }
}
