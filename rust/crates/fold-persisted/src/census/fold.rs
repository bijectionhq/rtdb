use std::collections::BTreeSet;
use std::ops::Deref;
use std::sync::Arc;

use imbl::{OrdMap, OrdSet};
use rtdb_fold_core::erasure::EraseMark;
use rtdb_format::event::StoredEvent;
use rtdb_storage_encoding::id::Iid;
use {rtdb_value::{error::Result, time::Interval, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};
use serde::{Deserialize, Serialize};

use super::{Aggregate, Contribution, CountedChange, RowSize, RowTimeline, Totals, census_step, held, totals_mismatch};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[path = "fold_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fold_step;
use fold_step as step;

pub(crate) type RowId = (Iid, Iid);

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Row(Arc<RowTimeline>);

impl held::ShownRow for Row {}

impl Row {
    pub(crate) fn new(timeline: RowTimeline) -> Self { Self(Arc::new(timeline)) }

    fn make_mut(&mut self) -> &mut RowTimeline { Arc::make_mut(&mut self.0) }
}

impl Deref for Row {
    type Target = RowTimeline;
    fn deref(&self) -> &Self::Target { &self.0 }
}

impl Serialize for Row {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Row {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        RowTimeline::deserialize(deserializer).map(Self::new)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CensusFold {
    time: Timestamp,
    moment_time: Timestamp,
    aggregate: Aggregate,
    rows: OrdMap<RowId, Row>,
    due: OrdSet<(Timestamp, RowId)>,
    #[serde(skip)]
    deferred_cut: Option<rtdb_storage_encoding::coord::TimedCut>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CensusSummary {
    pub(super) time: Timestamp,
    pub(super) moment_time: Timestamp,
    pub(super) aggregate: Aggregate,
}

impl From<CensusSummary> for CensusFold {
    fn from(summary: CensusSummary) -> Self {
        Self { time: summary.time, moment_time: summary.moment_time, aggregate: summary.aggregate, rows: OrdMap::new(), due: OrdSet::new(), deferred_cut: None }
    }
}

impl CensusFold {
    pub fn empty() -> Self {
        Self { time: Timestamp::MIN, moment_time: Timestamp::MIN, aggregate: Aggregate::default(), rows: OrdMap::new(), due: OrdSet::new(), deferred_cut: None }
    }

    pub fn aggregate(&self) -> &Aggregate { &self.aggregate }
    pub fn time(&self) -> Timestamp { self.time }
    pub fn moment_time(&self) -> Timestamp { self.moment_time }

    pub(crate) fn summary(&self) -> CensusSummary {
        CensusSummary { time: self.time, moment_time: self.moment_time, aggregate: self.aggregate.clone() }
    }

    pub(crate) fn rows(&self) -> &OrdMap<RowId, Row> { &self.rows }

    pub(crate) fn install_rows(&mut self, rows: OrdMap<RowId, Row>) -> Result<()> {
        // Row ids sort by table first. Compare each completed table with its
        // register entry without building a second copy of the aggregate.
        let mut pending = rows.iter().peekable();
        let mut expected = self.aggregate.tables.iter();
        let mut agrees = true;
        let mut due = OrdSet::new();
        while let Some(table) = pending.peek().map(|(id, _)| id.0) {
            let mut sum = Totals::default();
            while let Some((&id, row)) = pending.next_if(|(id, _)| id.0 == table) {
                if let Some(size) = row.current() { sum = sum.plus(size.into())?; }
                let next = row.next_change();
                if step::change_due(next.map(|time| time.0), self.time.0) { return Err(totals_mismatch()); }
                held::schedule(&mut due, id, next);
            }
            // Even after a mismatch, check the remaining rows for arithmetic errors.
            if census_step::holds_rows(sum.live_keys) { agrees &= expected.next() == Some((&table, &sum)); }
        }
        if !agrees || expected.next().is_some() { return Err(totals_mismatch()); }
        self.rows = rows;
        self.due = due;
        Ok(())
    }

    pub fn apply_event(
        &mut self, table: &TableRef, definition: Option<&crate::branch_table::BranchTable>, table_id: Iid, at: Timestamp, event: StoredEvent,
    ) -> Result<()> {
        self.advance_timeline(at)?;
        let id = (table_id, event.iid);
        let (valid, version) = (event.valid_time, event.header().version());
        let mark = EraseMark { time: event.system_from, version: version.transaction_version().0, ordinal: version.ordinal() };
        let change = CountedChange::of(table, definition, event.operation)?;
        self.apply(id, at, valid, mark, change)
    }

    /// Applies one row of a live [`IndexBatch`] directly without decoding a full [`StoredEvent`] document map.
    pub fn apply_index_batch_row(
        &mut self,
        table: &TableRef,
        definition: Option<&crate::branch_table::BranchTable>,
        table_id: Iid,
        at: Timestamp,
        batch: &crate::live::IndexBatch,
        row: usize,
    ) -> Result<()> {
        use rtdb_storage_encoding::time::EventOp;

        self.advance_timeline(at)?;
        let header = batch.header(row)?;
        let id = (table_id, header.iid);
        let version = header.version();
        let mark = EraseMark { time: header.system_from, version: version.transaction_version().0, ordinal: version.ordinal() };
        let change = match header.op {
            EventOp::Put => CountedChange::Put(if batch.is_compact() {
                super::measure_compact_batch_put(batch, row, table, definition)?
            } else {
                super::measure_event_batch_put(
                    batch.view(),
                    batch.put_field_types(),
                    row,
                    table,
                    definition,
                )?
            }),
            EventOp::Delete | EventOp::Redacted => CountedChange::Delete,
            EventOp::Erase => CountedChange::Erase,
        };
        self.apply(id, at, header.valid_time, mark, change)
    }

    /// Applies at `at` what one event, whose version is `mark`, does to the row `id` over `valid`.
    pub fn apply(&mut self, id: RowId, at: Timestamp, valid: Interval, mark: EraseMark, change: CountedChange) -> Result<()> {
        self.advance_timeline(at)?;
        match change {
            CountedChange::Put(size) => self.put_version(id, valid, mark, size),
            CountedChange::Delete => self.delete_at(id, at, valid),
            CountedChange::Erase => self.erase(id),
        }
    }

    pub fn update_index_bytes(&mut self, id: RowId, at: Timestamp, segments: &[(Interval, u64)]) -> Result<()> {
        self.advance_timeline(at)?;
        self.mutate_existing(id, |timeline| {
            timeline.reindex(at, segments)?;
            Ok(true)
        })
    }

    pub fn advance(&mut self, at: Timestamp) -> Result<()> {
        self.advance_at(at, Timestamp(step::later(at.0, self.moment_time.0)))
    }

    pub fn check_advance_at(&self, at: Timestamp, moment_time: Timestamp) -> Result<()> {
        use rtdb_value::error::Anomaly;
        match step::check_clocks(at.0, self.time.0, moment_time.0, self.moment_time.0) {
            step::Advance::CutRegressed => Err(Anomaly::from_code(
                crate::errors::CUT_REGRESSED, "The census fold lies above the requested cut",
            )),
            step::Advance::MomentRegressed => Err(Anomaly::from_code(
                crate::errors::MOMENT_REGRESSED, "The census fold lies above the requested commit time",
            )),
            step::Advance::Allowed => Ok(()),
        }
    }

    pub fn advance_at(&mut self, at: Timestamp, moment_time: Timestamp) -> Result<()> {
        self.check_advance_at(at, moment_time)?;
        self.moment_time = moment_time;
        self.advance_timeline(at)
    }

    pub fn advance_moment_time(&mut self, moment_time: Timestamp) {
        self.moment_time = Timestamp(step::later(moment_time.0, self.moment_time.0));
    }

    fn advance_timeline(&mut self, at: Timestamp) -> Result<()> {
        if step::regresses(at.0, self.time.0) {
            return Err(rtdb_value::error::Anomaly::from_code(crate::errors::CUT_REGRESSED, "The census fold lies above the requested cut"));
        }
        if !self.due.is_empty() {
            loop {
                let first = self.due.iter().next().copied();
                let Some((_, id)) = first.filter(|&(time, _)| step::change_due(Some(time.0), at.0)) else { break; };
                if !self.rows.contains_key(&id) {
                    return Err(totals_mismatch());
                }
                self.mutate_existing(id, |timeline| {
                    timeline.advance(at)?;
                    Ok(true)
                })?;
            }
        }
        self.time = at;
        Ok(())
    }

    /// Puts a version of the row `id`.
    pub fn put(&mut self, id: RowId, at: Timestamp, valid: Interval, size: RowSize) -> Result<()> {
        self.advance(at)?;
        self.put_version(id, valid, EraseMark { time: at, version: 0, ordinal: 0 }, size)
    }

    fn put_version(&mut self, id: RowId, valid: Interval, mark: EraseMark, size: RowSize) -> Result<()> {
        let contribution = Contribution { size, system_from: mark.time, version: mark.version, ordinal: mark.ordinal };
        let time = self.time;
        if let Some(row) = self.rows.get_mut(&id) {
            let old_current = row.current();
            let old_next = row.next_change();
            row.make_mut().write_version(time, valid, Some(contribution))?;
            let new_current = row.current();
            let new_next = row.next_change();
            return self.finish_in_place(id, old_current, old_next, new_current, new_next);
        }
        let mut next = Row::new(RowTimeline::empty(time));
        next.make_mut().write_version(time, valid, Some(contribution))?;
        self.insert_fresh(id, next)
    }

    pub fn delete(&mut self, id: RowId, at: Timestamp, valid: Interval) -> Result<()> {
        self.advance(at)?;
        self.delete_at(id, at, valid)
    }

    fn delete_at(&mut self, id: RowId, at: Timestamp, valid: Interval) -> Result<()> {
        self.advance_timeline(at)?;
        self.mutate_existing(id, |timeline| {
            timeline.write(at, valid, None)?;
            Ok(true)
        })
    }

    pub fn erase(&mut self, id: RowId) -> Result<()> {
        let Some(row) = self.rows.get(&id) else { return Ok(()); };
        self.aggregate.replace(id.0, row.current(), None)?;
        held::forget(&mut self.rows, &mut self.due, id, |row: &Row| row.next_change());
        Ok(())
    }

    /// Removes only the named contributions, including their future valid-time slices.
    pub fn erase_versions(&mut self, table: Iid, iid: Iid, versions: &[EraseMark]) -> Result<()> {
        let versions: BTreeSet<_> = versions.iter().copied().collect();
        self.mask_row((table, iid), |version| versions.contains(&EraseMark {
            time: version.system_from, version: version.version, ordinal: version.ordinal,
        }))
    }

    fn mask_row(&mut self, id: RowId, covered: impl Fn(Contribution) -> bool) -> Result<()> {
        self.mutate_existing(id, |timeline| Ok(timeline.mask(covered)))
    }

    fn mutate_existing(
        &mut self,
        id: RowId,
        mutate: impl FnOnce(&mut RowTimeline) -> Result<bool>,
    ) -> Result<()> {
        let Some(row) = self.rows.get_mut(&id) else { return Ok(()); };
        let old_current = row.current();
        let old_next = row.next_change();
        let changed = mutate(row.make_mut())?;
        if !changed {
            return Ok(());
        }
        let new_current = row.current();
        let new_next = row.next_change();
        self.finish_in_place(id, old_current, old_next, new_current, new_next)
    }

    fn finish_in_place(
        &mut self,
        id: RowId,
        old_current: Option<RowSize>,
        old_next: Option<Timestamp>,
        new_current: Option<RowSize>,
        new_next: Option<Timestamp>,
    ) -> Result<()> {
        self.aggregate.replace(id.0, old_current, new_current)?;
        let (reschedule, discard) = step::row_updates(
            old_next.map(|time| time.0), new_next.map(|time| time.0), new_current.is_some(),
        );
        if reschedule {
            if let Some(time) = old_next {
                self.due.remove(&(time, id));
            }
            held::schedule(&mut self.due, id, new_next);
        }
        if discard {
            self.rows.remove(&id);
        }
        Ok(())
    }

    fn insert_fresh(&mut self, id: RowId, after: Row) -> Result<()> {
        let counts = after.current();
        self.aggregate.replace(id.0, None, counts)?;
        held::hold(&mut self.rows, &mut self.due, id, after, counts.is_some(), |row: &Row| row.next_change());
        Ok(())
    }


    /// The version row `iid` of the table `table` contributes now: its system time and event ordinal. No content.
    pub fn visible_version(&self, table: Iid, iid: Iid) -> Option<(Timestamp, u64, u64)> {
        self.rows.get(&(table, iid)).and_then(|row| row.contribution()).map(|version| (version.system_from, version.version, version.ordinal))
    }

    pub(crate) fn apply_masks<'a>(
        &mut self, at: Timestamp, keys: &rtdb_keys::lineage::LineageKeys, tables: impl Iterator<Item = &'a TableRef>,
        erasures: &rtdb_fold_core::erasure::LineageErasures,
    ) -> Result<()> {
        self.advance_moment_time(at);
        for table in tables {
            let Some(erased) = erasures.table(table) else { continue; };
            let table_id = super::table_id(keys, table);
            for iid in erased.affected_rows() {
                self.mask_row((table_id, iid), |version| erased.erases(iid, version.system_from, version.version, version.ordinal))?;
            }
        }
        Ok(())
    }

    pub fn aggregate_with_erases<'a>(
        &self, keys: &rtdb_keys::lineage::LineageKeys, tables: impl Iterator<Item = &'a TableRef>,
        erasures: &rtdb_fold_core::erasure::LineageErasures,
    ) -> Result<Aggregate> {
        let mut totals = self.aggregate.clone();
        for table in tables {
            let Some(erased) = erasures.table(table) else { continue; };
            let table_id = super::table_id(keys, table);
            for iid in erased.affected_rows() {
                if let Some(row) = self.rows.get(&(table_id, iid))
                    && let Some(version) = row.contribution()
                    && erased.erases(iid, version.system_from, version.version, version.ordinal)
                {
                    totals.replace(table_id, Some(version.size), None)?;
                }
            }
        }
        Ok(totals)
    }

    pub fn drop_table(&mut self, table: Iid) -> Result<()> {
        if self.rows.range((table, Iid::MIN)..=(table, Iid::MAX)).next().is_none() {
            return Ok(());
        }
        let (before, at_min, rest) = self.rows.clone().split_lookup(&(table, Iid::MIN));
        let (mid, at_max, after) = rest.split_lookup(&(table, Iid::MAX));
        let mut removed = Totals::default();
        for row in at_min.iter().chain(mid.values()).chain(at_max.iter()) {
            if let Some(size) = row.current() {
                removed = removed.plus(size.into())?;
            }
        }
        if census_step::holds_rows(removed.live_keys) {
            self.aggregate.remove_totals(table, removed)?;
        }
        for (id, row) in at_min.into_iter().map(|r| ((table, Iid::MIN), r))
            .chain(mid.into_iter())
            .chain(at_max.into_iter().map(|r| ((table, Iid::MAX), r)))
        {
            if let Some(time) = row.next_change() {
                self.due.remove(&(time, id));
            }
        }
        self.rows = before.union(after);
        Ok(())
    }

    /// Takes out what this fold still counts of an earlier table of each name of `generations`, and says whether it counted
    /// any. An earlier build kept those rows where one commit dropped a table and defined it again. A version of an event that
    /// names no transaction has version zero, which does not tell its table, so it stays.
    pub(crate) fn end_earlier_tables(&mut self, generations: impl IntoIterator<Item = (Iid, u64)>) -> Result<bool> {
        let mut counted = false;
        for (table, generation) in generations {
            let earlier = |row: Contribution| step::earlier_table(row.version, super::predates_generation(generation, Some(row.version)));
            let rows: Vec<Iid> = self.rows.range((table, Iid::MIN)..=(table, Iid::MAX))
                .filter(|(_, row)| row.holds(earlier)).map(|((_, iid), _)| *iid).collect();
            counted = step::counts_any(counted, rows.len());
            for iid in rows { self.mask_row((table, iid), earlier)?; }
        }
        Ok(counted)
    }

    /// Dates this census `at` in commit time, whatever dated the fold that it was counted from.
    pub fn start_at(&mut self, at: Timestamp) { self.moment_time = at; }

    /// Marks this fold, copied from a parent past `cut`, as not yet the child's census. An unwritten child reads its
    /// census at `cut` on demand, and its genesis names the persisted census that replaces this fold before any record
    /// folds over it.
    pub fn defer_boundary(&mut self, cut: rtdb_storage_encoding::coord::TimedCut) {
        self.time = cut.system_time;
        self.deferred_cut = Some(cut);
    }

    /// The cut whose census this fold still owes, if any.
    pub fn deferred_boundary(&self) -> Option<rtdb_storage_encoding::coord::TimedCut> {
        self.deferred_cut
    }

    /// Dates this census of a restored cut by the commit time `at` of the restore, which gives back no time of `before`.
    pub fn succeed(&mut self, before: &Self, at: Timestamp) -> Result<()> {
        if step::regresses(at.0, before.moment_time.0) {
            return Err(rtdb_value::error::Anomaly::from_code(crate::errors::MOMENT_REGRESSED, "The restore marker lies below the predecessor's census moment"));
        }
        self.moment_time = at;
        Ok(())
    }
}
