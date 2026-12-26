use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;
use std::sync::Arc;

use imbl::{OrdMap, OrdSet};
use rtdb_fold_core::erasure::EraseMark;
use rtdb_format::event::StoredEvent;
use rtdb_value::census::CensusRegister;
use rtdb_history::row_deadline::removal::ShownRow;
use rtdb_value::{error::Result, id::{Iid, TableRef}, time::Interval, timestamp::Timestamp};
use serde::{Deserialize, Serialize};

use super::{Aggregate, Contribution, CountedChange, CountedPut, RowSize, RowTimeline, held, register_mismatch};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[path = "fold_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fold_step;
use fold_step as step;

pub(crate) type RowId = (Iid, Iid);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RowInner {
    bucket: usize,
    counter_slots: Vec<u8>,
    timeline: RowTimeline,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Row(Arc<RowInner>);

impl Row {
    fn new(bucket: usize, counter_slots: Vec<u8>, timeline: RowTimeline) -> Self {
        Self(Arc::new(RowInner { bucket, counter_slots, timeline }))
    }

    fn make_mut(&mut self) -> &mut RowInner {
        Arc::make_mut(&mut self.0)
    }

    fn next_change(&self) -> Option<Timestamp> { self.timeline.next_change() }

    /// Whether both rows hold the same versions in the same group.
    fn same_but_for_moments(&self, other: &Self) -> bool {
        step::same_group(self.bucket, &self.counter_slots, other.bucket, &other.counter_slots)
            && self.timeline.same_versions(&other.timeline)
    }
}

impl Deref for Row {
    type Target = RowInner;
    fn deref(&self) -> &Self::Target { &self.0 }
}

impl Serialize for Row {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Row {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        RowInner::deserialize(deserializer).map(|inner| Self(Arc::new(inner)))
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
    deferred_cut: Option<rtdb_value::coord::TimedCut>,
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
    pub fn empty(register: CensusRegister) -> Self {
        Self { time: Timestamp::MIN, moment_time: Timestamp::MIN, aggregate: Aggregate::empty(register), rows: OrdMap::new(), due: OrdSet::new(), deferred_cut: None }
    }

    pub fn aggregate(&self) -> &Aggregate { &self.aggregate }
    pub fn time(&self) -> Timestamp { self.time }
    pub fn moment_time(&self) -> Timestamp { self.moment_time }

    pub(crate) fn summary(&self) -> CensusSummary {
        CensusSummary { time: self.time, moment_time: self.moment_time, aggregate: self.aggregate.clone() }
    }

    pub(crate) fn rows(&self) -> &OrdMap<RowId, Row> { &self.rows }

    pub(crate) fn install_rows(&mut self, rows: OrdMap<RowId, Row>) -> Result<()> {
        let mut totals = Aggregate::empty(self.aggregate.register().clone());
        let mut due = OrdSet::new();
        for (&id, row) in &rows {
            if !step::slots_ascend(&row.counter_slots) {
                return Err(register_mismatch());
            }
            totals.replace_in(row.bucket, &row.counter_slots, None, row.timeline.contribution(), Timestamp(0))?;
            if step::change_due(row.next_change().map(|time| time.0), self.time.0) { return Err(register_mismatch()); }
            held::schedule(&mut due, id, row.next_change());
        }
        if !totals.same_values(&self.aggregate) { return Err(register_mismatch()); }
        self.rows = rows;
        self.due = due;
        Ok(())
    }

    pub fn apply_event(
        &mut self, table: &TableRef, definition: Option<&crate::meta::BranchTable>, table_id: Iid, at: Timestamp, event: StoredEvent,
    ) -> Result<()> {
        self.advance_timeline(at)?;
        let id = (table_id, event.iid);
        let (valid, version) = (event.valid_time, event.header().version());
        let mark = EraseMark { time: event.system_from, version: version.transaction_version().0, ordinal: version.ordinal() };
        let change = CountedChange::of(self.aggregate.register(), table, definition, event.operation)?;
        self.apply(id, at, valid, mark, change)
    }

    /// Applies at `at` what one event, whose version is `mark`, does to the row `id` over `valid`. `change` was measured under
    /// this census's register.
    pub fn apply(&mut self, id: RowId, at: Timestamp, valid: Interval, mark: EraseMark, change: CountedChange) -> Result<()> {
        self.advance_timeline(at)?;
        match change {
            CountedChange::Put(put) => self.put_version(id, valid, mark, put),
            CountedChange::Delete => self.delete_at(id, at, valid),
            CountedChange::Erase => self.erase(id),
        }
    }

    pub fn update_index_bytes(&mut self, id: RowId, at: Timestamp, segments: &[(Interval, u64)]) -> Result<()> {
        self.advance_timeline(at)?;
        let Some(old) = self.rows.get(&id).cloned() else { return Ok(()); };
        let mut next = old.clone();
        next.make_mut().timeline.reindex(at, segments)?;
        self.replace(id, Some(&old), next, self.moment_time)
    }

    pub fn advance(&mut self, at: Timestamp) -> Result<()> {
        self.advance_at(at, Timestamp(step::later(at.0, self.moment_time.0)))
    }

    pub fn advance_at(&mut self, at: Timestamp, moment_time: Timestamp) -> Result<()> {
        if step::regresses(at.0, self.time.0) {
            return Err(rtdb_value::error::Anomaly::from_code(crate::errors::CUT_REGRESSED, "The census fold lies above the requested cut"));
        }
        if step::regresses(moment_time.0, self.moment_time.0) {
            return Err(rtdb_value::error::Anomaly::from_code(crate::errors::MOMENT_REGRESSED, "The census fold lies above the requested commit time"));
        }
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
            let moment_time = self.moment_time;
            loop {
                let first = self.due.iter().next().copied();
                let Some((_, id)) = first.filter(|&(time, _)| step::change_due(Some(time.0), at.0)) else { break; };
                let row = self.rows.get(&id).cloned().ok_or_else(register_mismatch)?;
                let mut next = row.clone();
                next.make_mut().timeline.advance(at)?;
                self.replace(id, Some(&row), next, moment_time)?;
            }
        }
        self.time = at;
        Ok(())
    }

    /// Puts a version of the row of `table` at storage key `key`.
    pub fn put(&mut self, id: RowId, table: &TableRef, key: &[u8], at: Timestamp, valid: Interval, size: RowSize) -> Result<()> {
        self.advance(at)?;
        let put = CountedPut::in_group(self.aggregate.register().bucket(table, key), size);
        self.put_version(id, valid, EraseMark { time: at, version: 0, ordinal: 0 }, put)
    }

    fn put_version(&mut self, id: RowId, valid: Interval, mark: EraseMark, put: CountedPut) -> Result<()> {
        let CountedPut { bucket, counter_slots, counter, size } = put;
        let contribution = Contribution { size, counter, system_from: mark.time, version: mark.version, ordinal: mark.ordinal };
        let old = self.rows.get(&id).cloned();
        let held_group = old.as_ref().map(|row| step::same_group(row.bucket, &row.counter_slots, bucket, &counter_slots));
        if !step::admits_put(held_group) { return Err(register_mismatch()); }
        let mut next = match &old {
            Some(row) => row.clone(),
            None => Row::new(bucket, counter_slots, RowTimeline::empty(self.time)),
        };
        next.make_mut().timeline.write_version(self.time, valid, Some(contribution))?;
        self.replace(id, old.as_ref(), next, self.moment_time)
    }

    pub fn delete(&mut self, id: RowId, at: Timestamp, valid: Interval) -> Result<()> {
        self.advance(at)?;
        self.delete_at(id, at, valid)
    }

    fn delete_at(&mut self, id: RowId, at: Timestamp, valid: Interval) -> Result<()> {
        self.advance_timeline(at)?;
        let Some(old) = self.rows.get(&id).cloned() else { return Ok(()); };
        let mut next = old.clone();
        next.make_mut().timeline.write(at, valid, None)?;
        self.replace(id, Some(&old), next, self.moment_time)
    }

    pub fn erase(&mut self, id: RowId) -> Result<()> {
        let Some(row) = self.rows.get(&id) else { return Ok(()); };
        self.aggregate.replace_in(row.bucket, &row.counter_slots, row.timeline.contribution(), None, self.moment_time)?;
        held::forget(&mut self.rows, &mut self.due, id, Row::next_change);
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
        let Some(old) = self.rows.get(&id).cloned() else { return Ok(()); };
        let mut next = old.clone();
        if next.make_mut().timeline.mask(covered) {
            self.replace(id, Some(&old), next, self.moment_time)?;
        }
        Ok(())
    }

    /// Whether the masks end the row's deadlines: they take the version that this head shows of it ([`ShownRow::keeps_deadlines`]).
    pub(crate) fn removes_visible_row(&self, id: RowId, masks: &rtdb_fold_core::erasure::ErasedIids) -> bool {
        let taken = self.rows.get(&id).and_then(|row| row.timeline.contribution())
            .map(|version| masks.erases(id.1, version.system_from, version.version, version.ordinal));
        !ShownRow::of_version(taken).keeps_deadlines()
    }

    /// The version row `iid` of the table `table` contributes now: its system time and event ordinal. No content.
    pub fn visible_version(&self, table: Iid, iid: Iid) -> Option<(Timestamp, u64, u64)> {
        self.rows.get(&(table, iid)).and_then(|row| row.timeline.contribution()).map(|version| (version.system_from, version.version, version.ordinal))
    }

    /// The rows of the table `table` that contribute now and are counted at `bucket` of the register
    /// ([`CensusRegister::bucket`]), each by its iid with its version as [`Self::visible_version`] gives it. No content.
    pub fn visible_rows_in(&self, table: Iid, bucket: usize) -> impl Iterator<Item = (Iid, (Timestamp, u64, u64))> + '_ {
        self.rows.range((table, Iid::MIN)..).take_while(move |((owner, _), _)| *owner == table)
            .filter(move |(_, row)| row.bucket == bucket)
            .filter_map(|((_, iid), row)| {
                row.timeline.contribution().map(|version| (*iid, (version.system_from, version.version, version.ordinal)))
            })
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
                    && let Some(version) = row.timeline.contribution()
                    && erased.erases(iid, version.system_from, version.version, version.ordinal)
                {
                    totals.replace_in(row.bucket, &row.counter_slots, Some(version), None, self.moment_time)?;
                }
            }
        }
        Ok(totals)
    }

    pub fn drop_table(&mut self, table: Iid) -> Result<()> {
        loop {
            let first = self.rows.range((table, Iid::MIN)..=(table, Iid::MAX)).next().map(|(&id, _)| id);
            let Some(id) = first else { break; };
            self.erase(id)?;
        }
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
                .filter(|(_, row)| row.timeline.holds(earlier)).map(|((_, iid), _)| *iid).collect();
            counted = step::counts_any(counted, rows.len());
            for iid in rows { self.mask_row((table, iid), earlier)?; }
        }
        Ok(counted)
    }

    /// Whether both folds are equal but for the moments that a row of one of `tables` can have changed: those of the groups and
    /// counters of these tables and of the ungrouped rows. `tables` gives the census id of each.
    pub(crate) fn same_but_for_moments_of(&self, other: &Self, tables: &BTreeMap<&TableRef, Iid>) -> bool {
        let ids: BTreeSet<_> = tables.values().copied().collect();
        step::same_heads(
            (self.time.0, other.time.0), (self.moment_time.0, other.moment_time.0), (self.rows.len(), other.rows.len()),
        ) && self.aggregate.same_but_for_moments_of(&other.aggregate, |table| tables.contains_key(table))
            && self.rows.iter().zip(&other.rows).all(|((id, row), (other_id, other))| {
                id == other_id && (row == other || ids.contains(&id.0) && row.same_but_for_moments(other))
            })
    }

    pub fn start_moments(&mut self, at: Timestamp) {
        self.aggregate.reset_moments(at);
        self.moment_time = at;
    }

    /// Marks this fold, copied from a parent past `cut`, as not yet the child's census. An unwritten child reads its
    /// census at `cut` on demand, and its genesis names the persisted census that replaces this fold before any record
    /// folds over it.
    pub fn defer_boundary(&mut self, cut: rtdb_value::coord::TimedCut) {
        self.time = cut.system_time;
        self.deferred_cut = Some(cut);
    }

    /// The cut whose census this fold still owes, if any.
    pub fn deferred_boundary(&self) -> Option<rtdb_value::coord::TimedCut> {
        self.deferred_cut
    }

    pub fn restore_moments(&mut self, before: &Self, at: Timestamp) -> Result<()> {
        if step::regresses(at.0, before.moment_time.0) {
            return Err(rtdb_value::error::Anomaly::from_code(crate::errors::MOMENT_REGRESSED, "The restore marker lies below the predecessor's census moment"));
        }
        if self.aggregate.register() != before.aggregate.register() {
            return Err(register_mismatch());
        }
        self.moment_time = at;
        let mut aggregate = before.aggregate.clone();
        aggregate.transition_to(&self.aggregate, at);
        self.aggregate = aggregate;
        Ok(())
    }

    fn replace(&mut self, id: RowId, before: Option<&Row>, after: Row, at: Timestamp) -> Result<()> {
        let counted = before.and_then(|row| row.timeline.contribution());
        let counts = after.timeline.contribution().is_some();
        self.aggregate.replace_in(after.bucket, &after.counter_slots, counted, after.timeline.contribution(), at)?;
        held::hold(&mut self.rows, &mut self.due, id, after, counts, Row::next_change);
        Ok(())
    }
}
