use std::{borrow::Cow, collections::BTreeSet, ops::Bound::{Excluded, Included, Unbounded}, sync::{Arc, OnceLock}};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::{
    coord::{TimedCut, Version},
    error::{Anomaly, BusyKind, Kind, NotFoundKind, Result},
    id::TableRef,
    index_key::{KeyRange, KeyRanges, KeySpan},
    scope::{ScopeFilter, RowAccess},
    timestamp::Timestamp,
    key_id::KeyId,
};

use rtdb_index::{projection::VersionId, router::CommittedRouter, section::{EraseMask, IndexRead, Section, SectionKey, front::{RangeFront, Reading}}};
use rtdb_typed::{
    model::{Defined, Row, TableName, ValidTime},
    read::{AdapterRow, KeyIndex, OwnerSectionSource, ReadSections, PrimaryWalk, RowUnits, RowWindow, SectionSource, VectorRouting},
};
use rtdb_budget::admission::Admission;

use super::{CarryBook, Event, MemoryDatabase, State, Table, source_step, visible_slices, visible_slices_of};

pub(super) struct MemorySections<'a> {
    pub(super) series_purpose: rtdb_typed::read::series::Purpose,
    database: &'a MemoryDatabase,
    cut: TimedCut,
    scope: &'a ScopeFilter,
    state: &'a State,
    carries: &'a CarryBook,
    erased: &'a BTreeSet<KeyId>,
    section_mask: OnceLock<BTreeSet<VersionId>>,
    #[cfg(test)]
    pub(super) in_steps: Option<InSteps>,
}

/// Fronts as if the index lay in several files, of which each keeps `keys` row keys.
#[cfg(test)]
pub(super) struct InSteps {
    pub(super) keys: usize,
    pub(super) taken: std::sync::atomic::AtomicUsize,
}

impl<'a> MemorySections<'a> {
    pub(super) fn new(
        database: &'a MemoryDatabase, cut: TimedCut, scope: &'a ScopeFilter, state: &'a State, carries: &'a CarryBook,
        erased: &'a BTreeSet<KeyId>,
    ) -> Self {
        Self { series_purpose: rtdb_typed::read::series::Purpose::Record, database, cut, scope, state, carries, erased, section_mask: OnceLock::new(), #[cfg(test)] in_steps: None }
    }

    /// Expiry is stored on the event. A label can depend on a backfill, so
    /// check it on the read shape before charging or copying the surviving slice.
    fn admit_row(
        &self, table: &Table, event: &Event, valid: ValidTime, live_at: Option<Timestamp>, budget: &mut Budget,
    ) -> Result<Option<AdapterRow>> {
        let Some(row) = self.admitted(table, event, live_at) else { return Ok(None); };
        budget.charge(row.held_bytes() as u64)?;
        let mut row = row.into_owned();
        row.valid = valid;
        Ok(Some((row, event.origin(self.database.id))))
    }

    /// The row of `event` as this read may see it, before any copy.
    fn admitted<'e>(&self, table: &Table, event: &'e Event, live_at: Option<Timestamp>) -> Option<Cow<'e, Row>> {
        let raw = event.row()?;
        let live_ok = live_at.is_none_or(|at| raw.live_at(at.0));
        let visibility = table.visibility.as_ref();
        let access = self.scope.for_table(visibility.is_some());
        if !source_step::row_admit_precheck(live_ok, event.erased(self.erased), access == RowAccess::Hidden) {
            return None;
        }
        let row = event.read_row(&table.def).expect("a put has a row");
        access.admits(visibility.and_then(|label| row.scope_label(&label.column))).then_some(row)
    }

    fn has_wholesale_change(&self, name: &TableName, after: u64, latest: u64) -> bool {
        self.database.history.range((Excluded(after), Included(latest)))
            .any(|(_, entry)| entry.changes.get(name).is_some_and(|change| change.wholesale.is_some()))
    }

    fn place_keys_in_ranges(&self, table: &Table, ranges: &[KeyRange], wanted: Option<usize>) -> Result<BTreeSet<Vec<u8>>> {
        let mut entries = BTreeSet::new();
        for range in ranges {
            for (entry, _) in table.place_directory.range::<_, Vec<u8>>(&range.0..)
                .take_while(|(key, _)| KeySpan::of(range).holds(key))
            {
                entries.insert(entry.clone());
                if source_step::place_keys_at_limit(entries.len(), wanted) {
                    return Err(Anomaly::from_code(rtdb_value::errors::ROW_PAGE_UNBOUNDED, "The place family exceeds one primary row window"));
                }
            }
        }
        Ok(entries)
    }

    fn rows_in_range(&self, table: &Table, range: &KeyRange, live_at: Option<Timestamp>, budget: &mut Budget) -> Result<Vec<(VersionId, AdapterRow)>> {
        let mut rows = Vec::new();
        for (_, history) in table.rows.range::<Vec<u8>, _>(&range.0..).take_while(|(key, _)| KeySpan::of(range).holds(key)) {
            for (valid, event) in visible_slices_of(history) {
                if let Some(row) = self.admit_row(table, event, valid, live_at, budget)? {
                    rows.push((event.version, row));
                }
            }
        }
        Ok(rows)
    }
}

pub struct Budget {
    limit: Arc<MemoryBudget>,
    held: Option<MemoryReservation>,
    ceiling: Option<u64>,
}

impl Budget {
    pub fn new(limit: usize) -> Self {
        Self { limit: MemoryBudget::new(limit), held: None, ceiling: None }
    }
}

fn exhausted() -> Anomaly {
    let kind = Kind::Busy(BusyKind::ResourceExhausted);
    Anomaly::from_code(kind.code(), "The typed read exceeds its memory budget")
}

impl Admission for Budget {
    fn admit(&mut self, bytes: u64) -> Result<()> {
        let total = source_step::budget_checked_total(self.charged(), bytes).ok_or_else(exhausted)?;
        match &mut self.held {
            Some(held) => held.cover(total),
            None => {
                let fresh = Arc::try_unwrap(self.limit.reserve(total)?).map_err(|_| exhausted())?;
                self.held = Some(fresh);
                Ok(())
            }
        }
    }

    fn charged(&self) -> u64 { self.held.as_ref().map_or(0, |held| held.bytes() as u64) }

    fn release(&mut self, bytes: u64) {
        if let Some(held) = &mut self.held {
            let keep = source_step::budget_release_keep(held.bytes(), bytes);
            held.settle_to(keep).expect("a reservation shrinks to fewer bytes than it holds");
        }
    }

    fn ceiling(&mut self) -> &mut Option<u64> { &mut self.ceiling }

    fn headroom(&self) -> Option<u64> {
        Some(source_step::budget_headroom(self.limit.available_bytes() as u64, self.ceiling, self.charged()))
    }
}

pub struct HeldSections {
    cut: u64,
    sections: Vec<Section>,
    mask: EraseMask,
}

#[cfg(test)]
impl InSteps {
    /// The files hold the commits in turn, so an assertion and its retraction often lie in two of them.
    fn front(&self, whole: HeldSections, range: &KeyRange, reading: Reading) -> RangeFront<HeldSections> {
        use rtdb_index::section::ScanDirection;

        const FILES: u64 = 3;
        self.taken.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let HeldSections { cut, sections, mask } = whole;
        let mut stop: Option<Vec<u8>> = None;
        let held = (0..FILES).map(|file| {
            let entries = sections.iter().flat_map(Section::entries).filter(|entry| entry.at / 2 % FILES == file).cloned().collect();
            let front = Section::new(entries).front(range, cut, Reading { keys: self.keys, ..reading });
            stop = match (stop.take(), front.stop) {
                (Some(held), Some(next)) => Some(match reading.direction {
                    ScanDirection::Forward => held.min(next),
                    ScanDirection::Reverse => held.max(next),
                }),
                (held, next) => held.or(next),
            };
            front.held
        }).collect();
        RangeFront { held: HeldSections { cut, sections: held, mask }, stop }
    }
}

impl ReadSections for HeldSections {
    fn read(&self) -> IndexRead<'_> { IndexRead::new(&self.sections, self.cut, &self.mask) }
}

impl OwnerSectionSource for MemorySections<'_> {
    type Budget = Budget;
    type Sections = HeldSections;

    async fn owner_sections(&self, key: &SectionKey, range: &KeyRange, budget: &mut Budget) -> Result<HeldSections> {
        self.sections(key, &KeyRanges::from(range), &[], budget).await
    }
}

pub(super) fn select_samples(
    state: &State, query: &rtdb_typed::query::Query, time: Timestamp, access: rtdb_value::scope::RowAccess<'_>,
    label: Option<&str>, erased: &BTreeSet<KeyId>, budget: &mut impl Admission,
    purpose: rtdb_typed::read::series::Purpose,
) -> Result<rtdb_typed::read::series::Selection> {
    use rtdb_typed::read::series;
    series::select(query, |(place, id)| {
        let start = (query.predicate.table.clone(), place.clone(), id.clone());
        let ((table, place, id), live) = state.instant_series.range(start..).next()?;
        (table == &query.predicate.table).then(|| ((place.clone(), id.clone()), live.as_ref()))
    }, time, access, label, |unit| erased.contains(unit), budget, purpose)
}

impl SectionSource for MemorySections<'_> {
    async fn instant_selection(&self, query: &rtdb_typed::query::Query, budget: &mut Budget) -> Result<rtdb_typed::read::series::Selection> {
        let label = self.visibility_column(&query.predicate.table.table_ref());
        select_samples(self.state, query, self.cut.system_time, self.scope.for_table(label.is_some()), label, self.erased, budget, self.series_purpose)
    }

    fn vector_routing(&self) -> VectorRouting { VectorRouting::Exact }

    async fn stage_progress(&self, key: &SectionKey) -> Result<rtdb_typed::read::StageProgress> {
        let table = TableName::new(&key.table.schema, &key.table.table).ok_or_else(|| {
            Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A staged section names an invalid typed table")
        })?;
        let table = self.state.tables.get(&table).ok_or_else(|| rtdb_typed::read::unknown_table(&table))?;
        Ok(rtdb_typed::read::StageProgress { coverage: table.coverage(&key.identity, self.cut.system_time.0, self.erased), failure: None })
    }

    fn generation(&self, table: &TableRef) -> u64 {
        TableName::new(&table.schema, &table.table).and_then(|name| self.state.tables.get(&name)).map_or(0, |table| table.generation)
    }

    async fn admit_empty_range_history(&self, key: &SectionKey, _range: &KeyRange, after: Version) -> Result<()> {
        let earlier = self.database.retained(after.0)?;
        let latest = self.cut.basis.position();
        let name = TableName::new(&key.table.schema, &key.table.table).ok_or_else(||
            Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A hash interval names an invalid typed table"))?;
        let gen_matches = earlier.tables.get(&name).map(|table| table.generation) == Some(key.generation);
        let restored = self.database.restore_history().any(|link| source_step::restore_intervenes(link.cap.0, link.marker.0, after.0, latest));
        let wholesale = self.has_wholesale_change(&name, after.0, latest);
        if !source_step::empty_range_history_admitted(gen_matches, self.erased.is_empty(), restored, wholesale) {
            let kind = Kind::NotFound(NotFoundKind::CutRetired);
            return Err(Anomaly::from_code(kind.code(), "The hash interval has no complete retained definition and erase history"));
        }
        Ok(())
    }

    fn visibility_column(&self, table: &TableRef) -> Option<&str> {
        self.state.tables.get(&TableName::new(&table.schema, &table.table)?)?.visibility.as_ref().map(|label| label.column.as_str())
    }

    fn kept_erased_total(&self, key: &SectionKey, place: &[u8], valid_until: Timestamp) -> Result<rtdb_index::total::KeptTotal> {
        let start = (key.clone(), place.to_vec(), Timestamp::MIN);
        let end = (key.clone(), place.to_vec(), self.cut.system_time);
        rtdb_index::total::kept_total(self.carries.kept_counts.range(start..=end).map(|((_, _, at), rows)| (*at, *rows)), valid_until)
    }

    fn kept_erased_places<'a>(&'a self, key: &'a SectionKey) -> impl Iterator<Item = &'a [u8]> {
        self.carries.kept_counts.range((key.clone(), Vec::new(), Timestamp::MIN)..)
            .take_while(move |((section, _, _), _)| section == key)
            .filter_map(move |((_, place, at), _)| (*at <= self.cut.system_time).then_some(place.as_slice()))
    }

    fn grouped_carries(
        &self, key: &SectionKey, prefix: &[u8], valid_until: Timestamp, width: usize,
    ) -> Result<(rtdb_index::section::WideSummary, Option<Timestamp>)> {
        self.carries.grouped_carries_at(key, prefix, self.cut.system_time, valid_until, width)
    }

    async fn prepare_units(&mut self, _: &BTreeSet<TableRef>) -> Result<()> { Ok(()) }

    async fn expiries(
        &self, table: &TableName, range: &KeyRange, wanted: std::num::NonZeroUsize, budget: &mut Budget,
    ) -> Result<rtdb_typed::read::ExpiryWindow> {
        let corrupt = || Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "An expiry range names no place and instant");
        let (place, from, _) = rtdb_typed::seek::split_expires_key(&range.0).ok_or_else(corrupt)?;
        // The engine orders a table's expiries by instant alone, so another place's entries are passed over here.
        let mut found = self.state.expiries_by_table.get(table).into_iter()
            .flat_map(|expiries| expiries.range((from, Vec::new())..))
            .filter_map(|(expires, key)| {
                let (at, id) = rtdb_value::place::split_key(key)?;
                (at == place.as_slice()).then(|| rtdb_typed::seek::expires_key(at, *expires, id))
            })
            .filter(|key| key >= &range.0)
            .take_while(|key| KeySpan::of(range).holds(key));
        let mut entries = Vec::new();
        for key in found.by_ref().take(wanted.get()) {
            budget.charge(key.len() as u64)?;
            entries.push(key);
        }
        Ok(rtdb_typed::read::ExpiryWindow {
            last: entries.last().cloned(), examined: entries.len(), exhausted: found.next().is_none(), entries,
        })
    }

    async fn keys(&self, index: KeyIndex, table: &TableName, ranges: Vec<KeyRange>, wanted: Option<usize>, budget: &mut Budget) -> Result<Vec<Vec<u8>>> {
        let table = &self.state.tables[table];
        let mut entries = BTreeSet::new();
        match index {
            KeyIndex::Places => { entries = self.place_keys_in_ranges(table, &ranges, wanted)?; }
            KeyIndex::Units => {
                for range in &ranges {
                    entries.extend(table.unit_keys.range(range.0.clone()..)
                        .take_while(|key| KeySpan::of(range).holds(key)).take(wanted.unwrap_or(usize::MAX)).cloned());
                }
            }
        }
        for entry in &entries { budget.charge(entry.len() as u64)?; }
        Ok(entries.into_iter().collect())
    }

    async fn rows(&self, def: &Defined, ranges: Vec<KeyRange>, live_at: Option<Timestamp>, budget: &mut Budget) -> Result<Vec<Vec<(VersionId, AdapterRow)>>> {
        if rtdb_effects::buggify!("typed_memory.source.yield_before_rows", 80_000) {
            rtdb_effects::yield_now().await;
        }
        let table = &self.state.tables[&def.def.table];
        let live_at = Some(live_at.unwrap_or(self.cut.system_time));
        let mut entries = Vec::with_capacity(ranges.len());
        for range in ranges {
            entries.push(self.rows_in_range(table, &range, live_at, budget)?);
        }
        Ok(entries)
    }

    async fn row_units(&self, def: &Defined, ranges: Vec<KeyRange>, budget: &mut Budget) -> Result<Vec<RowUnits>> {
        let table = &self.state.tables[&def.def.table];
        let mut found = Vec::new();
        for range in ranges {
            for (_, history) in table.rows.range::<Vec<u8>, _>(&range.0..).take_while(|(key, _)| KeySpan::of(&range).holds(key)) {
                for (valid, event) in visible_slices_of(history) {
                    let Some(row) = self.admitted(table, event, Some(self.cut.system_time)) else { continue };
                    let units = row.units.iter().fold(0usize, |bytes, unit| bytes.saturating_add(size_of::<Vec<u8>>()).saturating_add(unit.len()));
                    budget.charge(size_of::<RowUnits>().saturating_add(units) as u64)?;
                    found.push(RowUnits { version: event.version, valid, units: row.units.clone() });
                }
            }
        }
        Ok(found)
    }

    async fn primary_rows(
        &self, def: &Defined, walk: &mut PrimaryWalk<'_>, valid: rtdb_typed::filter::ValidSelect, live_at: Option<Timestamp>, budget: &mut Budget,
    ) -> Result<RowWindow> {
        if rtdb_effects::buggify!("typed_memory.source.yield_before_primary_rows", 80_000) {
            rtdb_effects::yield_now().await;
        }
        // A page can read many windows, and the deadline of its read ends it between them.
        rtdb_effects::consume_budget().await;
        let table = &self.state.tables[&def.def.table];
        let restricted = self.scope.for_table(table.visibility.is_some()) != RowAccess::All;
        let mut window = RowWindow::new(walk.limit());
        while let Some((range, _)) = walk.current() {
            let lower = Included(&range.keys.0);
            let upper = if range.keys.1.is_empty() { Unbounded } else { Excluded(&range.keys.1) };
            let mut keys = table.rows.range::<Vec<u8>, _>((lower, upper));
            let ordered = std::iter::from_fn(|| if range.reverse { keys.next_back() } else { keys.next() });
            for (key, history) in ordered {
                if walk.current().is_none() { return Ok(window); }
                if !def.def.valid_time()
                    && let Some(last) = history.last()
                    && last.valid == ValidTime::ALWAYS
                {
                    // A page ends before a key that it may not look at any more. The next one starts there.
                    if let Err(error) = window.admit_history(1, false) {
                        return if walk.end() { Ok(window) } else { Err(error) };
                    }
                    let mut live = false;
                    if let Some(row) = self.admit_row(table, last, last.valid, live_at, budget)? {
                        window.push(last.version, row)?;
                        live = true;
                    }
                    walk.observe(key, live)?;
                    continue;
                }
                // A read charges only the versions the window's closure keeps, however long the row's history.
                let kept = table.window_versions(history, valid);
                if let Err(error) = window.admit_history(kept.len(), def.def.valid_time()) {
                    if walk.end() { return Ok(window); }
                    // Versions that the reader may not see count here, so one that a label restricts reads them all.
                    if !restricted { return Err(error); }
                }
                let held = window.len();
                let mut live = false;
                for (slice, event) in visible_slices(kept.into_iter()) {
                    if let Some(row) = self.admit_row(table, event, slice, live_at, budget)? {
                        if let Err(error) = window.push(event.version, row) {
                            window.truncate(held);
                            return if walk.end_before(key) { Ok(window) } else { Err(error) };
                        }
                        live = true;
                    }
                }
                walk.observe(key, live)?;
            }
            walk.drained(range)?;
        }
        Ok(window)
    }

    /// The state is in memory, so each front is its whole range.
    async fn fronts(&self, key: &SectionKey, ranges: &[KeyRange], reading: Reading, budget: &mut Budget) -> Result<Vec<RangeFront<HeldSections>>> {
        let mut fronts = Vec::with_capacity(ranges.len());
        for range in ranges {
            fronts.push(RangeFront { held: self.sections(key, &KeyRanges::from(range), &[], budget).await?, stop: None });
        }
        #[cfg(not(test))]
        let _ = reading;
        #[cfg(test)]
        if let Some(steps) = &self.in_steps {
            return Ok(ranges.iter().zip(fronts).map(|(range, whole)| steps.front(whole.held, range, reading)).collect());
        }
        Ok(fronts)
    }

    async fn sections(&self, key: &SectionKey, ranges: &KeyRanges, _: &[CommittedRouter], budget: &mut Budget) -> Result<HeldSections> {
        if rtdb_effects::buggify!("typed_memory.source.yield_before_sections", 80_000) {
            rtdb_effects::yield_now().await;
        }
        let sections: Vec<_> = self.state.sections.get(key).map(|section| section.selecting(ranges)).into_iter().collect();
        for section in &sections { budget.charge(section.read_bytes())?; }
        let bypass_cache = rtdb_effects::buggify!("typed_memory.source.bypass_section_mask_cache", 150_000);
        let mask = EraseMask::for_sections(&sections, |version| {
            if !source_step::section_mask_needed(self.erased.is_empty()) {
                return false;
            }
            if bypass_cache {
                self.state.erased_events(self.erased).any(|event| event.version == *version)
            } else {
                self.section_mask.get_or_init(|| {
                    self.state.erased_events(self.erased).map(|event| event.version).collect()
                }).contains(version)
            }
        });
        Ok(HeldSections { cut: self.cut.basis.position(), sections, mask })
    }

    async fn routers(&self, _: &mut Budget) -> Result<Vec<CommittedRouter>> { Ok(Vec::new()) }
}
