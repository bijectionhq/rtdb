use super::*;
use crate::live::boundary::{AdvanceError, BatchClock};
use crate::live::install;
use crate::index::section_status;

fn invalid_order(error: AdvanceError) -> Anomaly {
    invalid(match error {
        AdvanceError::StalePredecessor => "Staged transaction no longer follows this live index",
        AdvanceError::BeforeLog => "A live batch has a negative position",
    })
}

/// The rows above the last absorbed flush cut, in segments: each sealed segment ends at the cut that sealed it, and the
/// active segment takes every later apply. A flush cut freezes one segment and absorbs it once its files are published.
#[derive(Clone, Debug)]
pub struct LiveIndex {
    clock: BatchClock,
    pub(super) sealed: imbl::Vector<LiveSegment>,
    pub(super) active: LiveSegment,
    pub(super) last_writes: Arc<BTreeMap<TableRef, TransactionKey>>,
    pub(super) batches: imbl::OrdMap<u64, LiveBatch>,
    pub(super) batch_times: imbl::OrdMap<u64, Timestamp>,
    pub(super) config: TrieConfig,
    history: Arc<parking_lot::Mutex<BatchHistory>>,
    pub(crate) point_routes: Arc<crate::persisted::point_routes::PointRoutes>,
}

/// Raw stream-local batch predecessors for a single flushed prefix.
/// A row proves only [position, through]. Eviction must never join adjacent ranges.
/// Clones share that prefix until absorption creates a new generation.
#[derive(Clone, Debug, Default)]
struct BatchHistory {
    ranges: imbl::OrdMap<u64, (u64, Option<Timestamp>)>,
    insertion_order: imbl::Vector<u64>,
    crossing: Option<Version>,
}

impl BatchHistory {
    const LIMIT: usize = 256;

    fn remember(&mut self, through: u64, row: Option<(u64, Timestamp)>) {
        let start = row.map_or(through, |(at, _)| at);
        if let Some((end, _)) = self.ranges.get_mut(&start) {
            *end = (*end).max(through);
            return;
        }
        // Even a flush larger than the index leaves the previous crossing and
        // its left neighbour resident. At most two disjoint ranges qualify.
        while self.ranges.len() == Self::LIMIT && let Some(oldest) = self.insertion_order.pop_front() {
            let Some(&(end, _)) = self.ranges.get(&oldest) else { continue };
            if self.crossing.is_some_and(|at| oldest <= at.0 && end >= at.0.saturating_sub(1)) {
                self.insertion_order.push_back(oldest);
            } else {
                self.ranges.remove(&oldest);
            }
        }
        self.insertion_order.push_back(start);
        self.ranges.insert(start, (through, row.map(|(_, time)| time)));
    }

    fn lookup(&self, at: u64) -> Option<Option<(u64, Timestamp)>> {
        let (&start, &(end, time)) = self.ranges.range(..=at).next_back()?;
        (at <= end).then(|| time.map(|time| (start, time)))
    }
}

/// One unflushed batch's `rtdb$batches` row: its system time and the labels of the rows it wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveBatch {
    pub t: Timestamp,
    pub labels: Vec<Vec<u8>>,
}

#[derive(Clone, Debug, Default)]
pub(super) struct LiveSegment {
    /// The first and last transactions applied to this segment.
    pub(super) span: Option<(TransactionKey, TransactionKey)>,
    pub(super) rows: u64,
    pub(super) tables: imbl::OrdMap<TableRef, Arc<LiveTable>>,
    pub(super) last_rows_at: imbl::OrdMap<TableRef, u64>,
    pub(super) sections: imbl::OrdMap<rtdb_index::section::SectionKey, LiveSection>,
}

#[derive(Clone, Debug)]
pub(super) struct LiveSection {
    pub(super) entries: crate::index::HeadSection,
    /// Every write of this table in the generation was indexed in this segment.
    pub(super) complete: bool,
}

impl LiveSegment {
    /// The positions of the first and the last transaction in this segment.
    fn positions(&self) -> Option<(u64, u64)> {
        self.span.map(|(first, last)| (first.version().unwrap_or_default().0, last.version().unwrap_or_default().0))
    }

    pub(super) fn meets_generation(&self, key: &rtdb_index::section::SectionKey) -> bool {
        self.last_rows_at.get(&key.table).is_some_and(|last| *last >= key.generation)
    }

    pub(super) fn complete_section(&self, key: &rtdb_index::section::SectionKey) -> Option<&crate::index::HeadSection> {
        self.sections.get(key).filter(|section| section.complete).map(|section| &section.entries)
    }

    pub(super) fn covers(&self, key: &rtdb_index::section::SectionKey) -> bool {
        section_status::segment_covers(self.last_rows_at.get(&key.table).copied(), self.complete_section(key).is_some(), key.generation)
    }

    /// Whether `key`'s section is complete once this segment takes a write of its table at `position`.
    fn marked(&self, key: &rtdb_index::section::SectionKey, indexed: bool, position: u64) -> bool {
        section_status::marked(
            self.last_rows_at.get(&key.table).copied(), self.complete_section(key).is_some(), indexed, position, key.generation,
        )
    }

    /// This segment followed by `newer`, as one segment: the rows, sections and spans of both, in apply order. A merged
    /// section is complete only where each segment covers its generation.
    pub(super) fn merged(&self, newer: &LiveSegment) -> Result<LiveSegment> {
        let mut merged = self.clone();
        merged.span = match (self.span, newer.span) {
            (Some((first, _)), Some((_, last))) => Some((first, last)),
            (span, None) | (None, span) => span,
        };
        merged.rows = self.rows.checked_add(newer.rows).ok_or_else(|| invalid("Live row count overflow"))?;
        for (table, rows) in &newer.tables {
            let rows = match self.tables.get(table) {
                Some(older) => Arc::new(older.merged_with(rows)?),
                None => Arc::clone(rows),
            };
            merged.tables.insert(table.clone(), rows);
        }
        for (table, at) in &newer.last_rows_at {
            merged.last_rows_at.insert(table.clone(), *at);
        }
        let keys: std::collections::BTreeSet<_> = self.sections.keys().chain(newer.sections.keys()).cloned().collect();
        for key in keys {
            let entries = match (self.sections.get(&key), newer.sections.get(&key)) {
                (Some(older), Some(newer)) => older.entries.applied(&newer.entries.entries().cloned().collect::<Vec<_>>()),
                (Some(only), None) | (None, Some(only)) => only.entries.clone(),
                (None, None) => continue,
            };
            merged.sections.insert(key.clone(), LiveSection { entries, complete: self.covers(&key) && newer.covers(&key) });
        }
        Ok(merged)
    }

    pub(super) fn retained_bytes(&self) -> u64 {
        self.tables.values().fold(0u64, |bytes, table| {
            bytes.saturating_add(table.relation.retained_bytes())
                .saturating_add(table.binary_keys.as_ref().map_or(0, |keys| keys.bytes))
        })
    }
}

/// The rows of one live segment, frozen for a flush cut that writes them as level-0 files.
#[derive(Clone, Debug)]
pub struct FrozenLive {
    pub(super) flushed: Option<TransactionKey>,
    pub(super) hi: TransactionKey,
    /// The first transaction of the frozen segment, at or below every frozen row.
    pub(super) oldest: Option<Version>,
    pub(super) tables: imbl::OrdMap<TableRef, Arc<LiveTable>>,
    pub(super) sections: imbl::OrdMap<rtdb_index::section::SectionKey, crate::index::HeadSection>,
    pub(super) batches: BTreeMap<u64, LiveBatch>,
}

impl FrozenLive {
    /// The head sections of `table`'s indexes, each written beside the file the flush publishes for the table.
    pub fn sections<'a>(&'a self, table: &'a TableRef) -> impl Iterator<Item = (&'a rtdb_index::section::SectionKey, &'a crate::index::HeadSection)> + 'a {
        self.sections.iter().filter(move |(key, _)| key.table == *table)
    }

    pub fn hi(&self) -> TransactionKey { self.hi }
    /// A version at or below every frozen row, `None` where the cut froze no segment.
    pub fn oldest(&self) -> Option<Version> { self.oldest }
    /// The cut the frozen rows sit above.
    pub fn flushed(&self) -> Option<TransactionKey> { self.flushed }
    pub fn tables(&self) -> impl Iterator<Item = (&TableRef, &Arc<LiveTable>)> { self.tables.iter() }
    /// Every frozen batch: the `rtdb$batches` rows the flush writes.
    pub fn batches(&self) -> &BTreeMap<u64, LiveBatch> { &self.batches }
    pub fn is_empty(&self) -> bool { self.tables.is_empty() }

    /// These rows with every version `erased` hides masked, so that a flush cut writes none of them into an object.
    pub fn masking_erased(&self, erased: &rtdb_fold_core::erasure::LineageErasures, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let mut tables = self.tables.clone();
        let mut tombstones: BTreeMap<TableRef, BTreeSet<VersionId>> = BTreeMap::new();
        for (table, live) in &self.tables {
            if erased.table(table).is_none()
                && unit_mask_columns(erased, table).iter().all(|&column| !live.column_types.contains_key(column))
                && !(erased.has_closed_units() && live.carries_delete_units())
            {
                continue;
            }
            if let Some((rebuilt, versions)) = live.masking_erased(erased, memory)? {
                tables.insert(table.clone(), Arc::new(rebuilt));
                tombstones.insert(table.clone(), versions);
            }
        }
        let routers = crate::erasure::masked_router_sections(erased);
        let sections = self.sections.iter().filter(|(key, _)| !routers.contains(&key.identity))
            .map(|(key, head)| {
                let local = tombstones.get(&key.table);
                let masked = head.masking(|version| {
                    crate::erasure::hidden(erased, &key.table, version) || local.is_some_and(|versions| versions.contains(version))
                });
                (key.clone(), masked)
            }).collect();
        Ok(Self { tables, sections, ..self.clone() })
    }

    /// These rows with every version their own erases hide masked: each erase event hides its iid's non-erase versions
    /// ordered at or below it, as a lineage erase does. A writer with no erase ledger, the classic engine's, masks its
    /// flush with these alone.
    #[cfg(any(test, feature = "test-support"))]
    pub fn masking_own_erases(&self, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let mut erased = rtdb_fold_core::erasure::LineageErasures::default();
        for (table, live) in &self.tables {
            for (iid, mark) in live.erases()? {
                erased.erase_through(table, iid, mark);
            }
        }
        if erased.is_empty() { return Ok(self.clone()); }
        self.masking_erased(&erased, memory)
    }
}

impl LiveIndex {
    /// An empty live index above `flushed`, the cut whose rows the catalog already holds.
    pub fn new(flushed: Option<TransactionKey>, config: TrieConfig) -> Self {
        Self { clock: crate::live::boundary::opened(flushed), sealed: imbl::Vector::new(), active: LiveSegment::default(),
            last_writes: Arc::default(), batches: imbl::OrdMap::new(), batch_times: imbl::OrdMap::new(), config, history: Arc::default(), point_routes: Arc::default() }
    }
    pub fn flushed(&self) -> Option<TransactionKey> { self.clock.flushed() }
    pub fn latest_completed_tx(&self) -> Option<TransactionKey> { self.clock.latest() }

    /// The same selection supplies the writer's cut and checks the replayed section.
    pub fn boundary(&self) -> crate::live::Boundary {
        self.clock.select()
    }

    pub fn row_count(&self) -> u64 {
        self.segments().fold(0u64, |rows, segment| rows.saturating_add(segment.rows))
    }
    pub fn live_batch_bytes(&self) -> u64 {
        self.segments().fold(0u64, |bytes, segment| bytes.saturating_add(segment.retained_bytes()))
    }
    /// The active segment's tables: everything applied since the last seal.
    pub fn tables(&self) -> &imbl::OrdMap<TableRef, Arc<LiveTable>> { &self.active.tables }
    /// Every segment of `table`, newest first.
    pub fn table_segments<'a>(&'a self, table: &'a TableRef) -> impl Iterator<Item = &'a Arc<LiveTable>> + 'a {
        std::iter::once(&self.active).chain(self.sealed.iter().rev()).filter_map(move |segment| segment.tables.get(table))
    }
    /// The head section of `key`'s index in each live segment that holds one, oldest first.
    /// Entries remain available to historical reads after maintenance of their projection stops.
    pub fn head_sections<'a>(&'a self, key: &'a rtdb_index::section::SectionKey) -> impl Iterator<Item = &'a crate::index::HeadSection> + 'a {
        self.segments().filter_map(move |segment| segment.sections.get(key).map(|section| &section.entries))
    }

    /// The evidence a segment can serve for a section read at the requested position.
    pub(crate) fn sections_at<'a>(
        &'a self, key: &'a rtdb_index::section::SectionKey, cut: u64,
    ) -> impl Iterator<Item = crate::live::LiveSectionRead<'a>> + 'a {
        self.section_sources_at(key, cut).filter_map(move |segment| {
            if let Some(section) = segment.complete_section(key) {
                return Some(crate::live::LiveSectionRead::Held(section));
            }
            segment.tables.get(&key.table).map(|rows| crate::live::LiveSectionRead::Missing(rows))
        })
    }

    /// How many live segments the cut at log position `cut` reads carry the head section of `key`'s index, and how many
    /// lack it: a segment counts when it holds rows of the index's table, begins at or below `cut` and wrote rows of the table at or above
    /// the index's generation (an older one holds none of its entries). Unflushed rows are evidence only through a
    /// complete head section; a segment's row count is not.
    pub fn section_coverage(&self, key: &rtdb_index::section::SectionKey, cut: u64) -> (u64, u64) {
        let (mut held, mut missing) = (0u64, 0u64);
        for segment in self.section_sources_at(key, cut) {
            if segment.complete_section(key).is_some() { held += 1 } else { missing += 1 }
        }
        (held, missing)
    }

    pub(super) fn section_sources_at<'a>(
        &'a self, key: &'a rtdb_index::section::SectionKey, cut: u64,
    ) -> impl Iterator<Item = &'a LiveSegment> + 'a {
        self.segments().filter(move |segment| {
            segment.span.is_some_and(|(first, _)| u64::try_from(first.tx_id.0).unwrap_or(0) <= cut)
                && segment.meets_generation(key)
        })
    }

    /// Every table with live rows, once each.
    pub fn table_names(&self) -> impl Iterator<Item = &TableRef> {
        let mut seen = std::collections::BTreeSet::new();
        self.segments().flat_map(|segment| segment.tables.keys()).filter(move |table| seen.insert(*table))
    }

    pub(super) fn segments(&self) -> impl Iterator<Item = &LiveSegment> { self.sealed.iter().chain(std::iter::once(&self.active)) }

    /// The live rows of `table` a publication with tail `(lo, hi]` moves into its file: those of every segment the
    /// tail spans, which a flush cut froze, so writer and follower find the same ones.
    pub fn tail_tables(&self, table: &TableRef, lo: rtdb_value::position::TxId, hi: rtdb_value::position::TxId) -> Vec<Arc<LiveTable>> {
        self.segments().filter(|segment| segment.span.is_some_and(|(first, last)| first.tx_id > lo && last.tx_id <= hi))
            .filter_map(|segment| segment.tables.get(table).cloned())
            .filter(|table| table.row_count() > 0)
            .collect()
    }

    /// Every table with live rows, with the first version of the oldest segment that holds one. A cut ends a segment, so
    /// a table has a row at or below a cut exactly when this version is.
    pub fn oldest_rows(&self) -> BTreeMap<TableRef, Version> {
        let mut oldest: BTreeMap<TableRef, Version> = BTreeMap::new();
        for segment in self.segments() {
            let Some((first, _)) = segment.span else { continue; };
            let first = first.version().unwrap_or_default();
            for (table, _) in segment.tables.iter().filter(|(_, table)| table.row_count() > 0) {
                oldest.entry(table.clone()).and_modify(|at| *at = (*at).min(first)).or_insert(first);
            }
        }
        oldest
    }

    /// Declarations in absorbed segments that carry no rows for the table.
    pub(crate) fn schema_only_through(&self, through: rtdb_value::position::TxId)
        -> impl Iterator<Item = (&TableRef, &StructFields<LogicalType>)> {
        self.segments()
            .filter(move |segment| segment.span.is_some_and(|(_, last)| last.tx_id <= through))
            .flat_map(|segment| &segment.tables)
            .filter(|(_, table)| table.row_count() == 0 && !table.declared_columns().is_empty())
            .map(|(table, live)| (table, live.declared_columns()))
    }

    /// This index with every row of `writes` in its active tables, in apply order, and no other row
    /// ([`install::install`]). Every way to add rows to a live index comes through here. `pack` lets a table join its
    /// neighbouring batches.
    fn with_writes(&self, writes: &[&StagedWrite], pack: bool) -> Result<Self> {
        let mut next = self.clone();
        install::install(
            &mut next.active.tables, writes,
            |&staged| staged.tables.iter().map(|(table, write)| (table, (write, staged.tx_key().system_time))).collect(),
            |a, b| a == b,
            |held, table, writes| match held {
                Some(existing) => existing.append_group(writes, pack),
                None => LiveTable::new((*table).clone(), self.config).append_group(writes, pack),
            }.map(Arc::new),
        )?;
        Ok(next)
    }

    pub fn apply(&self, staged: &StagedWrite) -> Result<Self> {
        let (clock, Version(at)) = self.clock.advance(staged.order).map_err(invalid_order)?;
        let mut next = self.with_writes(&[staged], true)?;
        let system_time = staged.tx_key().system_time;
        let last_writes = Arc::make_mut(&mut next.last_writes);
        for (table, write) in &staged.tables {
            last_writes.insert(table.clone(), staged.tx_key());
            if write.row_count() > 0 {
                next.active.last_rows_at.insert(table.clone(), at);
            }
        }
        for (key, section) in self.active.sections.iter().filter(|(key, section)| {
            section.complete
                && staged.tables.get(&key.table).is_some_and(|write| write.row_count() > 0)
                && !staged.index.contains_key(*key)
                && !self.active.marked(key, false, at)
        }) {
            next.active.sections.insert(key.clone(), LiveSection { entries: section.entries.clone(), complete: false });
        }
        for (key, delta) in &staged.index {
            let entries = self.active.sections.get(key).map(|section| section.entries.clone()).unwrap_or_default();
            let complete = self.active.marked(key, true, at);
            next.active.sections.insert(key.clone(), LiveSection { entries: entries.applied(delta), complete });
        }
        next.active.rows = next.active.rows.checked_add(staged.row_count()?).ok_or_else(|| invalid("Live row count overflow"))?;
        next.active.span = Some((self.active.span.map_or(staged.tx_key(), |(first, _)| first), staged.tx_key()));
        next.batches.insert(at, LiveBatch { t: system_time, labels: staged.labels.clone() });
        next.batch_times.insert(at, system_time);
        next.clock = clock;
        Ok(next)
    }

    /// Applies a contiguous sequence of staged writes in one structural update:
    /// one clone of the live index, one bulk table append and trie insertion per touched table,
    /// and one batched delta update per touched index section.
    pub fn apply_group(&self, staged_writes: &[&StagedWrite]) -> Result<Self> {
        let (Some(&first), Some(&last)) = (staged_writes.first(), staged_writes.last()) else {
            return Ok(self.clone());
        };
        if staged_writes.len() == 1 {
            return self.apply(first);
        }
        let (clock, positions) = self.clock.group(staged_writes, |staged| staged.order).map_err(invalid_order)?;
        let mut next = self.with_writes(staged_writes, false)?;
        let mut latest_write: BTreeMap<&TableRef, TransactionKey> = BTreeMap::new();
        let mut latest_row_at: BTreeMap<&TableRef, u64> = BTreeMap::new();
        let mut added_rows = 0u64;
        for (&staged, &at) in staged_writes.iter().zip(&positions) {
            for (table, write) in &staged.tables {
                latest_write.insert(table, staged.tx_key());
                if write.row_count() > 0 {
                    latest_row_at.insert(table, at);
                }
            }
            added_rows = added_rows.checked_add(staged.row_count()?).ok_or_else(|| invalid("Live row count overflow"))?;
        }
        let last_writes = Arc::make_mut(&mut next.last_writes);
        for (table, tx_key) in latest_write {
            last_writes.insert(table.clone(), tx_key);
        }
        // Track section coverage and accumulate per-section deltas across the group in exact apply order.
        let mut section_complete: BTreeMap<rtdb_index::section::SectionKey, bool> = BTreeMap::new();
        let mut section_deltas: BTreeMap<rtdb_index::section::SectionKey, Vec<rtdb_index::section::SignedEntry>> = BTreeMap::new();
        let has_existing_sections = !self.active.sections.is_empty();
        let has_index_deltas = staged_writes.iter().any(|staged| !staged.index.is_empty());
        if has_existing_sections || has_index_deltas {
            let mut running_last_rows_at = self.active.last_rows_at.clone();
            for (&staged, &at) in staged_writes.iter().zip(&positions) {
                if has_existing_sections || !section_complete.is_empty() {
                    for (key, section) in self.active.sections.iter() {
                        let is_complete = section_complete.get(key).copied().unwrap_or(section.complete);
                        if is_complete
                            && staged.tables.get(&key.table).is_some_and(|write| write.row_count() > 0)
                            && !staged.index.contains_key(key)
                            && !section_status::marked(running_last_rows_at.get(&key.table).copied(), is_complete, false, at, key.generation)
                        {
                            section_complete.insert(key.clone(), false);
                        }
                    }
                    for (key, complete) in section_complete.iter_mut() {
                        if *complete
                            && staged.tables.get(&key.table).is_some_and(|write| write.row_count() > 0)
                            && !staged.index.contains_key(key)
                            && !section_status::marked(running_last_rows_at.get(&key.table).copied(), *complete, false, at, key.generation)
                        {
                            *complete = false;
                        }
                    }
                }
                for (key, delta) in &staged.index {
                    let held = section_complete.get(key).copied()
                        .unwrap_or_else(|| self.active.complete_section(key).is_some());
                    let complete = section_status::marked(
                        running_last_rows_at.get(&key.table).copied(), held, true, at, key.generation,
                    );
                    section_complete.insert(key.clone(), complete);
                    section_deltas.entry(key.clone()).or_default().extend(delta.iter().cloned());
                }
                for (table, write) in &staged.tables {
                    if write.row_count() > 0 {
                        running_last_rows_at.insert(table.clone(), at);
                    }
                }
            }
        }
        for (table, at) in latest_row_at {
            next.active.last_rows_at.insert(table.clone(), at);
        }
        for (key, complete) in section_complete {
            let existing = self.active.sections.get(&key).map(|section| section.entries.clone()).unwrap_or_default();
            let entries = match section_deltas.remove(&key) {
                Some(delta) => existing.applied(&delta),
                None => existing,
            };
            next.active.sections.insert(key, LiveSection { entries, complete });
        }
        next.active.rows = next.active.rows.checked_add(added_rows).ok_or_else(|| invalid("Live row count overflow"))?;
        next.active.span = Some((self.active.span.map_or(first.tx_key(), |(first, _)| first), last.tx_key()));
        for (&staged, &at) in staged_writes.iter().zip(&positions) {
            let system_time = staged.tx_key().system_time;
            next.batches.insert(at, LiveBatch { t: system_time, labels: staged.labels.clone() });
            next.batch_times.insert(at, system_time);
        }
        next.clock = clock;
        Ok(next)
    }


    /// Seals the active segment at the head, so later applies start a new one and a cut at the head can be frozen while
    /// they continue.
    pub fn seal(&self) -> Self {
        if self.active.span.is_none() { return self.clone(); }
        let mut next = self.clone();
        next.sealed.push_back(std::mem::take(&mut next.active));
        next
    }

    /// Seals the active segment and merges every live segment into one, so that a boundary cut freezes every row not yet
    /// in files at once, those of an unpublished cut it supersedes included.
    pub fn seal_merged(&self) -> Result<Self> {
        let mut segments = self.segments().filter(|segment| segment.span.is_some());
        let Some(first) = segments.next() else { return Ok(self.clone()) };
        let merged = segments.try_fold(first.clone(), |merged, newer| merged.merged(newer))?;
        let mut next = self.clone();
        next.sealed = imbl::vector![merged];
        next.active = LiveSegment::default();
        Ok(next)
    }

    /// The live index split at `hi`: rows at or below `hi` are frozen for a flush cut.
    /// `hi` must end a segment, and the rows at or below it must lie in one segment: absorb an earlier cut first.
    pub fn freeze(&self, hi: TransactionKey) -> Result<FrozenLive> {
        let mut frozen = None;
        for segment in self.segments() {
            let Some((first, last)) = segment.span else { continue; };
            if first.tx_id > hi.tx_id { continue; }
            if last.tx_id > hi.tx_id { return Err(invalid("A flush cut must end a live segment")); }
            if frozen.replace(segment).is_some() { return Err(invalid("An earlier flush cut has not been absorbed")); }
        }
        if self.latest_completed_tx().is_none_or(|head| head.tx_id < hi.tx_id) {
            return Err(invalid("A flush cut cannot lie above the live head"));
        }
        let batches = self.batches.range(..=position(hi)?).map(|(position, batch)| (*position, batch.clone())).collect();
        Ok(FrozenLive {
            flushed: self.flushed(), hi,
            oldest: frozen.and_then(|segment| segment.span).map(|(first, _)| first.version().unwrap_or_default()),
            tables: frozen.map(|segment| segment.tables.clone()).unwrap_or_default(),
            sections: frozen.into_iter().flat_map(|segment| &segment.sections)
                .filter(|(_, section)| section.complete)
                .map(|(key, section)| (key.clone(), section.entries.clone())).collect(),
            batches,
        })
    }

    /// This index without the rows and batch times that `leaving` lets go, `None` where it holds none of them. A row
    /// leaves a live index here and nowhere else (FL-1, FL-2). Rows above the cut stay. `database` is that of the head
    /// that holds this index: the cut of another one's catalog orders nothing here.
    pub(crate) fn leave(&self, database: DatabaseId, leaving: Leaving) -> Result<Option<LiveIndex>> {
        if leaving.database() != database { return Err(invalid("A leaving cut belongs to another database")); }
        let through = leaving.through();
        let tx_id = i64::try_from(through).map(TxId).map_err(|_| invalid("A leaving cut exceeds the transaction id range"))?;
        if self.flushed().is_some_and(|flushed| flushed.tx_id >= tx_id) {
            if self.batch_times.range(..=leaving.timed()).next().is_none() { return Ok(None); }
            let mut next = self.clone();
            next.drop_batch_times(leaving.timed());
            return Ok(Some(next));
        }
        let system_time = self.batch_times.get(&through).copied()
            .or_else(|| self.latest_completed_tx().map(|key| key.system_time))
            .unwrap_or(Timestamp(0));
        self.leave_at(TransactionKey { tx_id, system_time }, leaving).map(Some)
    }

    fn leave_at(&self, hi: TransactionKey, leaving: Leaving) -> Result<LiveIndex> {
        let Some(clock) = self.clock.absorb(hi) else { return Ok(self.clone()) };
        // The active segment comes last.
        let segments: Vec<&LiveSegment> = self.segments().collect();
        let stays = leaving.stays(&segments, |segment| segment.positions())
            .ok_or_else(|| invalid("An absorbed cut must end a live segment"))?;
        let mut next = self.clone();
        next.sealed = self.sealed.iter().zip(&stays).filter(|(_, stays)| **stays).map(|(segment, _)| segment.clone()).collect();
        if stays.last() == Some(&false) { next.active = LiveSegment::default(); }
        Arc::make_mut(&mut next.last_writes).retain(|_, written| written.tx_id > hi.tx_id);
        next.drop_batch_times(leaving.timed());
        next.clock = clock;
        Ok(next)
    }

    /// Drops the rows and batch times at or below `hi`, which no file need hold.
    #[cfg(any(test, feature = "test-support"))]
    pub fn absorb(&self, hi: TransactionKey) -> Result<LiveIndex> {
        self.leave_at(hi, Leaving::unpublished(position(hi)?))
    }

    /// The absorbed cut while a batch time at or below it is in no file, which the next cut freezes even with no row.
    pub fn owed_times(&self) -> Option<TransactionKey> {
        self.flushed().filter(|flushed| {
            flushed.version().is_some_and(|flushed| self.batch_times.range(..=flushed.0).next().is_some())
        })
    }

    fn drop_batch_times(&mut self, boundary: u64) {
        let mut history = self.history.lock().clone();
        let mut end = boundary;
        for (&at, &time) in self.batch_times.range(..=boundary).rev().take(BatchHistory::LIMIT) {
            history.remember(end, Some((at, time)));
            end = at.saturating_sub(1);
        }
        self.history = Arc::new(parking_lot::Mutex::new(history));
        // `imbl::OrdMap::split(&boundary)` returns `(keys < boundary, keys > boundary)`.
        self.batches = self.batches.clone().split(&boundary).1;
        self.batch_times = self.batch_times.clone().split(&boundary).1;
    }

    /// Every live event of `iid` in `table`, newest first.
    pub fn point(&self, table: &TableRef, iid: Iid, memory: &Arc<MemoryBudget>) -> Result<Vec<StoredEvent>> {
        let mut events = Vec::new();
        for segment in self.table_segments(table) {
            for source in segment.iid_sources(iid, memory)? { events.push(source?.1.event()?); }
        }
        Ok(events)
    }

    /// Highest position written per table since the last absorb.
    pub fn last_writes(&self) -> &BTreeMap<TableRef, TransactionKey> { &self.last_writes }

    /// Every batch in no file: those above the last absorb, and any that cut left owed ([`Self::owed_times`]).
    pub fn batches(&self) -> &imbl::OrdMap<u64, LiveBatch> { &self.batches }

    pub(crate) fn crossing_hint(&self) -> Version {
        self.history.lock().crossing.unwrap_or(Version(1))
    }

    pub(crate) fn remember_crossing(&self, at: Version) {
        self.history.lock().crossing = Some(at);
    }

    pub(crate) fn lookup_batch_time(&self, flushed: u64, pos: u64) -> rtdb_fold_core::temporal::time_map::TimeLookup {
        use rtdb_fold_core::temporal::time_map::{TimeLookup, batch_iid};

        // A live time is above every time a file holds, so the last one at or below `pos` is the predecessor.
        if let Some((&position, &time)) = self.batch_times.range(..=pos).next_back() {
            return TimeLookup::Live { position, time };
        }
        TimeLookup::Predecessor { iid_hi: batch_iid(pos.min(flushed)) }
    }

    pub(crate) fn indexed_batch(&self, at: u64) -> Option<Option<(u64, Timestamp)>> {
        use rtdb_fold_core::temporal::time_map::TimeLookup;

        let flushed = self.flushed().map(position).transpose().ok()?.unwrap_or(0);
        match self.lookup_batch_time(flushed, at) {
            TimeLookup::Live { position, time } => Some(Some((position, time))),
            TimeLookup::Predecessor { .. } => self.history.lock().lookup(at.min(flushed)),
        }
    }

    pub(crate) fn remember_batch(&self, at: u64, row: Option<(u64, Timestamp)>) {
        if let Ok(flushed) = self.flushed().map(position).transpose() {
            self.history.lock().remember(at.min(flushed.unwrap_or(0)), row);
        }
    }

    pub(crate) fn without_batch_history(mut self) -> Self {
        self.history = Arc::default();
        self
    }

    /// The system times of [`LiveIndex::batches`], for `time_map::lookup`.
    pub fn batch_times(&self) -> &imbl::OrdMap<u64, Timestamp> { &self.batch_times }
}

#[cfg(test)]
#[test]
fn indexed_floor_eviction_does_not_extend_a_predecessor_into_a_hole() {
    let mut history = BatchHistory::default();
    history.remember(19, Some((15, Timestamp(20))));
    history.remember(14, Some((10, Timestamp(10))));
    for at in 20..20 + BatchHistory::LIMIT as u64 - 1 {
        history.remember(at, Some((at, Timestamp(30))));
    }
    assert_eq!(history.ranges.len(), BatchHistory::LIMIT);
    assert_eq!(history.lookup(14), Some(Some((10, Timestamp(10)))));
    assert_eq!(history.lookup(15), None);
    assert_eq!(history.lookup(19), None);
    history.remember(17, Some((15, Timestamp(20))));
    assert_eq!(history.lookup(17), Some(Some((15, Timestamp(20)))));
    assert_eq!(history.lookup(18), None);
    history.remember(9, None);
    assert_eq!(history.lookup(9), Some(None));
    assert_eq!(history.lookup(8), None);
}

#[cfg(test)]
#[test]
fn indexed_floor_keeps_both_crossing_probes_through_large_flushes() {
    let mut history = BatchHistory::default();
    history.remember(14, Some((10, Timestamp(10))));
    history.remember(16, Some((15, Timestamp(20))));
    history.crossing = Some(Version(15));
    for at in 17..17 + BatchHistory::LIMIT as u64 * 2 {
        history.remember(at, Some((at, Timestamp(30))));
    }
    assert_eq!(history.ranges.len(), BatchHistory::LIMIT);
    assert_eq!(history.lookup(14), Some(Some((10, Timestamp(10)))));
    assert_eq!(history.lookup(15), Some(Some((15, Timestamp(20)))));
    assert_eq!(history.lookup(17), None);
}
