use std::borrow::Cow;

use super::*;
use crate::live::boundary::{AdvanceError, BatchClock};
use crate::live::install;
use crate::live::section_mark::{self, Mark, Seen};
use crate::section_status;
use super::cut_step::{self, Ids, Leave, Unfrozen};
use super::index_step;
use super::time_step;

fn invalid_order(error: AdvanceError) -> Anomaly {
    invalid(match error {
        AdvanceError::StalePredecessor => "Staged transaction no longer follows this live index",
        AdvanceError::BeforeLog => "A live batch has a negative position",
    })
}

/// The rows above the last absorbed flush cut, in segments: each sealed segment ends at the cut that sealed it, and the
/// active segment takes every later apply. A flush cut freezes one segment. The rows of a table leave it with that table's
/// file, and the segment goes once no table of it lacks one.
#[derive(Clone, Debug)]
pub struct LiveIndex {
    clock: BatchClock,
    pub(super) sealed: imbl::Vector<LiveSegment>,
    pub(super) active: LiveSegment,
    pub(super) last_writes: imbl::OrdMap<Arc<TableRef>, TransactionKey>,
    pub(super) batches: imbl::OrdMap<u64, LiveBatch>,
    pub(super) batch_times: imbl::OrdMap<u64, Timestamp>,
    pub(super) config: TrieConfig,
    history: Arc<parking_lot::Mutex<BatchHistory>>,
    pub(crate) point_routes: Arc<crate::point_routes::PointRoutes>,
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
        let start = index_step::history_entry_start(through, row.map(|(at, _)| at));
        if let Some((end, _)) = self.ranges.get_mut(&start) {
            *end = time_step::reaches(*end, through);
            return;
        }
        // Even a flush larger than the index leaves the previous crossing and
        // its left neighbour resident. At most two disjoint ranges qualify.
        while index_step::history_at_capacity(self.ranges.len(), Self::LIMIT)
            && let Some(oldest) = self.insertion_order.pop_front()
        {
            let Some(&(end, _)) = self.ranges.get(&oldest) else { continue };
            if time_step::guards(oldest, end, self.crossing.map(|at| at.0)) {
                self.insertion_order.push_back(oldest);
            } else {
                self.ranges.remove(&oldest);
            }
        }
        self.insertion_order.push_back(start);
        self.ranges.insert(start, (through, row.map(|(_, time)| time)));
    }

    fn lookup(&self, at: u64) -> Option<Option<(u64, Timestamp)>> {
        time_step::known(self.ranges.range(..=at).next_back().map(|(&start, &(end, time))| (start, end, time)), at)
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
    pub(super) tables: imbl::OrdMap<Arc<TableRef>, Arc<LiveTable>>,
    pub(super) last_rows_at: imbl::OrdMap<Arc<TableRef>, u64>,
    pub(super) sections: imbl::OrdMap<Arc<rtdb_index::section::SectionKey>, LiveSection>,
}

#[derive(Clone, Debug)]
pub(super) struct LiveSection {
    pub(super) entries: rtdb_index::section::HeadSection,
    /// Every write of this table in the generation was indexed in this segment.
    pub(super) complete: bool,
}

impl LiveSegment {
    /// The positions of the first and the last transaction in this segment.
    fn positions(&self) -> Option<(u64, u64)> {
        self.span.map(|(first, last)| (first.version().unwrap_or_default().0, last.version().unwrap_or_default().0))
    }

    fn ids(&self) -> Ids { self.span.map(|(first, last)| (first.tx_id.0, last.tx_id.0)) }

    pub(super) fn complete_section(&self, key: &rtdb_index::section::SectionKey) -> Option<&rtdb_index::section::HeadSection> {
        self.sections.get(key).filter(|section| section.complete).map(|section| &section.entries)
    }

    pub(super) fn covers(&self, key: &rtdb_index::section::SectionKey) -> bool {
        let mark = self.mark(key);
        section_status::segment_covers(mark.last_rows_at, mark.complete, key.generation)
    }

    fn section_read(&self, key: &rtdb_index::section::SectionKey) -> Option<crate::live::LiveSectionRead<'_>> {
        use crate::live::LiveSectionRead;

        section_mark::section_source(
            self.complete_section(key).map(LiveSectionRead::Held),
            self.tables.get(&key.table).map(|rows| LiveSectionRead::Missing(rows)),
        )
    }

    fn mark(&self, key: &rtdb_index::section::SectionKey) -> Mark {
        Mark { complete: self.complete_section(key).is_some(), last_rows_at: self.last_rows_at.get(&key.table).copied() }
    }

    /// This segment followed by `newer`, as one segment: the rows, sections and spans of both, in apply order. A merged
    /// section is complete only where each segment covers its generation.
    pub(super) fn merged(&self, newer: &LiveSegment) -> Result<LiveSegment> {
        let mut merged = self.clone();
        merged.span = cut_step::joined(self.span, newer.span);
        merged.rows = index_step::merged_row_count(self.rows, newer.rows)
            .ok_or_else(|| invalid("Live row count overflow"))?;
        for (table, rows) in &newer.tables {
            let rows = match self.tables.get(table) {
                Some(older) => Arc::new(older.merged_with(rows)?),
                None => Arc::clone(rows),
            };
            merged.tables.insert(Arc::clone(table), rows);
        }
        for (table, at) in &newer.last_rows_at {
            merged.last_rows_at.insert(Arc::clone(table), *at);
        }
        let keys: std::collections::BTreeSet<_> = self.sections.keys().chain(newer.sections.keys()).cloned().collect();
        for key in keys {
            let entries = match (self.sections.get(key.as_ref()), newer.sections.get(key.as_ref())) {
                (Some(older), Some(newer)) => older.entries.applied(&newer.entries.entries().cloned().collect::<Vec<_>>()),
                (Some(only), None) | (None, Some(only)) => only.entries.clone(),
                (None, None) => continue,
            };
            let complete = section_mark::joined(self.mark(&key), newer.mark(&key), key.generation);
            merged.sections.insert(key, LiveSection { entries, complete });
        }
        Ok(merged)
    }

    /// The positions of this segment where it holds rows of `table`.
    fn positions_of(&self, table: &TableRef) -> Option<(u64, u64)> {
        self.tables.get(table).filter(|live| index_step::segment_holds_rows(live.row_count())).and_then(|_| self.positions())
    }

    /// This segment without the rows of `table`, their sections and the mark where the segment last took one.
    fn without(&self, table: &TableRef) -> Result<LiveSegment> {
        let gone = self.tables.get(table).map_or(0, |live| u64::from(live.row_count()));
        let mut next = self.clone();
        next.rows = index_step::remaining_row_count(self.rows, gone)
            .ok_or_else(|| invalid("A live segment counts fewer rows than a table of it"))?;
        next.tables.remove(table);
        next.last_rows_at.remove(table);
        next.sections = self.sections.iter().filter(|(key, _)| key.table != *table)
            .map(|(key, section)| (Arc::clone(key), section.clone())).collect();
        Ok(next)
    }

    pub(super) fn retained_bytes(&self) -> u64 {
        self.tables.values().fold(0u64, |bytes, table| {
            let with_rel = index_step::saturating_add_u64(bytes, table.relation.retained_bytes());
            index_step::saturating_add_u64(with_rel, table.binary_keys.as_ref().map_or(0, |keys| keys.bytes))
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
    pub(super) tables: imbl::OrdMap<Arc<TableRef>, Arc<LiveTable>>,
    pub(super) sections: imbl::OrdMap<Arc<rtdb_index::section::SectionKey>, rtdb_index::section::HeadSection>,
    pub(super) batches: BTreeMap<u64, LiveBatch>,
}

impl FrozenLive {
    /// The head sections of `table`'s indexes, each written beside the file the flush publishes for the table.
    pub fn sections<'a>(&'a self, table: &'a TableRef) -> impl Iterator<Item = (&'a rtdb_index::section::SectionKey, &'a rtdb_index::section::HeadSection)> + 'a {
        self.sections.iter().filter(move |(key, _)| key.table == *table).map(|(key, head)| (key.as_ref(), head))
    }

    pub fn hi(&self) -> TransactionKey { self.hi }
    /// A version at or below every frozen row, `None` where the cut froze no segment.
    pub fn oldest(&self) -> Option<Version> { self.oldest }
    /// The cut the frozen rows sit above.
    pub fn flushed(&self) -> Option<TransactionKey> { self.flushed }
    pub fn tables(&self) -> impl Iterator<Item = (&TableRef, &Arc<LiveTable>)> {
        self.tables.iter().map(|(table, live)| (table.as_ref(), live))
    }
    /// Every frozen batch: the `rtdb$batches` rows the flush writes.
    pub fn batches(&self) -> &BTreeMap<u64, LiveBatch> { &self.batches }
    pub fn is_empty(&self) -> bool { self.tables.is_empty() }

    /// These rows with every version `erased` hides masked, so that a flush cut writes none of them into an object.
    pub fn masking_erased(&self, erased: &rtdb_fold_core::erasure::LineageErasures, memory: &Arc<MemoryBudget>) -> Result<Self> {
        self.masked(erased, ErasedPut::Taken, memory)
    }

    /// [`Self::masking_erased`], but a put that an erase named keeps its `_id` and stays a put. The store still tells of that
    /// erase, so whoever reads these rows applies the same masks to them.
    pub fn keeping_keys(&self, erased: &rtdb_fold_core::erasure::LineageErasures, memory: &Arc<MemoryBudget>) -> Result<Self> {
        self.masked(erased, ErasedPut::Keyed, memory)
    }

    fn masked(&self, erased: &rtdb_fold_core::erasure::LineageErasures, put: ErasedPut, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let (tables, tombstones) = self.mask_frozen_tables(erased, put, memory)?;
        let sections = self.mask_frozen_sections(erased, &tombstones);
        Ok(Self { tables, sections, ..self.clone() })
    }

    fn mask_frozen_tables(
        &self, erased: &rtdb_fold_core::erasure::LineageErasures, put: ErasedPut, memory: &Arc<MemoryBudget>,
    ) -> Result<(imbl::OrdMap<Arc<TableRef>, Arc<LiveTable>>, BTreeMap<TableRef, BTreeSet<VersionId>>)> {
        let mut tables = self.tables.clone();
        let mut tombstones: BTreeMap<TableRef, BTreeSet<VersionId>> = BTreeMap::new();
        for (table, live) in &self.tables {
            use index_step::TableMask;
            let direct = erased.table(table).is_some();
            let unit_column = !direct && unit_mask_columns(erased, table).iter().any(|&column| live.column_types.contains_key(column));
            match index_step::table_mask_step(direct, unit_column, erased.has_closed_units()) {
                TableMask::Skip => continue,
                TableMask::CheckDeletes if !live.carries_delete_units() => continue,
                TableMask::CheckDeletes | TableMask::Rewrite => {}
            }
            if let Some((rebuilt, versions)) = live.masking_erased(erased, put, memory)? {
                tables.insert(Arc::clone(table), Arc::new(rebuilt));
                tombstones.insert((**table).clone(), versions);
            }
        }
        Ok((tables, tombstones))
    }

    fn mask_frozen_sections(
        &self,
        erased: &rtdb_fold_core::erasure::LineageErasures,
        tombstones: &BTreeMap<TableRef, BTreeSet<VersionId>>,
    ) -> imbl::OrdMap<Arc<rtdb_index::section::SectionKey>, rtdb_index::section::HeadSection> {
        let routers = crate::erasure::masked_router_sections(erased);
        self.sections.iter().filter(|(key, _)| !routers.contains(&key.identity))
            .map(|(key, head)| {
                let local = tombstones.get(&key.table);
                let masked = head.masking(|version| {
                    let hidden = crate::erasure::hidden(erased, &key.table, version);
                    let tombstoned = !hidden && local.is_some_and(|versions| versions.contains(version));
                    index_step::section_version_hidden(hidden, tombstoned)
                });
                (Arc::clone(key), masked)
            }).collect()
    }

    /// Mask each iid's non-erase versions ordered at or below its own erase.
    /// `rtdb-embedded` applies this after lineage masking when it captures a checkpoint.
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
            last_writes: imbl::OrdMap::new(), batches: imbl::OrdMap::new(), batch_times: imbl::OrdMap::new(), config, history: Arc::default(), point_routes: Arc::default() }
    }
    pub fn flushed(&self) -> Option<TransactionKey> { self.clock.flushed() }
    pub fn latest_completed_tx(&self) -> Option<TransactionKey> { self.clock.latest() }
    pub fn sealed_is_empty(&self) -> bool { self.sealed.is_empty() }

    /// Masks erased rows in the active segment directly without serializing or
    /// replaying batches. Returns `Ok(None)` when sealed segments exist.
    pub fn mask_active_tables(
        &self,
        settled: &rtdb_fold_core::erasure::LineageErasures,
        active: &rtdb_fold_core::erasure::LineageErasures,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        if !self.sealed.is_empty() {
            return Ok(None);
        }
        let mut next = self.clone();
        for (erased, put) in [(settled, ErasedPut::Taken), (active, ErasedPut::Keyed)] {
            if erased.is_empty() {
                continue;
            }
            let mut tombstones: BTreeMap<TableRef, BTreeSet<VersionId>> = BTreeMap::new();
            let mut updates: Vec<(Arc<TableRef>, Arc<LiveTable>)> = Vec::new();
            for (table, live) in &next.active.tables {
                use index_step::TableMask;
                let direct = erased.table(table).is_some();
                let unit_column = !direct && unit_mask_columns(erased, table).iter().any(|&column| live.column_types.contains_key(column));
                match index_step::table_mask_step(direct, unit_column, erased.has_closed_units()) {
                    TableMask::Skip => continue,
                    TableMask::CheckDeletes if !live.carries_delete_units() => continue,
                    TableMask::CheckDeletes | TableMask::Rewrite => {}
                }
                if let Some((rebuilt, versions)) = live.masking_erased(erased, put, memory)? {
                    updates.push((Arc::clone(table), Arc::new(rebuilt)));
                    tombstones.insert((**table).clone(), versions);
                }
            }
            for (table, rebuilt) in updates {
                next.active.tables.insert(table, rebuilt);
            }
            let routers = crate::erasure::masked_router_sections(erased);
            let mut remove_sections = Vec::new();
            let mut update_sections = Vec::new();
            for (key, section) in &next.active.sections {
                if routers.contains(&key.identity) {
                    remove_sections.push(Arc::clone(key));
                    continue;
                }
                let table_erased = erased.table(&key.table);
                let local = tombstones.get(&key.table);
                if table_erased.is_none() && local.is_none() {
                    continue;
                }
                let masked = section.entries.masking(|version| {
                    let hidden = table_erased.is_some_and(|te| {
                        te.slot(Iid(version.iid), Timestamp(version.system_from), version.version, version.ordinal).is_some()
                    });
                    let tombstoned = !hidden && local.is_some_and(|versions| versions.contains(version));
                    index_step::section_version_hidden(hidden, tombstoned)
                });
                update_sections.push((Arc::clone(key), LiveSection { entries: masked, complete: section.complete }));
            }
            for key in remove_sections {
                next.active.sections.remove(&key);
            }
            for (key, section) in update_sections {
                next.active.sections.insert(key, section);
            }
        }
        Ok(Some(next))
    }

    /// Filters events out of one active table in place, updating the active row count.
    /// Returns `Ok(None)` when the table is absent or no event was omitted.
    pub fn filter_active_table(
        &self,
        name: &TableRef,
        keep: impl FnMut(&rtdb_format::event::PageEvent) -> Result<bool>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        self.filter_active_table_rows(name, None::<fn(&crate::live::IndexBatch, usize) -> Result<bool>>, keep, memory)
    }

    pub fn filter_active_table_rows(
        &self,
        name: &TableRef,
        keep_compact: Option<impl FnMut(&crate::live::IndexBatch, usize) -> Result<bool>>,
        keep_page: impl FnMut(&rtdb_format::event::PageEvent) -> Result<bool>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        if !self.sealed.is_empty() {
            return Ok(None);
        }
        let Some((key, live)) = self.active.tables.get_key_value(name) else {
            return Ok(None);
        };
        let Some(rebuilt) = live.filter_rows(keep_compact, keep_page, memory)? else {
            return Ok(None);
        };
        let mut next = self.clone();
        next.active.rows = index_step::filtered_rows(self.active.rows, live.row_count().into(), rebuilt.row_count().into());
        next.active.tables.insert(Arc::clone(key), Arc::new(rebuilt));
        Ok(Some(next))
    }

    /// The same selection supplies the writer's cut and checks the replayed section.
    pub fn boundary(&self) -> crate::live::Boundary {
        self.clock.select()
    }

    pub fn row_count(&self) -> u64 {
        self.segments().fold(0u64, |rows, segment| index_step::saturating_add_u64(rows, segment.rows))
    }
    pub fn live_batch_bytes(&self) -> u64 {
        self.segments().fold(0u64, |bytes, segment| index_step::saturating_add_u64(bytes, segment.retained_bytes()))
    }
    /// The active segment's tables: everything applied since the last seal.
    pub fn tables(&self) -> &imbl::OrdMap<Arc<TableRef>, Arc<LiveTable>> { &self.active.tables }
    /// Every segment of `table`, newest first.
    pub fn table_segments<'a>(&'a self, table: &'a TableRef) -> impl Iterator<Item = &'a Arc<LiveTable>> + 'a {
        std::iter::once(&self.active).chain(self.sealed.iter().rev()).filter_map(move |segment| segment.tables.get(table))
    }
    /// The newest live segment of `table`, if any, borrowing only `&self`.
    pub fn latest_table(&self, table: &TableRef) -> Option<&LiveTable> {
        if let Some(live) = self.active.tables.get(table) {
            return Some(live.as_ref());
        }
        self.sealed.iter().rev().find_map(|segment| segment.tables.get(table).map(Arc::as_ref))
    }
    /// The head section of `key`'s index in each live segment that holds one, oldest first.
    /// Entries remain available to historical reads after maintenance of their projection stops.
    pub fn head_sections<'a>(&'a self, key: &'a rtdb_index::section::SectionKey) -> impl Iterator<Item = &'a rtdb_index::section::HeadSection> + 'a {
        self.segments().filter_map(move |segment| segment.sections.get(key).map(|section| &section.entries))
    }

    /// The evidence a segment can serve for a section read at the requested position.
    pub(crate) fn sections_at<'a>(
        &'a self, key: &'a rtdb_index::section::SectionKey, cut: u64,
    ) -> impl Iterator<Item = crate::live::LiveSectionRead<'a>> + 'a {
        self.section_sources_at(key, cut).filter_map(move |segment| segment.section_read(key))
    }

    /// This index with each given section as the complete one of its segment. `built` has one place for each segment that
    /// [`Self::sections_at`] shows at `cut`, in its order.
    pub(crate) fn with_sections(
        &self, key: &rtdb_index::section::SectionKey, cut: u64, built: Vec<Option<rtdb_index::section::HeadSection>>,
    ) -> Self {
        let mut next = self.clone();
        let mut built = built.into_iter();
        let place = |segment: &mut LiveSegment| {
            let first = segment.positions().map(|(first, _)| first);
            if !section_mark::asked(first, segment.mark(key), key.generation, cut) { return; }
            if segment.section_read(key).is_none() { return; }
            if let Some(entries) = built.next().flatten() {
                let updated = LiveSection { entries, complete: true };
                if let Some(slot) = segment.sections.get_mut(key) {
                    *slot = updated;
                } else {
                    segment.sections.insert(Arc::new(key.clone()), updated);
                }
            }
        };
        next.sealed.iter_mut().chain(std::iter::once(&mut next.active)).for_each(place);
        next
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
            section_mark::asked(segment.positions().map(|(first, _)| first), segment.mark(key), key.generation, cut)
        })
    }

    /// Every table with live rows, once each.
    pub fn table_names(&self) -> impl Iterator<Item = &TableRef> {
        let mut seen = std::collections::BTreeSet::new();
        self.segments().flat_map(|segment| segment.tables.keys().map(Arc::as_ref)).filter(move |table| seen.insert(*table))
    }

    pub(super) fn segments(&self) -> impl Iterator<Item = &LiveSegment> { self.sealed.iter().chain(std::iter::once(&self.active)) }

    /// The live rows of `table` that a publication through `hi` moves into its file: those of every segment that ends at
    /// or below `hi`, which a flush cut froze, so writer and follower find the same ones. A segment can begin below the
    /// table's last file, where a cut froze it again with the tables that had none. The rows in that file left it.
    pub fn tail_tables(&self, table: &TableRef, hi: rtdb_storage_encoding::position::TxId) -> Vec<Arc<LiveTable>> {
        self.segments().filter(|segment| cut_step::ended_by(segment.ids(), hi.0))
            .filter_map(|segment| segment.tables.get(table).cloned())
            .filter(|table| index_step::segment_holds_rows(table.row_count()))
            .collect()
    }

    /// Every table with live rows, with the first version of the oldest segment that holds one. A cut ends a segment, so
    /// a table has a row at or below a cut exactly when this version is.
    pub fn oldest_rows(&self) -> BTreeMap<TableRef, Version> {
        let mut oldest: BTreeMap<TableRef, Version> = BTreeMap::new();
        for segment in self.segments() {
            let Some((first, _)) = segment.positions() else { continue; };
            for (table, live) in &segment.tables {
                let held = oldest.get(table.as_ref()).map(|at| at.0);
                if let Some(at) = cut_step::first_row(held, first, index_step::segment_holds_rows(live.row_count())) { oldest.insert((**table).clone(), Version(at)); }
            }
        }
        oldest
    }

    /// Declarations in absorbed segments that carry no rows for the table.
    pub(crate) fn schema_only_through(&self, through: rtdb_storage_encoding::position::TxId)
        -> impl Iterator<Item = (&TableRef, &StructFields<LogicalType>)> {
        self.segments()
            .filter(move |segment| cut_step::ended_by(segment.ids(), through.0))
            .flat_map(|segment| &segment.tables)
            .filter(|(_, table)| index_step::schema_only_table(table.row_count(), table.declared_columns().is_empty()))
            .map(|(table, live)| (table.as_ref(), live.declared_columns()))
    }

    /// This index with every row of `writes` in its active tables, in apply order, and no other row
    /// ([`install::install`]). Every way to add rows to a live index comes through here. `pack` lets a table join its
    /// neighbouring batches.
    fn with_writes(&self, writes: &[&StagedWrite], pack: bool) -> Result<Self> {
        let mut next = self.clone();
        if let [staged] = writes {
            let system_time = staged.tx_key().system_time;
            for (table, write) in &staged.tables {
                let updated = match next.active.tables.get_mut(table) {
                    Some(slot) => {
                        *slot = Arc::new(slot.append_group(&[(write, system_time)], pack)?);
                        continue;
                    }
                    None => Arc::new(LiveTable::new(table.clone(), self.config).append_group(&[(write, system_time)], pack)?),
                };
                next.active.tables.insert(Arc::new(table.clone()), updated);
            }
            return Ok(next);
        }
        let shared_keys: Vec<Vec<(Arc<TableRef>, (&TableWrite, Timestamp))>> = writes.iter().map(|&staged| {
            staged.tables.iter().map(|(table, write)| {
                let key = self.active.tables.get_key_value(table)
                    .map(|(held, _)| Arc::clone(held))
                    .unwrap_or_else(|| Arc::new(table.clone()));
                (key, (write, staged.tx_key().system_time))
            }).collect()
        }).collect();
        let refs: Vec<&[(Arc<TableRef>, (&TableWrite, Timestamp))]> = shared_keys.iter().map(Vec::as_slice).collect();
        install::install(
            &mut next.active.tables, &refs,
            |&staged| staged.iter().map(|(table, entry)| (table, *entry)).collect(),
            |a, b| a == b,
            |held, table, writes| match held {
                Some(existing) => existing.append_group(writes, pack),
                None => LiveTable::new((***table).clone(), self.config).append_group(writes, pack),
            }.map(Arc::new),
        )?;
        Ok(next)
    }

    /// Applies one staged write, as a group of one.
    pub fn apply(&self, staged: &StagedWrite) -> Result<Self> { self.apply_group(&[staged]) }

    /// Applies a contiguous sequence of staged writes in one structural update: one clone of the live index, one bulk table
    /// append and trie insertion per touched table, and one delta per touched index section. This is the one way to apply, for
    /// a promoted group and for a record that is replayed.
    pub fn apply_group(&self, staged_writes: &[&StagedWrite]) -> Result<Self> {
        let (Some(&first), Some(&last)) = (staged_writes.first(), staged_writes.last()) else {
            return Ok(self.clone());
        };
        let (clock, positions) = self.clock.group(staged_writes, |staged| staged.order).map_err(invalid_order)?;
        let mut next = self.with_writes(staged_writes, staged_writes.len() == 1)?;
        let single_placed;
        let many_placed;
        let placed: &[(&StagedWrite, u64)] = if let ([staged], [at]) = (staged_writes, positions.as_slice()) {
            single_placed = [(*staged, *at)];
            &single_placed
        } else {
            many_placed = staged_writes.iter().copied().zip(positions).collect::<Vec<_>>();
            &many_placed
        };

        self.apply_section_deltas(&mut next, placed);

        // The tables of the active segment have the rows already (`with_writes`). A write changes no other part of the index.
        let Self {
            clock: next_clock, active: LiveSegment { span, rows, tables: _, last_rows_at, sections: _ }, last_writes, batches, batch_times,
            sealed: _, config: _, history: _, point_routes: _,
        } = &mut next;
        for &(staged, at) in placed {
            let TransactionKey { system_time, .. } = staged.tx_key();
            record_table_writes(staged, at, last_writes, last_rows_at);
            *rows = index_step::merged_row_count(*rows, staged.row_count()?)
                .ok_or_else(|| invalid("Live row count overflow"))?;
            batches.insert(at, LiveBatch { t: system_time, labels: staged.labels.clone() });
            batch_times.insert(at, system_time);
        }
        *span = cut_step::joined(self.active.span, Some((first.tx_key(), last.tx_key())));
        *next_clock = clock;
        Ok(next)
    }

    fn apply_section_deltas(&self, next: &mut Self, placed: &[(&StagedWrite, u64)]) {
        if self.active.sections.is_empty() && placed.iter().all(|&(staged, _)| staged.index.is_empty()) {
            return;
        }
        if let &[(staged, _)] = placed {
            for key in self.active.sections.keys() {
                let delta = staged.index.get(key.as_ref()).map(Vec::as_slice);
                if delta.is_none() && !staged.tables.contains_key(&key.table) {
                    continue;
                }
                if let Some(updated) = self.next_live_section(key, delta, placed) {
                    if let Some(slot) = next.active.sections.get_mut(key.as_ref()) {
                        *slot = updated;
                    } else {
                        next.active.sections.insert(Arc::clone(key), updated);
                    }
                }
            }
            for (key, delta) in &staged.index {
                if self.active.sections.contains_key(key) {
                    continue;
                }
                if let Some(updated) = self.next_live_section(key, Some(delta.as_slice()), placed) {
                    next.active.sections.insert(Arc::new(key.clone()), updated);
                }
            }
            return;
        }
        let deltas = collect_section_deltas(placed);
        for key in self.active.sections.keys() {
            let delta = deltas.get(key.as_ref()).map(Cow::as_ref);
            if delta.is_none() && !placed.iter().any(|&(staged, _)| staged.tables.contains_key(&key.table)) {
                continue;
            }
            if let Some(updated) = self.next_live_section(key, delta, placed) {
                if let Some(slot) = next.active.sections.get_mut(key.as_ref()) {
                    *slot = updated;
                } else {
                    next.active.sections.insert(Arc::clone(key), updated);
                }
            }
        }
        for (&key, delta) in &deltas {
            if self.active.sections.contains_key(key) {
                continue;
            }
            if let Some(updated) = self.next_live_section(key, Some(delta.as_ref()), placed) {
                next.active.sections.insert(Arc::new(key.clone()), updated);
            }
        }
    }

    fn next_live_section(
        &self,
        key: &rtdb_index::section::SectionKey,
        delta: Option<&[rtdb_index::section::SignedEntry]>,
        placed: &[(&StagedWrite, u64)],
    ) -> Option<LiveSection> {
        let section = self.active.sections.get(key);
        let held = index_step::section_is_complete(section.is_some(), section.is_some_and(|s| s.complete));
        let mark = Mark { complete: held, last_rows_at: self.active.last_rows_at.get(&key.table).copied() };
        let complete = section_mark::over(mark, key.generation, placed, |&(staged, position)| Seen {
            position,
            wrote_rows: staged.tables.get(&key.table).is_some_and(|write| index_step::segment_holds_rows(write.row_count().min(u32::MAX as usize) as u32)),
            indexed: staged.index.contains_key(key),
        }).complete;
        if !index_step::section_update_needed(delta.is_some(), complete, held) { return None; }
        let entries = section.map(|section| section.entries.clone()).unwrap_or_default();
        let entries = match delta { Some(delta) => entries.applied(delta), None => entries };
        Some(LiveSection { entries, complete })
    }

    /// Seals the active segment at the head, so later applies start a new one and a cut at the head can be frozen while
    /// they continue.
    pub fn seal(&self) -> Self {
        if !index_step::can_seal_active(self.active.span.is_some()) { return self.clone(); }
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
        let segments: Vec<&LiveSegment> = self.segments().collect();
        let head = self.latest_completed_tx().map(|head| head.tx_id.0);
        let frozen = cut_step::frozen(&segments, |segment| segment.ids(), head, hi.tx_id.0).map_err(|refused| invalid(match refused {
            Unfrozen::Split => "A flush cut must end a live segment",
            Unfrozen::Unabsorbed => "An earlier flush cut has not been absorbed",
            Unfrozen::AboveHead => "A flush cut cannot lie above the live head",
        }))?.map(|at| segments.get(at).copied().ok_or_else(|| invalid("A frozen segment is missing"))).transpose()?;
        let batches = self.batches.range(..=position(hi)?).map(|(position, batch)| (*position, batch.clone())).collect();
        Ok(FrozenLive {
            flushed: self.flushed(), hi,
            oldest: frozen.and_then(LiveSegment::positions).map(|(first, _)| Version(first)),
            tables: frozen.map(|segment| segment.tables.clone()).unwrap_or_default(),
            sections: frozen.into_iter().flat_map(|segment| &segment.sections)
                .filter(|(_, section)| section.complete)
                .map(|(key, section)| (Arc::clone(key), section.entries.clone())).collect(),
            batches,
        })
    }

    /// This index without the rows of `table` that `leaving` lets go and without their sections, `None` where it holds none
    /// of them. A row leaves a live index here, with the file record of its own table (FL-1, FL-2), so no reader finds it
    /// live and in a file. Its segment stays, with the rows of the other tables, the batch times and the clock, until
    /// [`Self::leave`]. Rows above the cut stay. `database` is that of the head that holds this index.
    pub(crate) fn leave_table(&self, database: DatabaseId, table: &TableRef, leaving: &TableLeaving) -> Result<Option<LiveIndex>> {
        if !leaving.database().same(database) { return Err(invalid("A leaving cut belongs to another database")); }
        // The active segment comes last.
        let segments: Vec<&LiveSegment> = self.segments().collect();
        let stays = leaving.stays(&segments, |segment| segment.positions_of(table))
            .ok_or_else(|| invalid("A published file must end a live segment that holds rows of its table"))?;
        if stays.iter().all(|stays| *stays) { return Ok(None); }
        let mut next = self.clone();
        next.sealed = self.sealed.iter().zip(&stays)
            .map(|(segment, stays)| if *stays { Ok(segment.clone()) } else { segment.without(table) })
            .collect::<Result<_>>()?;
        if index_step::active_segment_clears(stays.last().copied()) { next.active = self.active.without(table)?; }
        Ok(Some(next))
    }

    /// This index without the segments and batch times that `leaving` lets go, `None` where it holds none of them. The rows
    /// of these segments left with their own tables' files ([`Self::leave_table`]), so what goes here is a segment's span,
    /// the declarations of tables without a row, the marks of the last writes, and the clock moves. `database` is that of
    /// the head that holds this index: the cut of another one's catalog orders nothing here.
    pub(crate) fn leave(&self, database: DatabaseId, leaving: Leaving) -> Result<Option<LiveIndex>> {
        let tx_id = match cut_step::leaves(&leaving, database, self.flushed().map(|flushed| flushed.tx_id.0)) {
            Leave::Foreign => return Err(invalid("A leaving cut belongs to another database")),
            Leave::OutOfRange => return Err(invalid("A leaving cut exceeds the transaction id range")),
            Leave::Times => {
                if self.batch_times.range(..=leaving.timed()).next().is_none() { return Ok(None); }
                let mut next = self.clone();
                next.drop_batch_times(leaving.timed());
                return Ok(Some(next));
            }
            Leave::Rows(through) => TxId(through),
        };
        let system_time = self.batch_times.get(&leaving.through()).copied()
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
        if index_step::active_segment_clears(stays.last().copied()) { next.active = LiveSegment::default(); }
        let drop_tables: Vec<Arc<TableRef>> = next.last_writes.iter()
            .filter(|(_, written)| !cut_step::stays_after(written.tx_id.0, hi.tx_id.0))
            .map(|(table, _)| Arc::clone(table))
            .collect();
        for table in drop_tables {
            next.last_writes.remove(&table);
        }
        next.drop_batch_times(leaving.timed());
        next.clock = clock;
        Ok(next)
    }

    /// Simulates a completed flush through `hi` with no outstanding tables and all batch times written.
    #[cfg(any(test, feature = "test-support"))]
    pub fn absorb(&self, hi: TransactionKey) -> Result<LiveIndex> {
        use crate::live::coverage::{Extent, decide};

        let cut = position(hi)?;
        let times = Extent { oldest: None, flushed: Some(cut) };
        let leaving = decide(DatabaseId([0; 16]), times, &[], cut).leaving
            .expect("an empty table list owes no table file");
        self.leave_at(hi, leaving)
    }

    /// The absorbed cut while a batch time at or below it is in no file, which the next cut freezes even with no row.
    pub fn owed_times(&self) -> Option<TransactionKey> {
        self.flushed().filter(|flushed| {
            flushed.version().is_some_and(|flushed| self.batch_times.range(..=flushed.0).next().is_some())
        })
    }

    fn drop_batch_times(&mut self, boundary: u64) {
        let mut history = self.history.lock().clone();
        let newest: Vec<(u64, Timestamp)> = self.batch_times.range(..=boundary).rev().take(BatchHistory::LIMIT)
            .map(|(&at, &time)| (at, time)).collect();
        for (at, through, time) in time_step::predecessors(&newest, boundary) { history.remember(through, Some((at, time))); }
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
    pub fn last_writes(&self) -> &imbl::OrdMap<Arc<TableRef>, TransactionKey> { &self.last_writes }

    /// Every batch in no file: those above the last absorb, and any that cut left owed ([`Self::owed_times`]).
    pub fn batches(&self) -> &imbl::OrdMap<u64, LiveBatch> { &self.batches }

    pub(crate) fn crossing_hint(&self) -> Version {
        Version(index_step::default_crossing_hint(self.history.lock().crossing.map(|v| v.0)))
    }

    pub(crate) fn remember_crossing(&self, at: Version) {
        self.history.lock().crossing = Some(at);
    }

    pub(crate) fn lookup_batch_time(&self, flushed: u64, pos: u64) -> rtdb_fold_core::temporal::time_map::TimeLookup {
        use rtdb_fold_core::temporal::time_map::{TimeLookup, batch_iid};

        // A live time is above every time that a file alone holds. Inside a flush group a file holds live times too, the same
        // ones. So the last live one at or below `pos` is the predecessor.
        if let Some((&position, &time)) = self.batch_times.range(..=pos).next_back() {
            return TimeLookup::Live { position, time };
        }
        TimeLookup::Predecessor { iid_hi: batch_iid(time_step::filed(pos, flushed)) }
    }

    pub(crate) fn indexed_batch(&self, at: u64) -> Option<Option<(u64, Timestamp)>> {
        use rtdb_fold_core::temporal::time_map::TimeLookup;

        let flushed = self.flushed().map(position).transpose().ok()?.unwrap_or(0);
        match self.lookup_batch_time(flushed, at) {
            TimeLookup::Live { position, time } => Some(Some((position, time))),
            TimeLookup::Predecessor { .. } => self.history.lock().lookup(time_step::filed(at, flushed)),
        }
    }

    pub(crate) fn remember_batch(&self, at: u64, row: Option<(u64, Timestamp)>) {
        if let Ok(flushed) = self.flushed().map(position).transpose() {
            self.history.lock().remember(time_step::filed(at, flushed.unwrap_or(0)), row);
        }
    }

    pub(crate) fn without_batch_history(mut self) -> Self {
        self.history = Arc::default();
        self
    }

    /// The system times of [`LiveIndex::batches`].
    pub fn batch_times(&self) -> &imbl::OrdMap<u64, Timestamp> { &self.batch_times }
}

fn collect_section_deltas<'a>(
    placed: &[(&'a StagedWrite, u64)],
) -> BTreeMap<&'a rtdb_index::section::SectionKey, Cow<'a, [rtdb_index::section::SignedEntry]>> {
    let mut deltas: BTreeMap<&'a rtdb_index::section::SectionKey, Cow<'a, [rtdb_index::section::SignedEntry]>> = BTreeMap::new();
    for (key, delta) in placed.iter().flat_map(|(staged, _)| &staged.index) {
        deltas.entry(key).and_modify(|held| held.to_mut().extend_from_slice(delta)).or_insert(Cow::Borrowed(delta.as_slice()));
    }
    deltas
}

fn record_table_writes(
    staged: &StagedWrite,
    at: u64,
    last_writes: &mut imbl::OrdMap<Arc<TableRef>, TransactionKey>,
    last_rows_at: &mut imbl::OrdMap<Arc<TableRef>, u64>,
) {
    let tx_key = staged.tx_key();
    for (table, write) in &staged.tables {
        if let Some(slot) = last_writes.get_mut(table) {
            *slot = tx_key;
        } else {
            last_writes.insert(Arc::new(table.clone()), tx_key);
        }
        if index_step::segment_holds_rows(write.row_count().min(u32::MAX as usize) as u32) {
            if let Some(slot) = last_rows_at.get_mut(table) {
                *slot = at;
            } else {
                let key = last_writes.get_key_value(table)
                    .map(|(held, _)| Arc::clone(held))
                    .unwrap_or_else(|| Arc::new(table.clone()));
                last_rows_at.insert(key, at);
            }
        }
    }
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
    assert_eq!(history.lookup(16), None);
    assert_eq!(history.lookup(17), None);
    assert_eq!(history.lookup(18), None);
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
    assert_eq!(history.lookup(16), Some(Some((15, Timestamp(20)))));
    assert_eq!(history.lookup(17), None);
}
