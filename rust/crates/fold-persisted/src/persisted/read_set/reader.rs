use super::*;
use crate::header_range::HeaderRange;
use crate::snapshot::read_caps::{Change, ReadCaps};
use crate::persisted::{first_ids::FirstIds, last_below::{LastBelow, Parts}, page_choice::{self, Looks, Rows, Standing}, page_fetch::{self, Arrival, OnPage, Sending, SentPages}, page_reader::{PrefetchConfig, memory_left, next_prefetched, number, page_seen}, read_ahead::ReadAhead};
use futures::stream::FuturesOrdered;
use rtdb_catalog::rebuild_account::RebuildReason;
use rtdb_format::{keyed_page::KeyedPage, metadata::iid_path::{path_contains, path_range}, page_ids};
use rtdb_storage_encoding::coord::Version;
use super::file_choice::{reaches, wanted_may_need};
use std::ops::RangeInclusive;
use super::live_runs::LiveKey;
use crate::persisted::{page_reader::{KeyedTrie, ZoneMapPruningStats}, read_ahead::PageAhead};
use rtdb_format::zone_map::{CompiledZoneMapQuery, ZoneMapQuery};
use super::reader_step;
#[path = "reader_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reader_w29_step;
#[path = "reader_w30_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reader_w30_step;
#[path = "reader_w31_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reader_w31_step;
#[path = "reader_w48_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reader_w48_step;

/// Batch IIDs sort by log position. A missing lower bound can never rule a file out.
/// The last batch row at or below `target` that a file can show, or none where it starts above that. A fork or a restore
/// that inherits the file hides the batches after its cut (`ForkCap::last_version`).
fn batch_upper_bound(target: Iid, first: Option<Version>, through: Version, cap: Option<rtdb_catalog::ForkCap>) -> Option<Iid> {
    let through = cap.map_or(through.0, |cap| cap.last_version(through.0));
    let first = first.map(|first| number(batch_iid(first.0)));
    page_choice::last_shown(number(target), first, number(batch_iid(through))).map(|upper| Iid(upper.to_be_bytes()))
}

/// A file as a read of selected ids judges it.
#[derive(Clone, Copy)]
pub(super) struct SeenFile<'a> {
    pub(super) trie: &'a CatalogTrie,
    pub(super) partition: Option<(Iid, Iid)>,
    pub(super) evidence: &'a crate::persisted::point_routes::PointRoutes,
    pub(super) pool: &'a Arc<MemoryBudget>,
    pub(super) files: Option<crate::persisted::point_routes::Files>,
}

pub(super) trait Placed {
    fn stands_past(&self, floor: i64) -> bool;
    fn has_room_for(&self, id: &Iid) -> bool;
}

trait Written {
    fn last_commit(&self) -> Option<u64>;
}

pub(super) trait Bounds {
    fn partition(&self) -> Option<(Iid, Iid)>;
    fn recorded(&self) -> Option<(Iid, Iid)>;
    fn may_hold(&self, id: &Iid) -> bool;
}

impl Placed for CatalogTrie {
    fn stands_past(&self, floor: i64) -> bool { self.may_hold_at(Timestamp(floor)) }
    fn has_room_for(&self, id: &Iid) -> bool { path_contains(self.key.part(), *id) }
}

impl Written for SeenFile<'_> {
    fn last_commit(&self) -> Option<u64> { self.trie.written_through().map(|last| last.0) }
}

impl Bounds for SeenFile<'_> {
    fn partition(&self) -> Option<(Iid, Iid)> { self.partition }
    fn recorded(&self) -> Option<(Iid, Iid)> { self.trie.iids.map(|prefixes| prefixes.bounds()) }
    fn may_hold(&self, id: &Iid) -> bool {
        self.trie.has_room_for(id)
            && !self.files.is_some_and(|files| self.evidence.excludes(self.pool, files, *id))
    }
}

struct Wanted<'a> {
    read: &'a EventSelection<'a>,
    points: Option<&'a [Iid]>,
    after: Option<Version>,
}

fn kept<'a>(files: Vec<SeenFile<'a>>, wanted: &Wanted<'a>) -> Vec<SeenFile<'a>> {
    super::file_choice::kept(files, |file: SeenFile<'a>| wanted_may_need(
        file, wanted.after.map(|after| after.0), file.last_commit(), file.partition(), file.recorded(),
        |id| file.may_hold(id), |lower, upper| wanted.read.meets(*lower, *upper), wanted.points,
    ))
}

/// Reads raw events of the snapshot's live index and current files at one cut.
pub(super) struct Reader<'a> {
    pub(super) snapshot: Snapshot,
    pub(super) storage: &'a Arc<BufferPool>,
    pub(super) memory: Arc<MemoryBudget>,
    pub(super) cancellation: CancellationToken,
    pub(super) cut: Cut,
    pub(super) at_head: bool,
    pub(super) prefetch: PrefetchConfig,
    pub(super) cold_window: Option<crate::persisted::ColdReadWindow>,
    /// The least valid time the read answers at. A version that ended before it, in either time, cannot be shown.
    pub(super) valid_from: Timestamp,
    /// The first version whose rows a serving read shows: an earlier put is of a dropped table and is not admitted. 0 for a
    /// reader of the whole history, which a resolve, an erasure and a census judge themselves.
    pub(super) shown_from: u64,
    /// The seeks of a page of rows: a key without a version that the read shows may be left out.
    pub(super) standing: bool,
}

impl<'a> Reader<'a> {
    pub(super) fn new(head: &impl ReadBasis, storage: &'a Arc<BufferPool>, cut: Cut, memory: Arc<MemoryBudget>) -> Result<Self> {
        let (snapshot, at_head) = view_at(head, cut)?;
        Ok(Self {
            snapshot,
            storage,
            memory,
            cancellation: CancellationToken::new(),
            cut,
            at_head,
            prefetch: PrefetchConfig::default(),
            cold_window: None,
            valid_from: cut.system_time,
            shown_from: 0,
            standing: false,
        })
    }

    /// A reader that answers at valid times from `valid_from` on, where that is before the cut's own time.
    pub(super) fn from_valid(mut self, valid_from: Timestamp) -> Self {
        self.valid_from = Timestamp(prefetch_step::earlier(self.valid_from.0, valid_from.0));
        self
    }

    /// A reader that shows no row below version `shown_from` ([`crate::meta::DbHead::shown_from`]).
    pub(super) fn showing_from(mut self, shown_from: u64) -> Self {
        self.shown_from = shown_from;
        self
    }

    /// A reader whose seeks may leave out a key without a version that the read shows.
    pub(super) fn standing(mut self) -> Self {
        self.standing = true;
        self
    }

    pub(super) fn with_prefetch(mut self, prefetch: PrefetchConfig) -> Self {
        self.prefetch = prefetch;
        self
    }

    /// A reader of every version at or below `head`'s cut, historical files included.
    pub(super) fn history(head: &impl ReadBasis, storage: &'a Arc<BufferPool>, memory: Arc<MemoryBudget>) -> Result<Self> {
        let mut reader = Self::new(head, storage, head.cut(), memory)?;
        reader.at_head = false;
        reader.valid_from = Timestamp::MIN;
        reader.cold_window = Some(crate::persisted::ColdReadWindow {
            from: Timestamp::MIN,
            to: reader.cut.system_time,
        });
        Ok(reader)
    }

    /// A reader of every version `snapshot` holds, historical files included.
    pub(super) fn whole(snapshot: Snapshot, storage: &'a Arc<BufferPool>, memory: Arc<MemoryBudget>) -> Self {
        let cut = Cut { basis: rtdb_storage_encoding::coord::Cut::new([0; 16], u64::MAX), system_time: Timestamp::MAX };
        Self {
            snapshot,
            storage,
            memory,
            cancellation: CancellationToken::new(),
            cut,
            at_head: false,
            prefetch: PrefetchConfig::default(),
            cold_window: Some(crate::persisted::ColdReadWindow {
                from: Timestamp::MIN,
                to: Timestamp::MAX,
            }),
            valid_from: Timestamp::MIN,
            shown_from: 0,
            standing: false,
        }
    }

    pub(super) fn effective_cold_window(&self) -> crate::persisted::ColdReadWindow {
        reader_step::cold_window(self.cold_window, crate::persisted::ColdReadWindow {
            from: self.floor(), to: self.cut.system_time,
        })
    }

    /// The earlier of the read's least valid time and its system time: a run whose recency does not pass it holds no
    /// version the read can show.
    fn floor(&self) -> Timestamp {
        Timestamp(prefetch_step::earlier(self.valid_from.0, self.cut.system_time.0))
    }

    /// What the read looks for of `rows`: every version that its cut may admit.
    pub(super) fn looks<'q>(&self, rows: Rows<'q>) -> Looks<'q> { Looks::at(self.cut.system_time, rows) }

    /// The times in which a version has to stand for a seek that may leave out a key without one.
    fn standing_from(&self) -> Option<Standing> {
        reader_step::standing_limit(self.standing, self.floor().0, self.at_head)
            .map(|(floor, head)| Standing { floor, head })
    }

    /// Resolves overlapping cold runs from `table`'s [`rtdb_catalog::ColdArchiveRoot`] through `BufferPool`.
    /// A read at the present skips every aged archive in memory with zero `BufferPool` I/O.
    pub(super) async fn resolve_cold_files(&self, table: &TableRef, iid: Option<Iid>) -> Result<Vec<CatalogTrie>> {
        crate::persisted::load_cold_tries(
            &self.snapshot,
            self.storage,
            &self.memory,
            table,
            self.effective_cold_window(),
            iid,
            None,
        )
        .await
    }

    pub(super) fn admits(&self, event: &StoredEvent) -> bool { self.admits_header(event.header()) }

    /// Whether the read sees the event at all. A put of an earlier table of the name nominates no key, counts for no limit
    /// and covers no valid time, so every read answers as if the drop had deleted it. The events of an erase are judged like
    /// any other here: what a later erase took is left out by the masks of the snapshot ([`Snapshot::lineage_erasures`]).
    pub(super) fn admits_header(&self, header: EventHeader) -> bool {
        let caps = ReadCaps { position: Some(self.cut.basis.version()), time: Some(self.cut.system_time) };
        let change = Change { position: crate::census::commit_version(header.position), time: Some(header.system_from), erase: false };
        reader_step::shows_header(caps.admits(change, || false), crate::census::hidden_by_drop(header, self.shown_from))
    }

    pub(super) fn files(&self, table: &TableRef, iid: Option<Iid>) -> Result<Vec<&CatalogTrie>> {
        files_at(&self.snapshot, reader_step::file_floor(self.at_head, self.floor()), table, iid)
    }

    /// Recency partitions use both time axes. A file can hold a version
    /// valid only in the past that still stands at the current system cut.
    pub(super) fn history_files(&self, table: &TableRef) -> Result<Vec<&CatalogTrie>> {
        self.snapshot.trie_entries(table)
    }

    /// Check patch admission for the whole view before narrowing the files whose directories the read needs.
    pub(super) fn history_files_for<'s>(
        &'s self, table: &TableRef, cold: &'s [CatalogTrie], rows: Rows<'_>,
    ) -> Result<Vec<&'s CatalogTrie>> {
        let mut tries = self.history_files(table)?;
        tries.extend(cold.iter());
        tries.retain(|trie| {
            rows.meet(trie.iids.map(rtdb_format::IidPrefixRange::bounds))
                && (trie.key.part().is_empty() || rows.meet(path_range(trie.key.part()).ok()))
        });
        Ok(tries)
    }

    /// Opens one file with those of its pages that may hold a version of the cut's system time or an earlier one. The cut
    /// admits no other, so a row that was written often since costs a read at an old cut no page of its later versions.
    pub(super) async fn open_history_file(
        &self, slug: &rtdb_format_keys::table_keys::TableSlug, trie: &CatalogTrie,
    ) -> Result<super::super::page_reader::KeyedTrie> {
        let mut keyed = super::super::page_reader::KeyedTrie::open(self.storage, &self.memory, slug, trie).await?;
        keyed.show_at(self.cut.system_time, &self.memory)?;
        Ok(keyed)
    }

    pub(super) async fn open_history_files(
        &self, table: &TableRef, tries: &[&CatalogTrie],
    ) -> Result<Vec<super::super::page_reader::KeyedTrie>> {
        let mut keyed = Vec::with_capacity(tries.len());
        let entry = self.snapshot.table_entry(table);
        if reader_step::open_history_missing_entry(entry.is_some(), tries.is_empty()) {
            return Err(Anomaly::from_code(crate::errors::CORRUPT_PAGE, "Seek files have no table directory entry"));
        }
        if let Some(entry) = entry {
            for trie in tries {
                keyed.push(self.open_history_file(&entry.slug, trie).await?);
            }
        }
        Ok(keyed)
    }

    /// Visits every event at or below the cut whose IID lies in `lower..=upper`, from the live index and then the files.
    pub(super) async fn visit(&self, table: &TableRef, span: (Iid, Iid), visit: &mut Visit<'_>) -> Result<()> {
        self.visit_selected(table, EventSelection::Span(span.0, span.1), None, visit).await
    }

    pub(super) async fn visit_selected(
        &self, table: &TableRef, selected: EventSelection<'_>, put_columns: Option<&[String]>, visit: &mut Visit<'_>,
    ) -> Result<()> {
        self.visit_selected_with_zone_map(table, selected, put_columns, None, None, visit).await
    }

    /// Visits selected events across live segments and persisted tries, applying O(1) `RTDBDIR3`
    /// zone-map pruning before fetching or decoding persisted data pages when `zone_map_filter` is provided.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn visit_selected_with_zone_map(
        &self,
        table: &TableRef,
        selected: EventSelection<'_>,
        put_columns: Option<&[String]>,
        zone_map_filter: Option<&rtdb_format::zone_map::ZoneMapFilter<'_>>,
        stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
        visit: &mut Visit<'_>,
    ) -> Result<()> {
        self.visit_judged(table, selected, put_columns, zone_map_filter, stats, None, |_, row| match row {
            Ok(event) => visit(event),
            Err(_) => Ok(()),
        }).await
    }

    /// Visits every row of `selected` with the file it is in, `None` for the live index: the event as a read takes it, or
    /// the reason a read takes none. Every read takes its rows from here, so a count of what it leaves out is of its own
    /// decision.
    pub(super) async fn visit_judged(
        &self,
        table: &TableRef,
        selected: EventSelection<'_>,
        put_columns: Option<&[String]>,
        zone_map_filter: Option<&rtdb_format::zone_map::ZoneMapFilter<'_>>,
        stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
        aside: Option<&mut AsideCells>,
        visit: impl FnMut(Option<&CatalogTrie>, std::result::Result<StoredEvent, RebuildReason>) -> Result<()> + Send,
    ) -> Result<()> {
        let erased = self.snapshot.lineage_erasures();
        let extra: Vec<_> = unit_mask_columns(erased, table).iter().copied()
            .filter_map(|column| {
                let requested = put_columns.map(|columns| columns.iter().any(|name| name.as_str() == column));
                reader_step::extra_mask_column(requested, column)
            })
            .collect();
        let with_units = put_columns.filter(|_| !extra.is_empty()).map(|columns| {
            let mut columns = columns.to_vec();
            columns.extend(extra.iter().map(|column| (*column).to_owned()));
            columns
        });
        let source_columns = with_units.as_deref().or(put_columns);
        let materialized = |event: StoredEvent| {
            self.storage.record_materialized_event(|| feed_event_bytes(&event).ok());
            event
        };
        self.visit_masked(table, selected, source_columns, extra, zone_map_filter, stats, aside, materialized, visit).await
    }

    pub(super) fn visit_judged_live(
        &self,
        table: &TableRef,
        selected: EventSelection<'_>,
        mut aside: Option<&mut AsideCells>,
        mut visit: impl FnMut(std::result::Result<StoredEvent, RebuildReason>) -> Result<()>,
    ) -> Result<()> {
        let erased = self.snapshot.lineage_erasures();
        for segment in self.snapshot.iter_segments(table) {
            self.visit_segment(segment, selected, false, &mut |batch, row, _| {
                let read = batch.read_event_with_put_columns(row, None);
                let judged = if batch.is_compact() {
                    Ok(self.judge(erased, table, None, read?))
                } else {
                    let ev = batch.as_event_batch();
                    let read = match aside.as_deref_mut() {
                        Some(aside) => aside.read(table, ev, row, None, read),
                        None => read,
                    };
                    let judge = |event| self.judge(erased, table, None, event);
                    crate::unread_cell::judged_row(ev, row, None, read, judge)
                }?;
                visit(judged)
            })?;
        }
        Ok(())
    }

    /// Visits each selected row with what it is judged to show. A row is read with `source_columns`, and keeps none of the
    /// columns `extra`, which only the judgment needs.
    #[allow(clippy::too_many_arguments)]
    async fn visit_masked(
        &self,
        table: &TableRef,
        selected: EventSelection<'_>,
        source_columns: Option<&[String]>,
        extra: Vec<&'static str>,
        zone_map_filter: Option<&rtdb_format::zone_map::ZoneMapFilter<'_>>,
        stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
        mut aside: Option<&mut AsideCells>,
        materialized: impl Fn(StoredEvent) -> StoredEvent + Send + Sync,
        mut visit: impl FnMut(Option<&CatalogTrie>, std::result::Result<StoredEvent, RebuildReason>) -> Result<()> + Send,
    ) -> Result<()> {
        let erased = self.snapshot.lineage_erasures();
        self.visit_source_rows(table, selected, source_columns, None, None, zone_map_filter, stats, |batch, row, trie| {
            let read = match trie {
                None => batch.read_event_with_put_columns(row, source_columns),
                Some(_) => batch.read_event(row),
            };
            let judged = if batch.is_compact() && trie.is_none() {
                Ok(self.judge(erased, table, None, materialized(read?)))
            } else {
                let ev = batch.as_event_batch();
                let read = match aside.as_deref_mut() {
                    Some(aside) => aside.read(table, ev, row, source_columns, read),
                    None => read,
                };
                let judge = |event| self.judge(erased, table, trie, materialized(event));
                crate::unread_cell::judged_row(ev, row, trie, read, judge)
            }?.map(|mut event| {
                if let StoredOperation::Put(cells) = &mut event.operation {
                    for column in &extra { let _ = cells.remove(*column); }
                }
                event
            });
            visit(trie, judged)
        }).await
    }

    fn judge(
        &self, erased: &rtdb_fold_core::erasure::LineageErasures, table: &TableRef, trie: Option<&CatalogTrie>, event: StoredEvent,
    ) -> std::result::Result<StoredEvent, RebuildReason> {
        let event = match trie {
            None => event,
            Some(trie) => trie.clip_event(event).ok_or(RebuildReason::Capped)?,
        };
        let event = masked_stored_event(erased, table, event).ok_or(RebuildReason::Masked)?;
        if self.admits(&event) { Ok(event) } else { Err(RebuildReason::Above) }
    }

    fn open_feed_event(
        &self,
        masks: &rtdb_fold_core::erasure::LineageErasures,
        table: &TableRef,
        batch: SourceBatch<'_>,
        row: usize,
        trie: Option<&CatalogTrie>,
        nominating: bool,
        names: Option<&[String]>,
    ) -> Result<(Option<StoredEvent>, Arc<MemoryReservation>)> {
        let lease = batch.reserve_event_read(row, names, &self.memory)?;
        let event = batch.read_event_with_put_columns(row, names)?;
        self.storage.record_feed_event(nominating, || feed_event_bytes(&event).ok());
        let clipped = match trie {
            Some(source) => source.clip_event(event),
            None => Some(event),
        };
        Ok((clipped.and_then(|event| masked_feed_event(masks, table, event)), lease))
    }

    #[allow(clippy::too_many_arguments)]
    fn probe_feed_put(
        &self,
        masks: &rtdb_fold_core::erasure::LineageErasures,
        table: &TableRef,
        header: EventHeader,
        batch: SourceBatch<'_>,
        row: usize,
        trie: Option<&CatalogTrie>,
        identity: &[String],
        nominating: bool,
        visit: &mut Visit<'_>,
    ) -> Result<bool> {
        let version = header.version();
        let has_slot = masks.slot(table, header.iid, header.system_from, version.transaction_version().0, version.ordinal()).is_some();
        if !reader_step::feed_probe_required(identity.len(), has_slot) { return Ok(false); }
        let (probe, _lease) = self.open_feed_event(masks, table, batch, row, trie, nominating, Some(identity))?;
        let Some(event) = probe else { return Ok(true) };
        if matches!(event.operation, StoredOperation::Put(_)) { return Ok(false); }
        visit(event)?;
        Ok(true)
    }

    #[allow(clippy::too_many_arguments)]
    fn visit_feed_row(
        &self,
        masks: &rtdb_fold_core::erasure::LineageErasures,
        table: &TableRef,
        selected: EventSelection<'_>,
        columns: Option<&[String]>,
        identity: &[String],
        nominating: bool,
        batch: SourceBatch<'_>,
        row: usize,
        trie: Option<&CatalogTrie>,
        visit: &mut Visit<'_>,
    ) -> Result<()> {
        self.storage.record_feed_visit(nominating);
        let header = batch.header(row)?;
        if !self.admits_header(header) || (nominating && header.op != EventOp::Put) { return Ok(()); }
        if header.op == EventOp::Put
            && self.probe_feed_put(masks, table, header, batch, row, trie, identity, nominating, visit)?
        {
            return Ok(());
        }
        if feed_row_outside_intervals(selected, batch, row)? { return Ok(()); }
        let (event, _lease) = self.open_feed_event(masks, table, batch, row, trie, nominating, columns)?;
        if let Some(event) = event { visit(event)?; }
        Ok(())
    }

    /// The page projection is a physical optimization. Also constrain row decoding for
    /// live batches and any file layout that returned a wider page.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn visit_feed(
        &self, table: &TableRef, selected: EventSelection<'_>, cold: &[CatalogTrie],
        columns: Option<&[String]>, identity: &[String], visit: &mut Visit<'_>,
    ) -> Result<()> {
        let masks = self.snapshot.lineage_erasures();
        let nominating = matches!(selected, EventSelection::Intervals { .. });
        self.visit_source_rows(table, selected, columns, Some(cold), None, None, None, |batch, row, trie| {
            self.visit_feed_row(masks, table, selected, columns, identity, nominating, batch, row, trie, visit)
        }).await
    }

    /// Gives each row of `span` that a commit of `window` changed, by the headers of its versions alone. A row can come more
    /// than once. A file whose last commit lies before the window stays closed.
    pub(super) async fn visit_changed(
        &self, table: &TableRef, span: (Iid, Iid), cold: &[CatalogTrie], identity: &[String], window: super::feed::FeedWindow,
        changed: &mut (dyn FnMut(Iid) -> Result<()> + Send + '_),
    ) -> Result<()> {
        let selected = EventSelection::Span(span.0, span.1);
        self.visit_source_rows(table, selected, Some(identity), Some(cold), Some(window.since), None, None, |batch, row, trie| {
            self.storage.record_feed_visit(true);
            let header = batch.header(row)?;
            if !self.admits_header(header) { return Ok(()); }
            let Some(header) = trie.map_or(Some(header), |file| file.clip_header(header)) else { return Ok(()) };
            if window.tells(header.position) { changed(header.iid)?; }
            Ok(())
        }).await
    }

    /// Notes a row that a read of captured files took from the live index.
    fn note_live_route(&self, captured: bool, bytes: usize) {
        if captured { self.storage.record_live_route(bytes); }
    }

    /// The live directory lists keys, not versions. Probe small unions against the
    /// segment itself so masks, cut checks and nomination multiplicity still apply.
    fn visit_segment(
        &self, segment: &crate::live::LiveTable, selected: EventSelection<'_>, captured: bool,
        visit: &mut impl FnMut(SourceBatch<'_>, usize, Option<&CatalogTrie>) -> Result<()>,
    ) -> Result<()> {
        let mut candidates = [Iid::MIN; 8];
        let nominated = self.nominate(segment, selected, &mut candidates)?;
        let sparse = nominated.and_then(|count| candidates.get(..count));
        if let Some(iids) = sparse.or_else(|| selected.small_points()) {
            for &iid in iids {
                for located in segment.iid_sources(iid, &self.memory)? {
                    let (_, row) = located?;
                    self.note_live_route(captured, size_of::<EventHeader>());
                    visit(SourceBatch::Live(&row.batch), row.row, None)?;
                }
            }
            return Ok(());
        }
        for row in segment.ordered_events()? {
            self.note_live_route(captured, size_of::<EventHeader>());
            if selected.meets(row.header.iid, row.header.iid) {
                visit(SourceBatch::Live(&row.source.batch), row.source.row, None)?;
            }
        }
        Ok(())
    }

    /// Puts the ids of a small union of places into `candidates` and gives their number. `None` where the directory of the
    /// segment does not answer for them, or where they are too many.
    fn nominate(
        &self, segment: &crate::live::LiveTable, selected: EventSelection<'_>, candidates: &mut [Iid; 8],
    ) -> Result<Option<usize>> {
        let EventSelection::Intervals { keys, .. } = selected else { return Ok(None) };
        let unbounded = keys.iter().any(|(lo, hi)| lo.is_empty() && hi.is_empty());
        if !reader_w30_step::directory_answers(segment.has_binary_keys(), unbounded) { return Ok(None); }
        let mut count = 0;
        for &(lo, hi) in keys {
            let Some(next) = self.nominate_range(segment, selected, (lo, hi), candidates, count)? else { return Ok(None) };
            count = next;
        }
        Ok(Some(count))
    }

    fn nominate_range(
        &self, segment: &crate::live::LiveTable, selected: EventSelection<'_>, (lo, hi): (&[u8], &[u8]),
        candidates: &mut [Iid; 8], mut count: usize,
    ) -> Result<Option<usize>> {
        let _bounds = self.memory.reserve(reader_w30_step::bounds_bytes(lo.len(), hi.len()))?;
        for (key, iid) in segment.binary_ids(lo, hi) {
            self.storage.record_live_route(key.len().saturating_add(size_of::<Iid>()));
            let held = candidates.iter().take(count).any(|held| *held == iid);
            if !reader_w30_step::is_nominated(selected.meets(iid, iid), held) { continue; }
            let Some(next) = reader_w30_step::with_candidate(count, candidates.len()) else { return Ok(None) };
            if let Some(free) = candidates.get_mut(count) { *free = iid; }
            count = next;
        }
        Ok(Some(count))
    }

    /// Keep the funded source page alive while the caller opens the selected row.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn visit_source_rows(
        &self, table: &TableRef, selected: EventSelection<'_>, source_columns: Option<&[String]>,
        captured_cold: Option<&[CatalogTrie]>, written_after: Option<u64>,
        zone_map_filter: Option<&rtdb_format::zone_map::ZoneMapFilter<'_>>,
        mut stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
        mut visit: impl FnMut(SourceBatch<'_>, usize, Option<&CatalogTrie>) -> Result<()> + Send,
    ) -> Result<()> {
        let written_after = written_after.map(Version);
        for segment in self.snapshot.iter_segments(table) {
            self.visit_segment(segment, selected, captured_cold.is_some(), &mut visit)?;
        }
        let Some(entry) = self.snapshot.table_entry(table) else { return Ok(()); };
        use crate::persisted::{page_reader, point_routes::Files};
        let evidence = &self.snapshot.live().point_routes;
        let pool = self.storage.read_memory();
        let loaded;
        let cold_tries: &[CatalogTrie] = if let Some(tries) = captured_cold {
            tries
        } else if self.snapshot.cold_archive(table).is_some() {
            loaded = Box::pin(self.load_cold(table, selected)).await?;
            loaded.as_slice()
        } else {
            &[]
        };
        let files = self.files(table, selected.point())?.into_iter().chain(cold_tries.iter()).map(|trie| {
            let partition = captured_cold.is_some().then(|| path_range(trie.key.part())).transpose()?;
            Ok::<_, Anomaly>(SeenFile { trie, partition, evidence, pool, files: Files::of(trie) })
        }).collect::<Result<Vec<_>>>()?;
        let wanted = Wanted { read: &selected, points: selected.small_points(), after: written_after };
        for SeenFile { trie, files, .. } in kept(files, &wanted) {
            let check = || if self.cancellation.is_cancelled() { Err(page_reader::point_cancelled()) } else { Ok(()) };
            check()?;
            let routed = Box::pin(page_reader::route_pages(self.storage, &self.memory, check, &entry.slug, trie,
                |first, last| selected.meets(first, last))).await?;
            Box::pin(self.visit_routed(trie, files, routed, selected, source_columns, zone_map_filter, stats.as_deref_mut(), &mut visit)).await?;
        }
        Ok(())
    }

    /// The archived files in the window of the read that can hold one of its points.
    async fn load_cold(&self, table: &TableRef, selected: EventSelection<'_>) -> Result<Vec<CatalogTrie>> {
        crate::persisted::cold_manifests::matching_cold_tries(
            &self.snapshot, self.storage, &self.memory, table, self.effective_cold_window(), Version(0),
            |entry| Ok(selected.small_points().is_none_or(|iids| iids.iter().any(|&iid| entry.matches_iid(iid)))),
            None,
        ).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn visit_routed(
        &self, trie: &CatalogTrie, files: Option<crate::persisted::point_routes::Files>,
        mut routed: crate::persisted::page_reader::RoutedPages, selected: EventSelection<'_>, source_columns: Option<&[String]>,
        zone_map_filter: Option<&rtdb_format::zone_map::ZoneMapFilter<'_>>,
        stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
        visit: &mut (impl FnMut(SourceBatch<'_>, usize, Option<&CatalogTrie>) -> Result<()> + Send),
    ) -> Result<()> {
        if let EventSelection::Intervals { keys, .. } = selected {
            routed.retain_feed_keys(trie, &self.memory, keys).await?;
        }
        let evidence = &self.snapshot.live().point_routes;
        // Do not publish negative point-route evidence when a caller-scoped zone-map filter prunes pages.
        let mut learning = if zone_map_filter.is_none() {
            learned_route(evidence, self.storage.read_memory(), selected, files, trie, &routed)
        } else {
            None
        };
        crate::persisted::page_reader::visit_routed_rows(
            routed, &self.memory, &self.cancellation, selected, source_columns, learning.as_mut(),
            zone_map_filter, stats, self.prefetch,
            |batch, row| visit(SourceBatch::Page(batch), row, Some(trie)),
        ).await?;
        if let Some(route) = learning { evidence.publish(route); }
        Ok(())
    }

}

mod range_reads {
    use super::*;

    impl<'a> Reader<'a> {
        pub(in crate::persisted::read_set) fn events_live(
            &self, table: &TableRef, span: (Iid, Iid), charge: &mut ChargeEvent<'_>,
        ) -> Result<Vec<StoredEvent>> {
            let mut events = Vec::new();
            self.visit_judged_live(table, EventSelection::Span(span.0, span.1), None, |row| {
                let Ok(event) = row else { return Ok(()) };
                charge(&event)?;
                if events.is_empty() {
                    events.reserve_exact(1);
                }
                events.push(event);
                Ok(())
            })?;
            newest_first(&mut events);
            Ok(events)
        }

        pub(in crate::persisted::read_set) fn point_histories_live(
            &self, table: &TableRef, iids: &[Iid], aside: &mut AsideCells, charge: &mut ChargeEvent<'_>,
        ) -> Result<Vec<Vec<StoredEvent>>> {
            let _scratch = self.memory.reserve(iids.len().saturating_mul(size_of::<Iid>() + size_of::<Vec<StoredEvent>>()))?;
            let mut histories = vec![Vec::new(); iids.len()];
            self.visit_judged_live(table, EventSelection::Selected(iids), Some(aside), |row| {
                let Ok(event) = row else { return Ok(()) };
                charge(&event)?;
                history_of(iids, &mut histories, &event.iid)?.push(event);
                Ok(())
            })?;
            for events in &mut histories {
                newest_first(events);
            }
            Ok(histories)
        }

        /// Every version of the entities in `span` at or below the cut, newest first.
        pub(in crate::persisted::read_set) async fn events(&self, table: &TableRef, span: (Iid, Iid), charge: &mut ChargeEvent<'_>) -> Result<Vec<StoredEvent>> {
            let mut events = Vec::new();
            self.visit(table, span, &mut |event| {
                charge(&event)?;
                if events.is_empty() {
                    events.reserve_exact(1);
                }
                events.push(event);
                Ok(())
            }).await?;
            newest_first(&mut events);
            Ok(events)
        }

        /// Every version of each of `iids` at or below the cut, newest first. The ids are distinct and increasing, and share one
        /// walk of the files and one decoding of each page. A cell that no reader decodes is left out of its put and noted in `aside`.
        pub(in crate::persisted::read_set) async fn point_histories(
            &self, table: &TableRef, iids: &[Iid], aside: &mut AsideCells, charge: &mut ChargeEvent<'_>,
        ) -> Result<Vec<Vec<StoredEvent>>> {
            let _scratch = self.memory.reserve(iids.len().saturating_mul(size_of::<Iid>() + size_of::<Vec<StoredEvent>>()))?;
            let mut histories = vec![Vec::new(); iids.len()];
            self.visit_judged(table, EventSelection::Selected(iids), None, None, None, Some(aside), |_, row| {
                let Ok(event) = row else { return Ok(()) };
                charge(&event)?;
                history_of(iids, &mut histories, &event.iid)?.push(event);
                Ok(())
            }).await?;
            for events in &mut histories {
                newest_first(events);
            }
            Ok(histories)
        }

        pub(in crate::persisted::read_set) async fn visit_identities(
            &self, table: &TableRef, mut visit: impl FnMut(Iid, Option<&[u8]>) -> Result<()> + Send,
        ) -> Result<()> {
            let identity_column = ["_id".to_owned()];
            self.visit_selected(table, EventSelection::Span(Iid::MIN, Iid::MAX), Some(&identity_column), &mut |event| {
                let StoredOperation::Put(cells) = &event.operation else { return Ok(()) };
                let Some(id) = cells.get("_id") else { return Ok(()) };
                let bytes = index_key(id);
                visit(event.iid, bytes)
            }).await
        }

        /// The storage key of each of `iids`, which are distinct and increasing, as a version the erase masks leave names it.
        /// An identity with no such version is left out: its row is erased, or this history no longer holds it.
        pub(in crate::persisted::read_set) async fn stored_keys(&self, table: &TableRef, iids: &[Iid]) -> Result<BTreeMap<Iid, Vec<u8>>> {
            let mut held = 4096_usize;
            let mut scratch = self.memory.reserve(held)?;
            let mut keys = BTreeMap::new();
            self.visit_selected(table, EventSelection::Selected(iids), Some(&["_id".to_owned()]), &mut |event| {
                if keys.contains_key(&event.iid) { return Ok(()); }
                let StoredOperation::Put(cells) = &event.operation else { return Ok(()); };
                let Some(key) = binary_cell(cells.get("_id")).map(<[u8]>::to_vec) else { return Ok(()); };
                held = held.saturating_add(key.len() + size_of::<(Iid, Vec<u8>)>());
                grow(&mut scratch, held)?;
                keys.insert(event.iid, key);
                Ok(())
            }).await?;
            Ok(keys)
        }

        /// Single-pass synchronous whole-table range scan for live-only tables without
        /// lineage erasures (e.g. cold `sys.definitions` prefetch on an unflushed database).
        pub(in crate::persisted::read_set) fn whole_range_live(
            &self, table: &TableRef, charge: &mut ChargeEvent<'_>,
        ) -> Result<RangeEntries> {
            let mut by_iid = BTreeMap::<Iid, (Option<Vec<u8>>, Vec<StoredEvent>)>::new();
            self.visit_judged_live(table, EventSelection::Span(Iid::MIN, Iid::MAX), None, |judged| {
                let Ok(event) = judged else { return Ok(()); };
                let entry = by_iid.entry(event.iid).or_insert_with(|| (None, Vec::new()));
                if entry.0.is_none()
                    && let StoredOperation::Put(cells) = &event.operation
                    && let Some(id_cell) = cells.get("_id")
                    && let Ok(id) = id_cell.owned_entity_id()
                    && let EntityId::Binary(bytes) = id
                {
                    entry.0 = Some(bytes);
                }
                entry.1.push(event);
                Ok(())
            })?;
            let mut entries = Vec::with_capacity(by_iid.len());
            for (_, (key, mut events)) in by_iid {
                let Some(key) = key else { continue; };
                for event in &events {
                    charge(event)?;
                }
                newest_first(&mut events);
                entries.push((key, events));
            }
            entries.sort_by(|left, right| left.0.cmp(&right.0));
            Ok(entries)
        }

        pub(in crate::persisted::read_set) async fn ranges(
            &self, table: &TableRef, bounds: &[(&[u8], &[u8])], charge: &mut ChargeEvent<'_>,
        ) -> Result<Vec<RangeEntries>> {
            let mut held = 4096usize.saturating_add(bounds.len().saturating_mul(96));
            let mut scratch = self.memory.reserve(held)?;
            let mut nominations = vec![BTreeMap::<Iid, (Vec<u8>, Vec<StoredEvent>)>::new(); bounds.len()];
            self.visit_identities(table, |iid, bytes| {
                nominate_range_row(table, bounds, iid, bytes, &mut nominations, &mut held, &mut scratch)
            }).await?;
            let mut results = Vec::with_capacity(bounds.len());
            for entries in nominations {
                results.push(self.range_history(table, entries, &mut scratch, held, charge).await?);
            }
            Ok(results)
        }

        pub(in crate::persisted::read_set) async fn range_history(
            &self, table: &TableRef, mut entries: BTreeMap<Iid, (Vec<u8>, Vec<StoredEvent>)>, scratch: &mut Arc<MemoryReservation>,
            held: usize, charge: &mut ChargeEvent<'_>,
        ) -> Result<RangeEntries> {
            // A wide range shares a second table pass rather than decoding the same
            // live segments and Arrow file pages once per matching entity.
            if reader_step::range_uses_shared_pass(entries.len()) {
                grow(scratch, held.saturating_add(entries.len().saturating_mul(size_of::<Iid>())))?;
                let iids = entries.keys().copied().collect::<Vec<_>>();
                self.visit_selected(table, EventSelection::Selected(&iids), None, &mut |event| {
                    charge(&event)?;
                    entries.get_mut(&event.iid).ok_or_else(miss)?.1.push(event);
                    Ok(())
                }).await?;
                for (_, events) in entries.values_mut() {
                    newest_first(events);
                }
            } else {
                for (&iid, (_, events)) in &mut entries {
                    *events = self.events(table, (iid, iid), charge).await?;
                }
            }
            let mut entries = entries.into_values().collect::<Vec<_>>();
            entries.sort_by(|left, right| left.0.cmp(&right.0));
            Ok(entries)
        }

        pub(in crate::persisted::read_set) async fn seek(
            &self, table: &TableRef, seeks: &[KeySeek<'_>], counts: &(dyn Fn(&[StoredEvent]) -> bool + Send + Sync),
            versions: SeekVersions, allowance: Option<&mut RowWindowAllowance>, charge: &mut ChargeEvent<'_>,
        ) -> Result<RangeSeek> {
            self.seek_with_zone_map(table, seeks, counts, versions, allowance, None, None, charge).await
        }

        #[allow(clippy::too_many_arguments)]
        pub(in crate::persisted::read_set) async fn seek_with_zone_map(
            &self, table: &TableRef, seeks: &[KeySeek<'_>], counts: &(dyn Fn(&[StoredEvent]) -> bool + Send + Sync),
            versions: SeekVersions, allowance: Option<&mut RowWindowAllowance>,
            zone_map: Option<&rtdb_format::zone_map::ZoneMapQuery>,
            stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
            charge: &mut ChargeEvent<'_>,
        ) -> Result<RangeSeek> {
            let erased = self.snapshot.lineage_erasures();
            let open = |source: EventSource<'_>, row, header: EventHeader| {
                // The page holds the valid time that was written. The header holds what the cap of a fork leaves of it.
                let raw = match source {
                    EventSource::Batch(page) => page.read_event(row)?,
                    EventSource::Compact(batch) => batch.read_event(row)?,
                };
                let event = StoredEvent { valid_time: header.valid_time, ..raw };
                Ok(masked_stored_event(erased, table, event))
            };
            self.seek_projecting_with_zone_map(table, seeks, counts, versions, allowance, &open, zone_map, stats, charge).await
        }

        #[cfg(test)]
        pub(in crate::persisted::read_set) async fn seek_projecting<E: HistoryEvent + Send>(
            &self, table: &TableRef, seeks: &[KeySeek<'_>], counts: &(dyn Fn(&[E]) -> bool + Send + Sync),
            versions: SeekVersions, allowance: Option<&mut RowWindowAllowance>, open: &OpenEvent<'_, E>,
            charge: &mut ChargeEvent<'_, E>,
        ) -> Result<RangeSeek<E>> {
            self.seek_projecting_with_zone_map(table, seeks, counts, versions, allowance, open, None, None, charge).await
        }

        fn effective_seek_query<'q>(
            &self,
            zone_map: Option<&'q rtdb_format::zone_map::ZoneMapQuery>,
        ) -> Option<std::borrow::Cow<'q, rtdb_format::zone_map::ZoneMapQuery>> {
            let erased = self.snapshot.lineage_erasures();
            let (has_query, prune_closed, digests_empty) = match zone_map {
                Some(q) => (true, q.prune_closed_units, q.closed_unit_digests.is_empty()),
                None => (false, false, true),
            };
            match (reader_step::effective_seek_query_mode(has_query, prune_closed, digests_empty, erased.has_closed_units()), zone_map) {
                (reader_step::SeekQueryMode::AugmentQuery, Some(q)) => {
                    let mut augmented = q.clone();
                    augmented.closed_unit_digests = erased.closed_units().collect();
                    Some(std::borrow::Cow::Owned(augmented))
                }
                (reader_step::SeekQueryMode::BorrowQuery, Some(q)) => Some(std::borrow::Cow::Borrowed(q)),
                (reader_step::SeekQueryMode::UnrestrictedClosed, _) => Some(std::borrow::Cow::Owned(
                    rtdb_format::zone_map::ZoneMapQuery::unrestricted().with_closed_units(erased.closed_units().collect()),
                )),
                _ => None,
            }
        }

        #[allow(clippy::too_many_arguments)]
        pub(in crate::persisted::read_set) async fn seek_projecting_with_zone_map<E: HistoryEvent + Send>(
            &self, table: &TableRef, seeks: &[KeySeek<'_>], counts: &(dyn Fn(&[E]) -> bool + Send + Sync),
            versions: SeekVersions, allowance: Option<&mut RowWindowAllowance>, open: &OpenEvent<'_, E>,
            zone_map: Option<&rtdb_format::zone_map::ZoneMapQuery>,
            stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
            charge: &mut ChargeEvent<'_, E>,
        ) -> Result<RangeSeek<E>> {
            let mut work = OrderedWork::default();
            if seeks.is_empty() { return Ok(RangeSeek { entries: Vec::new(), work, exhausted: true }); }
            let query = self.effective_seek_query(zone_map);
            let history_query = query.as_deref().map(ZoneMapQuery::for_history_resolution).filter(|q| !q.is_unrestricted());
            let mut identity = Vec::new();
            let mut hold = WaitingKeys::new(&self.memory);
            let binary_tag = EntityId::Binary(Vec::new()).handle_parts(&mut [0; 8]).0;
            let live = self.live_names(table, seeks, allowance.is_some(), &mut identity, &mut work, &mut hold)?;
            let bounds = self.seek_bounds(table, seeks)?;
            let point = match bounds.as_slice() {
                [range] if range.start() == range.end() => Some(*range.start()),
                _ => None,
            };
            let cold = if self.snapshot.cold_archive(table).is_some() {
                Box::pin(self.resolve_cold_files(table, point)).await?
            } else {
                Vec::new()
            };
            let tries = self.seek_files(table, &cold, &bounds)?;
            let mut keyed = if tries.is_empty() {
                Vec::new()
            } else {
                if identity.is_empty() {
                    self.populate_identity(table, &mut identity);
                }
                Box::pin(self.open_history_files(table, &tries)).await?
            };
            let mut read = ProjectedSeek {
                reader: self, table, tries: &tries, binary_tag, live, identity: &identity, hold, work, versions,
                compiled: compile_for_files(&keyed, query.as_deref()), has_query: query.is_some(), history_query,
                decoded: BTreeMap::new(), counts, open, charge, stats, allowance,
            };
            read.run_ranges(seeks, &bounds, &mut keyed).await
        }

        fn populate_identity(&self, table: &TableRef, identity: &mut Vec<String>) {
            let mask_cols = unit_mask_columns(self.snapshot.lineage_erasures(), table);
            identity.reserve(1 + mask_cols.len());
            identity.push("_id".to_owned());
            identity.extend(mask_cols.iter().map(|column| (*column).to_owned()));
        }

        fn live_names(
            &self, table: &TableRef, seeks: &[KeySeek<'_>], windowed: bool, identity: &mut Vec<String>,
            work: &mut OrderedWork, hold: &mut WaitingKeys<'_>,
        ) -> Result<LiveNames> {
            use reader_step::LiveNameMode;
            let binary = seeks.iter().all(|seek| seek.binary_payload().is_some());
            let ordered = self.snapshot.iter_segments(table).all(|segment| segment.has_binary_keys());
            match reader_step::live_name_mode_step(binary, ordered, windowed) {
                LiveNameMode::Ordered => return Ok(LiveNames::Ordered),
                LiveNameMode::Exhausted => return Err(row_window_exhausted()),
                LiveNameMode::Collect => {}
            }
            if identity.is_empty() {
                self.populate_identity(table, identity);
            }
            let mut names = Vec::new();
            for segment in self.snapshot.iter_segments(table) {
                work.versions = work.versions.saturating_add(u64::from(segment.row_count()));
                self.collect_live_names(table, segment, identity, hold, &mut names)?;
            }
            Ok(LiveNames::Collected(names))
        }

        fn collect_live_names(
            &self, table: &TableRef, segment: &LiveTable, identity: &[String], hold: &mut WaitingKeys<'_>,
            names: &mut Vec<(Value, Iid)>,
        ) -> Result<()> {
            use reader_step::LiveNameRead;
            let erased = self.snapshot.lineage_erasures();
            for row in segment.ordered_events()? {
                let read = reader_step::live_name_read_step(
                    row.header.op == EventOp::Put, self.admits_header(row.header), identity.len(),
                );
                match read {
                    LiveNameRead::Skip => continue,
                    LiveNameRead::IdOnly => {
                        if crate::erasure::hides_put_header_when_unmasked(erased, table, row.header) { continue; }
                        let Some(id) = row.source.batch.read_put_cell(row.source.row, "_id")? else { continue };
                        hold.add(0)?;
                        names.push((id, row.header.iid));
                    }
                    LiveNameRead::WithUnits => {
                        let event = row.source.batch.read_event_with_put_columns(row.source.row, Some(identity))?;
                        let id = event.operation.document().and_then(|cells| cells.get("_id"));
                        let Some(id) = reader_step::masked_live_name_step(
                            id, hides_stored_event(erased, table, &event), self.admits(&event),
                        ) else { continue };
                        hold.add(0)?;
                        names.push((id.clone(), event.iid));
                    }
                }
            }
            Ok(())
        }

        fn seek_bounds(&self, table: &TableRef, seeks: &[KeySeek<'_>]) -> Result<Vec<RangeInclusive<Iid>>> {
            let row_iids = self.snapshot.row_iids(table)?;
            Ok(seeks.iter().map(|seek| match seek.binary_payload() {
                Some((lo, hi)) => super::super::feed::feed_iid_bounds(&row_iids, lo, (!hi.is_empty()).then_some(hi)),
                None => Iid::MIN..=Iid::MAX,
            }).collect())
        }

        fn seek_files<'s>(
            &'s self, table: &TableRef, cold: &'s [CatalogTrie], bounds: &[RangeInclusive<Iid>],
        ) -> Result<Vec<&'s CatalogTrie>> {
            let mut tries = self.history_files(table)?;
            tries.extend(cold.iter());
            let windows: Vec<_> = bounds.iter().map(|range| (*range.start(), *range.end())).collect();
            tries.retain(|trie| page_choice::file_meets(path_range(trie.key.part()).ok(), trie.iids.map(|ids| ids.bounds()), &windows));
            Ok(tries)
        }

        /// The rows of a page with a put whose whole valid time a delete on the same page took, for a read of standing versions.
        /// Such a put shows nothing, and a page of rows needs no key of it: a version that shows is named where it stands. A page
        /// has the newer versions of a row first, so the last delete met is the one to ask.
        pub(super) fn hidden_on_page(&self, trie: &CatalogTrie, events: &EventBatch) -> Result<BTreeSet<usize>> {
            let (mut hidden, mut delete) = (BTreeSet::new(), None);
            if !self.standing { return Ok(hidden); }
            for row in 0..events.len() {
                let Some(header) = trie.clip_header(events.header(row)?) else { continue };
                if !self.admits_header(header) { continue; }
                track_hidden_row(header, row, &mut delete, &mut hidden);
            }
            Ok(hidden)
        }

        fn decoded_row_nominee(
            &self,
            table: &TableRef,
            events: &EventBatch,
            row: usize,
            seek: &KeySeek<'_>,
            window: Option<&RowWindowAllowance>,
            given: &BTreeSet<[u8; 16]>,
        ) -> Result<Option<Named>> {
            let event = events.read_event(row)?;
            if hides_stored_event(self.snapshot.lineage_erasures(), table, &event) { return Ok(None); }
            let StoredOperation::Put(cells) = &event.operation else { return Ok(None) };
            let Some(id) = (match window { Some(w) => Some(w.nomination_id(cells.get("_id"))?), None => cells.get("_id") }) else {
                return Ok(None);
            };
            if given.contains(&event.iid.0) { return Ok(None); }
            Ok(seek.nominee(table, id, event.iid)?.map(|(key, iid)| (key, iid.0)))
        }

        /// The key that row `row` of a page nominates in the range of `seek`: that of a put the read admits, which its
        /// header tells. With `raw` the header and the bytes of the id tell the rest, and the row is not decoded.
        #[allow(clippy::too_many_arguments)]
        pub(super) fn nominee_of_row(
            &self, table: &TableRef, trie: &CatalogTrie, events: &EventBatch, row: usize, seek: &KeySeek<'_>, raw: Option<&HeaderRange<'_>>,
            window: Option<&RowWindowAllowance>, given: &BTreeSet<[u8; 16]>,
        ) -> Result<Option<Named>> {
            let Some(header) = trie.clip_header(events.header(row)?) else { return Ok(None); };
            if header.op != EventOp::Put || !self.admits_header(header) { return Ok(None); }
            if let Some(range) = raw && let Some(id) = events.put_binary_cell(row, "_id")? {
                let tag = EntityId::Binary(Vec::new()).handle_parts(&mut [0; 8]).0;
                let hidden = crate::erasure::hides_put_header(self.snapshot.lineage_erasures(), table, header, range);
                return Ok(range.key(tag, id, hidden, given.contains(&header.iid.0)).map(|key| (key, header.iid.0)));
            }
            self.decoded_row_nominee(table, events, row, seek, window, given)
        }

        /// Resolves visible or retained histories directly for sorted, deduplicated physical [`Iid`]s
        /// without running a Pass-1 `_id` nomination scan, loading each overlapping persisted leaf page
        /// at most once with optional `RTDBDIR3` zone-map pruning and put-column projection.
        #[allow(clippy::too_many_arguments)]
        pub(in crate::persisted::read_set) async fn seek_iids_projecting_with_zone_map<E: HistoryEvent + Send>(
            &self,
            table: &TableRef,
            iids: &[Iid],
            put_columns: Option<&[String]>,
            versions: SeekVersions,
            open: &OpenEvent<'_, E>,
            zone_map: Option<&rtdb_format::zone_map::ZoneMapQuery>,
            mut stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
            charge: &mut ChargeEvent<'_, E>,
        ) -> Result<(Vec<Vec<E>>, OrderedWork)> {
            if iids.is_empty() {
                return Ok((Vec::new(), OrderedWork::default()));
            }
            debug_assert!(iids.is_sorted_by(|left, right| left < right), "seek_iids requires sorted, deduplicated IIDs");
            let erased = self.snapshot.lineage_erasures();
            // No nomination pass here. Closed units still cover older versions.
            let history_query = zone_map
                .map(rtdb_format::zone_map::ZoneMapQuery::for_history_resolution)
                .filter(|q| !q.is_unrestricted());
            let with_units = with_mask_columns(erased, table, put_columns);
            let source_columns = with_units.as_deref().or(put_columns);

            let cold_tries = self.resolve_cold_files(table, None).await?;
            let rows = Rows::Each(iids);
            let tries = self.history_files_for(table, &cold_tries, rows)?;
            let mut keyed = self.open_history_files(table, &tries).await?;
            for opened in &mut keyed {
                if opened.pages.iter().any(|page| rows.meet(page.iids)) {
                    opened.ensure_open(&self.memory).await?;
                }
            }
            let mut decoded = BTreeMap::<(usize, usize), u64>::new();
            let (histories, live_versions) = self.seek_histories_opened(
                table,
                &tries,
                &keyed,
                iids,
                source_columns,
                &mut decoded,
                versions,
                open,
                charge,
                history_query.as_ref(),
                stats.as_deref_mut(),
            ).await?;
            let work = OrderedWork {
                pages: decoded.len() as u64,
                versions: decoded.values().copied().fold(live_versions, reader_w29_step::add_versions),
            };
            Ok((histories, work))
        }

        fn iid_prefix_live_segments(
            &self,
            table: &TableRef,
            (lo, hi): (Iid, Iid),
            columns: &[String],
            found: &mut FirstIds,
        ) -> Result<()> {
            for segment in self.snapshot.iter_segments(table) {
                let walked = segment.trie().try_visit_leaves(|leaf| {
                    self.iid_prefix_live_leaf(table, segment.as_ref(), leaf, (lo, hi), columns, found)
                });
                if let Err(Some(error)) = walked { return Err(error); }
            }
            Ok(())
        }

        fn iid_prefix_live_leaf(
            &self,
            table: &TableRef,
            segment: &LiveTable,
            leaf: &rtdb_format::trie::Leaf,
            (lo, hi): (Iid, Iid),
            columns: &[String],
            found: &mut FirstIds,
        ) -> std::result::Result<(), Option<Anomaly>> {
            let (first, last) = rtdb_format::metadata::iid_path::path_range(leaf.path()).map_err(Some)?;
            if first > hi || found.passes(number(first)) { return Err(None); }
            if last < lo { return Ok(()); }
            let merged;
            let rows = if leaf.pending().is_empty() {
                leaf.data()
            } else {
                merged = leaf.sorted_rows_in(segment, &self.memory).map_err(Some)?;
                merged.0.as_slice()
            };
            let start = if first < lo {
                rtdb_storage_encoding::algebra::cut::try_partition_places(0, rows.len(), |index| {
                    segment.header(*numbered(rows, index, miss)?).map(|header| header.iid < lo)
                }).map_err(Some)?
            } else { 0 };
            for &row in rows.iter().skip(start) {
                let position = segment.locate(row).map_err(Some)?;
                let (batch, slot) = segment.batch_at(position).map_err(Some)?;
                let header = batch.header(slot as usize).map_err(Some)?;
                if header.iid > hi || found.passes(number(header.iid)) { return Err(None); }
                self.consider_prefix_event(table, found, header, columns, || {
                    batch.read_event_with_put_columns(slot as usize, Some(columns))
                }).map_err(Some)?;
            }
            Ok(())
        }

        fn consider_prefix_event(
            &self, table: &TableRef, found: &mut FirstIds, header: EventHeader, columns: &[String],
            read: impl FnOnce() -> Result<StoredEvent>,
        ) -> Result<()> {
            if header.op != EventOp::Put || !self.admits_header(header) { return Ok(()); }
            let erased = self.snapshot.lineage_erasures();
            let hidden = if columns.is_empty() {
                crate::erasure::hides_put_header_when_unmasked(erased, table, header)
            } else {
                let event = StoredEvent { valid_time: header.valid_time, ..read()? };
                hides_stored_event(erased, table, &event)
            };
            if !hidden { found.take(number(header.iid)); }
            Ok(())
        }

        fn scan_prefix_page(
            &self, table: &TableRef, (lo, hi): (Iid, Iid), source: &CatalogTrie, (events, sorted): (&EventBatch, bool),
            columns: &[String], found: &mut FirstIds,
        ) -> Result<()> {
            let headers = events.header_reader()?;
            let keys = headers.plain_iids().filter(|keys| sorted && keys.len() == events.len());
            let rows = keys.map_or(0..events.len(), |keys| crate::persisted::page_reader::ordered_span(keys, 0, lo, hi));
            for row in rows {
                let iid = headers.iid(row)?;
                if found.passes(number(iid)) {
                    if keys.is_some() { break; }
                    continue;
                }
                if iid < lo || iid > hi { continue; }
                let Some(header) = source.clip_header(headers.get(row)?) else { continue; };
                self.consider_prefix_event(table, found, header, columns, || events.read_event_with_put_columns(row, Some(columns)))?;
            }
            Ok(())
        }

        /// Finds the first distinct admitted puts, skipping file pages past the settled IID frontier.
        pub(in crate::persisted::read_set) async fn iid_prefix(
            &self, table: &TableRef, (lo, hi): (Iid, Iid), tries: &[&CatalogTrie],
            keyed: &mut [crate::persisted::page_reader::KeyedTrie], wanted: usize,
        ) -> Result<Vec<Iid>> {
            let columns: Vec<_> = unit_mask_columns(self.snapshot.lineage_erasures(), table).iter().map(|c| (*c).to_owned()).collect();
            let _scratch = self.memory.reserve(wanted.saturating_mul(64))?;
            let mut found = FirstIds::new(wanted);
            self.iid_prefix_live_segments(table, (lo, hi), &columns, &mut found)?;
            let pages = collect_prefix_pages(keyed, Looks { named: true, ..self.looks(Rows::Between(lo, hi)) });
            for (first, trie, page, row) in pages {
                if found.passes(number(first)) { break; }
                if row.is_some_and(|row| found.holds(number(row))) { continue; }
                let source = numbered(tries, trie, miss)?;
                let (events, sorted, _charge) = numbered_mut(keyed, trie)?.event_page_with_order(page, &self.memory, Some(&columns)).await?;
                self.scan_prefix_page(table, (lo, hi), source, (&events, sorted), &columns, &mut found)?;
            }
            Ok(found.into_ids().into_iter().map(|id| Iid(id.to_be_bytes())).collect())
        }

        pub(in crate::persisted::read_set) fn projection<'p, T>(
            &'p self, table: &'p TableRef, project: &'p (impl Fn(&EventRef<'_>) -> Result<Option<T>> + Sync),
        ) -> impl Fn(EventSource<'_>, usize, EventHeader) -> Result<Option<ProjectedEvent<T>>> + Send + Sync + 'p {
            move |source, row, mut header| {
                let page = source.event_batch();
                let event = page.borrow_event(row)?;
                let erased = self.snapshot.lineage_erasures();
                let Some(op) = crate::erasure::masked_arrow_event_op(erased, table, header, &event, &self.memory)? else {
                    return Ok(None);
                };
                header.op = op;
                let put = if op == EventOp::Put { project(&event)? } else { None };
                Ok(Some(ProjectedEvent { header, put }))
            }
        }

        pub(in crate::persisted::read_set) fn projection_with_compact<'p, T>(
            &'p self,
            table: &'p TableRef,
            project: &'p (impl Fn(&EventRef<'_>) -> Result<Option<T>> + Sync),
            project_compact: &'p (impl Fn(&crate::live::IndexBatch, usize, EventHeader) -> Result<Option<T>> + Sync),
        ) -> impl Fn(EventSource<'_>, usize, EventHeader) -> Result<Option<ProjectedEvent<T>>> + Send + Sync + 'p {
            move |source, row, mut header| {
                let erased = self.snapshot.lineage_erasures();
                match source {
                    EventSource::Compact(batch) => {
                        let Some(op) = crate::erasure::masked_batch_event_op(erased, table, batch, row, header, &self.memory)? else {
                            return Ok(None);
                        };
                        header.op = op;
                        let put = if op == EventOp::Put { project_compact(batch, row, header)? } else { None };
                        Ok(Some(ProjectedEvent { header, put }))
                    }
                    EventSource::Batch(page) => {
                        let event = page.borrow_event(row)?;
                        let Some(op) = crate::erasure::masked_arrow_event_op(erased, table, header, &event, &self.memory)? else {
                            return Ok(None);
                        };
                        header.op = op;
                        let put = if op == EventOp::Put { project(&event)? } else { None };
                        Ok(Some(ProjectedEvent { header, put }))
                    }
                }
            }
        }
    }
}

mod history_reads {
    use super::*;

    fn charge_live_header(allowance: &mut Option<&mut RowWindowAllowance>) {
        if let Some(window) = allowance.as_deref_mut() { window.examine_history_header(); }
    }

    /// Each segment already returns one contiguous vector in probe order.
    /// Keep the leaf handles there for the duration of planning and opening.
    struct ProbedSegment<'s> {
        table: &'s LiveTable,
        probes: Vec<(Option<Arc<crate::live::LocatedRows>>, std::ops::Range<usize>)>,
    }

    impl ProbedSegment<'_> {
        fn probe(&self, index: usize) -> Result<(Option<&crate::live::LocatedRows>, std::ops::Range<usize>)> {
            let (rows, range) = numbered(&self.probes, index, miss)?;
            Ok((rows.as_deref(), range.clone()))
        }
    }

    impl<'a> Reader<'a> {
        /// The history of each of the sorted `iids`, newest first: from the live segments, and of each file from the pages
        /// whose IID bounds may hold one of them, each version `versions` keeps charged to `charge`. Every page decoded is
        /// recorded in `decoded` with its row count.
        /// A data page is omitted once every selected key it could hold settles above the page's upper system-time bound.
        pub(in crate::persisted::read_set) async fn seek_histories<E: HistoryEvent + Send>(
            &self, table: &TableRef, tries: &[&CatalogTrie], keyed: &mut [super::super::super::page_reader::KeyedTrie], iids: &[Iid],
            decoded: &mut BTreeMap<(usize, usize), u64>, versions: SeekVersions,
            allowance: Option<&mut RowWindowAllowance>, open: &OpenEvent<'_, E>, charge: &mut ChargeEvent<'_, E>,
        ) -> Result<Vec<Vec<E>>> {
            self.seek_histories_with_zone_map(
                table, tries, keyed, iids, decoded, versions, allowance, open, charge, None, None,
            ).await
        }

        /// [`Self::seek_histories`] over the pages that `history_zone_map` does not rule out.
        #[allow(clippy::too_many_arguments)]
        pub(in crate::persisted::read_set) async fn seek_histories_with_zone_map<E: HistoryEvent + Send>(
            &self, table: &TableRef, tries: &[&CatalogTrie], keyed: &mut [super::super::super::page_reader::KeyedTrie], iids: &[Iid],
            decoded: &mut BTreeMap<(usize, usize), u64>, versions: SeekVersions,
            mut allowance: Option<&mut RowWindowAllowance>, open: &OpenEvent<'_, E>, charge: &mut ChargeEvent<'_, E>,
            history_zone_map: Option<&rtdb_format::zone_map::ZoneMapQuery>,
            stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
        ) -> Result<Vec<Vec<E>>> {
            let mut histories = iids.iter().map(|_| versions.history()).collect::<Vec<_>>();
            self.read_live_histories(table, iids, &mut histories, &mut allowance, open, charge)?;
            if !keyed.is_empty() {
                Box::pin(self.read_history_pages(
                    tries, keyed, iids, &mut histories, decoded, &mut allowance, open, charge, history_zone_map, stats,
                )).await?;
            }
            for (&iid, history) in iids.iter().zip(&mut histories) {
                if history.in_closure() {
                    Box::pin(self.read_history_closure(table, tries, keyed, iid, history, decoded, &mut allowance, open, charge)).await?;
                }
            }
            let mut histories: Vec<Vec<E>> = histories.into_iter().map(VisibleHistory::into_events).collect();
            if matches!(versions, SeekVersions::VisibleWithin(_))
                && self.snapshot.cold_archive(table).is_some_and(|archive| !archive.is_empty())
            {
                Box::pin(self.read_starts(table, iids, &mut histories, versions, decoded, allowance, open, charge)).await?;
            }
            Ok(histories)
        }

        /// Choose the window closure using headers alone, preserving the segment and ordinal of each selected row.
        fn live_positions<E: HistoryEvent>(
            &self,
            segments: &[ProbedSegment<'_>],
            probe: usize,
            history: &VisibleHistory<E>,
        ) -> Result<Option<BTreeSet<(usize, usize)>>> {
            if !history.is_narrow() {
                return Ok(None);
            }
            let mut headers = Vec::new();
            for (segment_at, segment) in segments.iter().enumerate() {
                let (Some(rows), range) = segment.probe(probe)? else { continue };
                let slice = rows.headers().get(range).ok_or_else(miss)?;
                for (ordinal, header) in slice.iter().enumerate() {
                    if self.admits_header(*header) {
                        headers.push((header, (segment_at, ordinal)));
                    }
                }
            }
            headers.sort_unstable_by_key(|&(header, place)| (std::cmp::Reverse(header.precedence()), place));
            let newest_first: Vec<_> = headers.iter().map(|&(header, _)| *header).collect();
            history.live_closure(&newest_first).map(|kept| {
                kept.into_iter().map(|position| Ok(numbered(&headers, position, miss)?.1)).collect()
            }).transpose()
        }

        fn single_segment_closure<E: HistoryEvent>(
            &self,
            rows: &crate::live::LocatedRows,
            range: std::ops::Range<usize>,
            history: &VisibleHistory<E>,
        ) -> Result<Option<BTreeSet<(usize, usize)>>> {
            if !history.is_narrow() {
                return Ok(None);
            }
            let slice = rows.headers().get(range).ok_or_else(miss)?;
            let mut headers = Vec::with_capacity(slice.len());
            for (ordinal, header) in slice.iter().enumerate() {
                if self.admits_header(*header) {
                    headers.push((header, (0usize, ordinal)));
                }
            }
            headers.sort_unstable_by_key(|&(header, place)| (std::cmp::Reverse(header.precedence()), place));
            let newest_first: Vec<_> = headers.iter().map(|&(header, _)| *header).collect();
            history.live_closure(&newest_first).map(|kept| {
                kept.into_iter().map(|position| Ok(numbered(&headers, position, miss)?.1)).collect()
            }).transpose()
        }

        fn read_single_segment_single_iid<E: HistoryEvent + Send>(
            &self, segment: &LiveTable, iid: Iid, history: &mut VisibleHistory<E>,
            allowance: &mut Option<&mut RowWindowAllowance>, open: &OpenEvent<'_, E>, charge: &mut ChargeEvent<'_, E>,
        ) -> Result<()> {
            let prepaid = self.memory.is_prepaid().then_some(&self.memory);
            let (rows, range) = segment.iid_rows(iid, prepaid)?;
            if let Some(rows) = rows.as_deref() {
                let slice = rows.headers().get(range.clone()).ok_or_else(miss)?;
                let mut best: Option<(usize, &EventHeader)> = None;
                let mut admitted_count = 0usize;
                for (offset, header) in slice.iter().enumerate() {
                    if self.admits_header(*header) {
                        admitted_count += 1;
                        if best.is_none_or(|(_, prev)| header.precedence() > prev.precedence()) {
                            best = Some((range.start + offset, header));
                        }
                    }
                }
                match best {
                    None => {}
                    Some((row_index, header)) if history.single_header_settles(header) => {
                        let has_other_selected = if admitted_count <= 1 || allowance.is_none() {
                            false
                        } else if !history.is_narrow() {
                            true
                        } else {
                            let (from, to) = history.window_bounds();
                            slice.iter().enumerate().any(|(offset, &other)| {
                                range.start + offset != row_index
                                    && self.admits_header(other)
                                    && (other.op == EventOp::Erase
                                        || (other.valid_time.lower().0 < to && from < other.valid_time.upper().0))
                            })
                        };
                        if reader_w48_step::examine_live(Some(true), true) {
                            let mut settled = false;
                            charge_live_header(allowance);
                            if history.wants(header) {
                                let pos = *numbered(rows.locations(), row_index, miss)?;
                                let (batch, row) = segment.batch_at(pos)?;
                                if let Some(event) = open(EventSource::from_index_batch(batch), row as usize, *header)? {
                                    offer(history, event, &mut |event| retain_charged(event, allowance, charge))?;
                                    settled = history.settled_system_from().is_some();
                                }
                            }
                            if settled {
                                if has_other_selected { charge_live_header(allowance); }
                            } else {
                                let closure = self.single_segment_closure(rows, range.clone(), history)?;
                                self.read_segment_history(
                                    segment, 0, Some(rows), range,
                                    closure.as_ref(), history, allowance, open, charge,
                                )?;
                            }
                        }
                    }
                    Some(_) => {
                        let closure = self.single_segment_closure(rows, range.clone(), history)?;
                        self.read_segment_history(
                            segment, 0, Some(rows), range,
                            closure.as_ref(), history, allowance, open, charge,
                        )?;
                    }
                }
            }
            history.enter_closure();
            Ok(())
        }

        fn read_live_histories<E: HistoryEvent + Send>(
            &self, table: &TableRef, iids: &[Iid], histories: &mut [VisibleHistory<E>],
            allowance: &mut Option<&mut RowWindowAllowance>, open: &OpenEvent<'_, E>, charge: &mut ChargeEvent<'_, E>,
        ) -> Result<()> {
            enum LivePlan {
                Empty,
                Single { segment: usize, row_index: usize, has_other_selected: bool },
                Closure(Option<BTreeSet<(usize, usize)>>),
            }

            if iids.is_empty() { return Ok(()); }
            if let ([iid], [history]) = (iids, &mut *histories) {
                let mut segments = self.snapshot.iter_segments(table);
                let Some(first) = segments.next() else {
                    history.enter_closure();
                    return Ok(());
                };
                if segments.next().is_none() {
                    return self.read_single_segment_single_iid(first.as_ref(), *iid, history, allowance, open, charge);
                }
            }
            let segments = self.snapshot.iter_segments(table).map(|segment| {
                Ok(ProbedSegment { table: segment.as_ref(), probes: segment.read_set_rows(iids, &self.memory)? })
            }).collect::<Result<Vec<_>>>()?;
            if segments.is_empty() {
                for history in histories { history.enter_closure(); }
                return Ok(());
            }
            let fast_single_eligible = segments.len() == 1 || allowance.is_none();
            let mut plans = Vec::with_capacity(iids.len());
            for (probe, history) in histories.iter().enumerate() {
                let plan = if fast_single_eligible {
                    let mut best: Option<(usize, usize, &EventHeader)> = None;
                    let mut admitted_count = 0usize;
                    for (segment_at, segment) in segments.iter().enumerate() {
                        let (Some(rows), range) = segment.probe(probe)? else { continue };
                        let slice = rows.headers().get(range.clone()).ok_or_else(miss)?;
                        for (offset, header) in slice.iter().enumerate() {
                            if self.admits_header(*header) {
                                admitted_count += 1;
                                if best.is_none_or(|(_, _, prev)| header.precedence() > prev.precedence()) {
                                    best = Some((segment_at, range.start + offset, header));
                                }
                            }
                        }
                    }
                    match best {
                        None => LivePlan::Empty,
                        Some((segment, row_index, header)) if history.single_header_settles(header) => {
                            let has_other_selected = if admitted_count <= 1 || allowance.is_none() {
                                false
                            } else if !history.is_narrow() {
                                true
                            } else {
                                let (from, to) = history.window_bounds();
                                let (rows, range) = numbered(&segments, segment, miss)?.probe(probe)?;
                                let slice = rows.ok_or_else(miss)?.headers().get(range.clone()).ok_or_else(miss)?;
                                slice.iter().enumerate().any(|(offset, &other)| {
                                    range.start + offset != row_index
                                        && self.admits_header(other)
                                        && (other.op == EventOp::Erase
                                            || (other.valid_time.lower().0 < to && from < other.valid_time.upper().0))
                                })
                            };
                            LivePlan::Single { segment, row_index, has_other_selected }
                        }
                        Some(_) => LivePlan::Closure(self.live_positions(&segments, probe, history)?),
                    }
                } else {
                    LivePlan::Closure(self.live_positions(&segments, probe, history)?)
                };
                plans.push(plan);
            }
            for (at, segment) in segments.iter().enumerate() {
                for (probe, (plan, history)) in plans.iter().zip(histories.iter_mut()).enumerate() {
                    match plan {
                        LivePlan::Empty => {}
                        LivePlan::Single { segment: target, row_index, has_other_selected } => {
                            if *target == at && reader_w48_step::examine_live(Some(true), true) {
                                let rows = segment.probe(probe)?.0.ok_or_else(miss)?;
                                let header = numbered(rows.headers(), *row_index, miss)?;
                                let mut settled = false;
                                charge_live_header(allowance);
                                if history.wants(header) {
                                    let pos = *numbered(rows.locations(), *row_index, miss)?;
                                    let (batch, row) = segment.table.batch_at(pos)?;
                                    if let Some(event) = open(EventSource::from_index_batch(batch), row as usize, *header)? {
                                        offer(history, event, &mut |event| retain_charged(event, allowance, charge))?;
                                        settled = history.settled_system_from().is_some();
                                    }
                                }
                                if settled {
                                    // A prefix walk also examines the first header it no longer wants.
                                    if *has_other_selected { charge_live_header(allowance); }
                                } else {
                                    // The newest candidate was masked. Resolve the remaining live coverage.
                                    let closure = self.live_positions(&segments, probe, history)?;
                                    for (seg_at, seg) in segments.iter().enumerate() {
                                        let (seg_rows, seg_range) = seg.probe(probe)?;
                                        self.read_segment_history(
                                            seg.table, seg_at, seg_rows, seg_range,
                                            closure.as_ref(), history, allowance, open, charge,
                                        )?;
                                    }
                                }
                            }
                        }
                        LivePlan::Closure(closure) => {
                            let (rows, range) = segment.probe(probe)?;
                            self.read_segment_history(
                                segment.table, at, rows, range, closure.as_ref(), history, allowance, open, charge,
                            )?;
                        }
                    }
                }
            }
            for history in histories { history.enter_closure(); }
            Ok(())
        }

        #[allow(clippy::too_many_arguments)]
        fn read_segment_history<E: HistoryEvent + Send>(
            &self, segment: &LiveTable, at: usize, rows: Option<&crate::live::LocatedRows>,
            range: std::ops::Range<usize>, closure: Option<&BTreeSet<(usize, usize)>>,
            history: &mut VisibleHistory<E>, allowance: &mut Option<&mut RowWindowAllowance>,
            open: &OpenEvent<'_, E>, charge: &mut ChargeEvent<'_, E>,
        ) -> Result<()> {
            let Some(rows) = rows else { return Ok(()); };
            let headers = rows.headers().get(range.clone()).ok_or_else(miss)?;
            let locations = rows.locations().get(range).ok_or_else(miss)?;
            let mut selected = headers.iter().enumerate().filter(|&(ordinal, header)| {
                let kept = closure.map(|kept| kept.contains(&(at, ordinal)));
                reader_w48_step::examine_live(kept, self.admits_header(*header))
            });
            // A leaf orders equal IIDs by physical recency. A transaction can assign its
            // ordinals in another order. Only then drain the iterator into sorting space.
            let _scratch;
            let mut reordered: Vec<(usize, &EventHeader)> = Vec::new();
            if !headers.is_sorted_by_key(|header| std::cmp::Reverse(header.precedence())) {
                _scratch = self.memory.reserve(headers.len().saturating_mul(size_of::<(usize, &EventHeader)>()))?;
                reordered.reserve_exact(headers.len());
                reordered.extend(&mut selected);
                reordered.sort_unstable_by_key(|&(ordinal, header)| (std::cmp::Reverse(header.precedence()), ordinal));
            }
            for (ordinal, &header) in selected.chain(reordered) {
                charge_live_header(allowance);
                if !history.wants(&header) { break; }
                let (batch, row) = segment.batch_at(*numbered(locations, ordinal, miss)?)?;
                if let Some(event) = open(EventSource::from_index_batch(batch), row as usize, header)? {
                    offer(history, event, &mut |event| retain_charged(event, allowance, charge))?;
                }
            }
            Ok(())
        }

        #[allow(clippy::too_many_arguments)]
        async fn read_history_pages<E: HistoryEvent + Send>(
            &self, tries: &[&CatalogTrie], keyed: &mut [KeyedTrie], iids: &[Iid], histories: &mut [VisibleHistory<E>],
            decoded: &mut DecodedPages, allowance: &mut Option<&mut RowWindowAllowance>,
            open: &OpenEvent<'_, E>, charge: &mut ChargeEvent<'_, E>, query: Option<&ZoneMapQuery>,
            mut stats: Option<&mut ZoneMapPruningStats>,
        ) -> Result<()> {
            let compiled = compile_for_files(keyed, query);
            let looks = self.looks(Rows::Each(iids));
            let mut pages: Vec<_> = keyed.iter().enumerate().flat_map(|(trie, file)| {
                matching_pages(&file.pages, looks)
                    .map(move |page| (trie, page.page, page.iids, page.times.max_system_from))
            }).collect();
            pages.sort_by_key(|(_, _, _, newest)| std::cmp::Reverse(*newest));
            for (trie, page, bounds, newest) in pages {
                let source = numbered(tries, trie, miss)?;
                let file = numbered_mut(keyed, trie)?;
                let query = numbered(&compiled, trie, miss)?.as_ref();
                if !needs_history_page(iids, histories, bounds, newest) { continue; }
                if !page_zone_map_allows(file, page, query, false, stats.as_deref_mut()) { continue; }
                if !file.admits_points(page, iids, &self.memory).await? { continue; }
                let (events, sorted, _charge) = file.event_page_with_order(page, &self.memory, None).await?;
                charge_page(allowance.as_deref_mut(), decoded, (trie, page), false, events.len());
                self.apply_opened_page_events(
                    trie, page, source, &events, sorted, iids, bounds, newest, histories, decoded, open,
                    &mut |event| retain_charged(event, allowance, charge), stats.as_deref_mut(),
                )?;
            }
            Ok(())
        }

        /// Read the pages meeting the window, then refine one edge at a time until neither can improve.
        #[allow(clippy::too_many_arguments)]
        async fn read_history_closure<E: HistoryEvent + Send>(
            &self, table: &TableRef, tries: &[&CatalogTrie], keyed: &mut [KeyedTrie], iid: Iid,
            history: &mut VisibleHistory<E>, decoded: &mut DecodedPages, allowance: &mut Option<&mut RowWindowAllowance>,
            open: &OpenEvent<'_, E>, charge: &mut ChargeEvent<'_, E>,
        ) -> Result<()> {
            let bounds = history.window_bounds();
            let row = [iid];
            let looks = self.looks(Rows::Each(&row));
            let candidates: Vec<_> = keyed.iter().enumerate()
                .flat_map(|(trie, file)| file.pages.iter()
                    .filter(|page| looks.opens(&page_seen(page, None)))
                    .map(move |page| (trie, page.clone())))
                .collect();
            let mut collected = history.take_events();
            let mut read = BTreeSet::new();
            let admitted = |header| self.admits_header(header);
            let inside = Looks { valid: Some(bounds), ..looks };
            for (trie, page) in candidates.iter().filter(|(_, page)| inside.opens(&page_seen(page, None))) {
                read.insert((*trie, page.page));
                self.read_iid_page(table, tries, keyed, *trie, page.page, iid, decoded, allowance.as_deref_mut(), open, &admitted, &mut collected).await?;
            }
            while let Some((trie, page)) = next_edge_page(&mut collected, bounds, looks, &candidates, &read)? {
                read.insert((trie, page));
                self.read_iid_page(table, tries, keyed, trie, page, iid, decoded, allowance.as_deref_mut(), open, &admitted, &mut collected).await?;
            }
            finish_window(history, collected, bounds, allowance, charge)
        }

        async fn open_start_cold_tries(
            &self,
            table: &TableRef,
            undecided: &[(usize, Iid, i64, EventHeader)],
        ) -> Result<Vec<CatalogTrie>> {
            use crate::persisted::{ColdReadWindow, cold_manifests};
            let Some(least) = undecided.iter().map(|(_, _, start, _)| Timestamp(*start)).min() else { return Ok(Vec::new()); };
            let Some(written) = undecided.iter().map(|(_, _, _, shown)| shown.version().transaction_version()).min() else { return Ok(Vec::new()); };
            let opened = self.effective_cold_window();
            let earlier = ColdReadWindow { from: least.min(self.cut.system_time), to: self.cut.system_time };
            cold_manifests::matching_cold_tries(
                &self.snapshot, self.storage, &self.memory, table, earlier, written,
                |entry| {
                    let cap = self.snapshot.inherited_cold_cap(table, entry.trie_key.through());
                    Ok(!cold_manifests::entry_matches_window(entry, opened, cap)
                        && undecided.iter().any(|(_, iid, _, shown)| {
                            reaches(entry.trie_key.through().0, shown.version().transaction_version().0) && entry.matches_iid(*iid)
                        }))
                },
                None,
            ).await
        }

        #[allow(clippy::too_many_arguments)]
        async fn read_start_row_pages<E: HistoryEvent + Send>(
            &self,
            table: &TableRef,
            tries: &[&CatalogTrie],
            keyed: &mut [super::super::super::page_reader::KeyedTrie],
            iid: Iid,
            start: i64,
            from: i64,
            shown: EventHeader,
            read: &mut BTreeMap<(usize, usize), u64>,
            mut allowance: Option<&mut RowWindowAllowance>,
            open: &OpenEvent<'_, E>,
        ) -> Result<Vec<E>> {
            let mut found = Vec::new();
            let row = [iid];
            let looks = Looks { valid: Some((start, from)), since: Some(shown.system_from), ..self.looks(Rows::Each(&row)) };
            for trie in 0..tries.len() {
                let pages: Vec<usize> = super::super::numbered(keyed, trie, miss)?.pages.iter()
                    .filter(|page| looks.opens(&page_seen(page, None)))
                    .map(|page| page.page)
                    .collect();
                for page in pages {
                    self.read_iid_page(table, tries, keyed, trie, page, iid, read, allowance.as_deref_mut(), open, &|h| self.admits_header(h), &mut found).await?;
                }
            }
            Ok(found)
        }

        /// Reads the archived runs that decide where the rows of a window start.
        ///
        /// The window's floor leaves a run closed once none of its versions stands in the window. One of them may still be
        /// newer than a version the window shows and cover it up to some instant before the window, and the row then starts
        /// there. Only the rows whose start is undecided open such a run, only as far back as their start may lie, and only a
        /// run that reaches the version shown: one that ends before it holds no newer version.
        #[allow(clippy::too_many_arguments)]
        async fn read_starts<E: HistoryEvent + Send>(
            &self, table: &TableRef, iids: &[Iid], histories: &mut [Vec<E>], versions: SeekVersions,
            decoded: &mut BTreeMap<(usize, usize), u64>, mut allowance: Option<&mut RowWindowAllowance>,
            open: &OpenEvent<'_, E>, charge: &mut ChargeEvent<'_, E>,
        ) -> Result<()> {
            let SeekVersions::VisibleWithin(valid) = versions else { return Ok(()); };
            if self.snapshot.cold_archive(table).is_none_or(|archive| archive.is_empty()) { return Ok(()); }
            let (from, to) = rtdb_changes::changes::HistoryWindow::of(valid).bounds();
            let undecided = collect_undecided_starts(iids, histories, from, to);
            let cold = self.open_start_cold_tries(table, &undecided).await?;
            if cold.is_empty() { return Ok(()); }
            let tries: Vec<&CatalogTrie> = cold.iter().collect();
            let mut keyed = self.open_history_files(table, &tries).await?;
            let numbered = decoded.last_key_value().map_or(0, |((trie, _), _)| trie + 1);
            let mut read = BTreeMap::new();
            for (index, iid, start, shown) in undecided {
                let found = self.read_start_row_pages(table, &tries, &mut keyed, iid, start, from, shown, &mut read, allowance.as_deref_mut(), open).await?;
                if found.is_empty() { continue; }
                merge_start_events(numbered_mut(histories, index)?, found, from, to, &mut allowance, charge)?;
            }
            decoded.extend(read.into_iter().map(|((trie, page), rows)| ((numbered + trie, page), rows)));
            Ok(())
        }

        /// Decodes one persisted page and adds the versions of `iid` admitted at the cut to `collected`, once per page.
        #[allow(clippy::too_many_arguments)]
        async fn read_iid_page<E: HistoryEvent + Send>(
            &self, _table: &TableRef, tries: &[&CatalogTrie], keyed: &mut [super::super::super::page_reader::KeyedTrie],
            trie: usize, page: usize, iid: Iid, decoded: &mut BTreeMap<(usize, usize), u64>,
            allowance: Option<&mut RowWindowAllowance>, open: &OpenEvent<'_, E>, admitted: &impl Fn(EventHeader) -> bool,
            collected: &mut Vec<E>,
        ) -> Result<()> {
            let source = numbered(tries, trie, miss)?;
            let keyed = numbered_mut(keyed, trie)?;
            if !keyed.admits_points(page, &[iid], &self.memory).await? { return Ok(()); }
            let (events, iids_sorted, _charge) = keyed.event_page_with_order(page, &self.memory, None).await?;
            if let Some(allowance) = allowance.filter(|_| !decoded.contains_key(&(trie, page))) { allowance.read_persisted(events.len()); }
            decoded.insert((trie, page), events.len() as u64);
            let held = collect_matching_page_rows(source, &events, iids_sorted, &[iid], Some((iid, iid)), admitted)?;
            for (_, row, header) in held {
                if let Some(event) = open(EventSource::Batch(&events), row, header)? { collected.push(event); }
            }
            Ok(())
        }

        fn apply_opened_live_segments<E: HistoryEvent + Send>(
            &self,
            table: &TableRef,
            iids: &[Iid],
            histories: &mut [VisibleHistory<E>],
            open: &OpenEvent<'_, E>,
            charge: &mut ChargeEvent<'_, E>,
        ) -> Result<u64> {
            let mut live_versions = 0u64;
            for (at, segment) in self.snapshot.iter_segments(table).enumerate() {
                let (one, many) = if let &[iid] = iids {
                    let prepaid = self.memory.is_prepaid().then_some(&self.memory);
                    (Some(segment.iid_rows(iid, prepaid)?), Vec::new())
                } else {
                    (None, segment.read_set_rows(iids, &self.memory)?)
                };
                for ((rows, range), history) in one.into_iter().chain(many).zip(histories.iter_mut()) {
                    live_versions = reader_w29_step::add_versions(live_versions, range.len() as u64);
                    self.read_segment_history(segment, at, rows.as_deref(), range, None, history, &mut None, open, charge)?;
                }
            }
            Ok(live_versions)
        }

        #[allow(clippy::too_many_arguments, clippy::type_complexity)]
        fn enqueue_opened_trie_pages<'f, E: HistoryEvent>(
            &'f self,
            keyed_trie: &'f super::super::super::page_reader::KeyedTrie,
            iids: &'f [Iid],
            histories: &[VisibleHistory<E>],
            compiled: Option<&rtdb_format::zone_map::CompiledZoneMapQuery>,
            prepared_proj: crate::persisted::page_reader::PreparedProjection<'f>,
            lookahead: usize,
            pending: &mut std::iter::Peekable<std::vec::IntoIter<(usize, Option<(Iid, Iid)>, Option<Timestamp>)>>,
            in_flight: &mut FuturesOrdered<std::pin::Pin<Box<dyn std::future::Future<Output = Result<(usize, Option<(Iid, Iid)>, Option<Timestamp>, crate::persisted::read_ahead::PageAhead, Option<(Arc<EventBatch>, bool, Arc<MemoryReservation>)>)>> + Send + 'f>>>,
            ahead: &mut ReadAhead,
            mut stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
        ) {
            while ahead.has_room(lookahead) {
                let Some(&(page, bounds, newest)) = pending.peek() else { break };
                if !needs_history_page(iids, histories, bounds, newest) { pending.next(); continue; }
                let Some(place) = ahead.start(lookahead, memory_left(&self.memory), keyed_trie.estimated_page_bytes(page)) else { break };
                pending.next();
                if !page_zone_map_allows(keyed_trie, page, compiled, false, stats.as_deref_mut()) { ahead.end(place); continue; }
                let memory_ref = &self.memory;
                if !in_flight.is_empty() { self.storage.record_lookahead(); }
                in_flight.push_back(Box::pin(async move {
                    if !keyed_trie.admits_points(page, iids, memory_ref).await? { return Ok((page, bounds, newest, place, None)); }
                    let batch = keyed_trie.opened_event_batch_prepared(page, memory_ref, prepared_proj).await?;
                    Ok((page, bounds, newest, place, Some(batch)))
                }));
            }
        }

        #[allow(clippy::too_many_arguments)]
        async fn scan_opened_trie_pages<E: HistoryEvent + Send>(
            &self,
            trie: usize,
            source: &CatalogTrie,
            keyed_trie: &super::super::super::page_reader::KeyedTrie,
            iids: &[Iid],
            histories: &mut [VisibleHistory<E>],
            decoded: &mut BTreeMap<(usize, usize), u64>,
            prepared_proj: crate::persisted::page_reader::PreparedProjection<'_>,
            lookahead: usize,
            open: &OpenEvent<'_, E>,
            charge: &mut ChargeEvent<'_, E>,
            history_zone_map: Option<&rtdb_format::zone_map::ZoneMapQuery>,
            mut stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
        ) -> Result<()> {
            let compiled = history_zone_map.and_then(|q| keyed_trie.compile_zone_map_query(q));
            let mut pages = matching_pages(&keyed_trie.pages, self.looks(Rows::Each(iids)))
                .map(|page| (page.page, page.iids, page.times.max_system_from))
                .collect::<Vec<_>>();
            pages.sort_by_key(|(_, _, newest)| std::cmp::Reverse(*newest));
            let mut pending = pages.into_iter().peekable();
            let mut in_flight = FuturesOrdered::new();
            let mut ahead = ReadAhead::new(self.prefetch.max_in_flight_bytes);
            loop {
                self.enqueue_opened_trie_pages(
                    keyed_trie, iids, histories, compiled.as_ref(), prepared_proj, lookahead,
                    &mut pending, &mut in_flight, &mut ahead, stats.as_deref_mut(),
                );
                let Some(outcome) = next_prefetched(&self.cancellation, &mut in_flight).await? else { break };
                let (page, bounds, newest, place, maybe_events) = outcome?;
                ahead.end(place);
                let Some((events, iids_sorted, _charge)) = maybe_events else { continue };
                self.apply_opened_page_events(trie, page, source, &events, iids_sorted, iids, bounds, newest, histories, decoded, open, charge, stats.as_deref_mut())?;
            }
            Ok(())
        }

        #[allow(clippy::too_many_arguments)]
        fn apply_opened_page_events<E: HistoryEvent + Send>(
            &self,
            trie: usize,
            page: usize,
            source: &CatalogTrie,
            events: &Arc<EventBatch>,
            iids_sorted: bool,
            iids: &[Iid],
            bounds: Option<(Iid, Iid)>,
            newest: Option<Timestamp>,
            histories: &mut [VisibleHistory<E>],
            decoded: &mut BTreeMap<(usize, usize), u64>,
            open: &OpenEvent<'_, E>,
            charge: &mut ChargeEvent<'_, E>,
            stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
        ) -> Result<()> {
            if let Some(s) = stats { s.record_decoded(); }
            decoded.insert((trie, page), events.len() as u64);
            if !needs_history_page(iids, histories, bounds, newest) { return Ok(()); }
            let mut held = collect_matching_page_rows(source, events, iids_sorted, iids, bounds, &|h| self.admits_header(h))?;
            held.sort_by_key(|(_, _, header)| std::cmp::Reverse(header.precedence()));
            for (index, row, header) in held {
                let history = numbered_mut(histories, index)?;
                if !history.wants(&header) { continue; }
                if let Some(event) = open(EventSource::Batch(events.as_ref()), row, header)? {
                    offer(history, event, charge)?;
                }
            }
            Ok(())
        }

        /// Prefetched shared-reference variant of [`Self::seek_histories_with_zone_map`]
        /// over already-opened [`KeyedTrie`]s when no [`RowWindowAllowance`] is active.
        #[allow(clippy::too_many_arguments)]
        pub(super) async fn seek_histories_opened<E: HistoryEvent + Send>(
            &self, table: &TableRef, tries: &[&CatalogTrie], keyed: &[super::super::super::page_reader::KeyedTrie], iids: &[Iid],
            put_columns: Option<&[String]>,
            decoded: &mut BTreeMap<(usize, usize), u64>, versions: SeekVersions,
            open: &OpenEvent<'_, E>, charge: &mut ChargeEvent<'_, E>,
            history_zone_map: Option<&rtdb_format::zone_map::ZoneMapQuery>,
            mut stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
        ) -> Result<(Vec<Vec<E>>, u64)> {
            let mut histories = iids.iter().map(|_| versions.history()).collect::<Vec<_>>();
            let live_versions = self.apply_opened_live_segments(table, iids, &mut histories, open, charge)?;
            let lookahead = self.prefetch.normalized_lookahead();
            let prepared_proj = crate::persisted::page_reader::PreparedProjection::new(
                put_columns.map_or(
                    crate::persisted::page_reader::DataProjection::Full,
                    crate::persisted::page_reader::DataProjection::PutColumns,
                ),
            );
            for (trie, keyed_trie) in keyed.iter().enumerate() {
                let source = numbered(tries, trie, miss)?;
                self.scan_opened_trie_pages(
                    trie, source, keyed_trie, iids, &mut histories, decoded, prepared_proj, lookahead,
                    open, charge, history_zone_map, stats.as_deref_mut(),
                ).await?;
            }
            let mut histories: Vec<Vec<E>> = histories.into_iter().map(VisibleHistory::into_events).collect();
            self.read_starts(table, iids, &mut histories, versions, decoded, None, open, charge).await?;
            Ok((histories, live_versions))
        }

        /// Counts without retaining rows: one pass nominates the entities with a matching version, a point read per entity decides it.
        ///
        /// Beside the count it adds to `counted` every row the count counted and its erasure units ([`Counted`]), which
        /// a decision's receipt depends on like the units of a row it read (`spec/erasure.allium` ReceiptsRedactWhatErasureCovers):
        /// a count difference, a unique holder or a capacity it judged discloses the rows it counted.
        pub(in crate::persisted::read_set) async fn count(&self, table: &TableRef, range: &CountRange, counted: &mut Counted) -> Result<u64> {
            if let CountRange::OrderedPrefix { identity, generation, prefix, at, sliced: valid_time } = range {
                use crate::persisted::section_read::{NoIndexes, Repair, repaired_sections_at};
                use rtdb_index::section::{ScanDirection, ValidSlice};

                let key = SectionKey { table: table.clone(), identity: *identity, generation: *generation };
                let range = rtdb_storage_encoding::index_key::prefix_range(prefix.clone());
                let sections = repaired_sections_at(&self.snapshot, self.storage, &key, &range, self.cut.basis.position(),
                    Repair { memory: &self.memory, derivation: &NoIndexes }).await?;
                let temporal = reader_step::count_slice(*valid_time, at.0).map(|(from, to)| (ValidSlice { from, to }, from));
                let count = rtdb_index::derive::ordered_keys(&sections.read(), &range, ScanDirection::Forward, temporal).count() as u64;
                // The holders are the entities of the entries `ordered_keys` counts: the same window, every version of each.
                let holders: BTreeSet<Iid> = {
                    let read = sections.read();
                    match temporal {
                        None => read.entries(&range, ScanDirection::Forward).map(|entry| Iid(entry.version.iid)).collect(),
                        Some((window, now)) => read.entries_valid(&range, ScanDirection::Forward, window, now)
                            .map(|entry| Iid(entry.version.iid)).collect(),
                    }
                };
                drop(sections);
                for iid in holders {
                    let memory = &self.memory;
                    let mut held = Vec::new();
                    let events = self.events(table, (iid, iid), &mut |event| {
                        held.push(memory.reserve(event_bytes(event)?)?);
                        Ok(())
                    }).await?;
                    counted.extend_events(table, &events);
                }
                return Ok(count);
            }
            self.count_groups(table, range, counted).await
        }

        /// The entities with a version that `range` matches, and the memory that they hold.
        async fn count_candidates(&self, table: &TableRef, range: &CountRange) -> Result<(BTreeSet<Iid>, Arc<MemoryReservation>)> {
            let mut scratch = self.memory.reserve(4096)?;
            let mut candidates = BTreeSet::<Iid>::new();
            self.visit(table, (Iid::MIN, Iid::MAX), &mut |event| {
                if let StoredOperation::Put(cells) = &event.operation
                    && range.matches(cells)
                    && candidates.insert(event.iid)
                {
                    grow(&mut scratch, reader_w31_step::candidate_bytes(candidates.len()))?;
                }
                Ok(())
            }).await?;
            Ok((candidates, scratch))
        }

        /// The size of the largest group of the rows that `range` matches. Without a group all of them are one.
        async fn count_groups(&self, table: &TableRef, range: &CountRange, counted: &mut Counted) -> Result<u64> {
            let (candidates, _scratch) = self.count_candidates(table, range).await?;
            let valid_at = range.valid_at().unwrap_or(self.cut.system_time);
            let (mut total, mut largest) = (0u64, 0u64);
            let mut groups = BTreeMap::<Vec<u8>, u64>::new();
            for iid in candidates {
                let mut held = Vec::new();
                let memory = &self.memory;
                let events = self.events(table, (iid, iid), &mut |event| {
                    held.push(memory.reserve(event_bytes(event)?)?);
                    Ok(())
                }).await?;
                let Some(cells) = visible_at(&events, valid_at).filter(|cells| range.matches(cells)) else { continue; };
                // Every counted row is a dependency, in every group: the largest group's size is judged against all of them.
                counted.extend_row(table, iid, cells);
                let group = match range.group(cells)? {
                    Some(key) => groups.entry(key.to_vec()).or_default(),
                    None => &mut total,
                };
                (*group, largest) = reader_step::add_counted(*group, largest);
            }
            Ok(largest)
        }

        pub(in crate::persisted::read_set) async fn batch_time(&self, head: &impl ReadBasis, pos: u64, charge: &mut ChargeEvent<'_>) -> Result<Option<Timestamp>> {
            self.batch(head, pos, charge).await.map(|row| row.map(|(_, time)| time))
        }

        /// Synchronous live-only fast path of [`Self::batch_time`]. Returns `Ok(Some(time))`
        /// when the lookup resolves from staged batches, the live batch-time index, or live
        /// segments alone without consulting persisted files; returns `Ok(None)` when files
        /// must be read asynchronously.
        pub(in crate::persisted::read_set) fn batch_time_live(
            &self, head: &impl ReadBasis, pos: u64, charge: &mut ChargeEvent<'_>,
        ) -> Result<Option<Option<Timestamp>>> {
            let mut at = pos;
            loop {
                let Some((iid, time)) = (match self.stored_batch_live(head, at, charge)? {
                    Some(found) => found,
                    None => return Ok(None),
                }) else {
                    return Ok(Some(None));
                };
                let undone = batch_pos(iid).and_then(|position| head.undone_cap(position).filter(|cap| *cap < position));
                let Some(cap) = undone else { return Ok(Some(Some(time))); };
                at = cap;
            }
        }

        fn stored_batch_live(
            &self, head: &impl ReadBasis, pos: u64, charge: &mut ChargeEvent<'_>,
        ) -> Result<Option<Option<(Iid, Timestamp)>>> {
            let through = reader_step::staged_through(pos, self.cut.basis.position());
            if let Some((position, time)) = self.snapshot.staged_batch(through) {
                return Ok(Some(Some((batch_iid(position), time))));
            }
            let live = head.snapshot().live();
            let flushed = match live.flushed() {
                Some(key) => u64::try_from(key.tx_id.0).map_err(|error| {
                    Anomaly::from_code(crate::errors::QUERY_FLUSHED_POSITION, error.to_string())
                })?,
                None => 0,
            };
            let target = match live.lookup_batch_time(flushed, pos) {
                TimeLookup::Live { position, time } => return Ok(Some(Some((batch_iid(position), time)))),
                TimeLookup::Predecessor { iid_hi } => iid_hi,
            };
            let table = time_map::batches_table_ref();
            if !self.snapshot.trie_entries(table)?.is_empty() || self.snapshot.cold_archive(table).is_some() {
                return Ok(None);
            }
            let mut last = LastBelow::new(number(target));
            for segment in self.snapshot.iter_segments(table) {
                for row in segment.ordered_events()? { last.meet(number(row.header.iid), || row.source.event())?; }
            }
            let Some(event) = last.into_row() else { return Ok(Some(None)); };
            charge(&event)?;
            let StoredOperation::Put(cells) = &event.operation else { return Ok(Some(None)); };
            Ok(Some(time_cell(cells.get("t")).map(|time| (event.iid, time))))
        }

        /// The last batch at or below `pos` that the history holds. A batch that a restore took back can still be live or
        /// staged in a file, so the search goes on at the cut of that restore, which lies below it.
        pub(in crate::persisted::read_set) async fn batch(&self, head: &impl ReadBasis, pos: u64, charge: &mut ChargeEvent<'_>) -> Result<Option<(Iid, Timestamp)>> {
            let mut at = pos;
            while let Some((iid, time)) = self.stored_batch(head, at, charge).await? {
                let undone = batch_pos(iid).and_then(|position| head.undone_cap(position).filter(|cap| *cap < position));
                let Some(cap) = undone else { return Ok(Some((iid, time))); };
                at = cap;
            }
            Ok(None)
        }

        /// The last batch row at or below `pos` in the live index and the files, each under its cap. Only [`Self::batch`] asks.
        async fn stored_batch(&self, head: &impl ReadBasis, pos: u64, charge: &mut ChargeEvent<'_>) -> Result<Option<(Iid, Timestamp)>> {
            let through = reader_step::staged_through(pos, self.cut.basis.position());
            if let Some((position, time)) = self.snapshot.staged_batch(through) {
                return Ok(Some((batch_iid(position), time)));
            }
            let live = head.snapshot().live();
            let flushed = match live.flushed() {
                Some(key) => u64::try_from(key.tx_id.0).map_err(|error| {
                    Anomaly::from_code(crate::errors::QUERY_FLUSHED_POSITION, error.to_string())
                })?,
                None => 0,
            };
            let target = match live.lookup_batch_time(flushed, pos) {
                TimeLookup::Live { position, time } => return Ok(Some((batch_iid(position), time))),
                TimeLookup::Predecessor { iid_hi } => iid_hi,
            };
            self.live_batch(target, charge).await
        }

        /// The last batch row at or below `target` in the live segments, or in the files where one of them holds a later one.
        async fn live_batch(&self, target: Iid, charge: &mut ChargeEvent<'_>) -> Result<Option<(Iid, Timestamp)>> {
            let table = batches_table();
            let mut last = LastBelow::new(number(target));
            for segment in self.snapshot.iter_segments(&table) {
                for row in segment.ordered_events()? { last.meet(number(row.header.iid), || row.source.event())?; }
            }
            self.filed_batch(&table, target, last, charge).await
        }

        /// The files that can show a batch at or below `target`, the one with the latest such batch first.
        fn batch_files(&self, table: &TableRef, target: Iid) -> Result<Vec<(u128, (Iid, &CatalogTrie))>> {
            // A file without a bound starts above the position, so it shows no row at or below it.
            let mut files: Vec<_> = self.files(table, None)?.into_iter().filter_map(|file| {
                batch_upper_bound(target, file.first, file.key.through(), file.fork_cap).map(|upper| (number(upper), (upper, file)))
            }).collect();
            files.sort_by_key(|(upper, _)| std::cmp::Reverse(*upper));
            Ok(files)
        }

        /// The later of `last` and the last batch row at or below `target` in the files.
        async fn filed_batch(
            &self, table: &TableRef, target: Iid, mut last: LastBelow<StoredEvent>, charge: &mut ChargeEvent<'_>,
        ) -> Result<Option<(Iid, Timestamp)>> {
            if let Some(entry) = self.snapshot.table_entry(table) {
                let files = self.batch_files(table, target)?;
                let mut files = Parts::of(files);
                while let Some((upper, trie)) = last.next(&mut files) {
                    if let Some(event) = crate::persisted::page_reader::trie_predecessor(self.storage, &self.memory, &self.cancellation, &entry.slug, trie, upper).await? {
                        last.meet(number(event.iid), || Ok::<_, Anomaly>(event))?;
                    }
                }
            }
            let Some(event) = last.into_row() else { return Ok(None); };
            charge(&event)?;
            let StoredOperation::Put(cells) = &event.operation else { return Ok(None); };
            Ok(time_cell(cells.get("t")).map(|time| (event.iid, time)))
        }
    }
}

/// The columns that a projection reads when a mask needs some that it does not name. `None` where it names them all, or where the
/// read takes every column.
fn with_mask_columns(
    erased: &rtdb_fold_core::erasure::LineageErasures, table: &TableRef, put_columns: Option<&[String]>,
) -> Option<Vec<String>> {
    let named = put_columns?;
    let extra: Vec<String> = unit_mask_columns(erased, table).iter().copied().filter_map(|column| {
        reader_step::extra_mask_column(Some(named.iter().any(|name| name.as_str() == column)), column)
    }).map(str::to_owned).collect();
    (!extra.is_empty()).then(|| [named, extra.as_slice()].concat())
}

pub(super) fn grow(reservation: &mut Arc<MemoryReservation>, bytes: usize) -> Result<()> {
    let lease = Arc::get_mut(reservation)
        .ok_or_else(|| Anomaly::from_code(crate::errors::READ_SET_MISS, "A read shares its scratch reservation before it is whole"))?;
    lease.cover(account::room(lease.bytes(), bytes))
}

pub(super) fn newest_first(events: &mut [StoredEvent]) {
    events.sort_by_key(|event| std::cmp::Reverse(event.header().precedence()));
}

/// What a read of one id may learn of the pages that `file` routes it to.
pub(super) fn learned_route(
    evidence: &crate::persisted::point_routes::PointRoutes, pool: &Arc<MemoryBudget>, selected: EventSelection<'_>,
    files: Option<crate::persisted::point_routes::Files>, file: &CatalogTrie, routed: &crate::persisted::page_reader::RoutedPages,
) -> Option<crate::persisted::point_routes::Learning> {
    let (iid, files) = selected.point().zip(files)?;
    file.run_index.as_ref()?;
    let rows = routed.pages.values().try_fold(0usize, |total, (_, rows)| total.checked_add((*rows)?))?;
    evidence.learn(pool, files, iid, routed.branch_depth, rows)
}

type DecodedPages = BTreeMap<(usize, usize), u64>;
type SeekEntries<E> = Vec<(EntityId, Vec<E>)>;

fn compile_for_files(keyed: &[KeyedTrie], query: Option<&ZoneMapQuery>) -> Vec<Option<CompiledZoneMapQuery>> {
    keyed.iter().map(|file| query.and_then(|q| file.compile_zone_map_query(q))).collect()
}

fn charge_page(
    allowance: Option<&mut RowWindowAllowance>, decoded: &DecodedPages, address: (usize, usize), again: bool, rows: usize,
) {
    if let Some(window) = allowance {
        if reader_w48_step::charge_persisted(again, decoded.contains_key(&address)) { window.read_persisted(rows); }
    }
}

fn next_edge_page<E: HistoryEvent>(
    collected: &mut [E], (from, to): (i64, i64), looks: Looks<'_>,
    candidates: &[(usize, KeyedPage)], read: &BTreeSet<(usize, usize)>,
) -> Result<Option<(usize, usize)>> {
    collected.sort_by_key(|event| std::cmp::Reverse(event.header().precedence()));
    let headers: Vec<_> = collected.iter().map(HistoryEvent::header).collect();
    let index = visible::by_valid(&headers);
    for edge in rtdb_changes::changes::window_edges(&index, from, to) {
        let found = edge.bound(&index).map(|position| edge.reach(index.span(position)));
        let than = numbered(&headers, edge.position, miss)?.system_from;
        let newer = Looks { since: Some(than), ..looks };
        if let Some(next) = nearest_edge_page(candidates, read, newer, edge, found) { return Ok(Some(next)); }
    }
    Ok(None)
}

fn nearest_edge_page(
    candidates: &[(usize, KeyedPage)], read: &BTreeSet<(usize, usize)>, newer: Looks<'_>,
    edge: rtdb_changes::changes::WindowEdge, found: Option<i64>,
) -> Option<(usize, usize)> {
    use rtdb_changes::changes::EdgeSide;
    candidates.iter()
        .filter(|(trie, page)| !read.contains(&(*trie, page.page)) && newer.opens(&page_seen(page, None)))
        .filter(|(_, page)| {
            let (lower, upper) = page.times.span();
            edge.may_improve(lower, upper, found)
        })
        .min_by_key(|(_, page)| {
            let reach = edge.reach(page.times.span());
            match edge.side {
                EdgeSide::After => reach,
                EdgeSide::Before => -reach.saturating_sub(1),
            }
        })
        .map(|(trie, page)| (*trie, page.page))
}

fn finish_window<E: HistoryEvent>(
    history: &mut VisibleHistory<E>, collected: Vec<E>, (from, to): (i64, i64),
    allowance: &mut Option<&mut RowWindowAllowance>, charge: &mut ChargeEvent<'_, E>,
) -> Result<()> {
    let headers: Vec<_> = collected.iter().map(HistoryEvent::header).collect();
    let kept = rtdb_changes::changes::window_closure(&visible::by_valid(&headers), from, to);
    let mut events = Vec::with_capacity(kept.len());
    for (position, event) in collected.into_iter().enumerate() {
        if !kept.contains(&position) { continue; }
        retain_charged(&event, allowance, charge)?;
        events.push(event);
    }
    history.finish_closure(events);
    Ok(())
}

enum LiveNames {
    Ordered,
    Collected(Vec<(Value, Iid)>),
}

/// Files, projections and accounting shared by all ranges of one read.
struct ProjectedSeek<'r, 'store, 'charge, E> {
    reader: &'r Reader<'store>,
    table: &'r TableRef,
    tries: &'r [&'r CatalogTrie],
    binary_tag: u8,
    live: LiveNames,
    identity: &'r [String],
    hold: WaitingKeys<'r>,
    work: OrderedWork,
    versions: SeekVersions,
    compiled: Vec<Option<CompiledZoneMapQuery>>,
    has_query: bool,
    history_query: Option<ZoneMapQuery>,
    decoded: DecodedPages,
    counts: &'r (dyn Fn(&[E]) -> bool + Send + Sync),
    open: &'r OpenEvent<'r, E>,
    charge: &'r mut ChargeEvent<'charge, E>,
    stats: Option<&'r mut ZoneMapPruningStats>,
    allowance: Option<&'r mut RowWindowAllowance>,
}

struct RangeResult<E> {
    found: SeekEntries<E>,
    counted: usize,
    exhausted: bool,
}

mod projected_seek {
    use super::*;

    enum PointIds {
        Empty,
        One(Iid),
        Many(BTreeSet<Iid>),
    }

    impl PointIds {
        fn insert(&mut self, iid: Iid) {
            match self {
                Self::Empty => *self = Self::One(iid),
                Self::One(existing) if *existing == iid => {}
                Self::One(existing) => {
                    let mut set = BTreeSet::new();
                    set.insert(*existing);
                    set.insert(iid);
                    *self = Self::Many(set);
                }
                Self::Many(set) => { set.insert(iid); }
            }
        }

        fn contains(&self, iid: &Iid) -> bool {
            match self {
                Self::Empty => false,
                Self::One(existing) => existing == iid,
                Self::Many(set) => set.contains(iid),
            }
        }
    }

    impl<E: HistoryEvent + Send> ProjectedSeek<'_, '_, '_, E> {
        pub(super) async fn run_ranges(
            &mut self, seeks: &[KeySeek<'_>], bounds: &[RangeInclusive<Iid>], keyed: &mut [KeyedTrie],
        ) -> Result<RangeSeek<E>> {
            let mut entries = Vec::with_capacity(seeks.len());
            let mut exhausted = true;
            for (seek, range) in seeks.iter().zip(bounds) {
                if reader_step::seek_skip_entry(seek.wanted, self.allowance.as_deref().is_some_and(RowWindowAllowance::ended)) {
                    exhausted = false;
                    entries.push(Vec::new());
                } else if let Some(key) = seek.exact_binary_point() && range.start() == range.end() {
                    entries.push(self.read_point(seek, key, *range.start(), keyed).await?);
                } else {
                    let result = Box::pin(self.read_range(seek, range, keyed)).await?;
                    exhausted &= result.exhausted;
                    entries.push(result.found);
                }
            }
            self.work.pages = self.decoded.len() as u64;
            self.work.versions = self.decoded.values().fold(self.work.versions, |total, rows| total.saturating_add(*rows));
            Ok(RangeSeek { entries, work: self.work, exhausted })
        }

        fn live_point_ids(&mut self, seek: &KeySeek<'_>) -> Result<PointIds> {
            let mut ids = PointIds::Empty;
            match &self.live {
                LiveNames::Ordered => {
                    let (lo, hi) = seek.payload().ok_or_else(miss)?;
                    for segment in self.reader.snapshot.iter_segments(self.table) {
                        for (_, iid) in segment.binary_ids(lo, hi) {
                            self.work.versions = self.work.versions.saturating_add(1);
                            ids.insert(iid);
                        }
                    }
                }
                LiveNames::Collected(names) => {
                    for (id, iid) in names {
                        if seek.nominee(self.table, id, *iid)?.is_some() { ids.insert(*iid); }
                    }
                }
            }
            Ok(ids)
        }

        fn permits_nomination(&mut self, file: &KeyedTrie, trie: usize, page: usize) -> Result<bool> {
            let query = numbered(&self.compiled, trie, miss)?.as_ref();
            Ok(page_zone_map_allows(file, page, query, self.has_query, self.stats.as_deref_mut()))
        }

        /// Check every candidate even after a hit so that pruning statistics cover the entire point lookup.
        async fn persisted_point(&mut self, seek: &KeySeek<'_>, iid: Iid, keyed: &[KeyedTrie]) -> Result<bool> {
            let target = [iid];
            let looks = Looks { keys: seek.payload(), ..self.reader.looks(Rows::Each(&target)) };
            let mut possible = false;
            for (trie, file) in keyed.iter().enumerate() {
                for page in file.pages.iter() {
                    if !looks.opens(&page_seen(page, None)) { continue; }
                    if !file.admits_points(page.page, &target, &self.reader.memory).await? { continue; }
                    possible |= self.permits_nomination(file, trie, page.page)?;
                }
            }
            Ok(possible)
        }

        async fn read_point(
            &mut self, seek: &KeySeek<'_>, key: &[u8], iid: Iid, keyed: &mut [KeyedTrie],
        ) -> Result<SeekEntries<E>> {
            let mut ids = self.live_point_ids(seek)?;
            if !ids.contains(&iid) && !keyed.is_empty() && Box::pin(self.persisted_point(seek, iid, keyed)).await? {
                ids.insert(iid);
            }
            match ids {
                PointIds::Empty => Ok(Vec::new()),
                PointIds::One(only) => {
                    let mut histories = self.resolve_batch(keyed, &[only]).await?;
                    let mut found = Vec::new();
                    if let Some(events) = histories.pop().filter(|events| !events.is_empty()) {
                        (self.counts)(&events);
                        found.push((EntityId::Binary(key.to_vec()), events));
                    }
                    self.note_given(!found.is_empty());
                    Ok(found)
                }
                PointIds::Many(set) => {
                    let iids: Vec<_> = set.into_iter().collect();
                    let histories = self.resolve_batch(keyed, &iids).await?;
                    let key = EntityId::Binary(key.to_vec());
                    let mut found = Vec::new();
                    for events in histories {
                        if !events.is_empty() {
                            (self.counts)(&events);
                            found.push((key.clone(), events));
                        }
                    }
                    self.note_given(!found.is_empty());
                    Ok(found)
                }
            }
        }

        fn note_given(&mut self, given: bool) {
            if let Some(window) = self.allowance.as_deref_mut().filter(|_| given) { window.gave(); }
        }

        async fn resolve_batch(&mut self, keyed: &mut [KeyedTrie], iids: &[Iid]) -> Result<Vec<Vec<E>>> {
            self.reader.seek_histories_with_zone_map(
                self.table, self.tries, keyed, iids, &mut self.decoded, self.versions, self.allowance.as_deref_mut(),
                self.open, self.charge, self.history_query.as_ref(), self.stats.as_deref_mut(),
            ).await
        }

        fn nomination_pages(
            &mut self, seek: &KeySeek<'_>, range: &RangeInclusive<Iid>, keyed: &[KeyedTrie],
        ) -> Result<Vec<NominationPage>> {
            let mut pages = Vec::new();
            let looks = Looks {
                keys: seek.payload(), named: true, standing: self.reader.standing_from(),
                ..self.reader.looks(Rows::Between(*range.start(), *range.end()))
            };
            for (trie, file) in keyed.iter().enumerate() {
                let until = numbered(self.tries, trie, miss)?.bounding_recency();
                for page in file.pages.iter() {
                    if !looks.opens(&page_seen(page, until)) { continue; }
                    if !self.permits_nomination(file, trie, page.page)? { continue; }
                    // A page's payload bounds do not order a range across types.
                    let keys = if looks.keys.is_some() { page.keys.clone() } else { None };
                    pages.push(NominationPage { trie, page: page.page, keys, row: page.only_row().map(|row| row.0) });
                }
            }
            Ok(pages)
        }

        async fn read_range(
            &mut self, seek: &KeySeek<'_>, range: &RangeInclusive<Iid>, keyed: &mut [KeyedTrie],
        ) -> Result<RangeResult<E>> {
            let (reader, table) = (self.reader, self.table);
            let mut runs = Vec::new();
            let mut waiting = Vec::new();
            match &self.live {
                LiveNames::Ordered => {
                    let (lo, hi) = seek.payload().ok_or_else(miss)?;
                    let count = reader.snapshot.iter_segments(table).count();
                    runs.reserve_exact(count);
                    for segment in reader.snapshot.iter_segments(table) {
                        let mut keys = segment.binary_ids(lo, hi);
                        let reverse = seek.reverse;
                        runs.push(std::iter::from_fn(move || {
                            let next = if reverse { keys.next_back() } else { keys.next() };
                            next.map(|(key, iid)| (key, iid.0))
                        }));
                    }
                }
                LiveNames::Collected(names) => {
                    for (id, iid) in names {
                        if let Some((key, iid)) = seek.nominee(table, id, *iid)? {
                            self.hold.add(key.len())?;
                            waiting.push((key, iid.0));
                        }
                    }
                }
            }
            let pages = self.nomination_pages(seek, range, keyed)?;
            let mut walk = RangeWalk::new(seek.reverse, self.binary_tag, runs, waiting, pages);
            self.walk_range(seek, keyed, &mut walk).await
        }

        async fn walk_range<'k, L: Iterator<Item = LiveKey<'k>> + Send>(
            &mut self, seek: &KeySeek<'_>, keyed: &mut [KeyedTrie], walk: &mut RangeWalk<'k, L>,
        ) -> Result<RangeResult<E>> {
            let units = unit_mask_columns(self.reader.snapshot.lineage_erasures(), self.table);
            let raw = HeaderRange::of(units, seek.binary_payload());
            let lookahead = self.reader.prefetch.normalized_lookahead();
            let mut result = RangeResult { found: Vec::new(), counted: 0, exhausted: true };
            if reader_step::use_nomination_prefetch(self.allowance.is_some(), lookahead, walk.pages().len()) {
                for file in keyed.iter_mut() {
                    if !file.pages.is_empty() { file.ensure_open(&self.reader.memory).await?; }
                }
                Box::pin(self.walk_prefetched(seek, keyed, walk, raw.as_ref(), &mut result, lookahead)).await?;
            } else {
                self.walk_direct(seek, keyed, walk, raw.as_ref(), &mut result).await?;
            }
            // Submission is not consumption. Only a processed page leaves the unread suffix.
            result.exhausted &= walk.exhausted();
            Ok(result)
        }

        async fn walk_prefetched<'k, L: Iterator<Item = LiveKey<'k>> + Send>(
            &mut self, seek: &KeySeek<'_>, keyed: &[KeyedTrie], walk: &mut RangeWalk<'k, L>,
            raw: Option<&HeaderRange<'_>>, result: &mut RangeResult<E>, lookahead: usize,
        ) -> Result<()> {
            let (reader, identity) = (self.reader, self.identity);
            let mut queue = NominationQueue {
                sent: SentPages::new(), last_row: None, in_flight: FuturesOrdered::new(),
                ahead: ReadAhead::new(reader.prefetch.max_in_flight_bytes),
            };
            while let Some(room) = reader_w48_step::batch_room(seek.wanted, result.counted, SEEK_HISTORY_BATCH, None) {
                let mut cost = LiveKeys { hold: &mut self.hold, work: &mut self.work, allowance: None };
                match walk.turn(room, &mut cost, LiveKeys::take)? {
                    Turn::Drained => break,
                    Turn::Keys(batch) => {
                        let iids = batch_ids(&batch);
                        let (histories, _) = reader.seek_histories_opened(
                            self.table, self.tries, keyed, &iids, None, &mut self.decoded, self.versions, self.open,
                            self.charge, self.history_query.as_ref(), self.stats.as_deref_mut(),
                        ).await?;
                        result.append(batch, &iids, histories, self.counts, None)?;
                    }
                    Turn::Page { .. } => {
                        let window = reader_step::prefetch_window_size(walk.untouched(), seek.wanted, lookahead);
                        queue.fill(reader, walk, keyed, window, |file, page, at, trie, place| async move {
                            let events = file.opened_event_batch(page, &reader.memory, Some(identity)).await;
                            FetchedNomination { at, trie, page, place, events }
                        })?;
                        if let Some(page) = queue.receive(&reader.cancellation, walk.at()).await? {
                            self.apply_prefetched(walk, seek, raw, page)?;
                        }
                    }
                }
            }
            // Dropping the queue cancels any pages left in flight at the limit.
            Ok(())
        }

        fn apply_prefetched<'k, L: Iterator<Item = LiveKey<'k>>>(
            &mut self, walk: &mut RangeWalk<'k, L>, seek: &KeySeek<'_>, raw: Option<&HeaderRange<'_>>,
            (trie, page, events): NominationResult,
        ) -> Result<()> {
            if let Some(stats) = self.stats.as_deref_mut() { stats.record_decoded(); }
            let (events, _, _charge) = events?;
            self.decoded.insert((trie, page), events.len() as u64);
            self.name_page(walk, seek, raw, trie, &events, false)
        }

        fn name_page<'k, L: Iterator<Item = LiveKey<'k>>>(
            &mut self, walk: &mut RangeWalk<'k, L>, seek: &KeySeek<'_>, raw: Option<&HeaderRange<'_>>,
            trie: usize, events: &EventBatch, spent: bool,
        ) -> Result<()> {
            let source = numbered(self.tries, trie, miss)?;
            let hidden = self.reader.hidden_on_page(source, events)?;
            let mut gone = Vec::new();
            walk.read_page(events.len(), &mut (&mut gone, &mut self.hold), |(gone, hold), row, given| {
                let deleted = hidden.contains(&row);
                if reader_w31_step::leaves_unnamed(deleted, spent) { return Ok(None); }
                let nominee = self.reader.nominee_of_row(
                    self.table, source, events, row, seek, raw, self.allowance.as_deref(), given,
                )?;
                if !deleted { return hold.admit(nominee); }
                gone.extend(nominee.map(|(key, _)| key));
                Ok(None)
            })?;
            if spent {
                walk.pass_over(gone);
                self.hold.remove(walk.shed(SPENT_WINDOW_KEYS));
            }
            Ok(())
        }

        async fn walk_direct<'k, L: Iterator<Item = LiveKey<'k>> + Send>(
            &mut self, seek: &KeySeek<'_>, keyed: &mut [KeyedTrie], walk: &mut RangeWalk<'k, L>,
            raw: Option<&HeaderRange<'_>>, result: &mut RangeResult<E>,
        ) -> Result<()> {
            let mut search = SEEK_HISTORY_BATCH;
            loop {
                let spent = self.allowance.as_deref().is_some_and(RowWindowAllowance::spent);
                let room = reader_w48_step::batch_room(seek.wanted, result.counted, SEEK_HISTORY_BATCH, spent.then_some(search));
                let Some(room) = room else { break };
                match self.direct_turn(walk, room, spent, result)? {
                    Turn::Drained => break,
                    Turn::Page { trie, page, again } => {
                        self.read_nomination(walk, seek, raw, keyed, (trie, page, again), spent).await?;
                    }
                    Turn::Keys(batch) => {
                        if self.take_batch(seek, keyed, result, batch).await? { break; }
                        if spent { search = reader_step::spent_search_step(search, SPENT_WINDOW_KEYS); }
                    }
                }
            }
            Ok(())
        }

        fn direct_turn<'k, L: Iterator<Item = LiveKey<'k>>>(
            &mut self, walk: &mut RangeWalk<'k, L>, room: usize, spent: bool, result: &mut RangeResult<E>,
        ) -> Result<Turn> {
            if spent {
                let batch = walk.ready(room);
                if !batch.is_empty() { return Ok(Turn::Keys(batch)); }
            }
            if self.allowance.as_deref().is_some_and(RowWindowAllowance::ended) { return Ok(Turn::Drained); }
            if spent && let Some(key) = walk.take_passed() {
                // The next window starts after the rows that show nothing.
                result.found.push((EntityId::into_from_handle_bytes(key)?, Vec::new()));
                self.note_given(true);
                return Ok(Turn::Drained);
            }
            let mut cost = LiveKeys { hold: &mut self.hold, work: &mut self.work, allowance: self.allowance.as_deref_mut() };
            walk.turn(room, &mut cost, LiveKeys::take)
        }

        async fn read_nomination<'k, L: Iterator<Item = LiveKey<'k>> + Send>(
            &mut self, walk: &mut RangeWalk<'k, L>, seek: &KeySeek<'_>, raw: Option<&HeaderRange<'_>>,
            keyed: &mut [KeyedTrie], (trie, page, again): (usize, usize, bool), spent: bool,
        ) -> Result<()> {
            let (events, _charge) = numbered_mut(keyed, trie)?.event_page(page, &self.reader.memory, Some(self.identity)).await?;
            if let Some(stats) = self.stats.as_deref_mut() { stats.record_decoded(); }
            charge_page(self.allowance.as_deref_mut(), &self.decoded, (trie, page), again, events.len());
            self.decoded.insert((trie, page), events.len() as u64);
            self.name_page(walk, seek, raw, trie, &events, spent)?;
            if spent { self.reader.storage.monotonic().cooperate().await; }
            Ok(())
        }

        async fn take_batch(
            &mut self, seek: &KeySeek<'_>, keyed: &mut [KeyedTrie], result: &mut RangeResult<E>, batch: Vec<Named>,
        ) -> Result<bool> {
            let iids = batch_ids(&batch);
            let histories = self.resolve_batch(keyed, &iids).await?;
            result.append(batch, &iids, histories, self.counts, seek.wanted)?;
            self.note_given(!result.found.is_empty());
            let ended = self.allowance.as_deref().is_some_and(RowWindowAllowance::ended);
            Ok(reader_w48_step::stop_after_batch(ended, result.counted))
        }
    }
}

fn batch_ids(batch: &[Named]) -> Vec<Iid> {
    let mut iids = batch.iter().map(|(_, iid)| Iid(*iid)).collect::<Vec<_>>();
    iids.sort();
    iids.dedup();
    iids
}

impl<E> RangeResult<E> {
    fn append(
        &mut self, batch: Vec<Named>, iids: &[Iid], mut histories: Vec<Vec<E>>,
        counts: &dyn Fn(&[E]) -> bool, wanted: Option<usize>,
    ) -> Result<()> {
        for (key, iid) in batch {
            if wanted.is_some_and(|limit| self.counted >= limit) {
                // A spent window may have searched more keys than the seek needed.
                self.exhausted = false;
                break;
            }
            let events = std::mem::take(history_of(iids, &mut histories, &Iid(iid))?);
            if counts(&events) { self.counted += 1; }
            self.found.push((EntityId::into_from_handle_bytes(key)?, events));
        }
        Ok(())
    }
}

type NominationResult = (usize, usize, Result<(Arc<EventBatch>, bool, Arc<MemoryReservation>)>);

struct FetchedNomination {
    at: usize,
    trie: usize,
    page: usize,
    place: PageAhead,
    events: Result<(Arc<EventBatch>, bool, Arc<MemoryReservation>)>,
}

struct NominationQueue<F: std::future::Future> {
    sent: SentPages,
    last_row: Option<[u8; 16]>,
    in_flight: FuturesOrdered<F>,
    ahead: ReadAhead,
}

impl<F: std::future::Future<Output = FetchedNomination>> NominationQueue<F> {
    fn fill<'k, 'f, L: Iterator<Item = LiveKey<'k>>>(
        &mut self, reader: &Reader<'_>, walk: &RangeWalk<'k, L>, keyed: &'f [KeyedTrie], window: usize,
        fetch: impl Fn(&'f KeyedTrie, usize, usize, usize, PageAhead) -> F,
    ) -> Result<()> {
        self.sent.follow(walk.at());
        while let Some(next) = walk.pages().get(self.sent.next()) {
            let repeats = next.row.is_some() && next.row == self.last_row;
            match self.sent.step(walk.is_named(next), repeats, !self.in_flight.is_empty()) {
                Sending::Pass => continue,
                Sending::Wait => break,
                Sending::Send => {}
            }
            let file = numbered(keyed, next.trie, miss)?;
            let bytes = file.estimated_page_bytes(next.page);
            let Some(place) = self.ahead.start(window, memory_left(&reader.memory), bytes) else { break };
            let at = self.sent.sent();
            self.last_row = next.row;
            if !self.in_flight.is_empty() { reader.storage.record_lookahead(); }
            self.in_flight.push_back(fetch(file, next.page, at, next.trie, place));
        }
        Ok(())
    }

    async fn receive(&mut self, cancellation: &CancellationToken, unread: usize) -> Result<Option<NominationResult>> {
        let next = next_prefetched(cancellation, &mut self.in_flight).await?.ok_or_else(miss)?;
        self.ahead.end(next.place);
        match self.sent.arrived(next.at, unread) {
            Arrival::Passed => Ok(None),
            Arrival::Read => Ok(Some((next.trie, next.page, next.events))),
            Arrival::Astray => Err(miss()),
        }
    }
}

/// The memory of the keys that wait in a walk.
struct WaitingKeys<'m> {
    bytes: usize,
    scratch: Option<Arc<MemoryReservation>>,
    memory: &'m Arc<MemoryBudget>,
}

impl<'m> WaitingKeys<'m> {
    /// What the walk holds for each key beside its bytes.
    const EACH: usize = 96;

    fn new(memory: &'m Arc<MemoryBudget>) -> Self {
        Self { bytes: 0, scratch: None, memory }
    }

    fn add(&mut self, key: usize) -> Result<()> {
        if self.scratch.is_none() {
            self.bytes = 4096;
        }
        self.bytes = reader_step::waiting_keys_add_bytes(self.bytes, key, Self::EACH);
        match &mut self.scratch {
            Some(scratch) => grow(scratch, self.bytes),
            None => {
                self.scratch = Some(self.memory.reserve(self.bytes)?);
                Ok(())
            }
        }
    }

    /// Takes the memory of a key that a row of a page named.
    fn admit(&mut self, named: Option<Named>) -> Result<Option<Named>> {
        if let Some((key, _)) = &named { self.add(key.len())?; }
        Ok(named)
    }

    /// Frees the room of keys that the walk gave up, for the next ones.
    fn remove(&mut self, Shed { keys, bytes }: Shed) {
        self.bytes = reader_step::waiting_keys_remove_bytes(self.bytes, bytes, keys, Self::EACH);
    }
}

/// What the live keys that a walk takes cost the read.
struct LiveKeys<'a, 'm> {
    hold: &'a mut WaitingKeys<'m>,
    work: &'a mut OrderedWork,
    allowance: Option<&'a mut RowWindowAllowance>,
}

impl LiveKeys<'_, '_> {
    /// Admits one live key, with its bytes where it waits from now on.
    fn take(&mut self, waits: Option<usize>) -> Result<Charged> {
        if let Some(allowance) = self.allowance.as_deref_mut() { allowance.read(1); }
        self.work.versions = self.work.versions.saturating_add(1);
        if let Some(bytes) = waits { self.hold.add(bytes)?; }
        Ok(Charged::of(waits))
    }
}

/// Which versions of each key a seek resolves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SeekVersions {
    /// The versions a read at the cut sees ([`VisibleHistory`]).
    Visible,
    /// The versions a read at the cut sees within the valid time it asks for
    /// ([`rtdb_changes::changes::HistoryWindow`]).
    VisibleWithin(rtdb_read::filter::ValidSelect),
}

impl SeekVersions {
    /// The versions that a decision at `at` reads of each key it seeks in `table`. The newest entry of a typed index suffices.
    pub(super) fn decided_on(table: &TableRef, at: Timestamp) -> Self {
        match reader_step::seek_versions_mode(rtdb_typed_index::seek::Index::named(table).is_some()) {
            reader_step::SeekVersionsMode::VisibleAt => Self::VisibleWithin(rtdb_read::filter::ValidSelect::At(at.0)),
            reader_step::SeekVersionsMode::VisibleAll => Self::Visible,
        }
    }

    /// The valid time that must be settled.
    pub(super) fn window(self) -> rtdb_changes::changes::HistoryWindow {
        match self {
            Self::VisibleWithin(valid) => rtdb_changes::changes::HistoryWindow::of(valid),
            Self::Visible => rtdb_changes::changes::HistoryWindow::always(),
        }
    }

    /// One key's history before a seek gathers it.
    fn history<E: HistoryEvent>(self) -> VisibleHistory<E> { VisibleHistory::within(self.window()) }
}

/// The pages that may hold a version that the read looks for. They stand in any order and may overlap.
pub(super) fn matching_pages<'a>(pages: &'a [KeyedPage], looks: Looks<'a>) -> impl Iterator<Item = &'a KeyedPage> {
    pages.iter().enumerate().filter_map(move |(index, page)| {
        if let Some(next) = pages.get(index + 2) {
            rtdb_budget::prefetch::prefetch_read_l1(next);
        }
        looks.opens(&page_seen(page, None)).then_some(page)
    })
}

/// Bind the page's typed columns once and decode only matching headers, in physical row order.
pub(super) fn collect_matching_page_rows(
    trie: &CatalogTrie,
    events: &EventBatch,
    iids_sorted: bool,
    iids: &[Iid],
    bounds: Option<(Iid, Iid)>,
    admitted: &impl Fn(EventHeader) -> bool,
) -> Result<Vec<(usize, usize, EventHeader)>> {
    let (start, end) = page_ids::selected_on(iids, bounds);
    let targets = iids.get(start..end).ok_or_else(miss)?;
    if targets.is_empty() || events.is_empty() { return Ok(Vec::new()); }
    let headers = events.header_reader()?;
    let mut held = Vec::with_capacity(targets.len().min(headers.len()));
    let keep = |(target, row): (usize, usize)| -> Result<()> {
        if let Some(header) = trie.clip_header(headers.get(row)?) && admitted(header) {
            held.push((start + target, row, header));
        }
        Ok(())
    };
    if let Some(keys) = headers.plain_iids()
        && reader_step::plain_iid_chunk_valid(iids_sorted, keys.len() == headers.len())
    {
        rtdb_format::matching_iid_rows(keys, targets).try_for_each(keep)?;
    } else {
        page_ids::matching_rows(headers.len(), |row| headers.iid(row), targets)?.into_iter().try_for_each(keep)?;
    }
    Ok(held)
}

#[derive(Clone, Copy)]
pub(super) enum SourceBatch<'a> {
    Live(&'a crate::live::IndexBatch),
    Page(&'a EventBatch),
}

impl<'a> SourceBatch<'a> {
    fn is_compact(self) -> bool {
        match self {
            Self::Live(batch) => batch.is_compact(),
            Self::Page(_) => false,
        }
    }

    fn as_event_batch(self) -> &'a EventBatch {
        match self {
            Self::Live(batch) => batch.view(),
            Self::Page(batch) => batch,
        }
    }

    fn header(self, row: usize) -> Result<EventHeader> {
        match self {
            Self::Live(batch) => batch.header(row),
            Self::Page(batch) => batch.header(row),
        }
    }

    fn read_event(self, row: usize) -> Result<StoredEvent> {
        match self {
            Self::Live(batch) => batch.read_event(row),
            Self::Page(batch) => batch.read_event(row),
        }
    }

    fn read_event_with_put_columns(self, row: usize, columns: Option<&[String]>) -> Result<StoredEvent> {
        match self {
            Self::Live(batch) => batch.read_event_with_put_columns(row, columns),
            Self::Page(batch) => batch.read_event_with_put_columns(row, columns),
        }
    }

    fn put_binary_cell(self, row: usize, name: &str) -> Result<Option<&'a [u8]>> {
        match self {
            Self::Live(batch) => batch.put_binary_cell(row, name),
            Self::Page(batch) => batch.put_binary_cell(row, name),
        }
    }

    fn reserve_event_read(self, row: usize, columns: Option<&[String]>, memory: &Arc<MemoryBudget>) -> Result<Arc<MemoryReservation>> {
        match self {
            Self::Live(batch) => batch.reserve_event_read(row, columns, memory),
            Self::Page(batch) => batch.reserve_event_read(row, columns, memory),
        }
    }
}

fn feed_row_outside_intervals(selected: EventSelection<'_>, batch: SourceBatch<'_>, row: usize) -> Result<bool> {
    if let EventSelection::Intervals { keys, .. } = selected && let Some(key) = batch.put_binary_cell(row, "_id")? {
        return Ok(!super::feed::contains(keys, key));
    }
    Ok(false)
}

fn match_range_key<'a>(table: &TableRef, (lo, hi): (&[u8], &[u8]), iid: &'a Iid, bytes: Option<&'a [u8]>) -> Result<Option<&'a [u8]>> {
    match bytes {
        Some(key) if rtdb_storage_encoding::index_key::KeySpan::new(lo, hi).holds(key) => Ok(Some(key)),
        Some(_) => Ok(None),
        None if lo.is_empty() && hi.is_empty() => Ok(Some(&iid.0)),
        None => Err(unordered_id(table)),
    }
}

fn nominate_range_row(
    table: &TableRef,
    bounds: &[(&[u8], &[u8])],
    iid: Iid,
    bytes: Option<&[u8]>,
    nominations: &mut [BTreeMap<Iid, (Vec<u8>, Vec<StoredEvent>)>],
    held: &mut usize,
    scratch: &mut Arc<MemoryReservation>,
) -> Result<()> {
    for (&span, entries) in bounds.iter().zip(nominations.iter_mut()) {
        if entries.contains_key(&iid) { continue; }
        let Some(key) = match_range_key(table, span, &iid, bytes)? else { continue };
        *held = held.saturating_add(key.len()).saturating_add(96);
        grow(scratch, *held)?;
        entries.insert(iid, (key.to_vec(), Vec::new()));
    }
    Ok(())
}

fn page_zone_map_allows(
    opened: &super::super::page_reader::KeyedTrie,
    page: usize,
    compiled: Option<&rtdb_format::zone_map::CompiledZoneMapQuery>,
    record_uncompiled: bool,
    stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
) -> bool {
    if let Some(compiled) = compiled {
        let decision = opened.evaluate_compiled_zone_map_query(page, compiled);
        if let Some(s) = stats { s.record_decision(decision); }
        return decision.may_match();
    }
    if record_uncompiled && let Some(s) = stats {
        s.record_decision(rtdb_format::zone_map::ZoneMapDecision::MayMatch);
    }
    true
}

fn track_hidden_row(header: EventHeader, row: usize, delete: &mut Option<EventHeader>, hidden: &mut BTreeSet<usize>) {
    match header.op {
        EventOp::Delete => *delete = Some(header),
        EventOp::Put if delete.is_some_and(|delete| on_page(delete).hides(&on_page(header))) => { hidden.insert(row); }
        EventOp::Put | EventOp::Erase | EventOp::Redacted => {}
    }
}

fn collect_prefix_pages(
    keyed: &[crate::persisted::page_reader::KeyedTrie],
    looks: Looks<'_>,
) -> Vec<(Iid, usize, usize, Option<Iid>)> {
    let mut pages = Vec::new();
    for (index, trie) in keyed.iter().enumerate() {
        for page in trie.pages.iter() {
            if !looks.opens(&page_seen(page, None)) { continue; }
            pages.push((page.iids.map_or(Iid::MIN, |(first, _)| first), index, page.page, page.only_row()));
        }
    }
    pages.sort_unstable();
    pages
}

fn retain_charged<E: HistoryEvent>(
    event: &E,
    allowance: &mut Option<&mut RowWindowAllowance>,
    charge: &mut ChargeEvent<'_, E>,
) -> Result<()> {
    if let Some(allowance) = allowance.as_deref_mut() { allowance.retain(); }
    charge(event)
}

fn collect_undecided_starts<E: HistoryEvent>(
    iids: &[Iid],
    histories: &[Vec<E>],
    from: i64,
    to: i64,
) -> Vec<(usize, Iid, i64, EventHeader)> {
    iids.iter().zip(histories.iter()).enumerate().filter_map(|(index, (&iid, events))| {
        let headers: Vec<EventHeader> = events.iter().map(HistoryEvent::header).collect();
        visible::open_start(&headers, from, to).map(|(start, shown)| (index, iid, start, shown))
    }).collect()
}

fn merge_start_events<E: HistoryEvent>(
    history: &mut Vec<E>,
    found: Vec<E>,
    from: i64,
    to: i64,
    allowance: &mut Option<&mut RowWindowAllowance>,
    charge: &mut ChargeEvent<'_, E>,
) -> Result<()> {
    let mut merged: Vec<(E, bool)> = std::mem::take(history).into_iter().map(|event| (event, true))
        .chain(found.into_iter().map(|event| (event, false)))
        .collect();
    merged.sort_by_key(|(event, _)| std::cmp::Reverse(event.header().precedence()));
    let headers: Vec<EventHeader> = merged.iter().map(|(event, _)| event.header()).collect();
    let kept = rtdb_changes::changes::window_closure(&visible::by_valid(&headers), from, to);
    for (position, (event, held)) in merged.into_iter().enumerate() {
        if !held {
            if !kept.contains(&position) { continue; }
            retain_charged(&event, allowance, charge)?;
        }
        history.push(event);
    }
    Ok(())
}

pub(super) fn needs_history_page(
    iids: &[Iid], histories: &[VisibleHistory<impl HistoryEvent>], bounds: Option<(Iid, Iid)>, newest: Option<Timestamp>,
) -> bool {
    page_fetch::any_takes(histories, page_ids::selected_on(iids, bounds), |history| {
        !history.in_closure()
            && visible::page_may_add(history.settled_system_from().map(|settled| settled.0), newest.map(|newest| newest.0))
    })
}

fn on_page(header: EventHeader) -> OnPage {
    let (at, place) = header.precedence();
    OnPage { row: number(header.iid), order: (at.0, place), from: header.valid_time.lower().0, to: header.valid_time.upper().0 }
}

/// Keeps `event`, charged to `charge`, where `history` wants it.
fn offer<E: HistoryEvent>(history: &mut VisibleHistory<E>, event: E, charge: &mut ChargeEvent<'_, E>) -> Result<()> {
    if !history.wants(&event.header()) { return Ok(()); }
    charge(&event)?;
    history.insert(event);
    Ok(())
}

#[cfg(test)]
mod batch_tests;
