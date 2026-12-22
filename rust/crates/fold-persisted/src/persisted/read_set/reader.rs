use super::*;
use crate::persisted::page_reader::{PrefetchConfig, next_prefetched};
use futures::stream::FuturesOrdered;
use rtdb_catalog::rebuild_account::RebuildReason;
use rtdb_format::key_bound::{WalkStep, walk_step};
use rtdb_value::coord::Version;

/// Batch IIDs sort by log position. A missing lower bound can never rule a file out.
fn batch_upper_bound(target: Iid, first: Option<Version>, through: Version) -> Option<Iid> {
    if first.is_some_and(|first| batch_iid(first.0) > target) {
        return None;
    }
    Some(target.min(batch_iid(through.0)))
}

/// Reads raw events of the snapshot's live index and current files at one cut.
pub(super) struct Reader<'a> {
    pub(super) snapshot: Snapshot,
    pub(super) storage: &'a Arc<BufferPool>,
    pub(super) memory: Arc<MemoryBudget>,
    pub(super) cancellation: CancellationToken,
    pub(super) cut: Cut,
    pub(super) position: i64,
    pub(super) at_head: bool,
    pub(super) prefetch: PrefetchConfig,
    pub(super) cold_window: Option<crate::persisted::ColdReadWindow>,
    /// The least valid time the read answers at. A version that ended before it, in either time, cannot be shown.
    pub(super) valid_from: Timestamp,
}

impl<'a> Reader<'a> {
    pub(super) fn new(head: &impl ReadBasis, storage: &'a Arc<BufferPool>, cut: Cut, memory: Arc<MemoryBudget>) -> Result<Self> {
        let (snapshot, position, at_head) = view_at(head, cut)?;
        Ok(Self {
            snapshot,
            storage,
            memory,
            cancellation: CancellationToken::new(),
            cut,
            position,
            at_head,
            prefetch: PrefetchConfig::default(),
            cold_window: None,
            valid_from: cut.system_time,
        })
    }

    /// A reader that answers at valid times from `valid_from` on, where that is before the cut's own time.
    pub(super) fn from_valid(mut self, valid_from: Timestamp) -> Self {
        self.valid_from = self.valid_from.min(valid_from);
        self
    }

    pub(super) fn with_prefetch(mut self, prefetch: PrefetchConfig) -> Self {
        self.prefetch = prefetch;
        self
    }

    #[allow(dead_code)]
    pub(super) fn with_cold_window(mut self, window: crate::persisted::ColdReadWindow) -> Self {
        self.cold_window = Some(window);
        self
    }

    /// A reader of every version at or below `head`'s cut, historical files included.
    pub(super) fn history(head: &impl ReadBasis, storage: &'a Arc<BufferPool>, memory: Arc<MemoryBudget>) -> Result<Self> {
        let mut reader = Self::new(head, storage, head.cut(), memory)?;
        reader.at_head = false;
        reader.valid_from = Timestamp::MIN;
        reader.cold_window = Some(crate::persisted::ColdReadWindow::Range {
            from: Timestamp::MIN,
            to: reader.cut.system_time,
        });
        Ok(reader)
    }

    /// A reader of every version `snapshot` holds, historical files included.
    pub(super) fn whole(snapshot: Snapshot, storage: &'a Arc<BufferPool>, memory: Arc<MemoryBudget>) -> Self {
        let cut = Cut { basis: rtdb_value::coord::Cut::new([0; 16], u64::MAX), system_time: Timestamp::MAX };
        Self {
            snapshot,
            storage,
            memory,
            cancellation: CancellationToken::new(),
            cut,
            position: i64::MAX,
            at_head: false,
            prefetch: PrefetchConfig::default(),
            cold_window: Some(crate::persisted::ColdReadWindow::Range {
                from: Timestamp::MIN,
                to: Timestamp::MAX,
            }),
            valid_from: Timestamp::MIN,
        }
    }

    pub(super) fn effective_cold_window(&self) -> crate::persisted::ColdReadWindow {
        if let Some(window) = self.cold_window {
            return window;
        }
        crate::persisted::ColdReadWindow::Range { from: self.floor(), to: self.cut.system_time }
    }

    /// The earlier of the read's least valid time and its system time: a run whose recency does not pass it holds no
    /// version the read can show.
    fn floor(&self) -> Timestamp { self.valid_from.min(self.cut.system_time) }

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

    pub(super) fn admits(&self, event: &StoredEvent) -> bool {
        event.system_from <= self.cut.system_time
            && event.position.is_none_or(|position| position.transaction.0 <= self.position)
    }

    pub(super) fn files(&self, table: &TableRef, iid: Option<Iid>) -> Vec<&CatalogTrie> {
        files_at(&self.snapshot, self.at_head.then(|| self.floor()), table, iid)
    }

    /// Recency partitions use both time axes. A file can hold a version
    /// valid only in the past that still stands at the current system cut.
    pub(super) fn history_files(&self, table: &TableRef) -> Vec<&CatalogTrie> {
        self.snapshot.trie_entries(table)
    }

    async fn open_history_files(
        &self, table: &TableRef, tries: &[&CatalogTrie],
    ) -> Result<Vec<super::super::page_reader::KeyedTrie>> {
        let mut keyed = Vec::with_capacity(tries.len());
        if let Some(entry) = self.snapshot.table_entry(table) {
            for trie in tries {
                keyed.push(super::super::page_reader::KeyedTrie::open(self.storage, &self.memory, &entry.slug, trie).await?);
            }
        } else if !tries.is_empty() {
            return Err(Anomaly::from_code(crate::errors::CORRUPT_PAGE, "Seek files have no table directory entry"));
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
        self.visit_judged(table, selected, put_columns, zone_map_filter, stats, |_, row| match row {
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
        mut visit: impl FnMut(Option<&CatalogTrie>, std::result::Result<StoredEvent, RebuildReason>) -> Result<()> + Send,
    ) -> Result<()> {
        let erased = self.snapshot.lineage_erasures();
        let extra: Vec<_> = unit_mask_columns(erased, table).iter().copied()
            .filter(|column| put_columns.is_some_and(|columns| !columns.iter().any(|name| name.as_str() == *column)))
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
        self.visit_source_rows(table, selected, source_columns, None, zone_map_filter, stats, |batch, row, trie| {
            let event = materialized(match trie {
                None => batch.read_event_with_put_columns(row, source_columns)?,
                Some(_) => batch.read_event(row)?,
            });
            let judged = self.judge(erased, table, trie, event).map(|mut event| {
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
            Some(trie) if !trie.owns(&event.iid) => return Err(RebuildReason::Unowned),
            Some(trie) => trie.clip_event(event).ok_or(RebuildReason::Capped)?,
        };
        let event = masked_stored_event(erased, table, event).ok_or(RebuildReason::Masked)?;
        if self.admits(&event) { Ok(event) } else { Err(RebuildReason::Above) }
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
        self.visit_source_rows(table, selected, columns, Some(cold), None, None, |batch, row, trie| {
            self.storage.record_feed_visit(nominating);
            let header = batch.header(row)?;
            if header.system_from > self.cut.system_time
                || header.position.is_some_and(|position| position.transaction.0 > self.position)
                || trie.is_some_and(|source| !source.owns(&header.iid))
            {
                return Ok(());
            }
            if nominating && header.op != EventOp::Put { return Ok(()); }
            let open = |names: Option<&[String]>| {
                let lease = batch.reserve_event_read(row, names, &self.memory)?;
                let event = batch.read_event_with_put_columns(row, names)?;
                self.storage.record_feed_event(nominating, || feed_event_bytes(&event).ok());
                let clipped = match trie {
                    Some(source) => source.clip_event(event),
                    None => Some(event),
                };
                Ok::<_, Anomaly>((clipped.and_then(|event| masked_stored_event(masks, table, event)), lease))
            };
            // A covered slice still participates as a redaction, but its put payload need
            // never be copied. Inspect the unit column only when the captured mask needs it.
            if header.op == EventOp::Put {
                let version = header.version();
                if identity.len() > 1 || masks.slot(table, header.iid, header.system_from,
                    version.transaction_version().0, version.ordinal()).is_some()
                {
                    let (probe, _lease) = open(Some(&identity[1..]))?;
                    let Some(event) = probe else { return Ok(()) };
                    if !matches!(event.operation, StoredOperation::Put(_)) { return visit(event); }
                }
            }
            if let EventSelection::Intervals { keys, .. } = selected
                && let Some(key) = batch.put_binary_cell(row, "_id")?
                && !super::feed::contains(keys, key)
            {
                return Ok(());
            }
            let (event, _lease) = open(columns)?;
            if let Some(event) = event { visit(event)?; }
            Ok(())
        }).await
    }

    /// Keep the funded source page alive while the caller opens the selected row.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn visit_source_rows(
        &self, table: &TableRef, selected: EventSelection<'_>, source_columns: Option<&[String]>,
        captured_cold: Option<&[CatalogTrie]>,
        zone_map_filter: Option<&rtdb_format::zone_map::ZoneMapFilter<'_>>,
        mut stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
        mut visit: impl FnMut(&EventBatch, usize, Option<&CatalogTrie>) -> Result<()> + Send,
    ) -> Result<()> {
        for segment in self.snapshot.iter_segments(table) {
            // The live directory lists keys, not versions. Probe small unions against the
            // segment itself so masks, cut checks and nomination multiplicity still apply.
            let mut candidates = [Iid::MIN; 8];
            let mut sparse = None;
            if let EventSelection::Intervals { keys, .. } = selected
                && segment.has_binary_keys()
                && !keys.iter().any(|(lo, hi)| lo.is_empty() && hi.is_empty())
            {
                let mut count = 0;
                'ranges: for &(lo, hi) in keys {
                    let _bounds = self.memory.reserve(lo.len().saturating_add(hi.len()).saturating_add(64))?;
                    for (key, iid) in segment.binary_ids(lo, hi) {
                        self.storage.record_live_route(key.len().saturating_add(size_of::<Iid>()));
                        if !selected.meets(iid, iid) || candidates[..count].contains(&iid) { continue; }
                        if count == candidates.len() { count += 1; break 'ranges; }
                        candidates[count] = iid;
                        count += 1;
                    }
                }
                sparse = candidates.get(..count);
            }
            if let Some(iids) = sparse.or_else(|| selected.small_points()) {
                for &iid in iids {
                    for located in segment.iid_sources(iid, &self.memory)? {
                        let (_, row) = located?;
                        if captured_cold.is_some() { self.storage.record_live_route(size_of::<EventHeader>()); }
                        visit(row.batch.view(), row.row, None)?;
                    }
                }
            } else {
                for row in segment.ordered_events()? {
                    if captured_cold.is_some() { self.storage.record_live_route(size_of::<EventHeader>()); }
                    if selected.meets(row.header.iid, row.header.iid) {
                        let source = row.source;
                        visit(source.batch.view(), source.row, None)?;
                    }
                }
            }
        }
        let Some(entry) = self.snapshot.table_entry(table) else { return Ok(()); };
        use crate::persisted::{page_reader, point_routes::Files};
        let evidence = &self.snapshot.live().point_routes;
        let pool = self.storage.read_memory();
        let loaded;
        let cold_tries = if let Some(tries) = captured_cold {
            tries
        } else {
            loaded = crate::persisted::cold_manifests::matching_cold_tries(
                &self.snapshot, self.storage, &self.memory, table, self.effective_cold_window(), Version(0),
                |entry| Ok(selected.small_points().is_none_or(|iids| iids.iter().any(|&iid| entry.matches_iid(iid)))),
                None,
            ).await?;
            &loaded
        };
        for trie in self.files(table, selected.point()).into_iter().chain(cold_tries.iter()) {
            let check = || if self.cancellation.is_cancelled() { Err(page_reader::point_cancelled()) } else { Ok(()) };
            check()?;
            if captured_cold.is_some() {
                let (lo, hi) = rtdb_format::metadata::iid_path::path_range(trie.key.part())?;
                if !selected.meets(lo, hi) { continue; }
            }
            if let Some(prefixes) = trie.iids {
                let (lower, upper) = prefixes.bounds();
                if !selected.meets(lower, upper) { continue; }
            }
            let files = Files::of(trie);
            let point = selected.point().zip(files);
            if let Some(iids) = selected.small_points() {
                if iids.iter().all(|&iid| !rtdb_format::metadata::iid_path::path_contains(trie.key.part(), iid)
                    || files.is_some_and(|files| evidence.excludes(pool, files, iid)))
                {
                    continue;
                }
            }
            let mut routed = page_reader::route_pages(self.storage, &self.memory, check, &entry.slug, trie,
                |first, last| selected.meets(first, last)).await?;
            if captured_cold.is_some() && !routed.is_indexed() {
                return Err(Anomaly::from_code(crate::errors::CORRUPT_PAGE, "Feed history requires a complete page directory"));
            }
            if let EventSelection::Intervals { keys, .. } = selected {
                routed.retain_feed_keys(trie, &self.memory, keys).await?;
            }
            // Do not publish negative point-route evidence when a caller-scoped zone-map filter prunes pages.
            let mut learning = if zone_map_filter.is_none() {
                point.and_then(|(iid, files)| {
                    if !routed.is_indexed() || trie.run_index.is_none() { return None; }
                    let rows = routed.pages.values().try_fold(0usize, |n, (_, rows)| n.checked_add((*rows)?))?;
                    evidence.learn(pool, files, iid, routed.branch_depth, rows)
                })
            } else {
                None
            };
            page_reader::visit_routed_rows(
                routed, &self.memory, &self.cancellation, selected, source_columns, learning.as_mut(),
                zone_map_filter, stats.as_deref_mut(), self.prefetch,
                |batch, row| visit(batch, row, Some(trie)),
            ).await?;
            if let Some(route) = learning { evidence.publish(route); }
        }
        Ok(())
    }

    /// Visits selected events across live segments and persisted tries using a salt-independent
    /// [`rtdb_format::zone_map::ZoneMapQuery`] compiled per directory against each run's `RTDBDIR3`
    /// salt. Automatically folds active closed erasure units from the snapshot when `prune_closed_units` is set.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn visit_selected_with_zone_map_query(
        &self,
        table: &TableRef,
        selected: EventSelection<'_>,
        put_columns: Option<&[String]>,
        zone_map_query: Option<&rtdb_format::zone_map::ZoneMapQuery>,
        mut stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
        visit: &mut Visit<'_>,
    ) -> Result<()> {
        let erased = self.snapshot.lineage_erasures();
        let effective_query: Option<std::borrow::Cow<'_, rtdb_format::zone_map::ZoneMapQuery>> =
            match zone_map_query {
                Some(q) if q.prune_closed_units && q.closed_unit_digests.is_empty() && erased.has_closed_units() => {
                    let mut augmented = q.clone();
                    augmented.closed_unit_digests = erased.closed_units().collect();
                    Some(std::borrow::Cow::Owned(augmented))
                }
                Some(q) => Some(std::borrow::Cow::Borrowed(q)),
                None => None,
            };
        let extra: Vec<_> = unit_mask_columns(erased, table).iter().copied()
            .filter(|column| put_columns.is_some_and(|columns| !columns.iter().any(|name| name.as_str() == *column)))
            .collect();
        let with_units = put_columns.filter(|_| !extra.is_empty()).map(|columns| {
            let mut columns = columns.to_vec();
            columns.extend(extra.iter().map(|column| (*column).to_owned()));
            columns
        });
        let source_columns = with_units.as_deref().or(put_columns);
        let mut admitted = |event: StoredEvent| {
            match masked_stored_event(erased, table, event) {
                Some(mut event) if self.admits(&event) => {
                    if let StoredOperation::Put(cells) = &mut event.operation {
                        for column in &extra { let _ = cells.remove(*column); }
                    }
                    visit(event)
                }
                _ => Ok(()),
            }
        };
        for segment in self.snapshot.iter_segments(table) {
            if let Some(iid) = selected.point() {
                for located in segment.iid_sources(iid, &self.memory)? {
                    let (_, row) = located?;
                    admitted(row.batch.view().read_event_with_put_columns(row.row, source_columns)?)?;
                }
            } else {
                for row in segment.ordered_events()? {
                    if selected.meets(row.header.iid, row.header.iid) {
                        let source = row.source;
                        admitted(source.batch.view().read_event_with_put_columns(source.row, source_columns)?)?;
                    }
                }
            }
        }
        let Some(entry) = self.snapshot.table_entry(table) else { return Ok(()); };
        use crate::persisted::{page_reader, point_routes::Files};
        let evidence = &self.snapshot.live().point_routes;
        let pool = self.storage.read_memory();
        let cold_tries = self.resolve_cold_files(table, selected.point()).await?;
        for trie in self.files(table, selected.point()).into_iter().chain(cold_tries.iter()) {
            let check = || if self.cancellation.is_cancelled() { Err(page_reader::point_cancelled()) } else { Ok(()) };
            check()?;
            if let Some(prefixes) = trie.iids {
                let (lower, upper) = prefixes.bounds();
                if !selected.meets(lower, upper) { continue; }
            }
            let point = selected.point().zip(Files::of(trie));
            if point.is_some_and(|(iid, files)| evidence.excludes(pool, files, iid)) { continue; }
            let routed = page_reader::route_pages(self.storage, &self.memory, check, &entry.slug, trie,
                |first, last| selected.meets(first, last)).await?;
            let mut learning = if effective_query.is_none() {
                point.and_then(|(iid, files)| {
                    if !routed.is_indexed() || trie.run_index.is_none() { return None; }
                    let rows = routed.pages.values().try_fold(0usize, |n, (_, rows)| n.checked_add((*rows)?))?;
                    evidence.learn(pool, files, iid, routed.branch_depth, rows)
                })
            } else {
                None
            };
            let mut uncapped = |event: StoredEvent| match trie.clip_event(event) { Some(event) => admitted(event), None => Ok(()) };
            page_reader::visit_routed_with_zone_map_query_prefetch(
                routed,
                &self.memory,
                &self.cancellation,
                selected,
                source_columns,
                learning.as_mut(),
                effective_query.as_deref(),
                stats.as_deref_mut(),
                self.prefetch,
                &mut uncapped,
            ).await?;
            if let Some(route) = learning { evidence.publish(route); }
        }
        Ok(())
    }

    /// Every version of the entities in `span` at or below the cut, newest first.
    pub(super) async fn events(&self, table: &TableRef, span: (Iid, Iid), charge: &mut ChargeEvent<'_>) -> Result<Vec<StoredEvent>> {
        let mut events = Vec::new();
        self.visit(table, span, &mut |event| {
            charge(&event)?;
            events.push(event);
            Ok(())
        }).await?;
        newest_first(&mut events);
        Ok(events)
    }

    /// Multiple point reads of one table share a trie walk and page decoding.
    pub(super) async fn point_histories(
        &self, table: &TableRef, iids: &[Iid], charge: &mut ChargeEvent<'_>,
    ) -> Result<Vec<Vec<StoredEvent>>> {
        if iids.len() <= 8 {
            let mut histories = Vec::with_capacity(iids.len());
            for &iid in iids {
                histories.push(self.events(table, (iid, iid), charge).await?);
            }
            return Ok(histories);
        }
        self.selected_histories(table, iids, charge).await
    }

    /// The caller supplies distinct identities in increasing order.
    pub(super) async fn selected_histories(
        &self, table: &TableRef, iids: &[Iid], charge: &mut ChargeEvent<'_>,
    ) -> Result<Vec<Vec<StoredEvent>>> {
        let _scratch = self.memory.reserve(iids.len().saturating_mul(size_of::<Iid>() + size_of::<Vec<StoredEvent>>()))?;
        let mut histories = vec![Vec::new(); iids.len()];
        self.visit_selected(table, EventSelection::Selected(iids), None, &mut |event| {
            charge(&event)?;
            let index = iids.binary_search(&event.iid).expect("only requested identities are visited");
            histories[index].push(event);
            Ok(())
        }).await?;
        for events in &mut histories {
            newest_first(events);
        }
        Ok(histories)
    }

    pub(super) async fn visit_identities(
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
    pub(super) async fn stored_keys(&self, table: &TableRef, iids: &[Iid]) -> Result<BTreeMap<Iid, Vec<u8>>> {
        let mut held = 4096_usize;
        let mut scratch = self.memory.reserve(held)?;
        let mut keys = BTreeMap::new();
        self.visit_selected(table, EventSelection::Selected(iids), Some(&["_id".to_owned()]), &mut |event| {
            if keys.contains_key(&event.iid) { return Ok(()); }
            let Some(key) = stored_row_key([&event]) else { return Ok(()); };
            held = held.saturating_add(key.len() + size_of::<(Iid, Vec<u8>)>());
            grow(&mut scratch, held)?;
            keys.insert(event.iid, key);
            Ok(())
        }).await?;
        Ok(keys)
    }

    pub(super) async fn ranges(
        &self, table: &TableRef, bounds: &[(&[u8], &[u8])], charge: &mut ChargeEvent<'_>,
    ) -> Result<Vec<RangeEntries>> {
        let mut held = 4096usize.saturating_add(bounds.len().saturating_mul(96));
        let mut scratch = self.memory.reserve(held)?;
        let mut nominations = vec![BTreeMap::<Iid, (Vec<u8>, Vec<StoredEvent>)>::new(); bounds.len()];
        self.visit_identities(table, |iid, bytes| {
            for (&(lo, hi), entries) in bounds.iter().zip(&mut nominations) {
                if entries.contains_key(&iid) { continue; }
                let key = match bytes {
                    Some(key) if key >= lo && (hi.is_empty() || key < hi) => key,
                    Some(_) => continue,
                    None if lo.is_empty() && hi.is_empty() => &iid.0,
                    None => return Err(unordered_id(table)),
                };
                held = held.saturating_add(key.len()).saturating_add(96);
                grow(&mut scratch, held)?;
                entries.insert(iid, (key.to_vec(), Vec::new()));
            }
            Ok(())
        }).await?;

        let mut results = Vec::with_capacity(bounds.len());
        for entries in nominations {
            results.push(self.range_history(table, entries, &mut scratch, held, charge).await?);
        }
        Ok(results)
    }

    pub(super) async fn range_history(
        &self, table: &TableRef, mut entries: BTreeMap<Iid, (Vec<u8>, Vec<StoredEvent>)>, scratch: &mut Arc<MemoryReservation>,
        held: usize, charge: &mut ChargeEvent<'_>,
    ) -> Result<RangeEntries> {
        // A wide range shares a second table pass rather than decoding the same
        // live segments and Arrow file pages once per matching entity.
        if entries.len() > 8 {
            grow(scratch, held.saturating_add(entries.len().saturating_mul(size_of::<Iid>())))?;
            let iids = entries.keys().copied().collect::<Vec<_>>();
            self.visit_selected(table, EventSelection::Selected(&iids), None, &mut |event| {
                charge(&event)?;
                entries.get_mut(&event.iid).expect("only nominated identities are visited").1.push(event);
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

    pub(super) async fn seek(
        &self, table: &TableRef, seeks: &[KeySeek<'_>], counts: &(dyn Fn(&[StoredEvent]) -> bool + Send + Sync),
        versions: SeekVersions, allowance: Option<&mut RowWindowAllowance>, charge: &mut ChargeEvent<'_>,
    ) -> Result<RangeSeek> {
        self.seek_with_zone_map(table, seeks, counts, versions, allowance, None, None, charge).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn seek_with_zone_map(
        &self, table: &TableRef, seeks: &[KeySeek<'_>], counts: &(dyn Fn(&[StoredEvent]) -> bool + Send + Sync),
        versions: SeekVersions, allowance: Option<&mut RowWindowAllowance>,
        zone_map: Option<&rtdb_format::zone_map::ZoneMapQuery>,
        stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
        charge: &mut ChargeEvent<'_>,
    ) -> Result<RangeSeek> {
        let erased = self.snapshot.lineage_erasures();
        let open = |page: &EventBatch, row, _header| Ok(masked_stored_event(erased, table, page.read_event(row)?));
        self.seek_projecting_with_zone_map(table, seeks, counts, versions, allowance, &open, zone_map, stats, charge).await
    }

    #[allow(dead_code)]
    pub(super) async fn seek_projecting<E: HistoryEvent + Send>(
        &self, table: &TableRef, seeks: &[KeySeek<'_>], counts: &(dyn Fn(&[E]) -> bool + Send + Sync),
        versions: SeekVersions, allowance: Option<&mut RowWindowAllowance>, open: &OpenEvent<'_, E>,
        charge: &mut ChargeEvent<'_, E>,
    ) -> Result<RangeSeek<E>> {
        self.seek_projecting_with_zone_map(table, seeks, counts, versions, allowance, open, None, None, charge).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn seek_projecting_with_zone_map<E: HistoryEvent + Send>(
        &self, table: &TableRef, seeks: &[KeySeek<'_>], counts: &(dyn Fn(&[E]) -> bool + Send + Sync),
        versions: SeekVersions, mut allowance: Option<&mut RowWindowAllowance>, open: &OpenEvent<'_, E>,
        zone_map: Option<&rtdb_format::zone_map::ZoneMapQuery>,
        mut stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
        charge: &mut ChargeEvent<'_, E>,
    ) -> Result<RangeSeek<E>> {
        let mut work = OrderedWork::default();
        if seeks.is_empty() { return Ok(RangeSeek { entries: Vec::new(), work, exhausted: true }); }
        let erased = self.snapshot.lineage_erasures();
        let effective_query: Option<std::borrow::Cow<'_, rtdb_format::zone_map::ZoneMapQuery>> =
            match zone_map {
                Some(q) if q.prune_closed_units && q.closed_unit_digests.is_empty() && erased.has_closed_units() => {
                    let mut augmented = q.clone();
                    augmented.closed_unit_digests = erased.closed_units().collect();
                    Some(std::borrow::Cow::Owned(augmented))
                }
                Some(q) => Some(std::borrow::Cow::Borrowed(q)),
                None if erased.has_closed_units() => Some(std::borrow::Cow::Owned(
                    rtdb_format::zone_map::ZoneMapQuery::unrestricted()
                        .with_closed_units(erased.closed_units().collect()),
                )),
                None => None,
            };
        let history_query = effective_query
            .as_deref()
            .map(rtdb_format::zone_map::ZoneMapQuery::for_history_resolution)
            .filter(|q| !q.is_unrestricted());
        let admitted = |event: &StoredEvent| !hides_stored_event(erased, table, event) && self.admits(event);
        let mut identity = vec!["_id".to_owned()];
        identity.extend(unit_mask_columns(erased, table).iter().map(|column| (*column).to_owned()));
        let mut held = 4096usize;
        let mut scratch = self.memory.reserve(held)?;

        let binary_tag = EntityId::Binary(Vec::new()).handle_parts(&mut [0; 8]).0;
        let ordered_live = seeks.iter().all(|seek| seek.range.start().first() == Some(&binary_tag) && seek.payload().is_some())
            && self.snapshot.iter_segments(table).all(|segment| segment.has_binary_keys());
        if allowance.is_some() && !ordered_live { return Err(row_window_exhausted()); }
        let mut live = Vec::<(Value, Iid)>::new();
        if !ordered_live {
            for segment in self.snapshot.iter_segments(table) {
                work.versions = work.versions.saturating_add(u64::from(segment.row_count()));
                for row in segment.ordered_events()? {
                    let event = row.source.batch.view().read_event_with_put_columns(row.source.row, Some(&identity))?;
                    if !admitted(&event) { continue; }
                    let StoredOperation::Put(cells) = &event.operation else { continue };
                    let Some(id) = cells.get("_id") else { continue };
                    held = held.saturating_add(96);
                    grow(&mut scratch, held)?;
                    live.push((id.clone(), event.iid));
                }
            }
        }
        let row_iids = self.snapshot.row_iids(table)?;
        let seek_iid_bounds: Vec<std::ops::RangeInclusive<Iid>> = seeks
            .iter()
            .map(|seek| match seek.binary_payload() {
                Some((lo, hi)) => super::feed::feed_iid_bounds(&row_iids, lo, (!hi.is_empty()).then_some(hi)),
                None => Iid::MIN..=Iid::MAX,
            })
            .collect();
        let single_point_iid = match seek_iid_bounds.as_slice() {
            [bounds] if bounds.start() == bounds.end() => Some(*bounds.start()),
            _ => None,
        };
        let cold_tries = self.resolve_cold_files(table, single_point_iid).await?;
        let mut tries = self.history_files(table);
        tries.extend(cold_tries.iter());
        tries.retain(|trie| {
            let Ok((path_lo, path_hi)) = rtdb_format::metadata::iid_path::path_range(trie.key.part()) else {
                return true;
            };
            let (trie_lo, trie_hi) = match trie.iids {
                Some(prefixes) => {
                    let (lo, hi) = prefixes.bounds();
                    (path_lo.max(lo), path_hi.min(hi))
                }
                None => (path_lo, path_hi),
            };
            trie_lo <= trie_hi
                && seek_iid_bounds
                    .iter()
                    .any(|bounds| *bounds.start() <= trie_hi && trie_lo <= *bounds.end())
        });
        let mut keyed = self.open_history_files(table, &tries).await?;
        let compiled_nomination: Vec<Option<rtdb_format::zone_map::CompiledZoneMapQuery>> = keyed
            .iter()
            .map(|opened| {
                effective_query
                    .as_deref()
                    .and_then(|q| opened.compile_zone_map_query(q))
            })
            .collect();
        let mut decoded = BTreeMap::<(usize, usize), u64>::new();

        let mut entries = Vec::with_capacity(seeks.len());
        let mut exhausted = true;
        for (seek, iid_bounds) in seeks.iter().zip(&seek_iid_bounds) {
            if seek.wanted == Some(0) {
                exhausted = false;
                entries.push(Vec::new());
                continue;
            }
            // Exact binary point seeks on typed tables route directly by derived IID and
            // per-leaf membership blocks, skipping the Pass-1 `_id` nomination scan entirely.
            if let Some(target_key) = seek.exact_binary_point()
                && iid_bounds.start() == iid_bounds.end()
            {
                let target_iid = *iid_bounds.start();
                let mut resolve_iids = BTreeSet::new();
                if ordered_live {
                    let (lo, hi) = seek.payload().expect("checked binary bounds");
                    for segment in self.snapshot.iter_segments(table) {
                        for (_, iid) in segment.binary_ids(lo, hi) {
                            if let Some(allowance) = allowance.as_deref_mut() {
                                allowance.read(1)?;
                            }
                            work.versions = work.versions.saturating_add(1);
                            resolve_iids.insert(iid);
                        }
                    }
                } else {
                    for (id, iid) in &live {
                        if seek.nominee(table, id, *iid)?.is_some() {
                            resolve_iids.insert(*iid);
                        }
                    }
                }
                if !resolve_iids.contains(&target_iid) {
                    let mut persisted_may_match = false;
                    for (trie, opened) in keyed.iter().enumerate() {
                        for page in opened.pages.iter() {
                            if !seek.meets(page.keys.as_ref()) {
                                continue;
                            }
                            let iids = page.iids.as_ref().map(|(first, last)| (first.0.as_slice(), last.0.as_slice()));
                            if !rtdb_format::key_bound::may_hold_row(iids, &target_iid.0) {
                                continue;
                            }
                            if !opened.admits_points(page.page, &[target_iid], &self.memory).await? {
                                continue;
                            }
                            if let Some(compiled) = compiled_nomination[trie].as_ref() {
                                let decision = opened.evaluate_compiled_zone_map_query(page.page, compiled);
                                if let Some(s) = stats.as_deref_mut() {
                                    s.record_decision(decision);
                                }
                                if !decision.may_match() {
                                    continue;
                                }
                            } else if effective_query.is_some()
                                && let Some(s) = stats.as_deref_mut()
                            {
                                s.record_decision(rtdb_format::zone_map::ZoneMapDecision::MayMatch);
                            }
                            persisted_may_match = true;
                        }
                    }
                    if persisted_may_match {
                        resolve_iids.insert(target_iid);
                    }
                }
                let mut found = Vec::new();
                if !resolve_iids.is_empty() {
                    let iids: Vec<Iid> = resolve_iids.into_iter().collect();
                    let mut no_audit = super::super::page_reader::NoAudit;
                    let histories = self
                        .seek_histories_with_audit_and_zone_map(
                            table,
                            &tries,
                            &mut keyed,
                            &iids,
                            &mut decoded,
                            versions,
                            allowance.as_deref_mut(),
                            open,
                            charge,
                            &mut no_audit,
                            history_query.as_ref(),
                            stats.as_deref_mut(),
                        )
                        .await?;
                    let key_id = EntityId::Binary(target_key.to_vec());
                    for events in histories {
                        if !events.is_empty() {
                            let _ = counts(events.as_slice());
                            found.push((key_id.clone(), events));
                        }
                    }
                }
                entries.push(found);
                continue;
            }
            let mut candidates = BTreeSet::<(Vec<u8>, Iid)>::new();
            let mut resolved = BTreeSet::<Iid>::new();
            let mut live_runs = Vec::new();
            if ordered_live {
                let (lo, hi) = seek.payload().expect("checked binary bounds");
                for segment in self.snapshot.iter_segments(table) {
                    let mut keys = segment.binary_ids(lo, hi);
                    let reverse = seek.reverse;
                    live_runs.push(std::iter::from_fn(move || {
                        if reverse { keys.next_back() } else { keys.next() }
                    }).peekable());
                }
            }
            for (id, iid) in &live {
                if let Some(nominee) = seek.nominee(table, id, *iid)? {
                    held = held.saturating_add(nominee.0.len()).saturating_add(96);
                    grow(&mut scratch, held)?;
                    candidates.insert(nominee);
                }
            }
            let mut pages = Vec::new();
            for (trie, opened) in keyed.iter().enumerate() {
                for page in opened.pages.iter() {
                    if !seek.meets(page.keys.as_ref()) { continue; }
                    if page.iids.is_some_and(|(first, last)| *iid_bounds.end() < first || last < *iid_bounds.start()) {
                        continue;
                    }
                    if let Some(compiled) = compiled_nomination[trie].as_ref() {
                        let decision = opened.evaluate_compiled_zone_map_query(page.page, compiled);
                        if let Some(s) = stats.as_deref_mut() {
                            s.record_decision(decision);
                        }
                        if !decision.may_match() {
                            continue;
                        }
                    } else if effective_query.is_some()
                        && let Some(s) = stats.as_deref_mut()
                    {
                        s.record_decision(rtdb_format::zone_map::ZoneMapDecision::MayMatch);
                    }
                    pages.push((trie, page.page, page.keys.clone()));
                }
            }
            pages.sort_by(|left, right| {
                rtdb_format::key_bound::page_order(seek.reverse, left.2.as_ref().map(slices), right.2.as_ref().map(slices))
            });
            let lookahead = self.prefetch.normalized_lookahead();
            let use_prefetch = allowance.is_none() && lookahead > 1 && pages.len() > 1;
            if use_prefetch {
                // Open all tries up front (free no-op when PageDirectory is already loaded) so both
                // nomination prefetch and history resolution borrow `&keyed` concurrently.
                for opened in &mut keyed {
                    if !opened.pages.is_empty() {
                        opened.ensure_open(&self.memory).await?;
                    }
                }
            }
            let mut unread = pages.as_slice();
            let mut counted = 0usize;
            let mut found = Vec::new();
            if use_prefetch {
                let mut prefetch_next = 0usize;
                let mut in_flight = FuturesOrdered::new();
                let mut in_flight_bytes = 0usize;
                while seek.wanted.is_none_or(|wanted| counted < wanted) {
                    let room = seek.wanted.map_or(SEEK_HISTORY_BATCH, |wanted| (wanted - counted).min(SEEK_HISTORY_BATCH));
                    let following = unread.first().map(|(_, _, keys)| keys.as_ref());
                    let next_live = next_live_key(&mut live_runs, seek.reverse);
                    let settled = seek.settled_prefix(&candidates, room, following, next_live.map(|(_, key, _)| key));
                    let mut live_advanced = false;
                    let mut added = 0;
                    while settled + added < room {
                        let Some((run, key, iid)) = next_live_key(&mut live_runs, seek.reverse) else { break; };
                        let mut handle = Vec::with_capacity(key.len() + 1);
                        handle.push(binary_tag);
                        handle.extend_from_slice(key);
                        if !seek.settled(&handle, following, None) { break; }
                        live_runs[run].next();
                        live_advanced = true;
                        work.versions = work.versions.saturating_add(1);
                        if !resolved.contains(&iid) {
                            held = held.saturating_add(handle.len()).saturating_add(96);
                            grow(&mut scratch, held)?;
                            added += usize::from(candidates.insert((handle, iid)));
                        }
                    }
                    let step = walk_step(live_advanced, settled, room, !unread.is_empty());
                    if matches!(step, WalkStep::Recount) { continue; }
                    if matches!(step, WalkStep::ReadPage) {
                        let window = if unread.len() == pages.len() && seek.wanted.is_some_and(|w| w <= 2) {
                            lookahead.min(2)
                        } else {
                            lookahead
                        };
                        while in_flight.len() < window && prefetch_next < pages.len() {
                            let (ptrie, ppage, _) = pages[prefetch_next];
                            let est_bytes = keyed[ptrie].estimated_page_bytes(ppage);
                            if !in_flight.is_empty() {
                                let headroom = self.memory.limit_bytes().saturating_sub(self.memory.used_bytes());
                                let effective_cap = self.prefetch.max_in_flight_bytes.min(headroom);
                                if in_flight_bytes.saturating_add(est_bytes) > effective_cap {
                                    break;
                                }
                            }
                            prefetch_next += 1;
                            in_flight_bytes = in_flight_bytes.saturating_add(est_bytes);
                            let trie_ref = &keyed[ptrie];
                            let memory_ref = &self.memory;
                            let id_cols = identity.as_slice();
                            if !in_flight.is_empty() { self.storage.record_lookahead(); }
                            in_flight.push_back(async move {
                                let events = trie_ref.opened_event_batch(ppage, memory_ref, Some(id_cols)).await;
                                (ptrie, ppage, est_bytes, events)
                            });
                        }
                        let (trie, page, est_bytes, events_res) =
                            next_prefetched(&self.cancellation, &mut in_flight).await?.expect("in_flight contains the next nominated page");
                        in_flight_bytes = in_flight_bytes.saturating_sub(est_bytes);
                        if let Some(s) = stats.as_deref_mut() {
                            s.record_decoded();
                        }
                        let (events, _, _charge) = events_res?;
                        decoded.insert((trie, page), events.len() as u64);
                        let fast_binary_bounds = (ordered_live && identity.len() == 1)
                            .then(|| seek.binary_payload())
                            .flatten();
                        for row in 0..events.len() {
                            if let Some((lo, hi)) = fast_binary_bounds
                                && let Some(id_bytes) = events.put_binary_cell(row, "_id")?
                            {
                                let Some(header) = tries[trie].clip_header(events.header(row)?) else { continue; };
                                if header.op != rtdb_value::time::EventOp::Put
                                    || header.system_from > self.cut.system_time
                                    || header.position.is_some_and(|position| position.transaction.0 > self.position)
                                    || crate::erasure::hides_put_header(erased, table, header)
                                    || resolved.contains(&header.iid)
                                    || id_bytes < lo
                                    || (!hi.is_empty() && id_bytes >= hi)
                                {
                                    continue;
                                }
                                let mut handle = Vec::with_capacity(id_bytes.len() + 1);
                                handle.push(binary_tag);
                                handle.extend_from_slice(id_bytes);
                                held = held.saturating_add(handle.len()).saturating_add(96);
                                grow(&mut scratch, held)?;
                                candidates.insert((handle, header.iid));
                                continue;
                            }
                            let Some(event) = tries[trie].clip_event(events.read_event(row)?) else { continue; };
                            if !admitted(&event) { continue; }
                            let StoredOperation::Put(cells) = &event.operation else { continue };
                            let Some(id) = cells.get("_id") else { continue };
                            if resolved.contains(&event.iid) { continue; }
                            if let Some(nominee) = seek.nominee(table, id, event.iid)? {
                                held = held.saturating_add(nominee.0.len()).saturating_add(96);
                                grow(&mut scratch, held)?;
                                candidates.insert(nominee);
                            }
                        }
                        unread = &unread[1..];
                        continue;
                    }
                    if matches!(step, WalkStep::Drained) { break; }
                    let batch = (0..settled)
                        .filter_map(|_| if seek.reverse { candidates.pop_last() } else { candidates.pop_first() })
                        .collect::<Vec<_>>();
                    let mut iids = batch.iter().map(|(_, iid)| *iid).collect::<Vec<_>>();
                    iids.sort();
                    iids.dedup();
                    let mut no_audit = super::super::page_reader::NoAudit;
                    let (mut histories, _) = self.seek_histories_opened(
                        table, &tries, &keyed, &iids, None, &mut decoded, versions, open, charge,
                        &mut no_audit, history_query.as_ref(), stats.as_deref_mut(),
                    ).await?;
                    for (key, iid) in batch {
                        if !resolved.insert(iid) { continue; }
                        let events = std::mem::take(&mut histories[iids.binary_search(&iid).expect("each nominee's history was read")]);
                        if counts(events.as_slice()) { counted += 1; }
                        found.push((EntityId::from_handle_bytes(&key)?, events));
                    }
                }
                // Explicitly drop any unconsumed in-flight prefetch futures on early LIMIT exit.
                drop(in_flight);
            } else {
                while seek.wanted.is_none_or(|wanted| counted < wanted) {
                    let room = seek.wanted.map_or(SEEK_HISTORY_BATCH, |wanted| (wanted - counted).min(SEEK_HISTORY_BATCH));
                    let following = unread.first().map(|(_, _, keys)| keys.as_ref());
                    let next_live = next_live_key(&mut live_runs, seek.reverse);
                    let settled = seek.settled_prefix(&candidates, room, following, next_live.map(|(_, key, _)| key));
                    // Fill a prefix from whichever source may nominate the next unsettled key.
                    let mut live_advanced = false;
                    let mut added = 0;
                    while settled + added < room {
                        let Some((run, key, iid)) = next_live_key(&mut live_runs, seek.reverse) else { break; };
                        let mut handle = Vec::with_capacity(key.len() + 1);
                        handle.push(binary_tag);
                        handle.extend_from_slice(key);
                        if !seek.settled(&handle, following, None) { break; }
                        if let Some(allowance) = allowance.as_deref_mut() { allowance.read(1)?; }
                        live_runs[run].next();
                        live_advanced = true;
                        work.versions = work.versions.saturating_add(1);
                        if !resolved.contains(&iid) {
                            held = held.saturating_add(handle.len()).saturating_add(96);
                            grow(&mut scratch, held)?;
                            added += usize::from(candidates.insert((handle, iid)));
                        }
                    }
                    let step = walk_step(live_advanced, settled, room, !unread.is_empty());
                    if matches!(step, WalkStep::Recount) { continue; }
                    if matches!(step, WalkStep::ReadPage) {
                        let (trie, page, _) = &unread[0];
                        let window = allowance.as_deref_mut().filter(|_| !decoded.contains_key(&(*trie, *page)));
                        let (events, _charge) = keyed[*trie].event_page(*page, &self.memory, Some(&identity), window).await?;
                        if let Some(s) = stats.as_deref_mut() {
                            s.record_decoded();
                        }
                        decoded.insert((*trie, *page), events.len() as u64);
                        let fast_binary_bounds = (ordered_live && identity.len() == 1)
                            .then(|| seek.binary_payload())
                            .flatten();
                        for row in 0..events.len() {
                            if let Some((lo, hi)) = fast_binary_bounds
                                && let Some(id_bytes) = events.put_binary_cell(row, "_id")?
                            {
                                let Some(header) = tries[*trie].clip_header(events.header(row)?) else { continue; };
                                if header.op != rtdb_value::time::EventOp::Put
                                    || header.system_from > self.cut.system_time
                                    || header.position.is_some_and(|position| position.transaction.0 > self.position)
                                    || crate::erasure::hides_put_header(erased, table, header)
                                    || resolved.contains(&header.iid)
                                    || id_bytes < lo
                                    || (!hi.is_empty() && id_bytes >= hi)
                                {
                                    continue;
                                }
                                let mut handle = Vec::with_capacity(id_bytes.len() + 1);
                                handle.push(binary_tag);
                                handle.extend_from_slice(id_bytes);
                                held = held.saturating_add(handle.len()).saturating_add(96);
                                grow(&mut scratch, held)?;
                                candidates.insert((handle, header.iid));
                                continue;
                            }
                            let Some(event) = tries[*trie].clip_event(events.read_event(row)?) else { continue; };
                            if !admitted(&event) { continue; }
                            let StoredOperation::Put(cells) = &event.operation else { continue };
                            let id = match allowance.as_deref() {
                                Some(window) => window.nomination_id(cells.get("_id"))?,
                                None => match cells.get("_id") {
                                    Some(id) => id,
                                    None => continue,
                                },
                            };
                            if resolved.contains(&event.iid) { continue; }
                            if let Some(nominee) = seek.nominee(table, id, event.iid)? {
                                held = held.saturating_add(nominee.0.len()).saturating_add(96);
                                grow(&mut scratch, held)?;
                                candidates.insert(nominee);
                            }
                        }
                        unread = &unread[1..];
                        continue;
                    }
                    if matches!(step, WalkStep::Drained) { break; }
                    let batch = (0..settled)
                        .filter_map(|_| if seek.reverse { candidates.pop_last() } else { candidates.pop_first() })
                        .collect::<Vec<_>>();
                    let mut iids = batch.iter().map(|(_, iid)| *iid).collect::<Vec<_>>();
                    iids.sort();
                    iids.dedup();
                    let mut no_audit = super::super::page_reader::NoAudit;
                    let mut histories = self.seek_histories_with_audit_and_zone_map(
                        table, &tries, &mut keyed, &iids, &mut decoded, versions, allowance.as_deref_mut(), open, charge,
                        &mut no_audit, history_query.as_ref(), stats.as_deref_mut(),
                    ).await?;
                    for (key, iid) in batch {
                        if !resolved.insert(iid) { continue; }
                        let events = std::mem::take(&mut histories[iids.binary_search(&iid).expect("each nominee's history was read")]);
                        if counts(events.as_slice()) { counted += 1; }
                        found.push((EntityId::from_handle_bytes(&key)?, events));
                    }
                }
            }
            // Prefetch submission is not consumption. Only a processed page leaves
            // the unread suffix. An exact point above resolves its whole domain.
            exhausted &= unread.is_empty() && candidates.is_empty()
                && next_live_key(&mut live_runs, seek.reverse).is_none();
            entries.push(found);
        }
        work.pages = decoded.len() as u64;
        work.versions = decoded.values().fold(work.versions, |total, rows| total.saturating_add(*rows));
        Ok(RangeSeek { entries, work, exhausted })
    }

    /// Resolves visible or retained histories directly for sorted, deduplicated physical [`Iid`]s
    /// without running a Pass-1 `_id` nomination scan, loading each overlapping persisted leaf page
    /// at most once with optional `RTDBDIR3` zone-map pruning and put-column projection.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn seek_iids_projecting_with_zone_map<E: HistoryEvent + Send>(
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
        debug_assert!(iids.windows(2).all(|w| w[0] < w[1]), "seek_iids requires sorted, deduplicated IIDs");
        let erased = self.snapshot.lineage_erasures();
        // No nomination pass here. Closed units still cover older versions.
        let history_query = zone_map
            .map(rtdb_format::zone_map::ZoneMapQuery::for_history_resolution)
            .filter(|q| !q.is_unrestricted());
        let extra: Vec<_> = unit_mask_columns(erased, table)
            .iter()
            .copied()
            .filter(|column| put_columns.is_some_and(|columns| !columns.iter().any(|name| name.as_str() == *column)))
            .collect();
        let with_units = put_columns.filter(|_| !extra.is_empty()).map(|columns| {
            let mut columns = columns.to_vec();
            columns.extend(extra.iter().map(|column| (*column).to_owned()));
            columns
        });
        let source_columns = with_units.as_deref().or(put_columns);

        let cold_tries = self.resolve_cold_files(table, None).await?;
        let mut tries = self.history_files(table);
        tries.extend(cold_tries.iter());
        let mut keyed = self.open_history_files(table, &tries).await?;
        for opened in &mut keyed {
            if !opened.pages.is_empty() {
                opened.ensure_open(&self.memory).await?;
            }
        }
        let mut decoded = BTreeMap::<(usize, usize), u64>::new();
        let mut no_audit = super::super::page_reader::NoAudit;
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
            &mut no_audit,
            history_query.as_ref(),
            stats.as_deref_mut(),
        ).await?;
        let work = OrderedWork {
            pages: decoded.len() as u64,
            versions: decoded.values().copied().fold(live_versions, u64::saturating_add),
        };
        Ok((histories, work))
    }

    /// Finds the first distinct admitted puts, skipping file pages past the settled IID frontier.
    pub(super) async fn iid_prefix(
        &self, table: &TableRef, (lo, hi): (Iid, Iid), tries: &[&CatalogTrie],
        keyed: &mut [crate::persisted::page_reader::KeyedTrie], wanted: usize,
    ) -> Result<Vec<Iid>> {
        let erased = self.snapshot.lineage_erasures();
        let columns: Vec<_> = unit_mask_columns(erased, table).iter().map(|column| (*column).to_owned()).collect();
        let _scratch = self.memory.reserve(wanted.saturating_mul(64))?;
        let mut iids = BTreeSet::new();
        let past = |iids: &BTreeSet<Iid>, iid| iids.len() == wanted && iids.last().is_some_and(|last| *last < iid);
        let consider = |iids: &mut BTreeSet<Iid>, event: StoredEvent| {
            if self.admits(&event) && matches!(&event.operation, StoredOperation::Put(_))
                && !hides_stored_event(erased, table, &event)
                && iids.insert(event.iid) && iids.len() > wanted
            {
                iids.pop_last();
            }
        };
        for segment in self.snapshot.iter_segments(table) {
            let walked = segment.trie().try_visit_leaves(|leaf| {
                let (first, last) = rtdb_format::metadata::iid_path::path_range(leaf.path().as_slice()).map_err(Some)?;
                if first > hi || past(&iids, first) { return Err(None); }
                if last < lo { return Ok(()); }
                let (rows, _charge) = leaf.sorted_rows_in(segment.as_ref(), &self.memory).map_err(Some)?;
                for row in rows {
                    let source = segment.row(row).map_err(Some)?;
                    let header = source.header().map_err(Some)?;
                    if header.iid < lo { continue; }
                    if header.iid > hi || past(&iids, header.iid) { return Err(None); }
                    let event = source.batch.view().read_event_with_put_columns(source.row, Some(&columns)).map_err(Some)?;
                    consider(&mut iids, event);
                }
                Ok(())
            });
            if let Err(Some(error)) = walked { return Err(error); }
        }
        let mut pages = Vec::new();
        for (index, trie) in keyed.iter().enumerate() {
            for page in trie.pages.iter() {
                let (first, last) = page.iids.unwrap_or((Iid::MIN, Iid::MAX));
                if first <= hi && lo <= last {
                    pages.push((first, index, page.page));
                }
            }
        }
        pages.sort_unstable();
        for (first, trie, page) in pages {
            if past(&iids, first) { break; }
            let (events, _charge) = keyed[trie].event_page(page, &self.memory, Some(&columns), None).await?;
            for row in 0..events.len() {
                let event = events.read_event(row)?;
                if lo <= event.iid && event.iid <= hi
                    && let Some(event) = tries[trie].clip_event(event)
                {
                    consider(&mut iids, event);
                }
            }
        }
        Ok(iids.into_iter().collect())
    }

    pub(super) fn projection<'p, T>(
        &'p self, table: &'p TableRef, project: &'p (impl Fn(&EventRef<'_>) -> Result<Option<T>> + Sync),
    ) -> impl Fn(&EventBatch, usize, EventHeader) -> Result<Option<ProjectedEvent<T>>> + Send + Sync + 'p {
        move |page, row, mut header| {
            let event = page.borrow_event(row)?;
            let erased = self.snapshot.lineage_erasures();
            let Some(op) = crate::erasure::masked_event_op(erased, table, header, || {
                rtdb_catalog::erasure_units_of(table, &event, &self.memory)
            })? else { return Ok(None); };
            header.op = op;
            let put = if op == EventOp::Put { project(&event)? } else { None };
            Ok(Some(ProjectedEvent { header, put }))
        }
    }

    /// The history of each of the sorted `iids`, newest first: from the live segments, and of each file from the pages
    /// whose IID bounds may hold one of them, each version `versions` keeps charged to `charge`. Every page decoded is
    /// recorded in `decoded` with its row count.
    /// A visible history can omit a data page once every selected key it could hold settles above the page's upper
    /// system-time bound. Retained histories keep their full page footprint.
    pub(super) async fn seek_histories<E: HistoryEvent + Send>(
        &self, table: &TableRef, tries: &[&CatalogTrie], keyed: &mut [super::super::page_reader::KeyedTrie], iids: &[Iid],
        decoded: &mut BTreeMap<(usize, usize), u64>, versions: SeekVersions,
        allowance: Option<&mut RowWindowAllowance>, open: &OpenEvent<'_, E>, charge: &mut ChargeEvent<'_, E>,
    ) -> Result<Vec<Vec<E>>> {
        let mut no_audit = super::super::page_reader::NoAudit;
        self.seek_histories_with_audit(table, tries, keyed, iids, decoded, versions, allowance, open, charge, &mut no_audit).await
    }

    /// Audit-capable variant of [`Self::seek_histories`]. When `A` is [`super::super::page_reader::NoAudit`],
    /// `A::ENABLED` is `false` at compile time and all audit leaf work compiles away completely.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn seek_histories_with_audit<E: HistoryEvent + Send, A: super::super::page_reader::AuditSink>(
        &self, table: &TableRef, tries: &[&CatalogTrie], keyed: &mut [super::super::page_reader::KeyedTrie], iids: &[Iid],
        decoded: &mut BTreeMap<(usize, usize), u64>, versions: SeekVersions,
        allowance: Option<&mut RowWindowAllowance>, open: &OpenEvent<'_, E>, charge: &mut ChargeEvent<'_, E>,
        audit: &mut A,
    ) -> Result<Vec<Vec<E>>> {
        self.seek_histories_with_audit_and_zone_map(
            table, tries, keyed, iids, decoded, versions, allowance, open, charge, audit, None, None,
        ).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn seek_histories_with_audit_and_zone_map<E: HistoryEvent + Send, A: super::super::page_reader::AuditSink>(
        &self, table: &TableRef, tries: &[&CatalogTrie], keyed: &mut [super::super::page_reader::KeyedTrie], iids: &[Iid],
        decoded: &mut BTreeMap<(usize, usize), u64>, versions: SeekVersions,
        mut allowance: Option<&mut RowWindowAllowance>, open: &OpenEvent<'_, E>, charge: &mut ChargeEvent<'_, E>,
        audit: &mut A,
        history_zone_map: Option<&rtdb_format::zone_map::ZoneMapQuery>,
        mut stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
    ) -> Result<Vec<Vec<E>>> {
        let mut histories = iids.iter().map(|_| SoughtHistory::of(versions)).collect::<Vec<_>>();
        let mut retain = |event: &E, allowance: &mut Option<&mut RowWindowAllowance>| {
            if let Some(allowance) = allowance.as_deref_mut() { allowance.retain()?; }
            charge(event)
        };
        let admitted = |header: EventHeader| header.system_from <= self.cut.system_time
            && header.position.is_none_or(|position| position.transaction.0 <= self.position);
        // Where the live segments alone settle a key for the read's window, the read examines only the window's closure
        // among them (`rtdb_typed::changes::window_closure`): each live header is in memory, so choosing decodes no row,
        // and only the versions kept are charged. The key's persisted pages are older and not wanted.
        let live_closures = iids.iter().zip(&histories).map(|(&iid, history)| {
            let SoughtHistory::Visible(history) = history else { return Ok(None); };
            let mut headers = Vec::new();
            for (segment_at, segment) in self.snapshot.iter_segments(table).enumerate() {
                for (ordinal, source) in segment.iid_sources(iid, &self.memory)?.enumerate() {
                    let (header, _) = source?;
                    if admitted(header) { headers.push((header, (segment_at, ordinal))); }
                }
            }
            headers.sort_by(|(left, _), (right, _)| {
                right.precedence().cmp(&left.precedence())
            });
            let newest_first: Vec<_> = headers.iter().map(|(header, _)| *header).collect();
            Ok(history.live_closure(&newest_first).map(|kept| {
                kept.into_iter().map(|position| headers[position].1).collect::<std::collections::BTreeSet<_>>()
            }))
        }).collect::<Result<Vec<_>>>()?;
        for (segment_at, segment) in self.snapshot.iter_segments(table).enumerate() {
            for (index, &iid) in iids.iter().enumerate() {
                // Headers are ordered newest first from the segment's index, which decodes no row. Each one examined
                // is charged; once the history no longer wants a version, every older one is left unexamined.
                let mut located = segment.iid_sources(iid, &self.memory)?.enumerate()
                    .map(|(ordinal, source)| source.map(|(header, row)| (header, row, ordinal)))
                    .collect::<Result<Vec<_>>>()?;
                located.sort_by(|(left, ..), (right, ..)| {
                    right.precedence().cmp(&left.precedence())
                });
                for (header, row, ordinal) in located {
                    if live_closures[index].as_ref().is_some_and(|kept| !kept.contains(&(segment_at, ordinal))) { continue; }
                    if let Some(allowance) = allowance.as_deref_mut() { allowance.examine_history_header()?; }
                    if !histories[index].wants(&header) { break; }
                    if !admitted(header) { continue; }
                    let Some(event) = open(row.batch.view(), row.row, header)? else { continue; };
                    if A::ENABLED {
                        let canonical = rtdb_format::page_directory::canonical_event_batch_row_bytes(row.batch.view(), row.row)?;
                        let row_index = u32::try_from(row.row).unwrap_or(u32::MAX);
                        audit.record_live_row(header, row_index, canonical)?;
                    }
                    histories[index].offer(event, &mut |event| retain(event, &mut allowance))?;
                }
            }
        }
        // A history the live versions leave unsettled over a narrower window reads its persisted versions by valid
        // time (`window_closure`), below. An audited read keeps the recency order its audit records.
        if !A::ENABLED {
            for history in &mut histories {
                if let SoughtHistory::Visible(history) = history { history.enter_closure(); }
            }
        }
        let compiled_history: Vec<Option<rtdb_format::zone_map::CompiledZoneMapQuery>> = keyed
            .iter()
            .map(|keyed| history_zone_map.and_then(|q| keyed.compile_zone_map_query(q)))
            .collect();
        let mut history_pages: Vec<(usize, usize, Option<(Iid, Iid)>, Option<Timestamp>)> = keyed
            .iter()
            .enumerate()
            .flat_map(|(trie, keyed)| {
                matching_pages(&keyed.pages, iids)
                    .map(move |page| (trie, page.page, page.iids, page.max_system_from))
            })
            .collect();
        if versions.visible() {
            history_pages.sort_by_key(|(_, _, _, newest)| std::cmp::Reverse(*newest));
        }
        for (trie, page, bounds, newest) in history_pages {
            let keyed = &mut keyed[trie];
            let compiled = compiled_history[trie].as_ref();
            if !needs_history_page(iids, &histories, bounds, newest) { continue; }
            if let Some(compiled) = compiled {
                let decision = keyed.evaluate_compiled_zone_map_query(page, compiled);
                if let Some(s) = stats.as_deref_mut() {
                    s.record_decision(decision);
                }
                if !decision.may_match() {
                    continue;
                }
            }
            if !keyed.admits_points(page, iids, &self.memory).await? { continue; }
            let window = allowance.as_deref_mut().filter(|_| !decoded.contains_key(&(trie, page)));
            let (events, iids_sorted, _charge) = keyed.event_page_with_order(page, &self.memory, None, window).await?;
            if let Some(s) = stats.as_deref_mut() {
                s.record_decoded();
            }
            decoded.insert((trie, page), events.len() as u64);
            let mut held = collect_matching_page_rows(tries[trie], &events, iids_sorted, iids, bounds, &admitted)?;
            held.sort_by_key(|(_, _, header)| std::cmp::Reverse(header.precedence()));
            let mut page_leaves: Option<Vec<rtdb_history::merkle::Hash>> = None;
            for (index, row, header) in held {
                if !histories[index].wants(&header) { continue; }
                if let Some(event) = open(&events, row, header)? {
                    if A::ENABLED {
                        let directory = keyed.directory().map(Arc::as_ref);
                        if let Some(page_salt) = directory
                            .and_then(|dir| dir.audit())
                            .and_then(|audit| audit.pages.get(page))
                            .map(|entry| entry.page_salt)
                        {
                            let leaves = match &page_leaves {
                                Some(leaves) => leaves,
                                None => {
                                    let built = rtdb_format::page_directory::event_batch_audit_leaves(&events, &page_salt)?;
                                    page_leaves.insert(built)
                                }
                            };
                            let row_index = u32::try_from(row).unwrap_or(u32::MAX);
                            audit.record_persisted_row(tries[trie], directory, page, row_index, header, leaves)?;
                        }
                    }
                    histories[index].offer(event, &mut |event| retain(event, &mut allowance))?;
                }
            }
        }
        for (index, &iid) in iids.iter().enumerate() {
            let SoughtHistory::Visible(history) = &mut histories[index] else { continue; };
            if !history.in_closure() { continue; }
            let (from, to) = history.window_bounds();
            let candidates: Vec<(usize, super::super::page_reader::KeyedPage)> = keyed.iter().enumerate()
                .flat_map(|(trie, keyed)| keyed.pages.iter()
                    .filter(|page| page.iids.is_none_or(|(first, last)| first <= iid && iid <= last))
                    .map(move |page| (trie, page.clone())))
                .collect();
            let mut collected = history.take_events();
            let mut read = BTreeSet::new();
            // Every version meeting the window: the pages whose valid bounds meet it.
            for (trie, page) in candidates.iter().filter(|(_, page)| page.may_meet(from, to)) {
                read.insert((*trie, page.page));
                self.read_iid_page(table, tries, keyed, *trie, page.page, iid, decoded, allowance.as_deref_mut(), open, &admitted, &mut collected).await?;
            }
            // Each slice crossing an edge of the window: the pages that could hold a nearer newer bound, nearest first.
            loop {
                collected.sort_by_key(|event| std::cmp::Reverse(event.header().precedence()));
                let headers: Vec<EventHeader> = collected.iter().map(|event| event.header()).collect();
                let index_of = visible::by_valid(&headers);
                let mut next = None;
                for edge in rtdb_typed::changes::window_edges(&index_of, from, to) {
                    let found = edge.bound(&index_of).map(|position| edge.reach(index_of.span(position)));
                    let than = headers[edge.position].system_from;
                    let nearest = candidates.iter()
                        .filter(|(trie, page)| !read.contains(&(*trie, page.page)))
                        .filter(|(_, page)| page.max_system_from.is_none_or(|newest| newest >= than))
                        .filter(|(_, page)| {
                            let (lower, upper) = page.valid.map_or((i64::MIN, i64::MAX), |(lower, upper)| (lower.0, upper.0));
                            edge.may_improve(lower, upper, found)
                        })
                        .min_by_key(|(_, page)| {
                            let (lower, upper) = page.valid.map_or((i64::MIN, i64::MAX), |(lower, upper)| (lower.0, upper.0));
                            match edge.side {
                                rtdb_typed::changes::EdgeSide::After => lower.max(edge.from),
                                rtdb_typed::changes::EdgeSide::Before => -(upper.min(edge.to).saturating_sub(1)),
                            }
                        });
                    if let Some((trie, page)) = nearest { next = Some((*trie, page.page)); break; }
                }
                let Some((trie, page)) = next else { break; };
                read.insert((trie, page));
                self.read_iid_page(table, tries, keyed, trie, page, iid, decoded, allowance.as_deref_mut(), open, &admitted, &mut collected).await?;
            }
            // Keep, charge and hold only the closure, newest first.
            let headers: Vec<EventHeader> = collected.iter().map(|event| event.header()).collect();
            let kept = rtdb_typed::changes::window_closure(&visible::by_valid(&headers), from, to);
            let mut events = Vec::with_capacity(kept.len());
            for (position, event) in collected.into_iter().enumerate() {
                if !kept.contains(&position) { continue; }
                retain(&event, &mut allowance)?;
                events.push(event);
            }
            history.finish_closure(events);
        }
        let mut histories: Vec<Vec<E>> = histories.into_iter().map(SoughtHistory::into_events).collect();
        self.read_starts(table, iids, &mut histories, versions, decoded, allowance, open, charge).await?;
        Ok(histories)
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
        use crate::persisted::{ColdReadWindow, cold_manifests};
        let SeekVersions::VisibleWithin(valid) = versions else { return Ok(()); };
        if self.snapshot.cold_archive(table).is_none_or(|archive| archive.is_empty()) { return Ok(()); }
        let (from, to) = rtdb_typed::changes::HistoryWindow::of(valid).bounds();
        let undecided: Vec<(usize, i64, EventHeader)> = histories.iter().enumerate().filter_map(|(index, events)| {
            let headers: Vec<EventHeader> = events.iter().map(HistoryEvent::header).collect();
            visible::open_start(&headers, from, to).map(|(start, shown)| (index, start, shown))
        }).collect();
        let Some(least) = undecided.iter().map(|(_, start, _)| Timestamp(*start)).min() else { return Ok(()); };
        let Some(written) = undecided.iter().map(|(_, _, shown)| shown.version().transaction_version()).min() else { return Ok(()); };
        let opened = self.effective_cold_window();
        let earlier = ColdReadWindow::Range { from: least.min(self.cut.system_time), to: self.cut.system_time };
        let cold = cold_manifests::matching_cold_tries(
            &self.snapshot, self.storage, &self.memory, table, earlier, written,
            |entry| {
                let cap = self.snapshot.inherited_cold_cap(table, entry.trie_key.through());
                Ok(!cold_manifests::entry_matches_window(entry, opened, cap)
                    && undecided.iter().any(|(index, _, shown)| {
                        shown.version().transaction_version() <= entry.trie_key.through() && entry.matches_iid(iids[*index])
                    }))
            },
            None,
        ).await?;
        if cold.is_empty() { return Ok(()); }
        let tries: Vec<&CatalogTrie> = cold.iter().collect();
        let mut keyed = self.open_history_files(table, &tries).await?;
        let admitted = |header: EventHeader| header.system_from <= self.cut.system_time
            && header.position.is_none_or(|position| position.transaction.0 <= self.position);
        // Pages of these runs count beside those of the runs the caller numbered.
        let numbered = decoded.last_key_value().map_or(0, |((trie, _), _)| trie + 1);
        let mut read = BTreeMap::new();
        for (index, start, shown) in undecided {
            let iid = iids[index];
            let mut found = Vec::new();
            for trie in 0..tries.len() {
                let pages: Vec<usize> = keyed[trie].pages.iter()
                    .filter(|page| page.may_meet(start, from) && page.max_system_from.is_none_or(|newest| newest >= shown.system_from))
                    .filter(|page| page.iids.is_none_or(|(first, last)| first <= iid && iid <= last))
                    .map(|page| page.page)
                    .collect();
                for page in pages {
                    self.read_iid_page(table, &tries, &mut keyed, trie, page, iid, &mut read, allowance.as_deref_mut(), open, &admitted, &mut found).await?;
                }
            }
            if found.is_empty() { continue; }
            let mut merged: Vec<(E, bool)> = std::mem::take(&mut histories[index]).into_iter().map(|event| (event, true))
                .chain(found.into_iter().map(|event| (event, false)))
                .collect();
            merged.sort_by_key(|(event, _)| std::cmp::Reverse(event.header().precedence()));
            let headers: Vec<EventHeader> = merged.iter().map(|(event, _)| event.header()).collect();
            let kept = rtdb_typed::changes::window_closure(&visible::by_valid(&headers), from, to);
            for (position, (event, held)) in merged.into_iter().enumerate() {
                if !held {
                    if !kept.contains(&position) { continue; }
                    if let Some(allowance) = allowance.as_deref_mut() { allowance.retain()?; }
                    charge(&event)?;
                }
                histories[index].push(event);
            }
        }
        decoded.extend(read.into_iter().map(|((trie, page), rows)| ((numbered + trie, page), rows)));
        Ok(())
    }

    /// Decodes one persisted page and adds the versions of `iid` admitted at the cut to `collected`, once per page.
    #[allow(clippy::too_many_arguments)]
    async fn read_iid_page<E: HistoryEvent + Send>(
        &self, _table: &TableRef, tries: &[&CatalogTrie], keyed: &mut [super::super::page_reader::KeyedTrie],
        trie: usize, page: usize, iid: Iid, decoded: &mut BTreeMap<(usize, usize), u64>,
        allowance: Option<&mut RowWindowAllowance>, open: &OpenEvent<'_, E>, admitted: &impl Fn(EventHeader) -> bool,
        collected: &mut Vec<E>,
    ) -> Result<()> {
        if !keyed[trie].admits_points(page, &[iid], &self.memory).await? { return Ok(()); }
        let window = allowance.filter(|_| !decoded.contains_key(&(trie, page)));
        let (events, iids_sorted, _charge) = keyed[trie].event_page_with_order(page, &self.memory, None, window).await?;
        decoded.insert((trie, page), events.len() as u64);
        let held = collect_matching_page_rows(tries[trie], &events, iids_sorted, &[iid], Some((iid, iid)), admitted)?;
        for (_, row, header) in held {
            if let Some(event) = open(&events, row, header)? { collected.push(event); }
        }
        Ok(())
    }

    /// Prefetched shared-reference variant of [`Self::seek_histories_with_audit_and_zone_map`]
    /// over already-opened [`KeyedTrie`]s when no [`RowWindowAllowance`] is active.
    #[allow(clippy::too_many_arguments)]
    async fn seek_histories_opened<E: HistoryEvent + Send, A: super::super::page_reader::AuditSink>(
        &self, table: &TableRef, tries: &[&CatalogTrie], keyed: &[super::super::page_reader::KeyedTrie], iids: &[Iid],
        put_columns: Option<&[String]>,
        decoded: &mut BTreeMap<(usize, usize), u64>, versions: SeekVersions,
        open: &OpenEvent<'_, E>, charge: &mut ChargeEvent<'_, E>,
        audit: &mut A,
        history_zone_map: Option<&rtdb_format::zone_map::ZoneMapQuery>,
        mut stats: Option<&mut crate::persisted::page_reader::ZoneMapPruningStats>,
    ) -> Result<(Vec<Vec<E>>, u64)> {
        let mut live_versions = 0u64;
        let mut histories = iids.iter().map(|_| SoughtHistory::of(versions)).collect::<Vec<_>>();
        let admitted = |header: EventHeader| header.system_from <= self.cut.system_time
            && header.position.is_none_or(|position| position.transaction.0 <= self.position);
        for segment in self.snapshot.iter_segments(table) {
            for (index, &iid) in iids.iter().enumerate() {
                let mut located = Vec::new();
                for source in segment.iid_sources(iid, &self.memory)? {
                    located.push(source?);
                    live_versions = live_versions.saturating_add(1);
                }
                located.sort_by(|(left, _), (right, _)| {
                    right.precedence().cmp(&left.precedence())
                });
                for (header, row) in located {
                    if !admitted(header) || !histories[index].wants(&header) { continue; }
                    let Some(event) = open(row.batch.view(), row.row, header)? else { continue; };
                    if A::ENABLED {
                        let canonical = rtdb_format::page_directory::canonical_event_batch_row_bytes(row.batch.view(), row.row)?;
                        let row_index = u32::try_from(row.row).unwrap_or(u32::MAX);
                        audit.record_live_row(header, row_index, canonical)?;
                    }
                    histories[index].offer(event, charge)?;
                }
            }
        }
        let lookahead = self.prefetch.normalized_lookahead();
        let page_cols = if A::ENABLED { None } else { put_columns };
        let prepared_proj = crate::persisted::page_reader::PreparedProjection::new(
            page_cols.map_or(
                crate::persisted::page_reader::DataProjection::Full,
                crate::persisted::page_reader::DataProjection::PutColumns,
            ),
        );
        for (trie, keyed_trie) in keyed.iter().enumerate() {
            let compiled = history_zone_map.and_then(|q| keyed_trie.compile_zone_map_query(q));
            let mut pages = matching_pages(&keyed_trie.pages, iids)
                .map(|page| (page.page, page.iids, page.max_system_from))
                .collect::<Vec<_>>();
            if versions.visible() {
                pages.sort_by_key(|(_, _, newest)| std::cmp::Reverse(*newest));
            }
            let mut pending = pages.into_iter().peekable();
            let mut in_flight = FuturesOrdered::new();
            let mut in_flight_bytes = 0usize;
            loop {
                while in_flight.len() < lookahead {
                    let Some(&(page, bounds, newest)) = pending.peek() else { break };
                    if !needs_history_page(iids, &histories, bounds, newest) {
                        pending.next();
                        continue;
                    }
                    let est_bytes = keyed_trie.estimated_page_bytes(page);
                    if !in_flight.is_empty() {
                        let headroom = self.memory.limit_bytes().saturating_sub(self.memory.used_bytes());
                        let effective_cap = self.prefetch.max_in_flight_bytes.min(headroom);
                        if in_flight_bytes.saturating_add(est_bytes) > effective_cap {
                            break;
                        }
                    }
                    let (page, bounds, newest) = pending.next().expect("peeked history page exists");
                    if let Some(compiled) = compiled.as_ref() {
                        let decision = keyed_trie.evaluate_compiled_zone_map_query(page, compiled);
                        if let Some(s) = stats.as_deref_mut() {
                            s.record_decision(decision);
                        }
                        if !decision.may_match() {
                            continue;
                        }
                    }
                    in_flight_bytes = in_flight_bytes.saturating_add(est_bytes);
                    let memory_ref = &self.memory;
                    if !in_flight.is_empty() { self.storage.record_lookahead(); }
                    in_flight.push_back(async move {
                        if !keyed_trie.admits_points(page, iids, memory_ref).await? {
                            return Ok::<_, Anomaly>((page, bounds, newest, est_bytes, None));
                        }
                        let (events, iids_sorted, charge_res) = keyed_trie.opened_event_batch_prepared(page, memory_ref, prepared_proj).await?;
                        Ok((page, bounds, newest, est_bytes, Some((events, iids_sorted, charge_res))))
                    });
                }
                let Some(outcome) = next_prefetched(&self.cancellation, &mut in_flight).await? else { break };
                let (page, bounds, newest, est_bytes, maybe_events) = outcome?;
                in_flight_bytes = in_flight_bytes.saturating_sub(est_bytes);
                let Some((events, iids_sorted, _charge)) = maybe_events else { continue };
                if let Some(s) = stats.as_deref_mut() {
                    s.record_decoded();
                }
                decoded.insert((trie, page), events.len() as u64);
                // An earlier result may have settled this page while it was in flight.
                if !needs_history_page(iids, &histories, bounds, newest) { continue; }
                let mut held = collect_matching_page_rows(tries[trie], &events, iids_sorted, iids, bounds, &admitted)?;
                held.sort_by_key(|(_, _, header)| std::cmp::Reverse(header.precedence()));
                let mut page_leaves: Option<Vec<rtdb_history::merkle::Hash>> = None;
                for (index, row, header) in held {
                    if !histories[index].wants(&header) { continue; }
                    if let Some(event) = open(events.as_ref(), row, header)? {
                        if A::ENABLED {
                            let directory = keyed_trie.directory().map(Arc::as_ref);
                            if let Some(page_salt) = directory
                                .and_then(|dir| dir.audit())
                                .and_then(|audit| audit.pages.get(page))
                                .map(|entry| entry.page_salt)
                            {
                                let leaves = match &page_leaves {
                                    Some(leaves) => leaves,
                                    None => {
                                        let built = rtdb_format::page_directory::event_batch_audit_leaves(events.as_ref(), &page_salt)?;
                                        page_leaves.insert(built)
                                    }
                                };
                                let row_index = u32::try_from(row).unwrap_or(u32::MAX);
                                audit.record_persisted_row(tries[trie], directory, page, row_index, header, leaves)?;
                            }
                        }
                        histories[index].offer(event, charge)?;
                    }
                }
            }
        }
        let mut histories: Vec<Vec<E>> = histories.into_iter().map(SoughtHistory::into_events).collect();
        self.read_starts(table, iids, &mut histories, versions, decoded, None, open, charge).await?;
        Ok((histories, live_versions))
    }

    /// Counts without retaining rows: one pass nominates the entities with a matching version, a point read per entity decides it.
    ///
    /// Beside the count it adds to `counted` every row the count counted and its erasure units ([`Counted`]), which
    /// a decision's receipt depends on like the units of a row it read (`spec/erasure.allium` ReceiptsRedactWhatErasureCovers):
    /// a count difference, a unique holder or a capacity it judged discloses the rows it counted. A count over occupied places
    /// counts places, not rows, and adds none: the read set names it an aggregate ([`ReadSet::dependencies`]).
    pub(super) async fn count(&self, table: &TableRef, range: &CountRange, counted: &mut Counted) -> Result<u64> {
        if let CountRange::CensusPage { generation, since, range } = range {
            let mut frontier = rtdb_index::occupancy::Frontier::for_guard();
            crate::index::visit_occupancy_runs(
                &self.snapshot, self.storage, table, range, self.cut.basis.position(), &self.memory,
                |entries| frontier.offer_run(entries, *generation),
            ).await?;
            return frontier.has_new(*since).map(u64::from);
        }
        if let CountRange::NewlyOccupiedPlaces { generation, since } = range {
            let range = rtdb_index::occupancy::after(None);
            let sections = crate::index::occupancy_sections_at(
                &self.snapshot, self.storage, table, &range, self.cut.basis.position(), &self.memory,
            ).await?;
            return rtdb_index::occupancy::count_new(&sections.read(), &range, *generation, *since);
        }
        if let CountRange::OrderedPrefix { identity, generation, prefix, at, sliced: valid_time } = range {
            use crate::index::{NoIndexes, Repair, repaired_sections_at};
            use rtdb_index::section::{ScanDirection, ValidSlice};

            let key = SectionKey { table: table.clone(), identity: *identity, generation: *generation };
            let range = rtdb_value::index_key::prefix_range(prefix.clone());
            let sections = repaired_sections_at(&self.snapshot, self.storage, &key, &range, self.cut.basis.position(),
                Repair { memory: &self.memory, derivation: &NoIndexes }).await?;
            let temporal = valid_time.then(|| (ValidSlice { from: at.0, to: at.0.saturating_add(1) }, at.0));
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
        let mut scratch = self.memory.reserve(4096)?;
        let mut candidates = BTreeSet::<Iid>::new();
        self.visit(table, (Iid::MIN, Iid::MAX), &mut |event| {
            if let StoredOperation::Put(cells) = &event.operation
                && range.matches(cells)
                && candidates.insert(event.iid)
            {
                grow(&mut scratch, 4096usize.saturating_add(candidates.len().saturating_mul(64)))?;
            }
            Ok(())
        }).await?;
        let valid_at = range.valid_at().unwrap_or(self.cut.system_time);
        let mut total = 0u64;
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
            match range.group(cells)? {
                Some(key) => {
                    let group = groups.entry(key.to_vec()).or_default();
                    *group = group.saturating_add(1);
                }
                None => total = total.saturating_add(1),
            }
        }
        Ok(groups.into_values().max().unwrap_or(0).max(total))
    }

    pub(super) async fn batch_time(&self, head: &impl ReadBasis, pos: u64, charge: &mut ChargeEvent<'_>) -> Result<Option<Timestamp>> {
        self.batch(head, pos, charge).await.map(|row| row.map(|(_, time)| time))
    }

    pub(super) async fn batch(&self, head: &impl ReadBasis, pos: u64, charge: &mut ChargeEvent<'_>) -> Result<Option<(Iid, Timestamp)>> {
        if let Some((position, time)) = self.snapshot.staged_batch(pos.min(self.cut.basis.position())) {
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
        let table = batches_table();
        let mut found: Option<StoredEvent> = None;
        for segment in self.snapshot.iter_segments(&table) {
            for row in segment.ordered_events()? {
                if row.header.iid <= target && found.as_ref().is_none_or(|best| row.header.iid > best.iid) {
                    found = Some(row.source.event()?);
                }
            }
        }
        if let Some(entry) = self.snapshot.table_entry(&table) {
            let mut files = self.files(&table, None);
            let bound = |file: &CatalogTrie| batch_upper_bound(target, file.first, file.key.through());
            files.sort_by_key(|file| std::cmp::Reverse(bound(file)));
            for trie in files {
                let Some(upper) = bound(trie) else { break };
                if found.as_ref().is_some_and(|best| best.iid >= upper) {
                    break;
                }
                if let Some(event) = crate::persisted::page_reader::trie_predecessor(self.storage, &self.memory, &self.cancellation, &entry.slug, trie, target).await?
                    && found.as_ref().is_none_or(|best| event.iid > best.iid)
                {
                    found = Some(event);
                }
            }
        }
        let Some(event) = found else { return Ok(None); };
        charge(&event)?;
        let StoredOperation::Put(cells) = &event.operation else { return Ok(None); };
        Ok(time_cell(cells.get("t")).map(|time| (event.iid, time)))
    }
}

pub(super) fn grow(reservation: &mut Arc<MemoryReservation>, bytes: usize) -> Result<()> {
    let lease = Arc::get_mut(reservation).expect("an unpublished read owns its scratch reservation");
    if bytes > lease.bytes() { lease.grow_to(bytes.max(lease.bytes().saturating_mul(2)))?; }
    Ok(())
}

pub(super) fn newest_first(events: &mut [StoredEvent]) {
    events.sort_by_key(|event| std::cmp::Reverse(event.header().precedence()));
}

/// Which versions of each key a seek resolves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SeekVersions {
    /// Every version retained at the cut: a resolve's read set, which judges its claims, changes and erasures over
    /// superseded versions too.
    Retained,
    /// The versions a read at the cut sees ([`visible::VisibleHistory`]).
    Visible,
    /// The versions a read at the cut sees within the valid time it asks for
    /// ([`rtdb_typed::changes::HistoryWindow`]).
    VisibleWithin(rtdb_typed::filter::ValidSelect),
}

impl SeekVersions {
    /// Whether a key's history stops at the version that settles it.
    pub(super) fn visible(self) -> bool { !matches!(self, Self::Retained) }
}

/// One key's history as a seek gathers it.
pub(super) enum SoughtHistory<E> {
    Retained(Vec<E>),
    Visible(visible::VisibleHistory<E>),
}

/// Page order may regress or overlap. Reposition only when the lower bound moves backwards.
fn matching_pages<'a>(
    pages: &'a [super::super::page_reader::KeyedPage], iids: &'a [Iid],
) -> impl Iterator<Item = &'a super::super::page_reader::KeyedPage> {
    let mut cursor = 0;
    pages.iter().enumerate().filter_map(move |(index, page)| {
        if let Some(next) = pages.get(index + 2) {
            rtdb_format::probe::prefetch_read_l1(next);
        }
        let Some((first, last)) = page.iids else { return Some(page) };
        if cursor > 0 && iids[cursor - 1] >= first {
            cursor = iids[..cursor].partition_point(|iid| *iid < first);
        } else {
            while cursor < iids.len() && iids[cursor] < first {
                cursor += 1;
            }
        }
        (cursor < iids.len() && iids[cursor] <= last).then_some(page)
    })
}

/// Merge the sorted IID column with the selection, decoding headers only for matches.
fn collect_matching_page_rows(
    trie: &CatalogTrie,
    events: &EventBatch,
    iids_sorted: bool,
    iids: &[Iid],
    bounds: Option<(Iid, Iid)>,
    admitted: &impl Fn(EventHeader) -> bool,
) -> Result<Vec<(usize, usize, EventHeader)>> {
    use arrow_array::Array as _;

    let (start, end) = match bounds {
        Some((first, last)) => (
            iids.partition_point(|iid| *iid < first),
            iids.partition_point(|iid| *iid <= last),
        ),
        None => (0, iids.len()),
    };
    let targets = &iids[start..end];
    if targets.is_empty() || events.is_empty() {
        return Ok(Vec::new());
    }

    let mut held = Vec::with_capacity(targets.len());
    let page_iids = events.iids()?;
    if iids_sorted
        && let rtdb_columnar::IidView::Plain(values) = page_iids
    {
        let offset = values.offset();
        let len = values.len();
        let raw = &values.value_data()[offset * 16..(offset + len) * 16];
        let (keys, tail) = raw.as_chunks::<16>();
        if tail.is_empty() {
            for (rel_idx, row) in rtdb_format::matching_iid_rows(keys, targets) {
                if let Some(header) = trie.clip_header(events.header(row)?)
                    && admitted(header)
                {
                    held.push((start + rel_idx, row, header));
                }
            }
            return Ok(held);
        }
    }

    for row in 0..events.len() {
        let iid = page_iids.get(row)?;
        let Ok(rel_idx) = targets.binary_search(&iid) else { continue; };
        let Some(header) = trie.clip_header(events.header(row)?) else { continue; };
        if !admitted(header) { continue; }
        held.push((start + rel_idx, row, header));
    }
    Ok(held)
}

pub(super) fn needs_history_page(
    iids: &[Iid], histories: &[SoughtHistory<impl HistoryEvent>], bounds: Option<(Iid, Iid)>, newest: Option<Timestamp>,
) -> bool {
    let (first, last) = bounds.unwrap_or((Iid::MIN, Iid::MAX));
    let start = iids.partition_point(|iid| *iid < first);
    let end = iids.partition_point(|iid| *iid <= last);
    histories[start..end].iter().any(|history| match (history, newest) {
        (SoughtHistory::Visible(history), _) if history.in_closure() => false,
        (SoughtHistory::Visible(history), Some(newest)) => {
            history.settled_system_from().is_none_or(|settled| newest >= settled)
        }
        _ => true,
    })
}

impl<E: HistoryEvent> SoughtHistory<E> {
    pub(super) fn of(versions: SeekVersions) -> Self {
        match versions {
            SeekVersions::Retained => Self::Retained(Vec::new()),
            SeekVersions::Visible => Self::Visible(visible::VisibleHistory::default()),
            SeekVersions::VisibleWithin(valid) =>
                Self::Visible(visible::VisibleHistory::within(rtdb_typed::changes::HistoryWindow::of(valid))),
        }
    }

    pub(super) fn wants(&self, header: &rtdb_value::time::EventHeader) -> bool {
        match self {
            Self::Retained(_) => true,
            Self::Visible(history) => history.wants(header),
        }
    }

    /// Keeps `event`, charged to `charge`, where this history wants it.
    pub(super) fn offer(&mut self, event: E, charge: &mut ChargeEvent<'_, E>) -> Result<()> {
        if !self.wants(&event.header()) { return Ok(()); }
        charge(&event)?;
        match self {
            Self::Retained(events) => events.push(event),
            Self::Visible(history) => history.insert(event),
        }
        Ok(())
    }

    /// The history newest first.
    pub(super) fn into_events(self) -> Vec<E> {
        match self {
            Self::Retained(mut events) => {
                events.sort_by_key(|event| std::cmp::Reverse(event.header().precedence()));
                events
            }
            Self::Visible(history) => history.into_events(),
        }
    }
}

#[cfg(test)]
mod batch_tests {
    use super::*;

    #[test]
    fn page_cursor_preserves_unbounded_overlapping_and_regressing_pages() {
        use crate::persisted::page_reader::KeyedPage;
        let iid = |n| Iid([n; 16]);
        let pages: Vec<_> = [Some((0, 3)), Some((3, 5)), None, Some((8, 9)), Some((1, 2)), Some((1, 7))]
            .into_iter().enumerate().map(|(page, bounds)| KeyedPage {
                page, keys: None, iids: bounds.map(|(a, b)| (iid(a), iid(b))),
                max_system_from: None, valid: None,
            }).collect();
        for mask in 0..1024 {
            let probes: Vec<_> = (0..10).filter(|&n| mask & (1 << n) != 0).map(iid).collect();
            let expected: Vec<_> = pages.iter().filter(|page| page.iids.is_none_or(|(lo, hi)| {
                probes.iter().any(|key| (lo..=hi).contains(key))
            })).collect();
            assert_eq!(matching_pages(&pages, &probes).collect::<Vec<_>>(), expected);
        }
    }

    #[test]
    fn batch_upper_bounds_keep_overlapping_and_unbounded_predecessors_across_gaps() {
        let files = [
            (Some(12), 19, vec![12, 19]),
            (Some(3), 15, vec![3, 5, 15]),
            (None, 10, vec![0, 7, 10]),
            (Some(1), 4, vec![1, 4]),
        ];
        for position in 0..=20 {
            let target = batch_iid(position);
            let mut candidates: Vec<_> = files.iter().filter_map(|(first, through, rows)| {
                batch_upper_bound(target, first.map(Version), Version(*through)).map(|upper| (upper, rows))
            }).collect();
            candidates.sort_by_key(|(upper, _)| std::cmp::Reverse(*upper));
            let mut best = None;
            let mut opened = 0;
            for (upper, rows) in candidates {
                if best.is_some_and(|iid| iid >= upper) { break; }
                opened += 1;
                best = best.max(rows.iter().copied().map(batch_iid).filter(|iid| *iid <= target).max());
            }
            let expected = files.iter().flat_map(|(_, _, rows)| rows.iter().copied())
                .filter(|row| *row <= position).max().map(batch_iid);
            assert_eq!(best, expected);
            if position == 19 { assert_eq!(opened, 1); }
            if position == 8 { assert_eq!(opened, 2); }
        }
    }

    #[tokio::test]
    async fn reader_zone_map_pruning_skips_unreadable_and_out_of_window_pages() {
        use crate::live::LiveIndex;
        use rtdb_blob::key::ObjectKey;
        use rtdb_catalog::{TableCatalog, TrieCatalog, proto::publication, sealed_under};
        use rtdb_format::{
            batch::build_event_batch,
            ipc::{pages::ARROW_FILE, write_file},
            metadata::MetadataBuilder,
            page_directory::PageDirectory,
            table_keys::TrieKey,
            trie::TrieConfig,
            zone_map::{ValidTimeRange, ZoneMapFilter, derive_zone_map_salt, label_bit},
        };
        use rtdb_unit_store::unit_name::UnitName;
        use rtdb_value::{
            id::StatsSeed,
            object::PhysicalObjectName,
            time::Interval,
        };

        let store_backend = rtdb_unit_store::memory::writer();
        let storage = Arc::new(BufferPool::new(store_backend, 8 << 20, rtdb_effects::system::monotonic()));
        let memory = MemoryBudget::new(16 << 20);
        let table = TableRef::new("app", "events");

        let make_ev = |id: u8, valid: (i64, i64), label: &[u8]| StoredEvent {
            admission: None,
            position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([id; 16]),
            system_from: Timestamp(10),
            valid_time: Interval::new(Timestamp(valid.0), Timestamp(valid.1)).unwrap(),
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(vec![id])),
                ("label".into(), Value::Binary(label.to_vec())),
            ])),
            recency: None,
        };
        let fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()),
            ("label".into(), Value::Binary(Vec::new()).logical_type()),
        ]);
        let b0 = build_event_batch(&[make_ev(0x10, (100, 200), b"team-x")], Some(fields.clone()), None).unwrap();
        let b1 = build_event_batch(&[make_ev(0x50, (500, 600), b"team-y")], Some(fields), None).unwrap();
        let data_bytes = write_file(&b0.schema(), &[b0.clone(), b1.clone()]).unwrap();

        let unit_salt = [0x44; 32];
        let zm_salt = derive_zone_map_salt(&unit_salt);
        let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
        let l0 = meta_builder.write_leaf(&b0).unwrap();
        let l1 = meta_builder.write_leaf(&b1).unwrap();
        meta_builder.write_iid_branch([Some(l0), Some(l1), None, None]).unwrap();
        let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let dir = PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &unit_salt, Some("label"), &memory).unwrap();
        let meta_bytes = metadata.with_page_directory(&dir).unwrap().write().unwrap();

        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000002/00".parse().unwrap();
        let data_name = PhysicalObjectName { sequence: 1, ..producer };
        let meta_name = PhysicalObjectName { sequence: 2, ..producer };
        let data_unit = UnitName::new(ObjectKey::new(data_name.to_string()).unwrap()).unwrap();
        let meta_unit = UnitName::new(ObjectKey::new(meta_name.to_string()).unwrap()).unwrap();
        let stored_data = storage.object_store().put_unit(&data_unit, &ARROW_FILE, data_bytes.into()).await.unwrap();
        let stored_meta = storage.object_store().put_unit(&meta_unit, &ARROW_FILE, meta_bytes.into()).await.unwrap();

        let trie = CatalogTrie::published(&publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(data_name.history_name().into()),
                sha256: Some(stored_data.sha256.to_vec()),
                length: Some(stored_data.length),
                version: None,
                sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
            }),
            metadata: Some(publication::PhysicalObject {
                name: Some(meta_name.history_name().into()),
                sha256: Some(stored_meta.sha256.to_vec()),
                length: Some(stored_meta.length),
                version: None,
                sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
            }),
            trie_key: Some(TrieKey::l0(Version(1)).unwrap().to_string()),
            ..Default::default()
        }).unwrap();

        let tables = TableCatalog::default().with_entries_for([table.clone()]).unwrap();
        let tries = TrieCatalog::default().with_live_tries(table.clone(), [trie]).unwrap();
        let live = LiveIndex::new(None, TrieConfig::default());
        let snapshot = Snapshot::new(Arc::new(tries), Arc::new(tables), Arc::new(live), rtdb_keys::memory::lineage_keys());
        let reader = Reader::whole(snapshot, &storage, memory);

        let filter = ZoneMapFilter::unrestricted()
            .with_clearance(label_bit(&zm_salt, b"team-y"))
            .with_valid_range(ValidTimeRange::half_open(510, 590).unwrap());
        let mut stats = crate::persisted::page_reader::ZoneMapPruningStats::default();
        let mut iids = Vec::new();
        reader.visit_selected_with_zone_map(
            &table,
            EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            Some(&filter),
            Some(&mut stats),
            &mut |ev| { iids.push(ev.iid); Ok(()) },
        ).await.unwrap();
        assert_eq!(iids, vec![Iid([0x50; 16])]);
        assert_eq!(stats.pages_considered, 2);
        assert_eq!(stats.pages_skipped, 1);
        assert_eq!(stats.pages_decoded, 1);
    }

    #[tokio::test]
    async fn seek_projected_with_zone_map_matches_unpruned_across_randomized_multi_run_queries() {
        use crate::live::LiveIndex;
        use rtdb_blob::key::ObjectKey;
        use rtdb_catalog::{TableCatalog, TrieCatalog, proto::publication, sealed_under};
        use rtdb_format::{
            batch::build_event_batch,
            ipc::{pages::ARROW_FILE, write_file},
            metadata::MetadataBuilder,
            page_directory::PageDirectory,
            table_keys::TrieKey,
            trie::TrieConfig,
            zone_map::{ValidTimeRange, ZoneMapQuery},
        };
        use rtdb_unit_store::unit_name::UnitName;
        use rtdb_value::{
            id::{EntityId, StatsSeed, TypedRange},
            object::PhysicalObjectName,
            position::TxId,
            time::{EventPosition, Interval},
            unit_digest::UnitDigest,
        };

        let store_backend = rtdb_unit_store::memory::writer();
        let storage = Arc::new(BufferPool::new(store_backend, 16 << 20, rtdb_effects::system::monotonic()));
        let memory = MemoryBudget::new(32 << 20);
        let table = TableRef::new("app", "orders");
        let lineage = rtdb_keys::memory::lineage_keys();

        let fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()),
            ("_place".into(), Value::Binary(Vec::new()).logical_type()),
            ("_units".into(), Value::list(vec![Value::Binary(vec![1])]).logical_type()),
            ("val".into(), Value::I64(0).logical_type()),
        ]);

        let make_row = |place: &[u8], id: &[u8], sys: i64, tx: i64, valid: (i64, i64), unit: &[u8], val: i64| {
            let key = rtdb_value::place::row_key(place, id);
            let iid = lineage.table(&table).of(&EntityId::Binary(key.clone()));
            StoredEvent {
                admission: None,
                position: Some(EventPosition { transaction: TxId(tx), ordinal: 0 }),
                origin: None,
                commit_position: tx as u32,
                entity_key: None,
                iid,
                system_from: Timestamp(sys),
                valid_time: Interval::new(Timestamp(valid.0), Timestamp(valid.1)).unwrap(),
                operation: StoredOperation::Put(StructFields::from([
                    ("_id".into(), Value::Binary(key)),
                    ("_place".into(), Value::Binary(place.to_vec())),
                    ("_units".into(), Value::List(vec![Value::Binary(unit.to_vec())].into())),
                    ("val".into(), Value::I64(val)),
                ])),
                recency: None,
            }
        };

        // Two independently salted RTDBDIR3 runs, 4 pages each (distinct places, valid windows, units).
        let places: [&[u8]; 4] = [b"place-a", b"place-b", b"place-c", b"place-d"];
        let windows: [(i64, i64); 4] = [(100, 200), (300, 400), (500, 600), (700, 800)];
        let units: [&[u8]; 4] = [b"unit-a", b"unit-b", b"unit-c", b"unit-d"];

        let build_run = |run_idx: u64, unit_salt: [u8; 32], tx_base: i64, id_prefix: &[u8]| {
            let storage = Arc::clone(&storage);
            let memory = Arc::clone(&memory);
            let fields = fields.clone();
            let mut page_batches = Vec::new();
            for p in 0..4usize {
                let mut rows = vec![
                    make_row(places[p], &[id_prefix, b"-1"].concat(), 10 + tx_base, tx_base, windows[p], units[p], (run_idx as i64) * 100 + p as i64),
                    make_row(places[p], &[id_prefix, b"-2"].concat(), 10 + tx_base, tx_base, windows[p], units[p], (run_idx as i64) * 100 + p as i64 + 10),
                ];
                // On Run 1, page 0 also overwrites Run 0's `r0-1` at place-a with a closed-unit candidate (`unit-closed`)
                // to verify Pass-2 history resolution never drops covering redactions!
                if run_idx == 1 && p == 0 {
                    rows.push(make_row(places[0], b"r0-1", 50, 50, (100, 200), b"unit-closed", 999));
                }
                // Run 0's `r0-2` holds over [100, 350), and Run 1's page 1, valid from 300, ends it at 300. A window
                // before 300 does not meet that page, yet the slice it answers ends where the page says.
                if run_idx == 0 && p == 0 {
                    rows.pop();
                    rows.push(make_row(places[0], b"r0-2", 10 + tx_base, tx_base, (100, 350), units[0], 10));
                }
                if run_idx == 1 && p == 1 {
                    rows.push(make_row(places[0], b"r0-2", 60, 60, (300, 400), units[1], 998));
                }
                rows.sort_by_key(|e| (e.iid, std::cmp::Reverse(e.system_from)));
                page_batches.push(build_event_batch(&rows, Some(fields.clone()), None).unwrap());
            }
            async move {
                let data_bytes = write_file(&page_batches[0].schema(), &page_batches).unwrap();
                let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
                let leaves: Vec<usize> = page_batches.iter().map(|b| meta_builder.write_leaf(b).unwrap()).collect();
                meta_builder.write_iid_branch([Some(leaves[0]), Some(leaves[1]), Some(leaves[2]), Some(leaves[3])]).unwrap();
                let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
                let dir = PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &unit_salt, None, &memory).unwrap();
                let (meta_bytes, run_index) = metadata.write_run_index(&dir, Vec::new()).unwrap();

                let producer: PhysicalObjectName = "~objects/00000000000040008000000000000009/00".parse().unwrap();
                let data_name = PhysicalObjectName { sequence: run_idx * 10 + 1, ..producer };
                let meta_name = PhysicalObjectName { sequence: run_idx * 10 + 2, ..producer };
                let data_unit = UnitName::new(ObjectKey::new(data_name.to_string()).unwrap()).unwrap();
                let meta_unit = UnitName::new(ObjectKey::new(meta_name.to_string()).unwrap()).unwrap();
                let stored_data = storage.object_store().put_unit(&data_unit, &ARROW_FILE, data_bytes.into()).await.unwrap();
                let stored_meta = storage.object_store().put_unit(&meta_unit, &rtdb_layout::FIXED, meta_bytes.into()).await.unwrap();

                CatalogTrie::published(&publication::File {
                    data: Some(publication::PhysicalObject {
                        name: Some(data_name.history_name().into()),
                        sha256: Some(stored_data.sha256.to_vec()),
                        length: Some(stored_data.length),
                        version: None,
                        sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
                    }),
                    metadata: Some(publication::PhysicalObject {
                        name: Some(meta_name.history_name().into()),
                        sha256: Some(stored_meta.sha256.to_vec()),
                        length: Some(stored_meta.length),
                        version: None,
                        sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
                    }),
                    trie_key: Some(TrieKey::l0(Version(run_idx + 1)).unwrap().to_string()),
                    run_index: Some(run_index.into()),
                    ..Default::default()
                }).unwrap()
            }
        };

        let trie0 = build_run(0, [0x11; 32], 1, b"r0").await;
        let trie1 = build_run(1, [0x22; 32], 2, b"r1").await;

        let tables = TableCatalog::default().with_entries_for([table.clone()]).unwrap();
        let tries = TrieCatalog::default().with_live_tries(table.clone(), [trie0, trie1]).unwrap();
        let live = LiveIndex::new(None, TrieConfig::default());
        let mut erasures = rtdb_fold_core::erasure::LineageErasures::default();
        erasures.close_units([UnitDigest::of(b"unit-closed").0, UnitDigest::of(b"unit-d").0], Timestamp(1000));
        let snapshot = Snapshot::new(Arc::new(tries), Arc::new(tables), Arc::new(live), lineage)
            .with_lineage_erasures(Arc::new(erasures));
        let reader = Reader::whole(snapshot, &storage, Arc::clone(&memory));

        let whole = TypedRange::between(&EntityId::Binary(Vec::new()), None).unwrap();
        let seek = KeySeek { range: &whole, reverse: false, wanted: None };

        // Deterministic randomized sweep over 60 place + valid-time queries.
        let mut seed = 0xD1CE_F00D_1234_5678u64;
        let mut next = || -> u64 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            seed
        };

        let mut total_skipped_label = 0u64;
        let mut total_skipped_valid = 0u64;
        let mut total_skipped_erased = 0u64;
        let mut saw_strictly_fewer_pages = false;

        for _ in 0..60 {
            let mut chosen_places = BTreeSet::new();
            let place_mask = (next() % 15) as usize; // 0 = unrestricted, 1..15 = non-empty subset
            if place_mask != 0 {
                for (i, p) in places.iter().enumerate() {
                    if (place_mask & (1 << i)) != 0 {
                        chosen_places.insert(p.to_vec());
                    }
                }
            }
            let use_valid = (next() % 3) != 0;
            let valid_range = if use_valid {
                let lo = (next() % 900) as i64;
                let hi = lo + (next() % 250) as i64 + 1;
                Some(ValidTimeRange::half_open(lo, hi).unwrap())
            } else {
                None
            };

            let mut zm_query = ZoneMapQuery::unrestricted().with_closed_unit_pruning(true);
            if !chosen_places.is_empty() {
                zm_query = zm_query.with_places(chosen_places.iter().cloned());
            }
            if let Some(vr) = valid_range {
                zm_query = zm_query.with_valid_range(vr);
            }

            let mut stats = crate::persisted::page_reader::ZoneMapPruningStats::default();
            let pruned = reader
                .seek_with_zone_map(
                    &table, &[seek], &|_| true, SeekVersions::Visible, None, Some(&zm_query), Some(&mut stats), &mut |_| Ok(()),
                )
                .await
                .unwrap();
            let unpruned = reader
                .seek_with_zone_map(
                    &table, &[seek], &|_| true, SeekVersions::Visible, None, None, None, &mut |_| Ok(()),
                )
                .await
                .unwrap();

            // Filter both results by the exact predicate (place + valid-time overlap) and compare bit-for-bit.
            let normalize = |entries: Vec<(EntityId, Vec<StoredEvent>)>| -> BTreeMap<Vec<u8>, Vec<(i64, i64, EventOp)>> {
                let mut out = BTreeMap::new();
                for (id, events) in entries {
                    let EntityId::Binary(key) = id else { continue };
                    let (place, _) = rtdb_value::place::split_key(&key).unwrap();
                    if !chosen_places.is_empty() && !chosen_places.contains(place) {
                        continue;
                    }
                    // The slices a read answers: what no newer version covers, with its whole extent.
                    let mut covered = rtdb_index::derive::ValidCoverage::new();
                    let mut matching = Vec::<(i64, i64, EventOp)>::new();
                    for ev in events {
                        let (lo, hi) = (ev.valid_time.lower().0, ev.valid_time.upper().0);
                        matching.extend(covered.uncovered(lo, hi).into_iter()
                            .filter(|&(from, to)| valid_range.is_none_or(|vr| vr.intersects(from, to)))
                            .map(|(from, to)| (from, to, ev.header().op)));
                        covered.cover(lo, hi);
                    }
                    if !matching.is_empty() {
                        out.insert(key, matching);
                    }
                }
                out
            };

            let pruned_norm = normalize(pruned.entries.into_iter().next().unwrap());
            let unpruned_norm = normalize(unpruned.entries.into_iter().next().unwrap());
            assert_eq!(pruned_norm, unpruned_norm, "pruned seek must match unpruned bit-for-bit (0 false negatives, 0 shadowing leaks)");

            total_skipped_label += stats.pages_skipped_label;
            total_skipped_valid += stats.pages_skipped_valid_time;
            total_skipped_erased += stats.pages_skipped_erased;
            if pruned.work.pages < unpruned.work.pages {
                saw_strictly_fewer_pages = true;
            }
        }

        assert!(total_skipped_label > 0, "expected place zone-map pruning");
        assert!(total_skipped_valid > 0, "expected valid-time zone-map pruning");
        assert!(total_skipped_erased > 0, "expected closed-unit zone-map pruning");
        assert!(saw_strictly_fewer_pages, "expected fewer decoded pages with zone-map pruning");
    }

    #[tokio::test]
    async fn seek_with_zone_map_async_prefetch_accelerates_cold_scans_and_stops_on_limit_and_zone_maps() {
        use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
        use std::time::{Duration, Instant};

        use crate::live::LiveIndex;
        use crate::persisted::page_reader::{
            DEFAULT_PREFETCH_LOOKAHEAD_PAGES, PageReader, PrefetchConfig,
            audit_sink_tests::DelayedCountingBlobStore,
        };
        use rtdb_blob::key::ObjectKey;
        use rtdb_catalog::{TableCatalog, TrieCatalog, proto::publication, sealed_under};
        use rtdb_format::{
            batch::build_event_batch,
            ipc::{pages::ARROW_FILE, write_file},
            metadata::MetadataBuilder,
            page_directory::PageDirectory,
            table_keys::TrieKey,
            trie::TrieConfig,
            zone_map::{ValidTimeRange, ZoneMapQuery},
        };
        use rtdb_unit_store::{memory::MemoryUnits, unit_name::UnitName};
        use rtdb_value::{
            id::{EntityId, StatsSeed, TypedRange},
            object::PhysicalObjectName,
            position::TxId,
            time::{EventPosition, Interval},
        };

        const NUM_PAGES: usize = 16;
        const PAGE_DELAY: Duration = Duration::from_millis(10);

        let units = MemoryUnits::new();
        let memory = MemoryBudget::new(32 << 20);
        let table = TableRef::new("app", "ordered_events");
        let lineage = rtdb_keys::memory::lineage_keys();

        let fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()),
            ("val".into(), Value::I64(0).logical_type()),
        ]);

        let mut page_batches = Vec::with_capacity(NUM_PAGES);
        for p in 0..NUM_PAGES {
            let key = format!("row-{p:02}").into_bytes();
            let iid = lineage.table(&table).of(&EntityId::Binary(key.clone()));
            let lo = (p as i64) * 100 + 10;
            let hi = lo + 50;
            let ev = StoredEvent {
                admission: None,
                position: Some(EventPosition { transaction: TxId(1), ordinal: p as u64 }),
                origin: None,
                commit_position: 0,
                entity_key: None,
                iid,
                system_from: Timestamp(10),
                valid_time: Interval::new(Timestamp(lo), Timestamp(hi)).unwrap(),
                operation: StoredOperation::Put(StructFields::from([
                    ("_id".into(), Value::Binary(key)),
                    ("val".into(), Value::I64(p as i64)),
                ])),
                recency: None,
            };
            page_batches.push(build_event_batch(&[ev], Some(fields.clone()), None).unwrap());
        }

        let data_bytes = write_file(&page_batches[0].schema(), &page_batches).unwrap();
        let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
        let leaves: Vec<usize> = page_batches.iter().map(|b| meta_builder.write_leaf(b).unwrap()).collect();
        let mut sub_branches = [None; 4];
        for g in 0..4usize {
            sub_branches[g] = Some(meta_builder.write_iid_branch([
                Some(leaves[g * 4]),
                Some(leaves[g * 4 + 1]),
                Some(leaves[g * 4 + 2]),
                Some(leaves[g * 4 + 3]),
            ]).unwrap());
        }
        meta_builder.write_iid_branch(sub_branches).unwrap();
        let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let dir = PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &[0x88; 32], None, &memory).unwrap();
        let (meta_bytes, run_index) = metadata.write_run_index(&dir, Vec::new()).unwrap();

        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000010/00".parse().unwrap();
        let data_name = PhysicalObjectName { sequence: 1, ..producer };
        let meta_name = PhysicalObjectName { sequence: 2, ..producer };
        let data_key = ObjectKey::new(data_name.to_string()).unwrap();
        let meta_key = ObjectKey::new(meta_name.to_string()).unwrap();
        let stored_data = units.writer().put_unit(&UnitName::new(data_key.clone()).unwrap(), &ARROW_FILE, data_bytes.into()).await.unwrap();
        let stored_meta = units.writer().put_unit(&UnitName::new(meta_key).unwrap(), &rtdb_layout::FIXED, meta_bytes.into()).await.unwrap();

        let trie = CatalogTrie::published(&publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(data_name.history_name().into()),
                sha256: Some(stored_data.sha256.to_vec()),
                length: Some(stored_data.length),
                version: None,
                sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
            }),
            metadata: Some(publication::PhysicalObject {
                name: Some(meta_name.history_name().into()),
                sha256: Some(stored_meta.sha256.to_vec()),
                length: Some(stored_meta.length),
                version: None,
                sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
            }),
            trie_key: Some(TrieKey::l0(Version(1)).unwrap().to_string()),
            run_index: Some(run_index.into()),
            ..Default::default()
        }).unwrap();

        let tables = TableCatalog::default().with_entries_for([table.clone()]).unwrap();
        let tries = TrieCatalog::default().with_live_tries(table.clone(), [trie]).unwrap();
        let live = LiveIndex::new(None, TrieConfig::default());
        let lineage_for_iid = lineage.clone();
        let snapshot = Snapshot::new(Arc::new(tries), Arc::new(tables), Arc::new(live), lineage);
        let snapshot_for_iid = snapshot.clone();

        let make_delayed_pool = || {
            let data_reads = Arc::new(AtomicU64::new(0));
            let in_flight = Arc::new(AtomicUsize::new(0));
            let max_in_flight = Arc::new(AtomicUsize::new(0));
            let store = Arc::new(units.reader(|inner| {
                Arc::new(DelayedCountingBlobStore {
                    inner,
                    data_key: data_key.clone(),
                    delay: PAGE_DELAY,
                    data_reads: Arc::clone(&data_reads),
                    in_flight: Arc::clone(&in_flight),
                    max_in_flight: Arc::clone(&max_in_flight),
                    read_ranges: Arc::new(parking_lot::Mutex::new(Vec::new())),
                })
            }));
            (Arc::new(BufferPool::new(store, 16 << 20, rtdb_effects::system::monotonic())), data_reads, max_in_flight)
        };

        let whole = TypedRange::between(&EntityId::Binary(Vec::new()), None).unwrap();
        let full_seek = KeySeek { range: &whole, reverse: false, wanted: None };

        // 1. Serial baseline.
        let (serial_pool, serial_reads, serial_max_conc) = make_delayed_pool();
        let serial_reader = Reader::whole(snapshot.clone(), &serial_pool, Arc::clone(&memory))
            .with_prefetch(PrefetchConfig::serial());
        let t0 = Instant::now();
        let serial_res = serial_reader
            .seek_with_zone_map(&table, &[full_seek], &|_| true, SeekVersions::Visible, None, None, None, &mut |_| Ok(()))
            .await
            .unwrap();
        let serial_elapsed = t0.elapsed();
        assert_eq!(serial_res.entries[0].len(), NUM_PAGES);
        assert_eq!(serial_max_conc.load(Ordering::SeqCst), 1);
        let reads_per_page = serial_reads.load(Ordering::SeqCst) / (2 * NUM_PAGES as u64);
        assert!(reads_per_page >= 1);

        // 2. Bounded parallel lookahead prefetch: >= 3x faster & bit-for-bit identical ordered results!
        let (prefetch_pool, prefetch_reads, prefetch_max_conc) = make_delayed_pool();
        let prefetch_reader = Reader::whole(snapshot.clone(), &prefetch_pool, Arc::clone(&memory))
            .with_prefetch(PrefetchConfig::default());
        let t1 = Instant::now();
        let prefetch_res = prefetch_reader
            .seek_with_zone_map(&table, &[full_seek], &|_| true, SeekVersions::Visible, None, None, None, &mut |_| Ok(()))
            .await
            .unwrap();
        let prefetch_elapsed = t1.elapsed();
        assert_eq!(prefetch_res.entries, serial_res.entries, "prefetched seek must match serial bit-for-bit");
        let peak = prefetch_max_conc.load(Ordering::SeqCst);
        assert!(peak >= 4 && peak <= DEFAULT_PREFETCH_LOOKAHEAD_PAGES, "expected bounded concurrency in 4..=6, got {peak}");
        assert!(
            serial_elapsed >= prefetch_elapsed.saturating_mul(3),
            "expected >= 3x speedup on seek: serial={serial_elapsed:?}, prefetch={prefetch_elapsed:?}",
        );

        // 2b. Warm repeat seek hits DecodedBatchCache with 0 extra object-store reads and 0 extra decodes!
        let reads_before_warm = prefetch_reads.load(Ordering::SeqCst);
        let decodes_before_warm = PageReader::page_decodes(&prefetch_pool);
        let warm_res = prefetch_reader
            .seek_with_zone_map(&table, &[full_seek], &|_| true, SeekVersions::Visible, None, None, None, &mut |_| Ok(()))
            .await
            .unwrap();
        assert_eq!(warm_res.entries, serial_res.entries);
        assert_eq!(prefetch_reads.load(Ordering::SeqCst), reads_before_warm, "warm seek must hit decoded cache with 0 blob reads");
        assert_eq!(PageReader::page_decodes(&prefetch_pool), decodes_before_warm, "warm seek must perform 0 repeat decodes");

        // 3. Zone-map-pruned seek skips 12 pages with ZERO prefetches on pruned pages!
        let (pruned_pool, pruned_reads, _) = make_delayed_pool();
        let pruned_reader = Reader::whole(snapshot.clone(), &pruned_pool, Arc::clone(&memory))
            .with_prefetch(PrefetchConfig::default());
        let zm_query = ZoneMapQuery::unrestricted()
            .with_valid_range(ValidTimeRange::half_open(410, 760).unwrap());
        let mut stats = crate::persisted::page_reader::ZoneMapPruningStats::default();
        let pruned_res = pruned_reader
            .seek_with_zone_map(&table, &[full_seek], &|_| true, SeekVersions::Visible, None, Some(&zm_query), Some(&mut stats), &mut |_| Ok(()))
            .await
            .unwrap();
        assert!(pruned_res.exhausted);
        assert_eq!(pruned_res.entries[0].len(), 4);
        assert_eq!(stats.pages_skipped_valid_time, 12);
        // 4 surviving pages read in Pass 1 (projected `_id`) + 4 in Pass 2 (full history) = 8 page fetches, 0 for the 12 pruned pages!
        assert_eq!(pruned_reads.load(Ordering::SeqCst), 8 * reads_per_page, "pruned pages must never be prefetched in seek");

        // 4. LIMIT 1 early exit (`wanted: Some(1)`) stops promptly and never touches pages past initial ramp-up window!
        let (limit_pool, limit_reads, _) = make_delayed_pool();
        let limit_reader = Reader::whole(snapshot, &limit_pool, Arc::clone(&memory))
            .with_prefetch(PrefetchConfig::default());
        let limit_seek = KeySeek { range: &whole, reverse: false, wanted: Some(1) };
        let t_limit = Instant::now();
        let limit_res = limit_reader
            .seek_with_zone_map(&table, &[limit_seek], &|_| true, SeekVersions::Visible, None, None, None, &mut |_| Ok(()))
            .await
            .unwrap();
        let limit_elapsed = t_limit.elapsed();
        assert!(!limit_res.exhausted);
        assert_eq!(limit_res.entries[0].len(), 1);
        assert_eq!(limit_res.entries[0][0].0, EntityId::Binary(b"row-00".to_vec()));
        assert!(
            limit_reads.load(Ordering::SeqCst) <= 4 * reads_per_page,
            "LIMIT 1 early exit must not prefetch past initial ramp-up window (got {} reads)",
            limit_reads.load(Ordering::SeqCst),
        );
        assert!(
            limit_elapsed < serial_elapsed / 3,
            "LIMIT 1 seek must exit promptly: limit={limit_elapsed:?}, serial={serial_elapsed:?}",
        );

        // 5. Direct batched IID lookup skips Pass-1 `_id` nomination and reads each page at most once!
        let (iid_pool, iid_reads, _) = make_delayed_pool();
        let iid_reader = Reader::whole(snapshot_for_iid, &iid_pool, Arc::clone(&memory))
            .with_prefetch(PrefetchConfig::default());
        let mut all_iids: Vec<Iid> = (0..NUM_PAGES)
            .map(|p| lineage_for_iid.table(&table).of(&EntityId::Binary(format!("row-{p:02}").into_bytes())))
            .collect();
        all_iids.sort();
        all_iids.dedup();
        let mut iid_stats = crate::persisted::page_reader::ZoneMapPruningStats::default();
        let open = iid_reader.projection(&table, &|ev| Ok(Some(ev.header().iid)));
        let (iid_histories, iid_work) = iid_reader
            .seek_iids_projecting_with_zone_map(
                &table,
                &all_iids,
                Some(&["_id".to_owned(), "val".to_owned()]),
                SeekVersions::Visible,
                &open,
                None,
                Some(&mut iid_stats),
                &mut |_| Ok(()),
            )
            .await
            .unwrap();
        assert_eq!(iid_histories.len(), NUM_PAGES);
        assert!(iid_histories.iter().all(|h| h.len() == 1));
        assert_eq!(iid_work.pages, NUM_PAGES as u64);
        assert_eq!(iid_work.versions, NUM_PAGES as u64);
        for (history, iid) in iid_histories.iter().zip(&all_iids) {
            assert_eq!(history[0].put, Some(*iid));
        }
        assert_eq!(iid_stats.pages_decoded, NUM_PAGES as u64);
        assert_eq!(
            iid_reads.load(Ordering::SeqCst),
            NUM_PAGES as u64 * reads_per_page,
            "direct IID seek must read each persisted page once with 0 Pass-1 scans",
        );
    }

    #[tokio::test]
    async fn seek_projecting_prunes_point_reads_by_iid_and_membership_and_scans_interleaved_prefixes() {
        use crate::live::LiveIndex;
        use rtdb_blob::key::ObjectKey;
        use rtdb_catalog::{TableCatalog, TrieCatalog, proto::publication, sealed_under};
        use rtdb_format::{
            batch::build_event_batch,
            ipc::{pages::ARROW_FILE, write_file},
            metadata::MetadataBuilder,
            page_directory::PageDirectory,
            table_keys::TrieKey,
            trie::TrieConfig,
        };
        use rtdb_unit_store::unit_name::UnitName;
        use rtdb_value::{
            id::{EntityId, StatsSeed, TypedRange},
            index_key::successor,
            object::PhysicalObjectName,
            place::row_key,
            position::TxId,
            time::{EventPosition, Interval},
        };

        let store_backend = rtdb_unit_store::memory::writer();
        let storage = Arc::new(BufferPool::new(store_backend, 32 << 20, rtdb_effects::system::monotonic()));
        let memory = MemoryBudget::new(64 << 20);
        let table = TableRef::new("app", "bench_records");
        let lineage = rtdb_keys::memory::lineage_keys();
        let place = b"default";

        let fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()),
            ("seq".into(), Value::I64(0).logical_type()),
        ]);

        let mut buckets: [Vec<StoredEvent>; 4] = Default::default();
        let mut all_keys = Vec::with_capacity(2500);
        let mut u2_keys = Vec::with_capacity(1500);

        for i in 0..1000usize {
            let id = format!("bench/u1/{i:04}").into_bytes();
            let key = row_key(place, &id);
            let iid = lineage.table(&table).of(&EntityId::Binary(key.clone()));
            let bucket = iid.bucket(0).unwrap() as usize;
            all_keys.push((key.clone(), i as i64));
            buckets[bucket].push(StoredEvent {
                admission: None,
                position: Some(EventPosition { transaction: TxId(1), ordinal: i as u64 }),
                origin: None,
                commit_position: 1,
                entity_key: None,
                iid,
                system_from: Timestamp(10),
                valid_time: Interval::ALL,
                operation: StoredOperation::Put(StructFields::from([
                    ("_id".into(), Value::Binary(key)),
                    ("seq".into(), Value::I64(i as i64)),
                ])),
                recency: None,
            });
        }
        for i in 0..1500usize {
            let id = format!("bench/u2/{i:04}").into_bytes();
            let key = row_key(place, &id);
            let iid = lineage.table(&table).of(&EntityId::Binary(key.clone()));
            let bucket = iid.bucket(0).unwrap() as usize;
            let seq = (1000 + i) as i64;
            all_keys.push((key.clone(), seq));
            u2_keys.push(key.clone());
            buckets[bucket].push(StoredEvent {
                admission: None,
                position: Some(EventPosition { transaction: TxId(1), ordinal: seq as u64 }),
                origin: None,
                commit_position: 1,
                entity_key: None,
                iid,
                system_from: Timestamp(10),
                valid_time: Interval::ALL,
                operation: StoredOperation::Put(StructFields::from([
                    ("_id".into(), Value::Binary(key)),
                    ("seq".into(), Value::I64(seq)),
                ])),
                recency: None,
            });
        }

        let mut page_batches = Vec::with_capacity(4);
        for bucket in &mut buckets {
            assert!(!bucket.is_empty());
            bucket.sort_by_key(|ev| ev.iid);
            page_batches.push(build_event_batch(bucket, Some(fields.clone()), None).unwrap());
        }
        let data_bytes = write_file(&page_batches[0].schema(), &page_batches).unwrap();
        let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
        let leaves: Vec<usize> = page_batches.iter().map(|b| meta_builder.write_leaf(b).unwrap()).collect();
        meta_builder
            .write_iid_branch([Some(leaves[0]), Some(leaves[1]), Some(leaves[2]), Some(leaves[3])])
            .unwrap();
        let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let dir = PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &[0x33; 32], None, &memory).unwrap();
        let (meta_bytes, run_index) = metadata.write_run_index(&dir, Vec::new()).unwrap();

        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000019/00".parse().unwrap();
        let data_name = PhysicalObjectName { sequence: 1, ..producer };
        let meta_name = PhysicalObjectName { sequence: 2, ..producer };
        let stored_data = storage
            .object_store()
            .put_unit(&UnitName::new(ObjectKey::new(data_name.to_string()).unwrap()).unwrap(), &ARROW_FILE, data_bytes.into())
            .await
            .unwrap();
        let stored_meta = storage
            .object_store()
            .put_unit(&UnitName::new(ObjectKey::new(meta_name.to_string()).unwrap()).unwrap(), &rtdb_layout::FIXED, meta_bytes.into())
            .await
            .unwrap();
        let trie = CatalogTrie::published(&publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(data_name.history_name().into()),
                sha256: Some(stored_data.sha256.to_vec()),
                length: Some(stored_data.length),
                version: None,
                sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
            }),
            metadata: Some(publication::PhysicalObject {
                name: Some(meta_name.history_name().into()),
                sha256: Some(stored_meta.sha256.to_vec()),
                length: Some(stored_meta.length),
                version: None,
                sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
            }),
            trie_key: Some(TrieKey::l0(Version(1)).unwrap().to_string()),
            run_index: Some(run_index.into()),
            ..Default::default()
        })
        .unwrap();

        let tables = TableCatalog::default().with_entries_for([table.clone()]).unwrap();
        let tries = TrieCatalog::default().with_live_tries(table.clone(), [trie]).unwrap();
        let live = LiveIndex::new(None, TrieConfig::default());
        let tries = Arc::new(tries);
        let live = Arc::new(live);
        let incomplete = Snapshot::new(Arc::clone(&tries), Arc::default(), Arc::clone(&live), lineage.clone());
        let reader = Reader::whole(incomplete, &storage, Arc::clone(&memory));
        let open = reader.projection(&table, &|_| Ok(Some(())));
        let result = reader.seek_iids_projecting_with_zone_map(
            &table, &[Iid::MIN], None, SeekVersions::Visible, &open, None, None, &mut |_| Ok(()),
        ).await;
        assert_eq!(result.err().unwrap().code, crate::errors::CORRUPT_PAGE);

        let snapshot = Snapshot::new(tries, Arc::new(tables), live, lineage);

        // Cold point reads across every IID bucket decode at most 1 leaf page.
        for (key, _) in all_keys.iter().step_by(61) {
            storage.budget().clear_decoded_cache();
            let (observed, io) = storage.observe_io();
            let reader = Reader::whole(snapshot.clone(), &observed, Arc::clone(&memory));
            let mut hi = key.clone();
            hi.push(0);
            let range = TypedRange::between(&EntityId::Binary(key.clone()), Some(&EntityId::Binary(hi))).unwrap();
            let seek = KeySeek { range: &range, reverse: false, wanted: Some(1) };
            let mut allowance = RowWindowAllowance::new(std::num::NonZeroUsize::MIN);
            let open = reader.projection(&table, &|_| Ok(Some(())));
            let res = reader
                .seek_projecting_with_zone_map(
                    &table, &[seek], &|events| !events.is_empty(), SeekVersions::Visible,
                    Some(&mut allowance), &open, None, None, &mut |_| Ok(()),
                )
                .await
                .unwrap();
            assert_eq!(res.entries[0].len(), 1);
            assert_eq!(res.entries[0][0].0, EntityId::Binary(key.clone()));
            assert_eq!(res.work.pages, 1);
            assert_eq!(io.page_decodes(), 1);
        }

        // Missing point keys decode 0 leaf pages.
        storage.budget().clear_decoded_cache();
        let (observed, io) = storage.observe_io();
        let reader = Reader::whole(snapshot.clone(), &observed, Arc::clone(&memory));
        for i in 0..64usize {
            let key = row_key(place, format!("bench/u2/missing-{i:04}").as_bytes());
            let mut hi = key.clone();
            hi.push(0);
            let range = TypedRange::between(&EntityId::Binary(key), Some(&EntityId::Binary(hi))).unwrap();
            let seek = KeySeek { range: &range, reverse: false, wanted: Some(1) };
            let mut allowance = RowWindowAllowance::new(std::num::NonZeroUsize::MIN);
            let open = reader.projection(&table, &|_| Ok(Some(())));
            let res = reader
                .seek_projecting_with_zone_map(
                    &table, &[seek], &|events| !events.is_empty(), SeekVersions::Visible,
                    Some(&mut allowance), &open, None, None, &mut |_| Ok(()),
                )
                .await
                .unwrap();
            assert!(res.entries[0].is_empty());
            assert_eq!(res.work.pages, 0);
        }
        assert_eq!(io.page_decodes(), 0);

        // Forward and reverse limit=256 prefix scans over bench/u2/ return all 1,500 rows.
        let prefix_lo = row_key(place, b"bench/u2/");
        let prefix_hi = successor(&prefix_lo);
        for reverse in [false, true] {
            let mut got = Vec::new();
            let mut lo = prefix_lo.clone();
            let mut hi = prefix_hi.clone();
            loop {
                if !hi.is_empty() && lo >= hi { break; }
                let range = TypedRange::between(&EntityId::Binary(lo.clone()), Some(&EntityId::Binary(hi.clone()))).unwrap();
                let seek = KeySeek { range: &range, reverse, wanted: Some(256) };
                let mut allowance = RowWindowAllowance::new(std::num::NonZeroUsize::new(256).unwrap());
                let reader = Reader::whole(snapshot.clone(), &storage, Arc::clone(&memory));
                let open = reader.projection(&table, &|_| Ok(Some(())));
                let res = reader
                    .seek_projecting_with_zone_map(
                        &table, &[seek], &|events| !events.is_empty(), SeekVersions::Visible,
                        Some(&mut allowance), &open, None, None, &mut |_| Ok(()),
                    )
                    .await
                    .unwrap();
                let page = &res.entries[0];
                assert_eq!(res.exhausted, got.len() + page.len() == u2_keys.len());
                for (id, _) in page {
                    let EntityId::Binary(k) = id else { panic!("expected binary id") };
                    got.push(k.clone());
                }
                if res.exhausted { break; }
                assert_eq!(page.len(), 256);
                let last = got.last().unwrap().clone();
                if reverse {
                    hi = last;
                } else {
                    lo = last;
                    lo.push(0);
                }
            }
            let mut expected = u2_keys.clone();
            if reverse { expected.reverse(); }
            assert_eq!(got, expected);
        }
    }
}
