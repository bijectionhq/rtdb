use super::*;
use rtdb_value::{id::{Place, RowIids}, place::{place_key_range, split_key}};

/// One captured typed table. The admission keeps only the completed history on success.
pub struct FeedReader<'a> {
    reader: Reader<'a>,
    table: &'a TableRef,
    charge: Charge<'a>,
    columns: Option<Vec<String>>,
    identity: Vec<String>,
    _projection: Arc<MemoryReservation>,
}

impl Drop for FeedReader<'_> {
    fn drop(&mut self) {
        if self.charge.bytes != 0 {
            self.reader.storage.record_discarded_history(self.charge.bytes);
            self.charge.admission.release(self.charge.bytes as u64);
        }
    }
}

struct FeedSources {
    cold: Vec<CatalogTrie>,
    _scratch: Arc<MemoryReservation>,
}

fn missing_source() -> Anomaly {
    Anomaly::from_code(crate::errors::CORRUPT_PAGE, "The captured feed lacks its retained table source")
}

impl<'a> FeedReader<'a> {
    pub async fn open(
        head: &crate::HeadState, storage: &'a Arc<BufferPool>, table: &'a TableRef, admission: &'a mut Admission,
        requested: Option<&BTreeSet<String>>,
    ) -> Result<Self> {
        // Reopen the authoritative warm leaf even on a resident hit so neither pass can silently lose its closed files.
        let resident;
        let head = if head.catalog().flushed(table).is_some() && head.catalog().retirement(table).is_none() {
            resident = head.make_resident(std::slice::from_ref(table)).await?;
            &resident
        } else { head };
        let memory = Arc::clone(admission.reservation().budget());
        let reader = Reader::history(head, storage, Arc::clone(&memory))?;
        let snapshot = &reader.snapshot;
        if snapshot.cold_archive(table) != head.cold_archive(table).filter(|archive| !archive.is_empty())
            || (snapshot.table_entry(table).is_none() && (snapshot.cold_archive(table).is_some()
                || snapshot.trie_catalog().has_current_tries(table)))
        {
            return Err(missing_source());
        }

        use rtdb_typed::model::{EXPIRES, PLACE, UNITS};
        let identity_names = || std::iter::once("_id")
            .chain(unit_mask_columns(snapshot.lineage_erasures(), table).iter().copied());
        let names = || identity_names()
            .chain([PLACE, UNITS, EXPIRES, rtdb_format::SystemColumn::WrittenBasis.name()])
            .chain(head.meta.visibility_columns(table))
            .chain(requested.into_iter().flatten().map(String::as_str));
        let add = |bytes: usize, name: &str| bytes.saturating_add(size_of::<String>()).saturating_add(name.len());
        let mut bytes = identity_names().fold(0, add);
        if requested.is_some() { bytes = names().fold(bytes, add); }
        let projection = memory.reserve(bytes)?;
        let mut identity = Vec::with_capacity(identity_names().count());
        identity.extend(identity_names().map(str::to_owned));
        let columns = requested.map(|_| {
            let mut columns = Vec::with_capacity(names().count());
            columns.extend(names().map(str::to_owned));
            columns.sort_unstable();
            columns.dedup();
            columns
        });
        Ok(Self {
            reader, table, columns, identity, _projection: projection,
            charge: Charge { admission, bytes: 0 },
        })
    }

    /// Resolve authenticated cold successors once, before nomination. Both walks borrow the
    /// same descriptors and warm snapshot. An unknown partition still participates.
    async fn sources(&self, selected: EventSelection<'_>) -> Result<FeedSources> {
        let snapshot = &self.reader.snapshot;
        let warm = snapshot.trie_catalog().iter_tries(self.table).count();
        let manifests = snapshot.cold_archive(self.table).map_or(0, |archive| archive.manifests.len());
        let mut bytes = warm.saturating_mul(4 * size_of::<&CatalogTrie>())
            .saturating_add(manifests.saturating_mul(256));
        let mut scratch = self.reader.memory.reserve(bytes)?;
        let cold = crate::persisted::cold_manifests::matching_cold_tries(
            snapshot, self.reader.storage, &self.reader.memory, self.table, self.reader.effective_cold_window(), rtdb_value::coord::Version(0),
            |entry| {
                let (lo, hi) = rtdb_format::metadata::iid_path::path_range(entry.trie_key.part())?;
                if !selected.meets(lo, hi) || entry.iids.is_some_and(|range| {
                    let (lo, hi) = range.bounds();
                    !selected.meets(lo, hi)
                }) { return Ok(false); }
                // Descriptor bodies, and the page patches they overlay, are variable, even for a single cold run.
                // Reserve before decoding the source and retaining the resolved trie.
                let mut variable = entry.data_key.as_str().len().saturating_add(entry.meta_key.as_str().len());
                if let Some(source) = &entry.source {
                    variable = variable.saturating_add(source.descriptor.len());
                }
                bytes = bytes.saturating_add(4 * size_of::<CatalogTrie>() + 1024)
                    .saturating_add(variable.saturating_mul(4));
                grow(&mut scratch, bytes)?;
                Ok(true)
            }, None,
        ).await?;
        Ok(FeedSources { cold, _scratch: scratch })
    }

    async fn histories(&mut self, sources: &FeedSources, iids: &[Iid]) -> Result<Vec<Vec<StoredEvent>>> {
        if iids.is_empty() { return Ok(Vec::new()); }
        let mut histories = vec![Vec::new(); iids.len()];
        let charge = &mut self.charge;
        self.reader.visit_feed(self.table, selection(iids), &sources.cold, self.columns.as_deref(),
            &self.identity, &mut |event| {
                let index = iids.binary_search(&event.iid).map_err(|_| inconsistent_key())?;
                let events = numbered_mut(&mut histories, index)?;
                charge.hold(feed_event_bytes(&event)?)?;
                if events.len() == events.capacity() {
                    let more = events.len().max(1);
                    charge.hold(more.saturating_mul(size_of::<StoredEvent>()))?;
                    events.reserve_exact(more);
                }
                events.push(event);
                Ok(())
            }).await?;
        for events in &mut histories {
            let _sort = self.reader.memory.reserve(events.len().saturating_mul(size_of::<StoredEvent>()))?;
            newest_first(events);
        }
        Ok(histories)
    }

    pub async fn points(mut self, entities: impl ExactSizeIterator<Item = Iid>) -> Result<ReadSet> {
        let _scratch = self.reader.memory.reserve(entities.len().saturating_mul(size_of::<Iid>() + size_of::<Vec<StoredEvent>>()))?;
        let mut iids = entities.collect::<Vec<_>>();
        iids.sort_unstable();
        iids.dedup();
        let mut set = ReadSet::new(self.reader.cut);
        if iids.is_empty() { return Ok(set); }
        let sources = self.sources(selection(&iids)).await?;
        let histories = self.histories(&sources, &iids).await?;
        for (iid, events) in iids.into_iter().zip(histories) {
            self.charge.hold(256 + self.table.schema.len() + self.table.table.len())?;
            set.points.insert((self.table.clone(), iid), events);
        }
        set.account.charge(std::mem::take(&mut self.charge.bytes));
        Ok(set)
    }

    /// The rows of `bounds` that an owner's signed postings name. The caller has established that no other row of the
    /// bounds has an event in its window, so the result covers that window and says nothing about the rest of the range.
    pub async fn signed(mut self, entities: &BTreeSet<Iid>, bounds: &[(Vec<u8>, Option<Vec<u8>>)]) -> Result<FeedRanges> {
        if entities.is_empty() { return Ok(FeedRanges { rows: Vec::new(), bytes: 0 }); }
        let _scratch = self.reader.memory.reserve(bounds.len().saturating_mul(size_of::<(&[u8], &[u8])>())
            .saturating_add(entities.len().saturating_mul(size_of::<Iid>() + size_of::<Vec<StoredEvent>>())))?;
        let mut intervals = bounds.iter().map(|(lo, hi)| (lo.as_slice(), hi.as_deref().unwrap_or_default())).collect::<Vec<_>>();
        merge_intervals(&mut intervals);
        let iids = entities.iter().copied().collect::<Vec<_>>();
        let sources = self.sources(selection(&iids)).await?;
        let histories = self.histories(&sources, &iids).await?;
        let rows = self.addressed(histories, &intervals)?;
        self.finish(rows)
    }

    /// Histories opened by identity take their key from their own retained puts.
    fn addressed(&mut self, histories: Vec<Vec<StoredEvent>>, intervals: &[(&[u8], &[u8])]) -> Result<RangeEntries> {
        self.charge.hold(histories.len().saturating_mul(size_of::<(Vec<u8>, Vec<StoredEvent>)>()))?;
        let mut rows = Vec::with_capacity(histories.len());
        for events in histories {
            let Some(key) = feed_put_key(&events)? else {
                // With no readable put the ledger alone can name the erase.
                let mut discarded = events.capacity().saturating_mul(size_of::<StoredEvent>());
                for event in &events { discarded = discarded.saturating_add(feed_event_bytes(event)?); }
                drop(events);
                self.reader.storage.record_discarded_history(discarded);
                self.charge.bytes -= discarded;
                self.charge.admission.release(discarded as u64);
                continue;
            };
            if !contains(intervals, key) { return Err(inconsistent_key()); }
            self.charge.hold(key.len())?;
            let key = key.to_vec();
            rows.push((key, events));
        }
        Ok(rows)
    }

    fn finish(mut self, mut rows: RangeEntries) -> Result<FeedRanges> {
        rows.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        if !rows.is_sorted_by(|left, right| left.0 != right.0) { return Err(inconsistent_key()); }
        Ok(FeedRanges { rows, bytes: std::mem::take(&mut self.charge.bytes) })
    }

    /// Keep the original bounds for ledger erases and repairs. Only typed byte addresses
    /// with a known placement can bypass identity nomination.
    pub async fn ranges(
        mut self, bounds: &[(Vec<u8>, Option<Vec<u8>>)], owner: Option<rtdb_domain::cell::CellRange>,
    ) -> Result<FeedRanges> {
        let owner = owner.unwrap_or(rtdb_domain::cell::CellRange::ALL);
        let owner = rtdb_domain::cell::CellRange::new(owner.start, owner.end)?;
        let first = Iid((u128::from(owner.start) << 64).to_be_bytes());
        let last = Iid((((owner.end_wide() - 1) << 64) | u128::from(u64::MAX)).to_be_bytes());
        let mut held = bounds.len().saturating_mul(128)
            .saturating_add(bounds.iter().map(|(lo, _)| lo.len()).max().unwrap_or(0).saturating_mul(4));
        let mut scratch = self.reader.memory.reserve(held)?;
        let row_iids = self.reader.snapshot.row_iids(self.table)?;
        let mut routes = Vec::with_capacity(bounds.len());
        let mut intervals = Vec::with_capacity(bounds.len());
        for (lo, hi) in bounds {
            let hi = hi.as_deref().unwrap_or_default();
            if !hi.is_empty() && lo.as_slice() >= hi { continue; }
            let route = feed_iid_bounds(&row_iids, lo, Some(hi));
            let (lower, upper) = (first.max(*route.start()), last.min(*route.end()));
            if lower > upper { continue; }
            routes.push((lower, upper));
            intervals.push((lo.as_slice(), hi));
        }
        merge_routes(&mut routes);
        merge_intervals(&mut intervals);
        if routes.is_empty() { return Ok(FeedRanges { rows: Vec::new(), bytes: 0 }); }
        let points = routes.iter().all(|(lo, hi)| lo == hi);
        let mut keys = BTreeMap::<Iid, Nomination>::new();
        let table = self.table;
        let mut iids = Vec::with_capacity(routes.len());
        if points { iids.extend(routes.iter().map(|(iid, _)| *iid)); }
        let selection = if points { selection(&iids) } else { EventSelection::Intervals { iids: &routes, keys: &intervals } };
        let sources = self.sources(selection).await?;
        if !points {
            let charge = &mut self.charge;
            self.reader.visit_feed(table, selection, &sources.cold, Some(&self.identity), &self.identity,
                &mut |event| {
                    let StoredOperation::Put(cells) = &event.operation else { return Ok(()) };
                    let iid = event.iid;
                    let id = cells.get("_id").ok_or_else(inconsistent_key)?;
                    let key = match index_key(id) {
                        Some(key) => key,
                        None if intervals.iter().all(|(lo, hi)| lo.is_empty() && hi.is_empty()) => &iid.0,
                        None => return Err(unordered_id(table)),
                    };
                    if !contains(&intervals, key) { return Ok(()); }
                    if let Some(previous) = keys.get_mut(&iid) {
                        if previous.key.as_slice() != key { return Err(inconsistent_key()); }
                        previous.puts = previous.puts.checked_add(1).ok_or_else(inconsistent_key)?;
                    } else {
                        held = held.saturating_add(256 + size_of::<Iid>() + size_of::<Vec<StoredEvent>>());
                        grow(&mut scratch, held)?;
                        charge.hold(key.len())?;
                        keys.insert(iid, Nomination { key: key.to_vec(), puts: 1 });
                    }
                    Ok(())
                }).await?;
            iids.extend(keys.keys().copied());
        }
        let histories = self.histories(&sources, &iids).await?;
        if points {
            let rows = self.addressed(histories, &intervals)?;
            return self.finish(rows);
        }
        self.charge.hold(iids.len().saturating_mul(size_of::<(Vec<u8>, Vec<StoredEvent>)>()))?;
        let mut rows = Vec::with_capacity(iids.len());
        for (iid, events) in iids.into_iter().zip(histories) {
            let nomination = keys.remove(&iid).ok_or_else(inconsistent_key)?;
            nomination.confirm(iid, &events)?;
            rows.push((nomination.key, events));
        }
        self.finish(rows)
    }
}

fn selection(iids: &[Iid]) -> EventSelection<'_> {
    match iids {
        [iid] => EventSelection::Span(*iid, *iid),
        _ => EventSelection::Selected(iids),
    }
}

pub(super) fn contains(intervals: &[(&[u8], &[u8])], key: &[u8]) -> bool {
    let end = intervals.partition_point(|&(lo, _)| lo <= key);
    intervals.split_at(end).0.last().is_some_and(|&(lo, hi)| rtdb_value::index_key::KeySpan::new(lo, hi).reaches(key))
}

fn merge_intervals(intervals: &mut Vec<(&[u8], &[u8])>) {
    intervals.sort_unstable();
    intervals.dedup_by(|next, previous| {
        if !previous.1.is_empty() && next.0 > previous.1 { return false; }
        if !previous.1.is_empty() && (next.1.is_empty() || next.1 > previous.1) { previous.1 = next.1; }
        true
    });
}

fn merge_routes(routes: &mut Vec<(Iid, Iid)>) {
    routes.sort_unstable();
    routes.dedup_by(|next, previous| {
        if next.0 > previous.1 { return false; }
        previous.1 = previous.1.max(next.1);
        true
    });
}

pub fn feed_put_key(events: &[StoredEvent]) -> Result<Option<&[u8]>> {
    let mut key = None;
    for event in events {
        if let StoredOperation::Put(cells) = &event.operation {
            let Some(Value::Binary(bytes) | Value::FixedSizeBinary(bytes)) = cells.get("_id") else {
                return Err(inconsistent_key());
            };
            if key.replace(bytes.as_slice()).is_some_and(|held| held != bytes.as_slice()) {
                return Err(inconsistent_key());
            }
        }
    }
    Ok(key)
}

/// A point names one IID, and a range contained in a key-placed table's place is confined to that place's IID prefix.
/// Without either bound, the ledger IID alone cannot rule any key out of the range.
pub fn feed_iid_bounds(row_iids: &RowIids, lo: &[u8], hi: Option<&[u8]>) -> std::ops::RangeInclusive<Iid> {
    let table = row_iids.table_iids().table();
    if !rtdb_typed::model::typed_table(&table.schema, &table.table) || table.is_legal_hold() {
        return Iid::MIN..=Iid::MAX;
    }
    let hi = hi.filter(|end| !end.is_empty());
    let place = split_key(lo).map(|(place, _)| place);
    if (row_iids.locality_column().is_none() || row_iids.class().placed_by_key_place())
        && hi.is_some_and(|hi| hi.strip_suffix(&[0]) == Some(lo)) {
        let locality = place.map(|place| EntityId::Binary(place.to_vec()));
        if let Some(iid) = row_iids.of(&EntityId::Binary(lo.to_vec()), locality.as_ref()) {
            return iid..=iid;
        }
    }
    if row_iids.class().placed_by_key_place()
        && let Some(place) = place
        && let Some((_, end)) = place_key_range(place)
        && end.as_deref().is_none_or(|end| hi.is_some_and(|hi| hi <= end))
        && let Place::At(prefix) = row_iids.place(&EntityId::Binary(place.to_vec()))
    {
        return Iid::placed(prefix, &Iid::MIN)..=Iid::placed(prefix, &Iid::MAX);
    }
    Iid::MIN..=Iid::MAX
}

struct Nomination {
    key: Vec<u8>,
    puts: usize,
}

impl Nomination {
    /// The second pass is a subset of the same captured sources. Losing even one
    /// named put here could otherwise turn an update into an apparent insertion.
    fn confirm(&self, iid: Iid, events: &[StoredEvent]) -> Result<()> {
        let mut puts = 0;
        for event in events {
            if let StoredOperation::Put(cells) = &event.operation {
                let id = cells.get("_id").ok_or_else(inconsistent_key)?;
                if index_key(id).unwrap_or(&iid.0) != self.key.as_slice() { return Err(inconsistent_key()); }
                puts += 1;
            }
        }
        if puts != self.puts { return Err(inconsistent_key()); }
        Ok(())
    }
}

fn inconsistent_key() -> Anomaly {
    Anomaly::from_code(crate::errors::CORRUPT_PAGE, "The retained versions disagree on the feed address")
}

/// Each original range borrows its ordered slice of the same captured rows.
pub struct FeedRanges {
    rows: RangeEntries,
    bytes: usize,
}

impl FeedRanges {
    pub fn bytes(&self) -> usize { self.bytes }

    pub fn rows(&self) -> &[(Vec<u8>, Vec<StoredEvent>)] { &self.rows }

    /// Intersect with the nominated union. Only the original bounds have full coverage.
    pub fn selected(&self, lo: &[u8], hi: &[u8]) -> &[(Vec<u8>, Vec<StoredEvent>)] {
        let start = self.rows.partition_point(|(key, _)| key.as_slice() < lo);
        let (_, rows) = self.rows.split_at(start);
        if hi.is_empty() { rows } else { rows.split_at(rows.partition_point(|(key, _)| key.as_slice() < hi)).0 }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persisted::seek_iids_projected_with_zone_map;
    use crate::{HeadState, catalog::PageCache, history::DbHead, live::TransactionBuffer};
    use rtdb_blob::key::ObjectKey;
    use rtdb_catalog::{ColdArchiveRoot, ColdManifest, ColdRunEntry, TrieCatalog, put_cold_manifest};
    use rtdb_format::{
        batch::build_event_batch, ipc::{pages::ARROW_FILE, write_file}, metadata::MetadataBuilder,
        page_directory::PageDirectory, table_keys::TrieKey,
    };
    use rtdb_unit_store::unit_name::UnitName;
    use rtdb_value::{
        calendar::CivilDate, coord::{Cut as Basis, SpaceId, Version}, id::StatsSeed,
        object::PhysicalObjectName, position::{TransactionKey, TxId}, time::{EventPosition, Interval},
    };

    #[tokio::test]
    async fn two_points_and_overlapping_ranges_share_closed_and_cold_predecessors_at_head() {
        let table = TableRef::new("app", "products");
        let store = rtdb_unit_store::memory::writer();
        let pool = BufferPool::new(store.clone(), 16 << 20, rtdb_effects::system::monotonic());
        let memory = MemoryBudget::new(32 << 20);
        let cut = Cut { basis: Basis::new([1; 16], 3), system_time: Timestamp(300) };
        let base = HeadState::empty(
            SpaceId([1; 32]), DbHead::genesis([1; 16]).advance(cut).unwrap(),
            &store, PageCache::new(memory.clone()), Default::default(), rtdb_keys::memory::lineage_keys(),
        );
        let mut batch = TransactionBuffer::new(base.snapshot().clone(),
            TransactionKey { tx_id: TxId(3), system_time: cut.system_time }, memory.clone()).unwrap();
        let mut prior = Vec::new();
        for (ordinal, id) in [b'a', b'c'].into_iter().enumerate() {
            let cells = |score| StructFields::from([
                ("_id".into(), Value::Binary(vec![id])), ("score".into(), Value::I64(score)),
                ("notes".into(), Value::Binary(vec![id; 128 << 10])),
            ]);
            batch.put_byte_key(table.clone(), cells(3), Interval::ALL).unwrap();
            prior.push(StoredEvent {
                admission: None, position: Some(EventPosition { transaction: TxId(1), ordinal: ordinal as u64 }),
                origin: None, commit_position: 0, entity_key: None, iid: batch.last_buffered_event(&table).unwrap().iid,
                system_from: Timestamp(100), valid_time: Interval::ALL, recency: Some(Timestamp(200)),
                operation: StoredOperation::Put(cells(1)),
            });
        }
        let live = base.snapshot().with_applied(&batch.stage().unwrap()).unwrap();
        let (a, c) = (prior[0].iid, prior[1].iid);
        prior.sort_by_key(|event| event.iid);
        let fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()), ("score".into(), Value::I64(0).logical_type()),
            ("notes".into(), Value::Binary(Vec::new()).logical_type()),
        ]);
        let page = build_event_batch(&prior, Some(fields.clone()), None).unwrap();
        let data = write_file(&page.schema(), std::slice::from_ref(&page)).unwrap();
        let mut builder = MetadataBuilder::new(true, false, StatsSeed::from_subkey(&[1; 32]));
        builder.write_leaf(&page).unwrap();
        let (metadata, _) = builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let directory = PageDirectory::capture_bytes(&data, &memory).unwrap();
        let meta = metadata.with_page_directory(&directory).unwrap().write().unwrap();
        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000029/00".parse().unwrap();
        let object = |sequence| ObjectKey::new(PhysicalObjectName { sequence, ..producer }.to_string()).unwrap();
        let data_key = object(1);
        let meta_key = object(2);
        let data = store.put_unit(&UnitName::new(data_key.clone()).unwrap(), &ARROW_FILE, data.into()).await.unwrap();
        let meta = store.put_unit(&UnitName::new(meta_key.clone()).unwrap(), &ARROW_FILE, meta.into()).await.unwrap();
        let run = ColdRunEntry {
            source: None, data_key, meta_key,
            trie_key: TrieKey::new(2, Some(CivilDate::from_epoch_day(10).unwrap()), vec![], Version(1)).unwrap(),
            min_system_from: Timestamp(100), max_system_from: Timestamp(100),
            min_recency: Timestamp(200), max_recency: Timestamp(200),
            byte_len: data.length, meta_byte_len: Some(meta.length),
            data_sha256: Some(data.sha256), meta_sha256: Some(meta.sha256), first: Some(Version(1)),
            compartment_unit: None, erase_settled_through: Version(0), iids: None,
        };
        let tries = TrieCatalog::default().with_live_tries(table.clone(), [run.to_catalog_trie(None).unwrap()]).unwrap();
        let closed = base.clone().with_snapshot(live.clone().with_trie_catalog(Arc::new(tries)));
        let manifest = ColdManifest::new(vec![run.clone()]).unwrap();
        let mut archive = ColdArchiveRoot::default();
        let summary = put_cold_manifest(&store, ObjectKey::new("~objects/cold/products.rcm").unwrap(), &manifest).await.unwrap();
        archive.push_summary(summary).unwrap();
        let missing_table = base.with_cold_archive(table.clone(), archive.clone()).unwrap();
        let head = base.with_snapshot(live);
        let cold = head.with_cold_archive(table.clone(), archive.clone()).unwrap();
        for captured in [&closed, &cold] {
            let (storage, io) = pool.observe_io();
            let mut admission = Admission::typed_read(&memory).unwrap();
            let points = FeedReader::open(captured, &storage, &table, &mut admission, None).await.unwrap()
                .points([c, a, c].into_iter()).await.unwrap();
            assert_eq!((io.routed_files(), io.visited_pages()), (1, 1));
            assert_eq!(points.bytes() as u64, admission.charged());
            let full_bytes = io.history_event_bytes();
            assert!(full_bytes >= 4 * (128 << 10));
            for iid in [a, c] {
                let events = points.point(&table, iid).unwrap();
                assert_eq!(events.iter().map(|event| event.system_from).collect::<Vec<_>>(), [Timestamp(300), Timestamp(100)]);
            }
            let (storage, io) = pool.observe_io();
            let mut admission = Admission::typed_read(&memory).unwrap();
            let bounds = [(b"a".to_vec(), Some(b"c".to_vec())), (b"c".to_vec(), None), (b"a".to_vec(), None)];
            let ranges = FeedReader::open(captured, &storage, &table, &mut admission, None).await.unwrap().ranges(&bounds, None).await.unwrap();
            assert_eq!((io.routed_files(), io.visited_pages()), (2, 2));
            assert_eq!(ranges.bytes() as u64, admission.charged());
            assert_eq!((io.identity_rows(), io.history_rows()), (4, 4));
            let nomination = Nomination { key: b"a".to_vec(), puts: 2 };
            let events = points.point(&table, a).unwrap();
            assert!(nomination.confirm(a, &events[..1]).is_err());
            assert!(nomination.confirm(a, points.point(&table, c).unwrap()).is_err());
            assert_eq!(ranges.selected(b"a", b"c").len(), 1);
            assert_eq!(ranges.selected(b"b", b"c").len(), 0);
            let rows = ranges.selected(b"a", &[]);
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].1.as_slice(), points.point(&table, a).unwrap());
            assert_eq!(rows[1].1.as_slice(), points.point(&table, c).unwrap());
            assert!(std::ptr::eq(&rows[1], &ranges.selected(b"c", &[])[0]));

            let columns = BTreeSet::from(["score".to_owned()]);
            let point = |key| (vec![key], Some(vec![key, 0]));
            for (bounds, count) in [(vec![point(b'a')], 1), (vec![point(b'c'), point(b'a'), point(b'c')], 2)] {
                let (storage, io) = pool.observe_io();
                let mut admission = Admission::typed_read(&memory).unwrap();
                let narrow = FeedReader::open(captured, &storage, &table, &mut admission, Some(&columns)).await.unwrap()
                    .ranges(&bounds, None).await.unwrap();
                assert_eq!((io.routed_files(), io.visited_pages()), (1, 1));
                assert_eq!((io.identity_rows(), io.history_rows()), (0, count * 2));
                assert!(io.history_event_bytes() < full_bytes / 4);
                assert!(narrow.bytes() < points.bytes() / 4);
                assert_eq!(narrow.rows().len() as u64, count);
                for (key, events) in narrow.rows() {
                    let mut expected = ranges.selected(key, &[])[0].1.clone();
                    for event in &mut expected {
                        let StoredOperation::Put(cells) = &mut event.operation else { panic!("put") };
                        let _ = cells.remove("notes");
                    }
                    assert_eq!(events, &expected);
                }
            }

            let (storage, io) = pool.observe_io();
            let mut admission = Admission::typed_read(&memory).unwrap();
            let narrow = FeedReader::open(captured, &storage, &table, &mut admission, Some(&columns)).await.unwrap()
                .ranges(&[(b"c".to_vec(), Some(b"d".to_vec())), (b"a".to_vec(), Some(b"b".to_vec()))], None).await.unwrap();
            assert_eq!(narrow.rows().len(), 2);
            assert_eq!((io.identity_rows(), io.history_rows()), (4, 4));
            assert!(io.history_event_bytes() < full_bytes / 4);
        }

        // A wide intervening page is outside both exact keys. Derive canonical addresses
        // in distant physical buckets under this capture's actual lineage key.
        let mut pages = Vec::new();
        let mut branches = [None; 4];
        let mut points = Vec::new();
        let mut builder = MetadataBuilder::new(true, false, StatsSeed::from_subkey(&[1; 32]));
        let iids = head.snapshot().iids(&table);
        for (bucket, prefix) in [(0usize, b'a'), (1, b'm'), (3, b'z')] {
            let (key, iid) = (0..4096u32).find_map(|suffix| {
                let key = rtdb_value::place::row_key(b"home", &[&[prefix][..], &suffix.to_be_bytes()].concat());
                let iid = iids.of(&EntityId::Binary(key.clone()));
                (usize::from(iid.0[0] >> 6) == bucket).then_some((key, iid))
            }).unwrap();
            let mut event = prior[0].clone();
            event.iid = iid;
            event.position = Some(EventPosition { transaction: TxId(1), ordinal: pages.len() as u64 });
            event.operation = StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(key.clone())), ("score".into(), Value::I64(9)),
                ("notes".into(), Value::Binary(vec![prefix; 128 << 10])),
            ]));
            let page = build_event_batch(&[event], Some(fields.clone()), None).unwrap();
            branches[bucket] = Some(builder.write_leaf(&page).unwrap());
            pages.push(page);
            if bucket != 1 { points.push((key.clone(), Some([key.as_slice(), &[0]].concat()))); }
        }
        builder.write_iid_branch(branches).unwrap();
        let (metadata, _) = builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let data = write_file(&pages[0].schema(), &pages).unwrap();
        let directory = PageDirectory::capture_bytes(&data, &memory).unwrap();
        let meta = metadata.with_page_directory(&directory).unwrap().write().unwrap();
        let (data_key, meta_key) = (object(3), object(4));
        let data = store.put_unit(&UnitName::new(data_key.clone()).unwrap(), &ARROW_FILE, data.into()).await.unwrap();
        let meta = store.put_unit(&UnitName::new(meta_key.clone()).unwrap(), &ARROW_FILE, meta.into()).await.unwrap();
        let manifest = ColdManifest::new(vec![ColdRunEntry {
            data_key, meta_key, byte_len: data.length, meta_byte_len: Some(meta.length),
            data_sha256: Some(data.sha256), meta_sha256: Some(meta.sha256), ..run
        }]).unwrap();
        let mut separated = ColdArchiveRoot::default();
        let summary = put_cold_manifest(&store, ObjectKey::new("~objects/cold/separated.rcm").unwrap(), &manifest).await.unwrap();
        separated.push_summary(summary).unwrap();
        let separated = head.with_cold_archive(table.clone(), separated).unwrap();
        let columns = BTreeSet::from(["score".to_owned()]);
        let upper = rtdb_domain::cell::CellRange::new(1 << 63, None).unwrap();
        for (owner, start) in [(None, 0), (Some(upper), 1)] {
            let (storage, io) = pool.observe_io();
            let mut admission = Admission::typed_read(&memory).unwrap();
            let answer = FeedReader::open(&separated, &storage, &table, &mut admission, Some(&columns)).await.unwrap()
                .ranges(&points, owner).await.unwrap();
            assert_eq!(answer.rows().len(), points.len() - start);
            assert_eq!(answer.rows()[0].0, points[start].0);
            assert_eq!((io.identity_rows(), io.history_rows()), (0, (points.len() - start) as u64));
            assert_eq!((io.routed_files(), io.visited_pages()), (1, (points.len() - start) as u64));
            assert!(io.history_event_bytes() < 128 << 10);
        }

        let storage = Arc::new(pool);
        let mut admission = Admission::typed_read(&memory).unwrap();
        assert!(FeedReader::open(&missing_table, &storage, &table, &mut admission, None).await.is_err());
        assert_eq!(admission.charged(), 0);

        let limited = MemoryBudget::new(64 << 10);
        let mut admission = Admission::typed_read(&limited).unwrap();
        let (observed, io) = storage.observe_io();
        let reader = FeedReader::open(&head, &observed, &table, &mut admission, None).await.unwrap();
        assert!(reader.points([a].into_iter()).await.is_err());
        assert_eq!((io.history_rows(), io.history_event_bytes()), (1, 0));
        assert_eq!(limited.used_bytes(), 0);
        let columns = BTreeSet::from(["score".to_owned()]);
        let reader = FeedReader::open(&head, &observed, &table, &mut admission, Some(&columns)).await.unwrap();
        let projected = reader.points([a].into_iter()).await.unwrap();
        assert_eq!(projected.point(&table, a).unwrap().len(), 1);
        assert_eq!(admission.charged(), projected.bytes() as u64);

        let mut admission = Admission::typed_read(&memory).unwrap();
        admission.charge(42).unwrap();
        let mut partial = FeedReader::open(&head, &observed, &table, &mut admission, None).await.unwrap();
        partial.charge.hold(128).unwrap();
        drop(partial);
        assert_eq!(io.discarded_history_bytes(), 128);
        assert_eq!(admission.charged(), 42);

        archive.manifests[0].manifest_sha256[0] ^= 1;
        let broken = head.with_cold_archive(table.clone(), archive).unwrap();
        let mut admission = Admission::typed_read(&memory).unwrap();
        let reader = FeedReader::open(&broken, &storage, &table, &mut admission, None).await.unwrap();
        assert!(reader.points([a, c].into_iter()).await.is_err());
        let reader = FeedReader::open(&broken, &storage, &table, &mut admission, None).await.unwrap();
        assert!(reader.ranges(&[(Vec::new(), None)], None).await.is_err());
        assert_eq!(admission.charged(), 0);
    }

    /// A closed version outside the read's window can still be where a shown row starts. Archiving it must not move that
    /// start.
    #[tokio::test]
    async fn a_row_starts_where_an_archived_newer_version_ended() {
        let table = TableRef::new("app", "products");
        let store = rtdb_unit_store::memory::writer();
        let pool = Arc::new(BufferPool::new(store.clone(), 16 << 20, rtdb_effects::system::monotonic()));
        let memory = MemoryBudget::new(32 << 20);
        let cut = Cut { basis: Basis::new([1; 16], 3), system_time: Timestamp(300) };
        let base = HeadState::empty(
            SpaceId([1; 32]), DbHead::genesis([1; 16]).advance(cut).unwrap(),
            &store, PageCache::new(memory.clone()), Default::default(), rtdb_keys::memory::lineage_keys(),
        );
        let cells = |id: u8| StructFields::from([("_id".into(), Value::Binary(vec![id])), ("score".into(), Value::I64(1))]);
        let mut batch = TransactionBuffer::new(base.snapshot().clone(),
            TransactionKey { tx_id: TxId(3), system_time: cut.system_time }, memory.clone()).unwrap();
        batch.put_byte_key(table.clone(), cells(b'z'), Interval::ALL).unwrap();
        let live = base.snapshot().with_applied(&batch.stage().unwrap()).unwrap();
        let iid = live.iids(&table).of(&EntityId::Binary(vec![b'a']));
        // Transaction 1 writes the row from 50 on. Transaction 2 then writes it over [0, 100).
        let version = |transaction: i64, valid: Interval, recency: Timestamp| StoredEvent {
            admission: None, position: Some(EventPosition { transaction: TxId(transaction), ordinal: 0 }),
            origin: None, commit_position: 0, entity_key: None, iid,
            system_from: Timestamp(100 * transaction), valid_time: valid, recency: Some(recency),
            operation: StoredOperation::Put(cells(b'a')),
        };
        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000029/00".parse().unwrap();
        let mut runs = Vec::new();
        for (at, day, event) in [
            (1, None, version(1, Interval::from_micros(50, i64::MAX).unwrap(), Timestamp::MAX)),
            (2, Some(CivilDate::from_epoch_day(10).unwrap()), version(2, Interval::from_micros(0, 100).unwrap(), Timestamp(100))),
        ] {
            let fields = StructFields::from([
                ("_id".into(), Value::Binary(Vec::new()).logical_type()), ("score".into(), Value::I64(0).logical_type()),
            ]);
            let page = build_event_batch(std::slice::from_ref(&event), Some(fields), None).unwrap();
            let data = write_file(&page.schema(), std::slice::from_ref(&page)).unwrap();
            let mut builder = MetadataBuilder::new(true, false, StatsSeed::from_subkey(&[1; 32]));
            builder.write_leaf(&page).unwrap();
            let (metadata, _) = builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
            let directory = PageDirectory::capture_bytes(&data, &memory).unwrap();
            let meta = metadata.with_page_directory(&directory).unwrap().write().unwrap();
            let object = |sequence| ObjectKey::new(PhysicalObjectName { sequence, ..producer }.to_string()).unwrap();
            let (data_key, meta_key) = (object(2 * at), object(2 * at + 1));
            let data = store.put_unit(&UnitName::new(data_key.clone()).unwrap(), &ARROW_FILE, data.into()).await.unwrap();
            let meta = store.put_unit(&UnitName::new(meta_key.clone()).unwrap(), &ARROW_FILE, meta.into()).await.unwrap();
            let recency = event.recency.unwrap();
            runs.push(ColdRunEntry {
                source: None, data_key, meta_key,
                trie_key: TrieKey::new(2, day, vec![], Version(at)).unwrap(),
                min_system_from: event.system_from, max_system_from: event.system_from,
                min_recency: recency, max_recency: recency,
                byte_len: data.length, meta_byte_len: Some(meta.length),
                data_sha256: Some(data.sha256), meta_sha256: Some(meta.sha256), first: Some(Version(at)),
                compartment_unit: None, erase_settled_through: Version(0), iids: None,
            });
        }
        let (newer, older) = (runs.pop().unwrap(), runs.pop().unwrap());
        let hot = |runs: &[&ColdRunEntry]| {
            let tries = TrieCatalog::default()
                .with_live_tries(table.clone(), runs.iter().map(|run| run.to_catalog_trie(None).unwrap())).unwrap();
            base.clone().with_snapshot(live.clone().with_trie_catalog(Arc::new(tries)))
        };
        let manifest = ColdManifest::new(vec![newer.clone()]).unwrap();
        let mut archive = ColdArchiveRoot::default();
        archive.push_summary(
            put_cold_manifest(&store, ObjectKey::new("~objects/cold/starts.rcm").unwrap(), &manifest).await.unwrap(),
        ).unwrap();
        let archived = hot(&[&older]).with_cold_archive(table.clone(), archive).unwrap();
        for head in [hot(&[&older, &newer]), archived] {
            let mut admission = Admission::typed_read(&memory).unwrap();
            let (histories, _) = seek_iids_projected_with_zone_map(
                &head, &pool, &table, cut, rtdb_typed::filter::ValidSelect::At(200), Timestamp(200), &[iid], None,
                &mut admission, None, None, |_| Ok(Some(())), |_| 0,
            ).await.unwrap();
            let mut timeline = rtdb_index::derive::Timeline::new();
            let shown: Vec<_> = histories[0].iter().flat_map(|event| timeline.take(rtdb_index::derive::Edit {
                lo: event.header.valid_time.lower().0, hi: event.header.valid_time.upper().0, shows: event.put.is_some(), erases: false,
            })).filter(|&(from, to)| from <= 200 && 200 < to).collect();
            assert_eq!(shown, [(100, i64::MAX)]);
        }
    }
}
