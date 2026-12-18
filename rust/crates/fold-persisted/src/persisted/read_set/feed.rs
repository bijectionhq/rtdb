use super::*;

/// A feed reads every retained version of one captured owner table, even at head.
/// Selection and projection at individual receipt positions belong to the caller.
pub struct FeedReader<'a> {
    reader: Reader<'a>,
    table: &'a TableRef,
    charge: Charge<'a>,
}

impl<'a> FeedReader<'a> {
    pub async fn open(
        head: &impl ReadBasis, storage: &'a Arc<BufferPool>, table: &'a TableRef, admission: &'a mut Admission,
    ) -> Result<Self> {
        let missing = head.unresident([table]);
        let resident;
        let head = if missing.is_empty() { head } else {
            resident = head.make_resident(&missing).await?;
            &resident
        };
        let memory = Arc::clone(admission.reservation().budget());
        Ok(Self {
            reader: Reader::history(head, storage, memory)?,
            table,
            charge: Charge { admission, bytes: 0 },
        })
    }

    /// Keep a point's indexed live lookup and point-route pruning. For two or more
    /// identities share a single walk of every relevant persisted and live source.
    async fn histories(&mut self, iids: &[Iid]) -> Result<Vec<Vec<StoredEvent>>> {
        let mut retain = |event: &StoredEvent| self.charge.hold(feed_event_bytes(event)?);
        match iids {
            [] => Ok(Vec::new()),
            [iid] => Ok(vec![self.reader.events(self.table, (*iid, *iid), &mut retain).await?]),
            _ => self.reader.selected_histories(self.table, iids, &mut retain).await,
        }
    }

    pub async fn points(mut self, entities: impl ExactSizeIterator<Item = Iid>) -> Result<ReadSet> {
        let _scratch = self.reader.memory.reserve(entities.len().saturating_mul(size_of::<Iid>()))?;
        let mut iids = entities.collect::<Vec<_>>();
        iids.sort_unstable();
        iids.dedup();
        let histories = self.histories(&iids).await?;
        let mut set = ReadSet::new(self.reader.cut);
        for (iid, events) in iids.into_iter().zip(histories) {
            self.charge.hold(96 + self.table.schema.len() + self.table.table.len())?;
            set.points.insert((self.table.clone(), iid), events);
        }
        set.bytes = self.charge.bytes;
        Ok(set)
    }

    /// Nominate the union once. Keep the original bounds for ledger erases and repairs.
    pub async fn ranges(mut self, bounds: &[(Vec<u8>, Option<Vec<u8>>)]) -> Result<FeedRanges> {
        let mut keys = BTreeMap::<Iid, Nomination>::new();
        let mut held = 0usize;
        let mut scratch = self.reader.memory.reserve(held)?;
        let table = self.table;
        let charge = &mut self.charge;
        self.reader.visit_identities(table, |iid, bytes| {
            let key = match bytes {
                Some(key) => key,
                None if bounds.iter().all(|(lo, hi)| lo.is_empty() && hi.as_deref().is_none_or(<[u8]>::is_empty)) => &iid.0,
                None => return Err(unordered_id(table)),
            };
            if !bounds.iter().any(|(lo, hi)| lo.as_slice() <= key
                && hi.as_deref().is_none_or(|end| end.is_empty() || key < end))
            {
                return Ok(());
            }
            if let Some(previous) = keys.get_mut(&iid) {
                if previous.key.as_slice() != key { return Err(inconsistent_key()); }
                previous.puts = previous.puts.checked_add(1).ok_or_else(inconsistent_key)?;
                return Ok(());
            }
            held = held.saturating_add(96 + size_of::<Iid>());
            grow(&mut scratch, held)?;
            charge.hold(key.len().saturating_add(size_of::<(Vec<u8>, Vec<StoredEvent>)>()))?;
            keys.insert(iid, Nomination { key: key.to_vec(), puts: 1 });
            Ok(())
        }).await?;

        let iids = keys.keys().copied().collect::<Vec<_>>();
        let histories = self.histories(&iids).await?;
        let mut rows = Vec::with_capacity(keys.len());
        for ((iid, nomination), events) in keys.into_iter().zip(histories) {
            nomination.confirm(iid, &events)?;
            rows.push((nomination.key, events));
        }
        rows.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        if rows.windows(2).any(|pair| pair[0].0 == pair[1].0) { return Err(inconsistent_key()); }
        Ok(FeedRanges { rows, bytes: self.charge.bytes })
    }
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
                if key_bytes(id).unwrap_or(&iid.0) != self.key.as_slice() { return Err(inconsistent_key()); }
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
        let rows = &self.rows[start..];
        if hi.is_empty() { rows } else { &rows[..rows.partition_point(|(key, _)| key.as_slice() < hi)] }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
        ]);
        let page = build_event_batch(&prior, Some(fields), None).unwrap();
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
            compartment_unit: None, page_view: None, erase_settled_through: Version(0), iids: None,
        };
        let tries = TrieCatalog::default().with_live_tries(table.clone(), [run.to_catalog_trie(None).unwrap()]).unwrap();
        let closed = base.clone().with_snapshot(live.clone().with_trie_catalog(Arc::new(tries)));
        let manifest = ColdManifest::new(vec![run]).unwrap();
        let mut archive = ColdArchiveRoot::default();
        let summary = put_cold_manifest(&store, ObjectKey::new("~objects/cold/products.rcm").unwrap(), &manifest).await.unwrap();
        archive.push_summary(summary).unwrap();
        let head = base.with_snapshot(live);
        let cold = head.with_cold_archive(table.clone(), archive.clone()).unwrap();
        for captured in [&closed, &cold] {
            let (storage, io) = pool.observe_io();
            let mut admission = Admission::typed_read(&memory).unwrap();
            let points = FeedReader::open(captured, &storage, &table, &mut admission).await.unwrap()
                .points([c, a, c].into_iter()).await.unwrap();
            assert_eq!((io.routed_files(), io.visited_pages()), (1, 1));
            assert_eq!(points.bytes() as u64, admission.charged());
            for iid in [a, c] {
                let events = points.point(&table, iid).unwrap();
                assert_eq!(events.iter().map(|event| event.system_from).collect::<Vec<_>>(), [Timestamp(300), Timestamp(100)]);
            }
            let (storage, io) = pool.observe_io();
            let mut admission = Admission::typed_read(&memory).unwrap();
            let bounds = [(b"a".to_vec(), Some(b"c".to_vec())), (b"c".to_vec(), None), (b"a".to_vec(), None)];
            let ranges = FeedReader::open(captured, &storage, &table, &mut admission).await.unwrap().ranges(&bounds).await.unwrap();
            assert_eq!((io.routed_files(), io.visited_pages()), (2, 2));
            assert_eq!(ranges.bytes() as u64, admission.charged());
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
        }

        archive.manifests[0].manifest_sha256[0] ^= 1;
        let broken = head.with_cold_archive(table.clone(), archive).unwrap();
        let mut admission = Admission::typed_read(&memory).unwrap();
        let storage = Arc::new(pool);
        let reader = FeedReader::open(&broken, &storage, &table, &mut admission).await.unwrap();
        assert!(reader.points([a, c].into_iter()).await.is_err());
        let reader = FeedReader::open(&broken, &storage, &table, &mut admission).await.unwrap();
        assert!(reader.ranges(&[(Vec::new(), None)]).await.is_err());
    }
}
