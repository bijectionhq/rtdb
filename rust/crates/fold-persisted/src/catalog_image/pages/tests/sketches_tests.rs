use super::*;

#[tokio::test]
async fn column_types_row_counts_and_sketches_planning_reads_are_restored_from_the_schema_and_stats_pages() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let schema = sketched_into(&registry(), sketched(3, &[0x7eed_5eed]));
    let stats = schema.metadata(&table()).cloned();
    let catalog = empty.with_table_catalog(Arc::new(schema)).unwrap().step(Version(2), &flush(0, 1, 100)).unwrap();
    let root = written(&catalog, &empty, &store).await;

    let node = MemoryBudget::new(16 << 20);
    let installed = BoundedCatalog::install_charged(root, store.clone(), rtdb_keys::memory::object_name_key(),
        PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead,
        HeadMemory::new(uuid::Uuid::from_u128(1), Arc::clone(&node))).await.unwrap();
    let Some(SketchImage::Held { bytes, .. }) = installed.sketches.get(&oid(&table())) else { panic!() };
    assert_eq!(node.used_bytes(), installed.root.held_bytes() + 2 * bytes.len());
    assert_eq!(installed.table_catalog().metadata(&table()).cloned(), stats);
    let utf8 = rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Utf8);
    assert_eq!(installed.table_catalog().contributed_type(&table(), "name"), utf8, "the planner's column type survives install");
    assert_eq!(installed.tries(&table()).await.unwrap().files().len(), 1);
    assert_eq!(installed.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), root.digest);
    drop(installed);
    assert_eq!(node.used_bytes(), 0);
}

#[tokio::test]
async fn no_catalog_page_but_the_tables_sketch_page_holds_a_sketch() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let stats = sketched(3, &[0x7eed_5eed, -0x1234_5678]);
    let sketch = stats.hlls["name"].clone();
    let schema = sketched_into(&registry(), stats);
    let catalog = empty.with_table_catalog(Arc::new(schema)).unwrap().step(Version(2), &flush(0, 1, 100)).unwrap()
        .with_sealed_sketches(store.as_ref()).await.unwrap();
    let delta = catalog.write_delta(&empty, Lsn(2)).unwrap();
    let oid = catalog.table_catalog().entry(&table()).unwrap().oid;
    let holds_sketch = |bytes: &[u8]| bytes.windows(sketch.len()).any(|window| window == sketch.as_slice());
    for (name, bytes) in &delta.pages {
        assert!(!holds_sketch(bytes.as_ref()), "no page the root writes holds the sketch, page {name:?}");
    }
    let key = catalog.sketch_page_key(oid).unwrap().expect("a sketched table names its sketch page");
    assert!(holds_sketch(&store.read_object(&key, ObjectRead::Whole).await.unwrap()), "the sketch page holds it");
}

#[tokio::test]
async fn a_reverse_birth_reference_can_find_files_after_its_sketch_is_collected() {
    use futures::TryStreamExt as _;

    let media = rtdb_unit_store::memory::MemoryUnits::new();
    let store = Arc::clone(media.writer());
    let names = rtdb_keys::memory::object_name_key();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), Arc::clone(&cache));
    let schema = sketched_into(&registry(), sketched(3, &[17]));
    let catalog = empty.with_table_catalog(Arc::new(schema)).unwrap().step(Version(2), &flush(0, 1, 100)).unwrap()
        .with_sealed_sketches(store.as_ref()).await.unwrap();
    let oid = catalog.table_catalog().entry(&table()).unwrap().oid;
    let sketch = catalog.sketch_page_key(oid).unwrap().unwrap();
    let root = written(&catalog, &empty, &store).await;
    let indexing = read::reachable_index_pages(root, store.clone(), names.clone(), Arc::clone(&cache), &crate::BaseHead)
        .try_collect::<BTreeSet<_>>().await.unwrap();
    let current = read::reachable_pages(root, store.clone(), names.clone(), Arc::clone(&cache), &crate::BaseHead)
        .try_collect::<BTreeSet<_>>().await.unwrap();
    assert_eq!(current.difference(&indexing).cloned().collect::<Vec<_>>(), vec![sketch.clone()]);
    let recorded = read::recorded_pages(root, store.clone(), names.clone(), Arc::clone(&cache), &crate::BaseHead)
        .try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(recorded.iter().map(|page| page.key.clone()).collect::<BTreeSet<_>>(), current);
    for rtdb_unit_contract::recovery_point::Reached { key, recorded } in recorded {
        use rtdb_unit_contract::recovery_point::Recorded;
        let expected;
        let read = match &recorded {
            Recorded::Stored(sha256) => {
                expected = rtdb_store::ExpectedObject { sha256: *sha256, length: None };
                ObjectRead::Sealed(&expected)
            }
            Recorded::Opened(digest) => ObjectRead::Expecting(digest),
            other => panic!("a catalog page has a digest, not {other:?}"),
        };
        assert_eq!(key == sketch, matches!(recorded, Recorded::Stored(_)));
        store.read_object(&key, read).await.unwrap();
    }

    media.retire(&sketch).await.unwrap();
    let files = BoundedCatalog::reachable_files(root, store, names, cache, &crate::BaseHead).try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(files, vec![Arc::new(l0(100))]);
}

#[test]
fn a_change_of_statistics_alone_renames_the_stats_page_and_keeps_the_schema_page() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let first = sketched_into(&registry(), sketched(3, &[1]));
    let catalog = empty.with_table_catalog(Arc::new(first.clone())).unwrap();
    let next = catalog.with_table_catalog(Arc::new(sketched_into(&first, sketched(2, &[2])))).unwrap();
    assert_eq!(next.root.schema_page.pages, catalog.root.schema_page.pages, "the column types are unchanged");
    assert_ne!(next.root.stats_page.page, catalog.root.stats_page.page);
    let oid = next.table_catalog().entry(&table()).unwrap().oid;
    let Some(SketchImage::Unsealed { name, bytes: Some(_) }) = next.sketches.get(&oid) else { panic!("the change names a sketch page to store") };
    assert!(name.seq < next.root.stats_page.page.unwrap().name.seq, "the sketch page is named ahead of the stats page");
    assert_eq!(next.write_delta(&catalog, Lsn(0)).unwrap_err().code.name, "rtdb.catalog/sketch-unsealed",
        "a root has no digest for a sketch page until it is stored");
}

#[tokio::test]
async fn every_replica_takes_a_sketch_pages_digest_from_the_root_its_writer_stored_it_for() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let base = installed(written(&empty.with_table_catalog(Arc::new(sketched_into(&registry(), sketched(3, &[1])))).unwrap()
        .step(Version(2), &flush(0, 1, 100)).unwrap(), &empty, &store).await, &store).await;
    base.tries(&table()).await.unwrap();
    let replica = punctured(&base);
    assert_eq!(replica.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), base.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), "the root commits to the punctured page by its digest alone");
    assert!(replica.sketches_unavailable());

    let change = |catalog: &BoundedCatalog| {
        let registry = sketched_into(catalog.table_catalog(), sketched(2, &[2]));
        catalog.with_table_catalog(Arc::new(registry)).unwrap().step(Version(4), &flush(1, 3, 101)).unwrap()
    };
    let (writer, reader, follower) = (change(&base), change(&base), change(&replica));
    assert_eq!(follower.root.next_page, writer.root.next_page, "both name the table's next sketch page, whatever they read");
    assert_eq!(follower.table_catalog().metadata(&table()).unwrap().hlls, BTreeMap::new(),
        "the replica folds no register it could not read");
    assert!(writer.top_digest(rtdb_storage_encoding::coord::Lsn(0)).is_err() && follower.top_digest(rtdb_storage_encoding::coord::Lsn(0)).is_err(), "no replica knows an unstored page's digest");
    let root = written(&writer, &base, &store).await;
    let punctured_writer = punctured(&writer.with_publication_pages(base.next_page(), root).await.unwrap().unwrap());
    let retained = punctured_writer.with_shifted_fresh_pages(writer.next_page(), 1).await.unwrap();
    assert_eq!(retained.sketches.page(oid(&table())), punctured_writer.sketches.page(oid(&table())));
    let moved = punctured_writer.with_shifted_fresh_pages(base.next_page(), 1).await.unwrap();
    assert!(moved.sketches_pending());
    assert_eq!(moved.with_sealed_sketches(&store).await.unwrap_err().code, crate::errors::SKETCH_UNREADABLE);
    for (replica, what) in [(&writer, "the writer"), (&reader, "a replica that reads the sketches"), (&follower, "one that cannot")] {
        let adopted = replica.with_publication_pages(base.next_page(), root).await.unwrap().unwrap();
        assert_eq!(adopted.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), root.digest, "{what} reaches the root's digest");
        assert_eq!(adopted.table_catalog().metadata(&table()), reader.table_catalog().metadata(&table()),
            "{what} holds the writer's sketches");
    }

    let width = writer.next_page() - base.next_page();
    let shifted = writer.with_shifted_fresh_pages(base.next_page(), width).await.unwrap();
    let shifted_root = written(&shifted, &base, &store).await;
    let adopted = follower.with_publication_pages(base.next_page(), shifted_root).await.unwrap().unwrap();
    assert_eq!(adopted.next_page(), shifted.next_page());
    assert_eq!(adopted.top_digest(Lsn(shifted.at().0)).unwrap(), shifted_root.digest);
    assert_eq!(adopted.table_catalog().metadata(&table()), writer.table_catalog().metadata(&table()));

    let mut elsewhere = punctured(&base);
    elsewhere.sketches.insert(oid(&table()), SketchImage::Unsealed { name: ObjectName { space: database_id().into(), seq: LEAF_PAGE_SEQ | 9_999 }, bytes: None });
    assert!(elsewhere.with_publication_pages(base.next_page(), root).await.unwrap().unwrap().top_digest(rtdb_storage_encoding::coord::Lsn(0)).is_err(),
        "a page named other than the replica named it is not taken, so the root is still refused");
    let mut disagreeing = reader.clone();
    let Some(SketchImage::Unsealed { name, .. }) = reader.sketches.get(&oid(&table())) else { panic!("the reader names an unstored page") };
    let other = encode(&SketchPage { hlls: sketched(1, &[9]).hlls }).unwrap();
    disagreeing.sketches.insert(oid(&table()), SketchImage::Unsealed { name: *name, bytes: Some(other) });
    assert!(disagreeing.with_publication_pages(base.next_page(), root).await.unwrap().unwrap().top_digest(rtdb_storage_encoding::coord::Lsn(0)).is_err(),
        "a page opening to other registers than the replica folded is not taken");
}

#[tokio::test]
async fn a_writer_cannot_store_a_sketch_page_it_cannot_encode() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let base = installed(written(&empty.with_table_catalog(Arc::new(sketched_into(&registry(), sketched(3, &[1])))).unwrap()
        .step(Version(2), &flush(0, 1, 100)).unwrap(), &empty, &store).await, &store).await;
    let replica = punctured(&base);
    let pending = replica.with_table_catalog(Arc::new(sketched_into(replica.table_catalog(), sketched(1, &[2])))).unwrap();
    assert!(pending.sketches_pending());
    assert_eq!(pending.with_sealed_sketches(store.as_ref()).await.unwrap_err().code.name, "rtdb.catalog/sketch-unreadable");
    assert!(pending.top_digest(rtdb_storage_encoding::coord::Lsn(0)).is_err(), "the root's digest is refused, never a digest of nothing");
    let cleared = pending.without_pending_sketches().unwrap();
    assert_eq!(cleared.with_sealed_sketches(store.as_ref()).await.unwrap().top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), cleared.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap());
}

#[tokio::test]
async fn once_a_sketch_page_is_punctured_nothing_a_retained_root_holds_confirms_a_guessed_register() {
    let (_leaf, units) = sealing_units();
    let store: Arc<UnitStore> = Arc::clone(&units) as Arc<UnitStore>;
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let erased = sketched(3, &[0x7eed_5eed]);
    let guess = encode(&SketchPage { hlls: erased.hlls.clone() }).unwrap();
    let catalog = empty.with_table_catalog(Arc::new(sketched_into(&registry(), erased))).unwrap().step(Version(2), &flush(0, 1, 100)).unwrap();
    let root = written(&catalog, &empty, &store).await;
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let install = || BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), Arc::clone(&cache), &crate::BaseHead);
    let base = install().await.unwrap();
    assert_eq!(base.table_catalog().metadata(&table()).unwrap().hlls, catalog.table_catalog().metadata(&table()).unwrap().hlls,
        "install reads the sealed page by the digest the root commits to");

    let key = base.sketch_page_key(oid(&table())).unwrap().unwrap();
    puncture(&units, &key).await;
    let confirms = |bytes: &[u8]| {
        let digest = sha256(&guess);
        bytes.windows(digest.len()).any(|window| window == digest) || bytes.windows(guess.len()).any(|window| window == &guess[..])
    };
    for object in store.list(None).await.unwrap() {
        if object.key == key { continue; }
        assert!(!confirms(&store.read_object(&object.key, ObjectRead::Whole).await.unwrap()), "{} confirms the guessed registers", object.key);
    }
    let reinstalled = install().await.unwrap();
    assert_eq!(reinstalled.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), root.digest, "the root still installs to its digest");
    assert_eq!(reinstalled.table_catalog().metadata(&table()).unwrap().hlls, BTreeMap::new());
}

#[tokio::test]
async fn install_verifies_each_sketch_page_it_fetches_concurrently_against_the_roots_digest() {
    let (leaf, units) = sealing_units();
    let store: Arc<UnitStore> = Arc::clone(&units) as Arc<UnitStore>;
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let tables = ["docs", "other", "archive", "still_live", "later"].map(|name| TableRef::new("public", name));
    let mut schema = registry();
    for (n, table) in tables.iter().enumerate() {
        schema = schema.fold(&BTreeMap::from([(table.clone(), sketched(n as i64 + 1, &[n as i32 + 1, -(n as i32) - 7]))])).unwrap()
            .with_sketches_changed(table);
    }
    let catalog = empty.with_table_catalog(Arc::new(schema)).unwrap().step(Version(2), &flush(0, 1, 100)).unwrap();
    let root = written(&catalog, &empty, &store).await;
    let install = |fetches: usize| BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(),
        PageCache::fetching_sketches(MemoryBudget::new(1 << 20), MemoryBudget::new(1 << 20), std::num::NonZeroUsize::new(fetches).unwrap()), &crate::BaseHead);

    for fetches in [1, 2, tables.len() + 3] {
        let installed = install(fetches).await.unwrap();
        assert_eq!(installed.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), root.digest, "{fetches} at once");
        for table in &tables {
            assert_eq!(installed.table_catalog().metadata(table).unwrap().hlls, catalog.table_catalog().metadata(table).unwrap().hlls,
                "{table}'s sketches, fetching {fetches} at once");
        }
    }

    let stored = install(1).await.unwrap();
    let key = |table: &TableRef| stored.sketch_page_key(oid(table)).unwrap().unwrap();
    puncture(&units, &key(&tables[1])).await;
    let installed = install(3).await.unwrap();
    assert_eq!(installed.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), root.digest, "a punctured page still installs to the root's digest");
    assert_eq!(installed.table_catalog().metadata(&tables[1]).unwrap().hlls, BTreeMap::new());
    assert_eq!(installed.table_catalog().metadata(&tables[2]).unwrap().hlls, catalog.table_catalog().metadata(&tables[2]).unwrap().hlls);

    use rtdb_blob::BlobStore as _;
    let tampered = rtdb_unit_contract::unit_name::stored_key(&key(&tables[3])).unwrap();
    let ctx = rtdb_blob::ReadContext::foreground();
    let (stored, tag) = leaf.get_tagged(&tampered, &ctx).await.unwrap().expect("the sketch page is stored");
    let mut forged = stored.to_vec();
    *forged.last_mut().unwrap() ^= 1;
    assert!(leaf.delete_tagged(&tampered, &tag).await.unwrap().is_deleted());
    assert!(matches!(leaf.create(&tampered, Bytes::from(forged)).await.unwrap(), rtdb_blob::CreateOutcome::Created(_)));
    assert!(install(3).await.is_err(), "a page whose stored bytes differ from the root's digest is refused, however it was fetched");
}

#[tokio::test]
async fn a_renewed_oid_takes_its_tables_sketch_page_across_so_a_fresh_install_still_reads_the_sketches() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let base = installed(written(&empty.with_table_catalog(Arc::new(sketched_into(&registry(), sketched(3, &[1, 2])))).unwrap()
        .step(Version(2), &flush(0, 1, 100)).unwrap(), &empty, &store).await, &store).await;
    let held = base.table_catalog().metadata(&table()).unwrap().hlls.clone();
    assert!(!held.is_empty());
    let before = base.sketch_page_key(oid(&table())).unwrap().expect("the sketched table names a sketch page");

    let renew = |catalog: &BoundedCatalog| {
        let renewed = catalog.table_catalog().with_renewed_oids([&table()]).unwrap();
        catalog.with_allocations_of(&renewed).unwrap().step(Version(3), &CatalogEvent::Advance).unwrap()
    };
    let (writer, follower) = (renew(&base), renew(&punctured(&base)));
    let renewed = writer.table_catalog().entry(&table()).unwrap().oid;
    assert_ne!(renewed, oid(&table()));
    assert_eq!(writer.table_catalog().metadata(&table()).unwrap().sketched, base.table_catalog().metadata(&table()).unwrap().sketched,
        "the renewal moves no sketch generation");
    assert_eq!(writer.sketch_page_key(renewed).unwrap(), Some(before.clone()), "the page goes across to the new oid unchanged");
    assert_eq!(writer.sketch_page_key(oid(&table())).unwrap(), None, "the old oid names no page");
    assert_eq!(follower.root.next_page, writer.root.next_page, "the replica names the pages its writer names");
    assert_eq!(follower.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), writer.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), "a replica that cannot read the page reaches its writer's root");

    let root = written(&writer, &base, &store).await;
    let fresh = installed(root, &store).await;
    assert_eq!(fresh.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), root.digest);
    assert_eq!(fresh.table_catalog().entry(&table()).unwrap().oid, renewed);
    assert_eq!(fresh.table_catalog().metadata(&table()).unwrap().hlls, held, "a fresh install reads the sketches under the new oid");
}

#[tokio::test]
async fn a_definition_ended_below_the_published_floor_is_pruned_alike_on_writer_and_follower() {
    use rtdb_catalog::{DefinitionEvent, DefinitionKey, DefinitionRow};
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let key = |version| DefinitionKey { scope: "xt".into(), id: "body".into(), version };
    let row = DefinitionRow { relation: "search_indexes".into(), iid: rtdb_storage_encoding::id::Iid([7; 16]) };
    let put = |version, at| DefinitionEvent::Put { key: key(version), row: row.clone(), at: Timestamp(at), onward: true };
    let staged = registry().with_definition_events(&[put(1, 10)]).unwrap().with_definition_events(&[put(2, 20)]).unwrap();
    let first = staged.definition_ordinal(&key(1)).unwrap();
    let held = empty.with_allocations_of(&staged).unwrap().step(Version(2), &CatalogEvent::Advance).unwrap();
    assert_eq!(held.table_catalog().definition_ordinal(&key(1)), Some(first), "no floor passes the end yet");

    let window = std::time::Duration::ZERO;
    let below = held.with_published(Timestamp(19), window, None);
    assert_eq!(below.table_catalog().definition_ordinal(&key(1)), Some(first), "a read at 19 still resolves the first version");
    let tied = held.with_published(Timestamp(20), window, None);
    assert_eq!(tied.table_catalog().definition_ordinal(&key(1)), Some(first), "an exact cut in the tie may still resolve the first version");
    let writer = held.with_published(Timestamp(21), window, None);
    let follower = held.clone().with_published(Timestamp(21), window, None);
    assert_eq!(writer.table_catalog().definition_ordinal(&key(1)), None, "the floor passed the version's end");
    assert_eq!(writer.table_catalog().definition_of(first), None);
    assert!(writer.table_catalog().definition_ordinal(&key(2)).is_some());
    assert_eq!(writer.root.schema_page.pages, held.root.schema_page.pages);
    assert_eq!(writer.top_digest(Lsn(2)).unwrap(), held.top_digest(Lsn(2)).unwrap());
    assert_eq!(writer.fold_digest(Lsn(2)).unwrap(), held.fold_digest(Lsn(2)).unwrap());
    assert_eq!(writer.fold().read_floor(), Timestamp(21));
    assert_eq!(follower.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), writer.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), "a follower folding the same publish folds the same image");

    let stale = follower.with_allocations_of(&staged).unwrap();
    assert_eq!(stale.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), writer.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(),
        "a head's registry from before the floor does not bring the pruned version back");
    assert_eq!(follower.with_table_catalog(Arc::new(staged.clone())).unwrap().table_catalog().definition_ordinal(&key(1)), None);

    let meta = crate::history::DbHead::genesis([7; 16]);
    let checkpoint = writer.with_head_image_with(&meta, &crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap();
    assert_ne!(checkpoint.root.schema_page.pages, held.root.schema_page.pages);
    let root = written(&checkpoint, &empty, &store).await;
    let installed = installed(root, &store).await;
    assert_eq!(installed.fold().read_floor(), Timestamp(21));
    assert_eq!(installed.table_catalog().definition_ordinal(&key(1)), None, "a fresh install holds no pruned version");
    let later = installed.with_allocations_of(&installed.table_catalog().with_definition_events(&[put(3, 30)]).unwrap()).unwrap();
    assert!(later.table_catalog().definition_ordinal(&key(3)).unwrap() > first, "no ordinal is given again");
}

#[test]
fn a_clear_of_the_sketches_brings_a_replica_that_cannot_read_them_back_to_its_writers_image() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let mut writer = empty.with_table_catalog(Arc::new(sketched_into(&registry(), sketched(3, &[1])))).unwrap()
        .step(Version(2), &flush(0, 1, 100)).unwrap();
    let name = match writer.sketches.get(&oid(&table())) { Some(SketchImage::Unsealed { name, .. }) => *name, other => panic!("{other:?}") };
    let bytes = encode(&SketchPage { hlls: writer.table_catalog().metadata(&table()).unwrap().hlls.clone() }).unwrap();
    writer.sketches.insert(oid(&table()), SketchImage::Held { page: PageRef { name, digest: [7; 32] }, bytes });
    let replica = punctured(&writer);
    let pending = replica.with_table_catalog(Arc::new(sketched_into(replica.table_catalog(), sketched(1, &[2])))).unwrap();
    let ahead = writer.with_table_catalog(Arc::new(sketched_into(writer.table_catalog(), sketched(1, &[2])))).unwrap();
    let clear = |catalog: &BoundedCatalog| {
        catalog.with_table_catalog(Arc::new(catalog.table_catalog().with_sketches_dropped(&table(), Version(5), Timestamp(5)))).unwrap()
    };
    let (writer, replica) = (clear(&ahead), clear(&pending));
    assert!(!replica.sketches_unavailable());
    assert_eq!(replica.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), writer.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap());
    assert_eq!(replica.sketch_page_key(oid(&table())).unwrap(), None, "a cleared table names no sketch page");
}

#[tokio::test]
async fn an_oid_survives_install_and_a_renewed_tables_old_oid_is_never_given_again() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let empty = BoundedCatalog::empty(database_id(), TableCatalog::default(), store.clone(), rtdb_keys::memory::object_name_key(), Arc::clone(&cache));
    let other = TableRef::new("public", "other");
    let allocated = TableCatalog::default().with_entries_for([table(), other.clone()]).unwrap();
    let held = allocated.entry(&other).unwrap().oid;
    let renewed = allocated.with_renewed_oids([&other]).unwrap();
    let catalog = empty.with_allocations_of(&renewed).unwrap().step(Version(2), &flush_of(renewed.entry(&table()).unwrap().oid, 0, 1, 100)).unwrap();
    let root = written(&catalog, &empty, &store).await;
    let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)), &crate::BaseHead).await.unwrap();
    for table in [table(), other.clone()] {
        assert_eq!(installed.table_catalog().entry(&table).map(|entry| entry.oid), renewed.entry(&table).map(|entry| entry.oid),
            "install restores the oid its transaction allocated");
    }
    assert_eq!(installed.table_catalog().table_of(held), None, "the oid a redeclared table left names no table");
    let later = TableRef::new("public", "later");
    let next = installed.table_catalog().with_entries_for([later.clone()]).unwrap();
    assert!(next.entry(&later).unwrap().oid > renewed.entry(&other).unwrap().oid,
        "the installed allocator resumes above every oid it gave, the renewed-away one included");
}

#[test]
fn an_event_naming_a_table_no_transaction_registered_is_refused() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), TableCatalog::default(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)));
    let event = flush(0, 1, 100);
    let CatalogEvent::Publish(record) = &event else { unreachable!() };
    let head = DbHead::genesis([1; 16]);
    let publication = publication_view::PublicationView { catalog: &empty, meta: &head, compaction_horizon: Timestamp(0) };
    let request = rtdb_catalog::PublicationRequest::prepare(record.clone(), rtdb_fold_core::erasure::LedgerMark::empty()).unwrap();
    assert_eq!(publication.decide(Version(2), &request).unwrap_err().code, crate::errors::UNREGISTERED_TABLE);
    assert_eq!(empty.step(Version(2), &event).unwrap_err(),
        CatalogRefusal(BoundedCatalogDecision::UnregisteredOid(oid(&table()))));
    assert_eq!(empty.step(Version(1), &erase_of(table(), 1)).unwrap_err(),
        CatalogRefusal(BoundedCatalogDecision::Unregistered(table())));
    let registered = empty.with_allocations_of(&registry()).unwrap();
    assert!(registered.step(Version(2), &flush(0, 1, 100)).is_ok(), "once the allocator gave it an oid, the table folds");
}

#[test]
fn an_owned_table_install_would_refuse_is_never_registered() {
    let unsupported = TableRef::new("rtdb_owned_v1", "unsupported");
    assert!(TableCatalog::default().with_entries_for([unsupported]).is_err());
}
