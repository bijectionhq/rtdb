use super::*;

#[test]
fn fresh_catalog_has_no_recorded_or_pending_floor_and_no_tail_slots() {
    let image = FoldImage::default();
    assert_eq!(image.read_floor(), Timestamp(i64::MIN));
    assert!(image.floor.is_recorded());
    assert_eq!(bincode::serialize(&image.floor).unwrap(), [0]);

    let tail = TopTail::default();
    assert!(tail.is_empty());
    assert_eq!(bincode::serialize(&tail).unwrap(), [0, 0, 0]);
    assert!(!TopTail::with_frontier(Some(0)).is_empty());
}

#[test]
fn catalog_page_and_root_keys_preserve_persisted_bytes() {
    let database = uuid::Uuid::from_bytes(std::array::from_fn(|index| index as u8));
    let space = super::super::database_id(database);
    let page = ObjectName { space: space.into(), seq: 5 };
    assert_eq!(page_key(&page).unwrap().as_str(),
        "catalog/c6c0b7123312536c562d38ab19a48f203ed08715d546fbf282df786630b5e49e/0000000000000005");
    let directory = page_directory(space).unwrap();
    let item = page_key(&page).unwrap();
    assert!(item.is_under(&directory));
    let listed = |key: &str| address::listed(directory.as_str().as_bytes(), key.as_bytes());
    assert_eq!(listed(item.as_str()), Some(5));
    let other = page_key(&ObjectName { space: database_id().into(), seq: 5 }).unwrap();
    assert_eq!(listed(other.as_str()), None);
    for suffix in ["000000000000000A", "000000000000000", "00000000000000000", "0000000000000005/extra"] {
        assert_eq!(listed(&format!("{directory}/{suffix}")), None);
    }
    let root = root_ref(database, Lsn(5), [6; 32]);
    let root_at = root_key(&root, &rtdb_keys::memory::object_name_key()).unwrap();
    assert!(root_at.is_under(&directory));
    assert_eq!(listed(root_at.as_str()), None);
    let at = |i| page_key(&ObjectName { space: space.into(), seq: LEAF_PAGE_SEQ + i }).unwrap();
    let seen = [at(7), root_at.clone(), at(2), other, at(7), item];
    let cursor = |base| seen.iter().fold(base, |next, key| {
        address::observe(directory.as_str().as_bytes(), key.as_str().as_bytes(), next)
    });
    assert_eq!(cursor(1), 8);
    assert_eq!(cursor(20), 20);
    assert_eq!(root_at.as_str(),
        "catalog/c6c0b7123312536c562d38ab19a48f203ed08715d546fbf282df786630b5e49e/c000000000000005-9586a62c02708e0de75f14839515d69efe3ea8b91dda8baf08b8a384becbdcf0");
}

#[test]
fn page_references_bind_space_sequence_and_digest_in_place() {
    let reference = PageRef { name: root_name(database_id(), Lsn(24)), digest: [7; 32] };
    let mut bytes = vec![3; 32];
    bytes.extend_from_slice(&[24, 0, 0, 0, 0, 0, 0, 0xc0]);
    bytes.extend_from_slice(&[7; 32]);
    assert_eq!(encode(&reference).unwrap().as_ref(), bytes.as_slice());
    assert_eq!(decode::<PageRef>(&bytes).unwrap(), reference);
    assert!(decode::<PageRef>(&bytes[..71]).is_err());
}

#[test]
fn a_catalog_leaf_reopens_its_descriptor_and_requires_its_own_lifetime() {
    let mut leaf = Leaf::default();
    let name = output(100).name;
    leaf.live.insert(name, LiveFile::new(l0(100)).unwrap());
    leaf.life.insert(name, Life {
        admitted: Version(101), removed: None, first: Version(1),
        producer: database_id(), source_catalog: SpaceId([4; 32]),
    });
    let bytes = encode(&LeafPage::of(&leaf)).unwrap();
    let body = l0(100).descriptor_body();
    let mut expected = 1u64.to_le_bytes().to_vec();
    expected.extend_from_slice(&(body.len() as u64).to_le_bytes());
    expected.extend_from_slice(&body);
    expected.extend_from_slice(&1u64.to_le_bytes());
    expected.extend_from_slice(&name.space.bytes());
    expected.extend_from_slice(&name.seq.to_le_bytes());
    expected.extend_from_slice(&101u64.to_le_bytes());
    expected.push(0);
    expected.extend_from_slice(&1u64.to_le_bytes());
    expected.extend_from_slice(&[3; 32]);
    expected.extend_from_slice(&[4; 32]);
    assert_eq!(bytes.as_ref(), expected.as_slice());
    let mut page: LeafPage = decode(&bytes).unwrap();
    assert_eq!(page.life_edges().unwrap(), vec![output(100), output(1100)]);
    assert_eq!(decode::<LeafPage>(&bytes).unwrap().into_leaf(&table()).unwrap(), leaf);
    page.life[0].seq += 1;
    assert!(page.into_leaf(&table()).is_err());

    let mut incomplete = LeafPage::of(&leaf);
    incomplete.live[0] = publication::File { metadata: None, ..l0(100) }.descriptor_body();
    assert!(incomplete.life_edges().is_err());
    assert_eq!(incomplete.into_leaf(&table()).unwrap().live[&name].meta().object, output(100));

    let mut short = l0(100);
    short.data.as_mut().unwrap().sha256 = Some(vec![1; 31]);
    let mut page = LeafPage::of(&leaf);
    page.live[0] = short.descriptor_body();
    assert!(page.life_edges().is_err());
    assert!(page.into_leaf(&table()).is_err());

    for trie_key in [None, Some("invalid".to_owned())] {
        let mut page = LeafPage::of(&leaf);
        page.live[0] = publication::File { trie_key, ..l0(100) }.descriptor_body();
        assert_eq!(page.life_edges().unwrap(), vec![output(100), output(1100)]);
        assert!(page.into_leaf(&table()).is_err());
    }
}

#[test]
fn horizon_admission_checks_retained_files_at_the_planning_cut() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let catalog = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)))
        .step(Version(6), &flush(0, 5, 1)).unwrap()
        .step(Version(7), &flush(5, 6, 2)).unwrap();
    let compact = |base, inputs: &[u64], out, horizon| {
        let publication = Publication {
            table_oid: oid(&table()), base: Lsn(base), inputs: inputs.iter().map(|seq| output(*seq).name).collect(),
            tail: None, outputs: vec![output(out)], absorbs_erase: None, horizon,
        };
        PublishRecord::fixture(&publication, vec![l0(out)]).unwrap()
    };
    let horizon = Some(Timestamp(3));
    let incomplete = compact(7, &[1], 3, horizon);
    let refusal = BoundedCatalogDecision::Table(Decision::HorizonInputMissing(output(2).name));
    assert_eq!(catalog.decide(Version(8), &incomplete), refusal);
    assert_eq!(catalog.decide(Version(8), &compact(7, &[1, 2], 3, horizon)), BoundedCatalogDecision::Table(Decision::Applied));
    assert_eq!(catalog.decide(Version(8), &compact(6, &[1], 3, horizon)), BoundedCatalogDecision::Table(Decision::Applied));

    let earlier = catalog.step(Version(8), &CatalogEvent::Publish(compact(7, &[2], 4, None))).unwrap();
    assert_eq!(earlier.decide(Version(9), &incomplete), refusal);

    let replayed = catalog.step(Version(8), &CatalogEvent::Publish(incomplete)).unwrap();
    assert_eq!(replayed.resident_tries(&table()).unwrap().files().len(), 2);
}

#[tokio::test]
async fn a_pruning_frontier_requires_a_complete_rewrite_and_survives_root_installation() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let names = rtdb_keys::memory::object_name_key();
    let empty = BoundedCatalog::empty(database_id(), registry(), Arc::clone(&store), names.clone(),
        PageCache::new(MemoryBudget::new(1 << 20)));
    let before = empty.step(Version(6), &flush(0, 5, 1)).unwrap()
        .step(Version(7), &flush(5, 6, 2)).unwrap();
    let rewrite = |base, inputs: &[u64]| PublishRecord::fixture(&Publication {
        table_oid: oid(&table()), base: Lsn(base), inputs: inputs.iter().map(|&seq| output(seq).name).collect(),
        tail: None, outputs: vec![output(3)],
        absorbs_erase: None, horizon: Some(Timestamp(17)),
    }, vec![l0(3)]).unwrap().certify_pruning().unwrap();
    assert_eq!(before.pruned_through(&table()), None);
    assert_eq!(before.step(Version(8), &CatalogEvent::Publish(rewrite(6, &[1]))).unwrap_err(),
        CatalogRefusal::from(Decision::HorizonInputMissing(output(2).name)));

    let later = before.step(Version(8), &flush(6, 7, 4)).unwrap();
    assert_eq!(later.decide(Version(9), &rewrite(7, &[1, 2])),
        BoundedCatalogDecision::Table(Decision::HorizonInputMissing(output(4).name)),
        "a file flushed after the job was planned is one its rewrite did not read");

    let after = before.step(Version(8), &CatalogEvent::Publish(rewrite(7, &[1, 2]))).unwrap();
    let root = written(&after, &empty, &store).await;
    let installed = BoundedCatalog::install(root, store, names, PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead).await.unwrap();
    assert_eq!(installed.pruned_through(&table()), Some(Timestamp(17)));
    assert_eq!(installed.reincarnate(SpaceId([4; 32]), Version(8)).unwrap().pruned_through(&table()), None);
}

#[test]
fn publish_effects_match_the_lean_catalog_fixture() {
    let fixture = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../../../verification/rtdb/RTDB/Repr/fixtures/catalog.tsv"));
    assert!(!fixture.is_empty());
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)));
    let mut catalog = empty.clone();
    let mut current_seed = None;
    for line in fixture.lines() {
        let fields: Vec<_> = line.split('\t').collect();
        let [seed, position, outcome, expected_live, expected_removed, flushed, _, _]: [&str; 8] = fields.try_into().unwrap();
        let seed = seed.parse().unwrap();
        let position = position.parse().unwrap();
        if current_seed != Some(seed) {
            catalog = empty.clone();
            current_seed = Some(seed);
        }
        // The model raises a floor of the table, drops markers below it and retires the table. Nothing here does so.
        if position == 12 || position > 13 { continue; }
        let decision = catalog.step(Version(position), &catalog_fixture_event(seed, position));
        assert_eq!(decision.is_ok(), outcome == "applied", "seed {seed}, position {position}");
        if let Ok(next) = decision { catalog = next; }
        let view = catalog.tables.table_cat(&table(), &catalog.store, &catalog.cache).unwrap();
        let live = view.live().map(|file| file.object.name.seq.to_string()).collect::<Vec<_>>().join(",");
        let removed = view.life().filter_map(|(name, life)| life.removed.map(|cut| format!("{}@{}", name.seq, cut.0)))
            .collect::<Vec<_>>().join(",");
        assert_eq!([live.as_str(), removed.as_str(), &view.flushed.0.to_string()],
            [expected_live, expected_removed, flushed], "seed {seed}, position {position}");
    }
}

#[test]
fn publish_requires_an_erase_at_its_ordered_catalog_position() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let catalog = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)))
        .step(Version(2), &flush(0, 1, 100)).unwrap();
    let erase = |at| {
        rtdb_catalog::Taint::erased(at, rtdb_value::timestamp::Timestamp(0), vec![(table(), rtdb_storage_encoding::id::Iid([0; 16]), 0)]).0.remove(0)
    };
    let erased = catalog.step(Version(5), &erase(Version(5))).unwrap();
    let digest = erased.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap();
    for (admitted, claimed) in [(Version(4), Version(4)), (Version(6), Version(4)), (Version(6), Version(7))] {
        assert_eq!(erased.step(admitted, &erase(claimed)).unwrap_err().0,
            BoundedCatalogDecision::Table(Decision::InvalidErasurePosition { erase: claimed, applying: admitted, catalog: Version(5) }));
    }
    assert_eq!(erased.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), digest);
    assert_eq!(erased.last_erase(&table()), Some(Version(5)));
    let replayed = erased.step(Version(5), &erase(Version(5))).unwrap();
    assert_eq!(replayed.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), digest);
}

/// A rebuilt catalog holds no file the erase tainted, and still records the erase.
#[tokio::test]
async fn a_rebuilt_catalog_keeps_the_latest_erase_of_a_table_with_or_without_a_file() {
    let fresh = || {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        (store, empty)
    };
    let erase = rtdb_catalog::Taint::erased(Version(5), rtdb_value::timestamp::Timestamp(0), vec![(table(), rtdb_storage_encoding::id::Iid([0; 16]), 0)]).0.remove(0);
    let source = |empty: &BoundedCatalog| empty.step(Version(2), &flush(0, 1, 100)).unwrap().step(Version(5), &erase).unwrap();

    // Both catalogs name their pages alike, so each has a store of its own.
    for (event, files) in [(flush(0, 4, 101), 1), (CatalogEvent::Advance, 0)] {
        let (store, empty) = fresh();
        let rebuilt = empty.step(Version(5), &event).unwrap();
        assert_eq!(rebuilt.last_erase(&table()), None);
        let kept = rebuilt.with_erases_of(&source(&empty)).unwrap();
        let root = written(&kept, &empty, &store).await;
        let opened = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead).await.unwrap();
        assert_eq!(opened.last_erase(&table()), Some(Version(5)));
        let tries = opened.tries(&table()).await.unwrap();
        assert_eq!((tries.files().len(), tries.files().iter().any(|file| file.tainted)), (files, false));
    }

    let (_, empty) = fresh();
    let below = empty.step(Version(4), &CatalogEvent::Advance).unwrap();
    assert_eq!(below.with_erases_of(&source(&empty)).unwrap_err().code, crate::errors::REBUILT_BEFORE_ERASE);
}

#[tokio::test]
async fn publish_view_taints_a_resident_file_at_the_erase_cut_before_new_pages() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), Arc::clone(&cache));
    let resident = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
    let root = written(&resident, &empty, &store).await;
    let cached = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), cache, &crate::BaseHead).await.unwrap();
    assert_eq!(cached.tries(&table()).await.unwrap().files().iter().map(|file| file.tainted).collect::<Vec<_>>(), [false]);

    let event = rtdb_catalog::Taint::erased(Version(3), rtdb_value::timestamp::Timestamp(0), vec![(table(), rtdb_storage_encoding::id::Iid([0; 16]), 0)]).0.remove(0);
    for before in [resident, cached] {
        let erased = before.step(Version(3), &event).unwrap();
        assert_eq!(before.tries(&table()).await.unwrap().files().iter().map(|file| file.tainted).collect::<Vec<_>>(), [false]);
        assert_eq!(erased.resident_tries(&table()).unwrap().files().iter().map(|file| file.tainted).collect::<Vec<_>>(), [true]);
        assert_eq!(erased.tries(&table()).await.unwrap().files().iter().map(|file| file.tainted).collect::<Vec<_>>(), [true]);
    }
}

#[tokio::test]
async fn a_table_whose_top_page_miscounts_its_leaves_does_not_load() -> Result<()> {
    let store = rtdb_unit_store::memory::writer();
    let names = rtdb_keys::memory::object_name_key();
    let empty = BoundedCatalog::empty(database_id(), registry(), Arc::clone(&store), names.clone(), PageCache::new(MemoryBudget::new(0)));
    let catalog = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
    let written = catalog.write_delta(&empty, Lsn(2))?;
    let edits: [(u64, fn(&mut tables::TopTable)); 3] = [(3, |_| {}), (4, |table| table.l0 += 1), (5, |table| table.retiring += 1)];
    let shared = PageCache::new(MemoryBudget::new(1 << 20));
    for (at, edit) in edits {
        let mut delta = written.clone();
        let (name, bytes) = delta.pages.last_mut().unwrap();
        let mut top = decode_top(bytes)?;
        edit(&mut top.tables[0]);
        *bytes = encode_top(&top)?;
        *name = root_name(database_id(), Lsn(at));
        delta.top = sha256(bytes);
        let root = ObjectRef { name: *name, digest: delta.top };
        for (key, bytes) in delta.objects()? { put_unit(&store, &key, bytes).await; }
        let reopened = BoundedCatalog::install(root, Arc::clone(&store), names.clone(), Arc::clone(&shared), &crate::BaseHead).await?;
        let loaded = reopened.tries(&table()).await;
        if at == 3 {
            assert_eq!(loaded?.files().len(), 1);
        } else {
            assert_eq!(loaded.err().unwrap().code, crate::errors::CORRUPT_PAGE);
        }
    }
    Ok(())
}

#[test]
fn cached_pages_are_charged_to_the_budget_and_a_full_budget_evicts_instead_of_refusing() {
    let budget = MemoryBudget::new(10);
    let cache = PageCache::new(budget.scope_with_limit(8));
    let page = |seq| {
        let page = output(seq);
        read::CacheKey::new(PageRef { name: page.name, digest: page.digest }, [0; 32], &crate::BaseHead)
    };
    let body = || Arc::new(TableBody { objects: OrdMap::new(), counts: Default::default(), cat: TableCat::default(), leaves: OrdMap::new() });
    cache.insert_table(page(1), &body(), 4);
    assert_eq!((cache.retained_bytes(), budget.used_bytes()), (4, 4), "the cache's bytes are the budget's");

    let _other = budget.reserve(4).unwrap();
    cache.insert_table(page(2), &body(), 4);
    assert_eq!((cache.retained_bytes(), budget.used_bytes()), (4, 8), "the cache evicted to fit beside the other reservation");
    assert!(cache.table(&page(1)).is_none());
    assert!(cache.table(&page(2)).is_some());

    let _rest = budget.reserve(2).unwrap();
    cache.insert_table(page(3), &body(), 5);
    assert_eq!((cache.retained_bytes(), budget.used_bytes()), (0, 6), "a page that cannot fit even after eviction stays uncached");
}

/// Use does not keep a page: one that is read all the time still leaves at the second turn after it was decoded.
#[test]
fn a_cached_page_leaves_at_its_age_however_often_it_is_used() {
    let budget = MemoryBudget::new(64);
    let cache = PageCache::new(Arc::clone(&budget));
    let output = output(1);
    let key = read::CacheKey::new(PageRef { name: output.name, digest: output.digest }, [0; 32], &crate::BaseHead);
    let insert = || cache.insert_table(
        key, &Arc::new(TableBody { objects: OrdMap::new(), counts: Default::default(), cat: TableCat::default(), leaves: OrdMap::new() }), 4,
    );
    insert();
    cache.turn_over();
    assert!(cache.table(&key).is_some());
    cache.turn_over();
    assert!(cache.table(&key).is_none());
    assert_eq!((cache.retained_bytes(), budget.used_bytes()), (0, 0));
    insert();
    assert!(cache.table(&key).is_some(), "a page read again starts a new age");
}

/// Readers that overlap do not hand an old page on: a table that one of them holds is read again at its age.
#[test]
fn a_held_table_is_not_given_out_after_its_age() {
    let cache = PageCache::new(MemoryBudget::new(64));
    let output = output(1);
    let key = read::CacheKey::new(PageRef { name: output.name, digest: output.digest }, [0; 32], &crate::BaseHead);
    let held = Arc::new(TableBody { objects: OrdMap::new(), counts: Default::default(), cat: TableCat::default(), leaves: OrdMap::new() });
    cache.insert_table(key, &held, 4);
    cache.turn_over();
    assert!(cache.table(&key).is_some());
    cache.turn_over();
    assert!(cache.table(&key).is_none(), "the reader keeps its table, and no other reader gets it");
    assert_eq!(Arc::strong_count(&held), 1);
}

#[test]
fn page_cache_entries_are_scoped_to_the_lineage_and_page_reference() {
    let cache = PageCache::new(MemoryBudget::new(1));
    let table_page = output(7);
    let page = PageRef { name: table_page.name, digest: table_page.digest };
    let original = read::CacheKey::new(page, [1; 32], &crate::BaseHead);
    let other_lineage = read::CacheKey::new(page, [2; 32], &crate::BaseHead);
    let other_digest = read::CacheKey::new(PageRef { digest: [9; 32], ..page }, [1; 32], &crate::BaseHead);
    let make_body = || Arc::new(TableBody { objects: OrdMap::new(), counts: Default::default(), cat: TableCat::default(), leaves: OrdMap::new() });
    let body = make_body();
    cache.insert_table(original, &body, 1);

    assert!(Arc::ptr_eq(&cache.table(&original).unwrap(), &body));
    assert!(cache.table(&other_lineage).is_none());
    assert!(cache.table(&other_digest).is_none());

    let replacement = make_body();
    cache.insert_table(other_lineage, &replacement, 1);
    assert!(Arc::ptr_eq(&cache.table(&original).unwrap(), &body));
    assert!(Arc::ptr_eq(&cache.table(&other_lineage).unwrap(), &replacement));
    assert!(cache.table(&other_digest).is_none());
}

#[test]
fn a_prepared_publication_can_borrow_only_the_current_checkpoint_page() {
    let store = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store, rtdb_keys::memory::object_name_key(),
        PageCache::new(MemoryBudget::new(0)));
    let worker = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
    let event = flush(1, 3, 101);
    let checkpoint = worker.step(Version(4), &event).unwrap();
    let mut current = checkpoint.clone();
    current.release_stored_bodies();
    let CatalogEvent::Publish(record) = event else { unreachable!() };
    let mut pages = worker.publication_pages(&record);
    assert!(current.publication_resident(&record, &pages).is_none());
    pages.hold_replacement(&checkpoint);
    let resident = current.publication_resident(&record, &pages).unwrap();
    assert_eq!(resident.flushed(&table()), Some(Version(3)));
    assert_eq!(resident.decide(Version(5), &record), BoundedCatalogDecision::Table(Decision::AlreadyApplied));
    assert!(!current.is_resident(&table()));
}

#[tokio::test]
async fn retry_after_two_replacements_depends_on_retained_lifetimes() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let names = rtdb_keys::memory::object_name_key();
    let cold = || PageCache::new(MemoryBudget::new(0));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), cold());
    let replace = |base, input, out| CatalogEvent::Publish(PublishRecord::fixture(&Publication {
        table_oid: oid(&table()), base: Lsn(base), inputs: vec![output(input).name], tail: None,
        outputs: vec![output(out)], absorbs_erase: None, horizon: None,
    }, vec![l0(out)]).unwrap());
    let first = replace(2, 100, 101);
    let initial = empty.step(Version(2), &flush(0, 1, 100)).unwrap().step(Version(3), &first).unwrap();
    let root = written(&initial, &empty, &store).await;
    let opened = BoundedCatalog::install(root, store.clone(), names.clone(), cold(), &crate::BaseHead).await.unwrap();
    let next = opened.step_loaded(Version(4), &replace(3, 101, 102), &NeverReadsSketches).await.unwrap().unwrap();
    let root = written(&next, &opened, &store).await;
    let retained = BoundedCatalog::install(root, store.clone(), names.clone(), cold(), &crate::BaseHead).await.unwrap();
    let input = output(100).name;
    let prior = retained.loaded_cat(&table()).await.unwrap();
    assert_eq!(prior.life_of(&input).unwrap().removed, Some(Version(3)));
    assert_eq!(prior.life_of(&output(101).name).unwrap().removed, Some(Version(4)));
    let removed = retained.step_loaded(Version(5), &CatalogEvent::Removed { table_oid: oid(&table()), names: vec![input] }, &NeverReadsSketches)
        .await.unwrap().unwrap();
    let root = written(&removed, &retained, &store).await;
    let released = BoundedCatalog::install(root, store, names, cold(), &crate::BaseHead).await.unwrap();
    let after = released.loaded_cat(&table()).await.unwrap();
    assert!(after.life_of(&input).is_none());
    assert_eq!((prior.forgotten, after.forgotten), (Version(0), Version(3)), "the root carries what the table forgot");
    assert_eq!(prior.live().map(|file| file.object).collect::<Vec<_>>(), [output(102)]);
    assert_eq!(after.live().map(|file| file.object).collect::<Vec<_>>(), [output(102)]);
    for (catalog, expected) in [(&retained, Decision::AlreadyApplied), (&released, Decision::InputNotLive(input))] {
        let refusal = catalog.step_loaded(Version(6), &first, &NeverReadsSketches).await.unwrap().unwrap_err();
        assert_eq!(refusal, CatalogRefusal::from(expected));
    }
}

#[tokio::test]
async fn a_charged_install_does_not_read_table_or_leaf_objects() -> Result<()> {
    for retire_table in [true, false] {
        let media = rtdb_unit_store::memory::MemoryUnits::new();
        let store = Arc::clone(media.writer());
        let names = rtdb_keys::memory::object_name_key();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), PageCache::new(MemoryBudget::new(0)));
        let published = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
        let root = written(&published, &empty, &store).await;
        let slot = published.tables.get(&table()).unwrap();
        let missing = if retire_table { slot.page } else { *slot.body.as_ref().unwrap().leaves.values().next().unwrap() };
        media.retire(&published.store.key(missing)?).await.unwrap();

        let node = MemoryBudget::new(16 << 20);
        let opened = BoundedCatalog::install_charged(root, store, names, PageCache::new(MemoryBudget::new(1 << 20)),
            &crate::BaseHead, HeadMemory::new(uuid::Uuid::from_u128(1), Arc::clone(&node))).await?;
        assert_eq!(opened.l0_count(&table()), 1);
        assert!(!opened.is_resident(&table()));
        assert!(opened.tries(&table()).await.is_err());
        drop(opened);
        assert_eq!(node.used_bytes(), 0);
    }
    Ok(())
}

#[tokio::test]
async fn cold_catalog_opens_use_sealed_checkpoint_pages_and_recover_from_torn_hits() {
    use rtdb_unit_store::nvme_cache::{MemoryDisk, NvmeCache, NvmeFault};
    let disk = Arc::new(MemoryDisk::default());
    let cache = NvmeCache::simulated(4 << 20, disk.clone());
    let units = rtdb_unit_store::memory::units().with_nvme_cache(cache.clone(), rtdb_unit_contract::key::ObjectKey::new("domain/catalog").unwrap());
    let store = rtdb_unit_store::memory::publisher(&units, rtdb_unit_store::memory::WRITER_LINEAGE);
    let names = rtdb_keys::memory::object_name_key();
    let cold = || PageCache::new(MemoryBudget::new(1 << 20));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), cold());
    let published = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
    let root = written(&published, &empty, &store).await;
    for fault in [NvmeFault::Healthy, NvmeFault::Torn] {
        disk.inject(fault);
        let before = cache.counters().hits();
        let opened = BoundedCatalog::install(root, store.clone(), names.clone(), cold(), &crate::BaseHead).await.unwrap();
        assert_eq!(opened.tries(&table()).await.unwrap().files().len(), 1);
        if fault == NvmeFault::Healthy { assert!(cache.counters().hits() > before); }
        else { assert!(cache.counters().checksum_mismatches() > 0); }
    }
}

#[tokio::test]
async fn published_table_bodies_reload_through_the_shared_page_cache() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let names = rtdb_keys::memory::object_name_key();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), Arc::clone(&cache));
    let mut published = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
    let root = written(&published, &empty, &store).await;
    assert!(published.is_resident(&table()));

    published.release_stored_bodies();
    assert_eq!(published.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), root.digest);
    assert!(!published.is_resident(&table()));
    let installed = BoundedCatalog::install(root, store, names, cache, &crate::BaseHead).await.unwrap();
    let loaded = installed.load_resident(&table()).await.unwrap().unwrap();
    let same = published.load_resident(&table()).await.unwrap().unwrap();
    assert!(Arc::ptr_eq(&loaded, &same));
}

#[tokio::test]
async fn opening_and_reading_the_tail_do_not_fetch_the_first_sample() -> Result<()> {
    use crate::history::InstantSeriesDelta;
    use rtdb_schema::instant::Sample;
    use rtdb_read::{
        filter::{Predicate, ValidSelect},
        query::{Query, SeriesDirection, Shape},
        read::series::Purpose,
    };
    use rtdb_budget::workspace::Workspace;
    use rtdb_series::{
        instant::{Edit, Op},
        series_buckets::SeriesMeasure,
        series_query::{encode_fields_with_attachment, Input, Operator, Reduction},
    };
    use rtdb_schema::model::{TableName, ValidTime};
    use rtdb_budget::admission::Admission;
    use {rtdb_storage_encoding::coord::{Cut, TimedCut}, rtdb_domain::scope::RowAccess};

    let media = rtdb_unit_store::memory::MemoryUnits::new();
    let store = Arc::clone(media.writer());
    let inventory = crate::catalog::roots::base_inventory();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(),
        PageCache::new(MemoryBudget::new(4 << 20)));
    let name = TableName::new("app", "docs").unwrap();
    let put = |at_micros, value| Edit {
        table: name.clone(), place: vec![1], series_id: vec![2], key_payload: vec![3], label: vec![4],
        op: Op::Put(Sample {
            at_micros, value, label: vec![4], units: [vec![5; 8]].into(),
            accepted_micros: None, expires_micros: None, expires_after_micros: None,
        }),
    };
    let head = DbHead::genesis([1; 16]);
    let first_value = encode_fields_with_attachment(&BTreeMap::new(), &vec![7; 300_000 - 8])?;
    let admission = head.admitted_schemas().lazy_admissions_for(&inventory, |name| {
        name == InstantSeriesDelta::NAME || name == crate::history::InstantSeriesManifest::NAME
    })?.unwrap();
    let head = head.admit_schemas(admission, &inventory)?
        .advance(TimedCut { basis: Cut::new([1; 16], 1), system_time: Timestamp(1) })?
        .apply_instant_series_delta(&InstantSeriesDelta {
            version: Version(1), registrations: vec![name.table_ref()],
            edits: vec![put(-10, first_value.clone()), put(9, vec![8; 100])],
        })?;
    let image = empty.step(Version(1), &CatalogEvent::Advance).unwrap()
        .with_head_image_with(&head, &crate::BaseHead, &inventory)?;
    let delta = image.write_delta(&empty, Lsn(1))?;
    let edges = delta.life_edges()?;
    let pages = image.root.series.pages().collect::<Vec<_>>();
    assert_eq!(pages.len(), 3);
    let top = decode_top(&delta.pages.last().unwrap().1)?;
    let parent = top.series.unwrap();
    assert!(edges[&delta.root().unwrap().name].contains(&parent.edge()));
    for page in &pages {
        assert!(!edges[&delta.root().unwrap().name].contains(&page.edge()));
        assert!(edges.values().any(|children| children.contains(&page.edge())));
    }
    let shifted = image.with_shifted_fresh_pages(0, 7).await?;
    let moved = shifted.write_delta(&empty, Lsn(1))?.life_edges()?;
    for page in shifted.root.series.pages() {
        assert!(moved.values().any(|children| children.contains(&page.edge())));
    }
    let root = written(&image, &empty, &store).await;
    let reopened = installed(root, &store).await;
    let charged = |budget| reopened.charged_to(HeadMemory::new(uuid::Uuid::from_u128(1), budget));
    let small = MemoryBudget::new(first_value.len());
    let mut refused = charged(small.clone());
    assert!(refused.prepare_series_delta(&empty).await.is_err());
    assert!(refused.reincarnate(SpaceId([7; 32]), Version(1))?.localize_fork_pages().await.is_err());
    assert_eq!(small.used_bytes(), 0);

    let budget = MemoryBudget::new(4 << 20);
    let mut rewritten = charged(budget.clone());
    rewritten.prepare_series_delta(&empty).await?;
    let retained = budget.used_bytes();
    assert!(retained > first_value.len() + 100);
    let copy = rewritten.write_delta(&empty, Lsn(1))?;
    assert_eq!(copy.objects()?, delta.objects()?);
    drop(rewritten);
    assert_eq!(budget.used_bytes(), retained);
    drop(copy);
    assert_eq!(budget.used_bytes(), 0);
    let loaded = installed(root, &store).await.head_image_with(&crate::BaseHead, &inventory)?.unwrap();
    let (unchanged, carried) = loaded.instant_series().checkpoint_values(Version(2), &Default::default())?;
    assert!(carried.values().all(|change| change.payload.is_none()));
    let block = &loaded.instant_series().series.values().next().unwrap().blocks()[0];
    assert!(Arc::ptr_eq(&block.bytes, &unchanged.series.values().next().unwrap().blocks()[0].bytes));
    let mut feed = loaded.instant_series().events[&Version(1)][&0].clone();
    let Op::Put(row) = &mut feed.op else { panic!() };
    loaded.instant_series().materialize(Version(1), row, |bytes| {
        assert_eq!(bytes, 600_000 + (256 << 10));
        Ok(())
    }).await?;
    assert_eq!(row.value, first_value);
    let fold = Query {
        predicate: Predicate { table: name.clone(), partition_in: [vec![1]].into(), partition_prefixes: Default::default(),
            valid: ValidSelect::Overlaps(ValidTime { from: -10, to: Some(0) }), filter: None },
        shape: Shape::InstantSeries {
            reduction: Some(Reduction {
                input: Input::Fields,
                operator: Operator::Buckets { edges: vec![-10, 0], span: 1, measures: vec![SeriesMeasure::Count] },
                max_frame_span: None, max_records: Some(1), max_samples: Some(1), max_bytes: Some(300_000),
            }),
            direction: SeriesDirection::Ascending, ids: [vec![2]].into(), prefix: None, limit: 0, after: None,
        },
        staged: Default::default(), section_after: None,
    };
    let expected = head.instant_series().select_samples(&fold, Version(1), Timestamp(1), RowAccess::All, None,
        |_| false, &mut Workspace::unlimited(), Purpose::Record)?;
    let actual = loaded.instant_series().read_samples(&fold, Version(1), Timestamp(1), RowAccess::All, None,
        |_| false, &mut Workspace::new(288 << 10), Purpose::Record).await?;
    assert_eq!(actual, expected);
    let replacement = InstantSeriesDelta {
        version: Version(2), registrations: vec![],
        edits: vec![put(-1, vec![1; 40]), put(9, vec![2; 40])],
    };
    let mut expire = put(12, vec![3; 40]);
    let Op::Put(row) = &mut expire.op else { panic!() };
    row.expires_micros = Some(8);
    let span = InstantSeriesDelta {
        version: Version(3), registrations: vec![],
        edits: vec![
            Edit { op: Op::Span { from: -10, to: Some(0) }, ..put(0, vec![]) },
            Edit { op: Op::Point(9), ..put(9, vec![]) }, expire,
        ],
    };
    let evolve = |base: &DbHead| -> Result<_> {
        let mut series = base.instant_series().clone();
        series.apply_delta(&replacement)?;
        series.apply_delta(&span)?;
        series.compact_through(Version(2))?;
        Ok(series)
    };
    let (projected, _) = head.instant_series().checkpoint_values(Version(1), &Default::default())?;
    let mut live = head.instant_series().clone();
    live.apply_delta(&replacement)?;
    let (again, _) = live.checkpoint_values(Version(2), &projected)?;
    let (fresh, _) = live.checkpoint_values(Version(2), &Default::default())?;
    assert_eq!(again.encode_standalone()?, fresh.encode_standalone()?);
    assert!(Arc::ptr_eq(&projected.series.values().next().unwrap().blocks()[0].bytes,
        &again.series.values().next().unwrap().blocks()[0].bytes));
    let raw = evolve(&head)?;
    let mixed = evolve(&loaded)?;
    assert_eq!(raw.checkpoint_values(Version(3), &Default::default())?.0.encode_standalone()?,
        mixed.checkpoint_values(Version(3), &Default::default())?.0.encode_standalone()?);
    let suffix = pages.iter().find(|page| page.digest == sha256(&first_value[SeriesPages::WIDTH..])).unwrap();
    media.retire(&image.store.key(*suffix)?).await.unwrap();
    let mut scratch = Workspace::unlimited();
    assert!(loaded.instant_series().read_samples(&fold, Version(1), Timestamp(1), RowAccess::All, None,
        |_| false, &mut scratch, Purpose::Record).await.is_err());
    assert_eq!(scratch.charged(), 0);
    let first = pages.iter().find(|page| page.digest == sha256(&first_value[..SeriesPages::WIDTH])).unwrap();
    media.retire(&image.store.key(*first)?).await.unwrap();
    let reopened = installed(root, &store).await;
    let cold = reopened.head_image_with(&crate::BaseHead, &inventory)?.unwrap();
    assert!(cold.instant_series().encode_standalone()?.len() < 16_384);
    let query = |direction| Query {
        predicate: Predicate { table: name.clone(), partition_in: [vec![1]].into(), partition_prefixes: Default::default(),
            valid: ValidSelect::All, filter: None },
        shape: Shape::InstantSeries { reduction: None, direction, ids: [vec![2]].into(), prefix: None, limit: 1, after: None },
        staged: Default::default(), section_after: None,
    };
    for (version, live_at) in [(2, 7), (3, 7), (3, 8)] {
        let mut q = query(SeriesDirection::Descending);
        q.predicate = q.predicate.and(rtdb_read::filter::Filter::live_at(live_at));
        let expected = raw.select_samples(&q, Version(version), Timestamp(3), RowAccess::All, None,
            |_| false, &mut Workspace::unlimited(), Purpose::Record)?;
        let actual = mixed.read_samples(&q, Version(version), Timestamp(3), RowAccess::All, None,
            |_| false, &mut Workspace::unlimited(), Purpose::Record).await?;
        assert_eq!(actual, expected);
    }
    let tail = query(SeriesDirection::Descending);
    let expected = head.instant_series().select_samples(&tail, Version(1), Timestamp(1), RowAccess::All, None,
        |_| false, &mut Workspace::unlimited(), Purpose::Record)?;
    let actual = cold.instant_series().read_samples(&tail, Version(1), Timestamp(1), RowAccess::All, None,
        |_| false, &mut Workspace::unlimited(), Purpose::Record).await?;
    assert_eq!(actual, expected);
    let replay = cold.instant_series().select_samples(&tail, Version(1), Timestamp(1), RowAccess::All, None,
        |_| false, &mut Workspace::unlimited(), Purpose::Replay)?;
    assert_eq!(replay.digest, actual.digest);
    let mut budget = Workspace::unlimited();
    assert!(cold.instant_series().read_samples(&query(SeriesDirection::Ascending), Version(1), Timestamp(1),
        RowAccess::All, None, |_| false, &mut budget, Purpose::Page).await.is_err());
    assert_eq!(budget.charged(), 0);
    assert!(budget.peak() >= 600_000 + (256 << 10));
    Ok(())
}

#[tokio::test]
async fn schema_slices_survive_page_reassignment_and_reopen_and_each_is_required() -> Result<()> {
    let media = rtdb_unit_store::memory::MemoryUnits::new();
    let store = Arc::clone(media.writer());
    let schema = TableCatalog::default().with_entries_for(
        (0..4096).map(|id| TableRef::new("public", format!("a_table_with_a_name_visible_only_in_the_schema_{id}"))),
    )?;
    let empty = BoundedCatalog::empty(database_id(), schema, store.clone(), rtdb_keys::memory::object_name_key(),
        PageCache::new(MemoryBudget::new(4 << 20)));
    let catalog = empty.step(Version(1), &CatalogEvent::Advance).unwrap();
    let moved = catalog.with_shifted_fresh_pages(empty.next_page(), 7).await?;
    let pages = &moved.root.schema_page.pages;
    assert!(pages.len() >= 2);
    assert_eq!(pages.len(), catalog.root.schema_page.pages.len());
    let delta = moved.write_delta(&empty, Lsn(1))?;
    let edges = delta.life_edges()?;
    for (slot, (new, old)) in pages.iter().zip(catalog.root.schema_page.pages.iter()).enumerate() {
        assert_eq!(new.name.seq, old.name.seq + 7);
        assert_eq!(new.digest, old.digest);
        assert!(edges[&delta.root().unwrap().name].contains(&new.edge()));
        let (_, bytes) = delta.pages.iter().find(|(name, _)| *name == new.name).unwrap();
        root::require_schema_extent(slot, pages.len(), bytes.len())?;
    }
    let root = written(&moved, &empty, &store).await;
    let reopened = installed(root, &store).await;
    assert_eq!(reopened.root.schema_page.pages, moved.root.schema_page.pages);
    assert_eq!(reopened.top_digest(Lsn(1))?, root.digest);
    let unchanged = reopened.step(Version(2), &CatalogEvent::Advance).unwrap();
    assert_eq!(unchanged.write_delta(&reopened, Lsn(2))?.pages.len(), 1);
    media.retire(&moved.store.key(pages[1])?).await.unwrap();
    assert!(BoundedCatalog::install(root, store, rtdb_keys::memory::object_name_key(),
        PageCache::new(MemoryBudget::new(4 << 20)), &crate::BaseHead).await.is_err());
    Ok(())
}

#[test]
fn schema_slices_have_exact_extents_and_the_old_top_format_is_refused() {
    refuses_retired_page_format(38);
    refuses_retired_page_format(34);
    refuses_retired_page_format(33);
    let width = root::SCHEMA_WIDTH;
    for (slot, count, bytes) in [(0, 1, 0), (0, 2, width - 1), (1, 2, width + 1), (2, 2, 1)] {
        assert_eq!(root::require_schema_extent(slot, count, bytes).unwrap_err().code, crate::errors::CORRUPT_PAGE);
    }
    assert!(root::require_schema_extent(1, 2, 1).is_ok());
    assert!(root::require_schema_extent(1, 2, width).is_ok());
    assert!(root::require_schema_extent(usize::MAX, usize::MAX, width).is_err());
    assert!(root::require_schema_extent(usize::MAX - 1, usize::MAX, 1).is_ok());
    assert_eq!(root_step::schema_image_size(2, width, 1, 2 * width), None);
    assert_eq!(root_step::schema_image_size(2, width, 1, 2 * width + 1), Some(2 * width + 1));
    assert_eq!(root_step::schema_image_size(usize::MAX, width, 1, usize::MAX), None);
    assert_eq!(root_step::schema_image_size(usize::MAX / width, width, width, usize::MAX), None);
}

#[tokio::test]
async fn repeated_checkpoint_opens_share_the_upper_image_in_the_page_cache() {
    let media = rtdb_unit_store::memory::MemoryUnits::new();
    let store = Arc::clone(media.writer());
    let names = rtdb_keys::memory::object_name_key();
    let budget = MemoryBudget::new(1 << 20);
    let cache = PageCache::new(Arc::clone(&budget));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), Arc::clone(&cache));
    let published = empty.step(Version(2), &flush(0, 1, 100)).unwrap().with_head_image_with(&DbHead::genesis([1; 16]), &crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap();
    let root = written(&published, &empty, &store).await;
    let first = BoundedCatalog::install(root, store.clone(), names.clone(), Arc::clone(&cache), &crate::BaseHead).await.unwrap();
    let opened_again = BoundedCatalog::install(root, store.clone(), names.clone(), Arc::clone(&cache), &crate::BaseHead).await.unwrap();
    assert!(Arc::ptr_eq(&first.schema, &opened_again.schema));
    assert!(Arc::ptr_eq(&first.root.head.pages, &opened_again.root.head.pages));
    assert_eq!(opened_again.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), root.digest);
    assert!(!opened_again.is_resident(&table()));
    assert!(cache.retained_bytes() > 0);
    assert_eq!(cache.retained_bytes(), budget.used_bytes());

    let wrong_lineage = ObjectNameKey::derive(&[2; 32]).unwrap();
    assert!(BoundedCatalog::install(root, store.clone(), wrong_lineage, Arc::clone(&cache), &crate::BaseHead).await.is_err());

    let schema = first.root.schema_page.pages[0];
    media.retire(&first.store.key(schema).unwrap()).await.unwrap();
    assert!(BoundedCatalog::install(root, store, names, Arc::clone(&cache), &crate::BaseHead).await.is_err());
    assert_eq!(cache.retained_bytes(), 0);
}

#[tokio::test]
async fn catalog_delta_life_edges_follow_each_captured_roots_live_descriptors() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let publish = |sequence: u64, base: Lsn, tail, inputs| {
        let mut file = l0(sequence);
        let metadata = output(sequence + 1_000);
        file.metadata = Some(publication::PhysicalObject { sealed: None,
            name: Some(metadata.name.into()),
            sha256: Some(metadata.digest.to_vec()),
            length: Some(32),
            version: None,
        });
        let publication = Publication {
            table_oid: oid(&table()), base, inputs, tail, outputs: vec![output(sequence)],
            absorbs_erase: None, horizon: None,
        };
        CatalogEvent::Publish(rtdb_catalog::PublishRecord::fixture(&publication, vec![file]).unwrap())
    };
    let first = empty.step(Version(2), &publish(100, Lsn(1), Some((Version(0), Version(1))), vec![])).unwrap();
    let replaced = first.step(Version(3), &publish(101, Lsn(2), None, vec![output(100).name])).unwrap();
    for (delta, sequence) in [
        (first.write_delta(&empty, Lsn(1)).unwrap(), 100),
        (replaced.write_delta(&first, Lsn(2)).unwrap(), 101),
    ] {
        let root = delta.root().unwrap();
        let graph = delta.life_edges().unwrap();
        let table = &graph[&root.name][0].name;
        let leaf = &graph[table][0].name;
        assert_eq!(graph[leaf], [
            PageRef { name: output(sequence).name, digest: output(sequence).digest }.edge(),
            PageRef { name: output(sequence + 1_000).name, digest: output(sequence + 1_000).digest }.edge(),
        ]);
    }
}

#[test]
fn register_pages_preserve_the_format_27_vector_and_refuse_changed_extents() -> Result<()> {
    for size in [0, head::INLINE, head::INLINE + 1, head::WIDTH, head::WIDTH + 1, 2 * head::WIDTH] {
        let bytes: Vec<u8> = (0..size).map(|i| i as u8).collect();
        let total = head::count(size);
        assert!(head::page(&bytes, total).is_none());
        if size <= head::INLINE {
            assert_eq!(total, 0);
            continue;
        }
        let mut prefix = Vec::new();
        for (slot, part) in bytes.chunks(head::WIDTH).enumerate() {
            let raw = head::page(&bytes, slot).unwrap();
            assert_eq!(raw.as_slice(), encode(&part.to_vec())?.as_ref());
            assert_eq!(head::decode(&raw, slot, total), Some(part));
            for cut in 0..raw.len() {
                assert!(head::decode(&raw[..cut], slot, total).is_none());
            }
            let mut changed = raw.clone();
            changed[0] ^= 1;
            assert!(head::decode(&changed, slot, total).is_none());
            let mut overlong = raw.clone();
            overlong.push(0);
            assert!(head::decode(&overlong, slot, total).is_none());
            let earlier = prefix.clone();
            assert!(!head::append(&mut prefix, &raw, slot, total, earlier.len() + part.len() - 1));
            assert_eq!(prefix, earlier);
            assert!(head::append(&mut prefix, &raw, slot, total, size));
        }
        assert_eq!(prefix, bytes);
    }
    let small = encode(&vec![1u8; head::INLINE])?;
    assert!(head::decode(&small, 0, 1).is_none());
    let last = encode(&vec![1u8; head::WIDTH - 1])?;
    assert!(head::decode(&last, 0, 2).is_none());
    assert!(!head::append(&mut Vec::new(), &last, 1, 2, usize::MAX));
    Ok(())
}

#[tokio::test]
async fn checkpoint_delta_and_install_refuse_reframing_even_when_the_entry_and_digests_agree() -> Result<()> {
    let store = rtdb_unit_store::memory::writer();
    let names = rtdb_keys::memory::object_name_key();
    let cache = PageCache::new(MemoryBudget::new(0));
    let empty = BoundedCatalog::empty(database_id(), registry(), Arc::clone(&store), names.clone(), Arc::clone(&cache));
    let catalog = empty.with_head_image_with(&DbHead::genesis([1; 16]), &crate::BaseHead, &crate::catalog::roots::base_inventory())?;
    let mut delta = catalog.write_delta(&empty, Lsn(1))?;
    let mut top = decode_top(&delta.pages.last().unwrap().1)?;
    let TopMeta::Paged(children) = &mut top.head else { panic!("expected a paged checkpoint") };
    assert!(children.len() > 1);

    // Move one byte from the first child to the second. Recompute the root
    // and both child references so the only error is the partition.
    let mut moved = None;
    for (slot, child) in children.iter_mut().take(2).enumerate() {
        let (_, raw) = delta.pages.iter_mut().find(|(name, _)| *name == child.name).unwrap();
        let mut body = decode::<Vec<u8>>(raw)?;
        if slot == 0 { moved = body.pop(); } else { body.insert(0, moved.unwrap()); }
        *raw = encode(&body)?;
        child.digest = sha256(raw);
    }
    let raw = encode_top(&top)?;
    delta.top = sha256(&raw);
    delta.pages.last_mut().unwrap().1 = raw;
    assert_eq!(delta.life_edges().unwrap_err().code, crate::errors::CORRUPT_PAGE);
    for (key, bytes) in delta.objects()? { put_unit(&store, &key, bytes).await; }
    let error = BoundedCatalog::install(delta.root().unwrap(), store, names, cache, &crate::BaseHead).await.unwrap_err();
    assert_eq!(error.code, crate::errors::CORRUPT_PAGE);

    for malformed in [TopMeta::Inline(vec![0; head::INLINE + 1]), TopMeta::Paged(Vec::new())] {
        top.head = malformed;
        assert_eq!(decode_top(&encode_top(&top)?).err().unwrap().code, crate::errors::CORRUPT_PAGE);
    }
    Ok(())
}

#[test]
fn the_catalog_walk_schedules_every_publication_edge_with_the_right_role() {
    use super::super::walk::{Task, descend};

    let top = TopDependencies {
        tables: vec![1u8, 2], meta: vec![3, 4], census: Some(5),
        schema: vec![6, 16], series: vec![], stats: Some(7), sketches: vec![8, 9],
    };
    assert_eq!(top.children(), vec![1, 2, 3, 4, 5, 6, 16, 7, 8, 9]);
    let mut full = top.schedule(true);
    for page in [9, 8, 7, 16, 6, 4, 3] {
        assert!(matches!(full.pop(), Some((Task::Page, p)) if p == page));
    }
    assert!(matches!(full.pop(), Some((Task::Census(64), 5))));
    assert!(descend(&mut full, &[(0, 10), (1, 11)], Task::Census(64)));
    assert!(matches!(full.pop(), Some((Task::Census(63), 11))));
    assert!(matches!(full.pop(), Some((Task::Census(63), 10))));
    assert!(matches!(full.pop(), Some((Task::Table, 1))));
    assert!(descend(&mut full, &[(vec![0], 12)], Task::Table));
    assert!(matches!(full.pop(), Some((Task::Page, 12))));
    assert!(matches!(full.pop(), Some((Task::Table, 2))));
    assert!(full.is_empty());

    let index: Vec<_> = top.schedule(false).into_iter().rev().map(|(_, page)| page).collect();
    assert_eq!(index, vec![7, 16, 6, 4, 3, 5, 1, 2]);
}

#[test]
fn the_last_census_key_byte_admits_only_terminal_pages_and_preserves_siblings() {
    use super::super::walk::{Task, descend};

    let mut pending = vec![(Task::Table, 1u8), (Task::Census(64), 2)];
    for left in (1..=64).rev() {
        let (task, page) = pending.pop().unwrap();
        assert!(matches!(task, Task::Census(n) if n == left));
        assert!(descend(&mut pending, &[(0u8, page + 1)], task));
    }
    let (task, page) = pending.pop().unwrap();
    assert!(matches!(task, Task::Census(0)));
    assert_eq!(page, 66);
    assert!(descend::<u8, _>(&mut pending, &[], task));
    assert!(!descend(&mut pending, &[(0u8, page + 1)], task));
    assert!(matches!(pending.as_slice(), [(Task::Table, 1)]));
}

#[tokio::test]
async fn inherited_census_branches_cannot_restart_the_depth_budget() -> Result<()> {
    use futures::TryStreamExt as _;

    let store = rtdb_unit_store::memory::writer();
    let names = rtdb_keys::memory::object_name_key();
    let cache = PageCache::new(MemoryBudget::new(0));
    let empty = BoundedCatalog::empty(database_id(), registry(), Arc::clone(&store), names.clone(), Arc::clone(&cache));
    let mut delta = empty.write_delta(&empty, Lsn(1))?;
    let (root_name, bytes) = delta.pages.pop().unwrap();
    let mut top = decode_top(&bytes)?;

    // Every edge crosses a space and every digest agrees. The child under
    // branch 65 is absent, so the walk must refuse before fetching it.
    let name = |byte| ObjectName { space: SpaceId([byte; 32]).into(), seq: LEAF_PAGE_SEQ };
    let mut child = PageRef { name: name(4), digest: [0; 32] };
    for byte in 5..=69 {
        let bytes = encode_census(&census_pages::CensusPage::Branch(vec![(0, child)]))?;
        child = PageRef { name: name(byte), digest: sha256(&bytes) };
        delta.pages.push((child.name, bytes));
    }
    top.census = Some(child);
    let bytes = encode_top(&top)?;
    delta.top = sha256(&bytes);
    delta.pages.push((root_name, bytes));

    assert_eq!(delta.life_edges().unwrap_err().code, crate::errors::CORRUPT_PAGE);
    for (key, bytes) in delta.objects()? { put_unit(&store, &key, bytes).await; }
    let root = delta.root().unwrap();
    let walk = read::reachable_pages(root, Arc::clone(&store), names.clone(), Arc::clone(&cache), &crate::BaseHead);
    assert_eq!(walk.try_collect::<Vec<_>>().await.unwrap_err().code, crate::errors::CORRUPT_PAGE);
    let error = BoundedCatalog::install(root, store, names, cache, &crate::BaseHead).await.unwrap_err();
    assert_eq!(error.code, crate::errors::CORRUPT_PAGE);
    Ok(())
}

#[test]
fn catalog_delta_life_edges_retain_fold_metadata_pages_across_deltas() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)));
    let catalog = empty.with_head_image_with(&DbHead::genesis([1; 16]), &crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap();
    let first = catalog.write_delta(&empty, Lsn(1)).unwrap();
    let second = catalog.write_delta(&catalog, Lsn(2)).unwrap();
    let first_edges = first.life_edges().unwrap();
    let second_edges = second.life_edges().unwrap();
    let children = &first_edges[&first.root().unwrap().name];
    assert!(!children.is_empty());
    assert_eq!(&second_edges[&second.root().unwrap().name], children);
    assert_eq!(first_edges.len(), 1 + children.len());
    assert_eq!(second_edges.len(), 1);
}

#[test]
fn catalog_delta_life_edges_refuse_a_page_with_a_different_parent_digest() {
    let store = rtdb_unit_store::memory::writer();
    let names = rtdb_keys::memory::object_name_key();
    let empty = BoundedCatalog::empty(database_id(), registry(), store, names, PageCache::new(MemoryBudget::new(0)));
    let catalog = empty.with_head_image_with(&DbHead::genesis([1; 16]), &crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap();
    let delta = catalog.write_delta(&empty, Lsn(1)).unwrap();
    let edges = delta.life_edges().unwrap();
    let root = delta.root().unwrap();
    let child = edges[&root.name][0].name;
    for changed in [root.name, child] {
        let mut delta = delta.clone();
        let (_, bytes) = delta.pages.iter_mut().find(|(name, _)| *name == changed).unwrap();
        *bytes = Bytes::from_static(b"another page");
        assert_eq!(delta.life_edges().unwrap_err().code, crate::errors::CORRUPT_PAGE);
    }
}

#[tokio::test]
async fn catalog_delta_and_install_refuse_valid_top_bytes_in_another_physical_scope() -> Result<()> {
    let store = rtdb_unit_store::memory::writer();
    let names = rtdb_keys::memory::object_name_key();
    let cache = PageCache::new(MemoryBudget::new(0));
    let empty = BoundedCatalog::empty(database_id(), registry(), Arc::clone(&store), names.clone(), Arc::clone(&cache));
    let original = empty.write_delta(&empty, Lsn(1))?;
    let mut other = database_id();
    other.0[31] ^= 1;
    for wrong in [
        root_name(SpaceId([4; 32]), Lsn(1)),
        root_name(other, Lsn(1)),
        ObjectName { space: database_id().into(), seq: 1 },
        ObjectName { space: database_id().into(), seq: TOP_PAGE_SEQ - 1 },
    ] {
        let mut delta = original.clone();
        delta.pages.last_mut().unwrap().0 = wrong;
        let root = delta.root().unwrap();
        assert_eq!(delta.life_edges().unwrap_err().code, crate::errors::CORRUPT_PAGE);
        for (key, bytes) in delta.objects()? {
            store.put_unit(&rtdb_unit_contract::unit_name::UnitName::new(key)?, &FIXED, bytes).await?;
        }
        let error = BoundedCatalog::install(root, Arc::clone(&store), names.clone(), Arc::clone(&cache), &crate::BaseHead).await.unwrap_err();
        assert_eq!(error.code, crate::errors::CORRUPT_PAGE);
    }
    Ok(())
}

#[tokio::test]
async fn a_full_table_forgets_only_the_files_that_a_published_root_covers() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let mut catalog = BoundedCatalog::empty(database_id(), registry(), store, rtdb_keys::memory::object_name_key(),
        PageCache::new(MemoryBudget::new(1 << 20))).step(Version(2), &flush(0, 1, 100)).unwrap();
    for turn in 0..64 {
        assert_eq!(catalog.forgettable(Version(99)).await.unwrap(), [], "a table with few lifetimes costs no record");
        catalog = catalog.step(Version(3 + turn), &CatalogEvent::Publish(PublishRecord::fixture(&Publication {
            table_oid: oid(&table()), base: Lsn(2 + turn), inputs: vec![output(100 + turn).name], tail: None,
            outputs: vec![output(101 + turn)], absorbs_erase: None, horizon: None,
        }, vec![l0(101 + turn)]).unwrap())).unwrap();
    }
    let forgettable = catalog.forgettable(Version(5)).await.unwrap();
    assert_eq!(forgettable, [(oid(&table()), vec![output(100).name, output(101).name, output(102).name])]);
    let (table_oid, names) = forgettable.into_iter().next().unwrap();
    let kept = catalog.step(Version(67), &CatalogEvent::Removed { table_oid, names: names.clone() }).unwrap();
    assert_eq!(kept.names_any_life(table_oid, &names), Ok(false));
    assert_eq!(kept.names_any_life(table_oid, &[output(103).name]), Ok(true));
}
