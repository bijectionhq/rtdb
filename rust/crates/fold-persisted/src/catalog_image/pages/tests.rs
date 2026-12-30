use rtdb_store::ObjectRead;

use rtdb_storage_encoding::page_layout::FIXED;
use {rtdb_budget::memory::MemoryBudget, rtdb_catalog::publish::Publication};

use super::*;
use super::sketch_images::SketchImage;
use crate::history::DbHead;
use rtdb_storage_encoding::ordered_hex::hex_bytes as hex;
use rtdb_storage_encoding::schema::Schema as _;
use rtdb_catalog::TableMeta;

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
    let space = super::database_id(database);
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

fn database_id() -> SpaceId { SpaceId([3; 32]) }
fn table() -> TableRef { TableRef::new("public", "docs") }
/// The registry the database's allocator would hold once transactions had written each table these tests name.
fn registry() -> TableCatalog {
    TableCatalog::default()
        .with_entries_for(
            ["docs", "other", "archive", "still_live", "secret_table", "later"]
                .map(|name| TableRef::new("public", name))
                .into_iter()
                .chain([TableRef::new("app", "docs")]),
        )
        .unwrap()
}
fn oid(table: &TableRef) -> u32 { registry().entry(table).unwrap().oid }
fn output(seq: u64) -> ObjectRef {
    let producer = uuid::Uuid::from_u128(0x11000000_0000_4000_8000_000000000002);
    ObjectRef {
        name: rtdb_storage_encoding::object::PhysicalObjectName { database_id: producer, sequence: seq }.history_name(),
        digest: [seq as u8; 32],
    }
}
fn l0(seq: u64) -> publication::File {
    let metadata = output(seq + 1_000);
    publication::File {
        data: Some(publication::PhysicalObject { sealed: None,
            name: Some(output(seq).name.into()), sha256: Some(output(seq).digest.to_vec()), length: Some(1), version: None,
        }),
        metadata: Some(publication::PhysicalObject { sealed: None,
            name: Some(metadata.name.into()), sha256: Some(metadata.digest.to_vec()), length: Some(32), version: None,
        }),
        trie_key: Some(rtdb_format_keys::table_keys::TrieKey::l0(rtdb_storage_encoding::coord::Version(seq)).unwrap().to_string()),
        ..Default::default()
    }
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

fn flush(lo: u64, hi: u64, out: u64) -> CatalogEvent { flush_of(oid(&table()), lo, hi, out) }
/// [`flush`] into the table `table_oid` names.
fn flush_of(table_oid: u32, lo: u64, hi: u64, out: u64) -> CatalogEvent {
    let publication = Publication { table_oid, base: Lsn(hi), inputs: vec![], tail: Some((Version(lo), Version(hi))),
        outputs: vec![output(out)], absorbs_erase: None, horizon: None };
    CatalogEvent::Publish(rtdb_catalog::PublishRecord::fixture(&publication, vec![l0(out)]).unwrap())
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

/// The erase of one row of `table` at `at`. It gives a table that has no file a place in the catalog.
fn erase_of(table: TableRef, at: u64) -> CatalogEvent {
    rtdb_catalog::Taint::erased(Version(at), Timestamp(0), vec![(table, rtdb_storage_encoding::id::Iid([0; 16]), 0)]).0.remove(0)
}

fn catalog_fixture_event(seed: u64, at: u64) -> CatalogEvent {
    let first = 1 + seed * 8;
    let second = first + 1;
    let compacted = first + 2;
    let merged = first + 3;
    let (base, inputs, outputs, tail, witness) = match at {
        4 => (0, vec![], vec![first, second], Some((0, 3)), None),
        5..=7 => (4, vec![first], vec![compacted], None, None),
        8 => return erase_of(table(), at),
        9 => (4, vec![second], vec![merged], None, None),
        10 => (5, vec![second, compacted], vec![merged], None, Some(7)),
        11 => (5, vec![second, compacted], vec![merged], None, Some(8)),
        13 => (11, vec![], vec![first + 4], Some((1, 3)), None),
        _ => panic!("Invalid catalog fixture position {at}"),
    };
    let publication = Publication {
        table_oid: oid(&table()), base: Lsn(base), inputs: inputs.into_iter().map(|seq| output(seq).name).collect(),
        outputs: outputs.iter().copied().map(output).collect(), tail: tail.map(|(lo, hi)| (Version(lo), Version(hi))),
        absorbs_erase: witness.map(Version), horizon: None,
    };
    let mut descriptors: Vec<_> = outputs.into_iter().map(l0).collect();
    if at == 7 { descriptors[0].data.as_mut().unwrap().length = Some(2); }
    CatalogEvent::Publish(PublishRecord::fixture(&publication, descriptors).unwrap())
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

/// Writes `catalog`'s root as a writer does: its sketch pages first, then the delta since `since`.
/// Publishes `bytes` as the unit `key`, sealed, as a writer stores a catalog page, and answers what was stored.
async fn put_unit(store: &Arc<UnitStore>, key: &ObjectKey, bytes: Bytes) -> rtdb_unit_store::StoredUnit {
    let name = rtdb_unit_contract::unit_name::UnitName::new(key.clone()).unwrap();
    store.put_unit(&name, &FIXED, bytes).await.unwrap()
}

async fn written(catalog: &BoundedCatalog, since: &BoundedCatalog, store: &Arc<UnitStore>) -> ObjectRef {
    let mut catalog = catalog.with_sealed_sketches(store.as_ref()).await.unwrap();
    catalog.prepare_series_delta(since).await.unwrap();
    let delta = catalog.write_delta(since, Lsn(catalog.at().0)).unwrap();
    for (key, bytes) in delta.objects().unwrap() { put_unit(&store, &key, bytes).await; }
    assert_eq!(delta.top, catalog.top_digest(Lsn(catalog.at().0)).unwrap());
    assert_eq!(delta.root().unwrap().name, root_name(catalog.database_id(), Lsn(catalog.at().0)));
    delta.root().unwrap()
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
    use super::walk::{Task, descend};

    let top = TopDependencies {
        tables: vec![1u8, 2], meta: vec![3, 4], census: Some(5),
        schema: vec![6, 16], series: vec![], stats: Some(7), sketches: vec![8, 9],
    };
    assert_eq!(top.children(), vec![1, 2, 3, 4, 5, 6, 16, 7, 8, 9]);
    let mut full = top.schedule(true);
    for page in [9, 8, 7, 16, 6, 4, 3] {
        assert!(matches!(full.pop(), Some((Task::Page, p)) if p == page));
    }
    assert!(matches!(full.pop(), Some((Task::Census(32), 5))));
    assert!(descend(&mut full, &[(0, 10), (1, 11)], Task::Census(32)));
    assert!(matches!(full.pop(), Some((Task::Census(31), 11))));
    assert!(matches!(full.pop(), Some((Task::Census(31), 10))));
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
    use super::walk::{Task, descend};

    let mut pending = vec![(Task::Table, 1u8), (Task::Census(32), 2)];
    for left in (1..=32).rev() {
        let (task, page) = pending.pop().unwrap();
        assert!(matches!(task, Task::Census(n) if n == left));
        assert!(descend(&mut pending, &[(0u8, page + 1)], task));
    }
    let (task, page) = pending.pop().unwrap();
    assert!(matches!(task, Task::Census(0)));
    assert_eq!(page, 34);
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
    // branch 33 is absent, so the walk must refuse before fetching it.
    let name = |byte| ObjectName { space: SpaceId([byte; 32]).into(), seq: LEAF_PAGE_SEQ };
    let mut child = PageRef { name: name(4), digest: [0; 32] };
    for byte in 5..=37 {
        let bytes = encode(&census_pages::CensusPage::Branch(vec![(0, child)]))?;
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

struct NeverReadsSketches;

#[async_trait::async_trait]
impl OutputSketches for NeverReadsSketches {
    async fn read(
        &self, _: &UnitStore, _: &Arc<MemoryBudget>, _: &rtdb_format_keys::table_keys::TableSlug, _: &publication::File,
    ) -> Result<Option<BTreeMap<String, Vec<u8>>>> {
        panic!("removing a file cannot read output sketches")
    }
}

#[tokio::test]
async fn removal_checks_cold_tables_and_preserves_every_lifetime_on_refusal() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)));
    let live_table = TableRef::new("public", "still_live");
    let live = Publication {
        table_oid: oid(&live_table),
        base: Lsn(1),
        inputs: vec![],
        tail: Some((Version(0), Version(1))),
        outputs: vec![output(200)],
        absorbs_erase: None, horizon: None,
    };
    let live = CatalogEvent::Publish(rtdb_catalog::PublishRecord::fixture(&live, vec![l0(200)]).unwrap());
    let emptied = CatalogEvent::Publish(PublishRecord::fixture(&Publication {
        table_oid: oid(&table()), base: Lsn(3), inputs: vec![output(100).name], outputs: vec![],
        tail: None, absorbs_erase: None, horizon: None,
    }, vec![]).unwrap());
    let catalog = empty
        .step(Version(2), &flush(0, 1, 100)).unwrap()
        .step(Version(3), &live).unwrap()
        .step(Version(4), &emptied).unwrap();
    let root = written(&catalog, &empty, &store).await;
    let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)), &crate::BaseHead).await.unwrap();
    assert!(!installed.is_resident(&table()));
    assert!(!installed.is_resident(&live_table));
    let retired = output(100).name;
    let visible = output(200).name;

    let names = CatalogEvent::Removed { table_oid: oid(&live_table), names: vec![retired, visible] };
    let refused = installed.step_loaded(Version(5), &names, &NeverReadsSketches).await.unwrap().unwrap_err();
    assert_eq!(refused, CatalogRefusal::from(Decision::RemovedLive(visible)));
    assert_eq!(installed.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), root.digest);
    let prior = installed.load_resident(&table()).await.unwrap().unwrap();
    assert!(prior.cat.life_of(&retired).is_some());

    let names = CatalogEvent::Removed { table_oid: oid(&table()), names: vec![retired] };
    let removed = installed.step_loaded(Version(5), &names, &NeverReadsSketches).await.unwrap().unwrap();
    let current = removed.load_resident(&table()).await.unwrap().unwrap();
    assert!(current.cat.life_of(&retired).is_none());
    assert!(!removed.is_resident(&live_table));
    assert_eq!(removed.at(), Version(5));
    assert!(removed.names_any_life(oid(&live_table), &[visible]).is_err(), "a table whose leaves are not resident cannot be judged");
    let mut resident = removed.clone();
    for table in [table(), live_table.clone()] {
        resident.tables.get_mut(&table).unwrap().body = removed.load_resident(&table).await.unwrap();
    }
    assert_eq!(resident.names_any_life(oid(&table()), &[retired]), Ok(false), "a repeated removal changes nothing");
    assert_eq!(resident.names_any_life(oid(&live_table), &[visible]), Ok(true));
}

#[test]
fn checkpoint_pages_follow_table_addition_rewrite_and_removal_without_reopening_scalar_edits() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store, rtdb_keys::memory::object_name_key(),
        PageCache::new(MemoryBudget::new(1 << 20)));
    let other = TableRef::new("public", "other");
    let erased = |catalog: &BoundedCatalog, at| [table(), other.clone()].into_iter().fold(catalog.clone(), |catalog, table| {
        catalog.step(Version(at), &erase_of(table, at)).unwrap()
    });
    let first = erased(&empty, 1);
    let changed = |old: &BoundedCatalog, new: &BoundedCatalog| old.tables.changed_pages(&new.tables).cloned().collect::<Vec<_>>();
    assert_eq!(changed(&empty, &first), [table(), other.clone()]);
    let published = first.step(Version(2), &flush(0, 1, 100)).unwrap();
    assert_eq!(changed(&first, &published), [table()]);
    let mut next = erased(&published, 3);
    next.release_stored_bodies();
    assert!(changed(&published, &next).is_empty());
    assert_eq!(next.write_delta(&published, Lsn(3)).unwrap().pages.len(), 1);
    next.tables.remove(&other);
    assert_eq!(changed(&published, &next), [other]);
}

#[tokio::test]
async fn a_publication_that_changes_no_leaf_keeps_the_table_page_and_retires_nothing() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(),
        PageCache::new(MemoryBudget::new(1 << 20)));
    let first = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
    written(&first, &empty, &store).await;
    let publication = Publication { table_oid: oid(&table()), base: Lsn(3), inputs: vec![], tail: Some((Version(1), Version(3))),
        outputs: vec![], absorbs_erase: None, horizon: None };
    let event = CatalogEvent::Publish(PublishRecord::fixture(&publication, vec![]).unwrap());
    let next = first.step(Version(4), &event).unwrap();
    assert_eq!(next.flushed(&table()), Some(Version(3)));
    assert_eq!(next.next_page(), first.next_page());
    assert_eq!(next.write_delta(&first, Lsn(4)).unwrap().pages.len(), 1, "only the top page");
    let root = written(&next, &first, &store).await;
    let changes = first.changes_to(&next).await.unwrap();
    assert!(changes.added_pages.is_empty() && changes.retired_pages.is_empty());
    assert!(changes.added_objects.is_empty() && changes.retired_objects.is_empty());
    let reopened = installed(root, &store).await;
    assert_eq!(reopened.flushed(&table()), Some(Version(3)));
    assert_eq!(reopened.tries(&table()).await.unwrap().files().len(), 1);

    let changed = next.step(Version(6), &flush(3, 5, 101)).unwrap();
    assert_eq!(changed.write_delta(&next, Lsn(6)).unwrap().pages.len(), 3, "the leaf, its table page and the top page");
}

#[tokio::test]
async fn an_installed_root_restores_the_catalog_and_a_delta_rewrites_only_changed_pages() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), Arc::clone(&cache));
    let first = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
    let root = written(&first, &empty, &store).await;

    let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead).await.unwrap();
    assert_eq!(installed.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), first.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), "PR-1: the image round-trips");
    assert_eq!(installed.l0_count(&table()), 1);
    let CatalogEvent::Publish(next) = flush(1, 2, 101) else { unreachable!() };
    assert_eq!(installed.decide(Version(3), &next), BoundedCatalogDecision::NotResident(table()));
    let head = DbHead::genesis([1; 16]);
    let publication = publication_view::PublicationView { catalog: &installed, meta: &head, compaction_horizon: Timestamp(0) };
    let request = rtdb_catalog::PublicationRequest::prepare(next, rtdb_fold_core::erasure::LedgerMark::empty()).unwrap();
    assert_eq!(publication.decide(Version(3), &request).unwrap_err().code, crate::errors::CATALOG_NOT_RESIDENT);
    assert!(installed.resident_tries(&table()).is_none(), "an installed table's leaves are read only on demand");
    let tries = installed.tries(&table()).await.unwrap();
    assert_eq!(tries.files().len(), 1);
    assert_eq!(tries.files()[0].descriptor.as_ref(), &l0(100), "a leaf page keeps the descriptor a file was published with");

    let second = installed.step(Version(4), &flush(1, 3, 101)).unwrap();
    let delta = second.write_delta(&installed, Lsn(4)).unwrap();
    assert_eq!(delta.pages.len(), 3, "one changed leaf, its table page and the top page");
    assert!(second.image_complete(Version(4)));
    assert!(!second.image_complete(Version(2)), "a root covers no version its files pass");
}

#[tokio::test]
async fn a_projection_in_the_same_database_keeps_every_issued_page_name_reserved() -> Result<()> {
    let store = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(
        database_id(), registry(), Arc::clone(&store), rtdb_keys::memory::object_name_key(),
        PageCache::new(MemoryBudget::new(0)),
    );
    let parent = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
    let prior = written(&parent, &empty, &store).await;
    let source = installed(prior, &store).await;
    assert_eq!(source.reincarnate(database_id(), Version(2)).unwrap_err().code, rtdb_fold_contract::errors::FORK_PAST_ROOT);

    let basis = source.empty_projection(Arc::clone(&store)).await?;
    assert_eq!(basis.tables().count(), 0);
    assert_eq!(basis.root.next_page, source.root.next_page);
    let next = basis.step(Version(3), &flush(0, 2, 101)).unwrap();
    let delta = next.write_delta(&basis, Lsn(3))?;
    assert!(delta.pages.iter().any(|(name, _)| name.seq == LEAF_PAGE_SEQ + source.root.next_page));
    assert!(delta.pages.iter().all(|(name, _)| is_top(name) || name.seq >= LEAF_PAGE_SEQ + source.root.next_page));
    let now = written(&next, &basis, &store).await;
    for (root, expected) in [(prior, 100), (now, 101)] {
        let listing = installed(root, &store).await.tries(&table()).await?;
        assert_eq!(listing.files().len(), 1);
        assert_eq!(listing.files()[0].meta.object.name.seq, expected);
    }

    // A race may leave an attempted projection uninstalled. Even a name
    // whose upload never arrived has a permanent admission register.
    let retry = source.empty_projection(Arc::clone(&store)).await?;
    assert_eq!(retry.root.next_page, next.root.next_page);
    let spent = retry.root.next_page + 5;
    let key = page_key(&ObjectName { space: database_id().into(), seq: LEAF_PAGE_SEQ + spent })?;
    store.admit_object(&key).await?;
    let later = source.empty_projection(Arc::clone(&store)).await?;
    assert_eq!(later.root.next_page, spent + 1);
    let fresh = later.step(Version(3), &flush(0, 2, 102)).unwrap();
    assert!(fresh.write_delta(&later, Lsn(3))?.pages.iter().all(|(name, _)| {
        is_top(name) || name.seq > LEAF_PAGE_SEQ + spent
    }));

    let child = source.reincarnate(SpaceId([4; 32]), Version(2))?.empty_projection(Arc::clone(&store)).await?;
    assert_eq!(child.root.next_page, 0);
    Ok(())
}

#[tokio::test]
async fn a_fork_child_writes_only_the_pages_changed_since_the_fork_under_its_own_database_id() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let other = TableRef::new("public", "other");
    let parent = empty.step(Version(1), &erase_of(other.clone(), 1)).unwrap()
        .step(Version(2), &flush(0, 1, 100)).unwrap();
    let root = written(&parent, &empty, &store).await;

    let child = SpaceId([4; 32]);
    let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead).await.unwrap();
    let forked = installed.reincarnate(child, Version(2)).unwrap();
    installed.tries(&table()).await.unwrap();
    let unchanged = forked.write_delta(&forked, Lsn(2)).unwrap();
    assert_eq!(unchanged.pages.iter().map(|(name, _)| *name).collect::<Vec<_>>(), [root_name(child, Lsn(2))],
        "an untouched fork writes only its top page");

    let loaded = BoundedCatalog { cache: Arc::clone(&installed.cache), ..forked.clone() };
    let next = loaded.step(Version(4), &flush(1, 3, 101)).unwrap();
    let delta = next.write_delta(&forked, Lsn(4)).unwrap();
    assert_eq!(delta.pages.len(), 3, "the changed leaf, its table page and the top page");
    assert!(delta.pages.iter().all(|(name, _)| name.space == rtdb_storage_encoding::object::ObjectSpace::from(child)), "the child names every page it writes");
    for (key, bytes) in delta.objects().unwrap() { put_unit(&store, &key, bytes).await; }

    let reopened = BoundedCatalog::install(delta.root().unwrap(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead).await.unwrap();
    assert_eq!(reopened.database_id(), child);
    assert_eq!(reopened.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), next.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap());
    let tries = reopened.tries(&table()).await.unwrap();
    let capped_at: BTreeMap<_, _> = tries.files().iter().map(|file| (file.meta.object.name.seq, file.capped_at)).collect();
    assert_eq!(capped_at, BTreeMap::from([(100, Version(100)), (101, Version(4))]),
        "the parent's file is judged by its data-through, and the one the child admitted by its admission, whatever its name");
    assert!(reopened.tries(&other).await.unwrap().files().is_empty(), "an untouched table reads the parent's page");
    let reached = read::reachable_pages(delta.root().unwrap(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)), &crate::BaseHead);
    let reached: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(reached).await.unwrap();
    let parent: String = database_id().0.iter().map(|byte| format!("{byte:02x}")).collect();
    assert!(reached.iter().any(|key| key.as_str().starts_with(&format!("catalog/{parent}/"))), "the child still reaches the parent's pages");
}

#[tokio::test]
async fn reachable_pages_name_every_page_of_a_root_and_none_of_a_superseded_top() {
    use futures::TryStreamExt as _;
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let first = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
    let first_delta = first.write_delta(&empty, Lsn(first.at().0)).unwrap();
    let root = written(&first, &empty, &store).await;
    let reach = |root, cache| read::reachable_pages(root, store.clone(), rtdb_keys::memory::object_name_key(), cache, &crate::BaseHead).try_collect::<std::collections::BTreeSet<_>>();
    let pages: std::collections::BTreeSet<_> = first_delta.objects().unwrap().into_iter().map(|(key, _)| key).collect();
    assert_eq!(reach(root, PageCache::new(MemoryBudget::new(0))).await.unwrap(), pages, "a fresh walk reads table pages from the store");

    let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead).await.unwrap();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let installed = BoundedCatalog { cache: Arc::clone(&cache), ..installed };
    installed.tries(&table()).await.unwrap();
    let second = installed.step(Version(4), &flush(1, 3, 101)).unwrap();
    let next = written(&second, &installed, &store).await;
    let reached = reach(next, cache).await.unwrap();
    assert!(reached.contains(&root_key(&next, &rtdb_keys::memory::object_name_key()).unwrap()) && !reached.contains(&root_key(&root, &rtdb_keys::memory::object_name_key()).unwrap()), "a superseded top page is not reached");
    for key in &reached { assert!(store.read_object(key, ObjectRead::Whole).await.is_ok(), "every reached page is stored"); }
}

#[tokio::test]
async fn catalog_install_and_walk_refuse_a_verified_top_from_another_space() {
    use futures::TryStreamExt as _;

    let store = rtdb_unit_store::memory::writer();
    let names = rtdb_keys::memory::object_name_key();
    let cache = PageCache::new(MemoryBudget::new(0));
    let catalog = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), Arc::clone(&cache));
    let delta = catalog.write_delta(&catalog, Lsn(1)).unwrap();
    let (_, bytes) = delta.pages.last().unwrap();
    let wrong = ObjectRef { name: root_name(SpaceId([4; 32]), Lsn(1)), digest: delta.top };
    put_unit(&store, &root_key(&wrong, &names).unwrap(), bytes.clone()).await;

    let error = BoundedCatalog::install(wrong, store.clone(), names.clone(), Arc::clone(&cache), &crate::BaseHead).await.unwrap_err();
    assert_eq!(error.code, crate::errors::CORRUPT_PAGE);
    let error = read::reachable_pages(wrong, store, names, cache, &crate::BaseHead).try_collect::<Vec<_>>().await.unwrap_err();
    assert_eq!(error.code, crate::errors::CORRUPT_PAGE);
}

/// The publication cut is in the top page's name and not in its bytes, so one digest can stand at two cuts.
#[tokio::test]
async fn one_top_page_published_at_two_cuts_is_two_roots() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let names = rtdb_keys::memory::object_name_key();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), Arc::clone(&cache));
    let catalog = empty.step(Version(2), &flush(0, 1, 100)).unwrap()
        .with_sealed_sketches(store.as_ref()).await.unwrap();
    let deltas = [Lsn(13), Lsn(18)].map(|cut| catalog.write_delta(&empty, cut).unwrap());
    let [first, second] = [deltas[0].root().unwrap(), deltas[1].root().unwrap()];
    assert_eq!(first.digest, second.digest);
    assert_ne!(first.name, second.name);
    assert_ne!(root_key(&first, &names).unwrap(), root_key(&second, &names).unwrap());

    for (key, bytes) in deltas[0].objects().unwrap() { put_unit(&store, &key, bytes).await; }
    BoundedCatalog::install(first, store.clone(), names.clone(), Arc::clone(&cache), &crate::BaseHead).await.unwrap();
    let cold = PageCache::new(MemoryBudget::new(0));
    assert!(BoundedCatalog::install(second, store, names, cold, &crate::BaseHead).await.is_err(),
        "the page stored at one cut does not answer for the other");
}

#[tokio::test]
async fn one_top_page_is_named_apart_under_two_lineages_and_reached_only_under_its_own() {
    use futures::TryStreamExt as _;
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let (one, two) = (ObjectNameKey::derive(&[1; 32]).unwrap(), ObjectNameKey::derive(&[2; 32]).unwrap());
    let empty = |names| BoundedCatalog::empty(database_id(), registry(), store.clone(), names, PageCache::new(MemoryBudget::new(1 << 20)));
    let delta = |names: &ObjectNameKey| {
        let empty = empty(names.clone());
        let flushed = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
        flushed.write_delta(&empty, Lsn(flushed.at().0)).unwrap()
    };
    let (first, second) = (delta(&one), delta(&two));
    let root = first.root().unwrap();
    assert_eq!(second.root(), Some(root), "both lineages publish the same root and σ_cat");
    let keys = |delta: &CatalogDelta| delta.objects().unwrap().into_iter().map(|(key, _)| key).collect::<Vec<_>>();
    let (first_keys, second_keys) = (keys(&first), keys(&second));
    assert_eq!(first_keys.split_last().unwrap().1, second_keys.split_last().unwrap().1, "pages below the top are named by sequence alone");
    assert_ne!(first_keys.last(), second_keys.last(), "the top page is named apart under each lineage");
    assert!(!first_keys.last().unwrap().as_str().contains(&hex(&root.digest)), "the top page's name does not carry σ_cat");

    for (key, bytes) in first.objects().unwrap() { put_unit(&store, &key, bytes).await; }
    let reached: Vec<_> = read::reachable_pages(root, store.clone(), one.clone(), PageCache::new(MemoryBudget::new(0)), &crate::BaseHead)
        .try_collect().await.unwrap();
    assert_eq!(reached.into_iter().collect::<BTreeSet<_>>(), first_keys.into_iter().collect(), "its own lineage reaches every page");
    BoundedCatalog::install(root, store.clone(), one, PageCache::new(MemoryBudget::new(0)), &crate::BaseHead).await.unwrap();
    assert!(BoundedCatalog::install(root, store.clone(), two, PageCache::new(MemoryBudget::new(0)), &crate::BaseHead).await.is_err(),
        "another lineage's key names no stored top page");
}

#[tokio::test]
async fn catalog_delta_counts_shared_descriptor_objects_across_an_installed_base() {
    let store = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)));
    let first = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
    let root = written(&first, &empty, &store).await;
    let first = installed(root, &store).await.prepare_tables(&[table()]).await.unwrap();
    let publication = Publication { table_oid: oid(&table()), base: Lsn(3), inputs: vec![], tail: Some((Version(1), Version(3))),
        outputs: vec![output(101)], absorbs_erase: None, horizon: None };
    let shared = publication::File { metadata: l0(100).metadata, ..l0(101) };
    let next = first.step(Version(4), &CatalogEvent::Publish(rtdb_catalog::PublishRecord::fixture(&publication, vec![shared]).unwrap())).unwrap();
    let changes = first.changes_to(&next).await.unwrap();
    assert_eq!(changes.added_objects, [output(101).name].into());
    assert!(changes.retired_objects.is_empty());
}

#[tokio::test]
async fn a_compaction_root_retires_its_inputs_and_the_pages_it_rewrote_and_adds_its_output() {
    use futures::TryStreamExt as _;
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), Arc::clone(&cache));
    let first = empty.step(Version(2), &flush(0, 1, 100)).unwrap().step(Version(4), &flush(1, 3, 101)).unwrap();
    let first_root = written(&first, &empty, &store).await;
    let compaction = Publication { table_oid: oid(&table()), base: Lsn(4), inputs: vec![output(100).name, output(101).name], tail: None,
        outputs: vec![output(102)], absorbs_erase: None, horizon: None };
    let second = first.step(Version(5), &CatalogEvent::Publish(rtdb_catalog::PublishRecord::fixture(&compaction, vec![l0(102)]).unwrap())).unwrap();
    let second_root = written(&second, &first, &store).await;

    let changes = first.changes_to(&second).await.unwrap();
    assert_eq!(changes.retired_objects, [100, 101, 1100, 1101].map(|seq| output(seq).name).into());
    assert_eq!(changes.added_objects, [102, 1102].map(|seq| output(seq).name).into());
    let reach = |root| read::reachable_pages(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)), &crate::BaseHead)
        .try_collect::<BTreeSet<_>>();
    let (before, after) = (reach(first_root).await.unwrap(), reach(second_root).await.unwrap());
    let tops = [root_key(&first_root, &rtdb_keys::memory::object_name_key()).unwrap(), root_key(&second_root, &rtdb_keys::memory::object_name_key()).unwrap()];
    let expected_retired: BTreeSet<_> = before.difference(&after).filter(|key| !tops.contains(key)).cloned().collect();
    let expected_added: BTreeSet<_> = after.difference(&before).filter(|key| !tops.contains(key)).cloned().collect();
    assert_eq!(changes.retired_pages, expected_retired, "exactly the pages the first root reaches and the second does not");
    assert_eq!(changes.added_pages, expected_added);
    assert_eq!(second.changes_to(&second).await.unwrap(), CatalogChanges::default(), "an unchanged image retires nothing");
}

/// The store can lose a retired file, and then only the catalog says which key has to go.
#[tokio::test]
async fn a_retired_file_keeps_the_seal_that_its_descriptor_records() {
    let store = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)));
    let seal = rtdb_keys::names::UnitSeal { lineage: rtdb_keys::names::LineageId([1; 16]), keyring: [2; 16], object: 3 };
    let mut sealed = l0(100);
    if let Some(data) = sealed.data.as_mut() { data.sealed = rtdb_catalog::sealed_under(Some((seal, 1))); }
    let flushed = Publication { table_oid: oid(&table()), base: Lsn(1), inputs: vec![], tail: Some((Version(0), Version(1))),
        outputs: vec![output(100)], absorbs_erase: None, horizon: None };
    let first = empty.step(Version(2), &CatalogEvent::Publish(rtdb_catalog::PublishRecord::fixture(&flushed, vec![sealed]).unwrap())).unwrap();
    let compaction = Publication { table_oid: oid(&table()), base: Lsn(2), inputs: vec![output(100).name], tail: None,
        outputs: vec![output(102)], absorbs_erase: None, horizon: None };
    let second = first.step(Version(3), &CatalogEvent::Publish(rtdb_catalog::PublishRecord::fixture(&compaction, vec![l0(102)]).unwrap())).unwrap();
    assert_eq!(first.changes_to(&second).await.unwrap().retired_seals, [(output(100).name, seal)].into());
    assert!(second.changes_to(&second).await.unwrap().retired_seals.is_empty());
}

#[test]
fn removed_refuses_a_live_name_and_leaves_the_catalog_unchanged() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let catalog = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)))
        .step(Version(2), &flush(0, 1, 100)).unwrap();
    let refused = catalog.step(Version(3), &CatalogEvent::Removed { table_oid: oid(&table()), names: vec![output(100).name] }).unwrap_err();
    assert_eq!(refused, CatalogRefusal::from(Decision::RemovedLive(output(100).name)));
}

#[test]
fn a_schema_page_that_places_no_table_keeps_its_bytes() {
    let page = SchemaPage { tables: Vec::new(), registers: vec![1, 2, 3], next_oid: 9, schemas: Vec::new(), definitions: Vec::new(), index_declarations: Vec::new(), placements: Vec::new() };
    assert_eq!(encode_schema(&page).unwrap(), encode(&page).unwrap());
    assert!(decode_schema(&encode(&page).unwrap()).unwrap().placements.is_empty());
    let class = rtdb_storage_encoding::id::PlacementClass::Group { name: "accounts".into(), column: "customer".into() };
    let placed = SchemaPage { placements: vec![(oid(&table()), class.clone())], ..page };
    let bytes = encode_schema(&placed).unwrap();
    assert!(bytes.starts_with(&encode(&placed).unwrap()), "the placements follow the page");
    assert_eq!(decode_schema(&bytes).unwrap().placements, vec![(oid(&table()), class)]);
    let mut trailing = bytes.to_vec();
    trailing.push(0);
    assert!(decode_schema(&trailing).is_err(), "nothing follows the placements");
}

#[tokio::test]
async fn a_reopened_catalog_keeps_each_table_s_placement_class() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let class = rtdb_storage_encoding::id::PlacementClass::PartitionBy { column: "customer".into() };
    let placed = registry().with_placement(&table(), &class).unwrap();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), Arc::clone(&cache));
    let first = empty.with_allocations_of(&placed).unwrap().step(Version(2), &flush(0, 1, 100)).unwrap();
    let root = written(&first, &empty, &store).await;
    let reopened = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), cache, &crate::BaseHead).await.unwrap();
    assert_eq!(reopened.table_catalog().placement(&table()), &class);
    assert!(reopened.table_catalog().placement(&TableRef::new("public", "other")).is_home());
}

#[tokio::test]
async fn a_reopened_catalog_keeps_each_tables_index_declarations() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let declaration = rtdb_schema_vocab::index_declaration::IndexDeclaration {
        table: table(),
        name: "body_search".into(),
        kind: rtdb_schema_vocab::index_declaration::KindId::literal("search"),
        columns: vec!["body".into()],
        partition_columns: Vec::new(),
        generation: 7,
        spec: b"{\"analyzer\":\"simple\",\"history\":false}".to_vec(),
    };
    let declared = registry().with_index_declaration(declaration.clone()).unwrap();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), Arc::clone(&cache));
    let first = empty.with_allocations_of(&declared).unwrap().step(Version(2), &flush(0, 1, 100)).unwrap();
    let root = written(&first, &empty, &store).await;
    let reopened = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), cache, &crate::BaseHead).await.unwrap();
    assert_eq!(reopened.table_catalog().index_declaration(&table(), "body_search"), Some(&declaration));
}

#[tokio::test]
async fn a_home_catalog_writes_a_top_page_that_ends_after_its_positional_fields() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let first = empty.step(Version(2), &flush(0, 1, 100)).unwrap().with_frontier(Version(2), Lsn(2));
    assert_eq!(first.fold().frontier, None, "a root covering the version of its position records no frontier");
    assert_eq!(first.fold().frontier(Lsn(2)), Version(2));
    let sealed = first.with_sealed_sketches(store.as_ref()).await.unwrap();
    let delta = sealed.write_delta(&empty, Lsn(2)).unwrap();
    let (_, top) = delta.pages.last().unwrap();
    let decoded = decode_top(top).unwrap();
    assert!(decoded.tail.is_empty());
    assert_eq!(&encode(&decoded).unwrap(), top, "nothing follows the positional fields");
    let mut trailing = top.to_vec();
    trailing.extend(bincode::serialize(&TopTail::default()).unwrap());
    assert!(decode_top(&trailing).is_err(), "an empty tail is not canonical");
}

#[test]
fn a_catalog_tail_round_trips_the_frontier_independently_of_pruning() {
    for (through, version) in [(0, 0), (0, u64::MAX), (u64::MAX, 0), (u64::MAX, u64::MAX)] {
        for pruning in [Vec::new(), vec![(7, Timestamp(-1))]] {
            let fold = FoldImage::default().with_frontier(Version(version), Lsn(through));
            let page = TopPage {
                format: PAGE_FORMAT, salt: TopSalt::FIXTURE, database_id: [3; 32], version_line: [3; 32],
                at: through, next_page: 0, tail: TopTail::with_frontier(fold.frontier.map(|version| version.0)), fold,
                head: TopMeta::Inline(Vec::new()), census: None, schema: Vec::new(), series: None, stats: None,
                sketches: Vec::new(), tables: Vec::new(), pruning_frontiers: pruning, extension_refs: None,
            };
            let bytes = encode_top(&page).unwrap();
            assert_eq!(bytes == encode(&page).unwrap(), through == version && page.pruning_frontiers.is_empty());
            let mut expected = encode(&page).unwrap().to_vec();
            if through != version || !page.pruning_frontiers.is_empty() {
                expected.push(u8::from(through != version));
                if through != version { expected.extend(version.to_le_bytes()); }
                expected.extend([0, 0]);
            }
            if !page.pruning_frontiers.is_empty() {
                expected.extend(bincode::serialize(&page.pruning_frontiers).unwrap());
            }
            assert_eq!(bytes.as_ref(), expected.as_slice());
            let read = decode_top(&bytes).unwrap();
            assert_eq!(read.pruning_frontiers, page.pruning_frontiers);
            assert_eq!(read.tail.frontier, (version != through).then_some(version));
            let installed = FoldImage { frontier: read.tail.frontier.map(Version), ..read.fold };
            assert_eq!(installed.frontier(Lsn(read.at)), Version(version));
        }
    }
}

#[tokio::test]
async fn the_first_publication_spends_one_name_per_stored_child() -> Result<()> {
    let store = rtdb_unit_store::memory::writer();
    let mut empty = BoundedCatalog::empty(
        database_id(), registry(), store, rtdb_keys::memory::object_name_key(),
        PageCache::new(MemoryBudget::new(0)),
    );
    let full = TOP_PAGE_SEQ - LEAF_PAGE_SEQ;
    let publish = flush(0, 1, 100);
    empty.root.next_page = full - 2;
    assert_eq!(empty.step(Version(2), &publish).unwrap_err(), CatalogRefusal(BoundedCatalogDecision::PageSpaceExhausted));
    assert_eq!(empty.root.next_page, full - 2);
    assert_eq!(empty.tables().count(), 0);

    // Registry, one leaf, and the table containing that leaf.
    empty.root.next_page = full - 3;
    let ready = empty.step(Version(2), &publish).unwrap();
    assert_eq!(ready.root.next_page, full);
    let mut earlier = empty.clone();
    earlier.root.next_page -= 3;
    let prepared = earlier.step(Version(2), &publish).unwrap();
    let moved = prepared.with_shifted_fresh_pages(earlier.next_page(), 3).await?;
    assert_eq!(moved.write_delta(&earlier, Lsn(1))?, ready.write_delta(&empty, Lsn(1))?);
    assert_eq!(prepared.with_shifted_fresh_pages(earlier.next_page(), 4).await.unwrap_err().code, crate::errors::PAGE_NUMBERS);
    assert_eq!(prepared.with_shifted_fresh_pages(full, 0).await.unwrap_err().code, crate::errors::DELTA_BASE);
    let delta = ready.write_delta(&empty, Lsn(1))?;
    let mut issued: Vec<_> = delta.pages.iter().filter(|(name, _)| !is_top(name)).map(|(name, _)| name.seq).collect();
    issued.sort_unstable();
    assert_eq!(issued, [TOP_PAGE_SEQ - 3, TOP_PAGE_SEQ - 2, TOP_PAGE_SEQ - 1]);
    Ok(())
}

#[tokio::test]
async fn a_digest_checked_top_cannot_reuse_part_of_the_old_preparation() -> Result<()> {
    let store = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(
        database_id(), registry(), Arc::clone(&store), rtdb_keys::memory::object_name_key(),
        PageCache::new(MemoryBudget::new(0)),
    );
    let ready = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
    assert!(ready.next_page() > empty.next_page() + 1);
    let overlapping = ready.with_shifted_fresh_pages(empty.next_page(), 1).await?;
    let root = written(&overlapping, &empty, &store).await;
    assert!(ready.with_publication_pages(empty.next_page(), root).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn a_full_catalog_reopens_but_never_allocates_a_top_page_as_a_child() -> Result<()> {
    let store = rtdb_unit_store::memory::writer();
    let mut empty = BoundedCatalog::empty(
        database_id(), registry(), Arc::clone(&store), rtdb_keys::memory::object_name_key(),
        PageCache::new(MemoryBudget::new(0)),
    );
    let full = TOP_PAGE_SEQ - LEAF_PAGE_SEQ;
    empty.root.next_page = full - 1;
    let publish = flush(0, 1, 100);
    assert_eq!(empty.step(Version(2), &publish).unwrap_err(), CatalogRefusal(BoundedCatalogDecision::PageSpaceExhausted));
    assert_eq!(empty.root.next_page, full - 1);
    assert!(empty.root.schema_page.pages.is_empty());

    let last = empty.step(Version(1), &CatalogEvent::Advance).unwrap();
    assert_eq!(last.root.next_page, full);
    assert_eq!(last.root.schema_page.pages[0].name.seq, TOP_PAGE_SEQ - 1);
    let reopened = installed(written(&last, &empty, &store).await, &store).await;
    assert_eq!(reopened.root.next_page, full);
    let same = reopened.step(Version(2), &CatalogEvent::Advance).unwrap();
    assert_eq!(same.write_delta(&reopened, Lsn(2))?.pages.len(), 1);
    let error = reopened.step_loaded(Version(2), &publish, &NeverReadsSketches).await.unwrap_err();
    assert_eq!(error.code, crate::errors::PAGE_NUMBERS);
    assert_eq!(reopened.root.next_page, full);
    assert_eq!(reopened.tables().count(), 0);

    // A single remaining slot must still be checked against the
    // destination. Once consumed, every projection remains full.
    let reserved = empty.empty_projection(Arc::clone(&store)).await?;
    assert_eq!(reserved.root.next_page, full);
    let mut projected = reopened.empty_projection(Arc::clone(&store)).await?;
    assert_eq!(projected.root.next_page, full);
    assert_eq!(projected.step(Version(2), &publish).unwrap_err(), CatalogRefusal(BoundedCatalogDecision::PageSpaceExhausted));
    projected.root.next_page = full + 1;
    assert_eq!(projected.empty_projection(Arc::clone(&store)).await.unwrap_err().code, crate::errors::PAGE_NUMBERS);

    let mut invalid = reopened.root.clone();
    invalid.next_page = u64::MAX;
    assert!(invalid.next_name().is_err());
    assert_eq!(invalid.next_page, u64::MAX);
    Ok(())
}

#[test]
fn directories_accept_only_earlier_local_pages_and_well_formed_inherited_pages() -> Result<()> {
    let reference = |space: SpaceId, seq| PageRef { name: ObjectName { space: space.into(), seq }, digest: [1; 32] };
    let parent = reference(database_id(), LEAF_PAGE_SEQ + 1);
    let inherited = SpaceId([7; 32]);
    let table = |child| decode_table(parent, &encode_table(&TablePage { leaves: vec![(vec![0], child)] }));
    let census = |child| census_pages::CensusPage::Branch(vec![(0, child)]).children(parent);
    for child in [reference(database_id(), LEAF_PAGE_SEQ), reference(inherited, TOP_PAGE_SEQ - 1)] {
        assert_eq!(table(child)?.leaves[0].1, child);
        assert_eq!(census(child)?, [(0, child)]);
    }
    for child in [parent, reference(database_id(), LEAF_PAGE_SEQ + 2), reference(database_id(), 0),
                  reference(inherited, LEAF_PAGE_SEQ - 1), reference(inherited, TOP_PAGE_SEQ)] {
        assert_eq!(table(child).err().unwrap().code, crate::errors::CORRUPT_PAGE);
        assert_eq!(census(child).err().unwrap().code, crate::errors::CORRUPT_PAGE);
    }
    let leaf = reference(database_id(), LEAF_PAGE_SEQ);
    let repeated = census_pages::CensusPage::Branch(vec![(0, leaf), (0, leaf)]);
    assert!(repeated.children(parent).is_err());
    assert!(census_pages::CensusPage::Branch(Vec::new()).children(parent).is_err());
    Ok(())
}

#[test]
fn the_top_page_checks_its_own_cursor_and_the_subspace_of_every_child() -> Result<()> {
    let full = TOP_PAGE_SEQ - LEAF_PAGE_SEQ;
    let reference = |space: SpaceId, seq| PageRef { name: ObjectName { space: space.into(), seq }, digest: [1; 32] };
    let mut top = TopPage {
        format: PAGE_FORMAT, salt: TopSalt::FIXTURE, database_id: database_id().0, version_line: database_id().0, at: 1, next_page: full,
        fold: FoldImage::default(), head: TopMeta::Inline(Vec::new()), census: None, schema: Vec::new(), series: None, stats: None,
        sketches: Vec::new(), tables: Vec::new(), tail: TopTail::default(), pruning_frontiers: Vec::new(),
        extension_refs: None,
    };
    let reopen = |top: &TopPage| decode_top(&encode_top(top)?);
    let last = reference(database_id(), TOP_PAGE_SEQ - 1);
    top.schema = vec![last];
    assert_eq!(reopen(&top)?.schema, [last]);
    top.next_page = full - 1;
    assert_eq!(reopen(&top).err().unwrap().code, crate::errors::CORRUPT_PAGE);
    top.schema.clear();
    for next in [full + 1, u64::MAX] {
        top.next_page = next;
        assert_eq!(reopen(&top).err().unwrap().code, crate::errors::CORRUPT_PAGE);
    }
    top.next_page = 0;
    let inherited = reference(SpaceId([7; 32]), TOP_PAGE_SEQ - 1);
    top.census = Some(inherited);
    assert_eq!(reopen(&top)?.census, Some(inherited));
    for seq in [0, LEAF_PAGE_SEQ - 1, TOP_PAGE_SEQ, u64::MAX] {
        top.census = Some(reference(SpaceId([7; 32]), seq));
        assert_eq!(reopen(&top).err().unwrap().code, crate::errors::CORRUPT_PAGE);
    }
    top.census = None;
    top.stats = Some(last);
    assert_eq!(reopen(&top).err().unwrap().code, crate::errors::CORRUPT_PAGE);
    top.stats = None;
    top.head = TopMeta::Paged(vec![inherited, last]);
    assert_eq!(reopen(&top).err().unwrap().code, crate::errors::CORRUPT_PAGE);
    top.head = TopMeta::Inline(Vec::new());
    top.sketches.push(TopSketch { oid: 1, page: last });
    assert_eq!(reopen(&top).err().unwrap().code, crate::errors::CORRUPT_PAGE);
    Ok(())
}

#[test]
fn delta_rejects_a_table_at_the_unissued_cursor_even_with_the_new_digest() -> Result<()> {
    let store = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store, rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)));
    let catalog = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
    let mut delta = catalog.write_delta(&empty, Lsn(1))?;
    let (_, bytes) = delta.pages.last_mut().unwrap();
    let mut top = decode_top(bytes)?;
    top.tables[0].page.name.seq = LEAF_PAGE_SEQ + top.next_page;
    *bytes = encode_top(&top)?;
    delta.top = sha256(bytes);
    assert_eq!(delta.life_edges().unwrap_err().code, crate::errors::CORRUPT_PAGE);
    Ok(())
}

#[test]
fn a_catalog_top_page_refuses_a_retired_anchor_reference() {
    let page = TopPage {
        format: PAGE_FORMAT, salt: TopSalt::FIXTURE, database_id: [3; 32], version_line: [3; 32], at: 1, next_page: 0,
        fold: FoldImage::default(), head: TopMeta::Inline(Vec::new()), census: None, schema: Vec::new(), series: None, stats: None,
        sketches: Vec::new(), tables: Vec::new(), tail: TopTail::default(), pruning_frontiers: Vec::new(),
        extension_refs: None,
    };
    let mut bytes = encode_top(&page).unwrap().to_vec();
    bincode::serialize_into(&mut bytes, &TopTail::default()).unwrap();
    bincode::serialize_into(&mut bytes, &page.pruning_frontiers).unwrap();
    let anchor = PageRef { name: ObjectName { space: database_id().into(), seq: 5 }, digest: [1; 32] };
    bincode::serialize_into(&mut bytes, &anchor).unwrap();
    assert_eq!(decode_top(&bytes).err().unwrap().code, rtdb_value::errors::FORMAT_UNSUPPORTED);
}

#[test]
fn catalog_refuses_flat_series_directories() {
    refuses_retired_page_format(35);
}

#[test]
fn catalog_root_refuses_the_page_format_without_restore_predecessor_marker() {
    refuses_retired_page_format(21);
}

#[test]
fn catalog_root_refuses_the_page_format_without_census_moments() {
    refuses_retired_page_format(20);
}

#[test]
fn catalog_root_refuses_the_obsolete_page_format() {
    refuses_retired_page_format(13);
}

#[test]
fn catalog_root_refuses_the_page_format_before_writer_census() {
    refuses_retired_page_format(14);
}

#[test]
fn catalog_root_refuses_the_page_format_without_census_erase_ordinals() {
    refuses_retired_page_format(18);
}

#[test]
fn catalog_root_refuses_the_page_format_without_lineage_mask_tracking() {
    refuses_retired_page_format(19);
}

#[test]
fn catalog_root_refuses_the_page_format_with_inline_census_rows() {
    refuses_retired_page_format(16);
}

#[test]
fn catalog_root_refuses_the_page_format_before_census_register_edits() {
    refuses_retired_page_format(15);
}

#[test]
fn catalog_root_refuses_the_page_format_before_census_register_history() {
    refuses_retired_page_format(17);
}

#[test]
fn catalog_root_refuses_the_page_format_without_file_source_catalogs() {
    refuses_retired_page_format(26);
}

#[test]
fn catalog_root_refuses_the_page_format_without_a_salt() {
    refuses_retired_page_format(31);
}

#[test]
fn a_top_page_without_a_salt_is_neither_written_nor_opened() {
    let mut empty = BoundedCatalog::empty(
        database_id(), registry(), rtdb_unit_store::memory::writer(),
        rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)),
    );
    let delta = empty.write_delta(&empty, Lsn(0)).unwrap();
    let mut page = decode_top(&delta.pages.last().unwrap().1).unwrap();
    page.salt = TopSalt::MISSING;
    assert_eq!(decode_top(&encode_top(&page).unwrap()).err().unwrap().code, crate::errors::CORRUPT_PAGE);
    empty.root.salt = TopSalt::MISSING;
    assert_eq!(empty.write_delta(&empty, Lsn(0)).unwrap_err().code, crate::errors::CORRUPT_PAGE);
    assert_eq!(empty.top_digest(Lsn(0)).unwrap_err().code, crate::errors::CORRUPT_PAGE);
}

/// The digests of a root outlive its page. The page holds the census totals of each table, so without its salt they
/// would tell whether a guess of what an erased row weighed is right.
#[tokio::test]
async fn once_a_root_is_collected_no_stored_digest_confirms_a_guessed_total() {
    use crate::catalog::roots::{base_inventory, write_root};
    use rtdb_storage_encoding::id::Iid;
    use rtdb_value::time::Interval;

    let units = rtdb_unit_store::memory::MemoryUnits::new();
    let store = Arc::clone(units.writer());
    let names = rtdb_keys::memory::object_name_key();
    let cold = || PageCache::new(MemoryBudget::new(0));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), cold());
    // Everything else of the state is known to the one who guesses.
    let state = |value_bytes: u64| {
        let mut meta = DbHead::genesis([1; 16]);
        let size = crate::census::RowSize { key_bytes: 8, value_bytes, index_bytes: 0 };
        meta.census_fold_mut().put((Iid::MIN, Iid([1; 16])), Timestamp(1), Interval::ALL, size).unwrap();
        empty.with_head_image_with(&meta, &crate::BaseHead, &base_inventory()).unwrap()
    };
    let (erased, through) = (state(17), Lsn(7));
    let (root, written) = write_root(&erased, &empty, through, &store).await.unwrap();
    let kept = [root.digest, written.fold_digest(through).unwrap()];
    // The root that replaces it is of the same state here. That is the most that a later page can disclose.
    let (later, _) = write_root(&erased, &empty, Lsn(8), &store).await.unwrap();
    assert_ne!(later.digest, root.digest, "two pages of one state have two digests");

    // The guess is right in every field but the salt.
    let confirms = |salt: TopSalt| {
        let mut guess = written.clone();
        guess.root.salt = salt;
        kept.contains(&guess.top_digest(through).unwrap()) || kept.contains(&guess.fold_digest(through).unwrap())
    };
    let page = |root: ObjectRef| {
        let pages = PageStore { objects: store.clone(), names: names.clone(), codec: &crate::BaseHead, memory: None };
        async move { pages.read_top(PageRef::from(root)).await.map(|(top, _)| top.salt) }
    };
    let salt = page(root).await.unwrap();
    assert!(confirms(salt), "the page gives the salt while it stands, so the guess is exact");
    let (_, mut other) = write_root(&state(18), &empty, through, &store).await.unwrap();
    other.root.salt = salt;
    assert!(!kept.contains(&other.top_digest(through).unwrap()), "the digest does depend on the total");

    units.retire(&root_key(&root, &names).unwrap()).await.unwrap();
    assert_eq!(page(root).await.unwrap_err().code, rtdb_unit_contract::error::MISSING_OBJECT);
    for salt in [page(later).await.unwrap(), TopSalt::FIXTURE, TopSalt([0xff; 32])] {
        assert!(!confirms(salt), "no salt that is left confirms the guess");
    }
}

fn refuses_retired_page_format(format: u32) {
    let empty = BoundedCatalog::empty(
        database_id(), registry(), rtdb_unit_store::memory::writer(),
        rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)),
    );
    let delta = empty.write_delta(&empty, Lsn(0)).unwrap();
    let (_, top) = delta.pages.last().unwrap();
    let mut retired = decode_top(top).unwrap();
    retired.format = format;
    assert!(decode_top(&encode_top(&retired).unwrap()).is_err());
}

#[test]
fn legacy_placed_tails_are_refused_with_the_typed_format_anomaly() {
    let empty = BoundedCatalog::empty(database_id(), registry(), rtdb_unit_store::memory::writer(),
        rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)));
    let delta = empty.write_delta(&empty, Lsn(0)).unwrap();
    let bytes = &delta.pages.last().unwrap().1;
    let mut detached = decode_top(bytes).unwrap();
    detached.version_line = [8; 32];
    assert_eq!(decode_top(&encode_top(&detached).unwrap()).err().unwrap().code, rtdb_value::errors::FORMAT_UNSUPPORTED);
    let mut masked = bytes.to_vec();
    masked[..4].copy_from_slice(&RETIRED_MASKED_FORMAT.to_le_bytes());
    assert_eq!(decode_top(&masked).err().unwrap().code, rtdb_value::errors::FORMAT_UNSUPPORTED);
    masked[..4].copy_from_slice(&RETIRED_EXTENSION_FORMAT.to_le_bytes());
    assert_eq!(decode_top(&masked).err().unwrap().code, rtdb_value::errors::FORMAT_UNSUPPORTED);
    for legacy_tail_prefix in [[0, 1, 0], [0, 0, 1]] {
        let mut placed = bytes.to_vec();
        placed.extend(legacy_tail_prefix);
        assert_eq!(decode_top(&placed).err().unwrap().code, rtdb_value::errors::FORMAT_UNSUPPORTED);
    }
    let mut torn = bytes.to_vec();
    torn.extend([0, 1]);
    assert_eq!(decode_top(&torn).err().unwrap().code, rtdb_value::errors::FORMAT_UNSUPPORTED);
}


#[test]
fn a_birth_below_a_flushed_table_of_its_source_is_refused() {
    let source = BoundedCatalog::empty(database_id(), registry(), rtdb_unit_store::memory::writer(),
        rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)))
        .step(Version(4), &flush(0, 3, 101)).unwrap();
    let child = SpaceId([4; 32]);
    assert_eq!(source.reincarnate(child, Version(2)).unwrap_err().code, rtdb_fold_contract::errors::INSTALL_REFUSED);
    assert_eq!(source.reincarnate(child, Version(3)).unwrap().at(), Version(3), "the birth's own version is covered");
}

#[tokio::test]
async fn a_catalog_writes_the_current_page_format() {
    let empty = BoundedCatalog::empty(
        database_id(), registry(), rtdb_unit_store::memory::writer(),
        rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)),
    );
    let flushed = empty.step(Version(2), &flush(0, 1, 101)).unwrap();
    let delta = flushed.write_delta(&empty, Lsn(2)).unwrap();
    let (_, top) = delta.pages.last().unwrap();
    assert_eq!(decode_top(top).unwrap().format, PAGE_FORMAT);
}



#[tokio::test]
async fn a_forked_catalog_keeps_each_file_s_segment_unit_filter() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let filter = rtdb_catalog::SegmentUnits::default().finish().unwrap().filter;
    let mut file = l0(1);
    file.unit_filter = Some(filter.clone());
    let publication = Publication { table_oid: oid(&table()), base: Lsn(1), inputs: vec![], tail: Some((Version(0), Version(1))),
        outputs: vec![output(1)], absorbs_erase: None, horizon: None };
    let giver = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), cache)
        .step(Version(3), &CatalogEvent::Publish(rtdb_catalog::PublishRecord::fixture(&publication, vec![file]).unwrap())).unwrap();
    let child = giver.reincarnate(SpaceId([8; 32]), Version(3)).unwrap();
    let held = child.tries(&table()).await.unwrap();
    assert_eq!(held.files().len(), 1);
    assert_eq!(held.files()[0].descriptor.unit_filter, Some(filter), "the inherited file keeps its filter");
}



/// The published key of `output(seq)`, the data object of `l0(seq)`.
fn data_key(seq: u64) -> ObjectKey {
    ObjectKey::new(rtdb_storage_encoding::object::published_object_key(output(seq).name).unwrap()).unwrap()
}

/// A compaction of `inputs` into `out`, planned at `base`.
fn compaction(base: u64, inputs: &[u64], out: u64) -> CatalogEvent {
    let publication = Publication {
        table_oid: oid(&table()), base: Lsn(base), inputs: inputs.iter().map(|seq| output(*seq).name).collect(),
        tail: None, outputs: vec![output(out)], absorbs_erase: None, horizon: None,
    };
    CatalogEvent::Publish(PublishRecord::fixture(&publication, vec![l0(out)]).unwrap())
}







#[tokio::test]
async fn fold_metadata_reopens_a_catalog_without_a_read_floor() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(0));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), Arc::clone(&cache));
    let first = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
    let root = written(&first, &empty, &store).await;
    let reopened = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), cache, &crate::BaseHead).await.unwrap();

    assert_eq!(reopened.fold().floor, Default::default());
    assert_eq!(reopened.fold().read_floor(), Timestamp::MIN);
    assert_eq!(reopened.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), root.digest);
    assert_eq!(reopened.tries(&table()).await.unwrap().files()[0].meta, rtdb_catalog::file_meta(&l0(100)).unwrap());
}

#[tokio::test]
async fn a_census_update_rewrites_only_its_continuation_path() -> Result<()> {
    use crate::census::RowSize;
    use rtdb_storage_encoding::id::Iid;
    use rtdb_value::time::Interval;

    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let keys = rtdb_keys::memory::object_name_key();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), keys.clone(), Arc::clone(&cache));
    let mut meta = DbHead::genesis([1; 16]);
    let at = Timestamp(1);
    let valid = Interval::new(at, Timestamp::MAX)?;
    let size = RowSize { key_bytes: 8, value_bytes: 13, index_bytes: 0 };
    let row_id = |n: u32| {
        let mut iid = [0; 16];
        iid[..4].copy_from_slice(&n.to_le_bytes());
        (Iid::MIN, Iid(iid))
    };
    meta.census_fold_mut().advance(at)?;
    for n in 0..4096 {
        meta.census_fold_mut().put(row_id(n), at, valid, size)?;
    }
    let first = empty.with_head_image_with(&meta, &crate::BaseHead, &crate::catalog::roots::base_inventory())?;
    assert!(first.write_delta(&empty, Lsn(1))?.pages.len() > 256);
    let root = written(&first, &empty, &store).await;
    let reopened = BoundedCatalog::install(root, store.clone(), keys, cache, &crate::BaseHead).await?;
    assert!(first.section_sizes().on(RootPage::Registers) > 0);
    assert_eq!(reopened.section_sizes(), first.section_sizes(), "an opener counts what the writer counted");
    let mut meta = reopened.head_image_with(&crate::BaseHead, &crate::catalog::roots::base_inventory())?.unwrap();
    assert_eq!(meta.census_aggregate().table(Iid::MIN).live_keys, 4096);

    meta.census_fold_mut().erase(row_id(4))?;
    let next = reopened.with_head_image_with(&meta, &crate::BaseHead, &crate::catalog::roots::base_inventory())?;
    let delta = next.write_delta(&reopened, Lsn(2))?;
    assert!(delta.pages.len() < 32);
    assert_eq!(delta.life_edges()?.len(), delta.pages.len());
    let changes = reopened.changes_to(&next).await?;
    assert!(changes.retired_pages.len() < 32);
    assert_eq!(next.head_image_with(&crate::BaseHead, &crate::catalog::roots::base_inventory())?.unwrap().census_aggregate().table(Iid::MIN).live_keys, 4095);
    Ok(())
}

#[tokio::test]
async fn census_snapshot_roundtrips_multi_page_folds_and_refuses_unknown_formats() -> Result<()> {
    use crate::census::{CensusFold, RowSize};
    use rtdb_storage_encoding::id::Iid;
    use rtdb_value::time::Interval;

    let unit_store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let raw_store: Arc<UnitStore> = Arc::clone(&unit_store);
    let keys = rtdb_keys::memory::object_name_key();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let db = uuid::Uuid::from_u128(19);
    let catalog = BoundedCatalog::empty(super::database_id(db), registry(), raw_store.clone(), keys.clone(), cache);

    let mut census = CensusFold::empty();
    let at = Timestamp(10);
    let valid = Interval::new(at, Timestamp::MAX)?;
    let size = RowSize { key_bytes: 9, value_bytes: 17, index_bytes: 0 };
    census.advance(at)?;
    for n in 0..200u32 {
        let mut iid = [0; 16];
        iid[..4].copy_from_slice(&n.to_le_bytes());
        census.put((Iid::MIN, Iid(iid)), at, valid, size)?;
    }
    let (digest, written) = write_census_snapshot(db, &census, &keys, &unit_store).await?;
    assert!(written.len() > 2);
    let loaded = catalog.read_census_snapshot(db, digest).await?;
    assert_eq!(loaded.time(), census.time());
    assert_eq!(loaded.aggregate(), census.aggregate());
    assert_eq!(loaded.rows(), census.rows());

    let root_key = ObjectKey::new(format!("catalog/{}/census-{}", hex(&super::database_id(db).0), hex(&keys.name(&digest))))?;
    let mut wrong = raw_store.read_object(&root_key, rtdb_store::ObjectRead::Whole).await?.to_vec();
    wrong[4] = 2;
    let wrong_digest = sha256(&wrong);
    let wrong_key = ObjectKey::new(format!("catalog/{}/census-{}", hex(&super::database_id(db).0), hex(&keys.name(&wrong_digest))))?;
    put_unit(&raw_store, &wrong_key, Bytes::from(wrong)).await;
    assert_eq!(catalog.read_census_snapshot(db, wrong_digest).await.unwrap_err().code.name, "rtdb.catalog/corrupt-page");
    Ok(())
}

/// The merge that reclaimed the receipts can have left the log, so only the image can tell that the head's floor is wrong.
#[tokio::test]
async fn an_image_keeps_its_highest_reclaimed_floor_and_refuses_a_head_below_it() {
    let cache = || PageCache::new(MemoryBudget::new(1 << 20));
    let inventory = crate::catalog::roots::base_inventory();
    let mut fold = FoldImage::default();
    assert!(fold.reclaimed_within(None), "an image that reclaimed nothing takes any head");
    for floor in [7, 4] { fold.fold_reclaimed(Timestamp(floor)); }
    assert!(!fold.reclaimed_within(None));

    let genesis = DbHead::genesis([1; 16]);
    for (head, opens) in [
        (genesis.clone(), false), (genesis.witnessed(Timestamp(6)), false),
        (genesis.witnessed(Timestamp(7)), true), (genesis.witnessed(Timestamp(8)), true),
    ] {
        // The images name their pages alike, so each has a store of its own.
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), cache());
        let stepped = empty.step(Version(2), &flush(0, 1, 100)).unwrap().with_fold(fold.clone());
        let image = stepped.with_head_image_with(&head, &crate::BaseHead, &inventory).unwrap();
        let root = written(&image, &empty, &store).await;
        let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), cache(), &crate::BaseHead).await.unwrap();
        assert_eq!(installed.head_image_with(&crate::BaseHead, &inventory).is_ok(), opens, "{:?}", head.effective_retry_floor());
    }
}

#[tokio::test]
async fn fold_metadata_and_sigma_cat_are_restored_by_install() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let meta = DbHead::genesis([1; 16]);
    let mut fold = FoldImage::default();
    fold.fold_raise(Timestamp(4));
    let first = empty.step(Version(2), &flush(0, 1, 100)).unwrap()
        .with_fold(fold).with_head_image_with(&meta, &crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap();
    assert!(first.root.head.pages.len() > 1, "metadata past the inline bound is a subtree of pages");
    assert_eq!(first.with_head_image_with(&meta, &crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap().write_delta(&first, Lsn(first.at().0)).unwrap().pages.len(), 1,
        "recording the same metadata again writes only the top page");
    let root = written(&first, &empty, &store).await;

    let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead).await.unwrap();
    assert_eq!(installed.head_image_with(&crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap().unwrap().snapshots().unwrap(), meta.snapshots().unwrap(),
        "the installed head restores every register snapshot the image recorded");
    assert_eq!(installed.fold(), first.fold());
    assert_eq!(installed.fold_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), first.fold_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), "replay to the same image reproduces sigma_cat");
    assert_ne!(first.fold_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), first.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap());
    let mut later = first.fold().clone();
    later.fold_raise(Timestamp(5));
    later.checkpoint_floor();
    let raised = first.with_fold(later);
    assert_ne!(raised.fold_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), first.fold_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap());
}

#[test]
fn a_never_placed_dedicated_turn_checkpoint_reopens_and_refuses_the_retired_format() {
    use crate::history::ReservationSnapshot;
    use rtdb_format_keys::log_record::reservation::{ReservationEvent, ReservationRecord};
    use rtdb_history::{Entry, Section};
    use rtdb_storage_encoding::schema::SchemaId;

    // Descriptor and reservation payload emitted by the retired mixed format at ee06f10027, the parent of H.10.
    const PRE_H10_SCHEMA: SchemaId = SchemaId([
        0xa3, 0x4d, 0xfa, 0xd0, 0x3f, 0x38, 0x9d, 0xbc, 0xd5, 0xa8, 0x10, 0xcc, 0x6e, 0x6e, 0x10, 0xde,
        0x22, 0x15, 0xc4, 0x95, 0x1a, 0xc8, 0x77, 0xa6, 0xb5, 0x2d, 0xe5, 0x2b, 0x45, 0xa7, 0x06, 0x59,
    ]);
    let pre_h10_reservation = [
        b"\x08\x00\x7a\x34\x08\x0c\x12\x20".as_slice(),
        &[b'1'; 32],
        b"\x20\xb4\x01\x2a\x08\0\0\0\0\0\0\0\0\x32\x01\0",
    ].concat();

    let bare = DbHead::genesis([1; 16]);
    let reserved = bare.fold_reservation(&ReservationRecord {
        sequence: 12,
        event: ReservationEvent::Reserved {
            principal: [b'1'; 32], lapse: 90,
            footprint: rtdb_tx_contract::reservation::Footprint::encode_all(&[]).unwrap(),
        },
    }).unwrap();
    let snapshots = reserved.snapshots().unwrap();

    let dedicated_payload = [
        b"\x0a\x31\x08\x0c\x12\x20".as_slice(),
        &[b'1'; 32],
        b"\x20\xb4\x01\x2a\x08\0\0\0\0\0\0\0\0\x20\x0c",
    ].concat();
    assert_eq!(snapshots.section(ReservationSnapshot::NAME).unwrap().bytes(), dedicated_payload);
    let inventory = crate::catalog::roots::base_inventory();
    assert_ne!(ReservationSnapshot::ID, PRE_H10_SCHEMA);
    let reopened = DbHead::restore(&snapshots, &inventory).unwrap();
    assert_eq!(reopened.reservation_register(), reserved.reservation_register());

    let mut pre_h10_sections = bare.snapshots().unwrap().sections().to_vec();
    pre_h10_sections.push(Section::from_parts("rtdb.fold.ShardPlacementSnapshot".into(), PRE_H10_SCHEMA, pre_h10_reservation));
    let pre_h10 = Entry::new(pre_h10_sections).unwrap();
    assert!(DbHead::restore(&pre_h10, &inventory).unwrap_err()
        .is(&rtdb_value::error::Kind::Unsupported(rtdb_value::error::UnsupportedKind::BehindSchema)));
}

#[tokio::test]
async fn admitted_schemas_are_restored_by_install_and_covered_by_sigma_cat() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let bare = DbHead::genesis([1; 16]);
    let inventory = crate::catalog::roots::base_inventory();
    let admission = bare.admitted_schemas().admissions(&inventory).unwrap().unwrap();
    let admitted = bare.admit_schemas(admission, &inventory).unwrap();
    let stepped = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
    let without = stepped.with_head_image_with(&bare, &crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap();
    let with = stepped.with_head_image_with(&admitted, &crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap();
    assert_ne!(with.fold_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), without.fold_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap());

    let root = written(&with, &empty, &store).await;
    let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead).await.unwrap();
    assert_eq!(installed.head_image_with(&crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap().unwrap().admitted_schemas(), admitted.admitted_schemas());
    assert_eq!(installed.fold_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), with.fold_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap());
}

#[tokio::test]
async fn a_root_is_named_by_the_cut_its_publish_names() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let catalog = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
    assert!(catalog.write_delta(&empty, Lsn(TOP_PAGE_SEQ)).is_err());
    let delta = catalog.write_delta(&empty, Lsn(1)).unwrap();
    for (key, bytes) in delta.objects().unwrap() { put_unit(&store, &key, bytes).await; }
    let root = delta.root().unwrap();
    assert_eq!(root.name, root_name(database_id(), Lsn(1)), "the flush's cut names the root, below its own Publish");
    let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead).await.unwrap();
    assert_eq!(installed.at(), Version(2));
    assert_eq!(installed.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), catalog.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), "the cut names the page without changing its digest");
}

#[test]
fn the_history_floor_trails_each_published_root_by_the_window_and_never_falls() {
    let day = std::time::Duration::from_secs(24 * 60 * 60);
    let micros = |days: i64| days * 24 * 60 * 60 * 1_000_000;
    let mut fold = FoldImage::default();
    assert_eq!(fold.read_floor(), Timestamp::MIN, "before any root, every version is live");
    fold.fold_publish(Timestamp(micros(10)), 7 * day, None);
    assert_eq!(fold.read_floor(), Timestamp(micros(3)));
    fold.fold_publish(Timestamp(micros(11)), 35 * day, None);
    assert_eq!(fold.read_floor(), Timestamp(micros(3)), "widening the window does not lower the floor");
    fold.fold_publish(Timestamp(micros(12)), day, None);
    assert_eq!(fold.read_floor(), Timestamp(micros(11)), "narrowing it raises the floor");
}

#[test]
fn a_pin_holds_the_history_floor_at_its_time_and_its_release_lets_it_rise() {
    let day = std::time::Duration::from_secs(24 * 60 * 60);
    let micros = |days: i64| days * 24 * 60 * 60 * 1_000_000;
    let mut fold = FoldImage::default();
    fold.fold_publish(Timestamp(micros(10)), day, Some(Timestamp(micros(4))));
    assert_eq!(fold.read_floor(), Timestamp(micros(4)), "the pin holds the floor below the window");
    fold.fold_publish(Timestamp(micros(20)), day, Some(Timestamp(micros(4))));
    assert_eq!(fold.read_floor(), Timestamp(micros(4)), "the floor stays at the pin while it holds");
    fold.fold_publish(Timestamp(micros(21)), day, None);
    assert_eq!(fold.read_floor(), Timestamp(micros(20)), "once released, the floor rises to the window");
}

#[test]
fn a_raise_lifts_the_history_floor_above_the_window_and_no_later_publish_lowers_it() {
    let day = std::time::Duration::from_secs(24 * 60 * 60);
    let micros = |days: i64| days * 24 * 60 * 60 * 1_000_000;
    let mut fold = FoldImage::default();
    fold.fold_publish(Timestamp(micros(10)), 7 * day, None);
    fold.fold_raise(Timestamp(micros(8)));
    assert_eq!(fold.read_floor(), Timestamp(micros(8)), "the raise lifts the floor past the window's");
    fold.fold_raise(Timestamp(micros(5)));
    assert_eq!(fold.read_floor(), Timestamp(micros(8)), "a lower raise never lowers it");
    fold.fold_publish(Timestamp(micros(11)), 7 * day, Some(Timestamp(micros(6))));
    assert_eq!(fold.read_floor(), Timestamp(micros(8)), "a later publish, pinned below, keeps the raised floor");
}

#[test]
fn an_image_records_the_floor_raised_since_the_last_one() {
    let mut fold = FoldImage::default();
    fold.fold_raise(Timestamp(7));
    assert!(!fold.records_floor(), "a raised floor is on no page yet");
    fold.checkpoint_floor();
    assert!(fold.records_floor());
    assert_eq!(fold.read_floor(), Timestamp(7));
    fold.fold_raise(Timestamp(4));
    fold.checkpoint_floor();
    assert_eq!(fold.read_floor(), Timestamp(7), "neither a lower raise nor an image lowers it");
}

fn holds(bytes: &[u8], needle: &str) -> bool { bytes.windows(needle.len()).any(|window| window == needle.as_bytes()) }

#[tokio::test]
async fn the_top_page_and_fold_metadata_hold_no_names_and_each_name_resolves_through_the_schema_page() {
    use crate::meta::{BranchTable, IndexDefinition};
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let secret = TableRef::new("public", "secret_table");
    let definition = BranchTable {
        indexes: BTreeMap::from([("secret_index".to_owned(), IndexDefinition {
            name: "secret_index".into(), column: "secret_column".into(), additional_columns: Vec::new(),
        })]),
        ..BranchTable::default()
    };
    let meta = DbHead::genesis([1; 16])
        .define(secret.clone(), definition.clone(), Timestamp::MIN).unwrap()
        .fold_control(&crate::history::control_section(&crate::sections::HistoryPin {
            name: "secret_pin".into(), time: 0, expires: 1_000, after: None, original_at: None, cursor_started: None, class: rtdb_history::history_pin::PinClass::Read,
            settling: None, account: None,
        }), 1).unwrap();
    let catalog = empty.step(Version(1), &erase_of(secret.clone(), 1)).unwrap()
        .with_head_image_with(&meta, &crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap();
    let delta = catalog.write_delta(&empty, Lsn(1)).unwrap();
    let schema = catalog.root.schema_page.pages[0];
    let valueless = rtdb_history::Entry::try_decode(&catalog.root.head.bytes).unwrap();
    assert!(valueless.sections().iter().all(|section| !crate::history::IndexHead::is_named_snapshot(section.family())),
        "the top page keeps no name-bearing register snapshot");
    assert!(valueless.section(crate::history::HeadCut::NAME).is_some(), "the top page records the head's cut");

    let names = ["secret_table", "secret_index", "secret_column", "secret_pin"];
    for (name, bytes) in &delta.pages {
        if *name == schema.name { continue; }
        for needle in names { assert!(!holds(bytes, needle), "only the schema page holds {needle}"); }
    }
    let (_, schema_bytes) = delta.pages.iter().find(|(name, _)| *name == schema.name).expect("the delta writes the schema page");
    for needle in names { assert!(holds(schema_bytes, needle), "the schema page holds {needle}"); }

    for (key, bytes) in delta.objects().unwrap() { put_unit(&store, &key, bytes).await; }
    let installed = BoundedCatalog::install(delta.root().unwrap(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead).await.unwrap();
    assert_eq!(installed.tables().collect::<Vec<_>>(), [&secret], "the top page's oid resolves to the table's name");
    assert_eq!(installed.table_catalog().entry(&secret), catalog.table_catalog().entry(&secret));
    let restored = installed.head_image_with(&crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap().unwrap();
    assert_eq!(restored.definitions().definition(&secret, restored.head().basis), Some(&definition));
    assert_eq!(restored.pins().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), ["secret_pin"]);
    assert_eq!(installed.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), catalog.top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap());
}

fn sketched(row_count: i64, hashes: &[i32]) -> TableMeta {
    let utf8 = rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Utf8);
    let mut sketch = rtdb_storage_encoding::hll::Hll::default();
    for hash in hashes { sketch.insert_hash(*hash); }
    TableMeta {
        column_types: [("name".to_owned(), utf8.clone())].into_iter().collect(),
        declared_columns: [("name".to_owned(), utf8)].into_iter().collect(),
        row_count, hlls: BTreeMap::from([("name".to_owned(), sketch.into_bytes())]), sketches_dropped: None,
        sketched: SketchGeneration::default(),
    }
}

/// `registry` with `stats` folded into the table's statistics as a flush tail that sketched rows folds them.
fn sketched_into(registry: &TableCatalog, stats: TableMeta) -> TableCatalog {
    registry.fold(&BTreeMap::from([(table(), stats)])).unwrap().with_sketches_changed(&table())
}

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

/// `catalog` as a replica holds it that installed its root after an erase punctured the table's sketch page.
fn punctured(catalog: &BoundedCatalog) -> BoundedCatalog {
    let oid = catalog.table_catalog().entry(&table()).unwrap().oid;
    let page = catalog.sketches.get(&oid).and_then(SketchImage::page).expect("the table holds a sketch page");
    let mut replica = catalog.clone();
    replica.sketches.insert(oid, SketchImage::Punctured(page));
    let mut schema = (*replica.schema).clone();
    schema.set_hlls(&table(), BTreeMap::new());
    replica.schema = Arc::new(schema);
    replica
}

async fn installed(root: ObjectRef, store: &Arc<UnitStore>) -> BoundedCatalog {
    BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead).await.unwrap()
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

/// A writer of sealed units on a fresh memory leaf, with the leaf, which holds each unit only as stored.
fn sealing_units() -> (Arc<rtdb_blob::memory::MemoryBlobStore>, Arc<rtdb_unit_store::unit_store::UnitStore>) {
    let leaf = rtdb_blob::memory::MemoryBlobStore::new("catalog-pages-sealing");
    let units = rtdb_unit_store::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
    (leaf, rtdb_unit_store::memory::publisher(&units, rtdb_unit_store::memory::WRITER_LINEAGE))
}

/// Punctures every page of the unit `key` in the keyring that sealed it, from this node, which stops serving it at once.
async fn puncture(units: &rtdb_unit_store::unit_store::UnitStore, key: &ObjectKey) {
    units.puncture_object(key, units.seal_of(key).await.unwrap()).await.unwrap();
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

#[tokio::test]
async fn one_series_update_reuses_radix_subtrees_and_matches_a_cold_writer() -> Result<()> {
    use crate::history::{InstantSeriesDelta, InstantSeriesManifest};
    use rtdb_schema::instant::Sample;
    use rtdb_read::{
        filter::{Predicate, ValidSelect},
        query::{Query, SeriesDirection, Shape},
        read::series::{Purpose, Values},
    };
    use rtdb_budget::workspace::Workspace;
    use rtdb_series::instant::{Edit, Op};
    use rtdb_schema::model::TableName;
    use {rtdb_storage_encoding::coord::{Cut, TimedCut}, rtdb_domain::scope::RowAccess};

    let media = rtdb_unit_store::memory::MemoryUnits::new();
    let store = Arc::clone(media.writer());
    let inventory = crate::catalog::roots::base_inventory();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(),
        PageCache::new(MemoryBudget::new(0)));
    let name = TableName::new("app", "docs").unwrap();
    let put = |id, value| Edit {
        table: name.clone(), place: vec![1], series_id: vec![id], key_payload: vec![3], label: vec![4],
        op: Op::Put(Sample {
            at_micros: 10, value, label: vec![4], units: [vec![id; 8]].into(),
            accepted_micros: None, expires_micros: None, expires_after_micros: None,
        }),
    };
    let genesis = DbHead::genesis([1; 16]);
    let admission = genesis.admitted_schemas().lazy_admissions_for(&inventory, |name| {
        name == InstantSeriesDelta::NAME || name == InstantSeriesManifest::NAME
    })?.unwrap();
    let cut = |at| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(at as i64) };
    const N: u8 = 128;
    let live = genesis.admit_schemas(admission, &inventory)?.advance(cut(1))?
        .apply_instant_series_delta(&InstantSeriesDelta {
            version: Version(1), registrations: vec![name.table_ref()], edits: (1..=N).map(|id| put(id, vec![id; 8])).collect(),
        })?;
    let first = empty.step(Version(1), &CatalogEvent::Advance).unwrap()
        .with_head_image_with(&live, &crate::BaseHead, &inventory)?;
    let root = written(&first, &empty, &store).await;
    let base = first.stored_series()?;
    let cold = installed(root, &store).await;
    let cold_head = cold.head_image_with(&crate::BaseHead, &inventory)?.unwrap();
    let payload = vec![171; SeriesPages::WIDTH + 41];
    let update = InstantSeriesDelta { version: Version(2), registrations: vec![], edits: vec![put(9, payload.clone())] };
    let live = live.advance(cut(2))?.apply_instant_series_delta(&update)?;
    let recovered = cold_head.advance(cut(2))?.apply_instant_series_delta(&update)?;
    let publish = |catalog: &BoundedCatalog, head: &DbHead| catalog.step(Version(2), &CatalogEvent::Advance).unwrap()
        .with_head_image_with(head, &crate::BaseHead, &inventory);
    let (projected, changes) = live.instant_series().checkpoint_values(Version(2), base.root.series_catalog.index())?;
    assert_eq!(changes.len(), 1);
    let change = &changes[&sha256(&payload)];
    assert_eq!((change.added, change.removed), (2, 0));
    let (_, unchanged) = live.instant_series().checkpoint_values(Version(2), &projected)?;
    assert!(unchanged.is_empty());
    let next = publish(&base, &live)?;
    let replayed = publish(&cold, &recovered)?;
    let before = base.root.series_catalog.pages().collect::<BTreeSet<_>>();
    let after = next.root.series_catalog.pages().collect::<BTreeSet<_>>();
    let rewritten = after.difference(&before).count();
    assert!(rewritten > 0 && rewritten <= 10 * N.ilog2() as usize);
    assert!(before.intersection(&after).count() >= before.len() - 10 * N.ilog2() as usize);
    assert_eq!(base.root.series.changes(&next.root.series).count(), 2);
    assert_eq!(next.write_delta(&base, Lsn(2))?.objects()?, replayed.write_delta(&cold, Lsn(2))?.objects()?);
    let again = next.with_head_image_with(&live, &crate::BaseHead, &inventory)?;
    assert_eq!(again.root.series_catalog.root(), next.root.series_catalog.root());
    assert_eq!(again.next_page(), next.next_page());
    let root = written(&next, &base, &store).await;
    let opened = installed(root, &store).await;
    let loaded = opened.head_image_with(&crate::BaseHead, &inventory)?.unwrap();
    let manifest = loaded.instant_series();
    let (fresh, _) = live.instant_series().checkpoint_values(Version(2), &Default::default())?;
    assert_eq!(manifest.encode_standalone()?, fresh.encode_standalone()?);
    assert_eq!(next.section_sizes().bytes(RootSection::InstantSeries), manifest.catalog_bytes());
    let mut feed = manifest.events[&Version(2)][&0].clone();
    let Op::Put(row) = &mut feed.op else { panic!() };
    manifest.materialize(Version(2), row, |_| Ok(())).await?;
    assert_eq!(row.value, payload);
    let query = Query {
        predicate: Predicate { table: name, partition_in: [vec![1]].into(), partition_prefixes: Default::default(),
            valid: ValidSelect::All, filter: None },
        shape: Shape::InstantSeries { reduction: None, direction: SeriesDirection::Ascending,
            ids: [vec![9]].into(), prefix: None, limit: 1, after: None },
        staged: Default::default(), section_after: None,
    };
    for at in [Version(1), Version(2)] {
        let expected = live.instant_series().select_samples(&query, at, Timestamp(2), RowAccess::All, None,
            |_| false, &mut Workspace::unlimited(), Purpose::Record)?;
        let actual = manifest.read_samples(&query, at, Timestamp(2), RowAccess::All, None,
            |_| false, &mut Workspace::unlimited(), Purpose::Record).await?;
        assert_eq!(actual, expected);
    }
    let id = sha256(&payload);
    let len = payload.len() as u64;
    let prefix = manifest.load_prefix(id, len, &mut Workspace::unlimited(), |_| Ok(7)).await?;
    assert_eq!(prefix.as_ref(), &payload[..7]);
    let mut wrong = SeriesPages::default();
    wrong.install([0; 32], len, 1, opened.root.series.directory(&id).unwrap().2.to_vec())?;
    wrong.attach(opened.store.series_reader());
    assert!(wrong.load_prefix([0; 32], len, |_| Ok(7)).await.is_err());
    let retained = *before.intersection(&after).next().unwrap();
    media.retire(&opened.store.key(retained)?).await.unwrap();
    assert!(BoundedCatalog::install(root, store, rtdb_keys::memory::object_name_key(),
        PageCache::new(MemoryBudget::new(0)), &crate::BaseHead).await.is_err());
    Ok(())
}

#[tokio::test]
async fn retiring_feed_and_erasing_shared_slots_releases_only_the_last_reference() -> Result<()> {
    use crate::history::{InstantSeriesDelta, InstantSeriesManifest};
    use rtdb_schema::instant::Sample;
    use rtdb_series::instant::{Edit, Op};
    use rtdb_schema::model::TableName;
    use rtdb_storage_encoding::{coord::{Cut, TimedCut}, key_id::KeyId};

    let media = rtdb_unit_store::memory::MemoryUnits::new();
    let store = Arc::clone(media.writer());
    let inventory = crate::catalog::roots::base_inventory();
    let mut base = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(),
        PageCache::new(MemoryBudget::new(0)));
    let name = TableName::new("app", "docs").unwrap();
    let put = |id, byte| Edit {
        table: name.clone(), place: vec![1], series_id: vec![id], key_payload: vec![3], label: vec![4],
        op: Op::Put(Sample {
            at_micros: 10, value: vec![byte; 8], label: vec![4], units: [vec![id; 8]].into(),
            accepted_micros: None, expires_micros: None, expires_after_micros: None,
        }),
    };
    let genesis = DbHead::genesis([1; 16]);
    let admission = genesis.admitted_schemas().lazy_admissions_for(&inventory, |name| {
        name == InstantSeriesDelta::NAME || name == InstantSeriesManifest::NAME
    })?.unwrap();
    let mut head = genesis.admit_schemas(admission, &inventory)?;
    let mut shared = None;
    for (position, count) in [(1, 4), (2, 2), (3, 1), (4, 0)] {
        let at = Version(position);
        head = head.advance(TimedCut { basis: Cut::new([1; 16], position), system_time: Timestamp(position as i64) })?;
        let mut series = head.instant_series().clone();
        if position == 1 {
            series.apply_delta(&InstantSeriesDelta { version: at, registrations: vec![name.table_ref()],
                edits: vec![put(1, 8), put(1, 9), put(2, 9)] })?;
        } else if position == 2 {
            series.apply_delta(&InstantSeriesDelta { version: at, registrations: vec![], edits: vec![put(3, 10)] })?;
            series.compact_through(at)?;
            assert!(series.check_retained_version(Version(1)).is_err());
        } else {
            series = series.close_at(at, &[KeyId::of(&[(position - 2) as u8; 8])].into())?.0;
            assert_eq!(series.erased_at(&name.table_ref()), Some(at));
        }
        let charge = series.catalog_bytes();
        series.require_room(&[put(3, 10)], charge)?;
        assert!(series.require_room(&[put(3, 10)], charge - 1).is_err());
        head = head.with_instant_series(series);
        let image = base.step(at, &CatalogEvent::Advance).unwrap().with_head_image_with(&head, &crate::BaseHead, &inventory)?;
        assert_eq!(image.section_sizes().bytes(RootSection::InstantSeries), charge);
        let root = written(&image, &base, &store).await;
        let opened = installed(root, &store).await;
        let cold = opened.head_image_with(&crate::BaseHead, &inventory)?.unwrap();
        let fresh = head.instant_series().checkpoint_values(at, &Default::default())?.0;
        assert_eq!(cold.instant_series().encode_standalone()?, fresh.encode_standalone()?);
        assert_eq!(cold.instant_series().catalog_bytes(), charge);
        let pages = &opened.root.series;
        assert_eq!(pages.contains(&sha256(&[8; 8]), 8), position == 1);
        let id = sha256(&[9; 8]);
        if count == 0 {
            assert!(!pages.contains(&id, 8));
        } else {
            assert!(pages.matches(&id, 8, count));
            let page = pages.directory(&id).unwrap().2[0];
            assert_eq!(*shared.get_or_insert(page), page);
        }
        base = image.stored_series()?;
    }
    Ok(())
}

#[test]
fn log_and_transaction_series_folds_share_times_and_radix_root() -> Result<()> {
    use crate::history::InstantSeriesDelta;
    use rtdb_schema::instant::Sample;
    use rtdb_series::instant::{Edit, Op};
    use rtdb_schema::model::TableName;
    use rtdb_storage_encoding::coord::{Cut, TimedCut};

    let inventory = crate::catalog::roots::base_inventory();
    let name = TableName::new("app", "docs").unwrap();
    let delta = InstantSeriesDelta {
        version: Version(1), registrations: vec![name.table_ref()],
        edits: vec![Edit {
            table: name, place: vec![1], series_id: vec![2],
            key_payload: vec![], label: vec![1], op: Op::Point(10),
        }],
    };
    let mut log = DbHead::genesis([1; 16]).advance(TimedCut { basis: Cut::new([1; 16], 1), system_time: Timestamp(10) })?;
    let tx = log.apply_instant_series_delta(&delta)?;
    crate::history::fold_series_section(&mut log, delta, &inventory)?;
    assert_eq!(log.instant_series(), tx.instant_series());
    assert_eq!(log.compact_below(Timestamp(11))?.instant_series().retained_floor(), Version(1));
    let root = |series: &crate::history::InstantSeriesManifest| -> Result<_> {
        let mut image = RootImage::empty(database_id());
        let (projected, changes) = series.checkpoint_values(Version(1), &Default::default())?;
        let (values, dirty) = SeriesPages::default().revised(&mut image, &series.pages, changes)?;
        Ok(series_catalog::SeriesCatalog::default().revised(&mut image, projected, &values, dirty)?.root().unwrap().digest)
    };
    assert_eq!(root(log.instant_series())?, root(tx.instant_series())?);
    Ok(())
}

#[tokio::test]
async fn cold_series_open_keeps_one_catalog_charge_across_inline_and_overflow_records() -> Result<()> {
    use crate::history::{InstantSeriesDelta, InstantSeriesManifest};
    use rtdb_schema::instant::Sample;
    use rtdb_series::instant::{Edit, Op};
    use rtdb_schema::model::TableName;
    use rtdb_storage_encoding::coord::{Cut, TimedCut};

    let store = rtdb_unit_store::memory::writer();
    let inventory = crate::catalog::roots::base_inventory();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(),
        PageCache::new(MemoryBudget::new(0)));
    let genesis = DbHead::genesis([1; 16]);
    let admission = genesis.admitted_schemas().lazy_admissions_for(&inventory, |name| {
        name == InstantSeriesDelta::NAME || name == InstantSeriesManifest::NAME
    })?.unwrap();
    let name = TableName::new("app", "docs").unwrap();
    let head = genesis.admit_schemas(admission, &inventory)?
        .advance(TimedCut { basis: Cut::new([1; 16], 1), system_time: Timestamp(1) })?
        .apply_instant_series_delta(&InstantSeriesDelta {
            version: Version(1), registrations: vec![name.table_ref()],
            edits: (0..12).map(|i| Edit {
                table: name.clone(), place: vec![1], series_id: vec![2],
                key_payload: vec![3; if i % 2 == 0 { 128 << 10 } else { 600 << 10 }],
                label: vec![4], op: Op::Point(i),
            }).collect(),
        })?;
    let image = empty.step(Version(1), &CatalogEvent::Advance).unwrap()
        .with_head_image_with(&head, &crate::BaseHead, &inventory)?;
    written(&image, &empty, &store).await;
    let price = head.instant_series().catalog_bytes();
    let base = 8192;
    let node = MemoryBudget::new(base + price + (2 << 20));
    let charged = empty.charged_to(HeadMemory::new(uuid::Uuid::from_u128(2), node.clone()));
    let (catalog, values) = series_catalog::SeriesCatalog::read(&charged.store, image.root.series_catalog.root(), base).await?;
    assert_eq!(catalog.held_bytes(), price);
    assert_eq!(node.used_bytes(), base + price);
    assert!(node.peak_bytes() < base + 2 * price);

    let local = MemoryBudget::new(2 * price);
    let mut target = RootImage::empty(SpaceId([7; 32]));
    let copy = catalog.localized(&mut target, &values, &local)?;
    assert_eq!(local.peak_bytes(), 2 * price);
    assert!(local.used_bytes() > 0 && local.used_bytes() < 2 * price);
    drop(copy);
    assert_eq!(local.used_bytes(), 0);
    drop(charged);
    assert_eq!(node.used_bytes(), 0);
    Ok(())
}

#[tokio::test]
async fn cold_series_open_settles_disjoint_retractions_to_the_reserved_head_price() -> Result<()> {
    use crate::history::{InstantSeriesDelta, InstantSeriesManifest};
    use rtdb_storage_encoding::coord::{Cut, TimedCut};
    use rtdb_schema::instant::Sample;
    use rtdb_series::instant::{Edit, Op};
    use rtdb_schema::model::TableName;

    let store = rtdb_unit_store::memory::writer();
    let inventory = crate::catalog::roots::base_inventory();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(),
        PageCache::new(MemoryBudget::new(0)));
    let genesis = DbHead::genesis([1; 16]);
    let admission = genesis.admitted_schemas().lazy_admissions_for(&inventory, |name| {
        name == InstantSeriesDelta::NAME || name == InstantSeriesManifest::NAME
    })?.unwrap();
    let name = TableName::new("app", "docs").unwrap();
    let edit = |op| Edit {
        table: name.clone(), place: vec![1], series_id: vec![2],
        key_payload: vec![3], label: vec![4], op,
    };
    let put = |at_micros| edit(Op::Put(Sample {
        at_micros, value: vec![5], label: vec![4], units: [vec![6; 8]].into(),
        accepted_micros: Some(1), expires_micros: None, expires_after_micros: None,
    }));
    let mut head = genesis.admit_schemas(admission, &inventory)?;
    for (at, edits) in [(1, vec![put(10), put(20)]), (2, vec![edit(Op::Point(10))]), (3, vec![edit(Op::Point(20))])] {
        head = head.advance(TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(at as i64) })?
            .apply_instant_series_delta(&InstantSeriesDelta {
                version: Version(at), registrations: if at == 1 { vec![name.table_ref()] } else { vec![] }, edits,
            })?;
    }
    let image = empty.step(Version(3), &CatalogEvent::Advance).unwrap()
        .with_head_image_with(&head, &crate::BaseHead, &inventory)?;
    written(&image, &empty, &store).await;
    let node = MemoryBudget::new(2 << 20);
    let charged = empty.charged_to(HeadMemory::new(uuid::Uuid::from_u128(2), node.clone()));
    let base = 8192;
    let (catalog, _) = series_catalog::SeriesCatalog::read(&charged.store, image.root.series_catalog.root(), base).await?;
    let masks = &catalog.index().series.values().next().unwrap().blocks()[0].retractions;
    assert_eq!(masks.deltas().len(), 2);
    assert_eq!(masks.deltas()[0], (Version(2), [0].into_iter().collect()));
    assert_eq!(masks.deltas()[1], (Version(3), [1].into_iter().collect()));
    assert_eq!(catalog.held_bytes(), head.instant_series().catalog_bytes());
    assert_eq!(node.used_bytes(), base + catalog.held_bytes());
    assert!(node.peak_bytes() > node.used_bytes());
    Ok(())
}

#[tokio::test]
async fn cold_open_enforces_head_memory_before_decompressing_series_blocks() -> Result<()> {
    use crate::history::{InstantSeriesDelta, InstantSeriesManifest};
    use rtdb_schema::instant::Sample;
    use rtdb_series::instant::{Edit, Op};
    use rtdb_schema::model::TableName;
    use rtdb_storage_encoding::coord::{Cut, TimedCut};

    let media = rtdb_unit_store::memory::MemoryUnits::new();
    let store = Arc::clone(media.writer());
    let inventory = crate::catalog::roots::base_inventory();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(),
        PageCache::new(MemoryBudget::new(4 << 20)));
    let name = TableName::new("app", "docs").unwrap();
    let label = vec![b'a'; 1024];
    let put = |at_micros, label: Vec<u8>| Edit {
        table: name.clone(), place: vec![1], series_id: vec![2], key_payload: vec![3], label: label.clone(),
        op: Op::Put(Sample {
            at_micros, value: vec![1; 8], label, units: [vec![1; 8]].into(),
            accepted_micros: None, expires_micros: None, expires_after_micros: None,
        }),
    };
    let genesis = DbHead::genesis([1; 16]);
    let admission = genesis.admitted_schemas().lazy_admissions_for(&inventory, |name| {
        name == InstantSeriesDelta::NAME || name == InstantSeriesManifest::NAME
    })?.unwrap();
    let mut head = genesis.admit_schemas(admission, &inventory)?
        .advance(TimedCut { basis: Cut::new([1; 16], 1), system_time: Timestamp(1) })?
        .apply_instant_series_delta(&InstantSeriesDelta {
            version: Version(1), registrations: vec![name.table_ref()],
            edits: (0..512).map(|i| put(i, label.clone())).collect(),
        })?
        .advance(TimedCut { basis: Cut::new([1; 16], 2), system_time: Timestamp(2) })?
        .apply_instant_series_delta(&InstantSeriesDelta {
            version: Version(2), registrations: vec![], edits: vec![put(512, vec![1])],
        })?;
    let mut series = head.instant_series().clone();
    series.compact_through(Version(2))?;
    head = head.with_instant_series(series);
    let image = empty.step(Version(2), &CatalogEvent::Advance).unwrap()
        .with_head_image_with(&head, &crate::BaseHead, &inventory)?;
    let root = written(&image, &empty, &store).await;

    let roomy = MemoryBudget::new(8 << 20);
    let opened = BoundedCatalog::install_charged(
        root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)),
        &crate::BaseHead, HeadMemory::new(uuid::Uuid::from_u128(2), Arc::clone(&roomy)),
    ).await?;
    let resident = opened.root.held_bytes();
    assert_eq!(roomy.used_bytes(), resident);
    // Above both page fetch scratch (3 * 256 KiB) and final resident bytes,
    // yet below the decompressed block + scratch bound (~2.8 MiB).
    let tight_limit = resident.max(1 << 20);
    assert!(tight_limit < 2 << 20);
    drop(opened);
    assert_eq!(roomy.used_bytes(), 0);

    let tight = MemoryBudget::new(tight_limit);
    let err = BoundedCatalog::install_charged(
        root, store, rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)),
        &crate::BaseHead, HeadMemory::new(uuid::Uuid::from_u128(2), Arc::clone(&tight)),
    ).await.unwrap_err();
    assert_eq!(err.code, rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED);
    assert_eq!(tight.used_bytes(), 0);
    Ok(())
}

#[tokio::test]
async fn live_writer_checkpoints_retain_compacted_series_floor_and_stay_incremental() -> Result<()> {
    use crate::history::{InstantSeriesDelta, InstantSeriesManifest};
    use rtdb_schema::instant::Sample;
    use rtdb_series::instant::{Edit, Op};
    use rtdb_schema::model::TableName;
    use rtdb_storage_encoding::coord::{Cut, TimedCut};

    let media = rtdb_unit_store::memory::MemoryUnits::new();
    let store = Arc::clone(media.writer());
    let inventory = crate::catalog::roots::base_inventory();
    let name = TableName::new("app", "docs").unwrap();
    let put = |id: u8, at_micros: i64| Edit {
        table: name.clone(), place: vec![1], series_id: vec![id], key_payload: vec![3], label: vec![4],
        op: Op::Put(Sample {
            at_micros, value: vec![id; 8], label: vec![4], units: [vec![id; 8]].into(),
            accepted_micros: None, expires_micros: None, expires_after_micros: None,
        }),
    };
    let genesis = DbHead::genesis([1; 16]);
    let admission = genesis.admitted_schemas().lazy_admissions_for(&inventory, |name| {
        name == InstantSeriesDelta::NAME || name == InstantSeriesManifest::NAME
    })?.unwrap();
    let cut = |at, time| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(time) };
    const N: u8 = 64;
    let meta = genesis.admit_schemas(admission, &inventory)?
        .advance(cut(1, 10))?
        .apply_instant_series_delta(&InstantSeriesDelta {
            version: Version(1), registrations: vec![name.table_ref()],
            edits: (1..=N).map(|id| put(id, 10)).collect(),
        })?;
    let mut head = crate::HeadState::empty(
        database_id(), meta, &store, PageCache::new(MemoryBudget::new(4 << 20)),
        rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys(),
    );
    // Raise the read floor ahead of upcoming commits, then verify repeated
    // checkpoints persist compaction on the live head even when the floor does not move.
    let raised = Arc::new(head.catalog().with_floor_raised(Timestamp(100)));
    head = head.with_catalog(raised);
    assert_eq!(head.meta.instant_series().retained_floor(), Version(1));
    let image1 = head.catalog().step(Version(1), &CatalogEvent::Advance).unwrap()
        .with_head_image_with(&head.meta, &crate::BaseHead, &inventory)?;
    head = head.with_checkpoint_image(&image1.stored_series()?, Timestamp(10), std::time::Duration::ZERO, None);

    for (version, time, series_id) in [(2u64, 20i64, 1u8), (3, 30, 2), (4, 40, 3)] {
        let next_meta = head.meta.advance(cut(version, time))?
            .apply_instant_series_delta(&InstantSeriesDelta {
                version: Version(version), registrations: vec![], edits: vec![put(series_id, time)],
            })?;
        head = head.with_meta(Arc::new(next_meta));
        let before = head.catalog().root.series_catalog.pages().collect::<BTreeSet<_>>();
        let image = head.catalog().step(Version(version), &CatalogEvent::Advance).unwrap()
            .with_head_image_with(&head.meta, &crate::BaseHead, &inventory)?;
        let after = image.root.series_catalog.pages().collect::<BTreeSet<_>>();
        let rewritten = after.difference(&before).count();
        // Version 2 retires all N feed edits of the initial batch at version 1; later checkpoints retire one edit and rewrite O(log N).
        if version >= 3 {
            assert!(rewritten > 0 && rewritten <= 10 * N.ilog2() as usize, "rewrote {rewritten} of {} pages", before.len());
        } else {
            assert!(rewritten > 0 && rewritten < before.len(), "rewrote {rewritten} of {} pages", before.len());
        }
        head = head.with_checkpoint_image(&image.stored_series()?, Timestamp(time), std::time::Duration::ZERO, None);
        assert_eq!(head.meta.instant_series().retained_floor(), Version(version));
        assert!(!head.meta.instant_series().needs_compact_below(head.catalog().fold().read_floor()));
        assert!(head.meta.instant_series().compact_below(head.catalog().fold().read_floor())?.is_none());
        let prior = head.catalog().root.series_catalog.index();
        let (again, changes) = head.meta.instant_series().checkpoint_values(Version(version), prior)?;
        assert!(changes.is_empty());
        assert!(again.records_since(prior)?.is_empty());
        let (key, packed) = prior.series.iter().find(|(key, _)| key.series_id == [series_id]).unwrap();
        assert_eq!(packed.blocks().len(), 1);
        assert_eq!(packed.blocks()[0].row_count, 2);
        assert!(Arc::ptr_eq(&packed.blocks()[0].bytes, &again.series[key].blocks()[0].bytes));
    }

    // Advancing the read floor via normal publication also compacts the live head once.
    let next_meta = head.meta.advance(cut(5, 150))?
        .apply_instant_series_delta(&InstantSeriesDelta {
            version: Version(5), registrations: vec![], edits: vec![put(4, 150)],
        })?;
    head = head.with_meta(Arc::new(next_meta));
    let image5 = head.catalog().step(Version(5), &CatalogEvent::Advance).unwrap()
        .with_head_image_with(&head.meta, &crate::BaseHead, &inventory)?;
    head = head.with_checkpoint_image(&image5.stored_series()?, Timestamp(150), std::time::Duration::ZERO, None);
    assert_eq!(head.meta.instant_series().retained_floor(), Version(4));
    let next_meta = head.meta.advance(cut(6, 200))?
        .apply_instant_series_delta(&InstantSeriesDelta {
            version: Version(6), registrations: vec![], edits: vec![put(5, 200)],
        })?;
    head = head.with_meta(Arc::new(next_meta));
    let image6 = head.catalog().step(Version(6), &CatalogEvent::Advance).unwrap()
        .with_head_image_with(&head.meta, &crate::BaseHead, &inventory)?;
    head = head.with_checkpoint_image(&image6.stored_series()?, Timestamp(200), std::time::Duration::ZERO, None);
    assert_eq!(head.meta.instant_series().retained_floor(), Version(5));
    assert!(head.meta.instant_series().compact_below(head.catalog().fold().read_floor())?.is_none());
    Ok(())
}
