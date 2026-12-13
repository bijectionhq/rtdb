use rtdb_format::log_record::shard::PlaceRange;
use rtdb_store::ObjectRead;

use rtdb_seal::layout::FIXED;
use {rtdb_budget::memory::MemoryBudget, crate::catalog::publish::Publication};

use super::*;
use super::sketch_images::SketchImage;
use crate::history::DbHead;
use rtdb_value::schema::Schema as _;
use crate::catalog::TableMeta;

#[test]
fn catalog_page_and_root_keys_preserve_persisted_bytes() {
    let database = uuid::Uuid::from_bytes(std::array::from_fn(|index| index as u8));
    let space = super::database_id(database);
    assert_eq!(hex(&shard_catalog_id(space, ShardId(7)).0),
        "7288396f292adede8184e7993fde6dbb39d09188e5f2cb26560bccfd1e51765f");
    let page = ObjectName { space: space.into(), seq: 5 };
    assert_eq!(page_key(&page).unwrap().as_str(),
        "catalog/c6c0b7123312536c562d38ab19a48f203ed08715d546fbf282df786630b5e49e/0000000000000005");
    let root = root_ref(database, Lsn(5), [6; 32]);
    assert_eq!(root_key(&root, &rtdb_keys::memory::object_name_key()).unwrap().as_str(),
        "catalog/c6c0b7123312536c562d38ab19a48f203ed08715d546fbf282df786630b5e49e/c000000000000005-9586a62c02708e0de75f14839515d69efe3ea8b91dda8baf08b8a384becbdcf0");
}

fn database_id() -> SpaceId { SpaceId([3; 32]) }
fn table() -> TableRef { TableRef::new("public", "docs") }
/// The registry the database's allocator would hold once transactions had written each table these tests name.
fn registry() -> TableCatalog {
    TableCatalog::default().with_entries_for(["docs", "other", "archive", "still_live", "secret_table", "later"]
        .map(|name| TableRef::new("public", name))).unwrap()
}
fn oid(table: &TableRef) -> u32 { registry().entry(table).unwrap().oid }
fn output(seq: u64) -> ObjectRef {
    let producer = uuid::Uuid::from_u128(0x11000000_0000_4000_8000_000000000002);
    ObjectRef {
        name: rtdb_value::object::PhysicalObjectName { database_id: producer, sequence: seq }.history_name(),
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
        trie_key: Some(rtdb_format::table_keys::TrieKey::l0(rtdb_value::coord::Version(seq)).unwrap().to_string()),
        ..Default::default()
    }
}

#[test]
fn a_catalog_leaf_refuses_a_missing_or_malformed_file_coordinate() {
    for trie_key in [None, Some("invalid".to_owned())] {
        let file = publication::File { trie_key, ..l0(100) };
        let leaf = LeafPage { live: vec![file.descriptor_body()], life: Vec::new() };
        assert!(leaf.into_leaf(&table()).is_err());
    }
}
fn flush(lo: u64, hi: u64, out: u64) -> CatalogEvent { flush_of(oid(&table()), lo, hi, out) }
/// [`flush`] into the table `table_oid` names.
fn flush_of(table_oid: u32, lo: u64, hi: u64, out: u64) -> CatalogEvent {
    let publication = Publication { table_oid, base: Lsn(hi), inputs: vec![], tail: Some((Version(lo), Version(hi))),
        outputs: vec![output(out)], drop_markers_below: None, absorbs_erase: None, horizon: None };
    CatalogEvent::Publish(crate::catalog::PublishRecord::new(&publication, vec![l0(out)]).unwrap())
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
            tail: None, outputs: vec![output(out)], drop_markers_below: None, absorbs_erase: None, horizon,
        };
        PublishRecord::new(&publication, vec![l0(out)]).unwrap()
    };
    let horizon = Some(Timestamp(3));
    let incomplete = compact(7, &[1], 3, horizon);
    let refusal = Decision::HorizonInputMissing(output(2).name);
    assert_eq!(catalog.decide(Version(8), &incomplete), refusal);
    assert_eq!(catalog.decide(Version(8), &compact(7, &[1, 2], 3, horizon)), Decision::Applied);
    assert_eq!(catalog.decide(Version(8), &compact(6, &[1], 3, horizon)), Decision::Applied);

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
    let rewrite = |base, inputs: &[u64]| PublishRecord::new(&Publication {
        table_oid: oid(&table()), base: Lsn(base), inputs: inputs.iter().map(|&seq| output(seq).name).collect(),
        tail: None, outputs: vec![output(3)], drop_markers_below: None,
        absorbs_erase: None, horizon: Some(Timestamp(17)),
    }, vec![l0(3)]).unwrap().certify_pruning().unwrap();
    assert_eq!(before.pruned_through(&table()), None);
    assert_eq!(before.step(Version(8), &CatalogEvent::Publish(rewrite(6, &[1]))).unwrap_err(),
        CatalogRefusal(Decision::HorizonInputMissing(output(2).name)));

    let unflushed = before.step(Version(8), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(8) }).unwrap();
    assert_eq!(unflushed.decide(Version(9), &rewrite(7, &[1, 2])), Decision::HorizonUnflushed);

    let after = before.step(Version(8), &CatalogEvent::Publish(rewrite(7, &[1, 2]))).unwrap();
    let root = written(&after, &empty, &store).await;
    let installed = BoundedCatalog::install(root, store, names, PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead).await.unwrap();
    assert_eq!(installed.pruned_through(&table()), Some(Timestamp(17)));
    assert_eq!(installed.reincarnate(SpaceId([4; 32]), Version(8)).pruned_through(&table()), None);
}

fn catalog_fixture_event(seed: u64, at: u64) -> CatalogEvent {
    let first = 1 + seed * 8;
    let second = first + 1;
    let compacted = first + 2;
    let merged = first + 3;
    let (base, inputs, outputs, tail, witness, prune) = match at {
        4 => (0, vec![], vec![first, second], Some((0, 3)), None, None),
        5..=7 => (4, vec![first], vec![compacted], None, None, None),
        8 => return crate::catalog::Taint::erased(Version(at), rtdb_value::timestamp::Timestamp(0), vec![(table(), rtdb_value::id::Iid([0; 16]), 0)]).0.remove(0),
        9 => (4, vec![second], vec![merged], None, None, None),
        10 => (5, vec![second, compacted], vec![merged], None, Some(7), None),
        11 | 17 => (5, vec![second, compacted], vec![merged], None, Some(8), None),
        12 => return CatalogEvent::TableFloor { table: table(), through: Version(3) },
        13 => (11, vec![], vec![first + 4], Some((1, 3)), None, None),
        14 | 15 => (13, vec![merged], vec![], None, None, Some(3 + seed % 2)),
        _ => panic!("Invalid catalog fixture position {at}"),
    };
    let publication = Publication {
        table_oid: oid(&table()), base: Lsn(base), inputs: inputs.into_iter().map(|seq| output(seq).name).collect(),
        outputs: outputs.iter().copied().map(output).collect(), tail: tail.map(|(lo, hi)| (Version(lo), Version(hi))),
        drop_markers_below: prune.map(Version), absorbs_erase: witness.map(Version), horizon: None,
    };
    let mut descriptors: Vec<_> = outputs.into_iter().map(l0).collect();
    if at == 7 { descriptors[0].data.as_mut().unwrap().length = Some(2); }
    CatalogEvent::Publish(PublishRecord::new(&publication, descriptors).unwrap())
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
        let [seed, position, outcome, expected_live, expected_removed, flushed, floor, retired]: [&str; 8] = fields.try_into().unwrap();
        let seed = seed.parse().unwrap();
        let position = position.parse().unwrap();
        if current_seed != Some(seed) {
            catalog = empty.clone();
            current_seed = Some(seed);
        }
        let decision = if matches!(position, 16 | 18) {
            let mut next = catalog.clone();
            let at = Version(position);
            next.retire_table(&table(), TableRetirement { at, as_of: Timestamp(position as i64) })
                .map(|()| {
                    next.root.at = at;
                    next
                })
        } else {
            catalog.step(Version(position), &catalog_fixture_event(seed, position))
        };
        assert_eq!(decision.is_ok(), outcome == "applied", "seed {seed}, position {position}");
        if let Ok(next) = decision { catalog = next; }
        let view = catalog.tables.table_cat(&table(), &catalog.store, &catalog.cache).unwrap();
        let live = view.live().map(|file| file.object.name.seq.to_string()).collect::<Vec<_>>().join(",");
        let removed = view.life().filter_map(|(name, life)| life.removed.map(|cut| format!("{}@{}", name.seq, cut.0)))
            .collect::<Vec<_>>().join(",");
        let retired_at = view.retired.map_or_else(|| "-".to_owned(), |retirement| retirement.at.0.to_string());
        assert_eq!([live.as_str(), removed.as_str(), &view.flushed.0.to_string(), &view.floor.0.to_string(), retired_at.as_str()],
            [expected_live, expected_removed, flushed, floor, retired], "seed {seed}, position {position}");
    }
}

/// Writes `catalog`'s root as a writer does: its sketch pages first, then the delta since `since`.
/// Publishes `bytes` as the unit `key`, sealed, as a writer stores a catalog page, and answers what was stored.
async fn put_unit(store: &Arc<UnitStore>, key: &ObjectKey, bytes: Bytes) -> rtdb_unit_store::StoredUnit {
    let name = rtdb_unit_store::unit_name::UnitName::new(key.clone()).unwrap();
    store.put_unit(&name, &FIXED, bytes).await.unwrap()
}

async fn written(catalog: &BoundedCatalog, since: &BoundedCatalog, store: &Arc<UnitStore>) -> ObjectRef {
    let catalog = &catalog.with_sealed_sketches(store.as_ref()).await.unwrap();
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
        crate::catalog::Taint::erased(at, rtdb_value::timestamp::Timestamp(0), vec![(table(), rtdb_value::id::Iid([0; 16]), 0)]).0.remove(0)
    };
    let erased = catalog.step(Version(5), &erase(Version(5))).unwrap();
    let digest = erased.top_digest(rtdb_value::coord::Lsn(0)).unwrap();
    for (admitted, claimed) in [(Version(4), Version(4)), (Version(6), Version(4)), (Version(6), Version(7))] {
        assert_eq!(erased.step(admitted, &erase(claimed)).unwrap_err().0,
            Decision::InvalidErasurePosition { erase: claimed, applying: admitted, catalog: Version(5) });
    }
    assert_eq!(erased.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), digest);
    assert_eq!(erased.last_erase(&table()), Some(Version(5)));
    let replayed = erased.step(Version(5), &erase(Version(5))).unwrap();
    assert_eq!(replayed.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), digest);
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

    let event = crate::catalog::Taint::erased(Version(3), rtdb_value::timestamp::Timestamp(0), vec![(table(), rtdb_value::id::Iid([0; 16]), 0)]).0.remove(0);
    for before in [resident, cached] {
        let erased = before.step(Version(3), &event).unwrap();
        assert_eq!(before.tries(&table()).await.unwrap().files().iter().map(|file| file.tainted).collect::<Vec<_>>(), [false]);
        assert_eq!(erased.resident_tries(&table()).unwrap().files().iter().map(|file| file.tainted).collect::<Vec<_>>(), [true]);
        assert_eq!(erased.tries(&table()).await.unwrap().files().iter().map(|file| file.tainted).collect::<Vec<_>>(), [true]);
    }
}

#[test]
fn cached_pages_are_charged_to_the_budget_and_a_full_budget_evicts_instead_of_refusing() {
    let budget = MemoryBudget::new(10);
    let cache = PageCache::new(budget.scope_with_limit(8));
    let page = |seq| {
        let page = output(seq);
        read::CacheKey { page: PageRef { name: page.name, digest: page.digest }, lineage: [0; 32] }
    };
    let body = || Arc::new(TableBody { cat: TableCat::default(), leaves: OrdMap::new(), masks: OrdMap::new() });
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

#[test]
fn page_cache_entries_are_scoped_to_the_lineage_and_page_reference() {
    let cache = PageCache::new(MemoryBudget::new(1));
    let table_page = output(7);
    let page = PageRef { name: table_page.name, digest: table_page.digest };
    let original = read::CacheKey { page, lineage: [1; 32] };
    let other_lineage = read::CacheKey { page, lineage: [2; 32] };
    let other_digest = read::CacheKey { page: PageRef { digest: [9; 32], ..page }, lineage: [1; 32] };
    let make_body = || Arc::new(TableBody { cat: TableCat::default(), leaves: OrdMap::new(), masks: OrdMap::new() });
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
    assert_eq!(published.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), root.digest);
    assert!(!published.is_resident(&table()));
    let installed = BoundedCatalog::install(root, store, names, cache, &crate::BaseHead).await.unwrap();
    let loaded = installed.load_resident(&table()).await.unwrap().unwrap();
    let same = published.load_resident(&table()).await.unwrap().unwrap();
    assert!(Arc::ptr_eq(&loaded, &same));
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
    assert_eq!(opened_again.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), root.digest);
    assert!(!opened_again.is_resident(&table()));
    assert!(cache.retained_bytes() > 0);
    assert_eq!(cache.retained_bytes(), budget.used_bytes());

    let wrong_lineage = ObjectNameKey::derive(&[2; 32]).unwrap();
    assert!(BoundedCatalog::install(root, store.clone(), wrong_lineage, Arc::clone(&cache), &crate::BaseHead).await.is_err());

    let schema = first.root.schema_page.page.unwrap();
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
            drop_markers_below: None, absorbs_erase: None, horizon: None,
        };
        CatalogEvent::Publish(crate::catalog::PublishRecord::new(&publication, vec![file]).unwrap())
    };
    let first = empty.step(Version(2), &publish(100, Lsn(1), Some((Version(0), Version(1))), vec![])).unwrap();
    let replaced = first.step(Version(3), &publish(101, Lsn(2), None, vec![output(100).name])).unwrap();
    for (delta, sequence) in [
        (first.write_delta(&empty, Lsn(1)).unwrap(), 100),
        (replaced.write_delta(&first, Lsn(2)).unwrap(), 101),
    ] {
        let root = delta.root().unwrap();
        let graph = delta.life_edges(&crate::BaseHead).unwrap();
        let table = &graph[&root.name][0].name;
        let leaf = &graph[table][0].name;
        assert_eq!(graph[leaf], [
            PageRef { name: output(sequence).name, digest: output(sequence).digest }.edge(),
            PageRef { name: output(sequence + 1_000).name, digest: output(sequence + 1_000).digest }.edge(),
        ]);
    }
}

#[test]
fn catalog_delta_life_edges_retain_fold_metadata_pages_across_deltas() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)));
    let catalog = empty.with_head_image_with(&DbHead::genesis([1; 16]), &crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap();
    let first = catalog.write_delta(&empty, Lsn(1)).unwrap();
    let second = catalog.write_delta(&catalog, Lsn(2)).unwrap();
    let first_edges = first.life_edges(&crate::BaseHead).unwrap();
    let second_edges = second.life_edges(&crate::BaseHead).unwrap();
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
    let edges = delta.life_edges(&crate::BaseHead).unwrap();
    let root = delta.root().unwrap();
    let child = edges[&root.name][0].name;
    for changed in [root.name, child] {
        let mut delta = delta.clone();
        let (_, bytes) = delta.pages.iter_mut().find(|(name, _)| *name == changed).unwrap();
        *bytes = Bytes::from_static(b"another page");
        assert_eq!(delta.life_edges(&crate::BaseHead).unwrap_err().code, crate::errors::CORRUPT_PAGE);
    }
}

#[tokio::test]
async fn catalog_delta_and_install_refuse_valid_top_bytes_in_another_physical_scope() -> Result<()> {
    let store = rtdb_unit_store::memory::writer();
    let names = rtdb_keys::memory::object_name_key();
    let cache = PageCache::new(MemoryBudget::new(0));
    let empty = BoundedCatalog::empty(database_id(), registry(), Arc::clone(&store), names.clone(), Arc::clone(&cache));
    let original = empty.write_delta(&empty, Lsn(1))?;
    for wrong in [root_name(SpaceId([4; 32]), Lsn(1)), ObjectName { space: database_id().into(), seq: 1 }] {
        let mut delta = original.clone();
        delta.pages.last_mut().unwrap().0 = wrong;
        let root = delta.root().unwrap();
        assert_eq!(delta.life_edges(&crate::BaseHead).unwrap_err().code, crate::errors::CORRUPT_PAGE);
        for (key, bytes) in delta.objects()? {
            store.put_unit(&rtdb_unit_store::unit_name::UnitName::new(key)?, &FIXED, bytes).await?;
        }
        let error = BoundedCatalog::install(root, Arc::clone(&store), names.clone(), Arc::clone(&cache), &crate::BaseHead).await.unwrap_err();
        assert_eq!(error.code, crate::errors::CORRUPT_PAGE);
    }
    Ok(())
}

#[tokio::test]
async fn catalog_history_floor_is_monotone_and_scoped_to_its_table() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(
        database_id(),
        registry(),
        store.clone(),
        rtdb_keys::memory::object_name_key(),
        PageCache::new(MemoryBudget::new(1 << 20)),
    );
    let retained = table();
    let other = TableRef::new("public", "archive");
    let catalog = empty
        .step(
            Version(1),
            &CatalogEvent::BatchTouch {
                tables: vec![other.clone()],
                at: Version(1),
            },
        )
        .unwrap()
        .step(
            Version(3),
            &CatalogEvent::TableFloor {
                table: retained.clone(),
                through: Version(2),
            },
        )
        .unwrap()
        .step(
            Version(4),
            &CatalogEvent::TableFloor {
                table: retained.clone(),
                through: Version(1),
            },
        )
        .unwrap();

    let future_cut = CatalogEvent::TableFloor { table: retained.clone(), through: Version(6) };
    assert_eq!(catalog.step(Version(5), &future_cut).unwrap_err(),
        CatalogRefusal(Decision::FloorBeyondCut { floor: Version(6), at: Version(5) }));
    let catalog = catalog.step(Version(5), &CatalogEvent::Advance).unwrap();
    assert_eq!(catalog.at(), Version(5));
    let root = written(&catalog, &empty, &store).await;
    let restored = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead)
        .await
        .unwrap();
    for view in [&catalog, &restored] {
        assert_eq!(view.history_floor(&retained), Some(Version(2)));
        assert_eq!(view.history_floor(&other), Some(Version(0)));
    }
}

struct NeverReadsSketches;

#[async_trait::async_trait]
impl OutputSketches for NeverReadsSketches {
    async fn read(
        &self, _: &UnitStore, _: &Arc<MemoryBudget>, _: &rtdb_format::table_keys::TableSlug, _: &publication::File,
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
        drop_markers_below: None,
        absorbs_erase: None, horizon: None,
    };
    let live = CatalogEvent::Publish(crate::catalog::PublishRecord::new(&live, vec![l0(200)]).unwrap());
    let mut catalog = empty
        .step(Version(2), &flush(0, 1, 100)).unwrap()
        .step(Version(3), &live).unwrap();
    catalog.retire_table(&table(), TableRetirement { at: Version(4), as_of: Timestamp(0) }).unwrap();
    catalog.root.at = Version(4);
    let root = written(&catalog, &empty, &store).await;
    let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)), &crate::BaseHead).await.unwrap();
    assert!(!installed.is_resident(&table()));
    assert!(!installed.is_resident(&live_table));
    let retired = output(100).name;
    let visible = output(200).name;

    let names = CatalogEvent::Removed(vec![retired, visible]);
    let refused = installed.step_loaded(Version(5), &names, &NeverReadsSketches).await.unwrap().unwrap_err();
    assert_eq!(refused, CatalogRefusal(Decision::RemovedLive(visible)));
    assert_eq!(installed.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), root.digest);
    let prior = installed.load_resident(&table()).await.unwrap().unwrap();
    assert!(prior.cat.life_of(&retired).is_some());

    let names = CatalogEvent::Removed(vec![retired]);
    let removed = installed.step_loaded(Version(5), &names, &NeverReadsSketches).await.unwrap().unwrap();
    let current = removed.load_resident(&table()).await.unwrap().unwrap();
    assert!(current.cat.life_of(&retired).is_none());
    assert!(!removed.is_resident(&live_table));
    assert_eq!(removed.at(), Version(5));
    assert!(removed.names_any_life(&[retired]).is_err(), "a table whose leaves are not resident cannot be judged");
    let mut resident = removed.clone();
    for table in [table(), live_table.clone()] {
        resident.tables.get_mut(&table).unwrap().body = removed.load_resident(&table).await.unwrap();
    }
    assert_eq!(resident.names_any_life(&[retired]), Ok(false), "a repeated removal changes nothing");
    assert_eq!(resident.names_any_life(&[visible]), Ok(true));
}

#[tokio::test]
async fn an_installed_root_restores_the_catalog_and_a_delta_rewrites_only_changed_pages() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), Arc::clone(&cache));
    let first = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(1) }).unwrap()
        .step(Version(2), &flush(0, 1, 100)).unwrap();
    let root = written(&first, &empty, &store).await;

    let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead).await.unwrap();
    assert_eq!(installed.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), first.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), "PR-1: the image round-trips");
    assert_eq!(installed.l0_count(&table()), 1);
    let CatalogEvent::Publish(next) = flush(1, 2, 101) else { unreachable!() };
    assert_eq!(installed.decide(Version(3), &next), Decision::NotResident(table()));
    assert!(installed.resident_tries(&table()).is_none(), "an installed table's leaves are read only on demand");
    let tries = installed.tries(&table()).await.unwrap();
    assert_eq!(tries.files().len(), 1);
    assert_eq!(tries.files()[0].descriptor.as_ref(), &l0(100), "a leaf page keeps the descriptor a file was published with");

    let second = installed.step(Version(3), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(3) }).unwrap()
        .step(Version(4), &flush(1, 3, 101)).unwrap();
    let delta = second.write_delta(&installed, Lsn(4)).unwrap();
    assert_eq!(delta.pages.len(), 3, "one changed leaf, its table page and the top page");
    assert!(second.image_complete(Version(4)));
    assert!(!second.step(Version(5), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(5) }).unwrap().image_complete(Version(5)));
}

#[tokio::test]
async fn a_fork_child_writes_only_the_pages_changed_since_the_fork_under_its_own_database_id() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let other = TableRef::new("public", "other");
    let parent = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![table(), other.clone()], at: Version(1) }).unwrap()
        .step(Version(2), &flush(0, 1, 100)).unwrap();
    let root = written(&parent, &empty, &store).await;

    let child = SpaceId([4; 32]);
    let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead).await.unwrap();
    let forked = installed.reincarnate(child, Version(2));
    installed.tries(&table()).await.unwrap();
    let unchanged = forked.write_delta(&forked, Lsn(2)).unwrap();
    assert_eq!(unchanged.pages.iter().map(|(name, _)| *name).collect::<Vec<_>>(), [root_name(child, Lsn(2))],
        "an untouched fork writes only its top page");

    let loaded = BoundedCatalog { cache: Arc::clone(&installed.cache), ..forked.clone() };
    let next = loaded.step(Version(3), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(3) }).unwrap()
        .step(Version(4), &flush(1, 3, 101)).unwrap();
    let delta = next.write_delta(&forked, Lsn(4)).unwrap();
    assert_eq!(delta.pages.len(), 3, "the changed leaf, its table page and the top page");
    assert!(delta.pages.iter().all(|(name, _)| name.space == rtdb_value::object::ObjectSpace::from(child)), "the child names every page it writes");
    for (key, bytes) in delta.objects().unwrap() { put_unit(&store, &key, bytes).await; }

    let reopened = BoundedCatalog::install(delta.root().unwrap(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead).await.unwrap();
    assert_eq!(reopened.database_id(), child);
    assert_eq!(reopened.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), next.top_digest(rtdb_value::coord::Lsn(0)).unwrap());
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
    let first = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(1) }).unwrap()
        .step(Version(2), &flush(0, 1, 100)).unwrap();
    let first_delta = first.write_delta(&empty, Lsn(first.at().0)).unwrap();
    let root = written(&first, &empty, &store).await;
    let reach = |root, cache| read::reachable_pages(root, store.clone(), rtdb_keys::memory::object_name_key(), cache, &crate::BaseHead).try_collect::<std::collections::BTreeSet<_>>();
    let pages: std::collections::BTreeSet<_> = first_delta.objects().unwrap().into_iter().map(|(key, _)| key).collect();
    assert_eq!(reach(root, PageCache::new(MemoryBudget::new(0))).await.unwrap(), pages, "a fresh walk reads table pages from the store");

    let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead).await.unwrap();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let installed = BoundedCatalog { cache: Arc::clone(&cache), ..installed };
    installed.tries(&table()).await.unwrap();
    let second = installed.step(Version(3), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(3) }).unwrap()
        .step(Version(4), &flush(1, 3, 101)).unwrap();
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

#[tokio::test]
async fn one_top_page_is_named_apart_under_two_lineages_and_reached_only_under_its_own() {
    use futures::TryStreamExt as _;
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let (one, two) = (ObjectNameKey::derive(&[1; 32]).unwrap(), ObjectNameKey::derive(&[2; 32]).unwrap());
    let empty = |names| BoundedCatalog::empty(database_id(), registry(), store.clone(), names, PageCache::new(MemoryBudget::new(1 << 20)));
    let delta = |names: &ObjectNameKey| {
        let empty = empty(names.clone());
        let flushed = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(1) }).unwrap()
            .step(Version(2), &flush(0, 1, 100)).unwrap();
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
async fn a_compaction_root_retires_its_inputs_and_the_pages_it_rewrote_and_adds_its_output() {
    use futures::TryStreamExt as _;
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), Arc::clone(&cache));
    let first = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(1) }).unwrap()
        .step(Version(2), &flush(0, 1, 100)).unwrap()
        .step(Version(3), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(3) }).unwrap()
        .step(Version(4), &flush(1, 3, 101)).unwrap();
    let first_root = written(&first, &empty, &store).await;
    let compaction = Publication { table_oid: oid(&table()), base: Lsn(4), inputs: vec![output(100).name, output(101).name], tail: None,
        outputs: vec![output(102)], drop_markers_below: None, absorbs_erase: None, horizon: None };
    let second = first.step(Version(5), &CatalogEvent::Publish(crate::catalog::PublishRecord::new(&compaction, vec![l0(102)]).unwrap())).unwrap();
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

#[test]
fn removed_refuses_a_live_name_and_leaves_the_catalog_unchanged() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let catalog = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)))
        .step(Version(2), &flush(0, 1, 100)).unwrap();
    let refused = catalog.step(Version(3), &CatalogEvent::Removed(vec![output(100).name])).unwrap_err();
    assert_eq!(refused, CatalogRefusal(Decision::RemovedLive(output(100).name)));
}

#[test]
fn a_schema_page_that_places_no_table_keeps_its_bytes() {
    let page = SchemaPage { tables: Vec::new(), registers: vec![1, 2, 3], next_oid: 9, definitions: Vec::new(), index_declarations: Vec::new(), placements: Vec::new() };
    assert_eq!(encode_schema(&page).unwrap(), encode(&page).unwrap());
    assert!(decode_schema(&encode(&page).unwrap()).unwrap().placements.is_empty());
    let class = rtdb_value::id::PlacementClass::Group { name: "accounts".into(), column: "customer".into() };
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
    let class = rtdb_value::id::PlacementClass::PlaceBy { column: "customer".into() };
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
    let declaration = rtdb_format::derived::IndexDeclaration {
        table: table(),
        name: "body_search".into(),
        kind: rtdb_format::derived::KindId::literal("search"),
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
async fn a_catalog_of_one_shard_writes_a_top_page_that_ends_after_its_positional_fields() {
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
    let database = uuid::Uuid::from_u128(7);
    assert_eq!(catalog_id(database, ShardId::HOME), super::database_id(database), "home names its pages as before shards");
    assert_ne!(catalog_id(database, ShardId(1)), super::database_id(database));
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
fn catalog_root_refuses_the_page_format_before_filtered_birth_census() {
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

/// The registry with [`table`] placed by a column, so a merge moves cells of it.
fn placed_registry() -> TableCatalog {
    registry().with_placement(&table(), &rtdb_value::id::PlacementClass::PlaceBy { column: "customer".into() }).unwrap()
}

fn placed_checkpoint(catalog: &BoundedCatalog) -> BoundedCatalog {
    use crate::history::test_head::{TestRoutingCodec, admit_for_routing};

    let codec: &'static dyn crate::HeadExtension = &TestRoutingCodec;
    let head = admit_for_routing(&DbHead::genesis([1; 16])).unwrap();
    catalog.with_head_image_with(&head, codec, &codec.inventory().unwrap()).unwrap()
}

/// The upper half of the cell space.
fn upper_cells() -> CellMask { CellMask::of([rtdb_value::cell::CellRange::new(1 << 63, None).unwrap()]) }

#[tokio::test]
async fn placed_catalog_format_binds_admission_and_both_publication_coordinates() {
    use futures::TryStreamExt;
    use crate::{BaseHead, history::test_head::TestRoutingCodec};

    let store = rtdb_unit_store::memory::writer();
    let names = rtdb_keys::memory::object_name_key();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), Arc::clone(&cache));
    let image = placed_checkpoint(&empty).with_frontier(Version(35), Lsn(3));
    let delta = image.write_delta(&empty, Lsn(3)).unwrap();
    let root = delta.root().unwrap();
    let (_, bytes) = delta.pages.last().unwrap();
    let mut top = decode_top(bytes).unwrap();
    assert_eq!(top.format, PAGE_FORMAT_EXTENSION);
    assert!(top.extension_refs.as_ref().is_some_and(|refs| !refs.is_empty()));
    for (key, bytes) in delta.objects().unwrap() { put_unit(&store, &key, bytes).await; }
    BoundedCatalog::install(root, store.clone(), names.clone(), Arc::clone(&cache), &TestRoutingCodec).await.unwrap();
    let refusal = BoundedCatalog::install(root, store.clone(), names.clone(), Arc::clone(&cache), &BaseHead).await.unwrap_err();
    assert_eq!(refusal.code, crate::errors::FORMAT_UNSUPPORTED);

    let wrong = ObjectRef { name: root_name(database_id(), Lsn(4)), ..root };
    put_unit(&store, &root_key(&wrong, &names).unwrap(), bytes.clone()).await;
    let refusal = read::reachable_pages(wrong, store.clone(), names.clone(), Arc::clone(&cache), &TestRoutingCodec)
        .try_collect::<Vec<_>>().await.unwrap_err();
    assert_eq!(refusal.code, crate::errors::CORRUPT_PAGE);

    top.format = PAGE_FORMAT;
    top.extension_refs = None;
    let old = encode_top(&top).unwrap();
    let old_root = ObjectRef { digest: sha256(&old), ..root };
    put_unit(&store, &root_key(&old_root, &names).unwrap(), old).await;
    let refusal = BoundedCatalog::install(old_root, store, names, cache, &TestRoutingCodec).await.unwrap_err();
    assert_eq!(refusal.code, crate::errors::FORMAT_UNSUPPORTED);
}

#[tokio::test]
async fn placed_references_without_authenticated_admission_are_refused() {
    use crate::{BaseHead, history::test_head::TestRoutingCodec};

    let store = rtdb_unit_store::memory::writer();
    let names = rtdb_keys::memory::object_name_key();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), Arc::clone(&cache));
    let base = empty.with_head_image_with(&DbHead::genesis([1; 16]), &BaseHead, &BaseHead.inventory().unwrap()).unwrap();
    let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x50, 0, 0, 0]) }];
    let unadmitted = base.with_places(Some(places.clone())).unwrap();
    assert_eq!(unadmitted.top_digest(Lsn(3)).unwrap_err().code, crate::errors::FORMAT_UNSUPPORTED);

    let placed = placed_checkpoint(&empty).with_places(Some(places)).unwrap();
    let placed_delta = placed.write_delta(&empty, Lsn(3)).unwrap();
    let placed_top = decode_top(&placed_delta.pages.last().unwrap().1).unwrap();
    let base_delta = base.write_delta(&empty, Lsn(3)).unwrap();
    let mut base_top = decode_top(&base_delta.pages.last().unwrap().1).unwrap();
    for (key, bytes) in base_delta.objects().unwrap() { put_unit(&store, &key, bytes).await; }
    base_top.format = PAGE_FORMAT_EXTENSION;
    base_top.extension_refs = placed_top.extension_refs;
    let bytes = encode_top(&base_top).unwrap();
    let root = ObjectRef { name: root_name(database_id(), Lsn(3)), digest: sha256(&bytes) };
    put_unit(&store, &root_key(&root, &names).unwrap(), bytes).await;
    let refusal = BoundedCatalog::install(root, store, names, cache, &TestRoutingCodec).await.unwrap_err();
    assert_eq!(refusal.code, crate::errors::FORMAT_UNSUPPORTED);
}

#[test]
fn legacy_placed_tails_are_refused_with_the_typed_format_anomaly() {
    let empty = BoundedCatalog::empty(database_id(), registry(), rtdb_unit_store::memory::writer(),
        rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(0)));
    let delta = empty.write_delta(&empty, Lsn(0)).unwrap();
    let bytes = &delta.pages.last().unwrap().1;
    let mut masked = bytes.to_vec();
    masked[..4].copy_from_slice(&RETIRED_MASKED_FORMAT.to_le_bytes());
    assert_eq!(decode_top(&masked).err().unwrap().code, crate::errors::FORMAT_UNSUPPORTED);
    for legacy_tail_prefix in [[0, 1, 0], [0, 0, 1]] {
        let mut placed = bytes.to_vec();
        placed.extend(legacy_tail_prefix);
        assert_eq!(decode_top(&placed).err().unwrap().code, crate::errors::FORMAT_UNSUPPORTED);
    }
}

#[tokio::test]
async fn a_merge_composes_once_at_its_adopted_and_its_masks_and_merges_survive_a_round_trip() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let names = rtdb_keys::memory::object_name_key();
    let giver = BoundedCatalog::empty(shard_catalog_id(database_id(), ShardId(1)), placed_registry(), store.clone(), names.clone(), Arc::clone(&cache))
        .step(Version(3), &flush(0, 1, 100)).unwrap();
    let empty = BoundedCatalog::empty(database_id(), placed_registry(), store.clone(), names.clone(), Arc::clone(&cache));
    let home = empty.step(Version(2), &flush(0, 1, 101)).unwrap();
    assert_eq!(home.compose_merge(Version(5), Version(4), &giver).unwrap_err(), CatalogRefusal(Decision::MergeNotPending(Version(4))),
        "an Adopted composes only a merge whose Place folded");
    let pending = home.with_pending_merge(Version(4), upper_cells());
    let compaction = Publication { table_oid: oid(&table()), base: Lsn(4), inputs: vec![output(101).name], tail: None,
        outputs: vec![output(102)], drop_markers_below: None, absorbs_erase: None, horizon: None };
    let compaction = PublishRecord::new(&compaction, vec![l0(102)]).unwrap();
    assert_eq!(pending.decide(Version(5), &compaction), Decision::MergePending(Version(4)),
        "a publication over a file from before the Place is fenced while the merge is pending");
    let merged = placed_checkpoint(&(pending.compose_merge(Version(5), Version(4), &giver).unwrap()));
    assert!(merged.merge_composed(Version(4)) && merged.pending_merges().is_empty());
    assert_eq!(merged.at(), Version(5));
    let tries = merged.tries(&table()).await.unwrap();
    let admitted: BTreeMap<u64, Version> = tries.files().iter().map(|file| (file.meta.object.name.seq, file.admitted)).collect();
    assert_eq!(admitted, BTreeMap::from([(100, Version(5)), (101, Version(2))]), "the giver's file is admitted here at the Adopted");
    assert_eq!(merged.compose_merge(Version(6), Version(4), &giver).unwrap().top_digest(Lsn(5)).unwrap(), merged.top_digest(Lsn(5)).unwrap(),
        "a merge composed already composes nothing again");

    let root = written(&merged, &empty, &store).await;
    let installed = BoundedCatalog::install(root, store.clone(), names, Arc::clone(&cache), &crate::history::test_head::TestRoutingCodec).await.unwrap();
    assert!(installed.merge_composed(Version(4)));
    assert_eq!(installed.top_digest(Lsn(5)).unwrap(), merged.top_digest(Lsn(5)).unwrap(), "the critical section reads back to the image it wrote");
    let view = installed.tries(&table()).await.unwrap();
    let owned: BTreeMap<u64, Option<CellMask>> = view.files().iter().map(|file| (file.meta.object.name.seq, file.serving_cells.clone())).collect();
    assert_eq!(owned, BTreeMap::from([(100, Some(upper_cells())), (101, Some(CellMask::of([rtdb_value::cell::CellRange::new(0, Some(1 << 63)).unwrap()])))]),
        "each file reads back the cells it is read at");
}

#[tokio::test]
async fn a_birth_composes_home_and_each_owner_at_their_shares_and_lists_no_shard_root() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let names = rtdb_keys::memory::object_name_key();
    let empty = BoundedCatalog::empty(database_id(), placed_registry(), store.clone(), names.clone(), Arc::clone(&cache));
    let home = empty.step(Version(2), &flush(0, 1, 101)).unwrap();
    let owner_id = shard_catalog_id(database_id(), ShardId(1));
    let owner_base = home.with_catalog_id(owner_id);
    let places = vec![PlaceRange::Prefixes { start: [0x80, 0, 0, 0], end: None }];
    let owner = placed_checkpoint(&(owner_base.step(Version(3), &flush(1, 2, 100)).unwrap()
        .with_places(Some(places.clone())).unwrap()));
    let root = written(&owner, &owner_base, &store).await;
    let home = home.with_shard_roots(vec![ShardRoot {
        shard: ShardId(1), places, root, frontier: Version(3), through: Lsn(3),
    }]).unwrap();
    assert_eq!(home.shard_roots().len(), 1);
    let child = SpaceId([4; 32]);
    let born = home.compose_birth(child, Version(5), &[(&owner, upper_cells())]).await.unwrap();
    let catalog = &placed_checkpoint(&born.catalog);
    assert!(catalog.shard_roots().is_empty() && catalog.places().is_none() && catalog.pending_merges().is_empty(),
        "the child is born at one shard: no root of roots, every place its own, no merge");
    assert_eq!(catalog.database_id(), child);
    let tries = catalog.tries(&table()).await.unwrap();
    let owned: BTreeMap<u64, Option<CellMask>> = tries.files().iter().map(|file| (file.meta.object.name.seq, file.serving_cells.clone())).collect();
    assert_eq!(owned, BTreeMap::from([(100, Some(upper_cells())), (101, None)]),
        "the owner's file at its share alone; the file both list, home's lower cells joined with the owner's upper ones, whole");
    assert!(tries.files().iter().all(|file| file.admitted == Version(0)), "every composed file stays inherited");
    let producers: BTreeMap<u64, SpaceId> = tries.files().iter()
        .map(|file| (file.meta.object.name.seq, file.producer))
        .collect();
    assert_eq!(producers, BTreeMap::from([(100, owner_id), (101, database_id())]), "a birth keeps each file's producer");
    assert_eq!(born.cap_floor, Version(101), "the cap reaches home's file, whose data-through is the highest");

    let root = written(catalog, &empty.reincarnate(child, Version(5)), &store).await;
    let installed = BoundedCatalog::install(root, store, names, cache, &crate::history::test_head::TestRoutingCodec).await.unwrap();
    let view = installed.tries(&table()).await.unwrap();
    assert_eq!(view.files().iter().find(|file| file.meta.object.name == output(100).name).and_then(|file| file.serving_cells.clone()), Some(upper_cells()), "a composed child writes and reads back its masks");
}

/// SHARD-v2 R60 P1 §4 (unrun): a file is not admitted where no listing's share reads a cell of it, a mask a listing
/// already holds narrows what it gives, and a name two listings hold is admitted once at the lower admission and first.
#[test]
fn a_birth_admits_a_shared_name_once_at_its_lower_admission_and_honours_each_listing_s_mask() {
    use super::super::publish::MergeFence;
    let own = database_id();
    let lower = CellMask::of([rtdb_value::cell::CellRange::new(0, Some(1 << 63)).unwrap()]);
    let record = |event: CatalogEvent| match event { CatalogEvent::Publish(record) => record, _ => unreachable!("a flush") };
    let early = TableCat::default().publish(Version(2), own, own, &record(flush(0, 1, 101)), MergeFence::NONE).unwrap();
    fn edit_leaves(cat: &mut TableCat, edit: impl Fn(&mut Leaf)) {
        let prefixes: Vec<Vec<u8>> = cat.leaves.keys().cloned().collect();
        for prefix in prefixes { edit(Arc::make_mut(cat.leaves.get_mut(&prefix).unwrap())); }
    }
    let mut late = early.clone();
    edit_leaves(&mut late, |leaf: &mut Leaf| { if let Some(life) = leaf.life.get_mut(&output(101).name) { life.admitted = Version(7); life.first = Version(3); } });
    // A listing whose mask of 101 already excludes the upper cells gives none of them, whatever its share.
    let mut masked = early.clone();
    edit_leaves(&mut masked, |leaf: &mut Leaf| { leaf.masks.insert(output(101).name, OwnedCells { owned: Some(lower.clone()), mask_at: Version(2) }); });
    let none = CellMask::default();
    let born = TableCat::compose_birth(&[(&late, &none), (&masked, &upper_cells())], Version(9));
    assert!(born.live_file(&output(101).name).is_none(), "neither share reads a cell of the file: it is not admitted");
    let born = TableCat::compose_birth(&[(&late, &lower), (&early, &upper_cells())], Version(9));
    let life = born.life_of(&output(101).name).unwrap();
    let first = early.life_of(&output(101).name).unwrap().first.min(Version(3));
    assert_eq!((life.admitted, life.first, life.removed), (Version(2), first, None), "the lower of the two, live");
    assert_eq!(born.owned_of(&output(101).name), None, "the two shares cover the span: read whole");
    let half = TableCat::compose_birth(&[(&early, &lower)], Version(9));
    assert_eq!(half.owned_of(&output(101).name), Some(&OwnedCells { owned: Some(lower.clone()), mask_at: Version(9) }),
        "a share short of the span masks the file at the birth's basis");
}

#[tokio::test]
async fn a_birth_refuses_owners_whose_shares_overlap_or_are_empty() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let home = BoundedCatalog::empty(database_id(), placed_registry(), store, rtdb_keys::memory::object_name_key(), cache)
        .step(Version(2), &flush(0, 1, 101)).unwrap();
    let owner = home.with_catalog_id(shard_catalog_id(database_id(), ShardId(1)));
    let refused = home.compose_birth(SpaceId([4; 32]), Version(5), &[(&owner, upper_cells()), (&owner, upper_cells())]).await.unwrap_err();
    assert_eq!(refused.code.name, crate::errors::BIRTH_COMPOSE.name);
    assert!(home.compose_birth(SpaceId([4; 32]), Version(5), &[(&owner, CellMask::default())]).await.is_err());
    let alone = home.compose_birth(SpaceId([4; 32]), Version(5), &[]).await.unwrap();
    assert_eq!(alone.cap_floor, Version(101), "home's image alone still bounds the cap");
}

#[tokio::test]
async fn collection_walks_a_composed_root_s_mask_pages_and_reaches_its_masked_files() {
    use futures::TryStreamExt as _;
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let names = rtdb_keys::memory::object_name_key();
    let giver = BoundedCatalog::empty(shard_catalog_id(database_id(), ShardId(1)), placed_registry(), store.clone(), names.clone(), Arc::clone(&cache))
        .step(Version(3), &flush(0, 1, 100)).unwrap();
    let empty = BoundedCatalog::empty(database_id(), placed_registry(), store.clone(), names.clone(), Arc::clone(&cache));
    let home = empty.step(Version(2), &flush(0, 1, 101)).unwrap();
    let merged = placed_checkpoint(&(home.with_pending_merge(Version(4), upper_cells()).compose_merge(Version(5), Version(4), &giver).unwrap()));
    let delta = merged.write_delta(&empty, Lsn(merged.at().0)).unwrap();
    let plain = home.write_delta(&empty, Lsn(home.at().0)).unwrap();
    assert!(delta.objects().unwrap().len() > plain.objects().unwrap().len(), "the composed root names a mask page");
    let root = written(&merged, &empty, &store).await;
    let pages: std::collections::BTreeSet<_> = delta.objects().unwrap().into_iter().map(|(key, _)| key).collect();
    let reached = read::reachable_pages(root, store.clone(), names.clone(), PageCache::new(MemoryBudget::new(0)), &crate::history::test_head::TestRoutingCodec)
        .try_collect::<std::collections::BTreeSet<_>>().await.unwrap();
    assert_eq!(reached, pages, "collection reaches every page of the composed root, its mask pages among them");
    let files: std::collections::BTreeSet<u64> = BoundedCatalog::reachable_files(root, store.clone(), names, PageCache::new(MemoryBudget::new(0)), &crate::history::test_head::TestRoutingCodec)
        .try_collect::<Vec<_>>().await.unwrap().iter().map(|file| ObjectRef::try_from(file.as_ref()).unwrap().name.seq).collect();
    assert_eq!(files, std::collections::BTreeSet::from([100, 101]), "a masked file is reached whole, whatever cells it is read at");
}

#[tokio::test]
async fn a_never_placed_catalog_writes_the_unmasked_format() {
    let empty = BoundedCatalog::empty(
        database_id(), registry(), rtdb_unit_store::memory::writer(),
        rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)),
    );
    let flushed = empty.step(Version(2), &flush(0, 1, 101)).unwrap();
    let delta = flushed.write_delta(&empty, Lsn(2)).unwrap();
    let (_, top) = delta.pages.last().unwrap();
    assert_eq!(decode_top(top).unwrap().format, PAGE_FORMAT, "N = 1 writes the bytes it wrote before masks");
    assert_eq!(flushed.with_pending_merge(Version(1), CellMask::default()).top_digest(rtdb_value::coord::Lsn(0)).unwrap(), flushed.top_digest(rtdb_value::coord::Lsn(0)).unwrap(),
        "a Place that moves no cell pends no merge");
}

#[tokio::test]
async fn a_file_keeps_its_source_catalog_across_composition_reopen_and_fork() {
    let store = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let names = rtdb_keys::memory::object_name_key();
    let origin = shard_catalog_id(database_id(), ShardId(1));
    let home = BoundedCatalog::empty(database_id(), placed_registry(), store.clone(), names.clone(), Arc::clone(&cache));
    let giver = home.with_catalog_id(origin).step(Version(3), &flush(0, 1, 100)).unwrap();
    let merged = placed_checkpoint(&(home.with_pending_merge(Version(4), CellMask::all()).compose_merge(Version(5), Version(4), &giver).unwrap()));
    let root = written(&merged, &home, &store).await;
    let reopened = BoundedCatalog::install(root, store, names, cache, &crate::history::test_head::TestRoutingCodec).await.unwrap();
    let name = output(100).name;
    let tries = reopened.tries(&table()).await.unwrap();
    assert_eq!(tries.files().iter().map(|file| file.admitted).collect::<Vec<_>>(), &[Version(5)]);
    assert_eq!(tries.files().iter().find(|file| file.meta.object.name == name).map(|file| file.source_catalog), Some(database_id()));
    let child = SpaceId([7; 32]);
    let fork = reopened.reincarnate(child, Version(5)).step(Version(7), &flush(0, 6, 200)).unwrap();
    let tries = fork.tries(&table()).await.unwrap();
    assert_eq!(tries.files().iter().map(|file| file.admitted).collect::<Vec<_>>(), &[Version(0), Version(7)]);
    assert_eq!(tries.files().iter().find(|file| file.meta.object.name == name).map(|file| file.source_catalog), Some(database_id()));
    assert_eq!(tries.files().iter().find(|file| file.meta.object.name == output(200).name).map(|file| file.source_catalog), Some(child));
}

/// SHARD-v2 R60 P1 §3 (unrun; GUESSED fixture: the merge's placement and stream transitions fold directly): a root's image
/// keeps a composed merge until the head shows its procedure finished, then names none of it, and the image is the same
/// whether the head composed it live or a replay composed it again from an older root: composed pruning keeps replay identical.
#[tokio::test]
async fn a_root_image_prunes_a_composed_merge_once_its_stream_ended_it() {
    let store = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let names = rtdb_keys::memory::object_name_key();
    let home = BoundedCatalog::empty(database_id(), placed_registry(), store.clone(), names.clone(), Arc::clone(&cache));
    let giver = home.with_catalog_id(shard_catalog_id(database_id(), ShardId(1))).step(Version(3), &flush(0, 1, 100)).unwrap();
    let merged = home.with_pending_merge(Version(4), CellMask::all()).compose_merge(Version(5), Version(4), &giver).unwrap();
    let codec: &'static dyn crate::HeadExtension = &crate::history::test_head::TestRoutingCodec;
    let inventory = codec.inventory().unwrap();
    let merging = crate::history::test_head::admit_for_routing(&DbHead::genesis([1; 16])).unwrap();
    let in_flight = merged.with_head_image_with(&merging, codec, &inventory).unwrap();
    assert!(in_flight.merge_composed(Version(4)), "a merge whose Stream has not folded stays composed in the image");
    let mut arm = crate::history::test_head::TestRouting::default();
    arm.finished_merge = Some(Version(4));
    let finished = arm.install(&merging);
    let image = merged.with_head_image_with(&finished, codec, &inventory).unwrap();
    assert!(!image.merge_composed(Version(4)) && image.pending_merges().is_empty(), "the image names no finished merge");
    let replayed = home.with_pending_merge(Version(4), CellMask::all()).compose_merge(Version(5), Version(4), &giver).unwrap()
        .with_head_image_with(&finished, codec, &inventory).unwrap();
    assert_eq!(replayed.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), image.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), "composed pruning keeps replay identical");
    assert_eq!(image.with_head_image_with(&finished, codec, &inventory).unwrap().top_digest(rtdb_value::coord::Lsn(0)).unwrap(), image.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), "pruning again changes nothing");
}

#[tokio::test]
async fn a_range_filtered_catalog_keeps_each_file_s_segment_unit_filter() {
    // SHARD-v2 R53, R57: a split receiver takes the giver's files by reference under its places; the filter is the
    // file's, so a negative probe still proves a unit absent from the whole segment and so from the receiver's range of it.
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let filter = crate::catalog::SegmentUnits::default().finish().unwrap().filter;
    let mut file = l0(1);
    file.unit_filter = Some(filter.clone());
    let publication = Publication { table_oid: oid(&table()), base: Lsn(1), inputs: vec![], tail: Some((Version(0), Version(1))),
        outputs: vec![output(1)], drop_markers_below: None, absorbs_erase: None, horizon: None };
    let giver = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), cache)
        .step(Version(3), &CatalogEvent::Publish(crate::catalog::PublishRecord::new(&publication, vec![file]).unwrap())).unwrap();
    let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x60, 0, 0, 0]) }];
    let receiver = giver.with_catalog_id(shard_catalog_id(database_id(), ShardId(2))).with_places(Some(places)).unwrap();
    let held = receiver.tries(&table()).await.unwrap();
    assert_eq!(held.files().len(), 1);
    assert_eq!(held.files()[0].descriptor.unit_filter, Some(filter), "the by-reference file keeps its filter under the receiver's places");
}

#[tokio::test]
async fn the_root_of_roots_lists_each_shard_s_root_and_reaches_its_pages() {
    use futures::TryStreamExt as _;
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let names = rtdb_keys::memory::object_name_key();
    let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
    let shard_empty = BoundedCatalog::empty(shard_catalog_id(database_id(), ShardId(1)), registry(), store.clone(), names.clone(), Arc::clone(&cache));
    let shard = placed_checkpoint(&(shard_empty.step(Version(3), &flush(0, 1, 100)).unwrap()
        .with_places(Some(places.clone())).unwrap().with_frontier(Version(40), Lsn(3))));
    let shard_root = written(&shard, &shard_empty, &store).await;
    let reopened = BoundedCatalog::install(shard_root, store.clone(), names.clone(), Arc::clone(&cache), &crate::history::test_head::TestRoutingCodec).await.unwrap();
    assert_eq!(reopened.places(), Some(places.as_slice()));
    assert_eq!(reopened.fold().frontier(Lsn(3)), Version(40));
    assert!(reopened.shard_roots().is_empty());

    let entry = ShardRoot { shard: ShardId(1), places, root: shard_root, frontier: Version(40), through: Lsn(3) };
    let home_empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), Arc::clone(&cache));
    let home = placed_checkpoint(&(home_empty.step(Version(2), &flush(0, 1, 101)).unwrap().with_shard_roots(vec![entry.clone()]).unwrap()));
    let home_root = written(&home, &home_empty, &store).await;
    let installed = BoundedCatalog::install(home_root, store.clone(), names.clone(), Arc::clone(&cache), &crate::history::test_head::TestRoutingCodec).await.unwrap();
    assert_eq!(installed.shard_roots(), std::slice::from_ref(&entry));
    assert_eq!(installed.places(), None);
    assert_eq!(installed.fold().frontier, None);
    assert_eq!(installed.shard_roots_at(Version(40)).collect::<Vec<_>>(), vec![(ShardId(1), Some(&entry))]);
    assert_eq!(installed.shard_roots_at(Version(39)).collect::<Vec<_>>(), vec![(ShardId(1), None)],
        "a shard root covering a version above the read does not serve it");

    let reach = |root| read::reachable_pages(root, store.clone(), names.clone(), PageCache::new(MemoryBudget::new(0)), &crate::history::test_head::TestRoutingCodec)
        .try_collect::<std::collections::BTreeSet<_>>();
    let (home_pages, shard_pages) = (reach(home_root).await.unwrap(), reach(shard_root).await.unwrap());
    assert!(shard_pages.is_subset(&home_pages), "a root of roots reaches every page of each shard root it lists");
    assert!(home_pages.contains(&root_key(&shard_root, &names).unwrap()));
    let delta = home.with_sealed_sketches(store.as_ref()).await.unwrap().write_delta(&home_empty, Lsn(2)).unwrap();
    assert!(delta.life_edges(&crate::history::test_head::TestRoutingCodec).unwrap()[&home_root.name].contains(&shard_root));

    assert!(home.with_shard_roots(vec![entry.clone(), entry.clone()]).is_err(), "one root per shard");
    assert!(home.with_shard_roots(vec![ShardRoot { shard: ShardId::HOME, ..entry.clone() }]).is_err());
    assert!(home.with_shard_roots(vec![ShardRoot { through: Lsn(4), ..entry }]).is_err());
    assert!(shard.with_places(Some(Vec::new())).is_err());
}

/// SHARD-v2 §2, K11 (unrun): a root of roots reaches the files of every shard root it lists, beside its own, as it reaches
/// their pages, so collection's reach of home's root keeps a file a shard image lists after home's own image dropped it.
#[tokio::test]
async fn the_root_of_roots_reaches_the_files_of_each_shard_root_it_lists() {
    use futures::TryStreamExt as _;

    let media = rtdb_unit_store::memory::MemoryUnits::new();
    let store = Arc::clone(media.writer());
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let names = rtdb_keys::memory::object_name_key();
    let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
    let shard_empty = BoundedCatalog::empty(shard_catalog_id(database_id(), ShardId(1)), registry(), store.clone(), names.clone(), Arc::clone(&cache));
    let shard = placed_checkpoint(&(shard_empty.step(Version(3), &flush(0, 1, 100)).unwrap()
        .with_places(Some(places.clone())).unwrap().with_frontier(Version(40), Lsn(3))));
    let shard_root = written(&shard, &shard_empty, &store).await;
    let entry = ShardRoot { shard: ShardId(1), places, root: shard_root, frontier: Version(40), through: Lsn(3) };
    let home_empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), Arc::clone(&cache));
    let home = placed_checkpoint(&(home_empty.step(Version(2), &flush(0, 1, 101)).unwrap().with_shard_roots(vec![entry]).unwrap()));
    let home_root = written(&home, &home_empty, &store).await;

    let files = BoundedCatalog::reachable_files(home_root, store.clone(), names.clone(), Arc::clone(&cache), &crate::history::test_head::TestRoutingCodec).try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(files.len(), 2, "home's file and the listed shard's: {files:?}");
    assert!(files.contains(&Arc::new(l0(101))), "home's own file");
    assert!(files.contains(&Arc::new(l0(100))), "the file of the shard root home's root of roots lists");
    assert_eq!(BoundedCatalog::reachable_files(shard_root, store.clone(), names.clone(), cache, &crate::history::test_head::TestRoutingCodec).try_collect::<Vec<_>>().await.unwrap(), vec![Arc::new(l0(100))],
        "a shard root lists no other root and reaches its own files alone");

    media.retire(&root_key(&shard_root, &names).unwrap()).await.unwrap();
    let files = BoundedCatalog::reachable_files(home_root, store, names, PageCache::new(MemoryBudget::new(0)), &crate::history::test_head::TestRoutingCodec);
    futures::pin_mut!(files);
    assert_eq!(files.try_next().await.unwrap(), Some(Arc::new(l0(101))));
    assert!(files.try_next().await.is_err());
}

/// The published key of `output(seq)`, the data object of `l0(seq)`.
fn data_key(seq: u64) -> ObjectKey {
    ObjectKey::new(rtdb_value::object::published_object_key(output(seq).name).unwrap()).unwrap()
}

/// A compaction of `inputs` into `out`, planned at `base`.
fn compaction(base: u64, inputs: &[u64], out: u64) -> CatalogEvent {
    let publication = Publication {
        table_oid: oid(&table()), base: Lsn(base), inputs: inputs.iter().map(|seq| output(*seq).name).collect(),
        tail: None, outputs: vec![output(out)], drop_markers_below: None, absorbs_erase: None, horizon: None,
    };
    CatalogEvent::Publish(PublishRecord::new(&publication, vec![l0(out)]).unwrap())
}

/// A split's two images over one store: home flushed file 100 at version 2, shard 1 split off it then, taking file 100 over
/// by reference under its own catalog id, and home flushed file 101 at version 3 into the root of roots that lists shard 1.
/// Answers home's image at 3, its root, shard 1's image and its listed entry.
async fn split_images(store: &Arc<UnitStore>, names: &ObjectNameKey, cache: &Arc<PageCache>)
    -> (BoundedCatalog, ObjectRef, BoundedCatalog, ShardRoot)
{
    let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
    let home_empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), names.clone(), Arc::clone(cache));
    let giver = placed_checkpoint(&(home_empty.step(Version(2), &flush(0, 1, 100)).unwrap()));
    written(&giver, &home_empty, store).await;
    let shard = giver.with_catalog_id(shard_catalog_id(database_id(), ShardId(1))).with_places(Some(places.clone())).unwrap()
        .with_shard_roots(Vec::new()).unwrap().with_frontier(Version(2), Lsn(2));
    let shard_root = written(&shard, &shard.empty_fork_image(), store).await;
    let entry = ShardRoot { shard: ShardId(1), places, root: shard_root, frontier: Version(2), through: Lsn(2) };
    let home = giver.step(Version(3), &flush(1, 2, 101)).unwrap().with_shard_roots(vec![entry.clone()]).unwrap();
    let home_root = written(&home, &giver, store).await;
    (home, home_root, shard, entry)
}

/// SHARD-v2 §2, K11 (unrun): after a split, home's compaction of a file shard 1 still lists by reference does not retire it,
/// and the file only home's image reached is retired. Fails before `root_changes` judged the root of roots whole.
#[tokio::test]
async fn a_file_home_compacts_away_is_not_retired_while_a_split_receiver_lists_it() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let names = rtdb_keys::memory::object_name_key();
    let (home, home_root, _, _) = split_images(&store, &names, &cache).await;
    let compacted = home.step(Version(4), &compaction(3, &[100, 101], 102)).unwrap();
    let root = written(&compacted, &home, &store).await;

    let changes = crate::catalog::retirement::root_changes(&home, &compacted, Some(home_root), &root, &names, store.as_ref())
        .await.unwrap();
    assert!(!changes.retired.contains(&data_key(100)), "shard 1 still lists file 100: {:?}", changes.retired);
    assert!(changes.retired.contains(&data_key(101)), "file 101 only home's image reached");
    assert!(changes.added.contains(&data_key(102)));
    assert!(changes.retired.contains(&root_key(&home_root, &names).unwrap()), "the superseded top page is retired");
}

/// SHARD-v2 §2, K11 (unrun): after a split, shard 1's compaction of a file it took over from home does not retire it while
/// home's image still lists it.
#[tokio::test]
async fn a_file_a_split_receiver_compacts_away_is_not_retired_while_home_lists_it() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let names = rtdb_keys::memory::object_name_key();
    let (home, home_root, shard, entry) = split_images(&store, &names, &cache).await;
    let compacted = shard.step(Version(4), &compaction(2, &[100], 103)).unwrap().with_frontier(Version(4), Lsn(4));
    let shard_root = written(&compacted, &shard, &store).await;
    let next = home.step(Version(5), &flush(2, 3, 104)).unwrap()
        .with_shard_roots(vec![ShardRoot { root: shard_root, frontier: Version(4), through: Lsn(4), ..entry.clone() }]).unwrap();
    let root = written(&next, &home, &store).await;

    let changes = crate::catalog::retirement::root_changes(&home, &next, Some(home_root), &root, &names, store.as_ref())
        .await.unwrap();
    assert!(!changes.retired.contains(&data_key(100)), "home still lists file 100: {:?}", changes.retired);
    assert!(changes.added.contains(&data_key(103)));
    assert!(changes.retired.contains(&root_key(&entry.root, &names).unwrap()), "shard 1's superseded root is retired");
}

#[tokio::test]
async fn retirement_compares_both_digests_when_an_owner_republishes_at_the_same_position() -> Result<()> {
    let store = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let names = rtdb_keys::memory::object_name_key();
    let (home, home_root, shard, listed) = split_images(&store, &names, &cache).await;
    let mut fold = shard.fold().clone();
    fold.history_floor = 1;
    let republished = shard.with_fold(fold);
    let new_owner = written(&republished, &shard, &store).await;
    assert_eq!(new_owner.name, listed.root.name);
    assert_ne!(new_owner.digest, listed.root.digest);
    let next = home.with_shard_roots(vec![ShardRoot { root: new_owner, ..listed.clone() }])?;
    let root = written(&next, &home, &store).await;

    let changes = crate::catalog::retirement::root_changes(&home, &next, Some(home_root), &root, &names, store.as_ref()).await?;
    assert!(changes.retired.contains(&root_key(&listed.root, &names)?));
    assert!(changes.added.contains(&root_key(&new_owner, &names)?));
    assert!(!changes.retired.contains(&data_key(100)));
    assert!(!changes.added.contains(&data_key(100)));
    Ok(())
}

/// SHARD-v2 §2, K11 (unrun): a merge that drops shard 1 from the root of roots while home re-admits its file retires shard
/// 1's root and not the re-admitted file, which the record names as added.
#[tokio::test]
async fn a_merge_retires_the_merged_shard_s_root_and_not_the_files_home_readmits() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let names = rtdb_keys::memory::object_name_key();
    let (home, _, shard, entry) = split_images(&store, &names, &cache).await;
    let flushed = shard.step(Version(4), &flush(3, 4, 200)).unwrap().with_frontier(Version(4), Lsn(4));
    let shard_root = written(&flushed, &shard, &store).await;
    let listed = ShardRoot { root: shard_root, frontier: Version(4), through: Lsn(4), ..entry };
    let before = home.step(Version(5), &flush(2, 3, 104)).unwrap().with_shard_roots(vec![listed.clone()]).unwrap();
    let before_root = written(&before, &home, &store).await;
    // Home re-admits shard 1's file under its own name, and its root of roots lists no shard any more.
    let merged = before.step(Version(6), &flush(4, 5, 200)).unwrap().with_shard_roots(Vec::new()).unwrap();
    let root = written(&merged, &before, &store).await;

    let changes = crate::catalog::retirement::root_changes(&before, &merged, Some(before_root), &root, &names, store.as_ref())
        .await.unwrap();
    assert!(!changes.retired.contains(&data_key(200)), "home re-admitted file 200: {:?}", changes.retired);
    assert!(changes.added.contains(&data_key(200)));
    assert!(changes.retired.contains(&root_key(&shard_root, &names).unwrap()), "the merged shard's root is retired");
}

/// SHARD-v2 R4: a receiver that takes over its giver's files by reference (`with_catalog_id`, no copy) reaches each of
/// them through its own root, by the same `ObjectRef` life edges the giver's root does, so a file a live receiver
/// references is reachable and the giver's disposal cannot reclaim it.
#[tokio::test]
async fn a_receiver_that_adopted_its_givers_files_by_reference_reaches_them_through_its_own_root() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let names = rtdb_keys::memory::object_name_key();
    let giver_empty = BoundedCatalog::empty(shard_catalog_id(database_id(), ShardId(1)), registry(), store.clone(), names.clone(), Arc::clone(&cache));
    let giver = placed_checkpoint(&(giver_empty.step(Version(3), &flush(0, 1, 100)).unwrap()));
    let receiver = giver.with_catalog_id(shard_catalog_id(database_id(), ShardId(2)))
        .with_places(Some(vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x60, 0, 0, 0]) }])).unwrap()
        .with_shard_roots(Vec::new()).unwrap();
    let files = |root: ObjectName, graph: &BTreeMap<ObjectName, Vec<ObjectRef>>| {
        let mut pending = graph[&root].clone();
        let mut visited = BTreeSet::new();
        let mut files = Vec::new();
        while let Some(edge) = pending.pop() {
            if visited.insert(edge.name) {
                match graph.get(&edge.name) {
                    Some(children) => pending.extend(children.iter().copied()),
                    None => files.push(edge),
                }
            }
        }
        files.sort_by_key(|file| file.name);
        files
    };
    let giver = giver.write_delta(&giver_empty, Lsn(3)).unwrap();
    let receiver = receiver.write_delta(&receiver.empty_fork_image(), Lsn(3)).unwrap();
    let mut graph = giver.life_edges(&crate::history::test_head::TestRoutingCodec).unwrap();
    let giver_files = files(giver.root().unwrap().name, &graph);
    graph.extend(receiver.life_edges(&crate::history::test_head::TestRoutingCodec).unwrap());
    let receiver_files = files(receiver.root().unwrap().name, &graph);
    assert_eq!(giver_files, [output(100), output(1100)]);
    assert_eq!(receiver_files, giver_files, "the receiver's root holds an edge to every file the giver's root does");
}

#[tokio::test]
async fn fold_metadata_reopens_a_catalog_without_a_read_floor() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let cache = PageCache::new(MemoryBudget::new(0));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), Arc::clone(&cache));
    let first = empty.step(Version(2), &flush(0, 1, 100)).unwrap();
    let root = written(&first, &empty, &store).await;
    let reopened = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), cache, &crate::BaseHead).await.unwrap();

    assert_eq!(reopened.fold().readable_from, None);
    assert_eq!(reopened.fold().read_floor(), Timestamp::MIN);
    assert_eq!(reopened.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), root.digest);
    assert_eq!(reopened.tries(&table()).await.unwrap().files()[0].meta, crate::catalog::file_meta(&l0(100)).unwrap());
}

#[tokio::test]
async fn a_census_update_rewrites_only_its_continuation_path() -> Result<()> {
    use crate::census::RowSize;
    use rtdb_value::{id::Iid, time::Interval};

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
        meta.census_fold_mut().put(row_id(n), &rtdb_value::id::TableRef::new("app", "rows"), b"x", at, valid, size)?;
    }
    let first = empty.with_head_image_with(&meta, &crate::BaseHead, &crate::catalog::roots::base_inventory())?;
    assert!(first.write_delta(&empty, Lsn(1))?.pages.len() > 256);
    let root = written(&first, &empty, &store).await;
    let reopened = BoundedCatalog::install(root, store.clone(), keys, cache, &crate::BaseHead).await?;
    let mut meta = reopened.head_image_with(&crate::BaseHead, &crate::catalog::roots::base_inventory())?.unwrap();
    assert_eq!(meta.census_aggregate().ungrouped().live_keys, 4096);

    meta.census_fold_mut().erase(row_id(4))?;
    let next = reopened.with_head_image_with(&meta, &crate::BaseHead, &crate::catalog::roots::base_inventory())?;
    let delta = next.write_delta(&reopened, Lsn(2))?;
    assert!(delta.pages.len() < 32);
    assert_eq!(delta.life_edges(&crate::BaseHead)?.len(), delta.pages.len());
    let changes = reopened.changes_to(&next).await?;
    assert!(changes.retired_pages.len() < 32);
    assert_eq!(next.head_image_with(&crate::BaseHead, &crate::catalog::roots::base_inventory())?.unwrap().census_aggregate().ungrouped().live_keys, 4095);
    Ok(())
}

#[tokio::test]
async fn census_snapshot_roundtrips_multi_page_folds_and_refuses_unknown_formats() -> Result<()> {
    use crate::census::{CensusFold, RowSize};
    use rtdb_format::census::CensusRegister;
    use rtdb_value::{id::Iid, time::Interval};

    let unit_store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let raw_store: Arc<UnitStore> = Arc::clone(&unit_store);
    let keys = rtdb_keys::memory::object_name_key();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let db = uuid::Uuid::from_u128(19);
    let catalog = BoundedCatalog::empty(super::database_id(db), registry(), raw_store.clone(), keys.clone(), cache);

    let mut census = CensusFold::empty(CensusRegister::ungrouped());
    let at = Timestamp(10);
    let valid = Interval::new(at, Timestamp::MAX)?;
    let size = RowSize { key_bytes: 9, value_bytes: 17, index_bytes: 0 };
    census.advance(at)?;
    for n in 0..200u32 {
        let mut iid = [0; 16];
        iid[..4].copy_from_slice(&n.to_le_bytes());
        census.put((Iid::MIN, Iid(iid)), &rtdb_value::id::TableRef::new("app", "rows"), b"k", at, valid, size)?;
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

#[tokio::test]
async fn fold_metadata_and_sigma_cat_are_restored_by_install() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let meta = DbHead::genesis([1; 16]);
    let fold = FoldImage { intake_hw: 2, history_floor: 0, t_through: 5,
        readable_from: Some(4), ..FoldImage::default() };
    let first = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(1) }).unwrap()
        .step(Version(2), &flush(0, 1, 100)).unwrap()
        .with_fold(fold).with_head_image_with(&meta, &crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap();
    assert!(first.root.head.pages.len() > 1, "metadata past the inline bound is a subtree of pages");
    assert_eq!(first.with_head_image_with(&meta, &crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap().write_delta(&first, Lsn(first.at().0)).unwrap().pages.len(), 1,
        "recording the same metadata again writes only the top page");
    let root = written(&first, &empty, &store).await;

    let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead).await.unwrap();
    assert_eq!(installed.head_image_with(&crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap().unwrap().snapshots().unwrap(), meta.snapshots().unwrap(),
        "the installed head restores every register snapshot the image recorded");
    assert_eq!(installed.fold(), first.fold());
    assert_eq!(installed.fold_digest(rtdb_value::coord::Lsn(0)).unwrap(), first.fold_digest(rtdb_value::coord::Lsn(0)).unwrap(), "replay to the same image reproduces sigma_cat");
    assert_ne!(first.fold_digest(rtdb_value::coord::Lsn(0)).unwrap(), first.top_digest(rtdb_value::coord::Lsn(0)).unwrap());
    let raised = first.with_fold(FoldImage { history_floor: 1, ..first.fold().clone() });
    assert_ne!(raised.fold_digest(rtdb_value::coord::Lsn(0)).unwrap(), first.fold_digest(rtdb_value::coord::Lsn(0)).unwrap());
}

#[test]
fn a_never_placed_dedicated_turn_checkpoint_reopens_and_refuses_the_retired_format() {
    use crate::history::ReservationSnapshot;
    use rtdb_format::log_record::reservation::{ReservationEvent, ReservationRecord};
    use rtdb_history::{Entry, Section};
    use rtdb_value::schema::SchemaId;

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
            footprint: rtdb_typed::reservation::Footprint::encode_all(&[]).unwrap(),
        },
    }).unwrap();
    let snapshots = reserved.snapshots().unwrap();
    assert!(reserved.placed_arm().is_empty());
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
    assert_ne!(with.fold_digest(rtdb_value::coord::Lsn(0)).unwrap(), without.fold_digest(rtdb_value::coord::Lsn(0)).unwrap());

    let root = written(&with, &empty, &store).await;
    let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead).await.unwrap();
    assert_eq!(installed.head_image_with(&crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap().unwrap().admitted_schemas(), admitted.admitted_schemas());
    assert_eq!(installed.fold_digest(rtdb_value::coord::Lsn(0)).unwrap(), with.fold_digest(rtdb_value::coord::Lsn(0)).unwrap());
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
    assert_eq!(installed.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), catalog.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), "the cut names the page without changing its digest");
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
            name: "secret_pin".into(), time: 0, expires: 1_000, after: None, original_at: None, cursor_started: None,
        }), 1).unwrap();
    let catalog = empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![secret.clone()], at: Version(1) }).unwrap()
        .with_head_image_with(&meta, &crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap();
    let delta = catalog.write_delta(&empty, Lsn(1)).unwrap();
    let schema = catalog.root.schema_page.page.expect("a catalog with a table names its schema page");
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
    assert_eq!(installed.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), catalog.top_digest(rtdb_value::coord::Lsn(0)).unwrap());
}

fn sketched(row_count: i64, hashes: &[i32]) -> TableMeta {
    let utf8 = rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::Utf8);
    let mut sketch = rtdb_format::hll::Hll::default();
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
    let catalog = empty.with_table_catalog(Arc::new(schema)).step(Version(2), &flush(0, 1, 100)).unwrap();
    let root = written(&catalog, &empty, &store).await;

    let installed = BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)), &crate::BaseHead).await.unwrap();
    assert_eq!(installed.table_catalog().metadata(&table()).cloned(), stats);
    let utf8 = rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::Utf8);
    assert_eq!(installed.table_catalog().contributed_type(&table(), "name"), utf8, "the planner's column type survives install");
    assert_eq!(installed.tries(&table()).await.unwrap().files().len(), 1);
    assert_eq!(installed.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), root.digest);
}

#[tokio::test]
async fn no_catalog_page_but_the_tables_sketch_page_holds_a_sketch() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let stats = sketched(3, &[0x7eed_5eed, -0x1234_5678]);
    let sketch = stats.hlls["name"].clone();
    let schema = sketched_into(&registry(), stats);
    let catalog = empty.with_table_catalog(Arc::new(schema)).step(Version(2), &flush(0, 1, 100)).unwrap()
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
    let catalog = empty.with_table_catalog(Arc::new(schema)).step(Version(2), &flush(0, 1, 100)).unwrap()
        .with_sealed_sketches(store.as_ref()).await.unwrap();
    let oid = catalog.table_catalog().entry(&table()).unwrap().oid;
    let sketch = catalog.sketch_page_key(oid).unwrap().unwrap();
    let root = written(&catalog, &empty, &store).await;
    let indexing = read::reachable_index_pages(root, store.clone(), names.clone(), Arc::clone(&cache), &crate::BaseHead)
        .try_collect::<BTreeSet<_>>().await.unwrap();
    let current = read::reachable_pages(root, store.clone(), names.clone(), Arc::clone(&cache), &crate::BaseHead)
        .try_collect::<BTreeSet<_>>().await.unwrap();
    assert_eq!(current.difference(&indexing).cloned().collect::<Vec<_>>(), vec![sketch.clone()]);

    media.retire(&sketch).await.unwrap();
    let files = BoundedCatalog::reachable_files(root, store, names, cache, &crate::BaseHead).try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(files, vec![Arc::new(l0(100))]);
}

#[test]
fn a_change_of_statistics_alone_renames_the_stats_page_and_keeps_the_schema_page() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let first = sketched_into(&registry(), sketched(3, &[1]));
    let catalog = empty.with_table_catalog(Arc::new(first.clone()));
    let next = catalog.with_table_catalog(Arc::new(sketched_into(&first, sketched(2, &[2]))));
    assert_eq!(next.root.schema_page.page, catalog.root.schema_page.page, "the column types are unchanged");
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
    let base = installed(written(&empty.with_table_catalog(Arc::new(sketched_into(&registry(), sketched(3, &[1]))))
        .step(Version(2), &flush(0, 1, 100)).unwrap(), &empty, &store).await, &store).await;
    base.tries(&table()).await.unwrap();
    let replica = punctured(&base);
    assert_eq!(replica.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), base.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), "the root commits to the punctured page by its digest alone");
    assert!(replica.sketches_unavailable());

    let change = |catalog: &BoundedCatalog| {
        let registry = sketched_into(catalog.table_catalog(), sketched(2, &[2]));
        catalog.with_table_catalog(Arc::new(registry)).step(Version(4), &flush(1, 3, 101)).unwrap()
    };
    let (writer, reader, follower) = (change(&base), change(&base), change(&replica));
    assert_eq!(follower.root.next_page, writer.root.next_page, "both name the table's next sketch page, whatever they read");
    assert_eq!(follower.table_catalog().metadata(&table()).unwrap().hlls, BTreeMap::new(),
        "the replica folds no register it could not read");
    assert!(writer.top_digest(rtdb_value::coord::Lsn(0)).is_err() && follower.top_digest(rtdb_value::coord::Lsn(0)).is_err(), "no replica knows an unstored page's digest");
    let root = written(&writer, &base, &store).await;
    for (replica, what) in [(&writer, "the writer"), (&reader, "a replica that reads the sketches"), (&follower, "one that cannot")] {
        let adopted = replica.with_adopted_sketches(root).await.unwrap();
        assert_eq!(adopted.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), root.digest, "{what} reaches the root's digest");
        assert_eq!(adopted.table_catalog().metadata(&table()), reader.table_catalog().metadata(&table()),
            "{what} holds the writer's sketches");
    }

    let mut elsewhere = punctured(&base);
    elsewhere.sketches.insert(oid(&table()), SketchImage::Unsealed { name: ObjectName { space: database_id().into(), seq: LEAF_PAGE_SEQ | 9_999 }, bytes: None });
    assert!(elsewhere.with_adopted_sketches(root).await.unwrap().top_digest(rtdb_value::coord::Lsn(0)).is_err(),
        "a page named other than the replica named it is not taken, so the root is still refused");
    let mut disagreeing = reader.clone();
    let Some(SketchImage::Unsealed { name, .. }) = reader.sketches.get(&oid(&table())) else { panic!("the reader names an unstored page") };
    let other = encode(&SketchPage { hlls: sketched(1, &[9]).hlls }).unwrap();
    disagreeing.sketches.insert(oid(&table()), SketchImage::Unsealed { name: *name, bytes: Some(other) });
    assert!(disagreeing.with_adopted_sketches(root).await.unwrap().top_digest(rtdb_value::coord::Lsn(0)).is_err(),
        "a page opening to other registers than the replica folded is not taken");
}

#[tokio::test]
async fn a_writer_cannot_store_a_sketch_page_it_cannot_encode() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let base = installed(written(&empty.with_table_catalog(Arc::new(sketched_into(&registry(), sketched(3, &[1]))))
        .step(Version(2), &flush(0, 1, 100)).unwrap(), &empty, &store).await, &store).await;
    let replica = punctured(&base);
    let pending = replica.with_table_catalog(Arc::new(sketched_into(replica.table_catalog(), sketched(1, &[2]))));
    assert!(pending.sketches_pending());
    assert_eq!(pending.with_sealed_sketches(store.as_ref()).await.unwrap_err().code.name, "rtdb.catalog/sketch-unreadable");
    assert!(pending.top_digest(rtdb_value::coord::Lsn(0)).is_err(), "the root's digest is refused, never a digest of nothing");
    let cleared = pending.without_pending_sketches();
    assert_eq!(cleared.with_sealed_sketches(store.as_ref()).await.unwrap().top_digest(rtdb_value::coord::Lsn(0)).unwrap(), cleared.top_digest(rtdb_value::coord::Lsn(0)).unwrap());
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
    let catalog = empty.with_table_catalog(Arc::new(sketched_into(&registry(), erased))).step(Version(2), &flush(0, 1, 100)).unwrap();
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
    assert_eq!(reinstalled.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), root.digest, "the root still installs to its digest");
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
    let catalog = empty.with_table_catalog(Arc::new(schema)).step(Version(2), &flush(0, 1, 100)).unwrap();
    let root = written(&catalog, &empty, &store).await;
    let install = |fetches: usize| BoundedCatalog::install(root, store.clone(), rtdb_keys::memory::object_name_key(),
        PageCache::fetching_sketches(MemoryBudget::new(1 << 20), MemoryBudget::new(1 << 20), std::num::NonZeroUsize::new(fetches).unwrap()), &crate::BaseHead);

    for fetches in [1, 2, tables.len() + 3] {
        let installed = install(fetches).await.unwrap();
        assert_eq!(installed.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), root.digest, "{fetches} at once");
        for table in &tables {
            assert_eq!(installed.table_catalog().metadata(table).unwrap().hlls, catalog.table_catalog().metadata(table).unwrap().hlls,
                "{table}'s sketches, fetching {fetches} at once");
        }
    }

    let stored = install(1).await.unwrap();
    let key = |table: &TableRef| stored.sketch_page_key(oid(table)).unwrap().unwrap();
    puncture(&units, &key(&tables[1])).await;
    let installed = install(3).await.unwrap();
    assert_eq!(installed.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), root.digest, "a punctured page still installs to the root's digest");
    assert_eq!(installed.table_catalog().metadata(&tables[1]).unwrap().hlls, BTreeMap::new());
    assert_eq!(installed.table_catalog().metadata(&tables[2]).unwrap().hlls, catalog.table_catalog().metadata(&tables[2]).unwrap().hlls);

    use rtdb_blob::BlobStore as _;
    let tampered = rtdb_unit_store::unit_name::stored_key(&key(&tables[3])).unwrap();
    let ctx = rtdb_blob::ReadContext::foreground();
    let (stored, tag) = leaf.get_tagged(&tampered, &ctx).await.unwrap().expect("the sketch page is stored");
    let mut forged = stored.to_vec();
    *forged.last_mut().unwrap() ^= 1;
    assert!(leaf.delete_tagged(&tampered, &tag).await.unwrap());
    assert!(matches!(leaf.create(&tampered, Bytes::from(forged)).await.unwrap(), rtdb_blob::CreateOutcome::Created(_)));
    assert!(install(3).await.is_err(), "a page whose stored bytes differ from the root's digest is refused, however it was fetched");
}

#[tokio::test]
async fn a_renewed_oid_takes_its_tables_sketch_page_across_so_a_fresh_install_still_reads_the_sketches() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let base = installed(written(&empty.with_table_catalog(Arc::new(sketched_into(&registry(), sketched(3, &[1, 2]))))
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
    assert_eq!(follower.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), writer.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), "a replica that cannot read the page reaches its writer's root");

    let root = written(&writer, &base, &store).await;
    let fresh = installed(root, &store).await;
    assert_eq!(fresh.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), root.digest);
    assert_eq!(fresh.table_catalog().entry(&table()).unwrap().oid, renewed);
    assert_eq!(fresh.table_catalog().metadata(&table()).unwrap().hlls, held, "a fresh install reads the sketches under the new oid");
}

#[tokio::test]
async fn a_definition_ended_below_the_published_floor_is_pruned_alike_on_writer_and_follower() {
    use crate::catalog::{DefinitionEvent, DefinitionKey, DefinitionRow};
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let key = |version| DefinitionKey { scope: "xt".into(), id: "body".into(), version };
    let row = DefinitionRow { relation: "search_indexes".into(), iid: rtdb_value::id::Iid([7; 16]) };
    let put = |version, at| DefinitionEvent::Put { key: key(version), row: row.clone(), at: Timestamp(at), onward: true };
    let staged = registry().with_definition_events(&[put(1, 10)]).unwrap().with_definition_events(&[put(2, 20)]).unwrap();
    let first = staged.definition_ordinal(&key(1)).unwrap();
    let held = empty.with_allocations_of(&staged).unwrap().step(Version(2), &CatalogEvent::Advance).unwrap();
    assert_eq!(held.table_catalog().definition_ordinal(&key(1)), Some(first), "no floor passes the end yet");

    let window = std::time::Duration::ZERO;
    let below = held.with_published(Timestamp(19), window, None);
    assert_eq!(below.table_catalog().definition_ordinal(&key(1)), Some(first), "a read at 19 still resolves the first version");
    let writer = held.with_published(Timestamp(20), window, None);
    let follower = held.clone().with_published(Timestamp(20), window, None);
    assert_eq!(writer.table_catalog().definition_ordinal(&key(1)), None, "the floor passed the version's end");
    assert_eq!(writer.table_catalog().definition_of(first), None);
    assert!(writer.table_catalog().definition_ordinal(&key(2)).is_some());
    assert_ne!(writer.root.schema_page.page, held.root.schema_page.page, "the pruned schema page is renamed");
    assert_eq!(follower.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), writer.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), "a follower folding the same publish folds the same image");

    let stale = follower.with_allocations_of(&staged).unwrap();
    assert_eq!(stale.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), writer.top_digest(rtdb_value::coord::Lsn(0)).unwrap(),
        "a head's registry from before the floor does not bring the pruned version back");
    assert_eq!(follower.with_table_catalog(Arc::new(staged.clone())).table_catalog().definition_ordinal(&key(1)), None);

    let root = written(&writer.step(Version(3), &CatalogEvent::Advance).unwrap(), &empty, &store).await;
    let installed = installed(root, &store).await;
    assert_eq!(installed.table_catalog().definition_ordinal(&key(1)), None, "a fresh install holds no pruned version");
    let later = installed.with_allocations_of(&installed.table_catalog().with_definition_events(&[put(3, 30)]).unwrap()).unwrap();
    assert!(later.table_catalog().definition_ordinal(&key(3)).unwrap() > first, "no ordinal is given again");
}

#[test]
fn a_clear_of_the_sketches_brings_a_replica_that_cannot_read_them_back_to_its_writers_image() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
    let mut writer = empty.with_table_catalog(Arc::new(sketched_into(&registry(), sketched(3, &[1]))))
        .step(Version(2), &flush(0, 1, 100)).unwrap();
    let name = match writer.sketches.get(&oid(&table())) { Some(SketchImage::Unsealed { name, .. }) => *name, other => panic!("{other:?}") };
    let bytes = encode(&SketchPage { hlls: writer.table_catalog().metadata(&table()).unwrap().hlls.clone() }).unwrap();
    writer.sketches.insert(oid(&table()), SketchImage::Held { page: PageRef { name, digest: [7; 32] }, bytes });
    let replica = punctured(&writer);
    let pending = replica.with_table_catalog(Arc::new(sketched_into(replica.table_catalog(), sketched(1, &[2]))));
    let ahead = writer.with_table_catalog(Arc::new(sketched_into(writer.table_catalog(), sketched(1, &[2]))));
    let clear = |catalog: &BoundedCatalog| {
        catalog.with_table_catalog(Arc::new(catalog.table_catalog().with_sketches_dropped(&table(), Version(5), Timestamp(5))))
    };
    let (writer, replica) = (clear(&ahead), clear(&pending));
    assert!(!replica.sketches_unavailable());
    assert_eq!(replica.top_digest(rtdb_value::coord::Lsn(0)).unwrap(), writer.top_digest(rtdb_value::coord::Lsn(0)).unwrap());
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
    assert_eq!(empty.step(Version(2), &flush(0, 1, 100)).unwrap_err(), CatalogRefusal(Decision::UnregisteredOid(oid(&table()))));
    assert_eq!(empty.step(Version(1), &CatalogEvent::BatchTouch { tables: vec![table()], at: Version(1) }).unwrap_err(),
        CatalogRefusal(Decision::Unregistered(table())));
    let registered = empty.with_allocations_of(&registry()).unwrap();
    assert!(registered.step(Version(2), &flush(0, 1, 100)).is_ok(), "once the allocator gave it an oid, the table folds");
}

fn anchor_key(byte: u8) -> rtdb_value::unit_digest::UnitAnchorKey {
    rtdb_value::unit_digest::UnitAnchorKey::of(&[byte, 0x02, 0x3e, 0x96, 0xab, 0xe5, 0xf6, 0x14]).unwrap()
}

/// SHARD-v2 §5.1 §2 (R56): a never-placed head names no anchor table, so its top page ends where it ended before anchors
/// had a page; a placed head's anchors go to a page the top page names, which an install restores into the head, and an
/// unchanged table names no new page.
#[tokio::test]
async fn a_root_names_its_head_s_anchor_table_and_an_install_restores_it() {
    use crate::history::{AnchorChange, test_head::{TestRouting, TestRoutingCodec, admit_for_routing}};
    use rtdb_value::id::Place;

    let inventory = (&TestRoutingCodec as &dyn crate::HeadExtension).inventory().unwrap();
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let keys = rtdb_keys::memory::object_name_key();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), keys.clone(), Arc::clone(&cache));
    let never = DbHead::genesis([1; 16]);
    let bare = empty.with_head_image_with(&never, &crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap();
    assert!(bare.root.anchors.page.is_none() && bare.anchor_table().is_empty(), "a never-placed head names no anchor table");
    let delta = bare.write_delta(&empty, Lsn(0)).unwrap();
    let (_, top) = delta.pages.last().unwrap();
    let decoded = decode_top(top).unwrap();
    assert!(decoded.anchors.is_none());
    assert_eq!(bincode::serialize(&decoded).unwrap(), top.to_vec(), "nothing follows the positional fields at N = 1");

    let open = TestRouting::default().install(&admit_for_routing(&never).unwrap()).fold_anchor(&anchor_key(1), &AnchorChange::Register { place: Place::At([0x5a, 0x6b, 0x7c, 0x8d]) }).unwrap()
        .fold_anchor(&anchor_key(2), &AnchorChange::Register { place: Place::Home }).unwrap();
    let first = empty.with_head_image_with(&open, &TestRoutingCodec, &inventory).unwrap();
    assert!(first.root.anchors.page.is_some());
    assert_eq!(first.with_head_image_with(&open, &TestRoutingCodec, &inventory).unwrap().write_delta(&first, Lsn(first.at().0)).unwrap().pages.len(), 1,
        "an unchanged anchor table names no new page");
    let delta = first.write_delta(&empty, Lsn(first.at().0)).unwrap();
    assert_eq!(delta.life_edges(&TestRoutingCodec).unwrap().len(), delta.pages.len(), "the anchor page is a child of the root");
    let root = written(&first, &empty, &store).await;
    let installed = BoundedCatalog::install(root, store.clone(), keys.clone(), Arc::clone(&cache), &TestRoutingCodec).await.unwrap();
    assert_eq!(installed.anchor_table().rows(), TestRouting::of(&open).scopes.anchors());
    let head = installed.head_image_with(&TestRoutingCodec, &inventory).unwrap().unwrap();
    let recovered = &TestRouting::of(&head).scopes;
    let key = anchor_key(1);
    assert!(recovered.anchor(&key).is_some());
    assert_eq!(key.cell(), rtdb_value::cell::Cell::At(0x0102_3e96_abe5_f614));
    assert_eq!(recovered.anchors(), TestRouting::of(&open).scopes.anchors(),
        "the install restores the anchors the snapshot does not carry");
}

#[tokio::test]
async fn a_non_home_anchor_page_with_a_home_anchor_refuses() {
    use crate::history::{AnchorChange, test_head::{TestRouting, TestRoutingCodec, admit_for_routing}};
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_value::{id::Place, unit_digest::UnitAnchorKey};

    let store = rtdb_unit_store::memory::writer();
    let keys = rtdb_keys::memory::object_name_key();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let home = BoundedCatalog::empty(database_id(), registry(), store.clone(), keys.clone(), Arc::clone(&cache));
    let empty = home.with_catalog_id(shard_catalog_id(database_id(), ShardId(1)))
        .with_places(Some(vec![PlaceRange::Prefixes { start: [0xff; 4], end: None }])).unwrap();
    let inventory = (&TestRoutingCodec as &dyn crate::HeadExtension).inventory().unwrap();
    let unit = UnitAnchorKey::of(&[0xff; 8]).unwrap();
    let legacy = TestRouting::default().install(&admit_for_routing(&DbHead::genesis([1; 16])).unwrap())
        .fold_anchor(&unit, &AnchorChange::Register { place: Place::At([0xff; 4]) }).unwrap();
    let numeric = TestRouting::default().install(&admit_for_routing(&DbHead::genesis([1; 16])).unwrap())
        .fold_anchor(&anchor_key(0xff), &AnchorChange::Register { place: Place::At([0xff; 4]) }).unwrap();
    let numeric_root = empty.step(Version(1), &CatalogEvent::Advance).unwrap().with_head_image_with(&numeric, &TestRoutingCodec, &inventory).unwrap();
    let root = written(&numeric_root, &empty, &store).await;
    assert!(BoundedCatalog::install(root, store.clone(), keys.clone(), Arc::clone(&cache), &TestRoutingCodec).await.is_ok());
    let legacy_root = numeric_root.step(Version(2), &CatalogEvent::Advance).unwrap().with_head_image_with(&legacy, &TestRoutingCodec, &inventory).unwrap();
    let root = written(&legacy_root, &numeric_root, &store).await;
    let refusal = BoundedCatalog::install(root, store, keys, cache, &TestRoutingCodec).await.unwrap_err();
    assert_eq!(refusal.code, crate::errors::FORMAT_UNSUPPORTED);
    assert_eq!(refusal.context.get("reason"), Some(&"home-anchor-off-home".into()));
}

/// SHARD-v2 §5.1 §2 (R56, fork anchor): a fork child's catalog drops the parent's anchor-table page, frozen plans and all,
/// so the child starts with no anchors and its root names none. (Unrun; fixture guessed from the sibling test.)
#[tokio::test]
async fn a_fork_child_s_catalog_drops_its_parent_s_anchor_table() {
    use crate::history::{AnchorChange, test_head::{TestRouting, TestRoutingCodec, admit_for_routing}};
    use rtdb_value::id::Place;

    let inventory = (&TestRoutingCodec as &dyn crate::HeadExtension).inventory().unwrap();
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let keys = rtdb_keys::memory::object_name_key();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), keys.clone(), Arc::clone(&cache));
    let frozen = TestRouting::default().install(&admit_for_routing(&DbHead::genesis([1; 16])).unwrap())
        .fold_anchor(&anchor_key(1), &AnchorChange::Register { place: Place::At([0x5a, 0x6b, 0x7c, 0x8d]) }).unwrap()
        .fold_anchor(&anchor_key(1), &AnchorChange::Erasing { plan: [7; 32], since_micros: 5, attempt: crate::history::AnchorAttempt::Unqualified }).unwrap();
    let parent = empty.with_head_image_with(&frozen, &TestRoutingCodec, &inventory).unwrap();
    assert!(parent.root.anchors.page.is_some());
    let root = written(&parent, &empty, &store).await;
    let installed = BoundedCatalog::install(root, store.clone(), keys.clone(), Arc::clone(&cache), &TestRoutingCodec).await.unwrap();
    assert!(!installed.anchor_table().is_empty());

    let child = installed.reincarnate(SpaceId([4; 32]), Version(2));
    assert!(child.anchor_table().is_empty() && child.root.anchors.page.is_none(), "the child inherits no anchor page");
    assert!(child.head_image_with(&TestRoutingCodec, &inventory).unwrap().is_some_and(|head| TestRouting::of(&head).scopes.anchors().is_empty()),
        "the child's head restores no anchor");
    let localized = child.localize_fork_pages().await.unwrap();
    assert!(localized.root.anchors.page.is_none(), "localizing renames no anchor page");
}

/// SHARD-v2 §5.1 §2 (R56): once a purged unit's live row is its tombstone, the owner's next root names a page that holds only
/// the tombstone `{digest, closed, plan history}` and no place id; installing it gives a head whose anchor is the tombstone,
/// while the older root, until it retires, still names the older page, which retires with it.
#[tokio::test]
async fn the_next_root_after_a_purge_names_a_tombstone_only_anchor_table() {
    use crate::history::{AnchorChange, test_head::{TestRouting, TestRoutingCodec, admit_for_routing}};
    use rtdb_value::id::Place;

    let inventory = (&TestRoutingCodec as &dyn crate::HeadExtension).inventory().unwrap();
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let keys = rtdb_keys::memory::object_name_key();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), keys.clone(), Arc::clone(&cache));
    let open = TestRouting::default().install(&admit_for_routing(&DbHead::genesis([1; 16])).unwrap())
        .fold_anchor(&anchor_key(1), &AnchorChange::Register { place: Place::At([0x5a, 0x6b, 0x7c, 0x8d]) }).unwrap()
        .fold_anchor(&anchor_key(2), &AnchorChange::Register { place: Place::At([0x11, 0x22, 0x33, 0x44]) }).unwrap();
    let older = written(&empty.with_head_image_with(&open, &TestRoutingCodec, &inventory).unwrap(), &empty, &store).await;
    let installed = BoundedCatalog::install(older, store.clone(), keys.clone(), Arc::clone(&cache), &TestRoutingCodec).await.unwrap();

    let compacted = installed.head_image_with(&TestRoutingCodec, &inventory).unwrap().unwrap()
        .fold_anchor(&anchor_key(1), &AnchorChange::Erasing { plan: [9; 32], since_micros: 1, attempt: crate::history::AnchorAttempt::Unqualified }).unwrap()
        .fold_anchor(&anchor_key(1), &AnchorChange::Close { plan: [9; 32], at: 4, attempt: crate::history::AnchorAttempt::Unqualified }).unwrap()
        .fold_anchor(&anchor_key(1), &AnchorChange::Compact).unwrap();
    let tombstones = TestRouting::of(&compacted).scopes.tombstones();
    assert_eq!(installed.anchor_table().compactable(&tombstones).count(), 1, "the root still holds the purged unit's places");

    let next = installed.with_head_image_with(&compacted, &TestRoutingCodec, &inventory).unwrap();
    let delta = next.write_delta(&installed, Lsn(5)).unwrap();
    assert_eq!(delta.life_edges(&TestRoutingCodec).unwrap().len(), delta.pages.len());
    for (key, bytes) in delta.objects().unwrap() { put_unit(&store, &key, bytes).await; }
    let (_, page) = delta.pages.iter().find(|(name, _)| Some(*name) == next.root.anchors.page.map(|page| page.name)).unwrap();
    assert!(!page.windows(4).any(|window| window == [0x5a, 0x6b, 0x7c, 0x8d]), "the purged unit's place id is gone");
    assert!(page.windows(4).any(|window| window == [0x11, 0x22, 0x33, 0x44]), "another unit's registration stays");

    let current = BoundedCatalog::install(delta.root().unwrap(), store.clone(), keys.clone(), Arc::clone(&cache), &TestRoutingCodec).await.unwrap();
    let row = &current.anchor_table().rows()[&anchor_key(1)];
    assert!(row.places.is_empty() && row.children.is_empty() && row.parent.is_none() && row.erasing.is_none(), "{row:?}");
    assert_eq!((row.closed, row.plans.clone(), row.compacted), (Some(4), vec![[9; 32]], true));
    assert_eq!(current.anchor_table().compactable(&tombstones).count(), 0, "the current root holds only the tombstone");
    let restored = current.head_image_with(&TestRoutingCodec, &inventory).unwrap().unwrap();
    assert_eq!(TestRouting::of(&restored).scopes.anchor(&anchor_key(1)), tombstones.get(&anchor_key(1)));

    let retained = BoundedCatalog::install(older, store.clone(), keys.clone(), Arc::clone(&cache), &TestRoutingCodec).await.unwrap();
    assert_eq!(retained.anchor_table().compactable(&tombstones).count(), 1, "an older root keeps its page until it retires");
    let changes = installed.changes_to(&next).await.unwrap();
    assert!(changes.retired_pages.contains(&installed.store.key(installed.root.anchors.page.unwrap()).unwrap()),
        "the older page retires with the root that names it");
}

#[test]
fn an_owned_table_install_would_refuse_is_never_registered() {
    let unsupported = TableRef::new("rtdb_owned_v1", "unsupported");
    assert!(TableCatalog::default().with_entries_for([unsupported]).is_err());
}
