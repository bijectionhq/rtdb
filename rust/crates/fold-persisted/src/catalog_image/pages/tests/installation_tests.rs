use super::*;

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
fn largest_l0_count_follows_its_own_catalog_across_changes() {
    let store = rtdb_unit_store::memory::writer();
    let empty = BoundedCatalog::empty(database_id(), registry(), store, rtdb_keys::memory::object_name_key(),
        PageCache::new(MemoryBudget::new(1 << 20)));
    let other = TableRef::new("public", "other");
    assert!(!empty.contains_table(&other));
    assert_eq!(empty.max_l0_count(), None);
    let bare = empty.step(Version(1), &erase_of(other.clone(), 1)).unwrap();
    assert!(bare.contains_table(&other));
    assert!(!bare.contains_table(&table()));
    assert_eq!(bare.max_l0_count(), Some(0));
    let first = bare.step(Version(2), &flush(0, 1, 100)).unwrap();
    assert_eq!(first.max_l0_count(), Some(1));
    let second = first.step(Version(4), &flush(1, 3, 101)).unwrap();
    assert_eq!(second.max_l0_count(), Some(2));
    let mut branch = second.clone();
    branch.tables.remove(&table());
    assert_eq!(branch.max_l0_count(), Some(0));
    branch.tables.remove(&other);
    assert_eq!(branch.max_l0_count(), None);
    assert_eq!(second.max_l0_count(), Some(2));
    assert_eq!(first.max_l0_count(), Some(1));
    assert_eq!(empty.max_l0_count(), None);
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
    assert_eq!(installed.max_l0_count(), Some(1));
    assert!(installed.contains_table(&table()));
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
