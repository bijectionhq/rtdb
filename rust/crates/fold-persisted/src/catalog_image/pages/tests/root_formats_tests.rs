use super::*;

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
    let bad_label = census_pages::CensusPage::Branch(vec![(16, leaf)]);
    assert_eq!(bad_label.children(parent).unwrap_err().code, crate::errors::CORRUPT_PAGE);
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
fn catalog_refuses_the_page_format_with_smaller_census_leaves() {
    refuses_retired_page_format(42);
}

#[test]
fn catalog_refuses_absolute_census_timestamps() {
    refuses_retired_page_format(41);
}

#[test]
fn catalog_refuses_the_fixed_width_census_encoding() {
    refuses_retired_page_format(40);
}

#[test]
fn catalog_refuses_the_page_format_with_full_byte_census_branches() {
    refuses_retired_page_format(39);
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
