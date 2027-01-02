use super::*;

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
async fn erasing_the_last_live_row_removes_the_census_root() -> Result<()> {
    use crate::census::RowSize;
    use rtdb_storage_encoding::id::Iid;
    use rtdb_value::time::Interval;

    let store = rtdb_unit_store::memory::writer();
    let keys = rtdb_keys::memory::object_name_key();
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), keys.clone(), PageCache::new(MemoryBudget::new(0)));
    let inventory = crate::catalog::roots::base_inventory();
    let mut meta = DbHead::genesis([1; 16]);
    let row = (Iid::MIN, Iid([7; 16]));
    let at = Timestamp(1);
    let valid = Interval::new(at, Timestamp::MAX)?;
    meta.census_fold_mut().advance(at)?;
    meta.census_fold_mut().put(row, at, valid, RowSize { key_bytes: 8, value_bytes: 13, index_bytes: 0 })?;
    let first = empty.with_head_image_with(&meta, &crate::BaseHead, &inventory)?;
    let root = written(&first, &empty, &store).await;
    let cache = PageCache::new(MemoryBudget::new(0));
    let before = BoundedCatalog::install(root, store.clone(), keys.clone(), cache, &crate::BaseHead).await?;
    assert!(before.root.census.page().is_some());
    let mut meta = before.head_image_with(&crate::BaseHead, &inventory)?.unwrap();
    assert_eq!(meta.census_aggregate().table(Iid::MIN).live_keys, 1);

    meta.census_fold_mut().erase(row)?;
    let after = before.with_head_image_with(&meta, &crate::BaseHead, &inventory)?;
    assert!(after.root.census.page().is_none());
    let (mut removed, mut added) = (Default::default(), Default::default());
    before.root.census.changes(&after.root.census, &mut removed, &mut added);
    assert_eq!((removed.len(), added.len()), (1, 0));
    let delta = after.write_delta(&before, Lsn(2))?;
    assert_eq!(delta.life_edges()?.len(), delta.pages.len());
    for (key, bytes) in delta.objects()? { put_unit(&store, &key, bytes).await; }
    let cache = PageCache::new(MemoryBudget::new(0));
    let reopened = BoundedCatalog::install(delta.root().unwrap(), store, keys, cache, &crate::BaseHead).await?;
    let restored = reopened.head_image_with(&crate::BaseHead, &inventory)?.unwrap();
    assert_eq!(restored.census_aggregate(), meta.census_aggregate());
    assert_eq!(restored.census_aggregate().table(Iid::MIN).live_keys, 0);
    Ok(())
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
    // Keep the register count on one side of the 16,384 varint boundary when erasing one key.
    const ROWS: u32 = 16_400;
    for n in 0..ROWS {
        meta.census_fold_mut().put(row_id(n), at, valid, size)?;
    }
    let first = empty.with_head_image_with(&meta, &crate::BaseHead, &crate::catalog::roots::base_inventory())?;
    let mut pages = Vec::new();
    first.root.census.write(&|_| true, &mut pages);
    assert_eq!(pages.len(), 17, "one branch and sixteen leaves");
    let root = written(&first, &empty, &store).await;
    let reopened = BoundedCatalog::install(root, store.clone(), keys.clone(), cache, &crate::BaseHead).await?;
    assert!(first.section_sizes().on(RootPage::Registers) > 0);
    assert_eq!(reopened.section_sizes(), first.section_sizes(), "an opener counts what the writer counted");
    let mut meta = reopened.head_image_with(&crate::BaseHead, &crate::catalog::roots::base_inventory())?.unwrap();
    assert_eq!(meta.census_aggregate().table(Iid::MIN).live_keys, u64::from(ROWS));

    meta.census_fold_mut().erase(row_id(4))?;
    let next = reopened.with_head_image_with(&meta, &crate::BaseHead, &crate::catalog::roots::base_inventory())?;
    let delta = next.write_delta(&reopened, Lsn(2))?;
    let (mut removed, mut added) = (Default::default(), Default::default());
    reopened.root.census.changes(&next.root.census, &mut removed, &mut added);
    assert_eq!((removed.len(), added.len()), (2, 2), "only the branch and the changed leaf are replaced");
    let (before, after) = (&reopened.root.head, &next.root.head);
    assert_eq!(before.pages.len(), after.pages.len());
    let mut rewritten = 0;
    for (slot, (old, new)) in before.pages.iter().zip(after.pages.iter()).enumerate() {
        let same = head::page(&before.bytes, slot).unwrap() == head::page(&after.bytes, slot).unwrap();
        assert_eq!(old == new, same, "register slot {slot}");
        rewritten += usize::from(!same);
    }
    assert!(rewritten > 0 && rewritten < before.pages.len());
    assert_eq!(delta.pages.len(), added.len() + rewritten + 1, "the top page is written last");
    assert!(delta.pages.len() < 8);
    assert_eq!(delta.life_edges()?.len(), delta.pages.len());
    let changes = reopened.changes_to(&next).await?;
    assert_eq!(changes.retired_pages.len(), removed.len() + rewritten);
    assert_eq!(changes.added_pages.len(), added.len() + rewritten);

    for (key, bytes) in delta.objects()? { put_unit(&store, &key, bytes).await; }
    let cache = PageCache::new(MemoryBudget::new(0));
    let installed = BoundedCatalog::install(delta.root().unwrap(), store, keys, cache, &crate::BaseHead).await?;
    let restored = installed.head_image_with(&crate::BaseHead, &crate::catalog::roots::base_inventory())?.unwrap();
    assert_eq!(restored.census_aggregate(), meta.census_aggregate());
    assert_eq!(restored.census_aggregate().table(Iid::MIN).live_keys, u64::from(ROWS - 1));
    Ok(())
}

#[tokio::test]
async fn a_census_batch_allocates_only_the_pages_in_its_delta() -> Result<()> {
    check_census_batch(8_256).await
}

#[tokio::test]
async fn revising_a_single_census_leaf_preserves_unchanged_rows_without_allocating_branches() -> Result<()> {
    check_census_batch(640).await
}

async fn check_census_batch(per_prefix: u16) -> Result<()> {
    use crate::census::RowSize;
    use rtdb_storage_encoding::id::Iid;
    use rtdb_value::time::Interval;

    let store = rtdb_unit_store::memory::writer();
    let keys = rtdb_keys::memory::object_name_key();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let empty = BoundedCatalog::empty(database_id(), registry(), store.clone(), keys.clone(), Arc::clone(&cache));
    let inventory = crate::catalog::roots::base_inventory();
    let mut meta = DbHead::genesis([1; 16]);
    let valid = Interval::new(Timestamp(1), Timestamp::MAX)?;
    let size = RowSize { key_bytes: 8, value_bytes: 13, index_bytes: 0 };
    let row_id = |prefix: u8, n: u16| {
        let mut iid = [0; 16];
        iid[0] = prefix;
        iid[1] = (n % 16) as u8;
        iid[2..4].copy_from_slice(&n.to_le_bytes());
        (Iid::MIN, Iid(iid))
    };
    for prefix in [0x10, 0x30, 0x50] {
        for n in 0..per_prefix {
            meta.census_fold_mut().put(row_id(prefix, n), Timestamp(1), valid, size)?;
        }
    }
    let base = empty.with_head_image_with(&meta, &crate::BaseHead, &inventory)?;
    let root = written(&base, &empty, &store).await;
    let base = BoundedCatalog::install(root, store.clone(), keys.clone(), Arc::clone(&cache), &crate::BaseHead).await?;

    // Drop one prefix, change another, keep one untouched and add a new prefix.
    let larger = RowSize { value_bytes: 21, ..size };
    for n in 0..per_prefix {
        meta.census_fold_mut().erase(row_id(0x10, n))?;
        match n % 3 {
            0 => {
                meta.census_fold_mut().erase(row_id(0x30, n))?;
                meta.census_fold_mut().put(row_id(0x30, n + per_prefix), Timestamp(2), valid, size)?;
            }
            1 => { meta.census_fold_mut().put(row_id(0x30, n), Timestamp(2), valid, larger)?; }
            _ => {}
        }
        meta.census_fold_mut().put(row_id(0x70, n), Timestamp(2), valid, size)?;
    }
    let next = base.with_head_image_with(&meta, &crate::BaseHead, &inventory)?;
    let delta = next.write_delta(&base, Lsn(2))?;
    if per_prefix == 640 {
        let mut pages = Vec::new();
        next.root.census.write(&|_| true, &mut pages);
        assert_eq!(pages.len(), 1);
    }
    // The top page takes its name from the cut. Only the other pages take ordinals.
    assert_eq!(next.next_page() - base.next_page(), (delta.pages.len() - 1) as u64);
    let unchanged = next.with_head_image_with(&meta, &crate::BaseHead, &inventory)?;
    assert_eq!(unchanged.next_page(), next.next_page());

    let root = written(&next, &base, &store).await;
    let restored = BoundedCatalog::install(root, store, keys, cache, &crate::BaseHead).await?;
    let head = restored.head_image_with(&crate::BaseHead, &inventory)?.unwrap();
    assert_eq!(head.census_fold().rows(), meta.census_fold().rows());
    Ok(())
}

#[tokio::test]
async fn scheduled_census_changes_split_a_page_even_at_the_last_table_digit() -> Result<()> {
    use crate::census::{CensusFold, RowSize};
    use rtdb_storage_encoding::id::Iid;
    use rtdb_value::time::Interval;

    let unit_store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let raw_store: Arc<UnitStore> = Arc::clone(&unit_store);
    let keys = rtdb_keys::memory::object_name_key();
    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let db = uuid::Uuid::from_u128(19);
    let catalog = BoundedCatalog::empty(super::super::database_id(db), registry(), raw_store.clone(), keys.clone(), cache);

    let mut census = CensusFold::empty();
    let at = Timestamp(10);
    let size = RowSize { key_bytes: 8, value_bytes: 13, index_bytes: 0 };
    for suffix in [1, 2] {
        let mut table = [0; 16];
        table[15] = suffix;
        for n in 0..2_048 {
            let from = 20 + 2 * n;
            let valid = Interval::new(Timestamp(from), Timestamp(from + 1))?;
            census.put((Iid(table), Iid::MIN), at, valid, size)?;
        }
    }
    assert!(census.rows().values().all(|row| row.scheduled_changes() == 4_096));
    let (digest, written) = write_census_snapshot(db, &census, &keys, &unit_store).await?;
    // One root, 64 branch labels and two distinct leaves.
    assert_eq!(written.len(), 67);
    assert_eq!(catalog.read_census_snapshot(db, digest).await?.rows(), census.rows());
    Ok(())
}

#[test]
fn compact_census_leaves_repeat_only_the_immediately_preceding_fields() -> Result<()> {
    use crate::census::{CensusFold, RowSize};
    use census_pages::CensusPage;
    use rtdb_storage_encoding::id::Iid;
    use rtdb_value::time::Interval;

    type Contribution = (RowSize, i64, u64, u64);
    type Timeline = (i64, Option<Contribution>, Vec<(i64, Option<Contribution>)>);
    #[derive(serde::Serialize)]
    enum Wire {
        Leaf(Vec<(Option<Iid>, Iid, Option<Timeline>)>),
    }

    let at = Timestamp(10);
    let valid = Interval::new(at, Timestamp::MAX)?;
    let mut census = CensusFold::empty();
    let (a, b) = (Iid([1; 16]), Iid([2; 16]));
    for (id, value_bytes) in [((a, a), 17), ((a, b), 17), ((b, a), 17), ((b, b), 80_000)] {
        census.put(id, at, valid, RowSize { key_bytes: 8, value_bytes, index_bytes: 0 })?;
    }
    let rows: Vec<_> = census.rows().iter().map(|(&id, row)| (id, row.clone())).collect();
    let encoded = encode_census(&CensusPage::Leaf(rows.clone()))?;
    let timeline = |delta, value_bytes| -> Timeline {
        let size = RowSize { key_bytes: 8, value_bytes, index_bytes: 0 };
        // The contribution starts at the row's time, so its relative time is zero.
        (delta, Some((size, 0, 0, 0)), Vec::new())
    };
    let fields = vec![
        (Some(a), a, Some(timeline(10, 17))), (None, b, None),
        (Some(b), a, None), (None, b, Some(timeline(0, 80_000))),
    ];
    assert_eq!(encoded, encode_census(&Wire::Leaf(fields.clone()))?);
    let CensusPage::Leaf(restored) = decode_census(&encoded)? else { panic!("expected leaf") };
    assert_eq!(restored, rows);

    for (index, table, row) in [
        (0, None, Some(timeline(10, 17))), (0, Some(a), None),
        (1, Some(a), None), (1, None, Some(timeline(0, 17))),
    ] {
        let mut bad = fields.clone();
        bad[index] = (table, fields[index].1, row);
        assert!(decode_census::<CensusPage>(&encode_census(&Wire::Leaf(bad))?).is_err());
    }
    for invalid in [Vec::new(), vec![fields[0].clone(); 8_193]] {
        assert!(decode_census::<CensusPage>(&encode_census(&Wire::Leaf(invalid))?).is_err());
    }
    let mut extra = encoded.to_vec();
    extra.push(0);
    assert!(decode_census::<CensusPage>(&extra).is_err());
    assert!(decode_census::<CensusPage>(&encoded[..encoded.len() - 1]).is_err());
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
    let catalog = BoundedCatalog::empty(super::super::database_id(db), registry(), raw_store.clone(), keys.clone(), cache);

    let mut census = CensusFold::empty();
    let at = Timestamp(10);
    let valid = Interval::new(at, Timestamp::MAX)?;
    let size = RowSize { key_bytes: 9, value_bytes: 17, index_bytes: 0 };
    census.advance(at)?;
    for n in 0..8_193u32 {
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

    let root_key = ObjectKey::new(format!("catalog/{}/census-{}", hex(&super::super::database_id(db).0), hex(&keys.name(&digest))))?;
    let mut wrong = raw_store.read_object(&root_key, rtdb_store::ObjectRead::Whole).await?.to_vec();
    // The root variant and format each occupy one byte in the compact encoding.
    assert_eq!(&wrong[..2], &[2, 9]);
    wrong[1] = 8;
    let wrong_digest = sha256(&wrong);
    let wrong_key = ObjectKey::new(format!("catalog/{}/census-{}", hex(&super::super::database_id(db).0), hex(&keys.name(&wrong_digest))))?;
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
