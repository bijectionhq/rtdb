use super::*;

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
