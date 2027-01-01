use super::*;
use rtdb_storage_encoding::coord::TimedCut;

#[test]
fn a_replayed_import_requires_the_opened_predecessor_and_recorded_time() -> Result<()> {
    use rtdb_history::lineage::ForkPoint;
    let child = Uuid::from_u128(1);
    let source = Uuid::from_u128(2);
    let cut = TimedCut { basis: rtdb_storage_encoding::coord::Cut::new(source.into_bytes(), 40), system_time: Timestamp(100) };
    let birth = ForkedBirth::imported(child.into(), source.into(), ForkPoint { cut }, [8; 32], rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])))?;
    let origin = birth.import_cut().unwrap();
    let image = birth::Image {
        at: 0, digest: Some([8; 32]), child: child.into_bytes(), lost: Some(source.into_bytes()),
        version: 40, time: 100,
    };
    let check = |candidate| birth::check(1, Some(&origin), || Some(candidate)).map_err(invalid_import);
    check(image)?;
    for wrong in [
        birth::Image { at: 1, ..image },
        birth::Image { digest: None, ..image },
        birth::Image { digest: Some([9; 32]), ..image },
        birth::Image { child: [3; 16], ..image },
        birth::Image { lost: None, ..image },
        birth::Image { lost: Some([3; 16]), ..image },
        birth::Image { version: 41, ..image },
        birth::Image { time: Timestamp::MIN.0, ..image },
        birth::Image { time: 99, ..image },
        birth::Image { time: 101, ..image },
    ] {
        assert_eq!(check(wrong).unwrap_err().code, rtdb_tx_contract::errors::MULTI_REPLAY);
    }
    assert!(birth::check(1, None, || Some(image)).is_err());
    assert!(birth::check(1, Some(&origin), || None).is_err());
    assert!(birth::check(1, None, || None).is_ok());
    assert!(birth::check(2, None, || panic!("ordinary records have no birth to load")).is_ok());
    Ok(())
}

/// An earlier build kept counting the rows of a table that one commit dropped and defined again, and signed such a census.
#[tokio::test]
async fn a_mask_that_an_earlier_build_recorded_opens_and_an_opened_census_counts_only_present_tables() -> Result<()> {
    use rtdb_fold_core::erasure::{EraseMark, LineageErasures};
    use rtdb_fold_persisted::{
        catalog::{roots, write_census_snapshot}, census::{CountedChange, RowSize, table_id}, meta::BranchTable, sections::CensusSnapshot,
    };
    use rtdb_storage_encoding::{coord::{Cut, TimedCut}, id::Iid};
    use {rtdb_storage_encoding::id::TableRef, rtdb_value::time::Interval};

    let catalogs = crate::follower::tests::test_catalogs();
    let database = Uuid::from_u128(42);
    let table = TableRef::new("app", "rows");
    let empty = roots::empty(database, &catalogs);
    let at = Timestamp(20);
    let defined = |generation| -> Result<_> {
        let meta = empty.meta.advance(TimedCut { basis: Cut::new(database.into_bytes(), 2), system_time: at })?
            .define(table.clone(), BranchTable { generation, ..BranchTable::default() }, Timestamp::MIN)?;
        Ok(empty.clone().with_meta(Arc::new(meta)))
    };
    let head = defined(2)?;
    let id = table_id(head.snapshot().lineage_keys(), &table);
    let counted = |head: &HeadState, versions: &[(u8, u64)]| -> Result<_> {
        let mut fold = head.meta.census_fold().clone();
        for &(iid, version) in versions {
            let size = RowSize { key_bytes: 1, value_bytes: 1, index_bytes: 0 };
            let mark = EraseMark { time: at, version, ordinal: 0 };
            fold.apply((id, Iid([iid; 16])), at, Interval::ALL, mark, CountedChange::Put(size))?;
        }
        Ok(head.clone().with_census(fold))
    };
    let counting = |versions: &[(u8, u64)]| counted(&head, versions);
    let none = LineageErasures::default();
    let earlier = counting(&[(4, 1), (5, 2)])?;
    let names = catalogs.lineage_keys.object_names();
    let mut recorded = earlier.census_for_lineage_masks(Timestamp(31), &none)?;
    assert_eq!(recorded.aggregate().total()?.live_keys, 2);
    let (digest, _) = write_census_snapshot(database, &recorded, names, &catalogs.store).await?;
    let snapshot = CensusSnapshot::base(digest);

    let stale = counting(&[(5, 2)])?.load_lineage_mask_census(&snapshot, &none).await;
    assert_eq!(stale.err().unwrap().code, rtdb_fold_persisted::errors::SNAPSHOT_MISMATCH);
    let other = counting(&[(6, 2)])?.load_lineage_mask_census(&snapshot, &none).await;
    assert_eq!(other.err().unwrap().code, rtdb_fold_persisted::errors::SNAPSHOT_MISMATCH);

    recorded.apply((id, Iid([4; 16])), at, Interval::ALL, EraseMark { time: at, version: 2, ordinal: 0 }, CountedChange::Delete)?;
    assert_eq!(recorded.aggregate().total()?.live_keys, 1);
    let (digest, _) = write_census_snapshot(database, &recorded, names, &catalogs.store).await?;
    let snapshot = CensusSnapshot::base(digest);
    let later = counting(&[(5, 2)])?.load_lineage_mask_census(&snapshot, &none).await?;
    assert_eq!(later.aggregate(), recorded.aggregate());

    let state = Committed::over(earlier, &catalogs, std::time::Duration::from_secs(60), Lsn(3), None).await?;
    assert_eq!(state.transactions.head().meta.census_aggregate().total()?.live_keys, 1);
    Ok(())
}

#[tokio::test]
async fn a_lineage_mask_refuses_a_snapshot_from_the_previous_predecessor_at_equal_time() -> Result<()> {
    use rtdb_erase_ledger::erase_ledger::{EraseLedger, ErasureReader, Issued, MaskingMarks, OwedEntry};
    use rtdb_fold_persisted::{
        catalog::{roots, write_census_snapshot},
        census::RowSize,
        history::lineage_mask::LineageMask,
        sections::CensusSnapshot,
    };
    use rtdb_storage_encoding::{coord::Version, id::Iid, schema::Framed};
    use {rtdb_storage_encoding::id::TableRef, rtdb_value::time::Interval};

    let database = Uuid::from_u128(42);
    let issuer = Uuid::from_u128(41);
    let marks = MaskingMarks::new(
        rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()),
    );
    let mut catalogs = crate::follower::tests::test_catalogs();
    catalogs.roots.erase_reader = Arc::new(ErasureReader::new(Arc::clone(&catalogs.store), "test".into(), Uuid::nil(), Some(marks.clone())));
    let head = roots::empty(database, &catalogs);
    let unit = rtdb_storage_encoding::key_id::KeyId::of(b"unit/closed");
    let sample = |at, attachment: &[u8]| rtdb_schema::instant::Sample {
        at_micros: at, label: vec![1], value: vec![2], units: [attachment.to_vec()].into(),
        accepted_micros: Some(1), expires_micros: None, expires_after_micros: None,
    };
    let key = rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesKey::new(
        TableRef::new("app", "samples"), vec![1], vec![2],
    );
    let mut inherited = head.meta.instant_series().clone();
    let kept = sample(1, b"unit/kept");
    let block = rtdb_fold_persisted::persisted::timeseries_store::PersistedTimeSeriesBlock::from_samples(
        Version(1), &[kept.clone(), sample(2, b"unit/closed")],
    )?;
    inherited.append_inherited(key.clone(), block)?;
    let head = head.with_instant_series(inherited);
    let table = TableRef::new("app", "rows");
    let data_time = Timestamp(20);
    let moment = Timestamp(31);
    let lsn = Lsn(8);
    let coordinates = FrameCoordinates::aligned_at(lsn, Version(48))?;
    let ledger = EraseLedger::new(Arc::clone(&catalogs.store), catalogs.store.as_ref().clone(), "test".into(), issuer, Some(marks));
    ledger.write(&catalogs.store, OwedEntry {
        after: None, erase_ordinals: Default::default(),
        position: 2, t_e: Timestamp(25), erase_by: Timestamp(100),
        erased: &[], versions: &[], places: &Default::default(), units: &[unit.0], resolves: &[], rows_owed: false, part_of: None,
        scope: vec![issuer, database], inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
    }).await?;
    let issued = Issued { time: Timestamp(25), ordinals: &Default::default(), units: &[unit.0], resolves: &[], rows_owed: false, part_of: None, rows: rtdb_erase_ledger::erase_ledger::Rows::NONE };
    ledger.publish_and_mark(2, None, issued).await?;
    let mask = LineageMask {
        erases: vec![(issuer.into(), Version(2))], rows: Vec::new(), subjects: Default::default(),
    };
    let erases = [(issuer.into_bytes(), 2)];
    let masks = head.open_lineage_masks(&catalogs.erase_reader, &erases).await?;

    let predecessor = |iid| {
        let mut fold = head.meta.census_fold().clone();
        fold.put((Iid::MIN, iid), data_time, Interval::new(data_time, Timestamp::MAX)?,
            RowSize { key_bytes: 1, value_bytes: 1, index_bytes: 0 })?;
        Ok::<_, Anomaly>(head.clone().with_census(fold))
    };
    let older = predecessor(Iid([4; 16]))?.census_for_lineage_masks(moment, &masks)?;
    let actual = predecessor(Iid([5; 16]))?;
    let expected = actual.census_for_lineage_masks(moment, &masks)?;
    assert_eq!(older.time(), expected.time());
    assert_eq!(older.moment_time(), expected.moment_time());
    assert_eq!(older.aggregate(), expected.aggregate());

    let names = catalogs.lineage_keys.object_names();
    let (stale, _) = write_census_snapshot(database, &older, names, &catalogs.store).await?;
    let (current, _) = write_census_snapshot(database, &expected, names, &catalogs.store).await?;
    assert_ne!(stale, current);
    let entry = |digest| Ok::<_, Anomaly>(Entry {
        epoch: WriterEpoch(2), record: Record::Beacon, fork: None, witnessed: Vec::new(), coordinates,
        sections: rtdb_history::Entry::new(vec![
            Framed::encode(&mask)?,
            Framed::encode(&CensusSnapshot::base(digest))?,
        ])?,
    });
    let mut state = Committed::over(actual, &catalogs, std::time::Duration::from_secs(60), lsn, None).await?;
    state.stream = coordinates;
    state.stream_fixed = true;

    let refusal = state.make_resident(lsn, &entry(stale)?).await.unwrap_err();
    assert_eq!(refusal.code, rtdb_fold_persisted::errors::SNAPSHOT_MISMATCH);
    assert_eq!(state.head, Lsn(7));
    assert_eq!(state.transactions.head().meta.applied_erase_mask(issuer.into_bytes()), None);
    assert_eq!(state.transactions.head().meta.census_fold().moment_time(), data_time);
    assert_eq!(state.transactions.head().meta.instant_series().series()[&key].blocks()[0].row_count, 2);

    let accepted = entry(current)?;
    state.make_resident(lsn, &accepted).await?;
    let substituted = state.apply(lsn, entry(stale)?, 0).await.unwrap_err();
    assert_eq!(substituted.code, rtdb_fold_persisted::errors::SNAPSHOT_MISMATCH);
    assert_eq!(state.head, Lsn(7));
    state.apply(lsn, accepted, 0).await?;
    assert_eq!(state.head, lsn);
    assert_eq!(state.transactions.head().meta.applied_erase_mask(issuer.into_bytes()), Some(2));
    assert_eq!(state.transactions.head().meta.census_fold().moment_time(), moment);
    let series = state.transactions.head().meta.instant_series();
    let mut rows = series.series()[&key].blocks()[0].versioned_samples(|_| Ok(()))?;
    assert_eq!(rows.len(), 1);
    let (origin, mut row) = rows.pop().unwrap();
    series.materialize(origin, &mut row, |_| Ok(())).await?;
    assert_eq!(row, kept);
    Ok(())
}

#[tokio::test]
async fn a_fork_child_begins_at_log_position_one_with_versions_above_its_parents() {
    use rtdb_fold_contract::durable_roots::ForkCut;
    use rtdb_fold_persisted::{
        catalog::roots,
        durable_roots::{ColdImage, ColdRoot, ForkRoot, RootBasis, RootCut, RootRef, publication, put_birth_root},
    };
    use rtdb_history::lineage::{ForkOrigin, ForkedBirth};
    use rtdb_storage_encoding::coord::{Cut, Lsn as RootLsn, TimedCut};

    let parent = Uuid::from_u128(10);
    let child = Uuid::from_u128(11);
    let catalogs = crate::follower::tests::test_catalogs();
    let parent_head = roots::empty(parent, &catalogs);
    let root_lsn = RootLsn(7);
    let parent_version = Version(47);
    let system_time = Timestamp(100);
    let meta = parent_head.meta.advance(TimedCut { basis: Cut::new(parent.into_bytes(), parent_version.0), system_time }).unwrap();
    let image = parent_head.catalog().with_head_image_with(&meta, &rtdb_fold_persisted::BaseHead, &rtdb_fold_persisted::catalog::roots::base_inventory()).unwrap();
    let (root, sealed) = roots::write_root(&image, parent_head.catalog(), root_lsn, &catalogs.store).await.unwrap();
    let window = meta.readable_window();
    let store = catalogs.store.as_ref();
    let parent_birth = ColdImage::empty(window, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    put_birth_root(store, parent, &parent_birth, None).await.unwrap();
    let through = Lsn(root_lsn.0);
    let last_masking = Lsn(0);
    let published = RootRef {
        history: Default::default(),
        root_publish: RootPublish {
            frontier: parent_version, through: root_lsn, root: root.digest, chain: [2; 32],
            fold: sealed.fold_digest(root_lsn).unwrap(), t_through: system_time, reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
        },
        through, last_masking, depth: 0, owed: Vec::new(),
    };
    let parent_root = ColdRoot::Root(published.clone()).encode().unwrap();
    let installed = rtdb_log::test_support::trimmed_root(parent, through, rtdb_log::root_digest(&parent_root)).await;
    publication::put_unstaged_root(store, parent, 1, &published).await.unwrap();
    rtdb_reclaim_ledger::collection::CollectionRecords::new(store)
        .wake_checkpoint(parent, WriterEpoch(1), (root_lsn.0, root.digest), &installed).await.unwrap().unwrap();
    let cold = ColdRoot::Fork(ForkRoot {
        parent, at: root_lsn.0, frontier: parent_version, root: root.digest, cut: ForkCut::Head,
        depth: 1, window, birth_time: Timestamp(200), terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])),
        shared: None,
        owed: Vec::new(), witnessed_floor: None,
    });
    let birth = ColdImage::of(&cold, RootBasis::Fork { parent: RootCut::installed(&installed) }).unwrap();
    put_birth_root(store, child, &birth, None).await.unwrap();
    let mut state = Committed::from_cold(child, &catalogs, window, &birth.opened().unwrap()).await.unwrap();
    assert_eq!((state.head, state.last_masking()), (Lsn(0), Lsn(0)), "the child's own log holds nothing");
    let lsn = Lsn(1);
    assert_eq!(state.stream.version(lsn).unwrap(), Version(48));
    for inherited in [0, 7, 47] {
        assert_eq!(state.floor_lsn(Version(inherited)).unwrap(), Lsn(0), "no record of the child lies under a floor it inherits");
    }
    assert_eq!(state.floor_lsn(Version(48)).unwrap(), lsn);
    let coordinates = state.stream;
    let sections = state.transactions.head().meta.inherited_birth_admission().unwrap().as_ref()
        .map(rtdb_history::Entry::single).transpose().unwrap().unwrap_or_default();
    let entries = |parent: Uuid, version: Version| {
        let from = Cut::new(parent.into_bytes(), version.0);
        let genesis = ForkedBirth::new(child.into(), ForkOrigin::Branch { from },
            rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(
                rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]),
            )).unwrap();
        Entry { epoch: WriterEpoch(2), witnessed: Vec::new(), fork: Some(genesis), coordinates, record: Record::Beacon, sections: sections.clone() }
    };

    let mut shifted = entries(parent, parent_version);
    shifted.coordinates = FrameCoordinates::aligned(41);
    assert_eq!(state.apply(lsn, shifted, 0).await.unwrap_err().code, rtdb_frame_evidence::errors::STREAM_MISALIGNED);
    assert_eq!(state.apply(lsn, entries(parent, Version(7)), 0).await.unwrap_err().code, rtdb_tx_contract::errors::MULTI_REPLAY);
    assert_eq!(state.apply(lsn, entries(Uuid::from_u128(99), parent_version), 0).await.unwrap_err().code,
        rtdb_tx_contract::errors::MULTI_REPLAY);
    let mut missing = entries(parent, parent_version);
    missing.fork = None;
    assert_eq!(state.apply(lsn, missing, 0).await.unwrap_err().code, rtdb_tx_contract::errors::MULTI_REPLAY);
    for elsewhere in [Lsn(2), Lsn(8)] {
        assert!(state.apply(elsewhere, entries(parent, parent_version), 0).await.is_err(), "the parent's position places nothing");
    }
    assert_eq!(state.head, Lsn(0));
    state.apply(lsn, entries(parent, parent_version), 0).await.unwrap();
    assert_eq!(state.head, lsn);
    assert_eq!(state.forked, Some(Cut::new(parent.into_bytes(), parent_version.0)));
}

#[tokio::test]
async fn scoped_restore_replay_checks_root_adjacency_on_the_offset_log() {
    use rtdb_history::lineage::{Restored, restore::{RestoreCutProof, RestoreScopeChange}};
    use rtdb_storage_encoding::coord::{Cut, TimedCut};

    let database = Uuid::from_u128(42);
    let catalogs = crate::follower::tests::test_catalogs();
    let head = rtdb_fold_persisted::catalog::roots::empty(database, &catalogs);
    let meta = head.meta.advance(TimedCut {
        basis: Cut::new(*database.as_bytes(), 47), system_time: Timestamp(100),
    }).unwrap();
    let head = head.with_meta(Arc::new(meta));
    let marker_lsn = Lsn(8);
    let marker_version = Version(48);
    let coordinates = FrameCoordinates::aligned_at(marker_lsn, marker_version).unwrap();
    let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), marker_lsn, None).await.unwrap();
    let marker = |root_lsn| Entry {
        epoch: WriterEpoch(2), witnessed: Vec::new(), fork: None, coordinates, record: Record::Beacon,
        sections: rtdb_history::Entry::single(&Restored {
            cap: i64::MIN, marker_commit_micros: 101, position: Version(0), at: root_lsn, root: [0; 32], previous_marker: None,
            scope_change: Some(RestoreScopeChange {
                database: *database.as_bytes(), retry_digest: [0; 32], predecessor_epoch: 1, successor_epoch: 2,
                pool: "pool".into(), cell: "cell".into(), cut_time_micros: None, proof: Some(RestoreCutProof::Genesis),
            }),
        }).unwrap(),
    };

    let refused = state.apply(marker_lsn, marker(rtdb_storage_encoding::coord::Lsn(47)), 0).await.err().unwrap();
    assert_eq!(refused.code, rtdb_tx_contract::errors::MULTI_REPLAY);
    assert_eq!((state.head, state.last_masking()), (Lsn(7), Lsn(7)), "nothing shows which record below the opening masks");
    let accepted = marker(rtdb_storage_encoding::coord::Lsn(7));
    state.prepared_census = Some(PreparedCensus {
        predecessor: state.head, version: marker_version, sections: accepted.sections.clone(),
        fold: CensusTransition::Census(state.transactions.head().meta.census_fold().clone()),
    });
    state.apply(marker_lsn, accepted, 0).await.unwrap();
    assert_eq!((state.head, state.last_masking()), (marker_lsn, marker_lsn), "a restore masks");
    assert_eq!(state.transactions.head().meta.last_restore_marker(), Some(marker_version));
}
