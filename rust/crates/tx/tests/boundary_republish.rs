use std::{collections::BTreeMap, sync::Arc};

use rtdb_storage_encoding::coord::Lsn;
use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::{DefinitionEvent, DefinitionKey, DefinitionRow, TableCatalog, TableMeta, publish::RootPublish};
use rtdb_fold_persisted::{
    BaseHead,
    catalog::{PageCache, roots},
    history::{DbHead, StagingRoot, StagingRootEdit},
    meta::HeadLimits,
    sections::{FlushCut, RootPublish as RootPublishSection, SketchesDropped},
};
use rtdb_format::catalog::entry::{DroppedSketches, TableEntry};
use rtdb_format_keys::{log_record::ContinuingRecord as Record, table_keys::TableSlug};
use rtdb_frame_evidence::frame_header::FrameCoordinates;
use rtdb_tx::record_codec::Entry;
use rtdb_tx::replay::Committed;
use rtdb_storage_encoding::{coord::{Cut, Lsn as RootLsn, TimedCut, Version, WriterEpoch}, id::Iid};
use {rtdb_storage_encoding::id::TableRef, rtdb_value::timestamp::Timestamp};
use uuid::Uuid;

struct NoneFollowed;
impl roots::FollowedSuccessors for NoneFollowed {
    fn of(&self, _: &DbHead) -> Arc<dyn rtdb_catalog::Successors> {
        Arc::new(rtdb_catalog::NoSuccessors)
    }
}

fn test_catalogs() -> rtdb_tx::replay::ReplayCatalogs {
    let memory = MemoryBudget::new(1 << 24);
    let store = rtdb_unit_store::memory::writer();
    rtdb_tx::replay::ReplayCatalogs {
        reports: Arc::default(),
        roots: roots::Catalogs {
            head_extension: &BaseHead,
            monotonic: rtdb_effects::system::monotonic(),
            erase_reader: Arc::new(rtdb_erase_ledger::erase_ledger::ErasureReader::new(
                Arc::clone(&store),
                "test".into(),
                Uuid::nil(),
                None,
            )),
            store,
            cache: PageCache::new(memory.scope_with_limit(1 << 20)),
            head_memory: Arc::clone(&memory),
            memory,
            fold_meta_limits: HeadLimits::default(),
            lineage_keys: rtdb_keys::memory::lineage_keys(),
            successors: Arc::new(NoneFollowed),
        },
    }
}

#[tokio::test]
async fn fresh_boundary_validates_the_frozen_time_and_keeps_later_metadata() {
    let database = Uuid::from_u128(80);
    let catalogs = test_catalogs();
    let empty = roots::empty(database, &catalogs);
    let through = RootLsn(7);
    let system_time = Timestamp(1_766_000_000_000_000);
    let meta = empty.meta.advance(TimedCut {
        basis: Cut::new(database.into_bytes(), through.0), system_time,
    }).unwrap();
    let window = meta.readable_window();
    let head = empty.with_meta(Arc::new(meta));
    let image = catalogs.checkpoint(head.catalog(), &head.meta).unwrap();
    let (_, image) = roots::write_root(&image, head.catalog(), through, &catalogs.store).await.unwrap();
    let publish = RootPublish {
        frontier: Version(7), through, root: image.top_digest(through).unwrap(),
        chain: [1; 32], fold: image.fold_digest(through).unwrap(), t_through: system_time,
        reader_lease_floor: Timestamp(system_time.0 - i64::try_from(window.as_micros()).unwrap()),
        writer_history_floor: 0,
    };
    let mut state = Committed::over(head, &catalogs, window, Lsn(8), None).await.unwrap();
    state.chain = Some(rtdb_tx::replay::published_chain(&publish));
    let beacon = |sections| Entry {
        epoch: WriterEpoch(2), witnessed: Vec::new(), fork: None, coordinates: FrameCoordinates::default(),
        record: Record::Beacon, sections,
    };
    let boundary = FlushCut::Boundary { end: through, through_tx: None };
    state.apply(Lsn(8), beacon(rtdb_history::Entry::single(&boundary).unwrap()), 0).await.unwrap();
    let later = Timestamp(system_time.0 + 1_000);
    let edit = StagingRootEdit::new(StagingRoot::EMPTY, StagingRoot::EMPTY).at_stage_decision(later, None).unwrap();
    state.apply(Lsn(9), beacon(rtdb_history::Entry::single(&edit).unwrap()), 0).await.unwrap();
    let frame = |publish| beacon(rtdb_history::Entry::single(&RootPublishSection(publish)).unwrap());
    for wrong in [
        RootPublish { t_through: later, ..publish.clone() },
        RootPublish { chain: [2; 32], ..publish.clone() },
        RootPublish { through: RootLsn(9), frontier: Version(9), ..publish.clone() },
    ] {
        assert_eq!(state.apply(Lsn(10), frame(wrong), 0).await.unwrap_err().code, rtdb_tx_contract::errors::MULTI_REPLAY);
        assert!(state.cut.is_some());
        assert_eq!(state.head, Lsn(9));
    }
    state.apply(Lsn(10), frame(publish.clone()), 0).await.unwrap();
    assert!(state.cut.is_none());
    assert!(!state.names_newest_root());
    let head = state.transactions.head();
    assert_eq!(head.meta.publication_order_time(), later);
    assert!(Arc::ptr_eq(head.catalog(), state.delta_base().unwrap()));
    assert_eq!(head.catalog().top_digest(through).unwrap(), publish.root);
    assert_eq!(head.catalog().fold_digest(through).unwrap(), publish.fold);
    assert_eq!(head.catalog().fold().read_floor(), publish.reader_lease_floor);
}

#[tokio::test]
async fn boundary_cut_republishing_opened_root_uses_cut_meta_and_rejects_stale_or_mutated_roots() {
    let database = Uuid::from_u128(77);
    let catalogs = test_catalogs();
    let empty = roots::empty(database, &catalogs);
    let table = TableRef::new("public", "docs");
    let schema = TableCatalog::from_schema(
        vec![TableEntry { oid: 1, table: table.clone(), slug: TableSlug::for_oid(1) }],
        BTreeMap::from([(table, TableMeta::default())]),
    )
    .unwrap();
    let root_lsn = RootLsn(7);
    let system_time = Timestamp(100);
    let meta = empty
        .meta
        .advance(TimedCut {
            basis: Cut::new(database.into_bytes(), root_lsn.0),
            system_time,
        })
        .unwrap();
    let window = meta.readable_window();
    let seeded_catalog = empty
        .catalog()
        .with_table_catalog(Arc::new(schema)).unwrap()
        .with_published(system_time, window, None);
    let image = seeded_catalog
        .with_head_image_with(&meta, &BaseHead, &roots::base_inventory())
        .unwrap();
    let (root, sealed) = roots::write_root(&image, empty.catalog(), root_lsn, &catalogs.store)
        .await
        .unwrap();
    let publish = RootPublish {
        frontier: Version(root_lsn.0),
        through: root_lsn,
        root: root.digest,
        chain: [9; 32],
        fold: sealed.fold_digest(root_lsn).unwrap(),
        t_through: system_time,
        reader_lease_floor: Timestamp::MIN,
        writer_history_floor: 0,
    };
    let beacon = |sections| Entry {
        epoch: WriterEpoch(2),
        witnessed: Vec::new(),
        fork: None,
        coordinates: FrameCoordinates::default(),
        record: Record::Beacon,
        sections,
    };
    let advance_head_meta = || {
        let edit = StagingRootEdit::new(StagingRoot::EMPTY, StagingRoot::EMPTY)
            .at_stage_decision(Timestamp(200), None)
            .unwrap();
        rtdb_history::Entry::single(&edit).unwrap()
    };

    // Pending FlushCut::Boundary { through_tx: None } -> head.meta advances -> RootPublish(R) succeeds.
    let mut state = Committed::from_root_object(database, &catalogs, window, publish.clone())
        .await
        .unwrap();
    state
        .apply(
            Lsn(8),
            beacon(rtdb_history::Entry::single(&FlushCut::Boundary { end: root_lsn, through_tx: None }).unwrap()),
            0,
        )
        .await
        .unwrap();
    assert!(state.cut.is_some());
    state.apply(Lsn(9), beacon(advance_head_meta()), 0).await.unwrap();
    assert!(!state.names_newest_root());
    state
        .apply(
            Lsn(10),
            beacon(rtdb_history::Entry::single(&RootPublishSection(publish.clone())).unwrap()),
            0,
        )
        .await
        .unwrap();
    assert!(state.cut.is_none());
    assert!(!state.names_newest_root());
    assert_eq!(state.newest_root().unwrap().at, Lsn(10));

    // Stale cutless re-publication at through != lsn - 1 is refused.
    let err = state
        .apply(
            Lsn(11),
            beacon(rtdb_history::Entry::single(&RootPublishSection(publish.clone())).unwrap()),
            0,
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, rtdb_tx_contract::errors::MULTI_REPLAY);
    assert_eq!(
        err.message.as_deref(),
        Some("The publication names a position other than the one its root covers"),
    );

    let mutations = [
        RootPublish { chain: [0; 32], ..publish.clone() },
        RootPublish { fold: [0; 32], ..publish.clone() },
        RootPublish { t_through: Timestamp(101), ..publish.clone() },
        RootPublish { reader_lease_floor: Timestamp(1), ..publish.clone() },
        RootPublish { writer_history_floor: 1, ..publish.clone() },
    ];
    for mutated in mutations {
        let mut fresh = Committed::from_root_object(database, &catalogs, window, publish.clone())
            .await
            .unwrap();
        fresh
            .apply(
                Lsn(8),
                beacon(rtdb_history::Entry::single(&FlushCut::Boundary { end: root_lsn, through_tx: None }).unwrap()),
                0,
            )
            .await
            .unwrap();
        let err = fresh
            .apply(
                Lsn(9),
                beacon(rtdb_history::Entry::single(&RootPublishSection(mutated)).unwrap()),
                0,
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, rtdb_tx_contract::errors::MULTI_REPLAY);
        assert_eq!(
            err.message.as_deref(),
            Some("The publication changes the facts of an existing root"),
        );
    }

    // Catalog mutation (SketchesDropped) while boundary cut is pending refuses re-publishing R (no rollback).
    let mut mutated_catalog = Committed::from_root_object(database, &catalogs, window, publish.clone())
        .await
        .unwrap();
    mutated_catalog
        .apply(
            Lsn(8),
            beacon(rtdb_history::Entry::single(&FlushCut::Boundary { end: root_lsn, through_tx: None }).unwrap()),
            0,
        )
        .await
        .unwrap();
    mutated_catalog
        .apply(
            Lsn(9),
            beacon(
                rtdb_history::Entry::single(&SketchesDropped {
                    tables: vec![DroppedSketches { oid: 1, through: 50 }],
                })
                .unwrap(),
            ),
            0,
        )
        .await
        .unwrap();
    let err = mutated_catalog
        .apply(
            Lsn(10),
            beacon(rtdb_history::Entry::single(&RootPublishSection(publish)).unwrap()),
            0,
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, rtdb_tx_contract::errors::MULTI_REPLAY);
    assert_eq!(
        err.message.as_deref(),
        Some("The re-published root is not the applied catalog"),
    );
}

#[tokio::test]
async fn republished_root_accepts_advanced_readable_from_floor_on_wall_clock() {
    let database = Uuid::from_u128(78);
    let catalogs = test_catalogs();
    let empty = roots::empty(database, &catalogs);
    let table = TableRef::new("public", "docs");
    let schema = TableCatalog::from_schema(
        vec![TableEntry { oid: 1, table: table.clone(), slug: TableSlug::for_oid(1) }],
        BTreeMap::from([(table, TableMeta::default())]),
    )
    .unwrap();
    let root_lsn = RootLsn(7);
    // Realistic wall-clock timestamp so `with_published` strictly advances `readable_from` above `Timestamp::MIN`.
    let system_time = Timestamp(1_766_000_000_000_000);
    let meta = empty
        .meta
        .advance(TimedCut {
            basis: Cut::new(database.into_bytes(), root_lsn.0),
            system_time,
        })
        .unwrap();
    let window = meta.readable_window();
    // Root image written BEFORE its own `with_published` folds `readable_from = system_time - window`.
    let seeded_catalog = empty.catalog().with_table_catalog(Arc::new(schema)).unwrap();
    let image = seeded_catalog
        .with_head_image_with(&meta, &BaseHead, &roots::base_inventory())
        .unwrap();
    let (root, sealed) = roots::write_root(&image, empty.catalog(), root_lsn, &catalogs.store)
        .await
        .unwrap();
    let unpinned_floor = Timestamp(system_time.0 - i64::try_from(window.as_micros()).unwrap());
    let publish = RootPublish {
        frontier: Version(root_lsn.0),
        through: root_lsn,
        root: root.digest,
        chain: [11; 32],
        fold: sealed.fold_digest(root_lsn).unwrap(),
        t_through: system_time,
        reader_lease_floor: unpinned_floor,
        writer_history_floor: 0,
    };
    let beacon = |sections| Entry {
        epoch: WriterEpoch(2),
        witnessed: Vec::new(),
        fork: None,
        coordinates: FrameCoordinates::default(),
        record: Record::Beacon,
        sections,
    };

    // Opening from R folds `with_published`, advancing live `readable_from` strictly above R's stored floor.
    let mut state = Committed::from_root_object(database, &catalogs, window, publish.clone())
        .await
        .unwrap();
    let opened = state.transactions.head().catalog();
    assert!(Arc::ptr_eq(opened, state.delta_base().unwrap()));
    assert_eq!(opened.top_digest(root_lsn).unwrap(), publish.root);
    assert_eq!(opened.fold_digest(root_lsn).unwrap(), publish.fold);
    let advanced_floor = opened.fold().read_floor();
    assert_eq!(state.transactions.head().catalog().fold().read_floor(), unpinned_floor);
    assert!(
        state.transactions.head().catalog().fold().read_floor() > image.fold().read_floor(),
        "opening R at wall-clock time must advance live read_floor above R's stored image floor"
    );

    // Empty boundary cut -> concurrent head.meta advance -> re-publish R must succeed and preserve both
    // the advanced live floor (`RTDB.Writer.RootLife.image_floor_free`: the floor is not the root's identity).
    state
        .apply(
            Lsn(8),
            beacon(rtdb_history::Entry::single(&FlushCut::Boundary { end: root_lsn, through_tx: None }).unwrap()),
            0,
        )
        .await
        .unwrap();
    let edit = StagingRootEdit::new(StagingRoot::EMPTY, StagingRoot::EMPTY)
        .at_stage_decision(Timestamp(system_time.0 + 1_000), None)
        .unwrap();
    state
        .apply(Lsn(9), beacon(rtdb_history::Entry::single(&edit).unwrap()), 0)
        .await
        .unwrap();
    state
        .apply(
            Lsn(10),
            beacon(rtdb_history::Entry::single(&RootPublishSection(publish.clone())).unwrap()),
            0,
        )
        .await
        .unwrap();
    assert!(state.cut.is_none());
    assert!(!state.names_newest_root());
    assert_eq!(state.newest_root().unwrap().at, Lsn(10));
    assert!(state.root_publishes.as_ref().unwrap().0.is_none());
    assert_eq!(state.transactions.head().catalog().fold().read_floor(), advanced_floor);

    let identity = (root_lsn.0, publish.root);
    let coverage = |publication, root| beacon(rtdb_history::Entry::single(
        &rtdb_fold_persisted::sections::RootCovered { through: root_lsn.0, root, publication },
    ).unwrap());
    let wrong_cut = beacon(rtdb_history::Entry::single(&rtdb_fold_persisted::sections::RootCovered {
        publication: 10, through: root_lsn.0 - 1, root: publish.root,
    }).unwrap());
    assert!(state.apply(Lsn(11), wrong_cut, 0).await.is_err());
    assert_eq!(state.newest_root().unwrap().root_publish.frontier, publish.frontier);
    assert!(!state.root_history.covers(identity));
    assert!(state.apply(Lsn(11), coverage(9, publish.root), 0).await.is_err());
    assert!(state.apply(Lsn(11), coverage(10, [0; 32]), 0).await.is_err());
    assert_eq!(state.head, Lsn(10));
    let before_coverage = Arc::clone(state.transactions.head().catalog());
    state.apply(Lsn(11), coverage(10, publish.root), 0).await.unwrap();
    let covered = state.root_history.clone();
    state.apply(Lsn(12), coverage(10, publish.root), 0).await.unwrap();
    assert_eq!(covered, state.root_history);
    assert!(covered.covers(identity));
    assert_eq!(state.newest_root().unwrap().at, Lsn(10));
    assert!(Arc::ptr_eq(&before_coverage, state.transactions.head().catalog()));

    // Without post-cut head.meta advance, re-publishing R must ALSO keep `names_newest_root() == true`.
    let mut idle = Committed::from_root_object(database, &catalogs, window, publish.clone())
        .await
        .unwrap();
    idle.apply(
        Lsn(8),
        beacon(rtdb_history::Entry::single(&FlushCut::Boundary { end: root_lsn, through_tx: None }).unwrap()),
        0,
    )
    .await
    .unwrap();
    // `RTDB.Writer.RootLife.republish_absorbed`: the re-publication observes R's one record again. The head is not
    // rebased onto a recomputed image, so the applied catalog is the very one the cut left.
    let before = Arc::clone(idle.transactions.head().catalog());
    idle.apply(
        Lsn(9),
        beacon(rtdb_history::Entry::single(&RootPublishSection(publish)).unwrap()),
        0,
    )
    .await
    .unwrap();
    assert!(Arc::ptr_eq(&before, idle.transactions.head().catalog()));
    assert!(idle.names_newest_root());
    assert_eq!(idle.transactions.head().catalog().fold().read_floor(), advanced_floor);
}

#[tokio::test]
async fn republished_root_accepts_definitions_its_own_publication_pruned() {
    let database = Uuid::from_u128(79);
    let catalogs = test_catalogs();
    let empty = roots::empty(database, &catalogs);
    let table = TableRef::new("public", "docs");
    let key = |version| DefinitionKey { scope: "xt".into(), id: "body".into(), version };
    let row = DefinitionRow { relation: "search_indexes".into(), iid: Iid([4; 16]) };
    let put = |version, at| DefinitionEvent::Put { key: key(version), row: row.clone(), at: Timestamp(at), onward: true };
    // Version 1 ends at 1_000, far below the floor `t_through - window` that R's publication folds.
    let schema = TableCatalog::from_schema(
        vec![TableEntry { oid: 1, table: table.clone(), slug: TableSlug::for_oid(1) }],
        BTreeMap::from([(table, TableMeta::default())]),
    )
    .unwrap()
    .with_definition_events(&[put(1, 500), put(3, 1_000)])
    .unwrap();
    assert!(schema.definition_ordinal(&key(1)).is_some());
    let root_lsn = RootLsn(7);
    let system_time = Timestamp(1_766_000_000_000_000);
    let meta = empty
        .meta
        .advance(TimedCut {
            basis: Cut::new(database.into_bytes(), root_lsn.0),
            system_time,
        })
        .unwrap();
    let window = meta.readable_window();
    let seeded_catalog = empty.catalog().with_table_catalog(Arc::new(schema)).unwrap();
    let image = seeded_catalog
        .with_head_image_with(&meta, &BaseHead, &roots::base_inventory())
        .unwrap();
    let (root, sealed) = roots::write_root(&image, empty.catalog(), root_lsn, &catalogs.store)
        .await
        .unwrap();
    let unpinned_floor = Timestamp(system_time.0 - i64::try_from(window.as_micros()).unwrap());
    let publish = RootPublish {
        frontier: Version(root_lsn.0),
        through: root_lsn,
        root: root.digest,
        chain: [12; 32],
        fold: sealed.fold_digest(root_lsn).unwrap(),
        t_through: system_time,
        reader_lease_floor: unpinned_floor,
        writer_history_floor: 0,
    };
    let beacon = |sections| Entry {
        epoch: WriterEpoch(2),
        witnessed: Vec::new(),
        fork: None,
        coordinates: FrameCoordinates::default(),
        record: Record::Beacon,
        sections,
    };

    for advance in [true, false] {
        let mut state = Committed::from_root_object(database, &catalogs, window, publish.clone())
            .await
            .unwrap();
        let opened = state.transactions.head().catalog().clone();
        assert!(
            opened.table_catalog().definition_ordinal(&key(1)).is_none(),
            "opening R folds its publication, pruning the definition ended below the raised floor",
        );
        assert!(opened.table_catalog().definition_ordinal(&key(3)).is_some());
        assert_eq!(opened.top_digest(root_lsn).unwrap(), publish.root);
        assert_eq!(opened.fold_digest(root_lsn).unwrap(), publish.fold);
        assert!(state.names_newest_root(), "the opened head still names R: its own publication moved only the floor");
        state
            .apply(
                Lsn(8),
                beacon(rtdb_history::Entry::single(&FlushCut::Boundary { end: root_lsn, through_tx: None }).unwrap()),
                0,
            )
            .await
            .unwrap();
        let mut at = 9;
        if advance {
            let edit = StagingRootEdit::new(StagingRoot::EMPTY, StagingRoot::EMPTY)
                .at_stage_decision(Timestamp(system_time.0 + 1_000), None)
                .unwrap();
            state.apply(Lsn(at), beacon(rtdb_history::Entry::single(&edit).unwrap()), 0).await.unwrap();
            at += 1;
        }
        state
            .apply(
                Lsn(at),
                beacon(rtdb_history::Entry::single(&RootPublishSection(publish.clone())).unwrap()),
                0,
            )
            .await
            .expect("re-publishing R completes the boundary cut although R's publication pruned a definition");
        assert!(state.cut.is_none());
        assert_eq!(state.newest_root().unwrap().at, Lsn(at));
        let head = state.transactions.head().catalog();
        assert_eq!(head.fold().read_floor(), opened.fold().read_floor(), "the live floor is kept, not lowered to R's");
        assert!(head.table_catalog().definition_ordinal(&key(1)).is_none(), "the pruned definition stays pruned");
        if !advance {
            assert!(state.names_newest_root(), "an idle head still names R, so no root is due");
        }
    }
}
