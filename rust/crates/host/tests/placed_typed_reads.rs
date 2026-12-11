//! The typed reads of a table placed across two owners that used to refuse `rtdb.shard/cross-shard` (SHARD-v2, unrun: the
//! fixtures follow `placed_typed.rs` and are guessed, see VERIFY-DEBT): a total combines each owner's wide partial and
//! applies its policy once, an ordered read pages across both owners in the index's own order under a cursor, and the typed
//! change feed merges both owners' touches by version, each once, across a split.
#![cfg(feature = "hosted")]
#![recursion_limit = "256"]

mod fixtures;

use std::{collections::BTreeSet, sync::{Arc, atomic::{AtomicI64, Ordering}}};

use rtdb_database::{DatabaseHandle, feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest, AdapterReadEvidence::None as NoEvidence}, serving::PlacedDatabase};
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_shard::WriterShards as _;
use rtdb_typed::{
    filter::{Column, Compare, Filter, IndexedMembership, MembershipRegistry, MembershipSelector, OrderKey, Predicate, ValidSelect},
    model::{ColumnDef, ColumnType, IndexDef, IndexKind, PlaceBy, TableDef, TableName, Value},
    query::{Answer, Projection, Query, Shape},
    submit::{self as adapter, Mutation, PutRow, Term},
};
use rtdb_value::{labels::{DecisionVisibility, ReaderScope}, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use fixtures::placed_cell::PlacedCell;

const ROWS: u8 = 48;

fn placed() -> TableName { TableName::new("app", "placed_reads").unwrap() }

fn definition() -> Mutation {
    let column = |name: &str| ColumnDef { name: name.into(), ty: ColumnType::Utf8, nullable: true, backfill: None };
    Mutation::Define(TableDef {
        table: placed(),
        columns: vec![column("text"), column("tag")],
        indexes: vec![
            IndexDef { name: "by_text".into(), kind: IndexKind::Ordered { columns: vec!["text".into()] } },
            IndexDef { name: "by_commit".into(), kind: IndexKind::Ordered { columns: vec![rtdb_typed::model::WRITTEN_COLUMN.into(), "tag".into()] } },
            IndexDef {
                name: "by_tag".into(),
                kind: IndexKind::Total { group_by: vec!["tag".into()], sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: Default::default(), bound: None, },
            },
        ],
        valid_time: false,
        expires: false,
        place_by: Some(PlaceBy::place()),
    })
}

fn put(index: u8) -> Mutation {
    let text = |value: String| Term::Value(Value::Utf8(value));
    Mutation::Put {
        table: placed(),
        row: PutRow {
            id: format!("n-{index:02}").into_bytes(), place: format!("place-{index}").into_bytes(),
            units: if index % 8 == 0 { BTreeSet::from([b"indexed".to_vec()]) } else { BTreeSet::new() },
            valid_from: None, valid_to: None, expires: None,
            columns: [("text".to_owned(), text(format!("v-{index:02}"))), ("tag".to_owned(), text("fox".to_owned()))].into(),
        },
    }
}

fn query(shape: Shape) -> Query {
    Query {
        predicate: Predicate {
            table: placed(), places: (0..ROWS).map(|index| format!("place-{index}").into_bytes()).collect(),
            families: BTreeSet::new(), valid: ValidSelect::All, filter: None,
        },
        shape, staged: Default::default(), section_after: None,
    }
}

/// 48 places each hold one row: the first half is written at home, then the quarter `[0x40, 0x80)` splits off to shard 1,
/// and the second half is written after, so some places' histories span both owners.
async fn two_owners() -> (PlacedDatabase, PlacedCell) {
    let clock = Arc::new(AtomicI64::new(100));
    let cell = PlacedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(0x504c_4143_4544_0002);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let send = |retry: u8, ops| writer.adapter_submit(
        epoch, [4; 32],
        adapter::Submit { database_id, retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None },
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    );
    clock.store(105, Ordering::SeqCst);
    send(1, vec![definition()]).await.unwrap();
    for index in 0..ROWS {
        if index == ROWS / 2 {
            writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }]).await.unwrap();
        }
        clock.fetch_add(10, Ordering::SeqCst);
        send(2 + index, vec![put(index)]).await.unwrap_or_else(|error| panic!("the row {index} is decided by its owner: {error:?}"));
    }
    writer.flush().await.unwrap();
    (PlacedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory)), cell)
}

/// A total over both owners is the unsharded total: each owner's partial combines exactly and the policy acts once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_total_over_two_owners_counts_the_rows_of_both() {
    let (driver, _cell) = two_owners().await;
    let total = query(Shape::Total { frame: None, index: "by_tag".into(), group: vec![Value::Utf8("fox".into())] });
    let (read, _) = driver.adapter_read(vec![total], None, NoEvidence, &ReaderScope::Unrestricted, &CancellationToken::new(), false).await.unwrap();
    assert_eq!(read.answers[0].answer, Answer::Total { count: u64::from(ROWS), sums: Vec::new() });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unit_pages_merge_matching_keys_across_owners() {
    let (driver, _cell) = two_owners().await;
    let mut query = query(Shape::UnitRows { project: Projection::All, limit: 2, after: None });
    query.predicate.filter = Some(Filter::Contains { column: Column::Units, value: Value::Binary(b"indexed".to_vec()) });
    let mut found = Vec::new();
    for stop in [false, false, true] {
        let (mut read, _) = driver.adapter_read(vec![query.clone()], None, NoEvidence, &ReaderScope::Unrestricted, &CancellationToken::new(), false).await.unwrap();
        let Answer::Rows { rows, resume } = read.answers.remove(0).answer else { panic!("unit page") };
        assert_eq!(rows.len(), 2);
        assert_eq!(resume.is_none(), stop);
        found.extend(rows.into_iter().map(|(row, _)| row.key()));
        let Shape::UnitRows { after, .. } = &mut query.shape else { unreachable!() };
        *after = resume;
    }
    let mut expected = (0..ROWS).step_by(8).map(|id| {
        rtdb_value::place::row_key(format!("place-{id}").as_bytes(), format!("n-{id:02}").as_bytes())
    }).collect::<Vec<_>>();
    expected.sort();
    assert_eq!(found, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn placed_membership_uses_the_registry_at_the_frame_cut_and_counts_empty_roots() {
    let clock = Arc::new(AtomicI64::new(100));
    let cell = PlacedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(0x504c_4143_4544_0003);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let send = |retry: u8, ops| writer.adapter_submit(
        epoch, [4; 32],
        adapter::Submit { database_id, retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None },
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    );
    let registry = TableName::new("app", "placed_grants").unwrap();
    let column = |name: &str, ty| ColumnDef { name: name.into(), ty, nullable: false, backfill: None };
    send(1, vec![definition(), Mutation::Define(TableDef {
        table: registry.clone(),
        columns: vec![column("kind", ColumnType::Utf8), column("member", ColumnType::Binary)],
        indexes: vec![IndexDef {
            name: "by_grant".into(),
            kind: IndexKind::Ordered { columns: vec!["kind".into(), "member".into()] },
        }],
        valid_time: true, expires: false, place_by: Some(PlaceBy::place()),
    })]).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![
        PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) },
    ]).await.unwrap();
    let head = writer.confirmed_head().await.unwrap();
    let reads = writer.shard_reads().await.unwrap().unwrap();
    let names = |table: &TableName, prefix: &str, owner: ShardId, count: usize| {
        let table = table.table_ref();
        (0..256).map(|i| format!("{prefix}{i}").into_bytes())
            .filter(|name| {
                let place = rtdb_tx::typed::placer::declared_place(&head, &table, name);
                reads.placement.owner_shards_at(place, reads.placement.version()).unwrap() == BTreeSet::from([owner])
            }).take(count).collect::<Vec<_>>()
    };
    let registry_place = names(&registry, "registry-", ShardId(1), 1).pop().unwrap();
    let roots = names(&placed(), "team\0", ShardId::HOME, 4);
    let grant = |id: u8, root: &[u8], from: i64| Mutation::Put {
        table: registry.clone(),
        row: PutRow {
            id: vec![id], place: registry_place.clone(), units: BTreeSet::new(),
            valid_from: Some(adapter::Instant::At(from)), valid_to: None, expires: None,
            columns: [
                ("kind".into(), Term::Value(Value::Utf8("use".into()))),
                ("member".into(), Term::Value(Value::Binary(root.to_vec()))),
            ].into(),
        },
    };
    let data = |index: u8, root: &[u8]| {
        let Mutation::Put { table, mut row } = put(index) else { unreachable!() };
        row.place = root.to_vec();
        Mutation::Put { table, row }
    };
    clock.fetch_add(10, Ordering::SeqCst);
    send(2, vec![grant(1, &roots[0], 10), grant(2, &roots[1], 10), grant(3, &roots[0], 10), grant(4, &roots[3], 70)]).await.unwrap();
    clock.fetch_add(10, Ordering::SeqCst);
    let frame = send(3, vec![data(1, &roots[0]), data(2, &roots[2])]).await.unwrap().0.basis.position();
    clock.fetch_add(10, Ordering::SeqCst);
    send(4, vec![grant(5, &roots[2], 10)]).await.unwrap();
    clock.fetch_add(10, Ordering::SeqCst);
    let later = send(5, vec![data(3, &roots[3])]).await.unwrap().0.basis.position();
    writer.flush().await.unwrap();
    let driver = PlacedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
    let mut selected = query(Shape::Total { frame: None, index: "by_tag".into(), group: vec![Value::Utf8("fox".into())] });
    selected.predicate.places.clear();
    selected.predicate.families.insert(b"team".to_vec());
    selected.predicate.filter = Some(Filter::PlaceSet {
        membership: IndexedMembership {
            registry: MembershipRegistry {
                table: registry, index: "by_grant".into(), place: registry_place,
                valid: Some(ValidSelect::At(50)), member_column: "member".into(),
            },
            selector: MembershipSelector::Prefix(vec![Value::Utf8("use".into())]),
        },
        residual: None,
    });
    for (position, count, roots) in [(frame, 1, 2), (later, 2, 3)] {
        let (read, _) = driver.adapter_read(
            vec![selected.clone()], Some(position), NoEvidence, &ReaderScope::Unrestricted, &CancellationToken::new(), true,
        ).await.unwrap();
        assert_eq!(read.cut.basis.position(), position);
        assert_eq!(read.answers[0].answer, Answer::Total { count, sums: Vec::new() });
        assert_eq!(read.work[0].member_roots, roots);
    }
}

/// SHARD-v2 R57 §3, ix-paging (unrun; GUESSED fixture: the whole storage-key range lies at both owners after the split): a
/// primary-key page over the whole table merges each owner's bounded window at the one pinned cut, so the pages partition both
/// owners' rows in storage-key order, each once, where the read used to refuse `rtdb.read/row-page-unbounded`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primary_rows_page_both_owners_in_storage_key_order_by_merged_frontiers() {
    let (driver, _cell) = two_owners().await;
    let mut paged = query(Shape::PrimaryRows { project: Projection::All, limit: 5, after: None });
    paged.predicate.places = BTreeSet::new();
    let mut seen = Vec::new();
    loop {
        let (read, _) = driver.adapter_read(vec![paged.clone()], None, NoEvidence, &ReaderScope::Unrestricted, &CancellationToken::new(), false).await.unwrap();
        let Answer::Rows { rows, resume } = &read.answers[0].answer else { panic!("expected a primary page: {:?}", read.answers[0].answer) };
        assert!(rows.len() <= 5);
        seen.extend(rows.iter().map(|(row, _)| row.key()));
        let Shape::PrimaryRows { after, .. } = &mut paged.shape else { unreachable!() };
        *after = resume.clone();
        if resume.is_none() { break; }
    }
    let mut expected: Vec<Vec<u8>> = (0..ROWS).map(|index| {
        rtdb_value::place::row_key(format!("place-{index}").as_bytes(), format!("n-{index:02}").as_bytes())
    }).collect();
    expected.sort();
    assert_eq!(seen, expected, "the pages partition both owners' rows in storage-key order, each once");
}

/// An ordered read pages across both owners by the index's own order, each page a cursor away from the next.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ordered_read_pages_across_two_owners_under_a_cursor() {
    let (driver, _cell) = two_owners().await;
    let order = [Column::Field("text".into()), Column::Id].into_iter().map(|column| OrderKey { column, descending: false }).collect();
    let mut paged = query(Shape::Rows { project: Projection::All, order, limit: 5, after: None });
    paged.predicate.filter = Some(Filter::Compare { column: Column::Field("text".into()), op: Compare::Ge, value: Value::Utf8("v".into()) });
    let mut seen = Vec::new();
    loop {
        let (read, _) = driver.adapter_read(vec![paged.clone()], None, NoEvidence, &ReaderScope::Unrestricted, &CancellationToken::new(), false).await.unwrap();
        let Answer::Rows { rows, resume } = &read.answers[0].answer else { panic!("expected a rows page: {:?}", read.answers[0].answer) };
        seen.extend(rows.iter().map(|(row, _)| row.id.clone()));
        let Shape::Rows { after, .. } = &mut paged.shape else { unreachable!() };
        *after = resume.clone();
        if resume.is_none() { break; }
    }
    let expected: Vec<Vec<u8>> = (0..ROWS).map(|index| format!("n-{index:02}").into_bytes()).collect();
    assert_eq!(seen, expected, "the pages partition both owners' rows in index order, each once");
}

/// SHARD-v2 R60 (RECONCILED-52 T2, unrun): an index over the version filled at commit orders the requests of every commit across
/// both owners, whichever shard wrote them. Each row is its own commit, written in index order, so the version order is the write order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_index_over_the_version_filled_at_commit_orders_two_owners_commits_by_version() {
    let (driver, _cell) = two_owners().await;
    let order = [Column::Field(rtdb_typed::model::WRITTEN_COLUMN.into()), Column::Field("tag".into())]
        .into_iter().map(|column| OrderKey { column, descending: false }).collect();
    let mut paged = query(Shape::Rows { project: Projection::All, order, limit: 7, after: None });
    let mut seen = Vec::new();
    let mut versions = Vec::new();
    loop {
        let (read, _) = driver.adapter_read(vec![paged.clone()], None, NoEvidence, &ReaderScope::Unrestricted, &CancellationToken::new(), false).await.unwrap();
        let Answer::Rows { rows, resume } = &read.answers[0].answer else { panic!("expected a rows page: {:?}", read.answers[0].answer) };
        seen.extend(rows.iter().map(|(row, _)| row.id.clone()));
        versions.extend(rows.iter().map(|(row, _)| row.columns[rtdb_typed::model::WRITTEN_COLUMN].clone()));
        let Shape::Rows { after, .. } = &mut paged.shape else { unreachable!() };
        *after = resume.clone();
        if resume.is_none() { break; }
    }
    let expected: Vec<Vec<u8>> = (0..ROWS).map(|index| format!("n-{index:02}").into_bytes()).collect();
    assert_eq!(seen, expected, "the rows of both owners come in the order their commits were written, each once");
    assert!(versions.windows(2).all(|pair| pair[0] < pair[1]), "each row's version is its commit's place on the one version line");
}

/// The typed feed merges both owners' touches by version: ascending, each version's touch once, across the split.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_typed_feed_merges_two_owners_by_version_each_once_across_a_split() {
    let (driver, _cell) = two_owners().await;
    let request = AdapterChangesRequest {
        table: placed().table_ref(), ranges: Vec::new(), after: 0, through: None, after_event: None, scan_events: None, scope: ReaderScope::Unrestricted,
    };
    let AdapterChanges::Touches { touches, placements, .. } = driver.adapter_changes(request, &CancellationToken::new()).await.unwrap() else {
        panic!("expected the touches of the feed");
    };
    assert!(touches.windows(2).all(|pair| pair[0].at <= pair[1].at), "one version line, ascending");
    let puts: Vec<_> = touches.iter().filter(|touch| matches!(touch.change, AdapterChange::Put { .. })).collect();
    assert_eq!(puts.len(), usize::from(ROWS), "each row's put is emitted once, whichever owner held it");
    assert_eq!(puts.iter().map(|touch| touch.key.clone()).collect::<BTreeSet<_>>().len(), usize::from(ROWS));
    assert_eq!(placements.len(), 1, "the split is one placement-change event at its version");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_typed_feed_delivers_a_retired_owners_touch_at_its_original_position() {
    let clock = Arc::new(AtomicI64::new(100));
    let cell = PlacedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(0x504c_4143_4544_0004);
    cell.create(id).await;
    let writer = Arc::new(cell.writer(id, 1).await);
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let submit = |retry, op| writer.adapter_submit(
        epoch, [4; 32],
        adapter::Submit { database_id, retry_key: vec![retry; 16], guards: vec![], ops: vec![op], alternative: None, within: None },
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    );
    clock.store(105, Ordering::SeqCst);
    let (definition, _) = submit(1, definition()).await.unwrap();
    let from = definition.basis.position();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes {
        start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]),
    }]).await.unwrap();
    writer.hold_feed("catch-up", from, Timestamp(2_000_000_000)).await.unwrap();

    let table = placed().table_ref();
    let head = writer.confirmed_head().await.unwrap();
    let reads = writer.shard_reads().await.unwrap().unwrap();
    let index = (0..=u8::MAX).find(|index| {
        let name = format!("place-{index}");
        let place = rtdb_tx::typed::placer::declared_place(&head, &table, name.as_bytes());
        reads.placement.owner_shards_at(place, reads.placement.version()).unwrap() == BTreeSet::from([ShardId(1)])
    }).unwrap();
    clock.store(110, Ordering::SeqCst);
    let (written, _) = submit(2, put(index)).await.unwrap();
    let at = written.basis.position();
    let name = format!("place-{index}");
    let request = AdapterChangesRequest {
        table, ranges: vec![rtdb_value::place::place_key_range(name.as_bytes()).unwrap()],
        after: from, through: Some(at), after_event: None, scan_events: None, scope: ReaderScope::Unrestricted,
    };
    writer.flush().await.unwrap();
    let driver = PlacedDatabase::new(DatabaseHandle::open(Arc::clone(&writer)), Arc::clone(&cell.memory));
    let cancellation = CancellationToken::new();
    let AdapterChanges::Touches { touches, .. } = driver.adapter_changes(request.clone(), &cancellation).await.unwrap() else {
        panic!("expected the original owner's touches");
    };
    let [original] = touches.as_slice() else { panic!("expected exactly one touch: {touches:?}") };
    assert_eq!(original.at, at);
    assert!(matches!(original.change, AdapterChange::Put { .. }));

    writer.merge_shard(ShardId(1)).await.unwrap();
    writer.flush().await.unwrap();
    assert!(writer.shard_reads().await.unwrap().unwrap().history_carried(ShardId(1)));
    for ranges in [request.ranges.clone(), Vec::new()] {
        for scan_events in [None, Some(1)] {
            let request = AdapterChangesRequest { ranges: ranges.clone(), scan_events, ..request.clone() };
            let AdapterChanges::Touches { touches, markers, .. } = driver.adapter_changes(request, &cancellation).await.unwrap() else {
                panic!("expected the receiver's adopted touches");
            };
            let [adopted] = touches.as_slice() else { panic!("expected exactly one touch: {touches:?}") };
            assert_eq!((adopted.at, adopted.event_key, &adopted.key), (original.at, original.event_key, &original.key));
            assert!(matches!(adopted.change, AdapterChange::Put { .. }));
            assert!(markers.is_empty());
        }
    }
}
