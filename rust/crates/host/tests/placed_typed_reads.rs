#![cfg(feature = "shard")]
//! The typed reads of a table placed across two owners that used to refuse `rtdb.shard/cross-shard` (SHARD-v2, unrun: the
//! fixtures follow `placed_typed.rs` and are guessed, see VERIFY-DEBT): a total combines each owner's wide partial and
//! applies its policy once, an ordered read pages across both owners in the index's own order under a cursor, and the typed
//! change feed merges both owners' touches by version, each once, across a split.
#![cfg(feature = "hosted")]
#![recursion_limit = "256"]

mod fixtures;

use std::{collections::BTreeSet, sync::{Arc, atomic::{AtomicI64, Ordering}}};

use rtdb_database::{DatabaseHandle, feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest, AdapterReadEvidence::None as NoEvidence}, serving::HostedDatabase};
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

use fixtures::hosted_cell::HostedCell;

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
            units: if index % 8 == 0 { BTreeSet::from([b"unit/indexed".to_vec()]) } else { BTreeSet::new() },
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
async fn two_owners() -> (HostedDatabase, HostedCell) {
    let (writer, cell, _, _) = seeded().await;
    (HostedDatabase::new(DatabaseHandle::open(writer), Arc::clone(&cell.memory)), cell)
}

/// [`two_owners`] before its writer is wrapped, with the clock the cell reads and the epoch its submissions carry, for a test
/// that goes on writing, merging or erasing after the read it holds.
async fn seeded() -> (Arc<rtdb_writer::WriterHandle>, HostedCell, Arc<AtomicI64>, u64) {
    seeded_with_shards(2).await
}

async fn seeded_with_shards(shards: u32) -> (Arc<rtdb_writer::WriterHandle>, HostedCell, Arc<AtomicI64>, u64) {
    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(0x504c_4143_4544_0002);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    writer.start_shards_with(std::num::NonZeroU32::new(shards).unwrap()).await.unwrap();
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
    (Arc::new(writer), cell, clock, epoch)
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
    query.predicate.filter = Some(Filter::Contains { column: Column::Units, value: Value::Binary(b"unit/indexed".to_vec()) });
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
    let cell = HostedCell::new({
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
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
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
    let cell = HostedCell::new({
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
    writer.pin_feed("catch-up", from, Timestamp(2_000_000_000)).await.unwrap();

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
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::clone(&writer)), Arc::clone(&cell.memory));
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn placed_delete_before_image_survives_a_handoff() {
    placed_delete_before_image(ShardId(2)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn placed_delete_before_image_survives_a_merge() {
    placed_delete_before_image(ShardId::HOME).await;
}

// Unrun fixture assumes this one-cell handoff carries the put in the receiver's tail.
async fn placed_delete_before_image(receiver: ShardId) {
    use rtdb_value::{cell::Cell, coord::Version, place::{place_key_range, row_key}};

    let (writer, cell, clock, epoch) = seeded_with_shards(3).await;
    let table = placed().table_ref();
    let prior = writer.confirmed_head().await.unwrap();
    let reads = writer.shard_reads().await.unwrap().unwrap();
    let (index, key, moved_cell) = (0..ROWS).find_map(|index| {
        let place = format!("place-{index}");
        let id = format!("n-{index:02}");
        let key = row_key(place.as_bytes(), id.as_bytes());
        let (Cell::At(number), _) = rtdb_tx::typed::placer::place_row(&prior, &placed(), &key).ok()? else { return None };
        (reads.placement.owner(Cell::At(number)).shard == ShardId(1)).then_some((index, key, number))
    }).unwrap();
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let submit = |retry, op| writer.adapter_submit(
        epoch, [4; 32],
        adapter::Submit { database_id, retry_key: vec![retry; 16], guards: vec![], ops: vec![op], alternative: None, within: None },
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    );
    clock.fetch_add(10, Ordering::SeqCst);
    let mut latest = put(index);
    let Mutation::Put { row, .. } = &mut latest else { unreachable!() };
    row.columns.insert("text".into(), Term::Value(Value::Utf8("on former owner".into())));
    let (written, _) = submit(200, latest).await.unwrap();
    let predecessor = written.basis.position();
    writer.pin_feed("before-image", predecessor, Timestamp(2_000_000_000)).await.unwrap();
    if receiver == ShardId::HOME {
        writer.merge_shard(ShardId(1)).await.unwrap();
    } else {
        writer.split_shard(ShardId(1), receiver,
            vec![PlaceRange::of_cells(moved_cell, u128::from(moved_cell) + 1)]).await.unwrap();
    }

    clock.fetch_add(10, Ordering::SeqCst);
    let place = format!("place-{index}").into_bytes();
    let (deleted, _) = submit(201, Mutation::Delete { table: placed(), place: place.clone(),
        id: format!("n-{index:02}").into_bytes() }).await.unwrap();
    let at = deleted.basis.version();
    writer.flush().await.unwrap();
    let reads = writer.shard_reads().await.unwrap().unwrap();
    assert_eq!(reads.owner_at(Cell::At(moved_cell), Version(predecessor)).unwrap().shard, ShardId(1));
    assert_eq!(reads.owner_at(Cell::At(moved_cell), at).unwrap().shard, receiver);
    let head = reads.readers[&receiver].head().unwrap();
    let expected_receipt = head.meta.index().row_addresses(at..=at).filter_map(|commit| commit.positioned_rows())
        .flatten().find(|(row, _)| row.table == table && row.cell == Cell::At(moved_cell)).unwrap().1;
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::clone(&writer)), Arc::clone(&cell.memory));
    for (after, after_event) in [(at.0 - 1, None), (at.0, Some(expected_receipt))] {
        let page = driver.adapter_changes(AdapterChangesRequest {
            table: table.clone(), ranges: vec![place_key_range(&place).unwrap()], after, after_event,
            scan_events: after_event.map(|_| 1), through: Some(at.0), scope: ReaderScope::Unrestricted,
        }, &CancellationToken::new()).await.unwrap();
        let AdapterChanges::Touches { touches, .. } = page else { panic!("expected the delete page"); };
        let [delete] = touches.as_slice() else { panic!("expected just the delete: {touches:?}"); };
        assert_eq!((delete.at, delete.event_key, &delete.key), (at.0, expected_receipt, &key));
        assert_eq!(delete.change, AdapterChange::Delete);
        assert_eq!(delete.before.len(), 1);
        assert_eq!(delete.before[0].1.get("text"), Some(&rtdb_value::value::Value::Utf8("on former owner".into())));
    }
}

// ---- SHARD-v2 ix-placeset: certified counts and their contributors across owners (unrun; GUESSED fixtures, see VERIFY-DEBT) ----

/// A count of the 48 places, held at the head: the cut's position, and the sealed handle and recipe the redemption echoes.
/// The count must be recorded (its places are explicit) and the hold divides its record across the owners the read pinned.
async fn hold_count(driver: &HostedDatabase, shape: Shape) -> (u64, rtdb_typed::recorded_answer::AnswerObservation) {
    hold_count_at(driver, shape, None).await
}

/// [`hold_count`] at the cut `at` names, the head where it names none.
async fn hold_count_at(driver: &HostedDatabase, shape: Shape, at: Option<u64>) -> (u64, rtdb_typed::recorded_answer::AnswerObservation) {
    let (read, _) = driver.adapter_read(vec![query(shape)], at, NoEvidence, &ReaderScope::Unrestricted, &CancellationToken::new(), false).await.unwrap();
    assert_eq!(read.answers[0].answer, Answer::Count(u64::from(ROWS)), "the count spans both owners");
    let recorded = read.recorded_answers[0].as_ref().expect("a placed count over explicit places is recorded");
    let observation = read.hold_answer(&driver.read_tokens(), recorded).await.unwrap();
    (read.cut.basis.position(), observation)
}

/// One page of the held count's contributors at the cut it was held at, with the `tag` column projected.
async fn contributors(
    driver: &HostedDatabase, position: u64, observation: &rtdb_typed::recorded_answer::AnswerObservation, offset: u64,
) -> rtdb_value::error::Result<rtdb_typed::count_contributors::Page> {
    let request = rtdb_typed::count_contributors::Request {
        handle: observation.sealed.clone(), answer_recipe: observation.recipe.clone(), columns: BTreeSet::from(["tag".to_owned()]), offset,
    };
    let redeem = Query { shape: Shape::CountContributors(request), ..query(Shape::Count) };
    let (mut read, _) = driver.adapter_read(vec![redeem], Some(position), NoEvidence, &ReaderScope::Unrestricted, &CancellationToken::new(), false).await?;
    Ok(read.answers.remove(0).count_contributors.expect("a redemption carries its page"))
}

fn named(page: &rtdb_typed::count_contributors::Page) -> BTreeSet<Vec<u8>> {
    page.contributors.iter().map(|contributor| contributor.id.clone()).collect()
}

fn every_row() -> BTreeSet<Vec<u8>> { (0..ROWS).map(|index| format!("n-{index:02}").into_bytes()).collect() }

/// ix-placeset: a complete count over a place set whose histories span a split is held across the owners it read, and its
/// contributors page from the same pinned cut: each committed contributor appears once whichever owner holds it, carries its
/// own occurrence (every row was its own commit, so the positions are distinct), and the offset pages the one merged order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_complete_count_over_two_owners_redeems_each_contributor_once_across_a_split() {
    let (driver, _cell) = two_owners().await;
    for shape in [Shape::Count, Shape::CompleteCount] {
        let (position, observation) = hold_count(&driver, shape).await;
        let page = contributors(&driver, position, &observation, 0).await.unwrap();
        assert_eq!(page.contributors.len(), usize::from(ROWS));
        assert_eq!(named(&page), every_row(), "each row once, whichever owner held it");
        assert!(page.next_offset.is_none());
        assert!(page.contributors.iter().all(|contributor| contributor.columns.get("tag") == Some(&Value::Utf8("fox".into()))));
        let positions: BTreeSet<_> = page.contributors.iter()
            .map(|contributor| contributor.occurrence.as_ref().expect("a committed contributor names its occurrence").position).collect();
        assert_eq!(positions.len(), usize::from(ROWS), "every row was its own commit");

        let tail = contributors(&driver, position, &observation, 40).await.unwrap();
        assert_eq!(tail.contributors.len(), usize::from(ROWS) - 40);
        assert_eq!(tail.contributors.iter().map(|contributor| contributor.id.clone()).collect::<Vec<_>>(),
            page.contributors[40..].iter().map(|contributor| contributor.id.clone()).collect::<Vec<_>>(), "an offset resumes the same order");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stamped_placed_publish_and_merged_changes_use_the_selected_owners() {
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};
    use rtdb_value::{coord::{DatabaseId, LogId, Version}, place::{place_key_range, row_key}};
    use rtdb_writer::publication::PublicationAdmission;

    let cover = |version| {
        use rtdb_history::edep::{EdepCoverStamp, EdepEntry, SurvivorPrefix};
        EdepCoverStamp::from_client(0, &[EdepEntry { prefix: SurvivorPrefix::ROOT, version }], None).unwrap()
    };
    let (writer, cell, clock, _) = seeded().await;
    let bind = writer.adapter_writer().await.unwrap();
    let admission = PublicationAdmission { writer: bind, grant: None };
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::clone(&writer)), Arc::clone(&cell.memory));
    let head = writer.confirmed_head().await.unwrap();
    let reads = writer.shard_reads().await.unwrap().unwrap();
    let staged_at = |owner, index| {
        let place = (0..256).map(|name| format!("publish-{index}-{name}").into_bytes())
            .find(|name| {
                let place = rtdb_tx::typed::placer::declared_place(&head, &placed().table_ref(), name);
                reads.placement.owner_shards_at(place, reads.placement.version()).unwrap() == BTreeSet::from([owner])
            }).unwrap();
        let Mutation::Put { table, mut row } = put(index) else { unreachable!() };
        row.place = place.clone();
        let key = row_key(&place, &row.id);
        let (cell, _) = rtdb_tx::typed::placer::place_row(&head, &table, &key).unwrap();
        (place, PartCell::at(cell), Mutation::Put { table, row })
    };
    let (near, near_cell, near_put) = staged_at(ShardId::HOME, 51);
    let (far, far_cell, far_put) = staged_at(ShardId(1), 52);
    let mut raised_put = far_put.clone();
    let Mutation::Put { row, .. } = &mut raised_put else { unreachable!() };
    row.columns.insert("text".into(), Term::Value(Value::Utf8("higher owner stamp".into())));
    let before = head.cut().basis.position();
    let database = LogId::of(DatabaseId(writer.database_id()));
    let mut versions = Vec::new();
    for (stamp, parts) in [
        (41u8, vec![(near_cell, near_put), (far_cell, far_put)]),
        (83u8, vec![(far_cell, raised_put)]),
    ] {
        let id = PublicationId { database, principal: [4; 32], key: vec![stamp; 16] };
        let mut manifest = None;
        for (index, (part_cell, mutation)) in parts.into_iter().enumerate() {
            clock.fetch_add(10, Ordering::SeqCst);
            let part = Part::new(Vec::new(), vec![mutation], None).unwrap();
            let key = PartKey { cell: part_cell, name: vec![index as u8] };
            let staged = writer.stage_publication_part(admission, id.clone(), key, None, part).await.unwrap();
            manifest = Some(staged.manifest);
        }
        clock.fetch_add(10, Ordering::SeqCst);
        let (receipt, _) = writer.publish_publication_with_edep(
            admission, id, manifest.unwrap(), None, None, DecisionVisibility::unrestricted(),
            adapter::SubmitSeal::ReceiptOnly, Default::default(), Some(cover(u64::from(stamp))), None,
        ).await.unwrap();
        assert!(matches!(receipt.adapter, Some(adapter::Evidence::Applied { .. })));
        versions.push(receipt.basis.version());
    }
    let [published, raised] = versions.as_slice() else { unreachable!() };
    writer.flush().await.unwrap();
    let reads = writer.shard_reads().await.unwrap().unwrap();
    reads.mark(*raised, None).await.unwrap();
    let heads = reads.fresh(&BTreeSet::from([ShardId::HOME, ShardId(1)]), Some(*raised)).await.unwrap();
    for owner in heads.heads {
        let index = owner.head.meta.index();
        assert_eq!(index.edep_cover_at(Version(before)), None);
        assert_eq!(index.edep_cover_at(*published), Some(&cover(41)));
        assert_eq!(index.edep_cover_at(*raised), Some(&cover(if owner.shard == ShardId::HOME { 41 } else { 83 })));
    }

    let near = place_key_range(&near).unwrap();
    let far = place_key_range(&far).unwrap();
    for (ranges, through, stamp) in [
        (vec![near.clone(), far.clone()], published.0, 41),
        (vec![near.clone(), far], raised.0, 83),
        (vec![near], raised.0, 41),
    ] {
        let page = driver.adapter_changes(AdapterChangesRequest {
            table: placed().table_ref(), ranges, after: before, after_event: None, through: Some(through),
            scope: ReaderScope::Unrestricted, scan_events: None,
        }, &CancellationToken::new()).await.unwrap();
        let AdapterChanges::Touches { through: delivered, owner_evidence: Some(evidence), .. } = page else {
            panic!("expected placed change evidence");
        };
        assert_eq!(delivered, through);
        assert_eq!(evidence.edep_at(Version(delivered)).unwrap(), Some(cover(stamp)));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn held_complete_group_values_match_over_both_owners() {
    use rtdb_typed::query::Measure;
    use rtdb_tx::transact::LiveWitness;

    let (writer, cell, clock, epoch) = seeded().await;
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::clone(&writer)), Arc::clone(&cell.memory));
    let scope = ReaderScope::Unrestricted;
    let groups = query(Shape::CompleteGroups { group_by: Vec::new(), measures: vec![Measure::Count] });
    let (read, _) = driver.adapter_read(vec![groups], None, NoEvidence, &scope, &CancellationToken::new(), false).await.unwrap();
    let Answer::Groups(groups) = &read.answers[0].answer else { panic!("expected complete groups") };
    assert_eq!(groups[0].measures, [Value::Int64(i64::from(ROWS))]);
    let tokens = driver.read_tokens();
    let held = read.hold_answer(&tokens, read.recorded_answers[0].as_ref().unwrap()).await.unwrap();
    let head = driver.adapter_witness_head().await.unwrap();
    let mut charge = cell.memory.reserve(0).unwrap();
    let (witness, _) = tokens.open_held_answer_witness(&held.sealed, Some(&held.recipe), &head, &scope, Arc::get_mut(&mut charge).unwrap()).await.unwrap();
    assert!(matches!(driver.adapter_live_witness(&head, &witness, &scope, Timestamp(clock.load(Ordering::SeqCst)), &Default::default()).await.unwrap().0,
        LiveWitness::Stable { .. }));
    drop(head);

    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    clock.fetch_add(1, Ordering::SeqCst);
    let mut replacement = put(0);
    let Mutation::Put { row, .. } = &mut replacement else { unreachable!() };
    row.units.insert(b"changed-contributor".to_vec());
    driver.adapter_submit_ordered(epoch, [4; 32], adapter::Submit {
        database_id, retry_key: vec![170; 16], guards: vec![], ops: vec![replacement], alternative: None, within: None,
    }, adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(), Default::default(), None,
        Default::default(), Default::default(), Some(83), None, &CancellationToken::new()).await.unwrap();
    let head = driver.adapter_witness_head().await.unwrap();
    let (judged, edep) = driver.adapter_live_witness(&head, &witness, &scope, Timestamp(clock.load(Ordering::SeqCst)), &Default::default()).await.unwrap();
    assert!(matches!(judged, LiveWitness::Invalidated));
    assert_eq!(edep, Some(83));
}

/// ix-placeset: owner movement after the hold does not change what the held count redeems: the cut it was held at is read
/// through the history the receiver adopted, each contributor still once (GUESSED: that a merge of shard 1 keeps the held cut
/// retained and its record redeemable, as the typed feed's held cursor does).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_count_redeems_the_same_contributors_after_an_owner_merges_away() {
    let (writer, cell, _, _) = seeded().await;
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::clone(&writer)), Arc::clone(&cell.memory));
    let (position, observation) = hold_count(&driver, Shape::CompleteCount).await;
    let before = named(&contributors(&driver, position, &observation, 0).await.unwrap());

    writer.merge_shard(ShardId(1)).await.unwrap();
    writer.flush().await.unwrap();
    let after = contributors(&driver, position, &observation, 0).await.unwrap();
    assert_eq!(named(&after), before, "movement leaves the redeemed set unchanged");
    assert_eq!(before, every_row());
}

/// ix-placeset: a selective erase of a unit a contributor holds invalidates the held count, whichever owner holds the row: the
/// redemption is judged against every owner's committed masks, and after the pinned read against each owner's own head too
/// (GUESSED: that the unit `indexed`, which rows 0, 8, ... carry, is enough to invalidate, and the refusal's kind).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_selective_erase_of_a_contributor_s_unit_invalidates_the_held_count() {
    let (writer, cell, clock, epoch) = seeded().await;
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::clone(&writer)), Arc::clone(&cell.memory));
    let (position, observation) = hold_count(&driver, Shape::CompleteCount).await;
    assert_eq!(named(&contributors(&driver, position, &observation, 0).await.unwrap()), every_row());

    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    clock.fetch_add(10, Ordering::SeqCst);
    let erase = Mutation::Erase(adapter::EraseUnits { units: [b"unit/indexed".to_vec()].into(), permit: [5; 32], hold: None });
    writer.adapter_submit(
        epoch, [4; 32],
        adapter::Submit { database_id, retry_key: vec![200; 16], guards: vec![], ops: vec![erase], alternative: None, within: None },
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    ).await.unwrap();
    writer.flush().await.unwrap();

    let refused = contributors(&driver, position, &observation, 0).await.expect_err("the erased contributors are no longer redeemable");
    assert!(refused.is(&rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidReadWitness)), "{refused:?}");
}

/// ix-placeset: a certified follower, which runs no writer and so no shard runtime, replays a placed Count page and redeems its
/// contributors over every pinned owner (GUESSED: that the follower's exact read at the writer's cut is admitted once home's Mark
/// is durable and the replica applied it, retried here until the follower is complete; that the follower's tokens open the keys its
/// own hold seals under). Its shard reads come from the heads it folded, reaching home through its port (`ShardReads::following`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_certified_follower_replays_a_placed_count_page_over_every_pinned_owner() {
    let (writer, cell, _, _) = seeded().await;
    let writer_driver = HostedDatabase::new(DatabaseHandle::open(Arc::clone(&writer)), Arc::clone(&cell.memory));
    let (position, _) = hold_count(&writer_driver, Shape::CompleteCount).await;
    let reads = writer.shard_reads().await.unwrap().expect("the writer runs the shards");
    reads.mark(rtdb_value::coord::Version(position), None).await.unwrap();
    let home = reads.readers[&ShardId::HOME].port();
    let id = Uuid::from_u128(0x504c_4143_4544_0002);
    let handle = DatabaseHandle::follow(Arc::new(cell.reader(id).await)).await.unwrap().with_home_port(home);
    assert!(handle.shard_reads().await.unwrap().is_none(), "the follower has no writer, so no shard runtime of its own");
    let follower = HostedDatabase::new(handle, Arc::clone(&cell.memory));

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    let observation = loop {
        let attempt = follower.adapter_read(vec![query(Shape::CompleteCount)], Some(position), NoEvidence, &ReaderScope::Unrestricted, &CancellationToken::new(), false).await;
        match attempt {
            Ok((read, _)) => {
                assert_eq!(read.answers[0].answer, Answer::Count(u64::from(ROWS)), "the follower's count spans both owners");
                let recorded = read.recorded_answers[0].as_ref().expect("a placed count over explicit places is recorded at a follower too");
                break read.hold_answer(&follower.read_tokens(), recorded).await.unwrap();
            }
            Err(error) if tokio::time::Instant::now() < deadline => {
                let _ = error;
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            Err(error) => panic!("the follower replays the placed count once it is complete through the cut: {error:?}"),
        }
    };
    let page = contributors(&follower, position, &observation, 0).await.unwrap();
    assert_eq!(named(&page), every_row(), "the follower redeems each contributor once, whichever owner held it");
    assert!(page.next_offset.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exact_point_footprint_can_certify_a_version_committed_by_the_other_half() {
    use rtdb_adapter_api::{data::v1 as proto, evidence::{certificate, read_selection}};
    use rtdb_database::feeds::AdapterReadEvidence::Exact;
    use rtdb_history::certificate::Verdict;
    use rtdb_value::{cell::Cell, place::row_key};

    let (writer, cell, clock, epoch) = seeded_with_shards(3).await;
    let head = writer.confirmed_head().await.unwrap();
    let (index, moved) = (0..ROWS).find_map(|index| {
        let key = row_key(format!("place-{index}").as_bytes(), format!("n-{index:02}").as_bytes());
        let (Cell::At(cell), ShardId(1)) = rtdb_tx::typed::placer::place_row(&head, &placed(), &key).ok()? else { return None };
        Some((index, cell))
    }).unwrap();
    let place = format!("place-{index}").into_bytes();
    let id = format!("n-{index:02}").into_bytes();
    writer.split_shard(ShardId(1), ShardId(2), vec![PlaceRange::of_cells(moved, u128::from(moved) + 1)]).await.unwrap();
    let head = writer.confirmed_head().await.unwrap();
    let other_id = (0..100).map(|n| format!("sibling-{n}").into_bytes()).find(|id| {
        rtdb_tx::typed::placer::place_row(&head, &placed(), &row_key(&place, id)).is_ok_and(|(_, owner)| owner == ShardId(1))
    }).unwrap();
    let database = writer.database_id();
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(database)).bytes();
    let submit = |retry, id| {
        let mut op = put(index);
        let Mutation::Put { row, .. } = &mut op else { unreachable!() };
        row.id = id;
        writer.adapter_submit(epoch, [4; 32],
            adapter::Submit { database_id, retry_key: vec![retry; 16], guards: vec![], ops: vec![op], alternative: None, within: None },
            adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted())
    };
    clock.fetch_add(10, Ordering::SeqCst);
    let (moved_commit, _) = submit(210, id.clone()).await.unwrap();
    clock.fetch_add(10, Ordering::SeqCst);
    let (sibling_commit, _) = submit(211, other_id).await.unwrap();
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::clone(&writer)), Arc::clone(&cell.memory));
    let mut point = query(Shape::Rows { project: Projection::All, order: vec![], limit: 1, after: None });
    point.predicate.places = [place.clone()].into();
    point.predicate.filter = Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(id.clone()) });
    let wire_query = rtdb_adapter_api::typed::query_to_wire(&point, None).unwrap();
    let signer = rtdb_trust::capability::PoolSigner::new(1, &[7; 32]);

    for at in [moved_commit.basis.position(), sibling_commit.basis.position()] {
        let (read, _) = driver.adapter_read(vec![point.clone()], Some(at), Exact, &ReaderScope::Unrestricted,
            &CancellationToken::new(), false).await.unwrap();
        let Answer::Rows { rows, resume } = &read.answers[0].answer else { panic!("expected point rows") };
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0.id, id);
        assert!(resume.is_none());
        let core = &rtdb_shard_proof::Certificate::open(read.certificate.as_ref().unwrap()).unwrap();
        assert_eq!(core.owners.iter().map(|proof| proof.at_v.row.shard).collect::<Vec<_>>(), [0, 2]);
        let mut wire = {
            use rtdb_adapter_api::evidence::certificate::CutVerifier as _;
            rtdb_shard_proof::PlacedCutVerifier.encode(read.certificate.as_ref().unwrap()).unwrap()
        };
        let cut = proto::Cut { database_id: database.to_vec().into(), position: at, time_micros: Some(read.cut.system_time.0) };
        let request = std::slice::from_ref(&wire_query);
        read_selection::seal(&cut, &mut wire, read_selection::query_digest(request), &read.read_bindings,
            "cell", "pool", &signer).unwrap();
        let bound = read_selection::verify(&cut, &wire, request, "cell", "pool", &signer.slot(), rtdb_host::database_runtime::install().cut_verifier()).unwrap();
        assert_eq!(bound.row_cells()[0][0].cell, moved);
        let mut page = proto::ReadPage {
            cut: Some(cut), evidence: Some(proto::ReadCutEvidence { certificate: Some(wire), ..Default::default() }),
            ..Default::default()
        };
        let Some(Verdict::Certified(verified)) = certificate::verify_row_image_page(&page, database, &bound, &mut rtdb_host::database_runtime::install().evidence_client()).unwrap()
        else { panic!("expected verified point image") };
        bound.require_fired_owner(&verified, 2).unwrap();
        assert!(bound.require_fired_owner(&verified, 1).is_err());
        assert_eq!(verified.owner_leaves.len(), 1);
        page.evidence.as_mut().unwrap().anchor = Some(proto::read_cut_evidence::Anchor::Genesis(proto::Empty {}));
        assert!(certificate::verify_row_image_page(&page, database, &bound, &mut rtdb_host::database_runtime::install().evidence_client()).is_err());
    }
}
