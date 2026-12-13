#![cfg(feature = "shard")]
//! A typed table placed across two owners by its keys' place (SHARD-v2, unrun: the fixtures follow `session_serving.rs`
//! and `shard_erase.rs` and are guessed, see VERIFY-DEBT): every single-owner submission is routed to the owner of the
//! place of its row, and a point read, a scan and a ranked read each answer the rows of both owners at one cut.
#![cfg(feature = "hosted")]
#![recursion_limit = "256"]

mod fixtures;

use rtdb_shard::WriterShards as _;
use std::{collections::BTreeSet, sync::{Arc, atomic::{AtomicI64, Ordering}}};

use rtdb_database::{DatabaseHandle, feeds::AdapterReadEvidence::None as NoEvidence, serving::HostedDatabase};
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_typed::{
    filter::{Column, OrderKey, Predicate, ValidSelect},
    model::{ColumnDef, ColumnType, IndexDef, IndexKind, PlaceBy, TableDef, TableName, Value},
    query::{Answer, Projection, Query, Shape},
    submit::{self as adapter, Mutation, PutRow, Term},
};
use rtdb_value::{labels::{DecisionVisibility, ReaderScope}, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use fixtures::hosted_cell::HostedCell;

fn placed() -> TableName { TableName::new("app", "placed").unwrap() }

fn definition() -> Mutation {
    Mutation::Define(TableDef {
        table: placed(),
        columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
        indexes: vec![IndexDef {
            name: "by_text".into(),
            kind: IndexKind::Text { column: "text".into(), analyzer: Default::default(), filter_fields: Vec::new() },
        }],
        valid_time: false,
        expires: false,
        place_by: Some(PlaceBy::place()),
    })
}

/// A put of the row `r` at the logical place `place`.
fn put(place: &[u8], text: &str) -> Mutation {
    Mutation::Put {
        table: placed(),
        row: PutRow {
            bound_debits: Default::default(),
            id: b"r".to_vec(), place: place.to_vec(), units: BTreeSet::new(), valid_from: None, valid_to: None, expires: None,
            columns: [("text".to_owned(), Term::Value(Value::Utf8(text.to_owned())))].into(),
        },
    }
}

fn query(places: BTreeSet<Vec<u8>>, shape: Shape) -> Query {
    Query {
        predicate: Predicate { table: placed(), places, families: BTreeSet::new(), valid: ValidSelect::All, filter: None },
        shape, staged: Default::default(), section_after: None,
    }
}

fn rows(read: &rtdb_database::feeds::AdapterRows) -> usize {
    match &read.answers[..] {
        [rtdb_typed::read::TypedAnswer { answer: Answer::Rows { rows, .. }, .. }] => rows.len(),
        other => panic!("expected one rows answer: {other:?}"),
    }
}

/// 48 places each hold one row, every one submitted alone, so each is decided by the owner of its place: some lie in the
/// quarter `[0x40, 0x80)` shard 1 owns and the rest at home.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_placed_typed_table_is_read_by_point_scan_and_rank_across_its_owners() {
    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(0x504c_4143_4544);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }]).await.unwrap();
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let submit = |retry: u8, ops| adapter::Submit { database_id, retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None };
    let send = |retry: u8, ops| writer.adapter_submit(
        epoch, [4; 32], submit(retry, ops), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    );

    clock.store(105, Ordering::SeqCst);
    send(1, vec![definition()]).await.unwrap();
    let places: Vec<Vec<u8>> = (0..48u8).map(|index| format!("place-{index}").into_bytes()).collect();
    for (index, place) in places.iter().enumerate() {
        clock.fetch_add(10, Ordering::SeqCst);
        let text = if index == 0 { "owl" } else { "fox" };
        send(2 + u8::try_from(index).unwrap(), vec![put(place, text)]).await
            .unwrap_or_else(|error| panic!("a single-owner typed submission at {} is decided: {error:?}", String::from_utf8_lossy(place)));
    }
    writer.flush().await.unwrap();

    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
    let (cancel, scope) = (CancellationToken::new(), ReaderScope::Unrestricted);
    let scan = |places: BTreeSet<Vec<u8>>| query(places, Shape::Rows {
        project: Projection::All, order: vec![OrderKey { column: Column::Id, descending: false }], limit: 0, after: None,
    });

    // A point read of each place finds its one row, wherever its owner is.
    for place in &places {
        let (read, _) = driver.adapter_read(vec![scan(BTreeSet::from([place.clone()]))], None, NoEvidence, &scope, &cancel, false).await.unwrap();
        assert_eq!(rows(&read), 1, "the row at {} is read from its owner", String::from_utf8_lossy(place));
    }
    // A scan of every place merges both owners' rows.
    let (read, _) = driver.adapter_read(vec![scan(places.iter().cloned().collect())], None, NoEvidence, &scope, &cancel, false).await.unwrap();
    assert_eq!(rows(&read), places.len(), "the scan answers the rows of both owners");
    assert!(!read.local_sections, "no one owner holds the sections of a placed table's places");
    // A ranked read ranks the rows of both owners under one cut: every row but the one that says owl matches fox.
    let ranked = query(places.iter().cloned().collect(), Shape::Text {
        index: "by_text".into(), query: "fox".into(), project: Projection::All, limit: 100, after: None,
    });
    let (read, _) = driver.adapter_read(vec![ranked], None, NoEvidence, &scope, &cancel, false).await.unwrap();
    let Answer::Ranked(page) = &read.answers[0].answer else { panic!("expected ranked rows") };
    assert_eq!(page.rows.len(), places.len() - 1, "the ranking spans the rows of both owners");
    // SHARD-v2 R38 (needs-batch-b2, unrun, guessed): the placed text answer is recorded at issuance, its record held across the
    // owners the read pinned, so a later guard over it finds the answer to replay rather than an invalid witness.
    assert!(read.recorded_answers[0].is_some(), "a placed signed text answer is recorded at issuance");
    assert!(!read.local_sections, "the answer's sections still lie at several owners");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_placed_submit_replays_after_home_handoff_and_fences_only_a_miss() {
    use rtdb_value::{coord::{DatabaseId, LogId}, error::OutcomeEffect, place::row_key};

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(0x504c_4143_4544_0005);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![
        PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) },
    ]).await.unwrap();
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = LogId::of(DatabaseId(writer.database_id())).bytes();
    let submit = |key, ops| adapter::Submit {
        database_id, retry_key: vec![key; 16], guards: vec![], ops, alternative: None, within: None,
    };
    let (principal, seal, visibility) = ([4; 32], adapter::SubmitSeal::ReceiptOnly, DecisionVisibility::unrestricted());
    writer.adapter_submit(epoch, principal, submit(1, vec![definition()]), seal, None, visibility.clone()).await.unwrap();
    let head = writer.confirmed_head().await.unwrap();
    let reads = writer.shard_reads().await.unwrap().unwrap();
    let table = placed().table_ref();
    let (place, anchor) = (0..256).map(|i| format!("place-{i}").into_bytes()).find_map(|place| {
        let row = rtdb_tx::typed::placer::declared_cell(&head, &table, &row_key(&place, b"r"));
        let anchor = row.place().anchor_cell();
        (reads.placement.owner(row).shard == ShardId(1) && reads.placement.owner(anchor).shard == ShardId(1))
            .then_some((place, anchor))
    }).unwrap();

    clock.fetch_add(10, Ordering::SeqCst);
    let request = submit(2, vec![put(&place, "once")]);
    let (original, _) = writer.adapter_submit(epoch, principal, request.clone(), seal, None, visibility.clone()).await.unwrap();
    assert!(matches!(original.adapter, Some(adapter::Evidence::Applied { .. })));
    assert!(!original.replayed);
    writer.flush().await.unwrap();
    writer.shutdown().await.unwrap();

    clock.fetch_add(10, Ordering::SeqCst);
    let successor = cell.writer(id, 2).await;
    let successor_epoch = successor.adapter_writer().await.unwrap().epoch;
    assert_ne!(successor_epoch, epoch);
    let reads = successor.shard_reads().await.unwrap().unwrap();
    assert_eq!(reads.placement.owner(anchor).shard, ShardId(1));
    let (replay, _) = successor.adapter_submit(epoch, principal, request.clone(), seal, None, visibility.clone()).await.unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.basis, original.basis);

    let vacant = adapter::Submit { retry_key: vec![3; 16], ..request };
    let fenced = successor.adapter_submit(epoch, principal, vacant.clone(), seal, None, visibility.clone()).await.unwrap_err();
    assert_eq!((&fenced.code, fenced.effect()), (&rtdb_writer::errors::FENCED, OutcomeEffect::MayHaveApplied));
    let grant = adapter::SubmitGrant { expiry: Timestamp(100), erases: false };
    let expired = successor.adapter_submit(successor_epoch, principal, vacant, seal, Some(grant), visibility).await.unwrap_err();
    assert_eq!((&expired.code, expired.effect()), (&rtdb_writer::errors::WORKLOAD_GRANT, OutcomeEffect::MayHaveApplied));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_relative_deadlines_share_the_cross_owner_grant() {
    use rtdb_fold_persisted::row_deadlines::RowDeadlineIndex;
    use rtdb_history::row_deadline::{Edit, RowAddress, Slot};
    use rtdb_log::deadline::RowDeadlineHead;
    use rtdb_store::register::{Db, Pool};
    use rtdb_typed::submit::DeadlineMinimumArm::{Absolute, CommitRelative};
    use rtdb_value::{coord::{DatabaseId, LogId}, place::row_key};

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(0x504c_4143_4544_0004);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = LogId::of(DatabaseId(writer.database_id())).bytes();
    let send = |retry: u8, ops| writer.adapter_submit(
        epoch, [4; 32],
        adapter::Submit { database_id, retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None },
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    );
    send(1, vec![definition()]).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![
        PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) },
    ]).await.unwrap();
    let head = writer.confirmed_head().await.unwrap();
    let reads = writer.shard_reads().await.unwrap().unwrap();
    let table = placed().table_ref();
    let places = [ShardId::HOME, ShardId(1)].map(|shard| {
        (0..256).map(|i| format!("place-{i}").into_bytes()).find(|place| {
            let cell = rtdb_tx::typed::placer::declared_cell(&head, &table, &row_key(place, b"r"));
            reads.placement.owner(cell).shard == shard
        }).unwrap()
    });
    let deadline = |place: &[u8], edit| Mutation::RowDeadline(adapter::RowDeadlineEdit {
        address: adapter::RowDeadlineAddress {
            key: adapter::Key { table: table.clone(), bytes: row_key(place, b"r").into() },
            role: "wake".into(),
        },
        edit,
    });
    clock.fetch_add(10, Ordering::SeqCst);
    let (set, _) = send(2, places.iter().flat_map(|place| [
        put(place, "fox"), deadline(place, Edit::SetAtCommit { plus_micros: 10_000 }),
    ]).collect()).await.unwrap();
    let Some(adapter::Evidence::Applied { row_deadlines: initial, .. }) = &set.adapter else { panic!("expected an applied set") };
    assert_eq!(initial.len(), 2);
    assert!(initial.iter().all(|edit| edit.armed.unwrap().at_micros == set.system_time.0 + 10_000));

    let deadline_storage = cell.storage().row_deadline_store().unwrap();
    let pool = Pool::new("pool");
    for (shard, place) in [ShardId::HOME, ShardId(1)].into_iter().zip(&places) {
        let row_key = row_key(place, b"r");
        let owner = *reads.deadline_holders(id, &table, &row_key).unwrap().one().unwrap();
        assert_eq!(owner.shard, shard);
        let log = cell.logs().observer(owner.database);
        let observed = log.head().await.unwrap();
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.unwrap() else { panic!("owner deadline index is open") };
        let index = RowDeadlineIndex::new(deadline_storage, &cell.memory, &pool, Db(owner.database));
        let slots = index.slots(roots, &RowAddress { table: table.clone(), row_key: row_key.clone() }).await.unwrap();
        let Some(Slot::Armed(armed)) = slots.get("wake") else { panic!("shard {shard:?} has its durable deadline") };
        let expected = initial.iter().find(|edit| edit.address.key.bytes.as_ref() == row_key.as_slice()).unwrap().armed.unwrap();
        assert_eq!((armed.event_id, armed.at_micros), (expected.event_id, expected.at_micros));
    }

    clock.fetch_add(10, Ordering::SeqCst);
    let (moved, _) = send(3, places.iter().map(|place| {
        let key = row_key(place, b"r");
        let old = initial.iter().find(|edit| edit.address.key.bytes.as_ref() == key.as_slice()).unwrap();
        deadline(place, Edit::MoveAtCommit { event_id: old.armed.unwrap().event_id, plus_micros: 20_000 })
    }).collect()).await.unwrap();
    let Some(adapter::Evidence::Applied { row_deadlines: replacements, .. }) = &moved.adapter else { panic!("expected an applied move") };
    assert_eq!(replacements.len(), 2);
    assert!(replacements.iter().all(|edit| edit.armed.unwrap().at_micros == moved.system_time.0 + 20_000));

    clock.fetch_add(10, Ordering::SeqCst);
    let absolute = moved.system_time.0 + 1_000_000;
    let (minimum, _) = send(4, vec![
        deadline(&places[0], Edit::SetMinimum { at_micros: absolute, plus_micros: 2_000_000 }),
        deadline(&places[1], Edit::SetMinimum { at_micros: i64::MAX, plus_micros: 30_000 }),
    ]).await.unwrap();
    let Some(adapter::Evidence::Applied { row_deadlines: minima, .. }) = &minimum.adapter else { panic!("expected applied minima") };
    assert_eq!(minima.len(), 2);
    for (place, expected, arm) in [
        (&places[0], absolute, Absolute),
        (&places[1], minimum.system_time.0 + 30_000, CommitRelative),
    ] {
        let key = row_key(place, b"r");
        let edited = minima.iter().find(|edit| edit.address.key.bytes.as_ref() == key.as_slice()).unwrap();
        assert_eq!(edited.minimum_arm, Some(arm));
        assert_eq!(edited.armed.unwrap().at_micros, expected);
    }

    clock.fetch_add(10, Ordering::SeqCst);
    let (deleted, _) = send(5, places.into_iter().map(|place| Mutation::Delete { table: placed(), place, id: b"r".to_vec() }).collect()).await.unwrap();
    let Some(adapter::Evidence::Applied { cancelled, .. }) = deleted.adapter else { panic!("expected an applied delete") };
    assert_eq!(cancelled.len(), 2);
    for ended in cancelled {
        let replacement = minima.iter().find(|edit| edit.address == ended.address).unwrap();
        assert_eq!(Some(ended.armed), replacement.armed);
    }
}
