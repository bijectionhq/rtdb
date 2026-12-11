//! A typed table placed across two owners by its keys' place (SHARD-v2, unrun: the fixtures follow `session_serving.rs`
//! and `shard_erase.rs` and are guessed, see VERIFY-DEBT): every single-owner submission is routed to the owner of the
//! place of its row, and a point read, a scan and a ranked read each answer the rows of both owners at one cut.
#![cfg(feature = "hosted")]
#![recursion_limit = "256"]

mod fixtures;

use rtdb_shard::WriterShards as _;
use std::{collections::BTreeSet, sync::{Arc, atomic::{AtomicI64, Ordering}}};

use rtdb_database::{DatabaseHandle, feeds::AdapterReadEvidence::None as NoEvidence, serving::PlacedDatabase};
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

use fixtures::placed_cell::PlacedCell;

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
    let cell = PlacedCell::new({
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

    let driver = PlacedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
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
