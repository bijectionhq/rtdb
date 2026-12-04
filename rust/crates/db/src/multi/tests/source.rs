//! An external source ingested by the database's writer: each batch's rows and cursor commit in one record.

use rtdb_index::fold_meta::{CredentialRef, SourceBinding, SourceCursor, SourcePosition};
use rtdb_tx::transact::Outcome;

use super::*;
use crate::multi::due::DueKind;
use crate::multi::ingest::{IngestBatch, IngestRow, Ingested, SourceWrite};

fn binding(owner: [u8; 16]) -> SourceBinding {
    SourceBinding {
        owner, kind: "xtdb.kafka.proto.KafkaSourceConfig".into(), settings: vec![1],
        credential: CredentialRef::new("lineage/source/1").unwrap(), rewound: false, bound_at: 0,
    }
}

fn at(partition: i32, next: i64) -> SourceCursor { SourceCursor::Partitions([(partition, next)].into()) }

/// A `docs` row `id` at partition 0's `offset`, with `text` under `column`.
fn doc(offset: i64, id: i64, column: &str, text: &str) -> IngestRow { doc_of(offset, EntityId::Integer(id), column, text) }

fn doc_of(offset: i64, id: EntityId, column: &str, text: &str) -> IngestRow {
    IngestRow {
        position: SourcePosition::Offset { partition: 0, offset },
        write: SourceWrite::Put {
            table: table(),
            row: Row {
                id, valid: None, custody_group: None, protected_columns: Vec::new(),
                custody_payload: None,
                cells: StructFields::from([(column.into(), TxCell::Value(Value::Utf8(text.into())))]),
            },
        },
    }
}

/// A writer of `DATABASE` with its source bound from upstream's start; returns it with the binding's record position.
async fn bound() -> (Cell, MultiDatabase, u64) {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipt = writer.bind_source(b"bind", binding(writer.database_id()), None).await.unwrap();
    assert_eq!(receipt.outcome, Outcome::Then);
    let bound_at = writer.source_start().expect("the bound source runs").1.bound_at;
    (cell, writer, bound_at)
}

#[tokio::test]
async fn an_ingested_batch_commits_its_rows_and_its_cursor_in_one_record() {
    let (_cell, mut writer, bound_at) = bound().await;
    let batch = IngestBatch { bound_at, rows: vec![doc(0, 1, "text", "a"), doc(1, 2, "text", "b")], end: at(0, 2) };
    let Ingested::Committed { receipt, cursor } = writer.ingest(batch).await.unwrap() else { panic!("the batch is new") };
    assert_eq!(cursor, at(0, 2));
    assert_eq!(writer.head().cut().basis, receipt.basis, "the rows and the cursor are the one record");
    assert_eq!(writer.head().meta.source_cursor(), Some(&at(0, 2)));
    assert_eq!(visible_docs(&writer).await, 2);
}

#[tokio::test]
async fn a_redelivered_batch_appends_nothing_and_an_overlapping_one_takes_only_its_rows_above_the_cursor() {
    let (_cell, mut writer, bound_at) = bound().await;
    let first = IngestBatch { bound_at, rows: vec![doc(0, 1, "text", "a"), doc(1, 2, "text", "b")], end: at(0, 2) };
    writer.ingest(first.clone()).await.unwrap();
    let head = writer.head().cut();
    assert!(matches!(writer.ingest(first).await.unwrap(), Ingested::AlreadyIngested { .. }));
    assert_eq!(writer.head().cut(), head, "a redelivery appends no record");

    let overlapping = IngestBatch {
        bound_at, rows: vec![doc(1, 2, "replayed", "b again"), doc(2, 3, "text", "c")], end: at(0, 3),
    };
    assert!(matches!(writer.ingest(overlapping).await.unwrap(), Ingested::Committed { .. }));
    assert_eq!(visible_docs(&writer).await, 3);
    assert_eq!(present_at(&writer, writer.head().cut(), "replayed").await, 0, "the row below the cursor was not ingested again");
}

#[tokio::test]
async fn a_batch_is_refused_without_a_running_source_or_under_a_replaced_binding() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut unbound = cell.writer(DATABASE, 1).await;
    let batch = IngestBatch { bound_at: 1, rows: vec![doc(0, 1, "text", "a")], end: at(0, 1) };
    assert_eq!(unbound.ingest(batch).await.unwrap_err().code, "rtdb/source-not-running");

    let (_cell, mut writer, bound_at) = bound().await;
    let stale = IngestBatch { bound_at: bound_at + 1, rows: vec![doc(0, 1, "text", "a")], end: at(0, 1) };
    assert_eq!(writer.ingest(stale).await.unwrap_err().code, "rtdb/source-rebound");
    assert_eq!(visible_docs(&writer).await, 0);
}

#[tokio::test]
async fn a_source_bound_for_another_database_is_refused() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipt = writer.bind_source(b"bind", binding([9; 16]), None).await;
    let refused = match receipt {
        Ok(Receipt { outcome: Outcome::Refused { error }, .. }) => error,
        Err(error) => error,
        Ok(receipt) => panic!("bound a foreign source: {receipt:?}"),
    };
    assert_eq!(refused.code, "rtdb/source-not-owner");
    assert!(writer.source_start().is_none());
}

#[tokio::test]
async fn the_cursor_survives_a_reopen_so_the_successor_resumes_where_the_writer_stopped() {
    let (cell, mut writer, bound_at) = bound().await;
    writer.ingest(IngestBatch { bound_at, rows: vec![doc(0, 1, "text", "a")], end: at(0, 1) }).await.unwrap();
    writer.park().await.unwrap();
    drop(writer);
    let successor = cell.writer(DATABASE, 2).await;
    let (_, start) = successor.source_start().expect("the successor runs the source");
    assert_eq!((start.bound_at, start.cursor), (bound_at, Some(at(0, 1))));
}

#[tokio::test]
async fn a_database_running_a_source_owes_a_source_poll_while_parked() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let unbound = cell.writer(DATABASE, 1).await;
    assert!(!unbound.due(false).await.unwrap().iter().any(|due| due.kind == DueKind::Source));
    drop(unbound);

    let (_cell, writer, _) = bound().await;
    let due = writer.due(false).await.unwrap();
    assert!(due.iter().any(|due| due.kind == DueKind::Source), "the parked database polls upstream");
    assert!(!due.iter().any(|due| due.kind == DueKind::Sweep), "a source owes no erasure sweep");
}

/// `DATABASE` bound and fed `rows` through `end`, then erased by `erase`, then forked into `CHILD`, whose source is bound
/// to the same upstream at `cursor`. Returns the cell, the child and its binding's position.
async fn replaying_child(rows: Vec<IngestRow>, end: SourceCursor, erase: impl AsyncFnOnce(&mut MultiDatabase), cursor: Option<SourceCursor>)
    -> (Cell, MultiDatabase, u64)
{
    let (cell, mut parent, bound_at) = bound().await;
    parent.ingest(IngestBatch { bound_at, rows, end }).await.unwrap();
    erase(&mut parent).await;
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::LineageDbId(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    let receipt = child.bind_source(b"child", binding(child.database_id()), cursor).await.unwrap();
    assert_eq!(receipt.outcome, Outcome::Then);
    let bound_at = child.source_start().expect("the child runs its own binding").1.bound_at;
    (cell, child, bound_at)
}

#[tokio::test]
async fn a_replay_from_upstreams_start_drops_a_key_erased_row_and_keeps_every_other() {
    let rows = vec![doc(0, 1, "text", "a"), doc(1, 2, "text", "b")];
    let erase_one = async |parent: &mut MultiDatabase| { parent.transact(&erase(9, 1)).await.unwrap(); };
    let (_cell, mut child, bound_at) = replaying_child(rows, at(0, 2), erase_one, None).await;
    assert_eq!(visible_docs(&child).await, 1);

    let replay = vec![doc(0, 1, "text", "a"), doc(1, 2, "text", "b"), doc(2, 3, "text", "c")];
    child.ingest(IngestBatch { bound_at, rows: replay, end: at(0, 3) }).await.unwrap();
    assert_eq!(visible_docs(&child).await, 2, "the erased row stays erased, the kept row and the new one read");
}

#[tokio::test]
async fn a_rebind_at_an_explicit_cursor_below_an_erase_still_drops_what_the_erase_removed() {
    let rows = vec![doc(0, 1, "text", "a"), doc(1, 2, "text", "b"), doc(2, 3, "text", "c")];
    let erase_two = async |parent: &mut MultiDatabase| { parent.transact(&erase(9, 2)).await.unwrap(); };
    let (_cell, mut child, bound_at) = replaying_child(rows, at(0, 3), erase_two, Some(at(0, 1))).await;

    let replay = vec![doc(1, 2, "text", "b"), doc(2, 3, "text", "c"), doc(3, 4, "text", "d")];
    child.ingest(IngestBatch { bound_at, rows: replay, end: at(0, 4) }).await.unwrap();
    assert_eq!(visible_docs(&child).await, 3, "rows 1, 3 and 4 read; the explicit cursor does not bypass the erase");
}

#[tokio::test]
async fn a_replay_below_a_predicate_erase_drops_the_rows_it_matched_and_keeps_those_that_arrived_after() {
    use crate::EraseReach::IssuerAndDescendants;
    let string = |id: &str| EntityId::String(id.into());
    let rows = vec![doc_of(0, string("sa"), "text", "a"), doc_of(1, string("sb"), "text", "b"), doc_of(2, string("x"), "text", "x")];
    let erase_s = async |parent: &mut MultiDatabase| {
        parent.transact(&erasable(8)).await.unwrap();
        let predicate = crate::EraseRows {
            selector: crate::EraseSelector::Predicate(rtdb_types::ErasePredicate::over_keys([(b"s".to_vec(), Some(b"t".to_vec()))]).unwrap()),
            ..adapter_erase(9, IssuerAndDescendants)
        };
        parent.erase_rows(predicate).await.unwrap();
    };
    let (_cell, mut child, bound_at) = replaying_child(rows, at(0, 3), erase_s, None).await;
    assert_eq!(visible_docs(&child).await, 1);

    let replay = vec![
        doc_of(0, string("sa"), "text", "a"), doc_of(1, string("sb"), "text", "b"), doc_of(2, string("x"), "text", "x"),
        doc_of(3, string("sc"), "text", "after"),
    ];
    child.ingest(IngestBatch { bound_at, rows: replay, end: at(0, 4) }).await.unwrap();
    assert_eq!(visible_docs(&child).await, 2, "x and the row that arrived after the erase read; sa and sb stay erased");
}
