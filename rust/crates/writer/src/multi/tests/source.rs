//! An external source ingested by the database's writer: each batch's rows and cursor commit in one record.

use rtdb_types::source::CredentialRef;
use rtdb_fold::meta::{PgPosition, SourceBinding, SourceCursor, SourcePosition};
use rtdb_tx::transact::Outcome;

use super::*;
use rtdb_tx::external_source::{IngestBatch, IngestRow, Ingested, SourceStart, SourceWrite};

fn binding(owner: [u8; 16]) -> SourceBinding {
    SourceBinding {
        owner, kind: "xtdb.kafka.proto.KafkaSourceConfig".into(), settings: vec![1],
        credential: CredentialRef::new("lineage/source/1").unwrap(), rewound: false, bound_at: 0, snapshot_until: None,
    }
}

fn at(partition: i32, next: i64) -> SourceCursor { SourceCursor::Partitions([(partition, next)].into()) }

/// A `docs` row `id` at partition 0's `offset`, with `text` under `column`.
fn doc(offset: i64, id: i64, column: &str, text: &str) -> IngestRow { doc_of(offset, EntityId::Integer(id), column, text) }

fn doc_of(offset: i64, id: EntityId, column: &str, text: &str) -> IngestRow {
    doc_at(SourcePosition::Offset { partition: 0, offset }, id, column, text)
}

fn snapshot(lsn: u64, batch_seq: u64) -> SourcePosition { SourcePosition::Pg(PgPosition::Snapshot { lsn, batch_seq }) }

fn stream(lsn: u64) -> SourcePosition { SourcePosition::Pg(PgPosition::Stream { lsn }) }

fn doc_at(position: SourcePosition, id: EntityId, column: &str, text: &str) -> IngestRow {
    IngestRow {
        position,
        write: SourceWrite::Put {
            table: table(), id, doc: StructFields::from([(column.into(), Value::Utf8(text.into()))]),
            valid_from: Timestamp(0), valid_to: None,
        },
    }
}

/// A writer of `DATABASE` with its source bound from upstream's start; returns it with the binding's record position.
async fn bound() -> (Cell, MultiDatabase, u64) {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let binding = binding(writer.database_id());
    let receipt = writer.source_ingest().bind_source(b"bind", binding, None).await.unwrap();
    assert_eq!(receipt.outcome, Outcome::Then);
    let bound_at = SourceStart::running(&writer.head().meta).expect("the bound source runs").1.bound_at;
    (cell, writer, bound_at)
}

#[tokio::test]
async fn an_ingested_batch_commits_its_rows_and_its_cursor_in_one_record() {
    let (_cell, mut writer, bound_at) = bound().await;
    let batch = IngestBatch { bound_at, rows: vec![doc(0, 1, "text", "a"), doc(1, 2, "text", "b")], end: at(0, 2) };
    let Ingested::Committed { receipt, cursor } = writer.source_ingest().ingest(batch).await.unwrap() else { panic!("the batch is new") };
    assert_eq!(cursor, at(0, 2));
    assert_eq!(writer.head().cut().basis, receipt.basis, "the rows and the cursor are the one record");
    assert_eq!(writer.head().meta.source().cursor(), Some(&at(0, 2)));
    assert_eq!(visible_docs(&writer).await, 2);
}

#[tokio::test]
async fn a_redelivered_batch_appends_nothing_and_an_overlapping_one_takes_only_its_rows_above_the_cursor() {
    let (_cell, mut writer, bound_at) = bound().await;
    let first = IngestBatch { bound_at, rows: vec![doc(0, 1, "text", "a"), doc(1, 2, "text", "b")], end: at(0, 2) };
    writer.source_ingest().ingest(first.clone()).await.unwrap();
    let head = writer.head().cut();
    assert!(matches!(writer.source_ingest().ingest(first).await.unwrap(), Ingested::AlreadyIngested { .. }));
    assert_eq!(writer.head().cut(), head, "a redelivery appends no record");

    let overlapping = IngestBatch {
        bound_at, rows: vec![doc(1, 2, "replayed", "b again"), doc(2, 3, "text", "c")], end: at(0, 3),
    };
    assert!(matches!(writer.source_ingest().ingest(overlapping).await.unwrap(), Ingested::Committed { .. }));
    assert_eq!(visible_docs(&writer).await, 3);
    assert_eq!(present_at(&writer, writer.head().cut(), "replayed").await, 0, "the row below the cursor was not ingested again");
}

#[tokio::test]
async fn a_batch_is_refused_without_a_running_source_or_under_a_replaced_binding() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut unbound = cell.writer(DATABASE, 1).await;
    let batch = IngestBatch { bound_at: 1, rows: vec![doc(0, 1, "text", "a")], end: at(0, 1) };
    assert_eq!(unbound.source_ingest().ingest(batch).await.unwrap_err().code, "rtdb/source-not-running");

    let (_cell, mut writer, bound_at) = bound().await;
    let stale = IngestBatch { bound_at: bound_at + 1, rows: vec![doc(0, 1, "text", "a")], end: at(0, 1) };
    assert_eq!(writer.source_ingest().ingest(stale).await.unwrap_err().code, "rtdb/source-rebound");
    assert_eq!(visible_docs(&writer).await, 0);
}

#[tokio::test]
async fn a_source_bound_for_another_database_is_refused() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipt = writer.source_ingest().bind_source(b"bind", binding([9; 16]), None).await;
    let refused = match receipt {
        Ok(Receipt { outcome: Outcome::Refused { error }, .. }) => error,
        Err(error) => error,
        Ok(receipt) => panic!("bound a foreign source: {receipt:?}"),
    };
    assert_eq!(refused.code, "rtdb/source-not-owner");
    assert!(SourceStart::running(&writer.head().meta).is_none());
}

#[tokio::test]
async fn the_cursor_survives_a_reopen_so_the_successor_resumes_where_the_writer_stopped() {
    let (cell, mut writer, bound_at) = bound().await;
    writer.source_ingest().ingest(IngestBatch { bound_at, rows: vec![doc(0, 1, "text", "a")], end: at(0, 1) }).await.unwrap();
    writer.flush_writer().park().await.unwrap();
    drop(writer);
    let successor = cell.writer(DATABASE, 2).await;
    let (_, start) = SourceStart::running(&successor.head().meta).expect("the successor runs the source");
    assert_eq!((start.bound_at, start.cursor), (bound_at, Some(at(0, 1))));
}

#[tokio::test]
async fn a_database_running_a_source_owes_a_source_poll_while_parked() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let unbound = cell.writer(DATABASE, 1).await;
    assert!(!unbound.erasure().owing(false).await.unwrap().runs_source);
    drop(unbound);

    let (_cell, writer, _) = bound().await;
    let owing = writer.erasure().owing(false).await.unwrap();
    assert!(owing.runs_source, "the parked database polls upstream");
    assert!(owing.obligations.obligations.is_empty(), "a source owes no erasure sweep");
}

/// `DATABASE` bound and fed `rows` through `end`, then erased by `erase`, then forked into `CHILD`, whose source is bound
/// to the same upstream at `cursor`. Returns the cell, the child and its binding's position.
async fn replaying_child(rows: Vec<IngestRow>, end: SourceCursor, erase: impl AsyncFnOnce(&mut MultiDatabase), cursor: Option<SourceCursor>)
    -> (Cell, MultiDatabase, u64)
{
    replaying_child_until(rows, end, erase, cursor, None).await
}

/// [`replaying_child`], with the child's binding in snapshot phase below `snapshot_until`.
async fn replaying_child_until(
    rows: Vec<IngestRow>, end: SourceCursor, erase: impl AsyncFnOnce(&mut MultiDatabase), cursor: Option<SourceCursor>,
    snapshot_until: Option<SourceCursor>,
) -> (Cell, MultiDatabase, u64) {
    let (cell, mut parent, bound_at) = bound().await;
    parent.source_ingest().ingest(IngestBatch { bound_at, rows, end }).await.unwrap();
    erase(&mut parent).await;
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    parent.forks().fork(rtdb_types::lineage::LineageDbId(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    let binding = SourceBinding { snapshot_until, ..binding(child.database_id()) };
    let receipt = child.source_ingest().bind_source(b"child", binding, cursor).await.unwrap();
    assert_eq!(receipt.outcome, Outcome::Then);
    let bound_at = SourceStart::running(&child.head().meta).expect("the child runs its own binding").1.bound_at;
    (cell, child, bound_at)
}

#[tokio::test]
async fn a_replay_from_upstreams_start_drops_a_key_erased_row_and_keeps_every_other() {
    let rows = vec![doc(0, 1, "text", "a"), doc(1, 2, "text", "b")];
    let erase_one = async |parent: &mut MultiDatabase| { parent.writes().transact(&erase(9, 1)).await.unwrap(); };
    let (_cell, mut child, bound_at) = replaying_child(rows, at(0, 2), erase_one, None).await;
    assert_eq!(visible_docs(&child).await, 1);

    let replay = vec![doc(0, 1, "text", "a"), doc(1, 2, "text", "b"), doc(2, 3, "text", "c")];
    child.source_ingest().ingest(IngestBatch { bound_at, rows: replay, end: at(0, 3) }).await.unwrap();
    assert_eq!(visible_docs(&child).await, 2, "the erased row stays erased, the kept row and the new one read");
}

#[tokio::test]
async fn a_rebind_at_an_explicit_cursor_below_an_erase_still_drops_what_the_erase_removed() {
    let rows = vec![doc(0, 1, "text", "a"), doc(1, 2, "text", "b"), doc(2, 3, "text", "c")];
    let erase_two = async |parent: &mut MultiDatabase| { parent.writes().transact(&erase(9, 2)).await.unwrap(); };
    let (_cell, mut child, bound_at) = replaying_child(rows, at(0, 3), erase_two, Some(at(0, 1))).await;

    let replay = vec![doc(1, 2, "text", "b"), doc(2, 3, "text", "c"), doc(3, 4, "text", "d")];
    child.source_ingest().ingest(IngestBatch { bound_at, rows: replay, end: at(0, 4) }).await.unwrap();
    assert_eq!(visible_docs(&child).await, 3, "rows 1, 3 and 4 read; the explicit cursor does not bypass the erase");
}

#[tokio::test]
async fn a_replay_below_a_predicate_erase_drops_the_rows_it_matched_and_keeps_those_that_arrived_after() {
    use rtdb_types::adapter_erase::EraseReach::IssuerAndDescendants;
    let string = |id: &str| EntityId::String(id.into());
    let rows = vec![doc_of(0, string("sa"), "text", "a"), doc_of(1, string("sb"), "text", "b"), doc_of(2, string("x"), "text", "x")];
    let erase_s = async |parent: &mut MultiDatabase| {
        parent.writes().transact(&erasable(8)).await.unwrap();
        let predicate = rtdb_types::adapter_erase::EraseRows {
            selector: rtdb_types::adapter_erase::EraseSelector::Predicate(rtdb_types::ErasePredicate::over_keys([(b"s".to_vec(), Some(b"t".to_vec()))]).unwrap()),
            ..adapter_erase(9, IssuerAndDescendants)
        };
        crate::erasure_test::adapter_erase::erase_rows(parent, predicate).await.unwrap();
    };
    let (_cell, mut child, bound_at) = replaying_child(rows, at(0, 3), erase_s, None).await;
    assert_eq!(visible_docs(&child).await, 1);

    let replay = vec![
        doc_of(0, string("sa"), "text", "a"), doc_of(1, string("sb"), "text", "b"), doc_of(2, string("x"), "text", "x"),
        doc_of(3, string("sc"), "text", "after"),
    ];
    child.source_ingest().ingest(IngestBatch { bound_at, rows: replay, end: at(0, 4) }).await.unwrap();
    assert_eq!(visible_docs(&child).await, 2, "x and the row that arrived after the erase read; sa and sb stay erased");
}

fn pg_rows(position: SourcePosition, ids: &[i64], column: &str) -> Vec<IngestRow> {
    ids.iter().map(|id| doc_at(position, EntityId::Integer(*id), column, "v")).collect()
}

fn pg_at(position: PgPosition) -> SourceCursor { SourceCursor::Pg(position) }

/// `DATABASE` streamed rows 1 and 2 and erased row 1, then forked into `CHILD`, bound afresh from upstream's start.
async fn erased_then_rebound() -> (Cell, MultiDatabase, u64) {
    let rows = vec![doc_at(stream(10), EntityId::Integer(1), "text", "a"), doc_at(stream(11), EntityId::Integer(2), "text", "b")];
    let erase_one = async |parent: &mut MultiDatabase| { parent.writes().transact(&erase(9, 1)).await.unwrap(); };
    replaying_child(rows, pg_at(PgPosition::Stream { lsn: 12 }), erase_one, None).await
}

/// Unbinds `writer`'s source under `key`, then binds it again from upstream's start, its snapshot below `snapshot_until`;
/// returns the new binding's position.
async fn unbound_then_rebound(writer: &mut MultiDatabase, key: &[u8], snapshot_until: Option<SourceCursor>) -> u64 {
    assert_eq!(writer.source_ingest().unbind_source(&[key, b"/unbind"].concat()).await.unwrap().outcome, Outcome::Then);
    let binding = SourceBinding { snapshot_until, ..binding(writer.database_id()) };
    let receipt = writer.source_ingest().bind_source(&[key, b"/bind"].concat(), binding, None).await.unwrap();
    assert_eq!(receipt.outcome, Outcome::Then);
    let (_, start) = SourceStart::running(&writer.head().meta).expect("the rebound source runs");
    assert_eq!(start.cursor, None, "the rebinding reads from upstream's start");
    start.bound_at
}

#[tokio::test]
async fn a_fresh_snapshot_after_an_erase_reads_the_erased_row_as_absent() {
    let (_cell, mut child, bound_at) = erased_then_rebound().await;
    let rows = pg_rows(snapshot(20, 0), &[1, 2], "snapshot");
    child.source_ingest().ingest(IngestBatch { bound_at, rows, end: pg_at(PgPosition::Snapshot { lsn: 20, batch_seq: 1 }) }).await.unwrap();
    assert_eq!(present_at(&child, child.head().cut(), "snapshot").await, 1,
        "the snapshot past the erase's cursor still drops the row the erase removed");

    let bound_at = unbound_then_rebound(&mut child, b"again", None).await;
    let rows = pg_rows(snapshot(50, 0), &[1, 2], "again");
    child.source_ingest().ingest(IngestBatch { bound_at, rows, end: pg_at(PgPosition::Snapshot { lsn: 50, batch_seq: 1 }) }).await.unwrap();
    assert_eq!(present_at(&child, child.head().cut(), "again").await, 1,
        "after an unbind and a rebind the fresh snapshot still drops the erased row");
}

#[tokio::test]
async fn a_new_upstream_insert_of_an_erased_id_in_the_stream_reads_as_present() {
    let (_cell, mut child, bound_at) = erased_then_rebound().await;
    let rows = pg_rows(stream(30), &[1], "reinserted");
    child.source_ingest().ingest(IngestBatch { bound_at, rows, end: pg_at(PgPosition::Stream { lsn: 31 }) }).await.unwrap();
    assert_eq!(present_at(&child, child.head().cut(), "reinserted").await, 1);

    let bound_at = unbound_then_rebound(&mut child, b"again", None).await;
    let rows = pg_rows(snapshot(50, 0), &[1, 2], "again");
    child.source_ingest().ingest(IngestBatch { bound_at, rows, end: pg_at(PgPosition::Snapshot { lsn: 50, batch_seq: 1 }) }).await.unwrap();
    assert_eq!(present_at(&child, child.head().cut(), "again").await, 2,
        "the stream re-insert outlives the unbind, so the rebinding's snapshot keeps row 1");
}

#[tokio::test]
async fn a_fresh_snapshot_after_a_stream_reinsert_of_an_erased_id_reads_it_as_present() {
    const GRANDCHILD: Uuid = Uuid::from_u128(0x923456789abcdef0123456789abcdef0);
    let (cell, mut child, bound_at) = erased_then_rebound().await;
    let rows = pg_rows(stream(30), &[1], "reinserted");
    child.source_ingest().ingest(IngestBatch { bound_at, rows, end: pg_at(PgPosition::Stream { lsn: 31 }) }).await.unwrap();

    let (at, root) = child.forks().retained_root(None).await.unwrap();
    child.forks().fork(rtdb_types::lineage::LineageDbId(GRANDCHILD), at).await.unwrap();
    cell.child_for(GRANDCHILD, CHILD, at, root).await;
    let mut grandchild = cell.writer(GRANDCHILD, 1).await;
    let binding = binding(grandchild.database_id());
    grandchild.source_ingest().bind_source(b"grandchild", binding, None).await.unwrap();
    let bound_at = SourceStart::running(&grandchild.head().meta).expect("the grandchild runs its own binding").1.bound_at;
    let rows = pg_rows(snapshot(40, 0), &[1, 2], "snapshot");
    grandchild.source_ingest().ingest(IngestBatch { bound_at, rows, end: pg_at(PgPosition::Snapshot { lsn: 40, batch_seq: 1 }) }).await.unwrap();
    assert_eq!(present_at(&grandchild, grandchild.head().cut(), "snapshot").await, 2,
        "the stream re-insert lifted the erase, so the fresh snapshot keeps row 1");

    let bound_at = unbound_then_rebound(&mut grandchild, b"again", None).await;
    let rows = pg_rows(snapshot(60, 0), &[1, 2], "again");
    grandchild.source_ingest().ingest(IngestBatch { bound_at, rows, end: pg_at(PgPosition::Snapshot { lsn: 60, batch_seq: 1 }) }).await.unwrap();
    assert_eq!(present_at(&grandchild, grandchild.head().cut(), "again").await, 2,
        "a rebinding's snapshot keeps row 1 as well");
}

#[tokio::test]
async fn a_partitioned_log_reset_to_earliest_after_an_erase_reads_the_erased_row_as_absent_until_past_the_binds_high_water_mark() {
    let rows = vec![doc(0, 1, "text", "a"), doc(1, 2, "text", "b")];
    let erase_one = async |parent: &mut MultiDatabase| { parent.writes().transact(&erase(9, 1)).await.unwrap(); };
    let (_cell, mut child, bound_at) = replaying_child_until(rows, at(0, 2), erase_one, None, Some(at(0, 3))).await;

    let below = vec![doc(0, 1, "replayed", "a"), doc(1, 2, "replayed", "b"), doc(2, 1, "replayed", "a again")];
    child.source_ingest().ingest(IngestBatch { bound_at, rows: below, end: at(0, 3) }).await.unwrap();
    assert_eq!(present_at(&child, child.head().cut(), "replayed").await, 1,
        "below the high-water mark the log replays a snapshot, so row 1 stays erased even above the erase's cursor");

    let bound_at = unbound_then_rebound(&mut child, b"again", Some(at(0, 3))).await;
    let again = vec![doc(0, 1, "again", "a"), doc(1, 2, "again", "b"), doc(2, 1, "again", "a again")];
    child.source_ingest().ingest(IngestBatch { bound_at, rows: again, end: at(0, 3) }).await.unwrap();
    assert_eq!(present_at(&child, child.head().cut(), "again").await, 1,
        "the rebinding reads its own snapshot below its high-water mark, so row 1 stays erased");

    child.source_ingest().ingest(IngestBatch { bound_at, rows: vec![doc(3, 1, "past", "new")], end: at(0, 4) }).await.unwrap();
    assert_eq!(present_at(&child, child.head().cut(), "past").await, 1, "past the high-water mark row 1 is a new upstream write");
}

#[tokio::test]
async fn a_restarted_snapshot_reads_under_a_new_binding_and_a_batch_of_the_lost_one_is_refused() {
    let (_cell, mut writer, bound_at) = bound().await;
    let lost = pg_rows(snapshot(20, 0), &[1], "lost");
    writer.source_ingest().ingest(IngestBatch { bound_at, rows: lost, end: pg_at(PgPosition::Snapshot { lsn: 20, batch_seq: 1 }) }).await.unwrap();

    let start = writer.source_ingest().restart_source(bound_at, None).await.unwrap();
    assert!(start.bound_at > bound_at);
    assert_eq!(start.cursor, None, "the new binding reads from upstream's start");
    let stale = pg_rows(snapshot(20, 1), &[2], "lost");
    let stale = IngestBatch { bound_at, rows: stale, end: pg_at(PgPosition::Snapshot { lsn: 20, batch_seq: 2 }) };
    assert_eq!(writer.source_ingest().ingest(stale).await.unwrap_err().code, "rtdb/source-rebound");

    let fresh = pg_rows(snapshot(30, 0), &[1, 2], "fresh");
    writer.source_ingest().ingest(IngestBatch { bound_at: start.bound_at, rows: fresh, end: pg_at(PgPosition::Snapshot { lsn: 30, batch_seq: 1 }) }).await.unwrap();
    assert_eq!(present_at(&writer, writer.head().cut(), "fresh").await, 2);
}

#[tokio::test]
async fn an_unbound_source_takes_no_batch_and_a_retried_unbind_answers_from_its_receipt() {
    let (_cell, mut writer, bound_at) = bound().await;
    let first = writer.source_ingest().unbind_source(b"unbind").await.unwrap();
    assert_eq!(first.outcome, Outcome::Then);
    assert!(SourceStart::running(&writer.head().meta).is_none());
    assert_eq!(writer.source_ingest().unbind_source(b"unbind").await.unwrap().basis, first.basis);
    let batch = IngestBatch { bound_at, rows: vec![doc(0, 1, "text", "a")], end: at(0, 1) };
    assert_eq!(writer.source_ingest().ingest(batch).await.unwrap_err().code, "rtdb/source-not-running");
}
