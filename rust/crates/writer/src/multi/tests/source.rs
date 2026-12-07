//! An external source ingested by the database's writer: each batch's rows, quarantine records,
//! optional `FrontierFixed`, and cursor commit atomically in one record via `Request::Source`.

use rtdb_fold_persisted::meta::FoldMetaView;
use rtdb_source_state::{
    Cursor, Evidence, EvidenceDetail, Frontier, FrontierFixed, HaltedReason, Lane, LaneCursor,
    Mark, PgSite, Position, RefusalCode, SourceKindId,
};
use rtdb_tx::ingest::{IngestBatch, IngestRow, Ingested, QuarantineRow, SourceStart, SourceWrite};
use rtdb_tx::transaction_api::settlement::Outcome;

use super::*;

crate::multi::test_support::cases::replay_source_fixture!();

/// A `docs` row `id` at partition 0's `offset`, with `text` under `column`.
fn doc(offset: i64, id: i64, column: &str, text: &str) -> IngestRow {
    doc_of(offset, EntityId::Integer(id), column, text)
}

fn pg_snapshot_pos(lsn: u64, batch_seq: u64) -> Position {
    Position::new(pg_upstream(), Lane::Single, Mark::snapshot(lsn, batch_seq))
}

fn pg_stream_pos(lsn: u64) -> Position {
    Position::new(pg_upstream(), Lane::Single, Mark::stream(lsn))
}

fn pg_cursor(mark: Mark) -> Cursor {
    Cursor::single(pg_upstream(), LaneCursor::Through(mark))
}

fn pg_ff(lsn: u64) -> Option<FrontierFixed> {
    Some(FrontierFixed::new(pg_upstream(), Frontier::postgres(pg_upstream(), lsn).unwrap()).unwrap())
}

#[tokio::test]
async fn an_ingested_batch_commits_its_rows_and_its_cursor_in_one_record() {
    use rtdb_reclaim::collection::placed::SourceCut;

    let (cell, mut writer, bound_at) = bound().await;
    let batch = IngestBatch {
        bound_at,
        frontier_fixed: kafka_ff(None),
        rows: vec![doc(0, 1, "text", "a"), doc(1, 2, "text", "b")],
        quarantine: Vec::new(),
        end: at(0, 1),
    };
    let Ingested::Committed { receipt, through } = writer.source_ingest().ingest(batch).await.unwrap() else {
        panic!("the batch is new");
    };
    assert_eq!(through.cursor(), &at(0, 1));
    assert_eq!(writer.head().cut().basis, receipt.basis, "the rows and the cursor are the one record");
    assert_eq!(writer.head().meta.source_cursor(), Some(&at(0, 1)));
    assert_eq!(visible_docs(&writer).await, 2);
    let history = cell.storage.placed_reclaim(DATABASE).unwrap().history().await.unwrap().unwrap();
    assert_eq!(history.source_at(bound_at), None);
    assert_eq!(
        history.source_at(receipt.basis.position()),
        Some(&SourceCut::External {
            binding: bound_at,
            read_through: through.cursor().clone(),
        })
    );
}

#[tokio::test]
async fn row_bearing_batch_is_refused_while_frontier_is_unfixed() {
    let (_cell, mut writer, bound_at) = bound().await;
    let batch = IngestBatch {
        bound_at,
        frontier_fixed: None,
        rows: vec![doc(0, 1, "text", "a")],
        quarantine: Vec::new(),
        end: at(0, 0),
    };
    assert_eq!(writer.source_ingest().ingest(batch).await.unwrap_err().code, "rtdb/source-frontier");
    assert_eq!(visible_docs(&writer).await, 0);
}

#[tokio::test]
async fn quarantine_rows_write_atomically_with_cursor_advance() {
    let (_cell, mut writer, bound_at) = bound().await;
    let batch = IngestBatch {
        bound_at,
        frontier_fixed: kafka_ff(None),
        rows: vec![doc(0, 1, "text", "a")],
        quarantine: vec![QuarantineRow {
            upstream: kafka_upstream(),
            lane: Lane::Partition(0),
            mark: Mark::kafka_offset(1).unwrap(),
            refusal_code: RefusalCode::InvalidUtf8,
            field_path: vec!["payload".into()],
            target_table: Some(table()),
            upstream_type: Some("string".into()),
        }],
        end: at(0, 1),
    };
    let Ingested::Committed { through, .. } = writer.source_ingest().ingest(batch).await.unwrap() else {
        panic!("expected committed batch");
    };
    assert_eq!(through.cursor(), &at(0, 1));
    assert_eq!(visible_docs(&writer).await, 1);
}

#[tokio::test]
async fn a_redelivered_batch_appends_nothing_and_an_overlapping_one_takes_only_its_rows_above_the_cursor() {
    let (_cell, mut writer, bound_at) = bound().await;
    let first = IngestBatch {
        bound_at,
        frontier_fixed: kafka_ff(None),
        rows: vec![doc(0, 1, "text", "a"), doc(1, 2, "text", "b")],
        quarantine: Vec::new(),
        end: at(0, 1),
    };
    writer.source_ingest().ingest(first.clone()).await.unwrap();
    let head = writer.head().cut();
    assert!(matches!(
        writer.source_ingest().ingest(first).await.unwrap(),
        Ingested::AlreadyIngested { .. }
    ));
    assert_eq!(writer.head().cut(), head, "a redelivery appends no record");

    let overlapping = IngestBatch {
        bound_at,
        frontier_fixed: None,
        rows: vec![doc(1, 2, "replayed", "b again"), doc(2, 3, "text", "c")],
        quarantine: Vec::new(),
        end: at(0, 2),
    };
    assert!(matches!(
        writer.source_ingest().ingest(overlapping).await.unwrap(),
        Ingested::Committed { .. }
    ));
    assert_eq!(visible_docs(&writer).await, 3);
    assert_eq!(
        present_at(&writer, writer.head().cut(), "replayed").await,
        0,
        "the row at or below the inclusive cursor was not ingested again"
    );
}

#[tokio::test]
async fn a_source_retry_is_checked_before_the_replaced_binding() {
    let (_cell, mut writer, bound_at) = bound().await;
    let batch = IngestBatch {
        bound_at,
        frontier_fixed: kafka_ff(None),
        rows: vec![doc(0, 1, "text", "a")],
        quarantine: Vec::new(),
        end: at(0, 0),
    };
    writer.source_ingest().ingest(batch.clone()).await.unwrap();
    let replacement = binding(writer.database_id());
    writer.source_ingest().bind_source(b"replacement", replacement).await.unwrap();
    let head = writer.head().cut();
    assert!(matches!(
        writer.source_ingest().ingest(batch.clone()).await.unwrap(),
        Ingested::AlreadyIngested { through } if through.cursor() == &batch.end
    ));
    let different = IngestBatch {
        rows: vec![doc(0, 1, "text", "different")],
        ..batch
    };
    let error = writer.source_ingest().ingest(different).await.unwrap_err();
    assert_eq!(error.code, "rtdb/idempotency-key");
    assert_eq!(writer.head().cut(), head);
}

#[tokio::test]
async fn retrying_a_source_restart_returns_the_original_binding() {
    let (_cell, mut writer, bound_at) = bound().await;
    let start = writer.source_ingest().restart_source(bound_at).await.unwrap();
    let head = writer.head().cut();
    let replayed = writer.source_ingest().restart_source(bound_at).await.unwrap();
    assert_eq!(replayed, start);
    assert_eq!(writer.head().cut(), head);
}

#[tokio::test]
async fn halt_rejects_stale_bound_at_and_stops_running_binding() {
    let (_cell, mut writer, bound_at) = bound().await;
    let reason = HaltedReason::Unauthorized(Evidence::pg(
        PgSite::ReplicationStream,
        EvidenceDetail::sqlstate("42501").unwrap(),
    ));
    assert_eq!(
        writer.source_ingest().halt_source(bound_at + 1, reason.clone()).await.unwrap_err().code,
        "rtdb/source-rebound"
    );
    assert!(SourceStart::running(&writer.head().meta).is_some());

    writer.source_ingest().halt_source(bound_at, reason).await.unwrap();
    assert!(SourceStart::running(&writer.head().meta).is_none());
}

#[tokio::test]
async fn a_batch_is_refused_without_a_running_source_or_under_a_replaced_binding() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut unbound = cell.writer(DATABASE, 1).await;
    let batch = IngestBatch {
        bound_at: 1,
        frontier_fixed: kafka_ff(None),
        rows: vec![doc(0, 1, "text", "a")],
        quarantine: Vec::new(),
        end: at(0, 0),
    };
    assert_eq!(unbound.source_ingest().ingest(batch).await.unwrap_err().code, "rtdb/source-not-running");

    let (_cell, mut writer, bound_at) = bound().await;
    let stale = IngestBatch {
        bound_at: bound_at + 1,
        frontier_fixed: kafka_ff(None),
        rows: vec![doc(0, 1, "text", "a")],
        quarantine: Vec::new(),
        end: at(0, 0),
    };
    assert_eq!(writer.source_ingest().ingest(stale).await.unwrap_err().code, "rtdb/source-rebound");
    assert_eq!(visible_docs(&writer).await, 0);
}

#[tokio::test]
async fn a_source_bound_for_another_database_is_refused() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipt = writer.source_ingest().bind_source(b"bind", binding([9; 16])).await;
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
    writer
        .source_ingest()
        .ingest(IngestBatch {
            bound_at,
            frontier_fixed: kafka_ff(None),
            rows: vec![doc(0, 1, "text", "a")],
            quarantine: Vec::new(),
            end: at(0, 0),
        })
        .await
        .unwrap();
    writer.flush_writer().park().await.unwrap();
    drop(writer);
    let successor = cell.writer(DATABASE, 2).await;
    let (_, start) = SourceStart::running(&successor.head().meta).expect("the successor runs the source");
    assert_eq!((start.bound_at, start.cursor), (bound_at, Some(at(0, 0))));
}

#[tokio::test]
async fn a_replay_from_upstreams_start_drops_a_key_erased_row_and_keeps_every_other() {
    let rows = vec![doc(0, 1, "text", "a"), doc(1, 2, "text", "b")];
    let erase_one = async |parent: &mut MultiDatabase| {
        parent.apply_transaction(&erase(9, 1)).await.unwrap();
    };
    let (_cell, mut child, bound_at) = replaying_child(rows, at(0, 1), erase_one, None).await;
    assert_eq!(visible_docs(&child).await, 1);

    let replay = vec![
        doc(0, 1, "text", "a"),
        doc(1, 2, "text", "b"),
        doc(2, 3, "text", "c"),
    ];
    child
        .source_ingest()
        .ingest(IngestBatch {
            bound_at,
            frontier_fixed: kafka_ff(None),
            rows: replay,
            quarantine: Vec::new(),
            end: at(0, 2),
        })
        .await
        .unwrap();
    assert_eq!(
        visible_docs(&child).await,
        2,
        "the erased row stays erased, the kept row and the new one read"
    );
}

#[tokio::test]
async fn a_rebind_at_an_explicit_cursor_below_an_erase_still_drops_what_the_erase_removed() {
    let rows = vec![
        doc(0, 1, "text", "a"),
        doc(1, 2, "text", "b"),
        doc(2, 3, "text", "c"),
    ];
    let erase_two = async |parent: &mut MultiDatabase| {
        parent.apply_transaction(&erase(9, 2)).await.unwrap();
    };
    let (_cell, mut child, bound_at) =
        replaying_child_with_frontier(rows, at(0, 2), erase_two, Some(at(0, 0)), Some(kafka_frontier(None))).await;

    let replay = vec![
        doc(1, 2, "text", "b"),
        doc(2, 3, "text", "c"),
        doc(3, 4, "text", "d"),
    ];
    child
        .source_ingest()
        .ingest(IngestBatch {
            bound_at,
            frontier_fixed: None,
            rows: replay,
            quarantine: Vec::new(),
            end: at(0, 3),
        })
        .await
        .unwrap();
    assert_eq!(
        visible_docs(&child).await,
        3,
        "rows 1, 3 and 4 read; the explicit cursor does not bypass the erase"
    );
}

fn pg_rows(position: Position, ids: &[i64], column: &str) -> Vec<IngestRow> {
    ids.iter()
        .map(|id| doc_at(position.clone(), EntityId::Integer(*id), column, "v"))
        .collect()
}

/// `DATABASE` streamed rows 1 and 2 and erased row 1, then forked into `CHILD`, bound afresh from upstream's start.
async fn erased_then_rebound() -> (Cell, MultiDatabase, u64) {
    let rows = vec![
        doc_at(pg_stream_pos(10), EntityId::Integer(1), "text", "a"),
        doc_at(pg_stream_pos(11), EntityId::Integer(2), "text", "b"),
    ];
    let erase_one = async |parent: &mut MultiDatabase| {
        parent.apply_transaction(&erase(9, 1)).await.unwrap();
    };
    replaying_child(rows, pg_cursor(Mark::stream(11)), erase_one, None).await
}

async fn unbound_then_rebound(writer: &mut MultiDatabase, key: &[u8], kind: SourceKindId) -> u64 {
    assert_eq!(
        writer
            .source_ingest()
            .unbind_source(&[key, b"/unbind"].concat())
            .await
            .unwrap()
            .outcome,
        Outcome::Then
    );
    let req = bind_req(writer.database_id(), kind, None, None, true);
    let receipt = writer
        .source_ingest()
        .bind_source(&[key, b"/bind"].concat(), req)
        .await
        .unwrap();
    assert_eq!(receipt.outcome, Outcome::Then);
    let (_, start) = SourceStart::running(&writer.head().meta).expect("the rebound source runs");
    assert_eq!(start.cursor, None, "the rebinding reads from upstream's start");
    start.bound_at
}

#[tokio::test]
async fn a_fresh_snapshot_after_an_erase_reads_the_erased_row_as_absent() {
    let (_cell, mut child, bound_at) = erased_then_rebound().await;
    let rows = pg_rows(pg_snapshot_pos(20, 0), &[1, 2], "snapshot");
    child
        .source_ingest()
        .ingest(IngestBatch {
            bound_at,
            frontier_fixed: pg_ff(20),
            rows,
            quarantine: Vec::new(),
            end: pg_cursor(Mark::snapshot(20, 0)),
        })
        .await
        .unwrap();
    assert_eq!(
        present_at(&child, child.head().cut(), "snapshot").await,
        1,
        "the snapshot past the erase's cursor still drops the row the erase removed"
    );

    let bound_at = unbound_then_rebound(&mut child, b"again", SourceKindId::Postgres).await;
    let rows = pg_rows(pg_snapshot_pos(50, 0), &[1, 2], "again");
    child
        .source_ingest()
        .ingest(IngestBatch {
            bound_at,
            frontier_fixed: pg_ff(50),
            rows,
            quarantine: Vec::new(),
            end: pg_cursor(Mark::snapshot(50, 0)),
        })
        .await
        .unwrap();
    assert_eq!(
        present_at(&child, child.head().cut(), "again").await,
        1,
        "after an unbind and a rebind the fresh snapshot still drops the erased row"
    );
}

#[tokio::test]
async fn a_new_upstream_insert_of_an_erased_id_in_the_stream_reads_as_present() {
    let (_cell, mut child, bound_at) = erased_then_rebound().await;
    let rows = pg_rows(pg_stream_pos(30), &[1], "reinserted");
    child
        .source_ingest()
        .ingest(IngestBatch {
            bound_at,
            frontier_fixed: pg_ff(20),
            rows,
            quarantine: Vec::new(),
            end: pg_cursor(Mark::stream(30)),
        })
        .await
        .unwrap();
    assert_eq!(present_at(&child, child.head().cut(), "reinserted").await, 1);

    let bound_at = unbound_then_rebound(&mut child, b"again", SourceKindId::Postgres).await;
    let rows = pg_rows(pg_snapshot_pos(50, 0), &[1, 2], "again");
    child
        .source_ingest()
        .ingest(IngestBatch {
            bound_at,
            frontier_fixed: pg_ff(50),
            rows,
            quarantine: Vec::new(),
            end: pg_cursor(Mark::snapshot(50, 0)),
        })
        .await
        .unwrap();
    assert_eq!(
        present_at(&child, child.head().cut(), "again").await,
        2,
        "the stream re-insert outlives the unbind, so the rebinding's snapshot keeps row 1"
    );
}

#[tokio::test]
async fn a_partitioned_log_reset_to_earliest_after_an_erase_reads_the_erased_row_as_absent_until_past_the_frontier() {
    let rows = vec![doc(0, 1, "text", "a"), doc(1, 2, "text", "b")];
    let erase_one = async |parent: &mut MultiDatabase| {
        parent.apply_transaction(&erase(9, 1)).await.unwrap();
    };
    let (_cell, mut child, bound_at) = replaying_child(rows, at(0, 1), erase_one, None).await;

    let below = vec![
        doc(0, 1, "replayed", "a"),
        doc(1, 2, "replayed", "b"),
        doc(2, 1, "replayed", "a again"),
    ];
    child
        .source_ingest()
        .ingest(IngestBatch {
            bound_at,
            frontier_fixed: kafka_ff(Some(3)),
            rows: below,
            quarantine: Vec::new(),
            end: at(0, 2),
        })
        .await
        .unwrap();
    assert_eq!(
        present_at(&child, child.head().cut(), "replayed").await,
        1,
        "at or below the frontier the log replays a snapshot, so row 1 stays erased even above the erase's cursor"
    );

    child
        .source_ingest()
        .ingest(IngestBatch {
            bound_at,
            frontier_fixed: None,
            rows: vec![doc(3, 1, "past", "new")],
            quarantine: Vec::new(),
            end: at(0, 3),
        })
        .await
        .unwrap();
    assert_eq!(
        present_at(&child, child.head().cut(), "past").await,
        1,
        "past the frontier row 1 is a new upstream write"
    );
}

#[tokio::test]
async fn a_restarted_snapshot_reads_under_a_new_binding_and_a_batch_of_the_lost_one_is_refused() {
    let (_cell, mut writer, bound_at) = bound().await;
    let lost = pg_rows(pg_snapshot_pos(20, 0), &[1], "lost");
    writer
        .source_ingest()
        .ingest(IngestBatch {
            bound_at,
            frontier_fixed: pg_ff(20),
            rows: lost,
            quarantine: Vec::new(),
            end: pg_cursor(Mark::snapshot(20, 0)),
        })
        .await
        .unwrap();

    let start = writer.source_ingest().restart_source(bound_at).await.unwrap();
    assert!(start.bound_at > bound_at);
    assert_eq!(start.cursor, None, "the new binding reads from upstream's start");
    let stale = pg_rows(pg_snapshot_pos(20, 1), &[2], "lost");
    let stale = IngestBatch {
        bound_at,
        frontier_fixed: None,
        rows: stale,
        quarantine: Vec::new(),
        end: pg_cursor(Mark::snapshot(20, 1)),
    };
    assert_eq!(writer.source_ingest().ingest(stale).await.unwrap_err().code, "rtdb/source-rebound");

    let fresh = pg_rows(pg_snapshot_pos(30, 0), &[1, 2], "fresh");
    writer
        .source_ingest()
        .ingest(IngestBatch {
            bound_at: start.bound_at,
            frontier_fixed: pg_ff(30),
            rows: fresh,
            quarantine: Vec::new(),
            end: pg_cursor(Mark::snapshot(30, 0)),
        })
        .await
        .unwrap();
    assert_eq!(present_at(&writer, writer.head().cut(), "fresh").await, 2);
}

#[tokio::test]
async fn an_unbound_source_takes_no_batch_and_a_retried_unbind_answers_from_its_receipt() {
    let (_cell, mut writer, bound_at) = bound().await;
    let first = writer.source_ingest().unbind_source(b"unbind").await.unwrap();
    assert_eq!(first.outcome, Outcome::Then);
    assert!(SourceStart::running(&writer.head().meta).is_none());
    assert_eq!(writer.source_ingest().unbind_source(b"unbind").await.unwrap().basis, first.basis);
    let batch = IngestBatch {
        bound_at,
        frontier_fixed: kafka_ff(None),
        rows: vec![doc(0, 1, "text", "a")],
        quarantine: Vec::new(),
        end: at(0, 0),
    };
    assert_eq!(writer.source_ingest().ingest(batch).await.unwrap_err().code, "rtdb/source-not-running");
}
