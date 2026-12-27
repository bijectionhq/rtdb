//! The writer loop releases retained log while clients write (`super::super::log_pressure`): no test here moves the clock, so
//! no roll is due by age.

use std::time::Duration;

use rtdb_catalog::Limits;
use rtdb_log::CellLimits;

use super::*;

const QUOTA: u64 = 1 << 20;
const PAYLOAD: usize = 12 << 10;

/// Text that the frame codec cannot shorten to nothing.
pub(super) fn payload(seed: u64, bytes: usize) -> String {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    (0..bytes).map(|_| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        char::from(b'0' + (state % 75) as u8)
    }).collect()
}

/// Sends one write until it is accepted. A refusal for log space is definite, so the same key is sent again.
pub(super) async fn accepted(pipeline: &crate::WriterHandle, row: u8, bytes: usize) {
    loop {
        match pipeline.transact(put(row, i64::from(row), &payload(u64::from(row), bytes))).await {
            Ok(_) => return,
            Err(error) if error.code == crate::errors::LOG_FLUSH_PRESSURE => tokio::time::sleep(Duration::from_millis(5)).await,
            Err(error) => panic!("write {row} was refused: {error:?}"),
        }
    }
}

async fn active(cell: &Cell) -> logkeeper_contract::SegmentId {
    cell.logs.observer(DATABASE).head().await.unwrap().value.segment().expect("the database is awake").id
}

fn small(unpublished_bytes: u64) -> Cell {
    let mut cell = Cell::with_limits(Limits { unpublished_bytes, l0_files_per_table: 64 });
    cell.logs = cell.logs.clone().with_limits(CellLimits::from_quiet_ms(100, QUOTA, 1 << 20));
    cell
}

/// More than twice the quota within one segment lifetime: every write is accepted, the stock stays under the quota, and
/// the next writer reads every acknowledged row, so no roll by bytes lost one.
#[tokio::test]
async fn sustained_writes_past_the_quota_are_accepted_within_one_segment_lifetime() {
    const ROWS: u8 = 200;
    let cell = small(256 << 10);
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let first = active(&cell).await;
    let pipeline = crate::WriterHandle::new(writer);
    tokio::time::timeout(Duration::from_secs(120), async {
        for row in 1..=ROWS {
            accepted(&pipeline, row, PAYLOAD).await;
            assert!(pipeline.status().retained_log_bytes <= QUOTA);
        }
    }).await.expect("a client append is not refused forever");
    assert_ne!(active(&cell).await, first, "the log rolled by its bytes");
    pipeline.shutdown().await.unwrap();
    let next = cell.writer(DATABASE, 2).await;
    assert_eq!(visible_docs(&next).await, u64::from(ROWS));
}

/// Pressure while a cut uploads: the roll waits for that cut's root rather than discard its upload. Relief then rolls and
/// drops with no client write to prompt it.
#[tokio::test]
async fn pressure_during_an_unpublished_cut_publishes_it_before_the_roll() {
    const ROWS: u8 = 12;
    let cell = small(QUOTA);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for row in 1..=ROWS {
        writer.apply_transaction(&put(row, i64::from(row), &payload(u64::from(row), PAYLOAD))).await.unwrap();
    }
    let noted = writer.retained_log_bytes().unwrap();
    assert!((QUOTA / 16..QUOTA / 4).contains(&noted), "enough to roll under pressure and too little to roll without it");
    assert!(writer.note_log_pressure());
    assert!(!writer.note_log_pressure(), "the state is one, whatever refused");
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    writer.flush_cut.upload_gate = Some(Arc::clone(&gate));
    let first = active(&cell).await;
    let pipeline = crate::WriterHandle::new(writer);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(active(&cell).await, first, "the cut in flight holds back the roll");
    gate.add_permits(tokio::sync::Semaphore::MAX_PERMITS / 2);
    tokio::time::timeout(Duration::from_secs(60), async {
        while active(&cell).await == first || pipeline.status().retained_log_bytes >= noted {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("the published cut lets the segment roll and drop");
    pipeline.shutdown().await.unwrap();
    assert_eq!(visible_docs(&cell.writer(DATABASE, 2).await).await, u64::from(ROWS));
}

/// Only an append's answer says that the keepers are full. A writer that stopped writing with work in its log keeps asking,
/// and one whose log holds nothing to release does not.
#[tokio::test]
async fn a_quiet_writer_asks_the_keepers_for_their_space_while_its_log_holds_work() {
    const AGE: Duration = Duration::from_millis(50);
    let cell = small(QUOTA);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "quiet")).await.unwrap();
    assert!(writer.quiet_probe_at().is_none(), "an age of zero asks nothing");
    writer.flush_writer().flush().await.unwrap();
    writer.options.flush_max_age = AGE;
    let head = writer.require_prefix().unwrap().head;
    let pipeline = crate::WriterHandle::new(writer);
    tokio::time::timeout(Duration::from_secs(30), async {
        while pipeline.inspect(|db| db.state().head).await.0 < head.0 + 3 {
            tokio::time::sleep(AGE).await;
        }
    }).await.expect("the writer asks again after each answer");
    pipeline.shutdown().await.unwrap();

    let mut next = cell.writer(DATABASE, 2).await;
    next.options.flush_max_age = AGE;
    let epoch = next.authority().unwrap();
    next.flush_writer().flush().await.unwrap();
    next.flush_writer().cover_rolled(epoch).await.unwrap();
    assert!(next.db_log.seat().unwrap().stand().tail.is_empty());
    assert!(next.quiet_probe_at().is_none(), "nothing is left to release");
}

/// Full evidence holds a new write back and not the retry of a decided one. Nothing lies below this database's floor, so the
/// writer's next measure finds room and the refused write goes through without a restart.
#[tokio::test]
async fn full_evidence_holds_back_a_new_write_until_a_measure_finds_room() {
    let cell = small(QUOTA);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let decided = put(1, 1, "decided");
    let first = writer.apply_transaction(&decided).await.unwrap();
    writer.kept_evidence.measured(u64::MAX);
    let refused = writer.apply_transaction(&put(2, 2, "new")).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::EVIDENCE_FULL);
    assert_eq!(writer.apply_transaction(&decided).await.unwrap().basis, first.basis, "a retry is answered at any stock");
    let pipeline = crate::WriterHandle::new(writer);
    tokio::time::timeout(Duration::from_secs(60), async {
        while pipeline.transact(put(2, 2, "new")).await.is_err_and(|error| error.code == crate::errors::EVIDENCE_FULL) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("room is found without a floor raise");
    pipeline.shutdown().await.unwrap();
    assert_eq!(visible_docs(&cell.writer(DATABASE, 2).await).await, 2);
}

/// An erase does not wait for the evidence of other writes to expire, and neither does the rest of a submit that erases a
/// stored row. An erase that selects nothing carries no other write through. Erases stop at their reserve.
#[tokio::test]
async fn full_evidence_admits_an_erase_until_erasures_spend_their_reserve() {
    use rtdb_typed::submit::{EraseUnits, Mutation, Submit};
    let cell = small(QUOTA);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let erase = |key: u8, more: Option<Mutation>| rtdb_tx::transact::GuardedWrite::adapter([4; 32], Submit {
        fence_lineage: None, blinding: None, database_id, guards: vec![], alternative: None, within: None,
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([key; 16]).unwrap(),
        ops: [Mutation::Erase(EraseUnits { units: [vec![key; 8]].into(), permit: [7; 32], hold: None, requested_at: None })].into_iter().chain(more).collect(),
    });
    let table = rtdb_typed::model::TableName { schema: "public".into(), name: "notes".into() };
    let def = rtdb_typed::model::TableDef {
        table: table.clone(),
        columns: vec![rtdb_typed::model::ColumnDef {
            name: "value".into(), ty: rtdb_typed::model::ColumnType::Binary, nullable: true, backfill: None,
        }],
        indexes: Vec::new(), valid_mode: false.into(), expires: false, place_by: None, domain: None, rewind_exempt: false,
    };
    let row = |id: &[u8], unit: u8| Mutation::Put {
        table: table.clone(),
        row: rtdb_typed::submit::PutRow {
            bound_debits: Default::default(), id: id.to_vec(), place: b"tenant".to_vec(), units: [vec![unit; 8]].into(),
            valid_from: None, valid_to: None, expires: None,
            columns: [("value".to_owned(), rtdb_typed::submit::Term::Value(rtdb_typed::model::Value::Binary(vec![unit])))].into(),
        },
    };
    writer.apply_transaction(&rtdb_tx::transact::GuardedWrite::adapter([4; 32], Submit {
        fence_lineage: None, blinding: None, database_id, guards: vec![], alternative: None, within: None,
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([9; 16]).unwrap(),
        ops: vec![Mutation::Define(def), row(b"a", 5)],
    })).await.unwrap();
    writer.kept_evidence.measured(u64::MAX);
    cell.erase(&mut writer, &erase(1, None)).await.expect("the evidence of other writes holds back no erase");
    assert_eq!(writer.kept_evidence.erasures_past_limit().get(), 1);
    assert_eq!(writer.apply_transaction(&put(2, 2, "new")).await.unwrap_err().code, crate::errors::EVIDENCE_FULL);
    let empty = writer.apply_transaction(&erase(3, Some(row(b"b", 6)))).await.unwrap_err();
    assert_eq!(empty.code, crate::errors::EVIDENCE_FULL, "an erase that selects nothing opens no reserve for a write");
    assert_eq!(writer.kept_evidence.erasures_past_limit().get(), 1, "what waits spends nothing");
    writer.apply_transaction(&erase(5, Some(row(b"b", 6)))).await.expect("a submit that erases a stored row commits whole");
    assert_eq!(writer.kept_evidence.erasures_past_limit().get(), 2, "one submit is one record");
    writer.kept_evidence.erasures_past_limit().set(crate::pipeline::cut_evidence::ERASURE_RESERVE_RECORDS);
    assert_eq!(cell.erase(&mut writer, &erase(4, None)).await.unwrap_err().code, crate::errors::EVIDENCE_FULL);
}

/// Another node quarantines the head of a serving writer. The roll for space seals nothing over it, and the writer is
/// withdrawn, so the loop has no settled prefix to relieve again.
#[tokio::test]
async fn a_roll_for_space_of_a_quarantined_head_withdraws_the_writer_and_ends_relief() {
    let cell = small(256 << 10);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let first = active(&cell).await;
    let log = cell.logs.observer(DATABASE);
    let mark = [rtdb_log::head_annex::STANDING_TAG, br#"{"Live":{"service":"s","quarantine":{}}}"#].concat();
    let marked = log.compare_control_annex(log.head().await.unwrap(), mark.into()).await.unwrap();

    assert_eq!(writer.seat_lifecycle().roll_for_space().await.unwrap(), crate::Roll::Lost);
    assert!(writer.settled_prefix().is_err());
    assert_eq!(writer.log_relief(false), None);
    assert_eq!(active(&cell).await, first);
    assert_eq!(log.head().await.unwrap(), marked, "the roll sent no seal");
}

/// One append above a quarter of the quota is accepted, and the segment that holds it rolls.
#[tokio::test]
async fn an_append_larger_than_the_roll_threshold_is_accepted_and_released() {
    let cell = small(QUOTA);
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let pipeline = crate::WriterHandle::new(writer);
    tokio::time::timeout(Duration::from_secs(120), async {
        for row in 1..=6 { accepted(&pipeline, row, 400 << 10).await; }
    }).await.expect("each append finds room once the segment before it is released");
    pipeline.shutdown().await.unwrap();
    assert_eq!(visible_docs(&cell.writer(DATABASE, 2).await).await, 6);
}
