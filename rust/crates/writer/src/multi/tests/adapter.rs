use bytes::Bytes;
use logkeeper_contract::{HeadVersion, Heads, Next, Reads, Sealed};
use rtdb_fold::placed_roots::recovery::Won;
use rtdb_types::adapter::{self, Branch, Evidence, Guard, Key, Refusal};
use rtdb_tx::transact::{Outcome, Receipt};
use rtdb_types::ADAPTER_FENCED;

use super::*;

const PRINCIPAL: [u8; 32] = [4; 32];

fn bytes_table() -> TableRef {
    TableRef::new("public", "bytes")
}

fn key(bytes: &'static [u8]) -> Key {
    Key { table: bytes_table(), bytes: Bytes::from_static(bytes) }
}

/// A submission of `ops` under `guards`, requested just after the writer's head, with the clock moved there.
fn submission(cell: &Cell, writer: &MultiDatabase, retry: u8, guards: Vec<Guard>, ops: Vec<adapter::Op>) -> adapter::Submit {
    let requested = writer.head().cut().system_time.0.max(0) + 1;
    cell.reach(requested);
    adapter::Submit {
        database_id: adapter::log_database_id(writer.database_id()).0,
        retry_key: vec![retry; 16],
        requested: Timestamp(requested),
        guards,
        ops,
        alternative: None,
    }
}

fn put_value(bytes: &'static [u8], value: &'static [u8]) -> adapter::Op {
    adapter::Op::Put { key: key(bytes), value: Bytes::from_static(value) }
}

async fn writer_with_history(cell: &Cell) -> (MultiDatabase, u64) {
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.writes().transact(&put(1, 1, "history")).await.unwrap();
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    (writer, epoch)
}

async fn submit(writer: &mut MultiDatabase, epoch: u64, submit: adapter::Submit) -> Receipt {
    writer.writes().adapter_submit(epoch, PRINCIPAL, submit).await.unwrap()
}

async fn fork_byte_rows(database: &MultiDatabase) -> Vec<(Vec<u8>, Vec<u8>)> {
    use rtdb_fold::meta::store_rows::StoreReads as _;
    use rtdb_fold::persisted::ReadKey;
    use rtdb_fold::table_catalog::UnpublishedBudget;
    use rtdb_format::data::StoredOperation;
    let table = bytes_table();
    let head = database.head();
    let range = ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() };
    let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 }).unwrap().admit(0, 0).unwrap();
    let events = rtdb_fold::persisted::prefetch(&head, &database.buffers, &std::collections::BTreeSet::from([range]), head.cut(), &mut admission).await.unwrap();
    events.range(&table, &[], &[]).unwrap().iter().filter_map(|(key, versions)| {
        let StoredOperation::Put(cells) = &versions.first()?.operation else { return None; };
        let Some(Value::Binary(value)) = cells.get(rtdb_tx::transact::ADAPTER_VALUE_CELL) else { return None; };
        Some((key.clone(), value.clone()))
    }).collect()
}

#[tokio::test]
async fn a_filtered_fork_keeps_its_cut_rows_through_parent_collection_and_child_wake() {
    use rtdb_fold::meta::{Cut, DEFAULT_HISTORY_WINDOW};
    use rtdb_fold::persisted::history::ForkFrom;
    use rtdb_fold::placed_roots::{ColdRoot, put_birth_root};
    use rtdb_types::lineage::ForkFilter;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut parent, epoch) = writer_with_history(&cell).await;
    let initial = submission(&cell, &parent, 1, vec![], vec![put_value(b"left/a", b"at cut"), put_value(b"right/a", b"sibling")]);
    let receipt = submit(&mut parent, epoch, initial).await;
    let cut = Cut { basis: receipt.basis, system_time: receipt.system_time };
    let later = submission(&cell, &parent, 2, vec![], vec![put_value(b"left/a", b"later"), put_value(b"left/b", b"after cut")]);
    submit(&mut parent, epoch, later).await;
    parent.park().await.unwrap();

    let mut parked = cell.storage.reader_database(DATABASE).await.unwrap();
    let origin = parked.forks().cold_fork_point(CHILD, ForkFrom::Position(cut.basis.position())).await.unwrap();
    let range = ForkFilter::Range { start: b"left/".to_vec(), end: Some(b"right/".to_vec()) };
    let birth = parked.forks().filtered_birth(CHILD, &origin, DEFAULT_HISTORY_WINDOW, &range, cut).await.unwrap();
    let ColdRoot::Fork(fork) = birth.decode().unwrap() else { panic!("expected a fork birth"); };
    assert_eq!(fork.catalog_owner(), CHILD);
    let parent_files = table_files(&parked.head().catalog, &bytes_table()).await;
    assert!(!parent_files.is_empty());
    put_birth_root(cell.store.as_ref(), CHILD, &birth).await.unwrap();
    cell.logs.observer(CHILD).adopt_fork(birth.root, birth.basis).await.unwrap();
    Reclamation::over(&cell.storage).close_fork_edge(&cell.logs.observer(DATABASE), CHILD).await.unwrap();

    let expected = vec![(b"left/a".to_vec(), b"at cut".to_vec())];
    let cold_child = cell.reader(CHILD).await;
    assert_eq!(fork_byte_rows(&cold_child).await, expected);
    let child_files = table_files(&cold_child.head().catalog, &bytes_table()).await;
    assert!(!child_files.is_empty());
    assert!(child_files.iter().all(|file| !parent_files.contains(file)));
    assert!(present(&cell, &parent_files).await);

    Collector::over(&cell.storage).dispose(cell.end(DATABASE).await).await.unwrap();
    collect_all(&cell).await;
    for file in parent_files {
        assert!(matches!(cell.store.read_object(&file, ObjectRead::Whole).await, Err(rtdb_types::store::Error::MissingObject(_))));
    }
    assert!(present(&cell, &child_files).await);
    assert_eq!(fork_byte_rows(&cell.writer(CHILD, 1).await).await, expected);
    assert_eq!(fork_byte_rows(&cell.reader(CHILD).await).await, expected);
}

#[tokio::test]
async fn a_submission_applies_reads_back_and_its_retry_returns_the_original_receipt() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;

    let first = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one")]);
    let applied = submit(&mut writer, epoch, first.clone()).await;
    assert!(matches!(applied.adapter, Some(Evidence::Applied { branch: Branch::Primary, .. })), "{applied:?}");
    assert_eq!(applied.system_time, first.requested, "the batch is stored at exactly its requested time");

    let read = submission(&cell, &writer, 2, vec![Guard::Absent(key(b"k"))], vec![put_value(b"other", b"x")]);
    let present = submit(&mut writer, epoch, read).await;
    assert_eq!(present.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0 })), "the key reads present");

    let retried = submit(&mut writer, epoch, first).await;
    assert!(retried.replayed);
    assert_eq!((retried.basis, retried.adapter), (applied.basis, applied.adapter), "a retry returns the original receipt");

    let mut conflicting = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"two")]);
    conflicting.requested = applied.system_time;
    let refused = submit(&mut writer, epoch, conflicting).await;
    assert_eq!(refused.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict)), "another submission under the same retry key");
}

#[tokio::test]
async fn an_enqueued_adapter_submit_finishes_after_its_reply_is_dropped() {
    use futures::FutureExt;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, epoch) = writer_with_history(&cell).await;
    let first = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one")]);

    let database = Arc::new(tokio::sync::Mutex::new(writer));
    let pipeline = crate::WritePipeline::start(Arc::clone(&database));
    {
        let _writer = database.lock().await;
        assert!(pipeline.adapter_submit(epoch, PRINCIPAL, first.clone(), true, None).now_or_never().is_none());
    }

    let (retried, seal) = pipeline.adapter_submit(epoch, PRINCIPAL, first.clone(), true, None).await.unwrap();
    seals_exactly(seal, retried.basis.position());
    assert!(retried.replayed, "the dropped reply did not stop the original append");
    assert_eq!(retried.system_time, first.requested);
    assert!(matches!(retried.adapter, Some(Evidence::Applied { branch: Branch::Primary, .. })));
}

#[tokio::test]
async fn an_adapter_write_starts_a_due_flush_cut() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    writer.flush_writer().flush().await.unwrap().expect("the setup rows are due");
    writer.flush_cut.upload_gate = Some(Arc::new(tokio::sync::Semaphore::new(0)));

    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one")]);
    let key = adapter::receipt_key(&PRINCIPAL, &write.retry_key);
    let database = Arc::new(tokio::sync::Mutex::new(writer));
    let pipeline = crate::WritePipeline::start(Arc::clone(&database));
    let (receipt, _) = pipeline.adapter_submit(epoch, PRINCIPAL, write, true, None).await.unwrap();
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));

    let status = pipeline.tx_status(&key).await.unwrap();
    assert_eq!(status.basis, receipt.basis);
    let database = database.lock().await;
    let cut = database.state().cut.as_ref().expect("the writer ordered the due cut");
    assert_eq!(u64::try_from(cut.hi.tx_id.0).unwrap(), receipt.basis.position());
}

#[tokio::test]
async fn a_submission_after_a_beacon_uses_the_next_log_position() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let data_cut = writer.head().cut();
    writer.writes().witness_beacon().await.unwrap();
    let beacon = cell.committed(DATABASE).await;
    assert!(beacon.0 > data_cut.basis.position());
    assert_eq!(writer.head().cut(), data_cut);

    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"after the beacon")]);
    let applied = submit(&mut writer, epoch, write.clone()).await;
    assert_eq!(applied.basis.position(), beacon.0 + 1);
    assert_eq!(applied.system_time, write.requested);
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })));

    let mut follower = cell.reader(DATABASE).await;
    let key = adapter::receipt_key(&PRINCIPAL, &write.retry_key);
    let replayed = follower.writes().tx_status(&key).await.unwrap();
    assert_eq!((replayed.basis, replayed.adapter), (applied.basis, applied.adapter));
}

#[tokio::test]
async fn an_unchanged_guard_reads_changes_across_a_flush() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let mut original = vec![put_value(b"k", b"one")];
    for number in 1..13 {
        original.push(adapter::Op::Put {
            key: Key { table: bytes_table(), bytes: Bytes::from(format!("k{number:02}")) },
            value: Bytes::from_static(b"another row in the range"),
        });
    }
    let write = submission(&cell, &writer, 1, vec![], original);
    let written = submit(&mut writer, epoch, write).await;
    let since = written.basis.position();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");

    let unchanged = || Guard::Unchanged { table: bytes_table(), range: adapter::ByteRange::new(b"a".to_vec(), Some(b"z".to_vec())).unwrap(), since };
    let guarded = submission(&cell, &writer, 2, vec![unchanged()], vec![put_value(b"other", b"x")]);
    let held = submit(&mut writer, epoch, guarded).await;
    assert!(matches!(held.adapter, Some(Evidence::Applied { .. })), "nothing in the range changed since: {held:?}");

    let write = submission(&cell, &writer, 3, vec![], vec![put_value(b"k", b"two")]);
    submit(&mut writer, epoch, write).await;
    let guarded = submission(&cell, &writer, 4, vec![unchanged()], vec![put_value(b"other", b"y")]);
    let moved = submit(&mut writer, epoch, guarded).await;
    assert_eq!(moved.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0 })), "a later put of a key in range");
}

#[tokio::test]
async fn serving_submit_rechecks_epoch_and_expiry_before_replay() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let submit = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one")]);
    let request = rtdb_tx::transact::Transact::adapter(PRINCIPAL, submit);
    let expired = writer.writes().transact_at_epoch(&request, epoch, Timestamp::MIN).await.unwrap_err();
    assert_eq!(expired.code, "rtdb.auth/workload-grant");

    let committed = writer.writes().transact_at_epoch(&request, epoch, Timestamp::MAX).await.unwrap();
    assert!(!committed.replayed);
    let replayed = writer.writes().transact_at_epoch(&request, epoch, Timestamp::MAX).await.unwrap();
    assert!(replayed.replayed);
    let expired_retry = writer.writes().transact_at_epoch(&request, epoch, Timestamp::MIN).await.unwrap_err();
    assert_eq!(expired_retry.code, "rtdb.auth/workload-grant");

    writer.seat_lifecycle().adapter_handoff(Some(epoch)).await.unwrap();
    let mut successor = cell.writer(DATABASE, 2).await;
    let stale = successor.writes().transact_at_epoch(&request, epoch, Timestamp::MAX).await.unwrap_err();
    assert_eq!(stale.code, rtdb_types::WRITER_EPOCH_STALE);
}

#[tokio::test]
async fn a_submission_bound_to_a_departed_epoch_is_fenced() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;

    let stale = writer.writes().adapter_submit(epoch + 1, PRINCIPAL, submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one")])).await;
    let error = stale.unwrap_err();
    assert_eq!(error.code, ADAPTER_FENCED, "a binding to another epoch");
    assert_eq!(error.context.get("epoch").and_then(|epoch| epoch.as_u64()), Some(epoch));

    let handed = writer.seat_lifecycle().adapter_handoff(Some(epoch)).await.unwrap();
    assert_eq!(handed.epoch, epoch);
    let after = writer.writes().adapter_submit(epoch, PRINCIPAL, submission(&cell, &writer, 2, vec![], vec![put_value(b"k", b"two")])).await;
    assert_eq!(after.unwrap_err().code, ADAPTER_FENCED, "the departed writer's binding no longer applies");

    let successor = cell.writer(DATABASE, 2).await;
    assert_eq!(successor.role(), Role::Writer(rtdb_log::db_log::Epoch(handed.version + 1)),
        "the successor's seal over the version the handoff names installs the epoch after it");
    assert_ne!(handed.last_writer, [0; 32]);
    assert!(successor.head().cut().basis.position() >= handed.cut.basis.position(), "the successor opens past the handed-off cut");
}

#[tokio::test]
async fn a_handoff_fences_the_old_writer_so_the_successors_seal_lands_at_once() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    assert!(!writer.seat_status().handed_off());

    let handed = writer.seat_lifecycle().adapter_handoff(Some(epoch)).await.unwrap();
    assert!(writer.seat_status().handed_off());
    let head = cell.logs.head(DATABASE).await.unwrap();
    assert_eq!(head.version, HeadVersion(handed.version), "the head still names the handed-off writer");
    let segment = head.value.segment().expect("awake");
    assert!(cell.logs.handle(1).query(&segment).await.unwrap().fenced, "the old writer fenced its own segment");
    assert!(writer.writes().transact(&put(2, 2, "after the handoff")).await.is_err(), "the old writer appends nothing more");

    let claimed = cell.logs.handle(2)
        .seal(&segment.genesis.db, HeadVersion(handed.version), Next::Hot { checkpoint: None }).await
        .expect("the successor's seal does not wait for the keepers to find the old writer silent");
    assert_eq!(claimed.head().version, HeadVersion(handed.version + 1));
    assert!(writer.seat_status().handed_off(), "a successor's seal elsewhere leaves this database handed off");
}

#[tokio::test]
async fn a_writer_woken_again_on_a_handed_off_database_is_no_longer_handed_off() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let handed = writer.seat_lifecycle().adapter_handoff(Some(epoch)).await.unwrap();

    let log = cell.logs.database_log(Arc::new(cell.logs.handle(1)), DATABASE);
    let Sealed::Hot { head: sealed, writer } = log.heads.seal(&log.db, HeadVersion(handed.version), Next::Hot { checkpoint: None }).await.unwrap()
    else { panic!("a seal to Hot returns the writer") };
    let won = Won::failover(log, writer, cell.store.as_ref(), sealed).await.unwrap();
    writer.seat_lifecycle().open_writer(won).await.unwrap();
    assert!(!writer.seat_status().handed_off());
    assert_eq!(writer.role(), Role::Writer(rtdb_log::db_log::Epoch(handed.version + 1)));
}

#[tokio::test]
async fn an_equivocation_of_unknown_outcome_quarantines_keyed_retries_across_writer_replacement() {
    use logkeeper_contract::{UnknownCause, WriteError};
    use logkeeper_testkit::{FaultLog, LogCall};
    use rtdb_maintenance::gc::writer_incidents::writer_equivocated;
    use rtdb_types::{AnomalyCategory, WRITER_QUARANTINED};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let faults = Arc::new(FaultLog::new(cell.logs.handle(1)));
    let mut writer = cell.logs.writer_on(DATABASE, 1, Arc::clone(&faults)).await.unwrap();
    writer.writes().transact(&put(1, 1, "history")).await.unwrap();
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let seal = writer.write_view().tip_seal().await.unwrap().and_then(|tip| tip.seal).expect("a committed batch");
    let before = writer_equivocated();

    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"v")]);
    faults.inject(LogCall::Append, WriteError::unknown(UnknownCause::Equivocated { held: Some(Box::new(seal)), sent: Box::new(seal) }));
    let interrupted = writer.writes().adapter_submit(epoch, PRINCIPAL, write.clone()).await.unwrap_err();
    assert_eq!((interrupted.category, interrupted.code.as_ref()), (AnomalyCategory::Interrupted, rtdb_log::WRITER_EQUIVOCATED),
        "{interrupted:?}");
    assert!(writer_equivocated() > before, "the incident is counted");
    assert!(writer.write_state.writer.is_none(), "the writer is withdrawn");
    let refused = writer.writes().adapter_submit(epoch, PRINCIPAL, write).await.unwrap_err();
    assert_eq!((refused.category, refused.code.as_ref()), (AnomalyCategory::Conflict, WRITER_QUARANTINED));
    let original = cell.logs.head(DATABASE).await.unwrap();
    drop(writer);

    let refused = cell.logs.writer(DATABASE, 2).await.err().expect("a quarantined successor refuses to open");
    assert_eq!(refused.code, WRITER_QUARANTINED);
    assert_eq!(cell.logs.head(DATABASE).await.unwrap(), original);
}

#[tokio::test]
async fn a_byte_table_holding_keys_is_not_read_as_empty_by_a_visibility_declaration() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one")]);
    submit(&mut writer, epoch, write).await;

    let visibility = rtdb_tx::transact::Declaration::Visibility(rtdb_fold::meta::Visibility { column: "label".into() });
    let declared = writer.writes().transact(&request(2, Op::Declare { table: bytes_table(), change: visibility })).await.unwrap();
    assert!(matches!(&declared.outcome, Outcome::Refused { error } if error.code == "rtdb/visibility-declaration"), "{declared:?}");
}

#[tokio::test]
async fn an_erased_byte_table_key_reads_absent() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"subject", b"personal")]);
    submit(&mut writer, epoch, write).await;
    writer.writes().transact(&request(2, Op::Declare { table: bytes_table(), change: rtdb_tx::transact::Declaration::Erasable })).await.unwrap();
    crate::erasure_test::adapter_erase::erase_rows(&mut writer, rtdb_types::adapter_erase::EraseRows {
        table: bytes_table(), key: vec![9; 16], permit_digest: [7; 32],
        selector: rtdb_types::adapter_erase::EraseSelector::Keys(vec![rtdb_types::adapter_erase::EraseKey::Bytes(b"subject".to_vec())]), reach: rtdb_types::adapter_erase::EraseReach::IssuerAndDescendants,
    }).await.unwrap();

    let absent = submission(&cell, &writer, 3, vec![Guard::Absent(key(b"subject"))], vec![put_value(b"other", b"x")]);
    let applied = submit(&mut writer, epoch, absent).await;
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })), "the erased key reads absent: {applied:?}");
}

#[tokio::test]
async fn a_retry_after_its_receipt_expired_is_refused_rather_than_applied_again() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let first = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one")]);
    let applied = submit(&mut writer, epoch, first.clone()).await;
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })), "{applied:?}");

    let retention = rtdb_tx::transact::adapter_receipt_retention(writer.options.adapter_receipt_retention, writer.head().meta.retention().readable_window());
    cell.at(applied.system_time.0 + i64::try_from(retention.as_micros()).unwrap() + 1);
    // A retention of D_seg ages the segment out on the keepers' clock, so the node reopens its writer on a fresh one.
    drop(writer);
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    writer.writes().transact(&put(2, 2, "witnessed")).await.unwrap();
    writer.writes().transact(&put(3, 3, "folds the witness")).await.unwrap();
    assert!(writer.head().meta.witnessed_lo().is_some_and(|lo| lo.0 > applied.system_time.0), "the keepers' witness folded");

    let retried = submit(&mut writer, epoch, first).await;
    assert_eq!(retried.adapter, Some(Evidence::Unrecorded(Refusal::KeyExpired)), "{retried:?}");
}

#[tokio::test]
async fn a_cut_names_the_digest_of_the_frame_committed_at_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one")]);
    let first = submit(&mut writer, epoch, write).await;
    let write = submission(&cell, &writer, 2, vec![], vec![put_value(b"k", b"two")]);
    let second = submit(&mut writer, epoch, write).await;
    let Some(Evidence::Applied { batch_digest, .. }) = first.adapter else { panic!("a writing adapter receipt"); };
    let at_first = writer.write_view().adapter_frame_digest(first.basis.position()).await.unwrap();
    assert_eq!(at_first, batch_digest, "a read at the cut names the digest the applied receipt returned");
    assert_eq!(writer.write_view().adapter_frame_digest(first.basis.position()).await.unwrap(), at_first, "the digest is stable");
    assert_ne!(writer.write_view().adapter_frame_digest(second.basis.position()).await.unwrap(), at_first, "each position's own frame");
    let beyond = writer.write_view().adapter_frame_digest(second.basis.position() + 1).await;
    assert_eq!(beyond.unwrap_err().code, "rtdb.adapter/frame-unavailable");
}

#[tokio::test]
async fn the_writers_tip_seal_verifies_under_its_segment_and_covers_its_last_commit() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one")]);
    let applied = submit(&mut writer, epoch, write).await;
    let tip = writer.write_view().tip_seal().await.unwrap().expect("the writer holds its seat");
    let seal = tip.seal.expect("the writer appended to its segment");
    assert!(seal.verifies_batch(&tip.genesis.header()), "signed by the segment's writer key");
    assert!(seal.last.0 >= applied.basis.position() && seal.commit >= seal.last, "a committed batch end at or above the cut");
    let again = writer.write_view().tip_seal().await.unwrap().unwrap().seal.unwrap();
    assert_eq!((again.last, again.chain, again.previous), (seal.last, seal.chain, seal.previous), "the same tip, sealed again");
}

/// `exact`, checked: signed under its genesis, and of the batch that holds `position`; its seal.
fn seals_exactly(exact: Option<rtdb_types::writer_seal::WriterSeal>, position: u64) -> logkeeper_contract::BatchSeal {
    let exact = exact.expect("the seal of the batch holding the cut");
    let seal = exact.seal.expect("an exact seal");
    assert!(seal.verifies_batch(&exact.genesis.header()), "signed by the segment's writer key");
    assert!(seal.span_valid(exact.genesis.base), "a batch of its segment");
    assert!(seal.holds(logkeeper_contract::Lsn(position)), "the batch holds the cut");
    seal
}

#[tokio::test]
async fn an_erase_receipt_carries_the_exact_seal_of_the_batch_holding_its_position() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"subject", b"personal")]);
    submit(&mut writer, epoch, write).await;
    writer.writes().transact(&request(2, Op::Declare { table: bytes_table(), change: rtdb_tx::transact::Declaration::Erasable })).await.unwrap();
    let erased = crate::erasure_test::adapter_erase::erase_rows(&mut writer, rtdb_types::adapter_erase::EraseRows {
        table: bytes_table(), key: vec![9; 16], permit_digest: [7; 32],
        selector: rtdb_types::adapter_erase::EraseSelector::Keys(vec![rtdb_types::adapter_erase::EraseKey::Bytes(b"subject".to_vec())]), reach: rtdb_types::adapter_erase::EraseReach::IssuerAndDescendants,
    }).await.unwrap();
    let position = erased.basis.position();
    let rtdb_types::adapter_erase::EraseSeal::Exact(sealed) = erased.seal.clone() else { panic!("an erase that committed is sealed exactly: {:?}", erased.seal) };
    let kept = rtdb_types::writer_seal::WriterSeal::decode(&sealed.bytes().unwrap()).unwrap();
    let seal = kept.seal.expect("an exact seal");
    assert!(seal.verifies_batch(&kept.genesis.header()), "the receipt verifies from its own genesis and seal, with nothing else");
    assert_eq!(seal.last.0, position, "of the batch the erase ends");
    let retried = crate::erasure_test::adapter_erase::erase_rows(&mut writer, rtdb_types::adapter_erase::EraseRows {
        table: bytes_table(), key: vec![9; 16], permit_digest: [7; 32],
        selector: rtdb_types::adapter_erase::EraseSelector::Keys(vec![rtdb_types::adapter_erase::EraseKey::Bytes(b"subject".to_vec())]), reach: rtdb_types::adapter_erase::EraseReach::IssuerAndDescendants,
    }).await.unwrap();
    assert_eq!(retried.seal, erased.seal, "a retry answers the seal kept at the first answer");
}

#[tokio::test]
async fn a_submit_asking_for_an_exact_seal_always_gets_one_for_the_batch_it_ends() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    for retry in 1..=3 {
        let write = submission(&cell, &writer, retry, vec![], vec![put_value(b"k", b"v")]);
        let key = rtdb_types::adapter::receipt_key(&PRINCIPAL, &write.retry_key);
        let receipt = submit(&mut writer, epoch, write).await;
        let seal = seals_exactly(writer.write_view().adapter_seal(&receipt, &key, true).await.unwrap(), receipt.basis.position());
        assert_eq!(seal.last.0, receipt.basis.position(), "the original seal of the batch it ends");
        assert!(writer.write_view().adapter_seal(&receipt, &key, false).await.unwrap().is_none(), "no exact seal unasked");
    }
}

#[tokio::test]
async fn a_read_asking_for_an_exact_seal_inside_a_batch_gets_the_seal_of_that_batch() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, _) = writer_with_history(&cell).await;
    let writer_epoch = writer.authority().unwrap();
    let beacon = rtdb_format::db_log::Record::Beacon;
    let end = writer.writes().append_group(writer_epoch, vec![beacon.clone(), beacon]).await.unwrap().0;
    let inside = seals_exactly(writer.write_view().exact_seal(end - 1).await.unwrap(), end - 1);
    let at_end = seals_exactly(writer.write_view().exact_seal(end).await.unwrap(), end);
    assert_eq!(inside.last.0, end, "the cut inside the batch is held by the batch ending at its end");
    assert_eq!((inside.previous_last, inside.previous, inside.chain), (at_end.previous_last, at_end.previous, at_end.chain), "one batch");
    assert!(inside.commit >= inside.last, "the writer still holds the batch end, so it signs the seal as committed");
}

#[tokio::test]
async fn a_submit_and_a_read_at_its_cut_get_the_exact_seal_of_its_batch_while_the_tip_seal_covers_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"one")]);
    let first = submit(&mut writer, epoch, write).await.basis.position();
    assert_eq!(seals_exactly(writer.write_view().exact_seal(first).await.unwrap(), first).last.0, first);
    let write = submission(&cell, &writer, 2, vec![], vec![put_value(b"k", b"two")]);
    let second = submit(&mut writer, epoch, write).await.basis.position();
    seals_exactly(writer.write_view().exact_seal(first).await.unwrap(), first);
    let covering = writer.write_view().tip_seal().await.unwrap().unwrap().seal.unwrap();
    assert!(covering.last.0 >= second && covering.last.0 > first, "the tip seal covers the earlier cut without being its batch's");
    assert!(writer.write_view().exact_seal(second + 1).await.unwrap().is_none(), "no seal of a batch not yet written");
}

#[tokio::test]
async fn a_resend_after_its_batch_left_the_writers_segment_answers_the_same_exact_seal() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"v")]);
    let key = rtdb_types::adapter::receipt_key(&PRINCIPAL, &write.retry_key);
    let applied = submit(&mut writer, epoch, write.clone()).await;
    let first = writer.write_view().adapter_seal(&applied, &key, true).await.unwrap().expect("a fresh submit is sealed");

    drop(writer);
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let stored = seals_exactly(writer.write_view().exact_seal(applied.basis.position()).await.unwrap(), applied.basis.position());
    let signed = first.seal.unwrap();
    assert_eq!((stored.last, stored.previous_last, stored.previous, stored.chain), (signed.last, signed.previous_last, signed.previous, signed.chain),
        "the reopened writer no longer holds the batch, and the keepers serve the seal stored with it");
    let resent = submit(&mut writer, epoch, write).await;
    assert!(resent.replayed && resent.basis == applied.basis, "{resent:?}");
    assert_eq!(writer.write_view().adapter_seal(&resent, &key, true).await.unwrap(), Some(first), "the kept seal answers");
}

#[tokio::test]
async fn a_resend_whose_first_attempt_kept_no_seal_takes_the_batchs_seal_from_the_keepers_after_the_writer_rolled() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"v")]);
    let key = rtdb_types::adapter::receipt_key(&PRINCIPAL, &write.retry_key);
    let applied = submit(&mut writer, epoch, write.clone()).await;

    drop(writer);
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
    let resent = submit(&mut writer, epoch, write).await;
    assert!(resent.replayed && resent.basis == applied.basis, "{resent:?}");
    let taken = writer.write_view().adapter_seal(&resent, &key, true).await.unwrap();
    let seal = seals_exactly(taken.clone(), applied.basis.position());
    assert_eq!(seal.last.0, applied.basis.position(), "the batch the submit ended");
    assert_eq!(writer.write_view().adapter_seal(&resent, &key, true).await.unwrap(), taken, "kept once taken, so every resend answers it");
}

#[tokio::test]
async fn a_kept_seal_is_swept_once_its_receipt_has_expired() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"k", b"v")]);
    let key = rtdb_types::adapter::receipt_key(&PRINCIPAL, &write.retry_key);
    let applied = submit(&mut writer, epoch, write).await;
    writer.write_view().adapter_seal(&applied, &key, true).await.unwrap().expect("a fresh submit is sealed");
    let kept = || rtdb_keys::storage::receipt_seals::seal(cell.store.as_ref(), "test", DATABASE, applied.system_time, &key);
    assert!(kept().await.unwrap().is_some());
    assert_eq!(writer.writes().sweep_kept_seals().await.unwrap(), 0, "a live receipt keeps its seal");

    let retention = rtdb_tx::transact::adapter_receipt_retention(writer.options.adapter_receipt_retention, writer.head().meta.retention().readable_window());
    let hour = 3_600_000_000;
    cell.at(applied.system_time.0 + i64::try_from(retention.as_micros()).unwrap() + 2 * hour);
    drop(writer);
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.writes().transact(&put(2, 2, "witnessed")).await.unwrap();
    writer.writes().transact(&put(3, 3, "folds the witness")).await.unwrap();
    assert_eq!(writer.writes().sweep_kept_seals().await.unwrap(), 1, "the receipt's hour has expired");
    assert!(kept().await.unwrap().is_none());

    let swept = writer.write_state.writer.as_ref().unwrap().kept_seals_swept.expect("the sweep records the hour it reached");
    let behind = rtdb_types::Timestamp(i64::try_from(swept).unwrap() * hour);
    rtdb_keys::storage::receipt_seals::record_seal(cell.units().as_ref(), "test", DATABASE, behind, b"late", bytes::Bytes::from_static(b"seal"))
        .await.unwrap();
    assert_eq!(writer.writes().sweep_kept_seals().await.unwrap(), 0, "a later sweep lists only the hours that expired since");
    assert!(rtdb_keys::storage::receipt_seals::seal(cell.store.as_ref(), "test", DATABASE, behind, b"late").await.unwrap().is_some());
}

#[test]
fn the_last_expired_hour_is_the_newest_that_ends_by_the_expiry() {
    use rtdb_keys::storage::receipt_seals::last_expired_hour;
    let hour = 3_600_000_000;
    assert_eq!(last_expired_hour(rtdb_types::Timestamp(hour - 1)), None, "no hour has ended yet");
    assert_eq!(last_expired_hour(rtdb_types::Timestamp(hour)), Some(0));
    assert_eq!(last_expired_hour(rtdb_types::Timestamp(3 * hour + 5)), Some(2));
}
