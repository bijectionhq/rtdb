use super::*;
use crate::passes::adapter_erase::{never_committed, record_attempt};

/// Records `frame` as the frame the erase under `key` answered with, as its first answer does.
async fn record_erase_frame(writer: &MultiDatabase, key: &[u8], frame: [u8; 32]) {
    let site = writer.erasure().erase_site();
    let publication = writer.erasure().erase_publication();
    crate::passes::erase_progress::record_frame(
        publication.store.as_ref(), &site.domain, site.database, key, bytes::Bytes::copy_from_slice(&frame),
    ).await.unwrap();
    publication.keys.publish().await.unwrap();
}

#[tokio::test]
async fn an_adapter_erase_names_only_an_erasable_table_and_its_retry_returns_the_original_cut_and_deadline() {
    use rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let unknown = crate::passes::adapter_erase::erase_rows_direct(&mut writer, adapter_erase(9, IssuerAndDescendants)).await.unwrap_err();
    assert_eq!(unknown.code, rtdb_value::error::UNKNOWN_TABLE);

    put_adapter_key(&mut writer, 1, b"subject").await;
    let refused = crate::passes::adapter_erase::erase_rows_direct(&mut writer, adapter_erase(9, IssuerAndDescendants)).await.unwrap_err();
    assert_eq!(refused.code, rtdb_value::error::NOT_ERASABLE, "a table that never declared itself erasable refuses the erase");

    writer.apply_transaction(&erasable(2)).await.unwrap();
    let first = crate::passes::adapter_erase::erase_rows_direct(&mut writer, adapter_erase(9, IssuerAndDescendants)).await.unwrap();
    writer.apply_transaction(&put(3, 3, "after")).await.unwrap();
    let retried = crate::passes::adapter_erase::erase_rows_direct(&mut writer, adapter_erase(9, IssuerAndDescendants)).await.unwrap();
    assert_eq!(retried, first, "an identical retry returns the original cut and erase_by");
    assert!(first.erase_by >= first.system_time);
}

#[tokio::test]
async fn the_writer_handle_orders_an_erasure_and_replays_its_receipt() {
    use rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut database = cell.writer(DATABASE, 1).await;
    put_adapter_key(&mut database, 1, b"subject").await;
    let writer = rtdb_writer::WriterHandle::new(database);

    writer.transact(erasable(2)).await.unwrap();
    let request = adapter_erase(9, IssuerAndDescendants);
    let first = crate::erase_rows(&writer, request.clone()).await.unwrap();
    assert_eq!(first.resolved, 1);
    writer.transact(put(3, 3, "after")).await.unwrap();
    assert_eq!(crate::erase_rows(&writer, request).await.unwrap(), first);
}

#[tokio::test]
async fn an_adapter_erase_of_a_placed_table_finds_its_row_by_id_and_erases_it_at_its_place() {
    use rtdb_tx::adapter_erase::{EraseKey, EraseReach::IssuerAndDescendants, EraseRows, EraseSelector};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let class = rtdb_value::id::PlacementClass::PlaceBy { column: "text".into() };
    writer.apply_transaction(&request(1, Op::Declare { table: table(), change: rtdb_tx::transact::Declaration::Place(class) })).await.unwrap();
    writer.apply_transaction(&put(2, 1, "acme")).await.unwrap();
    writer.apply_transaction(&put(3, 2, "zeta")).await.unwrap();
    writer.apply_transaction(&erasable(4)).await.unwrap();
    assert_eq!(visible_docs(&writer).await, 2);

    let erase = |key: u8, id: i64| EraseRows { selector: EraseSelector::Keys(vec![EraseKey::Id(EntityId::Integer(id))]), ..adapter_erase(key, IssuerAndDescendants) };
    let erased = crate::passes::adapter_erase::erase_rows_direct(&mut writer, erase(9, 1)).await.unwrap();
    assert_eq!((erased.resolved, erased.unmatched.len()), (1, 0), "the scan found the placed row its _id names");
    assert_eq!(visible_docs(&writer).await, 1, "the erase removed the row at the place of its locality value");
    assert_eq!(crate::passes::adapter_erase::erase_rows_direct(&mut writer, erase(9, 1)).await.unwrap(), erased, "a retry answers the first erase");

    let unheld = crate::passes::adapter_erase::erase_rows_direct(&mut writer, erase(10, 7)).await.unwrap();
    assert_eq!((unheld.resolved, unheld.unmatched.len()), (0, 1), "an _id the placed table does not hold names nothing");
    assert_eq!(visible_docs(&writer).await, 1);
}

#[tokio::test]
async fn an_adapter_erase_answers_the_frame_digest_a_read_at_its_cut_reports() {
    use rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    put_adapter_key(&mut writer, 1, b"subject").await;
    writer.apply_transaction(&erasable(2)).await.unwrap();

    let first = crate::passes::adapter_erase::erase_rows_direct(&mut writer, adapter_erase(9, IssuerAndDescendants)).await.unwrap();
    let at_cut = writer.write_view().adapter_frame_digest(first.basis.position()).await.unwrap();
    assert_eq!(first.frame_digest, Some(at_cut));
    writer.apply_transaction(&put(3, 3, "after")).await.unwrap();
    assert_eq!(crate::passes::adapter_erase::erase_rows_direct(&mut writer, adapter_erase(9, IssuerAndDescendants)).await.unwrap().frame_digest, Some(at_cut));

    let nothing = rtdb_tx::adapter_erase::EraseRows {
        selector: rtdb_tx::adapter_erase::EraseSelector::Predicate(rtdb_fold_persisted::erase_predicate::ErasePredicate::over_keys([(b"x".to_vec(), Some(b"y".to_vec()))]).unwrap()),
        ..adapter_erase(10, IssuerAndDescendants)
    };
    let unmatched = crate::passes::adapter_erase::erase_rows_direct(&mut writer, nothing).await.unwrap();
    assert_eq!(unmatched.frame_digest, Some(writer.write_view().adapter_frame_digest(unmatched.basis.position()).await.unwrap()),
        "a predicate that resolved nothing answers the frame of the cut it resolved at");
}

#[tokio::test]
async fn an_adapter_erase_retry_answers_its_recorded_frame_rather_than_the_logs() {
    use rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    put_adapter_key(&mut writer, 1, b"subject").await;
    writer.apply_transaction(&erasable(2)).await.unwrap();
    let erase = adapter_erase(9, IssuerAndDescendants);
    let receipt = writer.apply_transaction(&request(9, Op::Erase {
        table: table(), ids: vec![EntityId::Binary(b"subject".to_vec())], permit_digest: Some([7; 32]),
    })).await.unwrap();
    writer.apply_transaction(&put(3, 3, "after")).await.unwrap();
    record_erase_frame(&writer, &erase.key, [5; 32]).await;

    let erased = crate::passes::adapter_erase::erase_rows_direct(&mut writer, erase).await.unwrap();
    assert_eq!(erased.basis, receipt.basis);
    assert_eq!(erased.frame_digest, Some([5; 32]), "a retry answers from the first answer's record, not from the log");
}

#[tokio::test]
async fn an_adapter_erase_retry_whose_receipt_is_no_longer_retained_is_refused_key_expired_and_erases_nothing() {
    use rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    put_adapter_key(&mut writer, 1, b"subject").await;
    writer.apply_transaction(&erasable(2)).await.unwrap();
    let erase = adapter_erase(9, IssuerAndDescendants);
    record_erase_frame(&writer, &erase.key, [5; 32]).await;
    let head = writer.head().cut().basis;

    let refused = crate::passes::adapter_erase::erase_rows_direct(&mut writer, erase).await.unwrap_err();
    assert_eq!((refused.category, refused.code.as_str()), (AnomalyCategory::NotFound, rtdb_value::error::KEY_EXPIRED));
    assert_eq!(writer.head().cut().basis, head, "the retry transacts no new erase");
    assert_eq!(visible_adapter_rows(&writer).await, 1);
}

#[tokio::test]
async fn an_erase_attempt_that_committed_before_recording_its_frame_is_never_erased_again() {
    use rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    put_adapter_key(&mut writer, 1, b"subject").await;
    writer.apply_transaction(&erasable(2)).await.unwrap();
    let erase = adapter_erase(9, IssuerAndDescendants);
    record_attempt(&mut writer, &erase.key).await.unwrap();
    writer.apply_transaction(&request(9, Op::Erase {
        table: table(), ids: vec![EntityId::Binary(b"subject".to_vec())], permit_digest: Some([7; 32]),
    })).await.unwrap();
    writer.apply_transaction(&put(3, 3, "after")).await.unwrap();

    assert!(!never_committed(&mut writer, &erase.key).await.unwrap(),
        "the log holds the attempt's commit, so a retry that finds no receipt is refused rather than erasing again");
    let other = adapter_erase(10, IssuerAndDescendants);
    record_attempt(&mut writer, &other.key).await.unwrap();
    writer.apply_transaction(&put(4, 4, "later")).await.unwrap();
    assert!(never_committed(&mut writer, &other.key).await.unwrap(), "an attempt that stopped before committing is retried");
}

#[tokio::test]
async fn an_erase_refused_key_expired_is_issued_again_under_a_new_key_and_its_rows_read_absent() {
    use rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    put_adapter_key(&mut writer, 1, b"subject").await;
    writer.apply_transaction(&erasable(2)).await.unwrap();
    crate::passes::adapter_erase::erase_rows_direct(&mut writer, adapter_erase(9, IssuerAndDescendants)).await.unwrap();
    let uncertain = adapter_erase(10, IssuerAndDescendants);
    record_erase_frame(&writer, &uncertain.key, [5; 32]).await;

    let refused = crate::passes::adapter_erase::erase_rows_direct(&mut writer, uncertain).await.unwrap_err();
    assert_eq!(refused.code, rtdb_value::error::KEY_EXPIRED, "an attempt whose outcome RTDB cannot tell is not run again");
    let again = crate::passes::adapter_erase::erase_rows_direct(&mut writer, adapter_erase(11, IssuerAndDescendants)).await.expect("the same erase under a new key commits");
    assert!(again.erase_by >= again.system_time);
    assert_eq!(visible_adapter_rows(&writer).await, 0);
    let site = writer.erasure().erase_site();
    let ledger = rtdb_fold_persisted::ledger::erase_ledger::listed(site.store.as_ref(), &site.domain, site.database)
        .await.unwrap();
    assert!(ledger.len() <= 2, "one entry per committed erase, and the refused attempt adds none: {ledger:?}");
    writer.refresh().await.unwrap();
    assert_eq!(visible_adapter_rows(&writer).await, 0, "a second entry over rows already erased masks nothing more");
}

#[tokio::test]
async fn an_erase_attempt_that_stopped_before_committing_erases_on_its_retry() {
    use rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    put_adapter_key(&mut writer, 1, b"subject").await;
    writer.apply_transaction(&erasable(2)).await.unwrap();
    let erase = adapter_erase(9, IssuerAndDescendants);
    record_attempt(&mut writer, &erase.key).await.unwrap();
    writer.apply_transaction(&put(3, 3, "after")).await.unwrap();

    crate::passes::adapter_erase::erase_rows_direct(&mut writer, erase).await.expect("no attempt committed, so the retry erases");
    assert_eq!(visible_adapter_rows(&writer).await, 0);
}

#[tokio::test]
async fn a_family_erase_is_forbidden_below_the_lineage_root_and_reaches_every_fork_from_it() {
    use rtdb_tx::adapter_erase::EraseReach::Family;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    put_adapter_key(&mut parent, 1, b"subject").await;
    parent.apply_transaction(&erasable(2)).await.unwrap();
    parent.flush_writer().flush().await.unwrap().expect("live rows are due");
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    parent.forks().fork(rtdb_value::lineage::LineageDbId(SIBLING), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    cell.child_for(SIBLING, DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;

    let forbidden = crate::passes::adapter_erase::erase_rows_direct(&mut child, adapter_erase(9, Family)).await.unwrap_err();
    assert_eq!((forbidden.category, forbidden.code.as_str()), (AnomalyCategory::Forbidden, rtdb_value::error::ERASE_FAMILY_FORBIDDEN));
    crate::passes::adapter_erase::erase_rows_direct(&mut parent, adapter_erase(9, Family)).await.expect("the lineage root erases across its family");
    parent.forks().retained_root(None).await.unwrap();
    let outcome = Collector::over(&cell.storage).run_erasures(DATABASE).await.unwrap().into_values().next().unwrap();
    assert!(outcome.reached.contains(&CHILD) && outcome.reached.contains(&SIBLING), "{outcome:?}");
    child.refresh().await.unwrap();
    assert_eq!(visible_docs(&child).await, 0, "the fork no longer reads the family's erased subject");
    assert_eq!(visible_docs(&cell.reader(SIBLING).await).await, 0);
}

#[tokio::test]
#[ignore = "§0 lane: a fork child installs its root's catalog one position past the erase it applies, so an erase on it is refused InvalidErasurePosition"]
async fn a_lost_roots_successor_holds_the_lineage_roots_authority() {
    use rtdb_tx::adapter_erase::EraseReach::Family;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    put_adapter_key(&mut parent, 1, b"subject").await;
    parent.apply_transaction(&erasable(2)).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    cell.loss_successor(DATABASE, at, root).await;
    drop(parent);
    let mut successor = cell.writer(CHILD, 1).await;
    crate::passes::adapter_erase::erase_rows_direct(&mut successor, adapter_erase(9, Family)).await.expect("the declared successor of the lost root is the root");
}

#[tokio::test]
async fn a_predicate_erase_resolves_its_ranges_to_the_keys_present_and_its_retry_returns_the_original_cut() {
    use rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    put_adapter_key(&mut writer, 1, b"subject").await;
    put_adapter_key(&mut writer, 2, b"zzz").await;
    writer.apply_transaction(&erasable(3)).await.unwrap();
    assert_eq!(visible_adapter_rows(&writer).await, 2);

    let predicate = |key| rtdb_tx::adapter_erase::EraseRows {
        selector: rtdb_tx::adapter_erase::EraseSelector::Predicate(rtdb_fold_persisted::erase_predicate::ErasePredicate::over_keys([(b"s".to_vec(), Some(b"t".to_vec()))]).unwrap()),
        ..adapter_erase(key, IssuerAndDescendants)
    };
    let first = crate::passes::adapter_erase::erase_rows_direct(&mut writer, predicate(9)).await.unwrap();
    assert_eq!(visible_adapter_rows(&writer).await, 1, "only the key inside the range is erased");
    let retried = crate::passes::adapter_erase::erase_rows_direct(&mut writer, predicate(9)).await.unwrap();
    assert_eq!(retried, first, "a retry answers with the recorded erase rather than resolving again");
}

#[tokio::test]
async fn a_retry_under_an_erases_key_naming_other_rows_is_refused_as_a_conflict() {
    use rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    put_adapter_key(&mut writer, 1, b"subject").await;
    writer.apply_transaction(&erasable(3)).await.unwrap();
    let predicate = |key, end: &[u8]| rtdb_tx::adapter_erase::EraseRows {
        selector: rtdb_tx::adapter_erase::EraseSelector::Predicate(rtdb_fold_persisted::erase_predicate::ErasePredicate::over_keys([(b"s".to_vec(), Some(end.to_vec()))]).unwrap()),
        ..adapter_erase(key, IssuerAndDescendants)
    };
    crate::passes::adapter_erase::erase_rows_direct(&mut writer, predicate(9, b"t")).await.unwrap();

    let other = crate::passes::adapter_erase::erase_rows_direct(&mut writer, predicate(9, b"u")).await.unwrap_err();
    assert_eq!((other.category, other.code.as_str()), (AnomalyCategory::Conflict, "rtdb/idempotency-key"), "another predicate");
    let keys = rtdb_tx::adapter_erase::EraseRows { selector: rtdb_tx::adapter_erase::EraseSelector::Keys(vec![rtdb_tx::adapter_erase::EraseKey::Bytes(b"s".to_vec())]), ..adapter_erase(9, IssuerAndDescendants) };
    let other = crate::passes::adapter_erase::erase_rows_direct(&mut writer, keys).await.unwrap_err();
    assert_eq!(other.code, "rtdb/idempotency-key", "keys under the predicate's key");
}

#[tokio::test]
async fn an_adapter_erase_past_the_erase_backlog_is_overloaded_on_erase_until_the_erase_job_covers_the_waiting_ones() {
    use rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let storage = cell.storage_with_options(|options| options.erase_backlog = 1);
    let mut writer = cell.logs.with_storage(storage).writer(DATABASE, 1).await.unwrap();
    put_adapter_key(&mut writer, 1, b"one").await;
    put_adapter_key(&mut writer, 6, b"two").await;
    put_adapter_key(&mut writer, 7, b"three").await;
    writer.apply_transaction(&erasable(2)).await.unwrap();
    let erase = |retry, key: &[u8]| rtdb_tx::adapter_erase::EraseRows {
        selector: rtdb_tx::adapter_erase::EraseSelector::Keys(vec![rtdb_tx::adapter_erase::EraseKey::Bytes(key.to_vec())]),
        ..adapter_erase(retry, IssuerAndDescendants)
    };
    crate::passes::adapter_erase::erase_rows_direct(&mut writer, erase(3, b"one")).await.unwrap();
    crate::passes::adapter_erase::erase_rows_direct(&mut writer, erase(4, b"two")).await.unwrap();
    let error = crate::passes::adapter_erase::erase_rows_direct(&mut writer, erase(5, b"three")).await.unwrap_err();
    assert_eq!((error.category, error.code.as_str()), (AnomalyCategory::Busy, rtdb_fold_persisted::ledger::erase_ledger::OVERLOADED_ERASE),
        "two erases wait for their erase job, above a backlog of one");

    writer.forks().retained_root(None).await.unwrap();
    Collector::over(&cell.storage).run_erasures(DATABASE).await.unwrap();
    crate::passes::adapter_erase::erase_rows_direct(&mut writer, erase(5, b"three")).await.expect("the erase job covered the waiting erases");
}

use bytes::Bytes;
use rtdb_tx::adapter_request::{self as adapter, Evidence, Guard, Key};

rtdb_testkit::byte_submission_fixture!();

#[tokio::test]
async fn an_erased_byte_table_key_reads_absent() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"subject", b"personal")]);
    submit(&mut writer, epoch, write).await;
    writer.apply_transaction(&request(2, Op::Declare { table: bytes_table(), change: rtdb_tx::transact::Declaration::Erasable })).await.unwrap();
    crate::passes::adapter_erase::erase_rows_direct(&mut writer, rtdb_tx::adapter_erase::EraseRows {
        table: bytes_table(), key: vec![9; 16], permit_digest: [7; 32],
        selector: rtdb_tx::adapter_erase::EraseSelector::Keys(vec![rtdb_tx::adapter_erase::EraseKey::Bytes(b"subject".to_vec())]), reach: rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants,
        expected_head: None,
    }).await.unwrap();

    let absent = submission(&cell, &writer, 3, vec![Guard::Absent(key(b"subject"))], vec![put_value(b"other", b"x")]);
    let applied = submit(&mut writer, epoch, absent).await;
    assert!(matches!(applied.adapter, Some(Evidence::Applied { .. })), "the erased key reads absent: {applied:?}");
}

#[tokio::test]
async fn an_erase_receipt_carries_the_exact_seal_of_the_batch_holding_its_position() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, epoch) = writer_with_history(&cell).await;
    let write = submission(&cell, &writer, 1, vec![], vec![put_value(b"subject", b"personal")]);
    submit(&mut writer, epoch, write).await;
    writer.apply_transaction(&request(2, Op::Declare { table: bytes_table(), change: rtdb_tx::transact::Declaration::Erasable })).await.unwrap();
    let erased = crate::passes::adapter_erase::erase_rows_direct(&mut writer, rtdb_tx::adapter_erase::EraseRows {
        table: bytes_table(), key: vec![9; 16], permit_digest: [7; 32],
        selector: rtdb_tx::adapter_erase::EraseSelector::Keys(vec![rtdb_tx::adapter_erase::EraseKey::Bytes(b"subject".to_vec())]), reach: rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants,
        expected_head: None,
    }).await.unwrap();
    let position = erased.basis.position();
    let rtdb_tx::adapter_erase::EraseSeal::Exact(sealed) = erased.seal.clone() else { panic!("an erase that committed is sealed exactly: {:?}", erased.seal) };
    let kept = rtdb_log::writer_seal::WriterSeal::decode(&sealed.bytes().unwrap()).unwrap();
    let seal = kept.seal.expect("an exact seal");
    assert!(seal.verifies_batch(&kept.genesis.header()), "the receipt verifies from its own genesis and seal, with nothing else");
    assert_eq!(seal.last.0, position, "of the batch the erase ends");
    let retried = crate::passes::adapter_erase::erase_rows_direct(&mut writer, rtdb_tx::adapter_erase::EraseRows {
        table: bytes_table(), key: vec![9; 16], permit_digest: [7; 32],
        selector: rtdb_tx::adapter_erase::EraseSelector::Keys(vec![rtdb_tx::adapter_erase::EraseKey::Bytes(b"subject".to_vec())]), reach: rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants,
        expected_head: None,
    }).await.unwrap();
    assert_eq!(retried.seal, erased.seal, "a retry answers the seal kept at the first answer");
}

#[tokio::test]
async fn replay_of_a_settled_erase_returns_its_outcome_after_the_head_moved_and_checks_expected_head_on_retry() {
    use rtdb_tx::adapter_erase::{EraseReach::IssuerAndDescendants, EraseRows, ExpectedHead};
    use crate::EraseRecall;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    put_adapter_key(&mut writer, 1, b"subject").await;
    writer.apply_transaction(&erasable(2)).await.unwrap();
    let before = writer.head().cut();
    let expected = Some(ExpectedHead { position: before.basis.position(), time_micros: Some(before.system_time.0) });
    let first_request = EraseRows { expected_head: expected, ..adapter_erase(9, IssuerAndDescendants) };
    let settled = crate::passes::adapter_erase::erase_rows_direct(&mut writer, first_request.clone()).await.unwrap();
    writer.apply_transaction(&put(3, 3, "head moved past the erase")).await.unwrap();
    assert!(writer.head().cut().basis.position() > settled.basis.position());

    let recalled = crate::recall_settled(cell.storage.store().as_ref(), cell.storage.domain_name(), DATABASE, &first_request).await.unwrap();
    assert_eq!(recalled, EraseRecall::Settled(settled.clone()));
    assert_eq!(crate::passes::adapter_erase::erase_rows_direct(&mut writer, first_request).await.unwrap(), settled);

    let different_head = EraseRows {
        expected_head: Some(ExpectedHead { position: before.basis.position() + 99, time_micros: Some(before.system_time.0) }),
        ..adapter_erase(9, IssuerAndDescendants)
    };
    let conflict = crate::recall_settled(cell.storage.store().as_ref(), cell.storage.domain_name(), DATABASE, &different_head).await.unwrap_err();
    assert_eq!(conflict.code, "rtdb/idempotency-key");
    let conflict = crate::passes::adapter_erase::erase_rows_direct(&mut writer, different_head).await.unwrap_err();
    assert_eq!(conflict.code, "rtdb/idempotency-key");
}
