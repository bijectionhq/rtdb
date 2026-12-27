use rtdb_value::coord::HOME_OWNER;
use logkeeper_proto::{Bucket, Condition, Objects, RegisterError, Tag, Versioning};
use rtdb_unit_store::unit_store::UnitStore;
use futures::TryStreamExt;
use rtdb_store::ObjectRead;
use std::{collections::BTreeSet, sync::atomic::Ordering};

use rtdb_keys::keyrings::UnitKeyrings;
use rtdb_tx::transact::{CatalogEffect, Cell as TxCell, Effects, Row, RowEffect, GuardedWrite, Window};
use rtdb_tx_contract::receipt::Receipt;
use rtdb_value::{error::AnomalyCategory, id::{EntityId, TableRef}, ordered::StructFields, value::Value};
use sha2::{Digest, Sha256};

use super::*;
use rtdb_erasure::{Audit, Collected, Collector, DisposalProgress, Reclamation};
use rtdb_gc::loss::LossReleaseRefusal;
use rtdb_fold_persisted::durable_roots::ForkCut;
use crate::test_support::{Cell, CHILD, DATABASE, OTHER, SIBLING, collect_all, open_leaf};

crate::pipeline::test_support::cases::writer_case_helpers!();

const COPY: Uuid = Uuid::from_u128(0x723456789abcdef0123456789abcdef0);
fn base_checkpoint(head: &rtdb_fold_persisted::head::HeadState) -> rtdb_fold_persisted::catalog::BoundedCatalog {
    head.catalog().with_head_image_with(&head.meta, &rtdb_fold_persisted::BaseHead,
        &rtdb_fold_persisted::catalog::roots::base_inventory()).unwrap()
}

/// Run the idle lease tick for a settled WriterCore without a writer actor.
pub(super) async fn end_idle_hold(writer: &WriterCore) {
    let gate = writer.seat.phase.writer().unwrap().hold_gate.as_ref().unwrap();
    assert!(!gate.has_unsettled_tail());
    if let Some(deadline) = gate.idle_deadline().await {
        writer.monotonic().sleep_until(deadline).await;
        gate.end_idle().await.unwrap();
    }
}

async fn stage_local(writer: &mut WriterCore, request: GuardedWrite) -> writer::Append {
    let claims = rtdb_token_issuer::VerifiedClaims::default();
    let planned = writer.writes().decide_one(&request, writer::TransactionOrder::Local, &claims, None, rtdb_tx_contract::premises::FreshPremises::NONE).await.unwrap();
    let writer::Planned::Append(mut write) = planned else { panic!("expected a fresh decision") };
    write.materialize_entry().unwrap();
    write
}

fn staged_docs(writer: &WriterCore, first: Version) -> Arc<rtdb_fold_persisted::live::IndexBatch> {
    let pipeline = &writer.seat.phase.serving().unwrap().pipeline;
    let mark = crate::speculation::SnapshotMark { generation: pipeline.generation(), position: first.0 - 1 };
    let (_, staged) = pipeline.staged_since(mark).unwrap();
    Arc::clone(staged[0].tables().get(&table()).unwrap().batch().unwrap())
}

#[tokio::test]
async fn promoted_group_shares_staged_rows_and_matches_replay_of_the_acknowledged_frames() {
    use rtdb_tx::log_entry::{DecodedEntry, RecordLog};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    cell.at(10_000);
    writer.apply_transaction(&put(1, 1, "prior")).await.unwrap();
    let birth = Committed::from_cold(
        DATABASE,
        writer.catalogs(),
        writer.options.adapter_receipt_retention,
        &rtdb_fold_persisted::durable_roots::ColdRoot::Empty {
            window: rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW,
            terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])),
            lost: None,
            lineage_policy: rtdb_history::lineage::LineagePolicy::Mutable,
            custody_edep: None,
        }.opened_birth().unwrap(),
    ).await.unwrap();
    let (mut replay, _) = Committed::read_head(&writer.db_log, writer.catalogs(), writer.options.adapter_receipt_retention, Some(birth))
        .await.map_err(rtdb_tx::replay::ReplayError::into_anomaly).unwrap();
    let writes = vec![
        stage_local(&mut writer, put(2, 2, "insert")).await,
        stage_local(&mut writer, put(3, 1, "update")).await,
        stage_local(&mut writer, request(4, RowEffect::Delete {
            table: table(), ids: vec![EntityId::Integer(2)], valid: None,
        })).await,
    ];
    let inserted = staged_docs(&writer, writes[0].version);
    let first = writes[0].at;
    let through = writes.last().unwrap().at;
    let epoch = writer.authority().unwrap();
    let receipts = writer.writes().commit_group(epoch, writes).await.unwrap().receipts();

    let mut frames = writer.db_log.records_for_replay(first..=through);
    let mut expected = Vec::new();
    while let Some((at, bytes)) = frames.try_next().await.unwrap() {
        let DecodedEntry { entry, charge, digest, .. } = writer.db_log.decode_charged(at, &bytes).unwrap();
        if at == first { assert!(!entry.witnessed.is_empty()); }
        let stored = u32::from_be_bytes(bytes[12..16].try_into().unwrap());
        assert_eq!(charge, u64::from(stored.max(1)));
        assert_eq!(digest, rtdb_log::segment_log::commitment::frame_digest(&bytes).unwrap());
        expected.push(replay.apply_log(&writer.db_log, at, entry, charge).await.unwrap().unwrap());
        replay.read_back(Sha256::digest(&bytes).into(), digest).unwrap();
    }
    assert_eq!(expected.len(), 3);
    assert_eq!(receipts, expected);
    let promoted = writer.state();
    assert_eq!(promoted.head, replay.head);
    assert_eq!(promoted.epoch, replay.epoch);
    assert_eq!(promoted.witnessed, replay.witnessed);
    assert_eq!(promoted.recorded_cut(), replay.recorded_cut());
    assert_eq!(promoted.retained_bytes(), replay.retained_bytes());
    assert_eq!(promoted.records, replay.records);
    assert_eq!(promoted.entry_sections, replay.entry_sections);
    assert_eq!(promoted.frame_digests(first, through).unwrap(), replay.frame_digests(first, through).unwrap());
    let actual = promoted.transactions.head();
    let expected = replay.transactions.head();
    assert_eq!(actual.cut(), expected.cut());
    assert_eq!(actual.meta.snapshots().unwrap(), expected.meta.snapshots().unwrap());
    assert_eq!(actual.meta.witnessed_lo(), expected.meta.witnessed_lo());
    assert_eq!(actual.snapshot().tx_basis(), expected.snapshot().tx_basis());
    assert_eq!(actual.live().live_batch_bytes(), expected.live().live_batch_bytes());
    assert_eq!(actual.live().batch_times(), expected.live().batch_times());
    assert_eq!(actual.live().tables().len(), expected.live().tables().len());
    for (name, rows) in actual.live().tables().iter() {
        let other = expected.live().tables().get(name).unwrap();
        assert!(rows.batches().map(|batch| batch.arrow()).eq(other.batches().map(|batch| batch.arrow())));
    }
    assert!(actual.live().tables().get(&table()).unwrap().batches().any(|batch| Arc::ptr_eq(batch, &inserted)));
    let pipeline = &writer.seat.phase.serving().unwrap().pipeline;
    assert_eq!(pipeline.in_flight(), 0);
    assert_eq!(pipeline.durable().cut(), expected.cut());
    assert_eq!(pipeline.meta().witnessed_lo(), expected.meta.witnessed_lo());
}

/// `Logkeeper.Fold.machineM_checkpoint` over `Committed`'s replay, at every split of the log: replaying to any prefix
/// `p` and continuing to any later end `p ++ q` ends where one replay to `p ++ q` ends.
#[tokio::test]
async fn replaying_to_any_prefix_then_the_rest_ends_where_one_whole_replay_ends() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let mut ends = vec![writer.state().head];
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    ends.push(writer.state().head);
    writer.apply_transaction(&put(2, 2, "second")).await.unwrap();
    ends.push(writer.state().head);
    writer.apply_transaction(&put(3, 1, "third")).await.unwrap();
    ends.push(writer.state().head);
    let retention = writer.options.adapter_receipt_retention;
    let (whole, end) = Committed::read_head(&writer.db_log, writer.catalogs(), retention, None)
        .await.map_err(rtdb_tx::replay::ReplayError::into_anomaly).unwrap();
    assert_eq!(whole.head, writer.state().head);
    assert_eq!(end.head(), whole.head.0);
    for (at, &split) in ends.iter().enumerate() {
        for &end in &ends[at..] {
            let once = Committed::read_through(&writer.db_log, writer.catalogs(), retention, end, None)
                .await.map_err(rtdb_tx::replay::ReplayError::into_anomaly).unwrap();
            let prefix = Committed::read_through(&writer.db_log, writer.catalogs(), retention, split, None)
                .await.map_err(rtdb_tx::replay::ReplayError::into_anomaly).unwrap();
            assert_eq!(prefix.head, split);
            let resumed = Committed::read_through(&writer.db_log, writer.catalogs(), retention, end, Some(prefix))
                .await.map_err(rtdb_tx::replay::ReplayError::into_anomaly).unwrap();
            assert_eq!(once.head, end);
            assert_eq!(resumed.head, once.head);
            assert_eq!((resumed.floor, resumed.log_floor), (once.floor, once.log_floor));
            assert_eq!(resumed.records.len(), once.records.len());
            assert_eq!(resumed.transactions.cut(), once.transactions.cut());
            assert_eq!(resumed.transactions.head().meta.witnessed_lo(), once.transactions.head().meta.witnessed_lo());
        }
    }
}

#[tokio::test]
async fn a_log_whose_birth_root_is_lost_is_refused_rather_than_opened_as_new() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let retention = writer.options.adapter_receipt_retention;
    let mut lost = writer.catalogs().clone();
    lost.store = rtdb_unit_store::memory::writer();
    let end = writer.state().head;
    assert!(Committed::read_through(&writer.db_log, writer.catalogs(), retention, end, None).await.is_ok());
    assert!(matches!(
        Committed::read_through(&writer.db_log, &lost, retention, end, None).await,
        Err(rtdb_tx::replay::ReplayError::Failed { .. }),
    ));
}

#[tokio::test]
async fn a_substituted_batch_leaves_the_entire_prefix_and_frames_available_for_replay() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "prior")).await.unwrap();
    let (mut prefix, _) = Committed::read_head(&writer.db_log, writer.catalogs(), writer.options.adapter_receipt_retention, None)
        .await.map_err(rtdb_tx::replay::ReplayError::into_anomaly).unwrap();
    let mut writes = [
        stage_local(&mut writer, put(2, 2, "first")).await,
        stage_local(&mut writer, put(3, 3, "last")).await,
    ];
    for write in &mut writes { write.entry.coordinates = prefix.stream; }
    let mut frames = writes.map(|write| crate::acknowledged::Frame { write, charge: 1, digest: [0; 32], commit: [0; 32] });
    frames[1].charge = 47;
    frames[1].digest = [1; 32];
    let sections = frames[0].write.entry.sections.clone();
    let last = frames[1].write.entry.sections.clone();
    let version = frames[1].write.version;
    let pipeline = &writer.seat.phase.serving().unwrap().pipeline;
    frames[1].write.version = frames[0].write.version;
    let mismatch = pipeline.apply_staged_group(
        &mut prefix, &writer.db_log, &mut frames,
    ).unwrap();
    assert!(mismatch.is_none());
    assert_eq!(frames[0].write.entry.sections, sections);
    assert_eq!(frames[1].write.entry.sections, last);
    assert_eq!((frames[1].charge, frames[1].digest), (47, [1; 32]));
    assert_eq!(prefix.head, writer.state().head);
    assert_eq!(pipeline.in_flight(), 2);
    frames[1].write.version = version;
    frames[1].write.entry.sections = sections.clone();
    let result = pipeline.apply_staged_group(
        &mut prefix, &writer.db_log, &mut frames,
    ).unwrap();
    assert!(result.is_none());
    assert_eq!(prefix.head, writer.state().head);
    assert_eq!(prefix.transactions.cut(), pipeline.durable().cut());
    assert_eq!(pipeline.in_flight(), 2);
    assert!(frames.iter().all(|frame| frame.write.entry.sections == sections));
}

#[tokio::test]
async fn a_control_in_the_last_frame_replays_the_whole_transaction_group() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let first = stage_local(&mut writer, put(1, 1, "first")).await;
    let mut last = stage_local(&mut writer, put(2, 2, "last")).await;
    let inserted = staged_docs(&writer, first.version);
    let window = Duration::from_secs(3600);
    let control = rtdb_fold_persisted::sections::HistoryWindow { micros: window.as_micros() as u64 };
    let mut sections = last.entry.sections.sections().to_vec();
    sections.push(rtdb_value::schema::Framed::encode(&control).unwrap());
    last.entry.sections = rtdb_history::Entry::new(sections).unwrap();
    // The frame carries more than the decision alone, so its header is taken from the entry.
    last.decision = None;
    let epoch = writer.authority().unwrap();
    let receipts = writer.writes().commit_group(epoch, vec![first, last]).await.unwrap().receipts();
    assert_eq!(receipts.len(), 2);
    assert_eq!(writer.history_window().unwrap(), window);
    let pipeline = &writer.seat.phase.serving().unwrap().pipeline;
    assert_eq!(pipeline.in_flight(), 0);
    assert_eq!(pipeline.meta().history_window(), window);
    let head = writer.state().transactions.head();
    assert!(!head.live().tables().get(&table()).unwrap().batches().any(|batch| Arc::ptr_eq(batch, &inserted)));
}

#[tokio::test]
async fn a_batch_over_the_unpublished_budget_is_refused_with_no_log_record() {
    let cell = Cell::with_limits(Limits { unpublished_bytes: 1, l0_files_per_table: 64 });
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let before = writer.db_log.head().await.unwrap();

    let refused = writer.apply_transaction(&put(1, 1, "too big")).await.unwrap_err();
    assert_eq!(refused.code, rtdb_budget::errors::READ_OVER_MEMORY, "no flush makes room for it");
    assert_eq!(writer.db_log.head().await.unwrap(), before);
}

#[tokio::test]
async fn a_parking_database_refuses_new_batches_with_no_log_record() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let before = writer.db_log.head().await.unwrap();
    writer.seat.phase.begin_parking().unwrap();
    assert_eq!(writer.apply_transaction(&put(1, 1, "late")).await.unwrap_err().code.name, "rtdb/parking");
    assert_eq!(writer.db_log.head().await.unwrap(), before);
}

#[tokio::test]
async fn a_physical_erase_assigns_its_time_from_keepers_and_the_predecessor() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "subject")).await.unwrap();
    let predecessor = writer.apply_transaction(&erasable(2)).await.unwrap();
    cell.at(1_000);
    writer.options.wall = rtdb_effects::manual::FixedWall::at_micros(900_000_000);
    let time = writer.seat.phase.writer().unwrap().keeper_time.witness().await.unwrap();

    let receipt = writer.apply_transaction(&erase(3, 1)).await.unwrap();
    assert_eq!(receipt.system_time, time.upper().max(predecessor.system_time.next().unwrap()));
    assert_eq!(receipt.basis.position(), predecessor.basis.position() + 1);
    let at = receipt.basis.position();
    let erasure = writer.erasure();
    assert!(erasure.recorded_deadline(at, receipt.system_time).await.is_ok());
    for (position, time) in [(at + 1, receipt.system_time), (at, predecessor.system_time)] {
        assert_eq!(erasure.recorded_deadline(position, time).await.unwrap_err().code,
            rtdb_fold_core::errors::ERASED_SINCE_BASIS);
    }
    assert_eq!(receipt.erasure, rtdb_history::erasure_time::legal_erase_by(receipt.system_time));
}

/// A native erase names its rows by id, which its kept fingerprint would confirm, so its receipt is withheld: every retry of
/// its key learns the position, whichever row it names.
#[tokio::test]
async fn an_armed_erase_retry_is_answered_before_parking_refuses_admission() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "subject")).await.unwrap();
    writer.apply_transaction(&erasable(2)).await.unwrap();
    let decision = cell.erase(&mut writer, &erase(3, 1)).await.unwrap();
    assert_eq!(decision.erasure, rtdb_history::erasure_time::legal_erase_by(decision.system_time));

    let head = writer.db_log.head().await.unwrap();
    writer.seat.phase.begin_parking().unwrap();
    let withheld = rtdb_tx::ledger::retry_unverifiable(decision.basis.position()).kind;
    for row in [1, 2] {
        assert_eq!(cell.erase(&mut writer, &erase(3, row)).await.unwrap_err().kind, withheld);
    }
    assert_eq!(writer.db_log.head().await.unwrap(), head);
}

#[tokio::test]
async fn placed_untimed_row_writes_assign_time_from_keepers_and_the_predecessor() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    cell.at(1_000);
    writer.options.wall = rtdb_effects::manual::FixedWall::at_micros(900_000_000);
    let predecessor = writer.durable_transactions().unwrap().cut();
    let time = writer.seat.phase.writer().unwrap().keeper_time.witness().await.unwrap();
    let expected = if predecessor.basis.position() == 0 {
        time.upper()
    } else {
        time.upper().max(predecessor.system_time.next().unwrap())
    };

    let first = writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    let second = writer.apply_transaction(&put(2, 2, "second")).await.unwrap();

    assert_eq!(first.system_time, expected);
    assert_eq!(second.system_time, expected.next().unwrap());
    assert_eq!(second.basis.position(), first.basis.position() + 1);
}

#[tokio::test]
async fn a_resolved_intent_uses_keeper_time_and_replays_before_parking_refuses_admission() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    cell.at(1_000);
    writer.options.wall = rtdb_effects::manual::FixedWall::at_micros(900_000_000);
    let predecessor = writer.durable_transactions().unwrap().cut();
    let time = writer.seat.phase.writer().unwrap().keeper_time.witness().await.unwrap();
    let expected = if predecessor.basis.position() == 0 {
        time.upper()
    } else {
        time.upper().max(predecessor.system_time.next().unwrap())
    };

    let resolved = |body: &str, fingerprint| GuardedWrite {
        request_digest: Some(fingerprint),
        ..put(1, 1, body)
    };
    let receipt = writer.apply_transaction(&resolved("first", [9; 32])).await.unwrap();
    assert_eq!(receipt.system_time, expected);

    let head = writer.db_log.head().await.unwrap();
    writer.seat.phase.begin_parking().unwrap();
    assert_eq!(
        writer.apply_transaction(&resolved("resolved again", [9; 32])).await.unwrap(),
        Receipt { replayed: true, ..receipt }
    );
    let conflict = writer.apply_transaction(&resolved("another intent", [8; 32])).await.unwrap_err();
    assert_eq!(conflict.code.name, "rtdb/idempotency-key");
    assert_eq!(writer.db_log.head().await.unwrap(), head);
}

/// How far a keeper's clock may run ahead, in microseconds: what a witness proves to have passed lies this far behind the reading.
pub(crate) const CLOCK_BOUND: i64 = 1_500_000;
/// How far a keeper's clock may run behind: a write is stamped this far ahead of the reading.
pub(crate) const CLOCK_LAG: i64 = 500_000;

#[tokio::test]
async fn placed_row_write_waits_for_the_witnessed_not_before_bound() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    cell.at(1_000);
    writer.options.wall = rtdb_effects::manual::FixedWall::at_micros(900_000_000);
    let mut request = put(1, 1, "ready");
    request.window.not_before = Some(Timestamp(2_000));
    let before = writer.db_log.head().await.unwrap();

    let pending = writer.apply_transaction(&request).await.unwrap_err();
    assert_eq!(pending.code.name, "rtdb/window-pending");
    assert_eq!(writer.db_log.head().await.unwrap(), before);
    assert_eq!(writer.writes().tx_status(&request.key).await.unwrap_err().code.name, "rtdb/unknown-transaction");

    cell.at(2_000 + CLOCK_BOUND);
    let applied = writer.apply_transaction(&request).await.unwrap();
    assert!(matches!(&applied.outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then));
    let retry = writer.apply_transaction(&request).await.unwrap();
    assert_eq!(retry, Receipt { replayed: true, ..applied });
}

#[tokio::test]
async fn decide_group_respects_witnessed_not_before_without_taking_a_position() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut database = cell.writer(DATABASE, 1).await;
    cell.at(1_000);
    database.options.wall = rtdb_effects::manual::FixedWall::at_micros(900_000_000);
    let head_before = database.head().cut().basis.position();
    let writer = WriterHandle::new(database);

    let mut request = put(7, 7, "batched-not-before");
    request.window.not_before = Some(Timestamp(2_500));

    let pending = writer.transact(request.clone()).await.unwrap_err();
    assert_eq!(pending.code.name, "rtdb/window-pending");
    assert_eq!(pending.category(), AnomalyCategory::Busy);
    assert_eq!(pending.retry_after(), Some(std::time::Duration::from_micros(1_500 + CLOCK_BOUND as u64)));
    assert_eq!(writer.applied_head().await.unwrap().cut().basis.position(), head_before);
    assert_eq!(writer.tx_status(&request.key).await.unwrap_err().code.name, "rtdb/unknown-transaction");

    cell.at(2_500 + CLOCK_BOUND);
    let applied = writer.transact(request.clone()).await.unwrap();
    assert!(matches!(&applied.outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then));
    assert!(applied.system_time >= Timestamp(2_500));
    let replayed = writer.transact(request).await.unwrap();
    assert_eq!(replayed, Receipt { replayed: true, ..applied });
}

#[tokio::test]
async fn placed_writer_advances_the_replayed_system_time_after_clock_regression() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut first = cell.writer(DATABASE, 1).await;
    cell.at(1_000);
    let prior = first.apply_transaction(&put(1, 1, "first")).await.unwrap();

    cell.time.store(500, std::sync::atomic::Ordering::SeqCst);
    let mut successor = cell.writer(DATABASE, 2).await;
    let expected = prior.system_time.next().unwrap();
    let applied = successor.apply_transaction(&put(2, 2, "successor")).await;
    assert!(matches!(&applied, Ok(receipt) if receipt.system_time == expected),
        "the successor's receipt must advance the applied system time: {applied:?}");
    let receipt = applied.unwrap();
    let reader = cell.reader(DATABASE).await;
    assert_eq!(reader.head().cut().basis, receipt.basis);
    assert_eq!(reader.head().cut().system_time, expected);
}

#[tokio::test]
async fn a_flush_cut_publishes_the_time_of_a_batch_without_rows() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let head = writer.head();
    let key = rtdb_value::position::TransactionKey {
        tx_id: rtdb_value::position::TxId(41),
        system_time: Timestamp(10),
    };
    let staged = rtdb_fold_persisted::live::StagedWrite::new(key, head.live().latest_completed_tx(), Default::default())
        .unwrap();
    let live = head.live().apply(&staged).unwrap();
    let head = HeadState::from_parts(head.catalog().as_ref().clone(), Arc::clone(&head.meta), live, head.snapshot().lineage_keys().clone()).unwrap();

    assert!(head.live().last_writes().is_empty());
    assert!(writer.flush_cut.due(&head, key.system_time, super::flush::Trigger::Park));
    let upload = super::flush::CutUpload::new(
        rtdb_frame_evidence::frame_header::FrameCoordinates::aligned(40),
        Version(42),
        Some(head.live().freeze(key).unwrap()),
        &head,
        &writer.erasure_reader.reading().unwrap(),
        writer.flush_read().publications().unwrap(),
        rtdb_budget::memory::MemoryBudget::new(1 << 20),
        Arc::clone(&writer.store),
        DATABASE,
    ).unwrap();
    let uploaded = upload.upload().await.unwrap();
    assert_eq!(uploaded.frontier, 42);
    let [(record, _)] = uploaded.publications.as_slice() else {
        panic!("expected one batch-time publication");
    };
    let claims = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref()).log_tail_claims(DATABASE).await.unwrap();
    let keys = super::flush::published_keys(record).unwrap();
    assert!(!keys.is_empty());
    for key in keys {
        assert!(claims.iter().any(|claim| claim.object == key && matches!(claim.claimant,
            rtdb_unit_store::publication::claims::Claimant::LogTail { position: 2, projected: rtdb_value::coord::Version(0) })));
    }
    assert_eq!(head.with_staged_allocations().unwrap().published_table(record).unwrap(), &TableRef::new("rtdb", "batches"));
}

#[tokio::test]
async fn a_flush_cut_publishes_the_live_rows_and_a_fresh_database_opens_from_its_root() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    let last = writer.apply_transaction(&put(2, 2, "second")).await.unwrap();

    let root_published = writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    assert!(writer.head().live().last_writes().is_empty(), "read-back absorbed the flushed rows");
    assert_eq!(writer.flush_writer().flush().await.unwrap(), None, "nothing is left to cut");

    let published = writer.state().newest_root().cloned().expect("the flush published a root");
    assert_eq!(published.at, root_published);

    let reader = cell.reader(DATABASE).await;
    assert_eq!(reader.head().cut().basis, last.basis);
    let opened = reader.state().root.clone().expect("the database opens from a root");
    assert_eq!((opened.root_publish.through, opened.root), (published.root_publish.through, published.root));
}

#[tokio::test]
async fn a_write_whose_types_no_page_can_hold_is_refused_and_the_table_still_flushes() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    // Each width is a type of its own, so every row adds one leg to the union that is the column's type.
    let typed = |width: u8| {
        let mut request = put(width, i64::from(width), "");
        let RowEffect::Put { rows, .. } = &mut request.then.rows[0] else { unreachable!("a put") };
        rows[0].cells = StructFields::from([("v".into(), TxCell::Value(Value::FixedSizeBinary(vec![1; usize::from(width)])))]);
        request
    };
    for width in 1..=127 { writer.apply_transaction(&typed(width)).await.unwrap(); }
    let refused = writer.apply_transaction(&typed(128)).await.unwrap_err();
    assert_eq!(refused.code.name, "rtdb/too-many-union-legs", "{refused:?}");

    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let refused = writer.apply_transaction(&typed(128)).await.unwrap_err();
    assert_eq!(refused.code.name, "rtdb/too-many-union-legs", "a compaction joins the flushed types: {refused:?}");
}

#[tokio::test]
async fn jobs_and_leases_name_the_newest_published_root_not_the_one_the_database_opened_from() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    let first = writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let job = writer.flush_read().job_root().expect("a flushed writer plans jobs at its published root");
    writer.apply_transaction(&put(2, 2, "second")).await.unwrap();
    let second = writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    assert_ne!(first, second);
    let newest = writer.state().newest_root().cloned().unwrap();
    assert_eq!(newest.at, second);
    let later = writer.flush_read().job_root().unwrap();
    assert_eq!((later.through, later.digest), (newest.root_publish.through.0, newest.root_publish.root));
    assert_ne!(later.digest, job.digest, "a later RootPublish advances the job root");
}

#[tokio::test]
async fn reopening_across_flush_controls_matches_the_uninterrupted_rows_and_receipts() {
    use rtdb_catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_persisted::persisted::ReadKey;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let original = put(1, 1, "authorized");
    let terminal = put(2, 1, "closed");
    cell.reach(100);
    let early = writer.apply_transaction(&original).await.unwrap();
    let publication = writer.flush_writer().flush().await.unwrap().unwrap();
    cell.reach(200);
    let late = writer.apply_transaction(&terminal).await.unwrap();
    let mut reader = cell.reader(DATABASE).await;
    let root = reader.state().root.as_ref().unwrap();
    assert!(root.at < publication && publication < reader.state().head);
    assert_eq!(reader.state().head, writer.state().head);
    assert_eq!(reader.head().snapshot().tx_basis(), writer.head().snapshot().tx_basis());
    let table = table();
    let head = writer.head();
    let iid = head.snapshot().iids(&table).of(&EntityId::Integer(1));
    let keys = BTreeSet::from([ReadKey::Point { table: table.clone(), iid }]);
    let budget = UnpublishedBudget::new(Limits { unpublished_bytes: 1 << 20, l0_files_per_table: u32::MAX }).unwrap();
    let mut admission = budget.admit(0, 0).unwrap();
    let uninterrupted = rtdb_fold_persisted::persisted::prefetch(&head, &writer.buffers, &keys, head.cut(), &mut admission).await.unwrap();
    let opened = reader.head();
    let mut admission = budget.admit(0, 0).unwrap();
    let recovered = rtdb_fold_persisted::persisted::prefetch(&opened, &reader.buffers, &keys, opened.cut(), &mut admission).await.unwrap();
    assert_eq!(recovered.point(&table, iid).unwrap().len(), 2);
    assert_eq!(recovered.point(&table, iid).unwrap(), uninterrupted.point(&table, iid).unwrap());
    for (request, receipt) in [(&original, early), (&terminal, late)] {
        let observed = reader.writes().tx_status(&request.key).await.unwrap();
        assert_eq!((observed.basis, observed.system_time), (receipt.basis, receipt.system_time));
        let retry = writer.apply_transaction(request).await.unwrap();
        assert!(retry.replayed);
        assert_eq!(retry.basis, observed.basis);
    }
    assert_eq!(reader.state().head, writer.state().head);
}

#[tokio::test]
async fn rows_after_the_root_replay_from_the_log_into_the_live_index() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let tail = writer.apply_transaction(&put(2, 2, "tail")).await.unwrap();

    let reader = cell.reader(DATABASE).await;
    assert_eq!(reader.head().cut().basis, tail.basis);
    let head = reader.head();
    let live = head.live().last_writes();
    assert!(live.contains_key(&table()));
    assert!(live.values().all(|key| key == &live[&table()]), "only the tail batch is live");
}

/// The writer read all 65 versions of the row to decide the last record. Every replay reads them again.
#[tokio::test]
async fn a_record_that_the_writer_ordered_replays_however_much_it_reads() {
    use rtdb_fold_persisted::meta::IndexDefinition;
    use rtdb_tx::transact::Declaration;

    const LIMIT: u64 = 512 << 20;
    let mut cell = Cell::with_limits(rtdb_catalog::Limits { unpublished_bytes: LIMIT, l0_files_per_table: 64 });
    cell.logs = cell.logs.clone().with_limits(rtdb_log::CellLimits::from_quiet_ms(100, LIMIT, 4 << 20));
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let version = |key: u8, text: &str| request(key, RowEffect::Put {
        table: table(),
        rows: vec![Row {
            id: EntityId::Integer(1), valid: None,
            cells: StructFields::from([
                ("tag".into(), TxCell::Value(Value::I64(i64::from(key)))), ("text".into(), TxCell::Value(Value::Utf8(text.into()))),
            ]),
        }],
        if_absent: false,
    });
    writer.apply_transaction(&version(1, "first")).await.unwrap();
    writer.apply_transaction(&request(2, CatalogEffect::Declare {
        table: table(),
        change: Declaration::Index(IndexDefinition { name: "by_tag".into(), column: "tag".into(), additional_columns: Vec::new() }),
    })).await.unwrap();
    let text = "x".repeat(1 << 20);
    for key in 3..68 {
        writer.apply_transaction(&version(key, &text)).await.unwrap();
    }
    let last = writer.apply_transaction(&version(68, "last")).await.unwrap();
    drop(writer);

    assert_eq!(cell.reader(DATABASE).await.head().cut().basis, last.basis);
    let mut reopened = cell.writer(DATABASE, 2).await;
    assert_eq!(reopened.head().cut().basis, last.basis);
    reopened.apply_transaction(&version(69, "after")).await.unwrap();
}

/// An erase of a row holds none of its history, and the settings of the node do not refuse it.
#[tokio::test]
async fn a_row_whose_history_is_above_the_limits_of_the_node_is_erased() {
    use rtdb_fold_persisted::meta::IndexDefinition;
    use rtdb_tx::transact::Declaration;

    const LIMIT: u64 = 512 << 20;
    let mut cell = Cell::with_limits(rtdb_catalog::Limits { unpublished_bytes: LIMIT, l0_files_per_table: 64 });
    cell.logs = cell.logs.clone().with_limits(rtdb_log::CellLimits::from_quiet_ms(100, LIMIT, 4 << 20));
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let text = "x".repeat(1 << 20);
    for key in 1..41 {
        writer.apply_transaction(&request(key, RowEffect::Put {
            table: table(),
            rows: vec![Row {
                id: EntityId::Integer(1), valid: None,
                cells: StructFields::from([
                    ("tag".into(), TxCell::Value(Value::I64(i64::from(key)))), ("text".into(), TxCell::Value(Value::Utf8(text.clone()))),
                ]),
            }],
            if_absent: false,
        })).await.unwrap();
    }
    writer.apply_transaction(&request(41, CatalogEffect::Declare {
        table: table(),
        change: Declaration::Index(IndexDefinition { name: "by_tag".into(), column: "tag".into(), additional_columns: Vec::new() }),
    })).await.unwrap();
    writer.flush_writer().flush().await.unwrap().unwrap();

    let small = rtdb_catalog::Limits { unpublished_bytes: 8 << 20, l0_files_per_table: 0 };
    writer.write_state.unpublished = rtdb_catalog::UnpublishedBudget::new(small).unwrap();
    writer.options.memory = rtdb_budget::memory::MemoryBudget::new(64 << 20);
    let erased = writer.apply_transaction(&request(42, RowEffect::Erase {
        table: table(), ids: vec![EntityId::Integer(1)], permit_digest: None,
    })).await.unwrap();
    assert!(erased.erasure.is_some());
    assert_eq!(writer.options.memory.used_bytes(), 0, "the reads are given back");
    assert!(writer.options.memory.peak_bytes() < 16 << 20, "no read held the history: {}", writer.options.memory.peak_bytes());
    drop(writer);

    let reopened = cell.writer(DATABASE, 2).await;
    assert_eq!(reopened.head().cut().basis, erased.basis);
    let head = reopened.head();
    let iid = head.snapshot().iids(&table()).of(&EntityId::Integer(1));
    let keys = std::collections::BTreeSet::from([rtdb_fold_persisted::persisted::ReadKey::Point { table: table(), iid }]);
    let mut admission = rtdb_fold_persisted::persisted::replay_admission().unwrap();
    let reads = rtdb_fold_persisted::persisted::prefetch(&head, &reopened.buffers(), &keys, head.cut(), &mut admission).await.unwrap();
    let events = reads.point(&table(), iid).unwrap();
    assert!(matches!(events.first().unwrap().operation, rtdb_format::event::StoredOperation::Erase), "nothing stands above the erase");
}

#[tokio::test]
async fn an_erase_without_unpublished_room_flushes_in_its_own_turn() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let text = "x".repeat(64 << 10);
    writer.apply_transaction(&put(1, 1, &text)).await.unwrap();
    writer.apply_transaction(&put(2, 2, &text)).await.unwrap();
    cell.pass_writes_of(&writer);
    let live = writer.write_state.unpublished.unpublished();
    let full = rtdb_catalog::UnpublishedBudget::new(rtdb_catalog::Limits { unpublished_bytes: live, l0_files_per_table: 64 }).unwrap();
    full.set_live(live);
    writer.write_state.unpublished = full;
    let pipeline = crate::WriterHandle::new(writer);

    let refused = pipeline.transact(put(3, 3, "late")).await.unwrap_err();
    assert_eq!(refused.code.name, "rtdb/overloaded-unpublished-bytes");
    let erased = pipeline.transact(request(4, RowEffect::Erase {
        table: table(), ids: vec![EntityId::Integer(1)], permit_digest: None,
    })).await.unwrap();
    assert!(erased.erasure.is_some());
    assert!(pipeline.inspect(move |db| db.write_state.unpublished.unpublished() < live).await, "the flush made room");
    pipeline.transact(put(5, 5, "later")).await.unwrap();
}

#[tokio::test]
async fn successive_cuts_within_one_segment_trim_nothing() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "a")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().unwrap();
    assert_eq!(writer.retained_floor(), Some(Lsn(1)));
    writer.apply_transaction(&put(2, 2, "b")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().unwrap();
    assert_eq!(writer.retained_floor(), Some(Lsn(1)), "only a whole segment drops, under a covering checkpoint");
}

#[tokio::test]
async fn a_fresh_challenge_is_answered_by_the_keepers_now_never_by_the_last_appends_witness() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "witnessed")).await.unwrap();
    assert!(writer.seat.witnessed.latest_safe_lower().is_some_and(|append| append.as_micros() < 5_000));

    cell.logs.set_time(5_000);
    let keepers = writer.seat.phase.writer().unwrap().keeper_time.clone();
    let signed = keepers.witness().await.unwrap();
    assert_eq!((signed.lower(), signed.upper()), (Timestamp(5_000 - CLOCK_BOUND), Timestamp(5_000 + CLOCK_LAG)));
}

#[tokio::test]
async fn park_leaves_no_live_rows_and_a_successor_opens_from_the_parked_root() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let last = writer.apply_transaction(&put(1, 1, "parked")).await.unwrap();

    let parked = writer.flush_writer().park().await.unwrap();
    assert!(parked.through.0 > last.basis.position(), "the parked root covers the write and the publications after it");
    assert_eq!(parked.through.0 + 1, parked.publish_at.0);
    assert_eq!(writer.retained_floor(), Some(Lsn(1)), "a park trims nothing: its segment goes whole, under the parked root's checkpoint");
    assert!(writer.head().live().last_writes().is_empty());
    assert!(!writer.seat.phase.parking(), "admission reopens once parking returns");

    let mut woken = cell.writer(DATABASE, 2).await;
    assert!(woken.head().live().last_writes().is_empty());
    assert_eq!(woken.head().cut().basis, last.basis);
    // The parked root lies above every frame that carried a witness, so only its head still knows the bound.
    let bound = woken.head().meta.witnessed_lo().expect("the parked root holds the bound of its log");
    let resumed = woken.seat.witnessed.latest_safe_lower().expect("the writer goes on from that bound");
    assert!(resumed.as_micros() >= bound.0, "a takeover forgets no time that the head has folded");
    woken.apply_transaction(&put(2, 2, "after wake")).await.unwrap();
    assert!(woken.flush_writer().flush().await.unwrap().is_some());
}

/// An erase waits for every claim on an unnamed object that can hold a row, so a writer that lives on must not leave one
/// whose claim has no end.
#[tokio::test]
async fn every_claim_on_an_upload_that_can_hold_a_row_has_an_end() {
    use rtdb_unit_store::{publication::claims::Claimant, unit_name::KeyFamily};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().unwrap();
    writer.apply_transaction(&put(2, 2, "parked")).await.unwrap();
    writer.flush_writer().park().await.unwrap();

    let claims = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref()).claims(DATABASE).await.unwrap();
    let mut leased = 0;
    for claim in claims.values().flatten() {
        let rows = matches!(KeyFamily::of(&claim.object).unwrap(),
            KeyFamily::Object | KeyFamily::CatalogPage | KeyFamily::ErasurePatch);
        if let Claimant::WriterEpoch { epoch: rtdb_value::coord::WriterEpoch(1..), expires, .. } = claim.claimant && rows {
            assert_ne!(expires, 0, "{} is claimed for the life of its writer", claim.object);
            leased += 1;
        }
    }
    assert!(leased > 0);
}

#[tokio::test]
async fn park_can_publish_an_empty_database() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let empty = writer.head().cut();

    let parked = writer.flush_writer().park().await.unwrap();
    assert_eq!(parked.through.0 + 1, parked.publish_at.0);

    let mut woken = cell.writer(DATABASE, 2).await;
    assert_eq!(woken.head().cut(), empty);
}

#[tokio::test]
async fn a_successor_fences_the_previous_writer_out_of_the_log() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut first = cell.writer(DATABASE, 1).await;
    first.apply_transaction(&put(1, 1, "before")).await.unwrap();

    let mut second = cell.writer(DATABASE, 2).await;
    assert!(first.apply_transaction(&put(2, 2, "denied")).await.is_err(), "the fenced writer appends nothing");
    second.apply_transaction(&put(3, 3, "after")).await.unwrap();
}

#[tokio::test]
async fn a_fenced_old_segment_never_answers_the_exact_head() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut first = cell.writer(DATABASE, 1).await;
    first.apply_transaction(&put(1, 1, "before")).await.unwrap();
    let fenced_at = first.db_log.head().await.unwrap();
    let mut second = cell.writer(DATABASE, 2).await;
    let after = second.apply_transaction(&put(3, 3, "after")).await.unwrap();

    assert!(matches!(first.db_log.fresh_head().await.unwrap(), rtdb_log::segment_log::FreshHead::Fenced));
    assert!(first.db_log.head().await.is_err());
    let log = first.db_log.seat().unwrap().log.clone();
    let probe = rtdb_log::FreshProbe::new(log);
    let head = probe.quorum_head().await.unwrap();
    assert!(head.head >= Lsn(after.basis.position()) && head.head > fenced_at, "the successor's head, never {fenced_at:?}");
}



#[tokio::test]
async fn a_fork_child_writes_from_the_pinned_parent_root_and_the_parent_is_unaffected() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let forked = parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    assert_eq!(at, forked.basis.position(), "the pinned root covers the committed tip, the write");
    parent.apply_transaction(&put(2, 2, "parent only")).await.unwrap();

    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    assert_eq!(child.state().forked.map(|(parent, pin)| (parent, pin.root_lsn.0, pin.root)), Some((DATABASE, at, root)));
    assert_eq!(child.head().cut().basis.position(), at);
    child.apply_transaction(&put(3, 3, "child only")).await.unwrap();
    child.flush_writer().park().await.unwrap();

    let mut reopened = cell.writer(CHILD, 2).await;
    assert!(reopened.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.is_ok(), "the inherited row survives the child's own cut");
    assert!(reopened.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap()).await.is_ok(), "the child's row is in its own root");
    assert!(reopened.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap()).await.is_err(), "the parent's later row is not the child's");
    assert!(parent.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap()).await.is_err(), "the child's row is not the parent's");
    assert!(parent.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap()).await.is_ok());

    // The parent goes, and only the child's registered roots name the inherited pages.
    let parked = parent.seat_lifecycle().park_cold().await.unwrap();
    parent.seat_lifecycle().seal_parked(parked).await.unwrap();
    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), cell.end(DATABASE).await).await.unwrap();
    collect_all(&cell).await;
    cell.at(10 + 60_000_005);
    collect_all(&cell).await;
    let mut reader = cell.reader(CHILD).await;
    assert!(reader.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.is_ok(), "collection kept the parent pages the child names");
}

#[tokio::test]
async fn a_fork_child_starts_from_the_parents_history_floor_at_the_pin() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.set_history_window(Duration::from_micros(1)).await.unwrap();
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    let floor = parent.history_floor().unwrap();
    assert!(floor > Timestamp::MIN, "the narrowed window put the parent's floor just below its root");

    cell.child(DATABASE, at, root).await;
    assert_eq!(cell.writer(CHILD, 1).await.history_floor().unwrap(), floor);
    assert_eq!(cell.reader(CHILD).await.history_floor().unwrap(), floor, "a follower of the child opens at the same floor");
}

#[tokio::test]
async fn a_fork_child_born_with_a_narrower_window_than_its_parents_publishes_under_its_own() {
    let day = Duration::from_secs(86_400);
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.set_history_window(rtdb_history::history_pin::MAX_HISTORY_WINDOW).await.unwrap();
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    let floor = parent.history_floor().unwrap();

    cell.logs.bear_fork(CHILD, DATABASE, at, root, ForkCut::Head, day).await.unwrap();
    let mut child = cell.writer(CHILD, 1).await;
    assert_eq!(child.history_window().unwrap(), day, "the fork root's window, not the parent's folded 35 days");
    assert_eq!(child.history_floor().unwrap(), floor, "the child opens at the parent's floor at the pin");
    child.apply_transaction(&put(2, 2, "child only")).await.unwrap();
    child.flush_writer().flush().await.unwrap().expect("live rows are due");
    let through = child.state().root_publishes.clone().unwrap().1.root_publish.t_through;
    let micros = |window: Duration| i64::try_from(window.as_micros()).unwrap();
    assert_eq!(child.history_floor().unwrap(), Timestamp(through.0 - micros(day)),
        "the child's first root trails by its birth window, with no window record of its own");
}

#[tokio::test]
async fn a_database_born_with_a_one_day_window_has_a_one_day_floor_from_its_first_cut() {
    let day = Duration::from_secs(86_400);
    let cell = Cell::new();
    cell.logs.create_windowed(DATABASE, day).await.unwrap();
    let mut writer = cell.writer(DATABASE, 1).await;
    assert_eq!(writer.history_window().unwrap(), day, "the window is folded before the first record");
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let through = writer.state().root_publishes.clone().unwrap().1.root_publish.t_through;
    assert_eq!(writer.history_floor().unwrap(), Timestamp(through.0 - i64::try_from(day.as_micros()).unwrap()),
        "the first cut's floor trails by the birth window, not the 7-day default");
    assert_eq!(cell.reader(DATABASE).await.history_floor().unwrap(), writer.history_floor().unwrap(), "a follower folds the same birth window");
}

#[tokio::test]
async fn a_birth_window_out_of_bounds_is_refused_and_nothing_is_created() {
    let cell = Cell::new();
    for window in [Duration::ZERO, rtdb_history::history_pin::MAX_HISTORY_WINDOW + Duration::from_micros(1)] {
        let refused = cell.logs.create_windowed(DATABASE, window).await.unwrap_err();
        assert_eq!(refused.code.name, "rtdb.multi/history-window");
        assert!(cell.logs.head(DATABASE).await.is_err(), "no head was created");
        assert!(rtdb_fold_persisted::durable_roots::newest_cold(cell.store.as_ref(), DATABASE).await.unwrap().is_none(), "no root object was written");
    }
}

#[tokio::test]
async fn a_grandchild_keeps_its_disposed_ancestors_keyrings_while_its_root_reaches_their_files() {
    const GRANDCHILD: Uuid = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);
    let cell = Cell::new();
    let live = |cell: &Cell, rings: std::collections::BTreeSet<rtdb_keys::names::KeyringId>| {
        let keyrings = Arc::clone(&cell.keyrings);
        async move {
            let mut live = 0;
            for ring in rings {
                if keyrings.recorded_objects(ring).await.unwrap().is_some() { live += 1; }
            }
            live
        }
    };
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "inherited twice")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    let parents: std::collections::BTreeSet<_> = unit_rings(&cell).await.into_values().collect();
    assert!(!parents.is_empty(), "the parent sealed its root's files under keyrings");
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.apply_transaction(&put(2, 2, "child")).await.unwrap();
    let (child_at, child_root) = child.forks().retained_root(None).await.unwrap();
    cell.child_for(GRANDCHILD, CHILD, child_at, child_root).await;
    let mut grandchild = cell.writer(GRANDCHILD, 1).await;
    grandchild.apply_transaction(&put(3, 3, "grandchild")).await.unwrap();
    grandchild.forks().retained_root(None).await.unwrap();

    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), cell.end(DATABASE).await).await.unwrap();
    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(CHILD), cell.end(CHILD).await).await.unwrap();
    for step in 0..3 {
        cell.at(10 + step * 60_000_005);
        collect_all(&cell).await;
    }
    assert!(live(&cell, parents.clone()).await > 0, "the grandchild's root keeps the parent's keyrings");
    let mut reader = cell.reader(GRANDCHILD).await;
    assert!(reader.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.is_ok(), "the grandchild still reads the files sealed under its ancestor's keyrings");

    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(GRANDCHILD), cell.end(GRANDCHILD).await).await.unwrap();
    for step in 3..6 {
        cell.at(10 + step * 60_000_005);
        collect_all(&cell).await;
    }
    assert_eq!(live(&cell, parents).await, 0, "once no walked root reaches their objects, the ancestor's keyrings are retired");
}

#[tokio::test]
async fn a_disposed_parent_keeps_what_a_live_child_pins_until_the_child_goes_and_collection_runs() {
    use futures::TryStreamExt as _;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    rtdb_lineage::lineage::open_birth_edge(cell.store.as_ref(), DATABASE, CHILD, 0, Uuid::from_u128(1), i64::MAX, Some((at, root))).await.unwrap();
    let pinned: Vec<_> = rtdb_fold_persisted::catalog::reachable_index_pages(
        rtdb_catalog::page_names::root_ref(DATABASE, rtdb_value::coord::Lsn(at), root),
        cell.units(), cell.storage.object_names(DATABASE).await.unwrap(),
        rtdb_fold_persisted::catalog::PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
        &rtdb_fold_persisted::BaseHead,
    ).try_collect().await.unwrap();
    assert!(!pinned.is_empty());

    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), cell.end(DATABASE).await).await.unwrap();
    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), cell.end(DATABASE).await).await.unwrap();
    for key in pinned {
        cell.store.head_fresh(&key).await.unwrap();
    }

    cell.child(DATABASE, at, root).await;
    rtdb_lineage::lineage::close_edge(cell.store.as_ref(), DATABASE, CHILD).await.unwrap();
    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(CHILD), cell.end(CHILD).await).await.unwrap();
    collect_all(&cell).await;
    cell.at(10 + 60_000_005);
    collect_all(&cell).await;
    cell.at(10 + 120_000_010);
    collect_all(&cell).await;
    assert!(listed(&cell, "catalog").await.is_empty());
}

#[tokio::test]
async fn original_receipt_directory_confirms_a_remote_claim_and_replays_only_its_slot() {
    use {rtdb_domain::scope::DecisionScope, rtdb_value::id::Place};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let before = cell.storage.receipt_directory(cell.logs.observer(DATABASE)).await.unwrap();
    let namespace = [4; 32];
    let lookup_key = rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap();
    assert!(before.lookup(&lookup_key, namespace, Place::Home, None).await.unwrap().is_none());
    let visibility = DecisionScope::unrestricted();
    let order = writer::TransactionOrder::Admitted(&visibility, Some(namespace));
    let written = writer.apply_serial_transaction(&put(1, 1, "original"), order, rtdb_tx_contract::premises::FreshPremises::NONE).await.unwrap().into_receipt();
    let after = cell.storage.receipt_directory(cell.logs.observer(DATABASE)).await.unwrap();
    assert!(after.position() > before.position());
    let replay = after.lookup(&lookup_key, namespace, Place::Home, None).await.unwrap().unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.basis, written.basis);
    assert!(after.lookup(&lookup_key, [5; 32], Place::Home, None).await.unwrap().is_none());
    assert!(cell.storage.receipt_directory(cell.logs.observer(OTHER)).await.is_err());
}

#[tokio::test]
async fn a_recorded_write_is_told_from_another_request_under_its_key_without_a_decision() {
    use rtdb_tx_contract::receipt::ReceiptMatch;
    use {rtdb_domain::scope::DecisionScope, rtdb_value::id::Place};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let namespace = [4; 32];
    let visibility = DecisionScope::unrestricted();
    let order = writer::TransactionOrder::Admitted(&visibility, Some(namespace));
    let written = writer.apply_serial_transaction(&put(1, 1, "original"), order, rtdb_tx_contract::premises::FreshPremises::NONE).await.unwrap().into_receipt();
    let before = writer.head().cut();
    let asked = |request: &GuardedWrite| ReceiptMatch::WriteFingerprint(request.recorded_fingerprint(Place::Home).unwrap());
    let (same, other) = (put(1, 1, "original"), put(1, 1, "changed"));
    let answer = writer.writes().anchored_receipt(&same.key, Some(namespace), Place::Home, asked(&same)).await.unwrap();
    assert_eq!(answer.basis, written.basis);
    assert_eq!(writer.writes().anchored_receipt(&other.key, Some(namespace), Place::Home, asked(&other)).await.unwrap_err().code, rtdb_tx::errors::IDEMPOTENCY_KEY);
    assert_eq!(writer.writes().anchored_receipt(&same.key, Some([5; 32]), Place::Home, asked(&same)).await.unwrap_err().code, rtdb_tx_contract::errors::UNKNOWN_TRANSACTION);
    let unused = put(2, 1, "original");
    assert_eq!(writer.writes().anchored_receipt(&unused.key, Some(namespace), Place::Home, asked(&unused)).await.unwrap_err().code, rtdb_tx_contract::errors::UNKNOWN_TRANSACTION);
    assert_eq!(writer.head().cut(), before);
}

#[tokio::test]
async fn only_a_log_that_has_ended_opens_the_last_receipt_directory() {
    use {rtdb_domain::scope::DecisionScope, rtdb_value::id::Place};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let namespace = [4; 32];
    let visibility = DecisionScope::unrestricted();
    let order = writer::TransactionOrder::Admitted(&visibility, Some(namespace));
    let written = writer.apply_serial_transaction(&put(1, 1, "original"), order, rtdb_tx_contract::premises::FreshPremises::NONE).await.unwrap().into_receipt();
    assert!(cell.storage.ended_receipt_directory(cell.logs.observer(DATABASE)).await.unwrap().is_none(), "a live log can still take a first send");
    assert!(!cell.storage.receipt_directory(cell.logs.observer(DATABASE)).await.unwrap().ended());
    drop(writer);

    cell.end(DATABASE).await;
    let last = cell.storage.ended_receipt_directory(cell.logs.observer(DATABASE)).await.unwrap().unwrap();
    assert!(last.ended());
    assert!(last.position() >= written.basis.position());
    let key = |byte| rtdb_domain::retry_identity::RetryIdentity::perpetual([byte; 16]).unwrap();
    assert_eq!(last.lookup(&key(1), namespace, Place::Home, None).await.unwrap().unwrap().basis, written.basis);
    assert!(last.lookup(&key(2), namespace, Place::Home, None).await.unwrap().is_none());
}

#[tokio::test]
async fn point_reads_skip_disjoint_prefixes_and_sealed_absences_inside_the_prefix() {
    use rtdb_catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_persisted::persisted::{ReadKey, prefetch};
    use rtdb_value::id::EntityId;
    use std::collections::BTreeSet;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let head = writer.head();
    let table = table();
    let present = head.snapshot().iids(&table).of(&EntityId::Integer(1));
    let mut outside = present;
    outside.0[0] ^= 1;
    let mut inside = present;
    inside.0[15] ^= 1;
    let mut another = present;
    another.0[15] ^= 2;
    let budget = UnpublishedBudget::new(Limits { unpublished_bytes: 1 << 20, l0_files_per_table: u32::MAX }).unwrap();
    let reads = || writer.buffers.budget().record_batch_requests();
    let before = reads();
    for (iid, expected, pages) in [(outside, 0, 0), (inside, 0, 0), (another, 0, 0), (present, 1, 1)] {
        let keys = BTreeSet::from([ReadKey::Point { table: table.clone(), iid }]);
        let mut admission = budget.admit(0, 0).unwrap();
        let read = prefetch(&head, &writer.buffers, &keys, head.cut(), &mut admission).await.unwrap();
        assert_eq!(read.point(&table, iid).unwrap().len(), expected);
        assert_eq!(reads() - before, pages);
    }
}

#[tokio::test]
async fn a_warm_receipt_route_skips_new_keys_but_still_reads_retries_and_newer_files() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let original = put(1, 1, "first");
    let written = writer.apply_transaction(&original).await.unwrap();
    writer.flush_writer().flush().await.unwrap();

    let budget = Arc::clone(writer.buffers.budget());
    let before = budget.record_batch_requests();
    assert_eq!(writer.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.unwrap().basis, written.basis);
    let cold = budget.record_batch_requests();
    assert!(cold > before);
    for key in 2..16 {
        assert_eq!(writer.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([(key).max(1); 16]).unwrap()).await.unwrap_err().code, rtdb_tx_contract::errors::UNKNOWN_TRANSACTION);
    }
    assert_eq!(budget.record_batch_requests(), cold);
    let replay = writer.apply_transaction(&original).await.unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.basis, written.basis);
    assert!(budget.record_batch_requests() > cold);

    let next = writer.apply_transaction(&put(2, 2, "second")).await.unwrap();
    assert_eq!(writer.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap()).await.unwrap().basis, next.basis);
    writer.flush_writer().flush().await.unwrap();
    assert_eq!(writer.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap()).await.unwrap().basis, next.basis);
}

#[tokio::test]
async fn a_database_woken_on_a_cold_cache_with_an_empty_tail_reads_its_receipts_and_rows() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().park().await.unwrap();

    let mut woken = cell.writer(DATABASE, 2).await;
    assert!(woken.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.is_ok(), "the receipt is read from the parked root's files");
    assert_eq!(visible_docs(&woken).await, 1, "and so is the row");
}

#[tokio::test]
async fn a_fork_childs_read_of_one_table_loads_only_that_tables_files() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let notes = TableRef::new("public", "notes");
    let mut note = put(2, 2, "a note");
    let RowEffect::Put { table: noted, .. } = &mut note.then.rows[0] else { unreachable!() };
    *noted = notes.clone();
    parent.apply_transaction(&put(1, 1, "a doc")).await.unwrap();
    parent.apply_transaction(&note).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();

    cell.child(DATABASE, at, root).await;
    let child = cell.writer(CHILD, 1).await;
    let resident = |child: &WriterCore| (child.head().catalog().is_resident(&table()), child.head().catalog().is_resident(&notes));
    assert_eq!(resident(&child), (false, false), "the child opens with none of the parent's tables loaded");
    assert_eq!(visible_docs(&child).await, 1);
    assert_eq!(resident(&child), (true, false), "reading docs loads docs, and not notes");
}

#[tokio::test]
async fn a_fork_child_opens_from_its_birth_root_alone() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    assert!(cell.store.list(Some(&rtdb_blob::key::ObjectKey::new("forks").unwrap())).await.unwrap().is_empty(), "no fork marker is written");

    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    assert_eq!(child.state().forked.map(|(parent, pin)| (parent, pin.root_lsn.0, pin.root)), Some((DATABASE, at, root)));
    assert!(child.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.is_ok(), "the child reads the parent's row through the basis its birth root names");
    cell.create(Uuid::from_u128(9)).await;
    assert!(cell.writer(Uuid::from_u128(9), 1).await.state().forked.is_none(), "a database born empty is no fork child");
}

#[tokio::test]
async fn a_fork_childs_positions_are_its_own_logs_from_the_cap_after_reopening_past_its_first_record() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "parent")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();

    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.apply_transaction(&put(2, 2, "child")).await.unwrap();
    child.flush_writer().park().await.unwrap();
    assert!(child.retained_floor().unwrap() > Lsn(1));

    let mut reopened = cell.writer(CHILD, 2).await;
    let receipt = reopened.apply_transaction(&put(3, 3, "after reopen")).await.unwrap();
    let head = cell.committed(CHILD).await;
    assert!(receipt.basis.position() > at, "the child's positions continue above its cap");
    assert_eq!(receipt.basis.position(), head.0, "and are its own log's");
}

#[tokio::test]
async fn a_birth_edge_keeps_the_parent_root_before_the_child_is_born() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    rtdb_lineage::lineage::open_birth_edge(cell.store.as_ref(), DATABASE, CHILD, 0, Uuid::from_u128(1), i64::MAX, Some((at, root))).await.unwrap();
    assert!(Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).root_registered(DATABASE, at, root).await.unwrap());

    parent.erasure_work().reclaim_keys().await.unwrap();
    collect_all(&cell).await;
    cell.at(10 + 60_000_005);
    collect_all(&cell).await;
    cell.child(DATABASE, at, root).await;
    rtdb_lineage::lineage::close_edge(cell.store.as_ref(), DATABASE, CHILD).await.unwrap();
    let mut child = cell.writer(CHILD, 1).await;
    assert!(child.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.is_ok(), "collection kept the pinned parent root");
}

#[tokio::test]
async fn the_parent_files_go_once_the_child_has_published() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.apply_transaction(&put(3, 3, "child only")).await.unwrap();
    child.flush_writer().park().await.unwrap();

    parent.erasure_work().reclaim_keys().await.unwrap();
    let database_id: String = rtdb_catalog::page_names::database_id(DATABASE).0.iter().map(|byte| format!("{byte:02x}")).collect();
    let pages = |cell: &Cell| {
        let (store, prefix) = (cell.store.clone(), format!("catalog/{database_id}"));
        async move { store.list(Some(&rtdb_blob::key::ObjectKey::new(prefix).unwrap())).await.unwrap().len() }
    };
    let before = pages(&cell).await;
    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), cell.end(DATABASE).await).await.unwrap();
    assert!(!Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).root_registered(DATABASE, at, root).await.unwrap(), "no fork keeps the parent's roots registered");
    collect_all(&cell).await;
    assert!(pages(&cell).await < before, "the parent's own pages go in the next pass");
    let mut reader = cell.reader(CHILD).await;
    assert!(reader.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.is_ok(), "the pages the child's root reaches stay");
}

#[tokio::test]
async fn a_parent_disposed_right_after_a_fork_keeps_the_childs_basis_until_the_child_publishes() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    rtdb_lineage::lineage::open_birth_edge(cell.store.as_ref(), DATABASE, CHILD, 0, Uuid::from_u128(1), i64::MAX, Some((at, root))).await.unwrap();
    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), cell.end(DATABASE).await).await.unwrap();

    let pages = |cell: &Cell| {
        let store = cell.store.clone();
        async move { store.list(Some(&rtdb_blob::key::ObjectKey::new("catalog").unwrap())).await.unwrap().len() }
    };
    for at_micros in [10, 10 + 60_000_005, 10 + 120_000_010] {
        cell.at(at_micros);
        collect_all(&cell).await;
    }
    cell.child(DATABASE, at, root).await;
    rtdb_lineage::lineage::close_edge(cell.store.as_ref(), DATABASE, CHILD).await.unwrap();
    let mut child = cell.writer(CHILD, 1).await;
    assert!(child.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.is_ok(), "the fork's edge keeps the basis though the parent never published it");
    child.apply_transaction(&put(3, 3, "child only")).await.unwrap();
    child.flush_writer().park().await.unwrap();

    let before = pages(&cell).await;
    for at_micros in [10 + 120_000_011, 10 + 180_000_016, 10 + 240_000_021] {
        cell.at(at_micros);
        collect_all(&cell).await;
    }
    assert!(pages(&cell).await < before, "once the child publishes, the birth reference goes and the parent's own pages follow");
    let mut reader = cell.reader(CHILD).await;
    assert!(reader.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.is_ok(), "the child's own root keeps what it inherited");
}

#[tokio::test]
async fn collection_leaves_an_object_no_record_retires_and_no_upload_tagged() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let stray = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/0000", Uuid::new_v4().simple())).unwrap();
    cell.plant(&stray, bytes::Bytes::from_static(b"stray")).await;

    assert_eq!(collect_all(&cell).await.deleted, 0, "no pass lists the domain for candidates");
    assert!(cell.stored(&stray).await);
}

#[tokio::test]
async fn an_unrooted_upload_survives_collection_until_its_writer_epoch_is_fenced() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "rooted")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let upload = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/0000", Uuid::from_u128(9).simple())).unwrap();
    writer.flush_read().publications().unwrap().publication().store.put_unit(&rtdb_unit_store::unit_name::UnitName::new(upload.clone()).unwrap(), &rtdb_value::page_layout::FIXED, bytes::Bytes::from_static(b"a worker's output, not yet published")).await.unwrap();
    assert_eq!(rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref()).claims(DATABASE).await.unwrap()[&upload][0].claimant,
        rtdb_unit_store::publication::claims::Claimant::WriterEpoch { epoch: writer.authority().unwrap().epoch, projected: writer.head().cut().basis.version(), expires: 0 },
        "claimed before it was uploaded");

    collect_all(&cell).await;
    assert!(cell.stored(&upload).await, "its writer epoch may still publish it");

    writer.flush_writer().park().await.unwrap();
    let _successor = cell.writer(DATABASE, 2).await;
    assert!(!cell.stored(&upload).await,
        "the successor's registration ends the writer epoch, and that event collects what nothing names");
    assert!(!rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref()).claims(DATABASE).await.unwrap().contains_key(&upload), "its claim went with it");
}

#[tokio::test]
async fn a_tag_goes_once_a_root_reaches_its_object() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let tagged_pages = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref()).claims(DATABASE).await.unwrap();
    assert!(tagged_pages.keys().any(|key| key.as_str().starts_with("catalog/")), "the flush claimed its pages");

    collect_all(&cell).await;
    let after = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref()).claims(DATABASE).await.unwrap();
    assert!(tagged_pages.keys().all(|key| !after.contains_key(key)), "the published root's record adds them, so reachability governs them");
}

#[tokio::test]
async fn an_erase_taints_the_files_before_it_and_their_compaction_clears_the_taint_under_a_new_keyring() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let worker = &cell.jobs;
    let cancellation = tokio_util::sync::CancellationToken::new();
    writer.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    writer.apply_transaction(&put(2, 2, "kept")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let rollup = cell.jobs.compaction_requests(DATABASE, writer.flush_read().job_root().unwrap()).await.unwrap().remove(0);
    let built = worker.build(&rollup, &cancellation).await.unwrap().expect("the L0 roll-up is offered");
    let rollup_keyrings = output_keyrings(&built);
    assert_eq!(writer.flush_writer().accept_job(&rollup, JobReply::Built(built)).await.unwrap(), Some(rtdb_catalog::Decision::Applied));

    let erased = cell.erase(&mut writer, &request(3, RowEffect::Erase { table: table(), ids: vec![EntityId::Integer(1)], permit_digest: None })).await.unwrap().basis.position();
    writer.apply_transaction(&put(4, 4, "after")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let tainted = |writer: &WriterCore| {
        let catalog = Arc::clone(writer.state().transactions.head().catalog());
        async move { catalog.tries(&table()).await.unwrap().files().iter().filter(|file| file.tainted).count() }
    };
    assert_eq!(tainted(&writer).await, 1, "the level-1 file admitted before the erase may hold its rows");
    let root = writer.flush_read().job_root().unwrap();
    // The new L0 file rolls up with the tainted level-1 file, so the roll-up is its rewrite; alone, it would be
    // rewritten at its own level (`table_jobs`).
    let rewrite = cell.jobs.compaction_requests(DATABASE, root).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Compaction { .. }))
        .expect("the tainted file is offered for compaction");
    let built = worker.build(&rewrite, &cancellation).await.unwrap().expect("offered");
    assert_eq!(built.publication().absorbs_erase, Some(rtdb_value::coord::Version(erased)),
        "the rewrite applies the erase's mask and witnesses it");
    let keyrings = output_keyrings(&built);
    assert_eq!(keyrings.len(), 1, "the rewrite seals its outputs under its own publication's keyring");
    assert!(keyrings.is_disjoint(&rollup_keyrings), "no output of the rewrite is sealed under the tainted file's keyring");
    assert_eq!(writer.flush_writer().accept_job(&rewrite, JobReply::Built(built)).await.unwrap(), Some(rtdb_catalog::Decision::Applied));
    assert_eq!(tainted(&writer).await, 0);
    assert!(writer.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap()).await.is_ok(), "the rows the erase spared still read");
}

/// The keyring each unit in `cell`'s store is sealed under, read from its header.
async fn unit_rings(cell: &Cell) -> std::collections::BTreeMap<String, rtdb_keys::names::KeyringId> {
    let mut rings = std::collections::BTreeMap::new();
    for name in unit_names(cell).await {
        let key = rtdb_blob::key::ObjectKey::new(name.clone()).unwrap();
        let sealed = cell.raw(&key).await.unwrap();
        rings.insert(name, rtdb_unit_store::unit::UnitHeader::parse(&key, &sealed).unwrap().seal.ring());
    }
    rings
}

/// The keyrings `record`'s output objects are sealed under.
fn output_keyrings(record: &rtdb_catalog::PublishRecord) -> std::collections::BTreeSet<Vec<u8>> {
    record.wire().outputs.iter().flat_map(|file| [&file.data, &file.metadata]).flatten()
        .filter_map(|object| object.sealed.as_ref()?.keyring.clone()).collect()
}

/// A key-home bucket that refuses every write while `failing` is set.
struct FailingBucket {
    inner: keyhome::MemoryKeyBucket,
    failing: Arc<std::sync::atomic::AtomicBool>,
}

impl Objects for FailingBucket {
    fn get<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, std::result::Result<Option<(bytes::Bytes, Tag)>, RegisterError>> {
        self.inner.get(path)
    }

    fn put_if<'a>(
        &'a self, path: &'a str, bytes: bytes::Bytes, condition: Condition,
    ) -> futures::future::BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
        if self.failing.load(Ordering::SeqCst) {
            return Box::pin(async { Err(RegisterError::Failed("the key home refuses writes".into())) });
        }
        self.inner.put_if(path, bytes, condition)
    }
}

impl Bucket for FailingBucket {
    fn name(&self) -> &str { Bucket::name(&self.inner) }

    fn versioning(&self) -> futures::future::BoxFuture<'_, std::result::Result<Versioning, RegisterError>> { self.inner.versioning() }

    fn list<'a>(&'a self, prefix: &'a str) -> futures::future::BoxFuture<'a, std::result::Result<Vec<String>, RegisterError>> {
        self.inner.list(prefix)
    }
}

/// Keyrings in memory whose key home refuses every write while the returned flag is set.
async fn failing_keyrings() -> (Arc<UnitKeyrings>, Arc<std::sync::atomic::AtomicBool>) {
    let failing = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let bucket = |name: &str| -> Arc<dyn Bucket> {
        Arc::new(FailingBucket { inner: keyhome::MemoryKeyBucket::new(name), failing: Arc::clone(&failing) })
    };
    let home = rtdb_keys::keyrings::PublicationKeyHome::open("test", bucket("primary"), bucket("secondary"), keyhome::KeyRuntime::host()).await.unwrap();
    let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::random().unwrap(), rtdb_effects::system::entropy()));
    let lineages = Arc::new(rtdb_keys::keyrings::LineageSecrets::new(Arc::new(home), kms));
    (Arc::new(UnitKeyrings::new(lineages)), failing)
}

#[tokio::test]
async fn a_cut_whose_keyring_fails_to_record_its_objects_appends_nothing() {
    let (keyrings, failing) = failing_keyrings().await;
    let cell = Cell::with_keyrings(keyrings);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "unpublished")).await.unwrap();
    let writer_epoch = writer.authority().unwrap();
    let upload = writer.flush_writer().begin_cut(writer_epoch, flush::Trigger::Park).await.unwrap().expect("live rows are due");
    let uploaded = upload.upload().await.unwrap();
    let head = writer.db_log.head().await.unwrap();
    let newest = |writer: &WriterCore| writer.state().root_publishes.clone().map(|(_, newest)| newest.root_publish.root);
    let root_published = newest(&writer);

    failing.store(true, Ordering::SeqCst);
    assert!(writer.flush_writer().finish_cut(writer_epoch, uploaded).await.is_err(), "the cut fails when its keyring cannot name its objects");
    assert_eq!(writer.db_log.head().await.unwrap(), head, "no Publish and no RootPublish was appended");
    assert_eq!(newest(&writer), root_published, "no root was published");
}

#[tokio::test]
async fn after_a_flush_each_units_keyring_names_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "named")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let rings = unit_rings(&cell).await;
    assert!(rings.keys().any(|name| name.starts_with("~objects/")) && rings.keys().any(|name| name.starts_with("catalog/")),
        "the flush sealed data files and catalog pages");
    for (name, ring) in rings {
        let recorded = cell.keyrings.recorded_objects(ring).await.unwrap().expect("a published keyring exists");
        assert!(recorded.contains(&name), "{name}'s keyring names it");
    }
}

#[tokio::test]
async fn a_fork_childs_units_seal_under_its_parents_lineage() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "parent")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    let parents = unit_rings(&cell).await;
    let lineages: std::collections::BTreeSet<_> = parents.values().map(|ring| ring.lineage).collect();
    assert_eq!(lineages.len(), 1, "one database seals under one fork family's lineage");

    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.apply_transaction(&put(2, 2, "child")).await.unwrap();
    child.flush_writer().flush().await.unwrap().expect("live rows are due");
    let childs: Vec<_> = unit_rings(&cell).await.into_iter().filter(|(name, _)| !parents.contains_key(name)).collect();
    assert!(!childs.is_empty(), "the child sealed units of its own");
    for (name, ring) in childs {
        assert!(lineages.contains(&ring.lineage), "{name} seals under the parent's lineage");
        assert!(!parents.values().any(|parents| parents.keyring == ring.keyring), "{name} seals under a keyring of its own");
    }
}

#[tokio::test]
async fn a_database_reads_its_fork_familys_units_and_is_refused_another_familys() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    cell.create(OTHER).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "parent")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    let parents = unit_names(&cell).await;
    assert!(parents.iter().any(|name| name.starts_with("~objects/")), "the parent sealed data units");

    cell.child(DATABASE, at, root).await;
    let child = cell.writer(CHILD, 1).await;
    let other = cell.writer(OTHER, 1).await;
    for name in parents {
        let key = rtdb_blob::key::ObjectKey::new(name.clone()).unwrap();
        assert!(child.buffers().object_store().read_object(&key, ObjectRead::Whole).await.is_ok(), "the fork child reads its parent's {name}");
        let refused = other.buffers().object_store().read_object(&key, ObjectRead::Whole).await.unwrap_err();
        assert_eq!(Anomaly::from(refused).code.name, "rtdb/foreign-keyring", "another fork family is refused {name}");
    }
}

#[tokio::test]
async fn a_unit_copied_to_another_name_does_not_open() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "bound to its name")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let units = cell.domain.clone();
    let name = unit_names(&cell).await.into_iter().find(|name| name.starts_with("~objects/")).expect("a data unit");
    let (original, copy) = (rtdb_blob::key::ObjectKey::new(name).unwrap(),
        rtdb_blob::key::ObjectKey::new(format!("~objects/{}/0000", Uuid::from_u128(11).simple())).unwrap());
    assert!(units.read_object(&original, ObjectRead::Whole).await.is_ok());
    cell.plant(&copy, cell.raw(&original).await.unwrap()).await;
    assert!(units.read_object(&copy, ObjectRead::Whole).await.is_err(), "a unit's seal binds it to the name it was written under");
}

#[tokio::test]
async fn a_flush_writes_its_rows_statistics_to_the_stats_and_sketch_pages_and_a_follower_folds_the_same() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for key in 1..=3u8 {
        writer.apply_transaction(&put(key, i64::from(key), "counted")).await.unwrap();
    }
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let head = writer.head();
    let stats = head.catalog().table_catalog().metadata(&table()).expect("the flush counted the table").clone();
    assert_eq!(stats.row_count, 3);
    assert!(!stats.hlls.is_empty(), "the flush sketched the table's columns");
    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.head().catalog().table_catalog().metadata(&table()), Some(&stats));
    assert_eq!(base_checkpoint(&follower.head()).top_digest(rtdb_value::coord::Lsn(0)).unwrap(), base_checkpoint(&head).top_digest(rtdb_value::coord::Lsn(0)).unwrap());
}

#[tokio::test]
async fn an_erase_leaves_no_sketch_of_the_erased_table_holding_its_values() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put_subject(1, 0)).await.unwrap();
    writer.apply_transaction(&put(2, 2, "kept")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let sketches = |writer: &WriterCore| writer.head().catalog().table_catalog().metadata(&table()).map(|meta| meta.hlls.clone());
    assert!(sketches(&writer).is_some_and(|hlls| !hlls.is_empty()), "the flush sketched the subject's values");

    writer.apply_transaction(&put(3, 3, "before the erase")).await.unwrap();
    cell.erase(&mut writer, &request(4, RowEffect::Erase { table: table(), ids: vec![EntityId::String(SUBJECT.into())], permit_digest: None })).await.unwrap();
    assert_eq!(sketches(&writer).map(|hlls| hlls.len()), Some(0), "the erase dropped every sketch of its table");
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    assert_eq!(sketches(&writer).map(|hlls| hlls.len()), Some(0), "a tail from before the erase adds no sketch");
    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.head().catalog().table_catalog().metadata(&table()).map(|meta| meta.hlls.len()), Some(0));

    writer.apply_transaction(&put(5, 5, "after the erase")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    assert!(sketches(&writer).is_some_and(|hlls| !hlls.is_empty()), "rows written after the erase are sketched again");
}


/// Runs every compaction `writer`'s root offers until no file its fork caps name remains, flushing a write first.
async fn materialize(cell: &Cell, db_id: Uuid, writer: &mut WriterCore, key: u8) {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let worker = &cell.jobs;
    let cancellation = tokio_util::sync::CancellationToken::new();
    writer.apply_transaction(&put(key, i64::from(key), "materialize")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    for _ in 0..16 {
        if !writer.forks().settle_fork_caps().await.unwrap() { return; }
        for request in cell.jobs.compaction_requests(db_id, writer.flush_read().job_root().unwrap()).await.unwrap() {
            if let Some(built) = worker.build(&request, &cancellation).await.unwrap() {
                writer.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap();
            }
        }
        writer.flush_writer().flush().await.unwrap();
    }
    panic!("the fork's capped files were not all rewritten");
}

/// A database with one flushed row at `c`, the time this returns, and a second row after it.
/// It also returns the undone write's cut.
async fn written_past(cell: &Cell) -> (WriterCore, Timestamp, rtdb_value::coord::TimedCut) {
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "before the restore point")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let c = writer.head().cut().system_time;
    let undone = writer.apply_transaction(&put(2, 2, "undone")).await.unwrap();
    (writer, c, rtdb_value::coord::TimedCut { basis: undone.basis, system_time: undone.system_time })
}

#[tokio::test]
async fn a_restore_hides_the_writes_after_its_time_at_once_and_later_writes_read() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, c, undone) = written_past(&cell).await;
    assert_eq!(visible_docs_at(&writer, undone).await, 2, "before the restore a read at p returns S_p");
    let restored = writer.forks().restore_to(c).await.unwrap();
    assert_eq!(restored.cap, c);
    assert_eq!(writer.fork_history().last_restored().unwrap(), Some(restored.clone()), "the fold keeps the restore, so a repeat at the same time is done");
    assert_eq!(visible_docs(&writer).await, 1, "the write after the restore's time reads as never written");
    assert!(writer.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap()).await.is_err());
    writer.apply_transaction(&put(3, 3, "after the restore")).await.unwrap();
    assert_eq!(visible_docs(&writer).await, 2, "writes go on above the restore");
    let refused = rtdb_fold_persisted::read::read(&writer.head(), None, undone).unwrap_err();
    assert_eq!(refused.code.name, rtdb_value::error::CUT_UNDONE, "after the restore an undone position refuses Undone and never returns the cap state");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 2, "a follower folds the restore alike");
}

#[tokio::test]
async fn a_claim_after_a_restore_fails_on_a_kept_write_and_holds_over_an_undone_one() {
    use rtdb_domain::claim::evidence::{Claim, ClaimEvidence, ClaimVerifier};
    use rtdb_tx::transact::Guard;
    use rtdb_tx_contract::transaction_api::settlement::Outcome;
    use {rtdb_domain::claim::footprint::{ClaimFootprint, ClaimRegion}, rtdb_value::coord::Cut as Basis};

    struct Read(Basis, ClaimRegion);
    impl ClaimVerifier for Read {
        fn verify(&self, _: &Claim) -> rtdb_value::error::Result<ClaimEvidence> {
            Ok(ClaimEvidence {
                basis: self.0, footprint: ClaimFootprint::from_regions([self.1.clone()]),
                binding: Default::default(), live_at: None, valid_at: None,
            })
        }
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let first = writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    let kept = writer.apply_transaction(&put(2, 1, "kept")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    writer.apply_transaction(&put(3, 1, "undone")).await.unwrap();
    writer.forks().restore_to(kept.system_time).await.unwrap();
    let iid = writer.head().snapshot().row_iid(&table(), &EntityId::Integer(1), None).unwrap();

    for (key, standing, basis, holds) in [
        (4, false, first.basis, false), (5, true, first.basis, false), (6, false, kept.basis, true), (7, true, kept.basis, true),
    ] {
        let mut write = put(key, 2, "guarded");
        write.guards.push(Guard::Unchanged(Claim::from_bytes(vec![1])));
        let read = Read(basis, ClaimRegion::Row { table: table(), iid, standing });
        let planned = writer.writes()
            .decide_one(&write, writer::TransactionOrder::Local, &read, None, rtdb_tx_contract::premises::FreshPremises::NONE).await.unwrap();
        let receipt = match planned {
            writer::Planned::Append(mut append) => {
                append.materialize_entry().unwrap();
                let epoch = writer.authority().unwrap();
                writer.writes().commit_group(epoch, vec![append]).await.unwrap().receipts().remove(0)
            }
            writer::Planned::Answer(unsent) => unsent.receipt(),
            writer::Planned::Rehearsed(_) => panic!("no erase was rehearsed"),
        };
        assert_eq!(matches!(receipt.outcome, Outcome::Then), holds, "standing {standing}: {receipt:?}");
    }
}

#[tokio::test]
async fn an_erase_between_the_restore_time_and_the_restore_stays_applied() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, c, _) = written_past(&cell).await;
    cell.erase(&mut writer, &erase(4, 1)).await.unwrap();
    writer.forks().restore_to(c).await.unwrap();
    assert_eq!(visible_docs(&writer).await, 0, "the erase is never undone, and the row after the restore's time is hidden");
}

#[tokio::test]
async fn a_flush_links_the_applied_frame_digests_while_keeper_reads_lag() {
    use logkeeper_contract::{Refusal, WriteError};
    use logkeeper_testkit::{FaultLog, LogCall};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let faults = Arc::new(FaultLog::new(cell.logs.handle(1)));
    let mut writer = cell.logs.writer_on(DATABASE, 1, Arc::clone(&faults)).await.unwrap();
    let receipt = writer.apply_transaction(&put(1, 1, "unpublished")).await.unwrap();
    let through = receipt.basis.version();
    cell.committed(DATABASE).await;
    let chain = writer.flush_read().chain_at(through).await.unwrap();
    let expected = chain.covering(chain.through());

    faults.inject(LogCall::Read, WriteError::Definite(Refusal::NotFound));
    let chain = writer.flush_read().chain_at(through).await.unwrap();
    assert_eq!(chain.covering(chain.through()), expected);
}

#[tokio::test]
async fn a_compaction_planned_right_after_a_restore_publishes() {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, c, _) = written_past(&cell).await;
    writer.forks().restore_to(c).await.unwrap();
    let root = writer.flush_read().job_root().unwrap();
    let record = writer.head().meta.restores().last().unwrap().at;
    assert_eq!(root.through, record, "the root published after the restore runs through its record");
    let worker = &cell.jobs;
    let cancellation = tokio_util::sync::CancellationToken::new();
    let requests = cell.jobs.compaction_requests(DATABASE, root).await.unwrap();
    let request = requests.first().expect("the files the restore caps are offered for rewrite");
    let built = worker.build(request, &cancellation).await.unwrap().expect("a job planned on the new root builds");
    assert_eq!(writer.flush_writer().accept_job(request, JobReply::Built(built)).await.unwrap(), Some(rtdb_catalog::Decision::Applied),
        "a job planned at the restore's record read the files under its cap");
    let table = |request: &rtdb_maintenance::jobs::JobRequest| match &request.job {
        rtdb_maintenance::jobs::JobKind::Compaction { table, .. } => table.clone(),
        other => panic!("only compactions are planned here, not {other:?}"),
    };
    let offered: BTreeSet<_> = requests.iter().skip(1).map(table).collect();
    let mut applied = BTreeSet::new();
    for _ in 0..32 {
        let root = writer.flush_read().job_root().unwrap();
        let Some(request) = cell.jobs.compaction_requests(DATABASE, root).await.unwrap().into_iter().next() else { break };
        let built = worker.build(&request, &cancellation).await.unwrap().expect("a job planned at the newest root builds");
        assert_eq!(writer.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap(), Some(rtdb_catalog::Decision::Applied));
        applied.insert(table(&request));
    }
    assert!(cell.jobs.compaction_requests(DATABASE, writer.flush_read().job_root().unwrap()).await.unwrap().is_empty(),
        "re-planning at each newer root runs the compaction out");
    assert!(offered.is_subset(&applied), "each table the restore's root offered a job for after the first is offered again and compacted");
}

/// Where the root objects of a database are stored. The claim of an upload has the object's name in its own key, so the name
/// alone would stop the claim, before the restore is in the log.
pub(crate) const ROOTS_OF: &str = "immutable/db/";

/// A restored database whose newest root predates the restore: the publish after it failed, so only the live head holds the
/// restore's cap. The second value is the undone write's cut.
async fn restored_without_a_root(cell: &Cell) -> (WriterCore, rtdb_value::coord::TimedCut) {
    let (mut writer, c, undone) = written_past(cell).await;
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    writer.forks().retained_root(None).await.unwrap();
    let failed = cell.faults.failures();
    cell.faults.fail_next_write(&format!("{ROOTS_OF}{DATABASE}/roots/"));
    writer.forks().restore_to(c).await.unwrap();
    assert_eq!(cell.faults.failures(), failed + 1, "the publish after the restore failed");
    let marker = writer.head().meta.last_restore_marker().expect("the restore is in the log");
    assert!(writer.flush_read().job_root().unwrap().through < marker.0, "no root names the restore's cap");
    (writer, undone)
}

fn refuses_undone(writer: &WriterCore, undone: rtdb_value::coord::TimedCut) {
    assert_eq!(rtdb_fold_persisted::read::read(&writer.head(), None, undone).unwrap_err().code.name, rtdb_value::error::CUT_UNDONE);
}

#[tokio::test]
async fn a_reclaim_pass_keeps_the_cap_of_a_restore_that_no_root_names() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, undone) = restored_without_a_root(&cell).await;
    assert!(writer.forks().settle_fork_caps().await.unwrap(), "the files still hold the undone row");
    writer.erasure_work().reclaim_keys().await.unwrap();
    assert_eq!(writer.head().meta.fork_caps().len(), 1);
    assert_eq!(visible_docs(&writer).await, 1, "the undone write stays undone");
    refuses_undone(&writer, undone);
    materialize(&cell, DATABASE, &mut writer, 3).await;
    assert!(writer.head().meta.fork_caps().is_empty(), "rewritten files need no cap");
    assert_eq!(visible_docs(&writer).await, 2);
}

#[tokio::test]
async fn a_writer_that_replaces_one_stopped_after_a_restore_keeps_its_cap() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, undone) = restored_without_a_root(&cell).await;
    drop(writer);
    let mut writer = cell.writer(DATABASE, 2).await;
    writer.erasure_work().reclaim_keys().await.unwrap();
    assert_eq!(visible_docs(&writer).await, 1, "the undone write stays undone");
    refuses_undone(&writer, undone);
}

#[tokio::test]
async fn a_compaction_planned_on_the_root_before_a_restore_is_refused_after_it() {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, undone) = restored_without_a_root(&cell).await;
    let requests = cell.jobs.compaction_requests(DATABASE, writer.flush_read().job_root().unwrap()).await.unwrap();
    let request = requests.first().expect("the flushed files are offered for compaction");
    let built = cell.jobs.build(request, &tokio_util::sync::CancellationToken::new()).await.unwrap().expect("the job builds");
    let refused = writer.flush_writer().accept_job(request, JobReply::Built(built)).await.unwrap_err();
    assert_eq!(refused.code, rtdb_fold_persisted::errors::PUBLISH_BEFORE_RESTORE, "it read the files uncapped");
    writer.erasure_work().reclaim_keys().await.unwrap();
    assert_eq!(visible_docs(&writer).await, 1, "the undone write stays undone");
    refuses_undone(&writer, undone);
}

#[tokio::test]
async fn a_fork_of_the_root_a_restore_publishes_opens_at_the_restored_state() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, c, _) = written_past(&cell).await;
    writer.forks().restore_to(c).await.unwrap();
    let (at, root) = writer.forks().retained_root(None).await.unwrap();
    assert!(at > writer.head().cut().basis.position(), "the root runs through the restore record, above the last batch");
    cell.child(DATABASE, at, root).await;
    let child = cell.writer(CHILD, 1).await;
    assert_eq!(visible_docs(&child).await, 1, "the child reads the restored state, the undone write hidden");
}

#[tokio::test]
async fn a_never_written_fork_childs_compaction_publishes_and_runs_out() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let worker = &cell.jobs;
    let cancellation = tokio_util::sync::CancellationToken::new();
    parent.apply_transaction(&put(1, 1, "before the cut")).await.unwrap();
    parent.flush_writer().flush().await.unwrap().expect("live rows are due");
    let cut = parent.head().cut().system_time;
    parent.apply_transaction(&put(2, 2, "after the cut")).await.unwrap();

    let mut child = capped_fork(&cell, &mut parent, cut).await;
    child.forks().retained_root(None).await.unwrap();
    let mut decisions = Vec::new();
    for _ in 0..8 {
        let requests = cell.jobs.compaction_requests(CHILD, child.flush_read().job_root().unwrap()).await.unwrap();
        if requests.is_empty() { break; }
        for request in requests {
            let Some(built) = worker.build(&request, &cancellation).await.unwrap() else { continue };
            let JobKind::Compaction { table, output } = &request.job else { continue };
            decisions.push((table.table.clone(), output.clone(), child.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap()));
        }
    }
    assert!(cell.jobs.compaction_requests(CHILD, child.flush_read().job_root().unwrap()).await.unwrap().is_empty(),
        "the child's compaction runs out: {decisions:?}");
    assert!(decisions.iter().all(|(_, _, decision)| *decision == Some(rtdb_catalog::Decision::Applied)), "{decisions:?}");
    assert!(!child.forks().settle_fork_caps().await.unwrap(), "no file the cap names remains");
    assert_eq!(visible_docs(&child).await, 1);
}

#[tokio::test]
async fn a_fork_childs_cap_rewrite_of_an_inherited_file_is_offered_once_and_then_stops() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let worker = &cell.jobs;
    let cancellation = tokio_util::sync::CancellationToken::new();
    parent.apply_transaction(&put(1, 1, "before the cut")).await.unwrap();
    parent.flush_writer().flush().await.unwrap().expect("live rows are due");
    for _ in 0..8 {
        parent.forks().retained_root(None).await.unwrap();
        let requests = cell.jobs.compaction_requests(DATABASE, parent.flush_read().job_root().unwrap()).await.unwrap();
        if requests.is_empty() { break; }
        for request in requests {
            if let Some(built) = worker.build(&request, &cancellation).await.unwrap() {
                parent.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap();
            }
        }
    }
    let cut = parent.head().cut().system_time;
    let mut elsewhere = put(2, 2, "after the cut, in another table");
    let RowEffect::Put { table: written, .. } = &mut elsewhere.then.rows[0] else { unreachable!() };
    *written = TableRef::new("public", "other");
    parent.apply_transaction(&elsewhere).await.unwrap();

    let mut child = capped_fork(&cell, &mut parent, cut).await;
    child.forks().retained_root(None).await.unwrap();
    let mut offered = Vec::new();
    for _ in 0..8 {
        child.forks().retained_root(None).await.unwrap();
        let requests = cell.jobs.compaction_requests(CHILD, child.flush_read().job_root().unwrap()).await.unwrap();
        if requests.is_empty() { break; }
        for request in requests {
            let JobKind::Compaction { table, output } = &request.job else { continue };
            let Some(built) = worker.build(&request, &cancellation).await.unwrap() else { continue };
            assert_eq!(child.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap(), Some(rtdb_catalog::Decision::Applied));
            offered.push((table.table.clone(), output.clone()));
        }
    }
    assert!(cell.jobs.compaction_requests(CHILD, child.flush_read().job_root().unwrap()).await.unwrap().is_empty(), "{offered:?}");
    let tries: BTreeSet<_> = offered.iter().map(|(table, output)| (table, output.rsplit_once("-e").map_or(output.as_str(), |(trie, _)| trie))).collect();
    assert_eq!(tries.len(), offered.len(), "no trie is rewritten twice: {offered:?}");
    assert_eq!(offered.iter().filter(|(table, output)| table == "docs" && output.contains("-e")).count(), 1,
        "the inherited level-1 file is cap-rewritten, once: {offered:?}");
    assert!(!child.forks().settle_fork_caps().await.unwrap());
    assert_eq!(visible_docs(&child).await, 1);
}

#[tokio::test]
async fn a_capped_fork_child_opens_capped_at_the_parents_last_position_at_or_before_the_cap() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "before the cut")).await.unwrap();
    parent.flush_writer().flush().await.unwrap();
    let cut = parent.head().cut().system_time;
    cell.at(20);
    let after = parent.apply_transaction(&put(2, 2, "after the cut")).await.unwrap();

    let child = capped_fork(&cell, &mut parent, cut).await;
    let caps: Vec<_> = child.head().meta.fork_caps().iter().map(|cap| (cap.position, cap.system_time)).collect();
    assert_eq!(caps, [(after.basis.position() - 1, cut)]);
}

#[tokio::test]
async fn a_fork_at_a_cut_between_two_writes_has_the_first_and_not_the_second_and_keeps_its_own_after_compaction() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "before the cut")).await.unwrap();
    parent.flush_writer().flush().await.unwrap();
    let cut = parent.head().cut().system_time;
    parent.apply_transaction(&put(2, 2, "after the cut")).await.unwrap();
    let range = parent.fork_history().restorable_range().await.unwrap();
    assert!(range.from <= cut && cut < range.through, "the cut is inside the window");

    let mut child = capped_fork(&cell, &mut parent, cut).await;
    assert_eq!(child.head().meta.fork_caps().len(), 1, "the child reads its inherited files under the cap until it rewrites them");
    assert_eq!(visible_docs(&child).await, 1, "before any compaction the child reads the row written before the cut, and not the one after");
    assert!(child.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.is_ok() && child.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap()).await.is_err());
    child.apply_transaction(&put(3, 3, "the child's own")).await.unwrap();
    assert_eq!(visible_docs(&child).await, 2, "the child writes at once");
    materialize(&cell, CHILD, &mut child, 10).await;

    assert_eq!(child.head().meta.fork_depth(), 0);
    assert_eq!(child.head().meta.fork_edge(), None);
    assert!(child.head().meta.fork_caps().is_empty(), "the cap is gone once every inherited file is rewritten");
    assert_eq!(visible_docs(&child).await, 3, "the same rows after compaction, with the one it wrote while materializing");
    assert!(child.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.is_ok(), "the write before the cut is the child's");
    assert!(child.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap()).await.is_err(), "the write after the cut is not");
    assert!(child.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap()).await.is_ok(), "the child's own write survives its compaction");
    assert!(child.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([10; 16]).unwrap()).await.is_ok(), "and so does the one after its fork");
    assert!(parent.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap()).await.is_ok(), "the parent keeps its own");
}

const DAY: i64 = 86_400_000_000;

/// A database whose document 1 is "first" at the time this returns and "second" a day later, with both versions merged,
/// so that the closed one is in a historical file dated the week it was closed.
async fn closed_into_a_dated_file(cell: &Cell) -> (WriterCore, Timestamp) {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    cell.at(10 * DAY);
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    let c = writer.head().cut().system_time;
    cell.at(11 * DAY);
    writer.apply_transaction(&put(2, 1, "second")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let cancellation = tokio_util::sync::CancellationToken::new();
    for _ in 0..8 {
        writer.forks().retained_root(None).await.unwrap();
        let requests = cell.jobs.compaction_requests(DATABASE, writer.flush_read().job_root().unwrap()).await.unwrap();
        if requests.is_empty() { break; }
        for request in requests {
            if let Some(built) = cell.jobs.build(&request, &cancellation).await.unwrap() {
                writer.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap();
            }
        }
    }
    let head = writer.head();
    let tries = head.catalog().tries(&table()).await.unwrap();
    assert!(tries.files().iter().any(|file| file.meta.class == rtdb_format::trie::FileClass::Historical),
        "the closed version is in a dated file");
    (writer, c)
}

/// The text of document 1 that `writer`'s head reads by point, and by scan.
async fn document_one(writer: &WriterCore) -> Vec<String> {
    use rtdb_catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_persisted::persisted::ReadKey;
    use rtdb_format::event::StoredOperation;
    let (head, table) = (writer.head(), table());
    let iid = head.snapshot().iids(&table).of(&EntityId::Integer(1));
    let point = ReadKey::Point { table: table.clone(), iid };
    let scan = ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() };
    let budget = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: u32::MAX }).unwrap();
    let mut admission = budget.admit(0, 0).unwrap();
    let keys = BTreeSet::from([point, scan]);
    let reads = rtdb_fold_persisted::persisted::prefetch(&head, &writer.buffers, &keys, head.cut(), &mut admission).await.unwrap();
    let scanned: Vec<_> = reads.range(&table, &[], &[]).unwrap().iter().flat_map(|(_, events)| events).filter(|event| event.iid == iid).collect();
    let mut found = Vec::new();
    for events in [reads.point(&table, iid).unwrap().iter().collect(), scanned] {
        let [event] = events.as_slice() else { panic!("one version of document 1 is left: {events:?}") };
        let StoredOperation::Put(cells) = &event.operation else { panic!("document 1 is present: {event:?}") };
        let Some(Value::Utf8(text)) = cells.get("text") else { panic!("document 1 has its text: {event:?}") };
        found.push(text.clone());
    }
    found
}

/// The restore hides the version that closed "first", so it is current again, past the date of the file that held it.
#[tokio::test]
async fn a_row_a_restore_made_current_again_is_read_after_the_date_of_its_old_file() {
    let cell = Cell::new();
    let (mut writer, c) = closed_into_a_dated_file(&cell).await;
    writer.forks().restore_to(c).await.unwrap();
    assert_eq!(document_one(&writer).await, ["first", "first"], "under the cap");
    materialize(&cell, DATABASE, &mut writer, 3).await;
    assert!(writer.head().meta.fork_caps().is_empty(), "rewritten files need no cap");
    cell.at(40 * DAY);
    writer.apply_transaction(&put(4, 4, "weeks later")).await.unwrap();
    assert_eq!(document_one(&writer).await, ["first", "first"], "a point read and a scan find it past the old date");
    assert_eq!(visible_docs(&writer).await, 3, "and so does a count");
}

#[tokio::test]
async fn a_row_a_fork_below_its_root_made_current_again_is_read_after_the_date_of_its_old_file() {
    let cell = Cell::new();
    let (mut parent, c) = closed_into_a_dated_file(&cell).await;
    let mut child = capped_fork(&cell, &mut parent, c).await;
    assert_eq!(document_one(&child).await, ["first", "first"], "under the cap");
    materialize(&cell, CHILD, &mut child, 3).await;
    assert!(child.head().meta.fork_caps().is_empty(), "rewritten files need no cap");
    cell.at(40 * DAY);
    child.apply_transaction(&put(4, 4, "weeks later")).await.unwrap();
    assert_eq!(document_one(&child).await, ["first", "first"], "a point read and a scan find it past the old date");
    assert_eq!(visible_docs(&child).await, 3, "and so does a count");
}

/// The latest expiry a pin at `time` may take.
fn longest(time: Timestamp) -> Timestamp {
    Timestamp(time.0 + i64::try_from(rtdb_history::history_pin::MAX_HISTORY_WINDOW.as_micros()).unwrap())
}

/// A database whose one-microsecond window has passed the first of three flushed writes, a second apart, with a pin
/// at the first's time taken before the window passed it.
async fn pinned_past_the_window(cell: &Cell) -> (WriterCore, Timestamp) {
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    cell.at(1_000_000);
    let first = writer.apply_transaction(&put(1, 1, "pinned")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    writer.forks().pin_time("nightly", first.system_time, longest(first.system_time)).await.unwrap();
    for key in 2..=3u8 {
        cell.at(i64::from(key) * 1_000_000);
        writer.apply_transaction(&put(key, i64::from(key), "after the pin")).await.unwrap();
        writer.flush_writer().flush().await.unwrap();
    }
    (writer, first.system_time)
}

#[tokio::test]
async fn a_pin_holds_the_floor_and_the_horizon_and_its_release_lets_them_rise() {
    use rtdb_log::restorable_floor::RestorableFloor;

    let cell = Cell::new();
    let (mut writer, time) = pinned_past_the_window(&cell).await;
    let log = cell.logs.observer(DATABASE);
    let held = RestorableFloor::from_head(&log.head().await.unwrap()).unwrap();
    assert_eq!(held.time_micros, Some(time.0));
    assert!(writer.history_floor().unwrap() <= time, "the pin holds the floor at its time");
    assert!(writer.state().compaction_horizon() <= time, "and the horizon");
    assert_eq!(writer.head().meta.pin("nightly").map(|pin| pin.time), Some(time));
    let second = writer.head().cut().system_time;
    assert_eq!(writer.forks().pin_time("nightly", second, longest(second)).await.unwrap_err().code.name, "rtdb/pin-conflict", "another version stands there");

    writer.forks().release_pin("nightly").await.unwrap();
    writer.forks().release_pin("nightly").await.unwrap();
    let raised = RestorableFloor::from_head(&log.head().await.unwrap()).unwrap();
    assert!(raised.position > held.position);
    assert_eq!(writer.forks().pin_time("late", time, longest(time)).await.unwrap_err().code.name, "rtdb/basis-retired");
    writer.set_history_window(rtdb_history::history_pin::MAX_HISTORY_WINDOW).await.unwrap();
    assert_eq!(RestorableFloor::from_head(&log.head().await.unwrap()).unwrap(), raised);
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    cell.at(4_000_000);
    writer.apply_transaction(&put(4, 4, "after the release")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    assert!(writer.history_floor().unwrap() > time, "released, the floor rises with the window");
    assert!(writer.state().compaction_horizon() > time, "and so does the horizon");
    assert_eq!(writer.forks().pin_time("late", time, longest(time)).await.unwrap_err().code.name, "rtdb/basis-retired", "a pin below the floor is refused");
}

/// The first version stands until the second commit, so a pin at any time between them holds it, and reads of it go on.
#[tokio::test]
async fn a_pin_between_two_commits_keeps_the_version_that_stands_there_open() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    let nothing = writer.forks().pin_time("early", Timestamp(1), longest(Timestamp(1))).await.unwrap_err();
    assert_eq!(nothing.code.name, "rtdb/basis-retired", "no version stands before the first commit");
    cell.at(1_000_000);
    let first = writer.apply_transaction(&put(1, 1, "pinned")).await.unwrap();
    cell.at(3_000_000);
    writer.apply_transaction(&put(2, 2, "second")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let between = Timestamp(first.system_time.0 + 1_000_000);
    let held = writer.forks().pin_time("nightly", between, longest(first.system_time)).await.unwrap();
    assert_eq!(held.time, first.system_time, "it records the time of the version that it holds");
    let again = writer.forks().pin_time("nightly", Timestamp(between.0 + 1), longest(first.system_time)).await.unwrap();
    assert_eq!(again, held, "the same version stands there");
    for key in 4..=5u8 {
        cell.at(i64::from(key) * 1_000_000);
        writer.apply_transaction(&put(key, i64::from(key), "after the pin")).await.unwrap();
        writer.flush_writer().flush().await.unwrap();
    }
    assert!(writer.history_floor().unwrap() <= first.system_time);
    for (asked, child) in [(first.system_time, Uuid::from_u128(0xc3)), (between, Uuid::from_u128(0xc4))] {
        let child = capped_fork_as(&cell, &mut writer, asked, child).await;
        assert_eq!(visible_docs(&child).await, 1, "the pinned state opens at {asked:?}");
    }
}

/// A parked database whose one-microsecond window has passed five flushed writes, a second apart, with a pin at the
/// first's time expiring ten seconds after it, which no witness past it has reached the database's log to expire.
/// Returns the pin's time and expiry.
async fn parked_with_a_pin(cell: &Cell) -> (Timestamp, Timestamp) {
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    cell.at(1_000_000);
    let first = writer.apply_transaction(&put(1, 1, "pinned")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let expires = Timestamp(first.system_time.0 + 10_000_000);
    writer.forks().pin_time("nightly", first.system_time, expires).await.unwrap();
    for key in 2..=5u8 {
        cell.at(i64::from(key) * 1_000_000);
        writer.apply_transaction(&put(key, i64::from(key), "after the pin")).await.unwrap();
        writer.flush_writer().flush().await.unwrap();
    }
    compact_all(&cell, DATABASE, &mut writer).await;
    writer.flush_writer().flush().await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    (first.system_time, expires)
}

#[tokio::test]
async fn restorable_floor_gc_keeps_roots_when_the_raise_is_refused() {
    use logkeeper_contract::{Refusal, WriteError};
    use logkeeper_testkit::{FaultLog, LogCall};

    let cell = Cell::new();
    let (_, expires) = parked_with_a_pin(&cell).await;
    cell.set_keeper_interval(expires.0 + CLOCK_BOUND, expires.0 + CLOCK_BOUND + 1_000);
    let fault = Arc::new(FaultLog::new(cell.logs.handle(1)));
    let log = cell.logs.database_log(Arc::clone(&fault), DATABASE);
    let before = log.head().await.unwrap();
    let roots = root_objects(&cell, DATABASE).await;
    let reclaim = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement);
    fault.inject(LogCall::SetAnnex, WriteError::Definite(Refusal::Busy));
    assert!(reclaim.collect_db(&log).await.is_err());
    assert_eq!(fault.pending(LogCall::SetAnnex), 0);
    assert_eq!(log.head().await.unwrap(), before);
    assert_eq!(root_objects(&cell, DATABASE).await, roots);
    reclaim.collect_db(&log).await.unwrap();
    assert_ne!(log.head().await.unwrap().annex, before.annex);
    assert!(root_objects(&cell, DATABASE).await.len() < roots.len());
}

#[tokio::test]
async fn an_expired_pin_on_a_parked_database_lets_its_roots_be_collected_with_no_record_written() {
    let cell = Cell::new();
    let (_, expires) = parked_with_a_pin(&cell).await;
    cell.set_keeper_interval(expires.0 + CLOCK_BOUND - 1, expires.0 + CLOCK_BOUND + 1_000);
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    let held = root_objects(&cell, DATABASE).await;
    let committed = cell.committed(DATABASE).await;

    cell.time.store(expires.0 + 2 * CLOCK_BOUND, std::sync::atomic::Ordering::SeqCst);
    assert!(root_objects(&cell, DATABASE).await.len() == held.len(), "a node's clock past the expiry expires nothing");
    cell.set_keeper_interval(expires.0 + CLOCK_BOUND, expires.0 + CLOCK_BOUND + 1_000);
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();

    assert!(root_objects(&cell, DATABASE).await.len() < held.len(), "a witness past its expiry lets the pin's roots go");
    assert_eq!(cell.committed(DATABASE).await, committed, "nothing was written to the log");
}

#[tokio::test]
async fn a_collector_judging_pins_on_its_own_logs_witness_retires_an_expired_pins_roots_on_a_parked_database() {
    let cell = Cell::new();
    let (_, expires) = parked_with_a_pin(&cell).await;
    let log = cell.logs.database_log(Arc::new(cell.logs.handle(0)), DATABASE);
    let time = rtdb_log::KeeperTime::new(&log);
    let held = root_objects(&cell, DATABASE).await;
    let committed = cell.committed(DATABASE).await;

    cell.logs.set_time(expires.0 + CLOCK_BOUND - 1);
    Reclamation::over(&cell.passes, time.clone()).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    assert_eq!(root_objects(&cell, DATABASE).await.len(), held.len(), "the keepers have not passed the expiry");

    cell.logs.set_time(expires.0 + CLOCK_BOUND);
    Reclamation::over(&cell.passes, time).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    assert!(root_objects(&cell, DATABASE).await.len() < held.len(), "the log's witness past the expiry lets the pin's roots go");
    assert_eq!(cell.committed(DATABASE).await, committed, "nothing was written to the log");
}

#[tokio::test]
async fn a_pinned_read_holds_the_history_floor_and_the_compaction_horizon_until_it_drops() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    cell.at(1_000_000);
    let first = writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let at = rtdb_value::coord::Version(first.basis.position());
    let (pin, held) = writer.pin_read(at).unwrap();
    assert_eq!(pin.time(), first.system_time, "a pin at the head holds the head's system time");

    for key in 2..=5u8 {
        cell.at(i64::from(key) * 1_000_000);
        writer.apply_transaction(&put(key, i64::from(key), "after the pin")).await.unwrap();
        writer.flush_writer().flush().await.unwrap();
    }
    let follower = cell.reader(DATABASE).await;
    let newest = follower.state().newest_root().unwrap();
    assert!(newest.root_publish.reader_lease_floor <= first.system_time, "the flush's history floor honours the pin");
    assert!(writer.flush_read().compaction_horizon().unwrap() <= first.system_time, "no compaction drops what the pin reads");
    assert_eq!(held.cut().basis.position(), at.0, "the pinned state is the one the pin opened on");
    drop(follower);

    drop(pin);
    cell.at(6_000_000);
    writer.apply_transaction(&put(6, 6, "after the release")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    assert!(writer.flush_read().compaction_horizon().unwrap() > first.system_time, "the floor rises once the pin drops");
}

#[tokio::test]
async fn at_one_shard_a_pin_holds_one_snapshot_across_writes_and_a_flush_and_a_future_version_is_busy() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    cell.at(1_000_000);
    let first = writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    let at = rtdb_value::coord::Version(first.basis.position());
    let (_pin, held) = writer.pin_read(at).unwrap();
    cell.at(2_000_000);
    writer.apply_transaction(&put(2, 2, "second")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    assert_eq!(held.cut().basis.position(), at.0, "both phases read the head the pin opened on");
    assert!(writer.head().cut().basis.position() > at.0);
    let error = writer.pin_read(rtdb_value::coord::Version(at.0 + 1_000)).err().unwrap();
    assert_eq!(error.code, crate::errors::INCOMPLETE);
}

#[tokio::test]
async fn an_expired_pin_releases_roots_while_a_live_pin_still_holds_the_floor() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    cell.at(1_000_000);
    let first = writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let early_expires = Timestamp(first.system_time.0 + 10_000_000);
    writer.forks().pin_time("early", first.system_time, early_expires).await.unwrap();

    cell.at(2_000_000);
    writer.apply_transaction(&put(2, 2, "second")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();

    cell.at(3_000_000);
    let third = writer.apply_transaction(&put(3, 3, "third")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let late_expires = Timestamp(third.system_time.0 + 20_000_000);
    writer.forks().pin_time("late", third.system_time, late_expires).await.unwrap();

    for key in 4..=6u8 {
        cell.at(i64::from(key) * 1_000_000);
        writer.apply_transaction(&put(key, i64::from(key), "after pins")).await.unwrap();
        writer.flush_writer().flush().await.unwrap();
    }
    let follower = cell.reader(DATABASE).await;
    let newest = follower.state().newest_root().unwrap();
    assert!(newest.root_publish.reader_lease_floor > first.system_time);
    assert_eq!(follower.history_floor().unwrap(), first.system_time);
    assert_eq!(follower.state().compaction_horizon(), first.system_time);
    drop(follower);

    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let committed = cell.committed(DATABASE).await;

    cell.set_keeper_interval(early_expires.0 + CLOCK_BOUND - 1, early_expires.0 + CLOCK_BOUND + 1_000);
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    let both_live = root_objects(&cell, DATABASE).await;
    assert!(both_live.len() >= 6);

    cell.set_keeper_interval(early_expires.0 + CLOCK_BOUND, early_expires.0 + CLOCK_BOUND + 1_000);
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    let one_live = root_objects(&cell, DATABASE).await;
    assert!(one_live.len() < both_live.len());
    assert!(one_live.iter().any(|(_, at, _)| *at <= third.basis.position()));

    cell.set_keeper_interval(late_expires.0 + CLOCK_BOUND, late_expires.0 + CLOCK_BOUND + 1_000);
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    let all_expired = root_objects(&cell, DATABASE).await;
    assert!(all_expired.len() < one_live.len());
    assert_eq!(cell.committed(DATABASE).await, committed);
}

#[tokio::test]
async fn a_read_of_an_expired_pins_collected_files_refuses_missing_object() {
    use rtdb_catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_persisted::persisted::{CountRange, ReadKey};
    let cell = Cell::new();
    let (_, expires) = parked_with_a_pin(&cell).await;
    let pinned = root_objects(&cell, DATABASE).await;
    let (_, at, _) = pinned[0].clone();
    let oldest = crate::pipeline::test_support::root_object_at(cell.store.as_ref(), DATABASE, Lsn(at)).await.opened().unwrap();
    // A head at the pinned root itself: a reader opened from it would fold the log up to the newest root.
    let scratch = cell.storage.reader_state(DATABASE).await.unwrap();
    let head = rtdb_tx::replay::Committed::from_cold(DATABASE, &scratch.catalogs, scratch.options.adapter_receipt_retention, &oldest).await.unwrap().transactions.head().clone();
    let files = catalog_files(head.catalog()).await;

    cell.set_keeper_interval(expires.0 + CLOCK_BOUND, expires.0 + CLOCK_BOUND + 1_000);
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    let mut gone = false;
    for file in &files {
        gone |= !cell.stored(file).await;
    }
    assert!(gone, "collection took a file only the expired pin held");

    let key = ReadKey::Count { table: table(), range: CountRange::Present { columns: vec!["text".into()], valid_at: None } };
    let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 1 << 20, l0_files_per_table: u32::MAX }).unwrap().admit(0, 0).unwrap();
    let refused = rtdb_fold_persisted::persisted::prefetch(&head, &scratch.buffers, &std::collections::BTreeSet::from([key]), head.cut(), &mut admission).await
        .err().expect("a read of a collected file never answers");
    assert!(refused.is(&rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::MissingObject)), "it refuses as a missing object: {refused:?}");
}

#[tokio::test]
async fn a_pin_beyond_the_maximum_window_is_refused_and_one_within_it_holds() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let first = writer.apply_transaction(&put(1, 1, "pinned")).await.unwrap();
    let beyond = writer.forks().pin_time("nightly", first.system_time, Timestamp(longest(first.system_time).0 + 1)).await.unwrap_err();
    assert_eq!(beyond.code.name, rtdb_value::error::PIN_OUT_OF_WINDOW, "a pin is not taken past the maximum window");
    assert!(writer.head().meta.pin("nightly").is_none());
    let held = writer.forks().pin_time("nightly", first.system_time, longest(first.system_time)).await.unwrap();
    assert_eq!(held.expires, longest(first.system_time));
    assert_eq!(cell.reader(DATABASE).await.head().meta.oldest_pin(), Some(first.system_time), "a follower folds it alike");
}

#[tokio::test]
async fn a_fork_at_a_pins_time_works_after_the_window_has_passed_it() {
    let cell = Cell::new();
    let (mut writer, time) = pinned_past_the_window(&cell).await;
    assert!(writer.fork_history().restorable_range().await.unwrap().from <= time);
    let child = capped_fork(&cell, &mut writer, time).await;
    assert_eq!(visible_docs(&child).await, 1, "the fork reads the state at the pin's time");
}

#[tokio::test]
async fn a_parked_fork_census_recounts_an_inherited_erase_with_row_reads_disabled() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "kept")).await.unwrap();
    let expected = parent.head().meta.census_aggregate().clone();
    parent.apply_transaction(&put(2, 2, "erased after the fork")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    let birth_time = cell.logs.keeper_time(DATABASE).witness().await.unwrap().upper();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    assert_eq!(child.head().meta.census_fold().moment_time(), birth_time);
    let sealed = child.db_log.seat().unwrap().segment();
    let parked = child.seat_lifecycle().park_cold().await.unwrap();
    let cold = child.seat_lifecycle().seal_parked(parked).await.unwrap();
    child.write_view().drop_parked_history(&cell.logs.observer(CHILD), &sealed, cold.value.checkpoint().unwrap()).await.unwrap();
    let before = cell.logs.observer(CHILD).observe_head().await.unwrap();

    cell.erase(&mut parent, &erase(3, 2)).await.unwrap();
    let log = cell.logs.observer(CHILD);
    let mut stale_reader = cell.storage.recorded_reader_state_at_head(log, before.head.clone()).await.unwrap();
    assert!(!stale_reader.confirm_recorded_masks(before.head.value.recorded().0).await.unwrap(),
        "an inherited erase cannot change census totals at the child's unadvanced head version");

    let mut child = cell.writer(CHILD, 1).await;
    assert!(child.apply_lineage_masks().await.unwrap());
    let parked = child.seat_lifecycle().park_cold().await.unwrap();
    child.seat_lifecycle().seal_parked(parked).await.unwrap();
    let after = cell.logs.observer(CHILD).observe_head().await.unwrap();
    assert!(after.head.version > before.head.version, "applying the inherited erase mask advances the child head version");

    let reader = cell.reader(CHILD).await;
    assert_eq!(visible_docs(&reader).await, expected.total().unwrap().live_keys);
    drop(reader);
    let row_reads = cell.row_reads();

    let log = cell.logs.observer(CHILD);
    let observed = log.observe_head().await.unwrap();
    let mut reader = cell.storage.recorded_reader_state_at_head(log, observed.head.clone()).await.unwrap();
    assert_eq!(reader.recorded_census(observed.cut.time_micros.map(Timestamp)).await.unwrap(), expected);
    assert!(reader.confirm_recorded_masks(observed.head.value.recorded().0).await.unwrap());
    assert_eq!(cell.row_reads(), row_reads, "the read opened no row unit");
}

#[tokio::test]
async fn an_erase_after_a_pin_is_absent_at_the_pins_time_before_and_after_its_masked_rewrite() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    writer.apply_transaction(&put(2, 2, "kept")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let time = writer.head().cut().system_time;
    writer.forks().pin_time("nightly", time, longest(time)).await.unwrap();
    cell.erase(&mut writer, &erase(3, 1)).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let child = capped_fork(&cell, &mut writer, time).await;
    assert_eq!(visible_docs(&child).await, 1, "before the rewrite, the erase is absent at the pin's time");
    drain(&cell, DATABASE, &mut writer, 10).await;
    let later = capped_fork_as(&cell, &mut writer, time, Uuid::from_u128(0xc2)).await;
    assert_eq!(visible_docs(&later).await, 1, "after the rewrite too");
    let catalog = Arc::clone(writer.state().transactions.head().catalog());
    assert_eq!(catalog.tries(&table()).await.unwrap().files().iter().filter(|file| file.tainted).count(), 0,
        "after the rewrite, no file the pin keeps holds the erased rows");
}

#[tokio::test]
async fn a_fork_at_the_earliest_restorable_time_serves_store_reads_there() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let first = parent.apply_transaction(&put(1, 1, "first")).await.unwrap();
    parent.flush_writer().flush().await.unwrap();
    parent.apply_transaction(&put(2, 2, "second")).await.unwrap();
    let range = parent.fork_history().restorable_range().await.unwrap();
    let cut = range.from.max(first.system_time);
    assert!(parent.forks().fork_point(Timestamp(range.from.0.saturating_sub(1))).await.is_err() || range.from == Timestamp::MIN,
        "a time below the range is refused");

    let child = capped_fork(&cell, &mut parent, cut).await;
    assert_eq!(visible_docs(&child).await, 1);
}

#[tokio::test]
async fn a_grandchild_of_a_child_that_never_wrote_forks_from_its_first_root_and_reads_the_grandparent_under_the_cap() {
    const GRANDCHILD: Uuid = Uuid::from_u128(0x823456789abcdef0123456789abcdef0);
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "under the cap")).await.unwrap();
    parent.flush_writer().flush().await.unwrap();
    let cut = parent.head().cut().system_time;
    cell.at(20);
    parent.apply_transaction(&put(2, 2, "above the cap")).await.unwrap();
    let mut child = capped_fork(&cell, &mut parent, cut).await;

    let (at, root) = child.forks().retained_root(None).await.unwrap();
    cell.child_for(GRANDCHILD, CHILD, at, root).await;
    let mut grandchild = cell.writer(GRANDCHILD, 1).await;
    assert_eq!(visible_docs(&grandchild).await, 1);
    assert!(grandchild.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.is_ok() && grandchild.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap()).await.is_err());
}

#[tokio::test]
async fn a_grandchild_capped_inside_its_parents_range_reads_each_ancestors_rows_at_or_below_their_caps_before_any_rewrite() {
    const GRANDCHILD: Uuid = Uuid::from_u128(0x723456789abcdef0123456789abcdef0);
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "under the child's cap")).await.unwrap();
    parent.flush_writer().flush().await.unwrap();
    let cut = parent.head().cut().system_time;
    cell.at(20);
    parent.apply_transaction(&put(2, 2, "above the child's cap")).await.unwrap();
    let mut child = capped_fork(&cell, &mut parent, cut).await;
    cell.at(30);
    child.apply_transaction(&put(3, 3, "under the grandchild's cap")).await.unwrap();
    child.flush_writer().flush().await.unwrap();
    let child_cut = child.head().cut().system_time;
    cell.at(40);
    child.apply_transaction(&put(4, 4, "above the grandchild's cap")).await.unwrap();

    let mut grandchild = capped_fork_as(&cell, &mut child, child_cut, GRANDCHILD).await;
    assert_eq!(visible_docs(&grandchild).await, 2);
    for (key, kept) in [(1, true), (2, false), (3, true), (4, false)] {
        assert_eq!(grandchild.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([(key).max(1); 16]).unwrap()).await.is_ok(), kept, "write {key}");
    }
}

#[tokio::test]
async fn a_write_between_a_flush_cut_and_its_publish_is_read_by_a_fork_capped_above_it_and_not_by_one_born_at_the_cut() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "under the cut")).await.unwrap();
    let writer_epoch = parent.authority().unwrap();
    let upload = parent.flush_writer().begin_cut(writer_epoch, super::flush::Trigger::Park).await.unwrap().expect("the row is due");
    cell.at(20);
    let cap = parent.apply_transaction(&put(2, 2, "between the cut and its publish")).await.unwrap().system_time;
    let uploaded = upload.upload().await.unwrap();
    parent.flush_writer().finish_cut(writer_epoch, uploaded).await.unwrap().expect("the cut publishes");
    let (at, root) = parent.state().root_history.newest_covered(None).unwrap();
    cell.child(DATABASE, at, root).await;
    let mut at_cut = cell.writer(CHILD, 1).await;
    assert_eq!(visible_docs(&at_cut).await, 1, "the child born on the cut's root reads only the row under it");
    assert!(at_cut.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap()).await.is_err(), "the write between the cut and its publish is not the child's");

    cell.at(30);
    parent.apply_transaction(&put(3, 3, "above the later cap")).await.unwrap();
    let mut above = capped_fork_as(&cell, &mut parent, cap, SIBLING).await;
    assert_eq!(visible_docs(&above).await, 2, "a fork capped above the write reads it");
    assert!(above.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap()).await.is_ok() && above.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap()).await.is_err());
}

#[tokio::test]
async fn a_capped_fork_keeps_an_inherited_file_straddling_its_cap_and_reads_only_its_rows_at_or_below_the_cap() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "under the cap")).await.unwrap();
    cell.at(20);
    let cap = parent.apply_transaction(&put(2, 2, "at the cap")).await.unwrap().system_time;
    cell.at(30);
    parent.apply_transaction(&put(3, 3, "above the cap")).await.unwrap();

    let child = capped_fork(&cell, &mut parent, cap).await;
    let head = child.head().make_resident(&[table()]).await.unwrap();
    let files = head.snapshot().trie_entries(&table()).unwrap().into_iter().map(|trie| trie.fork_cap.map(|cap| cap.system_time)).collect::<Vec<_>>();
    assert_eq!(files, [Some(cap)], "the one file holding all three rows is kept under the cap");
    assert_eq!(visible_docs(&child).await, 2, "and only its rows at or below the cap are read");
}

#[tokio::test]
async fn a_grandchild_of_a_capped_child_keeps_both_caps_until_it_has_rewritten_what_it_inherits() {
    const GRANDCHILD: Uuid = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "before the cut")).await.unwrap();
    parent.flush_writer().flush().await.unwrap();
    let cut = parent.head().cut().system_time;
    parent.apply_transaction(&put(2, 2, "after the cut")).await.unwrap();
    let mut child = capped_fork(&cell, &mut parent, cut).await;
    child.apply_transaction(&put(3, 3, "the child's own")).await.unwrap();
    child.flush_writer().flush().await.unwrap();
    let child_cut = child.head().cut().system_time;
    child.apply_transaction(&put(4, 4, "after the child's cut")).await.unwrap();

    let mut grandchild = capped_fork_as(&cell, &mut child, child_cut, GRANDCHILD).await;
    assert_eq!(grandchild.head().meta.fork_caps().len(), 2);
    materialize(&cell, GRANDCHILD, &mut grandchild, 20).await;
    for (key, kept) in [(1, true), (2, false), (3, true), (4, false)] {
        assert_eq!(grandchild.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([(key).max(1); 16]).unwrap()).await.is_ok(), kept, "write {key}");
    }
}

/// A durable stub of Pass C's due reporter: the last `(ReportPosition, DueSet)` reported for each database.
#[derive(Default)]
struct DueItems {
    /// Takes the due before an erase and refuses every other report.
    arms_alone: std::sync::atomic::AtomicBool,
    armed: std::sync::Mutex<std::collections::BTreeMap<Uuid, (rtdb_attachment::due::ReportPosition, rtdb_attachment::due::DueSet)>>,
    failing: std::sync::atomic::AtomicBool,
    /// Each error is a refusal for good.
    refusing: std::sync::atomic::AtomicBool,
}

impl rtdb_row_deadlines::review::DeadlineReviews for DueItems {
    fn clear_ended_row_deadlines<'a>(
        &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
        _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
        Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
    }
}

impl rtdb_dues::DueReporter for DueItems {
    fn refuses_for_good(&self, _: &Anomaly) -> bool { self.refusing.load(Ordering::SeqCst) }
    fn report<'a>(
        &'a self,
        database: Uuid,
        position: rtdb_attachment::due::ReportPosition,
        set: &'a rtdb_attachment::due::DueSet,
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        let before_an_erase = set.by_key().keys().eq([&rtdb_attachment::due::DueKey::HeldCopies]);
        let reported = if self.failing.load(Ordering::SeqCst) || self.arms_alone.load(Ordering::SeqCst) && !before_an_erase {
            Err(Anomaly::from_code(rtdb_value::error::Code::new("test/due-items", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable)), "The due items are unavailable"))
        } else {
            self.armed.lock().unwrap().insert(database, (position, set.clone()));
            Ok(())
        };
        Box::pin(async move { reported })
    }
    fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a rtdb_dues::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
    fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: rtdb_dues::HeadRead<'a, rtdb_dues::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
    fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [rtdb_dues::RowDeadlineDue], _: rtdb_dues::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
}

impl DueItems {
    fn report_of(&self, database: Uuid) -> Option<(rtdb_attachment::due::ReportPosition, rtdb_attachment::due::DueSet)> {
        self.armed.lock().unwrap().get(&database).cloned()
    }

    fn set(&self, database: Uuid) -> Option<rtdb_attachment::due::DueSet> {
        self.report_of(database).map(|(_, set)| set)
    }

    fn has(&self, database: Uuid, key: &rtdb_attachment::due::DueKey) -> bool {
        self.set(database).is_some_and(|set| set.by_key().contains_key(key))
    }
}

#[tokio::test]
async fn an_erase_is_acknowledged_only_after_the_control_plane_holds_its_erase_job() {
    use rtdb_dues::Disposition;
    use rtdb_attachment::due::DueKey;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let due = Arc::new(DueItems::default());
    writer.options.due_reporter = Some(due.clone());
    writer.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    cell.erase(&mut writer, &erase(2, 1)).await.unwrap();
    assert!(due.has(DATABASE, &DueKey::Erase), "the erase's reply waits for its armed job");
    assert_eq!(due.report_of(DATABASE), Some(writer.erasure().due_report(false, Disposition::Serving).await.unwrap()), "the reporter holds the full set, not a delta");
}

#[tokio::test]
async fn publication_shares_the_applied_erase_obligation_and_preserves_control_coordinates() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    cell.erase(&mut writer, &erase(2, 1)).await.unwrap();
    let visible = writer.apply_transaction(&put(3, 2, "visible")).await.unwrap();
    let state = writer.state();
    let pipeline = &writer.seat.phase.writer().unwrap().pipeline;
    assert!(std::ptr::eq(pipeline.durable().owed_notice().unwrap(), state.transactions.owed_notice().unwrap()));
    assert!(Arc::ptr_eq(&pipeline.durable().head().meta, &state.transactions.head().meta));
    let mirror = writer.exact_mirror();
    let prior = mirror.probe(visible.basis).unwrap();
    assert_eq!(prior.committed_lsn, state.head);
    assert_eq!(prior.head.applied_version(), visible.basis.version());

    let authority = writer.authority().unwrap();
    writer.writes().append_control(authority, Record::Beacon).await.unwrap();
    let current = mirror.probe(visible.basis).unwrap();
    assert_eq!(current.head.cut(), prior.head.cut());
    assert_eq!(current.committed_lsn, writer.state().head);
    assert!(current.committed_lsn > prior.committed_lsn);
    assert_eq!(current.head.applied_version(), writer.state().version_at(current.committed_lsn).unwrap());
    assert_eq!(current.head.applied_version(), writer.durable_transactions().unwrap().head().applied_version());
    assert_eq!(prior.head.applied_version(), visible.basis.version());
    assert!(current.ledgers_unchanged().await.unwrap());
    cell.erase(&mut writer, &erase(4, 2)).await.unwrap();
    assert!(!current.ledgers_unchanged().await.unwrap());
    assert!(!prior.ledgers_unchanged().await.unwrap());
}

#[tokio::test]
async fn idle_reclaim_replays_a_local_commit_through_repeated_notice_and_mark_failures() {
    use rtdb_attachment::due::DueKey;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let due = Arc::new(DueItems::default());
    writer.options.due_reporter = Some(due.clone());
    writer.apply_transaction(&put(1, 1, "erase")).await.unwrap();
    let marks = cell.storage.masking_marks().cloned().unwrap();
    cell.faults.fail_next_write("/erase-ledger/");
    let unacknowledged = cell.erase(&mut writer, &erase(2, 1)).await.unwrap_err();
    assert!(unacknowledged.prior_use_unknown(), "the erase is durable, so its failure is no refusal");
    let position = writer.state().transactions.owed_notice().unwrap().at().0;
    assert!(writer.erasure_reader.reading().unwrap().erasures().unresolved().is_empty());
    assert_eq!(marks.purge_positions(cell.store.as_ref(), DATABASE).await.unwrap(), (vec![], false));
    cell.faults.fail_next_write("/erase-ledger/");
    assert!(writer.erasure_work().reclaim_keys().await.is_err());
    cell.marks.failing.store(true, Ordering::SeqCst);
    assert!(writer.erasure_work().reclaim_keys().await.is_err());
    cell.marks.failing.store(false, Ordering::SeqCst);
    assert_eq!(marks.purge_positions(cell.store.as_ref(), DATABASE).await.unwrap(), (vec![], true));
    writer.erasure_work().reclaim_keys().await.unwrap();
    assert_eq!(marks.purge_positions(cell.store.as_ref(), DATABASE).await.unwrap(), (vec![position], false));
    assert_eq!(writer.erasure_reader.reading().unwrap().mark().newest(*DATABASE.as_bytes()), Some(position));
    assert!(due.has(DATABASE, &DueKey::Erase));
}

/// The erase committed and its writer failed before the mark. A status that reported it then would tell its caller of an
/// erase that no fork had received.
#[tokio::test]
async fn a_status_reports_an_erase_only_once_its_mark_is_raised() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    let marks = cell.storage.masking_marks().cloned().unwrap();
    let request = erase(2, 1);
    cell.marks.failing.store(true, Ordering::SeqCst);
    assert!(cell.erase(&mut writer, &request).await.unwrap_err().prior_use_unknown());
    let position = writer.state().transactions.owed_notice().unwrap().at().0;
    assert!(writer.writes().tx_status(&request.key).await.is_err(), "the writer cannot raise the mark");
    let conflict = writer.apply_transaction(&put(2, 9, "another request under the key")).await.unwrap_err();
    assert!(conflict.prior_use_unknown(), "a conflict tells of the erase as a status does: {conflict}");
    cell.marks.failing.store(false, Ordering::SeqCst);

    let mut reader = cell.reader(DATABASE).await;
    let pending = reader.writes().tx_status(&request.key).await.unwrap_err();
    assert_eq!(pending.code, crate::errors::TRANSACTION_PENDING);
    assert!(pending.prior_use_unknown(), "the erase committed, so no refusal may say that it did not");
    assert!(marks.read(DATABASE).await.unwrap().erase < Some(position));

    assert_eq!(writer.writes().tx_status(&request.key).await.unwrap().basis.position(), position);
    assert_eq!(marks.read(DATABASE).await.unwrap().erase, Some(position));
    assert_eq!(reader.writes().tx_status(&request.key).await.unwrap().basis.position(), position);
}

/// The erase committed and its mark did not rise. A root over it would leave the next opening without a notice, and that
/// opening would report the erase while every descendant still serves its row.
#[tokio::test]
async fn a_head_root_and_a_fork_wait_for_the_mark_of_the_erase_below_them() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let marks = cell.storage.masking_marks().cloned().unwrap();
    writer.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().unwrap();
    let newest = writer.state().newest_root().unwrap().at;
    cell.marks.failing.store(true, Ordering::SeqCst);
    assert!(cell.erase(&mut writer, &erase(2, 1)).await.unwrap_err().prior_use_unknown());
    let position = writer.state().transactions.owed_notice().unwrap().at().0;
    let refused = writer.apply_transaction(&put(3, 2, "later")).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::ERASE_UNFINISHED);
    let erased = writer.head().cut().system_time;
    let epoch = writer.authority().unwrap();

    let refused = writer.flush_writer().publish_current_root(epoch).await.unwrap_err();
    assert_ne!(refused.code, crate::errors::ROOT_COVERS_UNFLUSHED, "the owed mark is asked before the rows");
    assert_eq!(writer.erasure().told_through(rtdb_value::coord::Version(position)).await.unwrap_err().code, crate::errors::ROOT_OVERTAKEN);
    assert!(writer.forks().fork_point(erased).await.is_err(), "a fork takes no cut over the unmarked erase");
    assert_eq!(writer.state().newest_root().unwrap().at, newest, "no root was published");
    cell.marks.failing.store(false, Ordering::SeqCst);

    writer.forks().fork_point(erased).await.unwrap();
    assert_eq!(marks.read(DATABASE).await.unwrap().erase, Some(position));
    assert!(writer.state().newest_root().unwrap().root_publish.frontier.0 >= position);
}

#[tokio::test]
async fn recovered_erase_acknowledgement_carries_the_advanced_masking_mark() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "erase first")).await.unwrap();
    cell.erase(&mut writer, &erase(2, 1)).await.unwrap();
    let visible = writer.apply_transaction(&put(3, 2, "erase on recovery")).await.unwrap();
    let cut = rtdb_value::coord::TimedCut { basis: visible.basis, system_time: visible.system_time };
    assert_eq!(visible_docs_at(&writer, cut).await, 1);
    let marks = cell.storage.masking_marks().cloned().unwrap();
    let before = marks.read(DATABASE).await.unwrap().erase.unwrap();

    cell.marks.failing.store(true, Ordering::SeqCst);
    assert!(cell.erase(&mut writer, &erase(4, 2)).await.is_err());
    let pending = writer.state().transactions.owed_notice().unwrap().at().0;
    let [entries, ..] = rtdb_erase_ledger::erase_ledger::prefixes(cell.storage.domain_name(), DATABASE).unwrap();
    let key = rtdb_blob::key::ObjectKey::new(format!("{entries}/{pending:016x}")).unwrap();
    let seal = cell.storage.units().seal_of(&key).await.unwrap();
    let published = cell.keyrings.recorded_objects(seal.ring()).await.unwrap().unwrap();
    assert!(published.iter().any(|name| name == key.as_str()));
    assert_eq!(marks.read(DATABASE).await.unwrap().erase, Some(before));
    drop(writer);

    cell.marks.failing.store(false, Ordering::SeqCst);
    let _successor = cell.writer(DATABASE, 2).await;
    assert_eq!(marks.read(DATABASE).await.unwrap().erase, Some(pending));
    assert_eq!(visible_docs_at(&cell.reader(DATABASE).await, cut).await, 0);
}

/// Unrun. Nobody may ask for the database again after the record, so the due that finishes the erase stands before it.
#[tokio::test]
async fn an_erase_whose_due_cannot_be_armed_is_not_recorded() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let due = Arc::new(DueItems::default());
    writer.options.due_reporter = Some(due.clone());
    writer.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    let head = writer.head().cut();
    due.failing.store(true, Ordering::SeqCst);
    assert!(cell.erase(&mut writer, &erase(2, 1)).await.is_err());
    assert_eq!(writer.head().cut(), head);
    due.failing.store(false, Ordering::SeqCst);
    assert!(cell.erase(&mut writer, &erase(2, 1)).await.unwrap().erasure.is_some(), "the writer serves on, and the same request erases");
}

#[tokio::test]
async fn an_erase_whose_obligations_fail_to_arm_is_still_acknowledged_and_the_next_reclaim_pass_arms_them() {
    use rtdb_dues::Disposition;
    use rtdb_attachment::due::DueKey;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let due = Arc::new(DueItems::default());
    due.arms_alone.store(true, Ordering::SeqCst);
    writer.options.due_reporter = Some(due.clone());
    writer.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    let receipt = cell.erase(&mut writer, &erase(2, 1)).await.expect("the committed erase is acknowledged");
    assert_eq!(receipt.erasure, rtdb_history::erasure_time::legal_erase_by(receipt.system_time), "the erase committed: {:?}", receipt.erasure);
    assert!(!due.has(DATABASE, &DueKey::Erase));
    assert!(writer.erasure_work().finish_erases().await.is_err(), "the due before the erase stays while the erase job is not armed");

    due.arms_alone.store(false, Ordering::SeqCst);
    assert!(writer.erasure_work().finish_erases().await.unwrap());
    assert!(due.has(DATABASE, &DueKey::Erase), "the act of the due arms the erase job");
    writer.erasure_work().reclaim_keys().await.unwrap();
    assert!(due.has(DATABASE, &DueKey::Erase), "the next reclaim pass reports what the erase owes");
    assert_eq!(due.report_of(DATABASE), Some(writer.erasure().due_report(false, Disposition::Serving).await.unwrap()));
}

#[tokio::test]
async fn cold_fork_restore_uses_the_inherited_version_before_the_first_frame() {
    use rtdb_catalog::page_names::database_id;
    use rtdb_fold_persisted::history::DbHead;
    use rtdb_catalog::publish::ForkEdge;
    use rtdb_frame_evidence::frame_header::FrameCoordinates;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut reader = cell.reader(DATABASE).await;
    let state = reader.seat.phase.ready_mut().unwrap();
    let parent = [4; 16];
    let head = state.transactions.head().clone();
    let meta = DbHead::clone(&head.meta)
        .with_edge(ForkEdge { predecessor: database_id(Uuid::from_bytes(parent)), through: rtdb_value::coord::Lsn(7), frontier: Version(57), evidence: [0; 32] })
        .with_ancestors(parent, 47, &DbHead::genesis(parent));
    state.transactions.rebase(head.with_meta(Arc::new(meta))).unwrap();
    state.head = Lsn(7);
    state.stream = FrameCoordinates::aligned(50);

    let history = reader.fork_history();
    assert!(history.at_restore_head(Version(47)).unwrap());
    assert!(!history.at_restore_head(Version(7)).unwrap());
    assert!(!history.at_restore_head(Version(46)).unwrap());
}

#[tokio::test]
async fn due_report_uses_the_log_position_of_an_offset_head() {
    use rtdb_dues::Disposition;
    use rtdb_frame_evidence::frame_header::FrameCoordinates;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let state = writer.seat.phase.ready_mut().unwrap();
    let at = state.head;
    let version = Version(at.0 + 40);
    state.stream = FrameCoordinates::aligned_at(at, version).unwrap();

    let (report, _) = writer.erasure().due_report(false, Disposition::Serving).await.unwrap();
    assert_eq!(report.sealed_lsn(), Some(rtdb_value::coord::Lsn(at.0)));
}

#[tokio::test]
async fn a_later_fold_of_the_obligations_has_a_through_no_lower_than_an_earlier_one_across_a_takeover() {
    use rtdb_dues::Disposition;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let due = Arc::new(DueItems::default());
    writer.options.due_reporter = Some(due.clone());
    writer.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    let (before, _) = writer.erasure().due_report(false, Disposition::Serving).await.unwrap();
    cell.erase(&mut writer, &erase(2, 1)).await.unwrap();
    let (armed, _) = due.report_of(DATABASE).expect("the erase reported its set");
    assert!(armed.sealed_lsn() > before.sealed_lsn(), "the erase's set is folded at a later head");
    drop(writer);

    let (folded, _) = cell.reader(DATABASE).await.erasure().due_report(false, Disposition::Serving).await.unwrap();
    assert!(folded.sealed_lsn() >= armed.sealed_lsn(), "storage folds at the head the writer left");
    let mut successor = cell.writer(DATABASE, 2).await;
    successor.options.due_reporter = Some(due.clone());
    let (taken, _) = successor.erasure().due_report(false, Disposition::Serving).await.unwrap();
    assert!(taken.sealed_lsn() >= folded.sealed_lsn(), "the successor's folds order after its predecessor's");
    successor.apply_transaction(&put(3, 3, "after the takeover")).await.unwrap();
    assert!(successor.erasure().due_report(false, Disposition::Serving).await.unwrap().0.sealed_lsn() > taken.sealed_lsn());
    successor.erasure_work().reclaim_keys().await.unwrap();
    assert!(due.report_of(DATABASE).expect("the reclaim pass reported").0.sealed_lsn() >= taken.sealed_lsn());
}

#[tokio::test]
async fn a_park_right_after_an_erase_hands_over_its_erase_job() {
    use rtdb_attachment::due::DueKey;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    cell.erase(&mut writer, &erase(2, 1)).await.unwrap();
    let parked = writer.flush_writer().park().await.unwrap();
    assert!(parked.due.by_key().contains_key(&DueKey::Erase));
}

#[tokio::test]
async fn a_follower_opened_from_the_root_cut_after_a_definition_folds_it_once() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let declared = writer.apply_transaction(&ttl(2, 1_000_000)).await.unwrap();
    assert!(matches!(declared.outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then), "{declared:?}");
    assert!(!writer.head().live().last_writes().is_empty(), "the definition writes its receipt and catalog rows");
    let (at, _) = writer.forks().retained_root(None).await.unwrap();
    let (_, newest) = writer.state().root_publishes.clone().unwrap();
    assert_eq!(newest.root_publish.through.0, at);
    assert!(newest.root_publish.through.0 >= declared.basis.position(), "the newest root covers the definition");

    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.head().cut(), writer.head().cut());
    assert_eq!(base_checkpoint(&follower.head()).fold_digest(rtdb_value::coord::Lsn(0)).unwrap(), base_checkpoint(&writer.head()).fold_digest(rtdb_value::coord::Lsn(0)).unwrap(),
        "the follower folds the definition once, from the root alone");
    let ttl_at = |database: &WriterCore| database.head().meta
        .definition_at(&table(), database.head().cut().system_time).and_then(|definition| definition.ttl_micros);
    assert_eq!(ttl_at(&follower), Some(1_000_000));

    writer.apply_transaction(&put(3, 3, "after")).await.unwrap();
    let mut follower = cell.reader(DATABASE).await;
    assert!(follower.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap()).await.is_ok(), "the log after the root replays onto it");
    assert_eq!(base_checkpoint(&follower.head()).fold_digest(rtdb_value::coord::Lsn(0)).unwrap(), base_checkpoint(&writer.head()).fold_digest(rtdb_value::coord::Lsn(0)).unwrap());
}

#[tokio::test]
async fn a_catalog_only_root_is_not_cut_over_unflushed_rows_and_the_flush_root_covers_them() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    writer.apply_transaction(&ttl(2, 1_000_000)).await.unwrap();
    writer.apply_transaction(&put(3, 3, "live")).await.unwrap();
    writer.apply_transaction(&ttl(4, 2_000_000)).await.unwrap();
    let writer_epoch = writer.authority().unwrap();
    let newest = writer.state().root_publishes.clone().unwrap().1.root_publish;
    assert_eq!(writer.flush_writer().publish_catalog(writer_epoch).await.unwrap(), None, "a live row keeps the catalog-only root uncut");
    assert_eq!(writer.state().root_publishes.clone().unwrap().1.root_publish, newest);

    writer.flush_writer().park().await.unwrap();
    let mut follower = cell.reader(DATABASE).await;
    assert!(follower.head().live().last_writes().is_empty(), "the follower opens from the parked root alone");
    assert!(follower.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap()).await.is_ok(), "the write is in the root's files");
    assert_eq!(base_checkpoint(&follower.head()).fold_digest(rtdb_value::coord::Lsn(0)).unwrap(), base_checkpoint(&writer.head()).fold_digest(rtdb_value::coord::Lsn(0)).unwrap());
}

#[tokio::test]
async fn roots_with_equal_images_at_different_positions_both_replay() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let mut follower = cell.reader(DATABASE).await;
    let writer_epoch = writer.authority().unwrap();
    let mut roots = Vec::new();
    for _ in 0..2 {
        writer.writes().append_control(writer_epoch, Record::Beacon).await.unwrap();
        writer.flush_writer().publish_root(writer_epoch, super::flush::RootCut::Head).await.unwrap();
        roots.push(writer.state().root_publishes.clone().unwrap().1.root_publish);
    }
    assert_ne!(roots[0].root, roots[1].root, "a beacon leaves the image unchanged, and each page has its own salt");
    assert!(roots[0].through < roots[1].through);

    follower.refresh().await.unwrap();
    let newest = follower.state().root_publishes.clone().unwrap().1.root_publish;
    assert_eq!((newest.through, newest.root), (roots[1].through, roots[1].root), "the follower folds both as new roots");
    assert_eq!(base_checkpoint(&follower.head()).fold_digest(rtdb_value::coord::Lsn(0)).unwrap(), base_checkpoint(&writer.head()).fold_digest(rtdb_value::coord::Lsn(0)).unwrap());
    let mut reopened = cell.reader(DATABASE).await;
    assert!(reopened.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.is_ok(), "a database opens from the later root");
}

/// A follower checks a root against its page, since the digest alone hides what the page holds. One that is so late that
/// the page is gone opens on the newest root instead.
#[tokio::test]
async fn a_follower_that_meets_the_record_of_a_collected_root_goes_on_from_a_newer_one() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let mut follower = cell.reader(DATABASE).await;
    let writer_epoch = writer.authority().unwrap();
    writer.writes().append_control(writer_epoch, Record::Beacon).await.unwrap();
    writer.flush_writer().publish_root(writer_epoch, super::flush::RootCut::Head).await.unwrap();
    let collected = writer.state().root_publishes.clone().unwrap().1.root;
    writer.apply_transaction(&put(2, 2, "after")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let newest = writer.state().root_publishes.clone().unwrap().1.root;
    assert_ne!(collected, newest);
    let top = rtdb_catalog::page_names::root_key(&collected, &cell.passes.object_names(DATABASE).await.unwrap()).unwrap();
    cell.lose(&top).await;

    follower.refresh().await.unwrap();
    assert_eq!(follower.head().cut(), writer.head().cut());
    assert_eq!(follower.state().root_publishes.clone().unwrap().1.root, newest);
    assert!(follower.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap()).await.is_ok());
}

#[tokio::test]
async fn an_exact_fork_covers_an_untimed_position_after_an_equal_catalog_image() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let written = writer.apply_transaction(&put(1, 1, "kept")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let writer_epoch = writer.authority().unwrap();
    writer.writes().append_control(writer_epoch, Record::Beacon).await.unwrap();
    let version = writer.state().stream.version(writer.state().head).unwrap();
    let previous = writer.state().root_publishes.clone().unwrap().1.root_publish;
    assert!(!previous.covers_version(version));

    let from = rtdb_fold_persisted::persisted::history::ForkFrom::Position(version.0);
    let fork = writer.forks().fork_root(CHILD, from).await.unwrap();
    assert_eq!(fork.exact(), Some((version, written.system_time)));
    let registered = writer.state().root_publishes.clone().unwrap().1.root_publish;
    assert!(registered.covers_version(version));
    assert_eq!(fork.point.root, registered.root);
}

#[tokio::test]
async fn a_fork_from_a_catalog_only_root_inherits_the_definition_since_the_last_flush() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    parent.flush_writer().flush().await.unwrap().expect("live rows are due");
    let declared = parent.apply_transaction(&ttl(2, 1_000_000)).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    assert!(at >= declared.basis.position(), "the retained root covers the definition");

    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    let head = child.head();
    assert_eq!(head.meta.definition_at(&table(), head.cut().system_time).and_then(|definition| definition.ttl_micros),
        Some(1_000_000));
    assert!(child.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.is_ok());
}

#[tokio::test]
async fn abandoned_upload_resumes_before_the_next_live_cut_and_then_goes_quiet() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    let epoch = writer.authority().unwrap();
    let first = writer.flush_writer().begin_cut(epoch, flush::Trigger::Park).await.unwrap().unwrap();
    let frozen = writer.state().cut.as_ref().unwrap().through();
    drop(first);
    writer.apply_transaction(&put(2, 2, "later")).await.unwrap();
    let before_resume = writer.state().head;
    let resumed = writer.flush_writer().begin_cut(epoch, flush::Trigger::Park).await.unwrap().unwrap();
    assert_eq!(writer.state().head, before_resume);
    let uploaded = resumed.upload().await.unwrap();
    assert_eq!(uploaded.frontier, frozen);
    writer.flush_writer().finish_cut(epoch, uploaded).await.unwrap().unwrap();

    let next = writer.flush_writer().begin_cut(epoch, flush::Trigger::Park).await.unwrap().unwrap();
    let uploaded = next.upload().await.unwrap();
    assert!(uploaded.frontier > frozen);
    writer.flush_writer().finish_cut(epoch, uploaded).await.unwrap().unwrap();
    let settled = writer.state().head;
    assert!(writer.flush_writer().begin_cut(epoch, flush::Trigger::Park).await.unwrap().is_none());
    assert_eq!(writer.state().head, settled);
}

#[tokio::test]
async fn writes_commit_while_a_cut_uploads_and_a_follower_from_its_root_has_every_acknowledged_write() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "frozen")).await.unwrap();
    let writer_epoch = writer.authority().unwrap();
    let upload = writer.flush_writer().begin_cut(writer_epoch, flush::Trigger::Park).await.unwrap().expect("live rows are due");
    let cut = writer.state().cut.clone().expect("the FlushCut folded");
    let prefix: Vec<_> = writer.db_log.records(Lsn(1)..=Lsn(cut.through())).try_collect().await.unwrap();
    assert_eq!(prefix.last().map(|(lsn, _)| lsn.0), Some(cut.through()));
    let chain = prefix.iter().fold(
        rtdb_fold_core::digest::chain_seed(rtdb_catalog::page_names::database_id(DATABASE)),
        |chain, (_, bytes)| rtdb_fold_core::digest::chain_link(chain, rtdb_log::segment_log::commitment::frame_digest(bytes).unwrap()),
    );

    writer.apply_transaction(&put(2, 2, "during the upload")).await.expect("a write commits while the cut uploads");
    let declared = writer.apply_transaction(&ttl(3, 1_000_000)).await.unwrap();
    assert!(declared.basis.position() > cut.at, "the definition follows the cut");
    let uploaded = upload.upload().await.unwrap();
    writer.flush_writer().finish_cut(writer_epoch, uploaded).await.unwrap().expect("the cut is published");
    let (_, newest) = writer.state().root_publishes.clone().unwrap();
    assert_eq!(newest.root_publish.through.0, cut.through(), "a data root is the state at its cut's tip");
    assert_eq!(newest.root_publish.t_through, cut.meta.head().system_time);
    assert_eq!(newest.root_publish.chain, chain);
    assert!(writer.state().cut.is_none());
    assert!(writer.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap()).await.is_ok(), "the write after the cut stays live");
    writer.apply_transaction(&put(4, 4, "after")).await.unwrap();

    let mut follower = cell.reader(DATABASE).await;
    for key in [1u8, 2, 4] {
        assert!(follower.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([(key).max(1); 16]).unwrap()).await.is_ok(), "the follower has write {key}");
    }
    let head = follower.head();
    assert_eq!(head.meta.definition_at(&table(), head.cut().system_time).and_then(|definition| definition.ttl_micros),
        Some(1_000_000), "the definition after the cut folds once, from the log");
    assert_eq!(base_checkpoint(&head).fold_digest(rtdb_value::coord::Lsn(0)).unwrap(), base_checkpoint(&writer.head()).fold_digest(rtdb_value::coord::Lsn(0)).unwrap());
}

#[tokio::test]
async fn a_writer_that_stopped_between_a_cuts_publications_and_its_publish_is_succeeded_with_no_loss() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "published")).await.unwrap();
    let writer_epoch = writer.authority().unwrap();
    let upload = writer.flush_writer().begin_cut(writer_epoch, flush::Trigger::Park).await.unwrap().expect("live rows are due");
    writer.apply_transaction(&put(2, 2, "live")).await.unwrap();
    let uploaded = upload.upload().await.unwrap();
    let raw = rtdb_history::Entry::single(&rtdb_fold_persisted::sections::CatalogPublish(uploaded.publications[0].0.clone())).unwrap();
    let before = writer.state().head;
    assert_eq!(writer.writes().append_section_group(writer_epoch, vec![raw.clone()]).await.unwrap_err().code,
        rtdb_fold_persisted::errors::RECORD_NAMES_UNSTORED, "a file record has one way into the log");
    assert_eq!(writer.writes().append_sections(writer_epoch, raw).await.unwrap_err().code, rtdb_fold_persisted::errors::RECORD_NAMES_UNSTORED);
    assert_eq!(writer.state().head, before);
    writer.flush_writer().append_tables(writer_epoch, uploaded).await.unwrap().expect("the cut is still pending");
    drop(writer);

    let mut successor = cell.writer(DATABASE, 2).await;
    assert!(successor.state().cut.is_some(), "the successor replays the unpublished cut");
    successor.flush_writer().flush().await.unwrap().expect("the successor publishes the cut it resumed");
    assert!(successor.state().cut.is_none());
    let mut follower = cell.reader(DATABASE).await;
    assert!(follower.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.is_ok(), "the published row is in the root's files");
    assert!(follower.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap()).await.is_ok(), "the later row replays from the log");
}

#[tokio::test]
async fn a_derived_publication_waits_for_the_cut_in_progress_and_lands_after_its_publish() {
    use rtdb_maintenance::jobs::JobBuilder;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let request = cell.jobs.compaction_requests(DATABASE, writer.flush_read().job_root().unwrap()).await.unwrap().remove(0);
    let record = cell.jobs.build(&request, &tokio_util::sync::CancellationToken::new())
        .await.unwrap().expect("the root offers the roll-up");

    writer.apply_transaction(&put(2, 2, "cut")).await.unwrap();
    let writer_epoch = writer.authority().unwrap();
    let upload = writer.flush_writer().begin_cut(writer_epoch, flush::Trigger::Park).await.unwrap().expect("live rows are due");
    let request = rtdb_catalog::PublicationRequest::prepare(record, request.ledger.clone()).unwrap();
    let basis = writer.flush_read().publication_basis().unwrap();
    let during = basis.prepare(request.clone(), &writer.buffers).await.unwrap();
    let mut waiting = writer.flush_read().publication_basis().unwrap().prepare(request, &writer.buffers).await.unwrap();
    assert_eq!(writer.flush_writer().publish_derived(during).await.unwrap_err().code.name, "rtdb/cut-in-progress");
    let uploaded = upload.upload().await.unwrap();
    let cut = writer.flush_writer().append_tables(writer_epoch, uploaded).await.unwrap().unwrap();
    waiting.hold_publication_page(&writer);
    writer.flush_writer().publish_root(writer_epoch, cut).await.unwrap();
    assert_eq!(writer.flush_writer().publish_derived(waiting).await.unwrap(), rtdb_catalog::Decision::Applied);

    let follower = cell.reader(DATABASE).await;
    assert_eq!(base_checkpoint(&follower.head()).fold_digest(rtdb_value::coord::Lsn(0)).unwrap(), base_checkpoint(&writer.head()).fold_digest(rtdb_value::coord::Lsn(0)).unwrap());
}

#[tokio::test]
async fn flow_control_drains_a_frozen_prefix_then_the_queued_suffix_in_order() {
    let limit = 512 << 10;
    let cell = Cell::with_limits(Limits { unpublished_bytes: limit, l0_files_per_table: 64 });
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    writer.flush_cut.upload_gate = Some(Arc::clone(&gate));
    let pipeline = crate::WriterHandle::new(writer);
    let text = "x".repeat(8192);
    tokio::time::timeout(Duration::from_secs(30), async {
        pipeline.transact(put(1, 1, &text)).await.unwrap();
        assert!(pipeline.inspect(|db| db.state().cut.is_some()).await);
        let mut replies = Vec::new();
        let requests = (2..=96u8).map(|key| {
            let (send, receive) = tokio::sync::oneshot::channel();
            replies.push(receive);
            (put(key, i64::from(key), &text), writer::Origin::Local(send))
        }).collect::<Vec<_>>();
        pipeline.enqueue_ready_writes(requests).await;
        while pipeline.status().unflushed_bytes < limit * 3 / 4 {
            tokio::task::yield_now().await;
        }
        assert!(pipeline.status().unflushed_bytes <= limit);
        let last = replies.last_mut().unwrap().try_recv();
        assert!(matches!(last, Err(tokio::sync::oneshot::error::TryRecvError::Empty)), "last reply {last:?}");
        gate.add_permits(96);
        let mut position = 0;
        for reply in replies {
            let receipt = reply.await.unwrap().unwrap();
            assert!(receipt.basis.position() > position);
            position = receipt.basis.position();
            assert!(pipeline.status().unflushed_bytes <= limit);
        }
        while pipeline.status().unflushed_bytes >= limit / 2 {
            tokio::task::yield_now().await;
        }
        assert!(gate.available_permits() <= 94);
        assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 96);
    }).await.unwrap();
}

#[tokio::test]
async fn flow_control_flushes_an_idle_suffix_without_another_submission() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.options.flush_max_age = Duration::from_millis(50);
    writer.flush_cut = flush::FlushCut::new(
        &writer.options.limits, writer.options.flush_max_age, Arc::clone(&writer.options.memory),
    );
    let pipeline = crate::WriterHandle::new(writer);
    let applied = pipeline.transact(put(1, 1, "idle")).await.unwrap();
    assert!(pipeline.inspect(|db| db.state().cut.is_none()).await);
    let held = pipeline.status().unflushed_bytes;
    assert!(held > 0);
    cell.at(applied.system_time.0 + 100_000);
    tokio::time::timeout(Duration::from_secs(10), async {
        while pipeline.status().unflushed_bytes >= held {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 1);
}

#[tokio::test]
async fn admission_counts_the_rows_a_stalled_upload_holds() {
    let cell = Cell::with_limits(Limits { unpublished_bytes: 256 << 10, l0_files_per_table: 64 });
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let text = "x".repeat(16 << 10);
    let mut key = 0u8;
    loop {
        key += 1;
        match writer.apply_transaction(&put(key, i64::from(key), &text)).await {
            Ok(_) => {}
            Err(error) => {
                assert_eq!(error.code.name, "rtdb/overloaded-unpublished-bytes");
                break;
            }
        }
        assert!(key < 200, "admission refuses before U is exceeded");
    }
    let writer_epoch = writer.authority().unwrap();
    let _stalled = writer.flush_writer().begin_cut(writer_epoch, flush::Trigger::Park).await.unwrap().expect("live rows are due");
    assert_eq!(writer.apply_transaction(&put(key, i64::from(key), &text)).await.unwrap_err().code.name,
        "rtdb/overloaded-unpublished-bytes", "the frozen rows still count against U while their upload is stalled");
    assert!(writer.write_state.unpublished.unpublished() <= 256 << 10);
}

#[tokio::test]
async fn a_leased_confirmation_answers_the_applied_head_only_while_the_lease_holds() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let mut leased = None;
    for key in 1..=20 {
        writer.apply_transaction(&put(key, i64::from(key), "renews the lease")).await.unwrap();
        let applied = writer.state().head;
        if let Some(confirmed) = writer.seat_lifecycle().confirm_leased().await.unwrap() {
            leased = Some((confirmed, applied));
            break;
        }
    }
    let (confirmed, applied) = leased.expect("the head lease held through a confirmation");
    assert_eq!(confirmed.through(), applied.0);

    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    assert!(!writer.db_log.seat().unwrap().has_head_lease());
    assert!(writer.seat_lifecycle().confirm_leased().await.unwrap().is_none());

    let mut reader = cell.reader(DATABASE).await;
    assert!(reader.seat_lifecycle().confirm_leased().await.unwrap().is_none());
}

#[tokio::test]
async fn a_fresh_cut_already_covered_by_the_reader_does_not_rewind_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "before the probe")).await.unwrap();
    let observed = writer.seat.fresh.as_ref().unwrap().cut().await.unwrap();
    writer.apply_transaction(&put(2, 2, "after the probe")).await.unwrap();

    let mut reader = cell.reader(DATABASE).await;
    let applied = reader.state().head;
    assert!(applied > observed.position());
    assert_eq!(reader.seat_lifecycle().confirm_cut(observed).await.unwrap().through(), observed.position().0);
    assert_eq!(reader.state().head, applied);
}

#[tokio::test]
async fn a_read_index_names_the_probe_target_even_after_the_writer_advances() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let first = writer.apply_transaction(&put(1, 1, "before the probe")).await.unwrap();
    let observed = writer.seat.fresh.as_ref().unwrap().cut().await.unwrap();
    let later = writer.apply_transaction(&put(2, 2, "after the probe")).await.unwrap();
    let certificate = writer.seat_lifecycle().certify_read_index(observed, None).await.unwrap();

    assert_eq!(certificate.basis(), first.basis);
    assert_eq!(certificate.basis().order(later.basis), Some(std::cmp::Ordering::Less));
}

#[tokio::test]
async fn a_read_index_is_refused_under_the_wrong_epoch_or_without_the_writer() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.authority().unwrap().epoch;
    let pipeline = crate::WriterHandle::new(writer);
    let receipt = pipeline.transact(put(1, 1, "committed")).await.unwrap();

    pipeline.retained_root(None).await.unwrap();
    let confirmed = pipeline.confirm_read().await.unwrap();
    let scope = |epoch, pool| Some(rtdb_typed_engine::read::ReadIndexScope { epoch, pool });
    let certified = pipeline.certify_read_index(scope(epoch, None)).await.unwrap().basis();
    assert_eq!(certified, rtdb_value::coord::Cut::new(receipt.basis.database_id(), confirmed.0));
    assert!(certified.order(receipt.basis).is_some_and(|order| order.is_ge()));
    let error = pipeline.certify_read_index(scope(WriterEpoch(epoch.0 + 1), None)).await.unwrap_err();
    assert_eq!(error.code, crate::errors::WRITER_EPOCH_STALE);
    let error = pipeline.certify_read_index(scope(epoch, Some("wrong-pool".to_owned()))).await.unwrap_err();
    assert_eq!(error.code, crate::errors::WORKLOAD_GRANT);
    pipeline.shutdown().await.unwrap();
    assert!(pipeline.certify_read_index(None).await.is_err());
}

#[tokio::test]
async fn read_commands_share_the_actor_without_appending_or_granting_write_authority() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let applied = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    writer.on_local_progress({
        let applied = Arc::clone(&applied);
        move || { applied.fetch_add(1, std::sync::atomic::Ordering::Relaxed); }
    });
    let pipeline = crate::WriterHandle::new(writer);

    pipeline.confirm_read().await.unwrap();
    pipeline.confirmed_head().await.unwrap();
    assert_eq!(applied.load(std::sync::atomic::Ordering::Relaxed), 0);

    let receipt = pipeline.transact(put(1, 1, "first write")).await.unwrap();
    assert_eq!(pipeline.confirmed_head().await.unwrap().cut().basis, receipt.basis);
    assert!(applied.load(std::sync::atomic::Ordering::Relaxed) > 0);
    pipeline.shutdown().await.unwrap();
    assert_eq!(pipeline.status().role, Role::Follower);
    assert_eq!(pipeline.tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.unwrap().basis, receipt.basis);
    assert!(pipeline.transact(put(2, 2, "after shutdown")).await.is_err());

    let follower = cell.reader(DATABASE).await;
    let following = crate::WriterHandle::new(follower);
    assert_eq!(following.tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.unwrap().basis, receipt.basis);
    assert!(following.transact(put(2, 2, "follower")).await.is_err());
}

#[tokio::test]
async fn scoped_validation_uses_the_serial_path_without_appending() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let log = writer.db_log.clone();
    let before = log.head().await.unwrap();
    let pipeline = crate::WriterHandle::new(writer);
    let mut request = put(1, 1, "validation");
    request.then = Effects::default();
    let labels = rtdb_domain::scope::ScopeGrant { read: BTreeSet::new(), write: BTreeSet::new() };

    let receipt = pipeline.transact_scoped(request, labels.clone(), [7; 32], rtdb_domain::scope::ScopeFilter::scoped(labels).for_decision()).await.unwrap();
    assert_eq!(receipt.outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then);
    assert_eq!(log.head().await.unwrap(), before);
}

#[tokio::test]
async fn the_actor_fences_a_move_at_its_settled_end() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let pipeline = crate::WriterHandle::new(writer);
    let receipt = pipeline.transact(put(1, 1, "before move")).await.unwrap();
    let before = cell.logs.observer(DATABASE).head().await.unwrap();

    let fenced = pipeline.fence_for_move(crate::MoveBasis::Settled).await.unwrap().confirmed().unwrap();
    assert_eq!(fenced.version(), before.version);
    assert_eq!(fenced.writer(), before.value.segment().unwrap().genesis.writer);
    assert!(fenced.end().0 >= receipt.basis.position());
    assert_eq!(pipeline.status().role, Role::Follower);
    assert!(pipeline.transact(put(2, 2, "after fence")).await.is_err());
    let mut successor = cell.writer(DATABASE, 2).await;
    assert_eq!(successor.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.unwrap().basis, receipt.basis);
}

#[tokio::test]
async fn a_move_that_fails_before_its_fence_keeps_the_writer() {
    use logkeeper_contract::{Refusal, WriteError};
    use logkeeper_testkit::{FaultLog, LogCall};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let faults = Arc::new(FaultLog::new(cell.logs.handle(1)));
    let writer = cell.logs.writer_on(DATABASE, 1, Arc::clone(&faults)).await.unwrap();
    let pipeline = crate::WriterHandle::new(writer);
    pipeline.transact(put(1, 1, "before the move")).await.unwrap();
    let served = pipeline.status().role;
    assert!(matches!(served, Role::Writer(_)));

    // The refresh before the fence reads the last applied record, as it does on a node that cannot open it.
    faults.inject(LogCall::Read, WriteError::Definite(Refusal::Busy));
    assert!(matches!(pipeline.fence_for_move(crate::MoveBasis::Settled).await.unwrap(), crate::FencedForMove::NotFenced(_)));
    assert_eq!(faults.pending(LogCall::Read), 0);
    assert_eq!(pipeline.status().role, served);
    pipeline.transact(put(2, 2, "after the failed move")).await.unwrap();
    pipeline.fence_for_move(crate::MoveBasis::Settled).await.unwrap().confirmed().unwrap();
}

#[tokio::test]
async fn a_move_without_a_tail_read_hands_over_every_acknowledged_write() {
    use logkeeper_contract::{Refusal, WriteError};
    use logkeeper_testkit::{FaultLog, LogCall};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let faults = Arc::new(FaultLog::new(cell.logs.handle(1)));
    let writer = cell.logs.writer_on(DATABASE, 1, Arc::clone(&faults)).await.unwrap();
    let pipeline = crate::WriterHandle::new(writer);
    pipeline.transact(put(1, 1, "first")).await.unwrap();
    let acknowledged = pipeline.transact(put(2, 2, "last")).await.unwrap().basis;

    // No record of this segment can be opened here. The unread move never asks for one.
    faults.inject(LogCall::Read, WriteError::Definite(Refusal::Busy));
    let cut = pipeline.fence_for_move(crate::MoveBasis::Unread).await.unwrap().confirmed().unwrap();
    assert_eq!(faults.pending(LogCall::Read), 1);
    assert!(cut.end().0 >= acknowledged.position(), "the fence closes the log above every acknowledged write");
    assert!(!matches!(pipeline.status().role, Role::Writer(_)));
    assert!(pipeline.transact(put(3, 3, "after the fence")).await.is_err());

    // Without a writer there is nothing to hand over.
    assert!(matches!(
        pipeline.fence_for_move(crate::MoveBasis::Unread).await.unwrap(), crate::FencedForMove::Unknown(_),
    ));
    let mut successor = cell.writer(DATABASE, 2).await;
    let last = rtdb_domain::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap();
    assert_eq!(successor.writes().tx_status(&last).await.unwrap().basis, acknowledged);
}

#[test]
fn a_fence_follows_only_the_history_that_its_writer_applied() {
    use super::seat::fence_follows;
    assert!(fence_follows(7, 7, true));
    assert!(!fence_follows(7, 7, false), "another record at the applied position");
    assert!(!fence_follows(7, 6, true), "an applied record is missing");
    assert!(fence_follows(7, 8, false), "an append whose outcome was unknown landed");
}

/// Stages a model for the one place of `table`, trained on rows that carry no unit.
async fn stage_model_without_units(pipeline: &crate::WriterHandle, epoch: u64, table: TableRef) {
    let stage = model_without_units(&pipeline.applied_head().await.unwrap(), table, Vec::new());
    pipeline.commit_router(epoch, rtdb_fold_core::erasure::LedgerMark::empty(), stage).await.unwrap();
}

fn model_without_units(
    head: &rtdb_fold_persisted::head::HeadState, table: TableRef, place: Vec<u8>,
) -> rtdb_tx::typed::routers::RouterCommit {
    use rtdb_index::generation::RouterScope;
    use rtdb_tx::typed::routers::{RouterChange, RouterCommit, RouterSample, RouterTraining};

    let vectors: Vec<_> = (0..512).map(|row| [1.0, row as f32 - 256.0]).collect();
    let units = BTreeSet::new();
    let samples: Vec<_> = vectors.iter().map(|components| RouterSample { components, units: &units }).collect();
    let training = RouterTraining::fit(2, &samples).unwrap().unwrap();
    let table_generation = head.meta.table(&table).map_or(0, |definition| definition.generation);
    let scope = RouterScope { table, projection: [1; 32], table_generation, place };
    RouterCommit { basis: head.cut().basis, change: RouterChange::Stage { scope, training } }
}

/// The tables whose models `database` stores, and those whose generations are neither tainted nor retired.
async fn routed_tables(database: &WriterCore) -> [BTreeSet<TableRef>; 2] {
    use rtdb_catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_persisted::persisted::ReadKey;
    use rtdb_index::generation::RouterGenerationId;
    use rtdb_index::generation::{router_generations_table, router_models_table};

    let head = database.head();
    let tables = [router_models_table(), router_generations_table()];
    let keys = tables.iter().map(|table| ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() }).collect();
    let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 }).unwrap().admit(0, 0).unwrap();
    let reads = rtdb_fold_persisted::persisted::prefetch(&head, &database.buffers, &keys, head.cut(), &mut admission).await.unwrap();
    tables.map(|table| reads.range(&table, &[], &[]).unwrap().iter().filter_map(|(_, versions)| {
        let rtdb_format::event::StoredOperation::Put(cells) = &versions.first()?.operation else { return None };
        if matches!(cells.get("phase"), Some(Value::Utf8(phase)) if phase == "tainted" || phase == "retired") { return None; }
        let Some(Value::Utf8(id)) = cells.get("_id") else { unreachable!() };
        Some(serde_json::from_str::<RouterGenerationId>(id).unwrap().scope.table)
    }).collect())
}

#[tokio::test]
async fn an_erase_of_a_row_by_its_id_takes_the_model_of_its_table_with_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let pipeline = crate::WriterHandle::new(cell.writer(DATABASE, 1).await);
    let epoch = pipeline.adapter_writer().await.unwrap().epoch;
    pipeline.transact(put(1, 1, "erased")).await.unwrap();
    pipeline.transact(put(2, 2, "kept")).await.unwrap();
    pipeline.flush().await.unwrap();
    let other = TableRef::new("public", "other");
    stage_model_without_units(&pipeline, epoch, table()).await;
    stage_model_without_units(&pipeline, epoch, other.clone()).await;
    let both = BTreeSet::from([table(), other.clone()]);
    assert_eq!(routed_tables(&cell.reader(DATABASE).await).await, [both.clone(), both]);

    let erased = cell.erase_through(&pipeline, erase(3, 1)).await.unwrap();
    assert!(erased.erasure.is_some());
    let kept = BTreeSet::from([other]);
    let reader = cell.reader(DATABASE).await;
    assert_eq!(routed_tables(&reader).await, [kept.clone(), kept.clone()], "the model is taken in the same record");
    let entry = rtdb_erase_ledger::erase_ledger::entry(reader.store.as_ref(), &reader.options.domain, DATABASE, erased.basis.position()).await.unwrap();
    assert!(entry.tables.iter().any(|(table, _)| *table == rtdb_index::generation::router_models_table()), "so the receipt waits for its removal");

    cell.erase_through(&pipeline, erase(4, 2)).await.unwrap();
    assert_eq!(routed_tables(&cell.reader(DATABASE).await).await, [kept.clone(), kept], "a second erase finds no model");
}

#[tokio::test]
async fn a_fork_erases_the_models_that_it_trained_before_it_records_an_erase_in_its_parent() {
    use rtdb_erase_ledger::erase_ledger::{entry, listed};
    use rtdb_maintenance::jobs::JobWriter as _;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    parent.apply_transaction(&put(2, 2, "kept")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let child = crate::WriterHandle::new(cell.writer(CHILD, 1).await);
    let epoch = child.adapter_writer().await.unwrap().epoch;
    stage_model_without_units(&child, epoch, table()).await;
    let second = model_without_units(&child.applied_head().await.unwrap(), table(), b"another place".to_vec());
    child.commit_router(epoch, rtdb_fold_core::erasure::LedgerMark::empty(), second).await.unwrap();
    child.flush().await.unwrap();

    let erased = cell.erase(&mut parent, &erase(3, 1)).await.unwrap().basis.position();
    assert!(child.apply_lineage_masks().await.unwrap());
    let reader = cell.reader(CHILD).await;
    assert_eq!(routed_tables(&reader).await, [BTreeSet::new(), BTreeSet::new()]);
    let (store, domain) = (reader.store.as_ref(), &reader.options.domain);
    let taken = listed(store, domain, CHILD).await.unwrap();
    let [taken] = taken[..] else { panic!("one record takes both models: {taken:?}") };
    let head = reader.head();
    assert!(taken < head.meta.erase_on_history(*DATABASE.as_bytes(), erased).unwrap().0, "the models go before the fork says that it knows");
    assert_eq!(
        entry(store, domain, CHILD, taken).await.unwrap().erase_by, entry(store, domain, DATABASE, erased).await.unwrap().erase_by,
        "the fork keeps the deadline of the erase that waits for it",
    );
    assert!(!child.apply_lineage_masks().await.unwrap());
    assert!(!child.maintain_routers(&tokio_util::sync::CancellationToken::new()).await.unwrap(), "nothing is left to take");
}

/// A fork of a parent that then erased its row 1 by name, and the position of that erase. Nothing makes the fork record it: it
/// has no unit to resolve.
async fn fork_under_a_row_erase(cell: &Cell) -> (crate::WriterHandle, u64) {
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let child = crate::WriterHandle::new(cell.writer(CHILD, 1).await);
    let erased = cell.erase(&mut parent, &erase(3, 1)).await.unwrap().basis.position();
    (child, erased)
}

#[tokio::test]
async fn a_write_refused_over_a_row_that_the_parent_erased_by_name_has_the_fork_record_it() {
    let cell = Cell::new();
    let (child, erased) = fork_under_a_row_erase(&cell).await;
    let recorded = async || child.applied_head().await.unwrap().meta.erase_on_history(*DATABASE.as_bytes(), erased);
    assert_eq!(recorded().await, None);

    let mut guarded = put(4, 2, "guarded");
    guarded.guards.push(rtdb_tx::transact::Guard::Version {
        table: table(), id: EntityId::Integer(1), valid_at: None, expect: rtdb_tx::transact::Version::Present,
    });
    let refused = child.transact(guarded).await.unwrap();
    assert!(!matches!(refused.outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then), "the row is gone: {refused:?}");
    assert!(recorded().await.is_some(), "no maintenance ran");
}

#[tokio::test(start_paused = true)]
async fn writes_go_on_while_a_fork_cannot_record_an_erase_of_its_parent() {
    let cell = Cell::new();
    let (child, erased) = fork_under_a_row_erase(&cell).await;
    let recorded = async || child.applied_head().await.unwrap().meta.erase_on_history(*DATABASE.as_bytes(), erased);

    for key in 4..8 {
        cell.faults.fail_next_write("/log-tail.");
        child.transact(put(key, key.into(), "another row")).await.unwrap();
        assert_eq!(recorded().await, None);
    }
    assert!(cell.faults.failures() > 0, "the writer tried to record the erase");
    cell.faults.disarm();
    child.monotonic().sleep(std::time::Duration::from_secs(40)).await;
    child.transact(put(8, 8, "after the pause")).await.unwrap();
    assert!(recorded().await.is_some());
}

#[tokio::test]
async fn a_fork_without_a_model_answers_an_erase_in_its_parent_with_its_mask_alone() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.writes().adapter_writer().await.unwrap();
    let erased = cell.erase(&mut parent, &erase(3, 1)).await.unwrap().basis.position();

    assert!(child.apply_lineage_masks().await.unwrap());
    assert!(child.head().meta.erase_on_history(*DATABASE.as_bytes(), erased).is_some());
    let taken = rtdb_erase_ledger::erase_ledger::listed(child.store.as_ref(), &child.options.domain, CHILD).await.unwrap();
    assert!(taken.is_empty(), "the parent waits for no erase of the fork: {taken:?}");
}

#[tokio::test]
async fn a_model_goes_once_the_history_keeps_no_row_that_was_deleted_after_its_training() {
    use rtdb_maintenance::jobs::JobWriter as _;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    cell.at(1_000_000);
    writer.apply_transaction(&put(1, 1, "deleted")).await.unwrap();
    let pipeline = crate::WriterHandle::new(writer);
    let epoch = pipeline.adapter_writer().await.unwrap().epoch;
    pipeline.flush().await.unwrap();
    for place in 0..33 {
        let stage = model_without_units(&pipeline.applied_head().await.unwrap(), table(), vec![place]);
        pipeline.commit_router(epoch, rtdb_fold_core::erasure::LedgerMark::empty(), stage).await.unwrap();
    }
    cell.at(2_000_000);
    pipeline.transact(request(2, RowEffect::Delete { table: table(), ids: vec![EntityId::Integer(1)], valid: None })).await.unwrap();
    for key in 3..=4u8 {
        cell.at(i64::from(key) * 1_000_000);
        pipeline.transact(put(key, i64::from(key), "raises the floor")).await.unwrap();
        pipeline.flush().await.unwrap();
    }

    assert!(pipeline.maintain_routers(&tokio_util::sync::CancellationToken::new()).await.unwrap());
    let reader = cell.reader(DATABASE).await;
    assert_eq!(routed_tables(&reader).await, [BTreeSet::new(), BTreeSet::new()]);
    let erases = rtdb_erase_ledger::erase_ledger::listed(reader.store.as_ref(), &reader.options.domain, DATABASE).await.unwrap();
    assert_eq!(erases.len(), 2, "one pass takes them all, 32 to a record");
}

#[tokio::test]
async fn the_unsharded_writer_commits_router_stages_once_under_its_epoch() {
    use rtdb_fold_core::erasure::LedgerMark;
    use rtdb_index::{generation::{RouterGenerationId, RouterScope}, lifecycle::SectionCoverage, router::{RouterCalibration, RouterModel}};
    use rtdb_tx::typed::derive::RowHistories;
    use rtdb_tx::typed::routers::{RouterCalibrationCommit, RouterChange, RouterCommit, RouterSample, RouterTraining};
    use rtdb_fold_persisted::router_rows::committed_routers;
    use rtdb_index::generation::{router_generations_table, router_models_table};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let buffers = writer.buffers();
    let pipeline = crate::WriterHandle::new(writer);
    let basis = pipeline.transact(put(1, 1, "before stage")).await.unwrap().basis;
    let epoch = pipeline.adapter_writer().await.unwrap().epoch;
    let scope = RouterScope {
        table: TableRef::new("app", "items"), projection: [1; 32], table_generation: 0, place: b"alpha".to_vec(),
    };
    let vectors: Vec<_> = (0..512).map(|row| [1.0, row as f32 - 256.0]).collect();
    let units = BTreeSet::from([[2; 32]]);
    let samples: Vec<_> = vectors.iter().map(|components| RouterSample { components, units: &units }).collect();
    let training = RouterTraining::fit(2, &samples).unwrap().unwrap();
    assert_eq!(training.units, units);
    let model = RouterModel::decode(&training.model).unwrap();
    let request = RouterCommit { basis, change: RouterChange::Stage { scope: scope.clone(), training } };
    assert!(pipeline.commit_router(epoch + 1, LedgerMark::empty(), request.clone()).await.is_err());
    let staged = pipeline.commit_router(epoch, LedgerMark::empty(), request.clone()).await.unwrap();
    let retry = pipeline.commit_router(epoch, LedgerMark::empty(), request).await.unwrap();
    assert_eq!(staged.basis, retry.basis);
    assert!(retry.replayed);

    let id = RouterGenerationId { scope, staged_at: Version(staged.basis.position()) };
    let activate = |basis, coverage| RouterCommit { basis, change: RouterChange::Activate {
        id: id.clone(), coverage,
    } };
    let covered = SectionCoverage { held: 1, missing: 0, owners: 1 };
    assert!(pipeline.commit_router(epoch, LedgerMark::empty(), activate(basis, covered)).await.is_err());
    let missing = SectionCoverage { held: 0, missing: 1, owners: 1 };
    assert!(pipeline.commit_router(epoch, LedgerMark::empty(), activate(staged.basis, missing)).await.is_err());
    let unanswered = SectionCoverage { owners: 0, ..covered };
    assert!(pipeline.commit_router(epoch, LedgerMark::empty(), activate(staged.basis, unanswered)).await.is_err());
    let activation = activate(staged.basis, covered);
    let activated = pipeline.commit_router(epoch, LedgerMark::empty(), activation.clone()).await.unwrap();
    assert!(activated.basis.position() > staged.basis.position());
    let retry = pipeline.commit_router(epoch, LedgerMark::empty(), activation).await.unwrap();
    assert_eq!(retry.basis, activated.basis);
    assert!(retry.replayed);
    assert!(pipeline.commit_router(epoch, LedgerMark::empty(), activate(staged.basis, unanswered)).await.is_err());

    let measure = |at| {
        let inputs: Vec<_> = samples.iter().map(|sample| sample.components).collect();
        RouterCalibration::measure(&model, at, &inputs).unwrap()
    };
    let calibration = measure(activated.basis.version());
    let publish = RouterCalibrationCommit { basis: activated.basis, id: id.clone(), calibration: calibration.clone(), units: BTreeSet::from([[3; 32]]), restored: None };
    let wrong = RouterCalibrationCommit { calibration: measure(staged.basis.version()), ..publish.clone() };
    assert!(pipeline.commit_router_calibration(epoch, LedgerMark::empty(), wrong).await.is_err());
    let published = pipeline.commit_router_calibration(epoch, LedgerMark::empty(), publish.clone()).await.unwrap();
    let replayed = pipeline.commit_router_calibration(epoch, LedgerMark::empty(), publish.clone()).await.unwrap();
    assert!(replayed.replayed);
    assert_eq!(replayed.basis, published.basis);
    assert!(published.basis.position() > activated.basis.position());

    let latest = pipeline.applied_head().await.unwrap();
    let [lifecycle, models] = [router_generations_table(), router_models_table()];
    let keys = [&lifecycle, &models].into_iter().map(|table| rtdb_fold_persisted::persisted::ReadKey::Range {
        table: table.clone(), lo: Vec::new(), hi: Vec::new(),
    }).collect();
    for (basis, system_time, expected) in [(activated.basis, activated.system_time, None),
        (published.basis, published.system_time, Some(calibration.clone()))] {
        let cut = rtdb_value::coord::TimedCut { basis, system_time };
        let held = rtdb_fold_persisted::persisted::read_with_limit(&latest, &buffers, &keys, cut, 1 << 20).await.unwrap();
        let model_rows = held.catalog_rows(&models).unwrap();
        let routers = committed_routers(&held.catalog_rows(&lifecycle).unwrap(), &model_rows, latest.snapshot()).unwrap();
        let rtdb_format::event::StoredOperation::Put(model_row) = &model_rows[0][0].operation else { unreachable!() };
        let Some(Value::Binary(provenance)) = model_row.get("training_units") else { unreachable!() };
        let mut units = vec![2; 32];
        if expected.is_some() { units.extend([3; 32]); }
        assert_eq!(provenance, &units);
        assert_eq!(routers.len(), 1);
        assert_eq!(routers[0].generation.id(), &id);
        assert_eq!(routers[0].activation(), Some(activated.basis.version()));
        assert_eq!(routers[0].calibration, expected);
    }

    // A restore to the activation takes the calibration back and keeps its receipt.
    pipeline.restore_to(activated.system_time).await.unwrap();
    let marker = pipeline.applied_head().await.unwrap().meta.last_restore_marker();
    assert!(marker.is_some());
    assert!(pipeline.commit_router_calibration(epoch, LedgerMark::empty(), publish.clone()).await.is_err(), "the old key is spent");
    let stale = RouterCalibrationCommit { units: BTreeSet::from([[4; 32]]), ..publish.clone() };
    assert!(pipeline.commit_router_calibration(epoch, LedgerMark::empty(), stale).await.is_err(), "it was measured before the restore");
    let again = RouterCalibrationCommit { restored: marker, ..publish };
    let first = pipeline.commit_router_calibration(epoch, LedgerMark::empty(), again.clone()).await.unwrap();
    assert!(!first.replayed && first.basis.position() > published.basis.position());
    let repeated = pipeline.commit_router_calibration(epoch, LedgerMark::empty(), again).await.unwrap();
    assert!(repeated.replayed);
    assert_eq!(repeated.basis, first.basis);
    let latest = pipeline.applied_head().await.unwrap();
    let held = rtdb_fold_persisted::persisted::read_with_limit(&latest, &buffers, &keys, latest.cut(), 1 << 20).await.unwrap();
    let routers = committed_routers(
        &held.catalog_rows(&lifecycle).unwrap(), &held.catalog_rows(&models).unwrap(), latest.snapshot(),
    ).unwrap();
    assert_eq!(routers[0].calibration, Some(calibration));
}


#[tokio::test]
async fn policy_flush_remasks_an_overtaken_upload_and_accepts_writes_before_keyring_completion() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let previous = writer.flush_read().job_root().map(|root| root.through);
    let uploads = Arc::new(tokio::sync::Semaphore::new(0));
    let naming = Arc::new(tokio::sync::Barrier::new(2));
    writer.flush_cut.upload_gate = Some(Arc::clone(&uploads));
    writer.flush_cut.table_gate = Some(Arc::clone(&naming));
    let pipeline = crate::WriterHandle::new(writer);
    tokio::time::timeout(Duration::from_secs(10), async {
        pipeline.transact(put(1, 1, "erased")).await.unwrap();
        let frontier = pipeline.inspect(|db| db.state().cut.as_ref().unwrap().through()).await;
        cell.erase_through(&pipeline, erase(2, 1)).await.unwrap();
        uploads.add_permits(2);
        naming.wait().await;
        assert_eq!(uploads.available_permits(), 0);
        let later = pipeline.transact(put(3, 3, "later")).await.unwrap();
        assert!(later.basis.position() > frontier);
        assert_eq!(pipeline.job_root().await.unwrap().map(|root| root.through), previous);
        naming.wait().await;
        while pipeline.inspect(|db| db.state().cut.is_some()).await { tokio::task::yield_now().await; }
        assert_eq!(pipeline.job_root().await.unwrap().unwrap().through, frontier);
    }).await.unwrap();
    let mut reader = cell.reader(DATABASE).await;
    assert_eq!(visible_docs(&reader).await, 1);
    reader.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap()).await.unwrap();
}

#[tokio::test]
async fn policy_flush_rejects_tables_if_another_erase_displaces_the_prepared_witness() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    writer.apply_transaction(&put(2, 2, "second")).await.unwrap();
    let epoch = writer.authority().unwrap();
    let upload = writer.flush_writer().begin_cut(epoch, flush::Trigger::Policy).await.unwrap().unwrap();
    cell.erase(&mut writer, &erase(3, 1)).await.unwrap();
    let plan = writer.flush_writer().plan_tables(upload.upload().await.unwrap()).await.unwrap().unwrap();
    let prepared = plan.prepare().await.unwrap();
    cell.erase(&mut writer, &erase(4, 2)).await.unwrap();
    let before = writer.state().head;
    let error = writer.flush_writer().commit_tables(epoch, prepared).await.err().unwrap();
    assert_eq!(error.code, crate::errors::ROOT_OVERTAKEN);
    assert_eq!(writer.state().head, before);
    assert!(writer.state().cut.is_some());
    writer.flush_writer().flush().await.unwrap().unwrap();
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 0);
}

#[tokio::test]
async fn a_remasked_plan_commits_under_the_mark_its_own_refreeze_read() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    writer.apply_transaction(&put(2, 2, "kept")).await.unwrap();
    let epoch = writer.authority().unwrap();
    let upload = writer.flush_writer().begin_cut(epoch, flush::Trigger::Policy).await.unwrap().unwrap();
    let at = writer.state().cut.as_ref().unwrap().at;
    cell.erase(&mut writer, &erase(3, 1)).await.unwrap();
    let plan = writer.flush_writer().plan_tables(upload.upload().await.unwrap()).await.unwrap().unwrap();
    let prepared = plan.prepare().await.unwrap();
    let cut = writer.flush_writer().commit_tables(epoch, prepared).await.unwrap().expect("the remasked tables commit");
    assert_eq!(writer.state().cut.as_ref().unwrap().at, at);
    let root = writer.flush_writer().publish_root(epoch, cut).await.unwrap();
    assert!(root.0 > at);
    assert!(writer.state().cut.is_none());
    assert_eq!(writer.flush_read().job_root().unwrap().through, at - 1);
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 1);
}

#[tokio::test]
async fn a_refused_table_group_resumes_its_logged_cut_without_a_fresh_one() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    writer.apply_transaction(&put(2, 2, "second")).await.unwrap();
    let epoch = writer.authority().unwrap();
    let upload = writer.flush_writer().begin_cut(epoch, flush::Trigger::Policy).await.unwrap().unwrap();
    let at = writer.state().cut.as_ref().unwrap().at;
    cell.erase(&mut writer, &erase(3, 1)).await.unwrap();
    let plan = writer.flush_writer().plan_tables(upload.upload().await.unwrap()).await.unwrap().unwrap();
    let prepared = plan.prepare().await.unwrap();
    cell.erase(&mut writer, &erase(4, 2)).await.unwrap();
    let error = writer.flush_writer().commit_tables(epoch, prepared).await.err().unwrap();
    assert_eq!(error.code, crate::errors::ROOT_OVERTAKEN);
    assert!(writer.flush_writer().begin_cut(epoch, flush::Trigger::Policy).await.unwrap().is_some(),
        "a pending cut resumes even when policy would not start one");
    let resumed = writer.flush_writer().begin_cut(epoch, flush::Trigger::Park).await.unwrap().unwrap();
    assert_eq!(writer.state().cut.as_ref().unwrap().at, at);
    let root = writer.flush_writer().finish_cut(epoch, resumed.upload().await.unwrap()).await.unwrap().unwrap();
    assert!(root.0 > at);
    assert!(writer.state().cut.is_none());
    assert_eq!(writer.flush_read().job_root().unwrap().through, at - 1);
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 0);
}

#[tokio::test]
async fn checkpoint_preparation_allows_writes_and_publishes_only_the_frozen_prefix() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    writer.flush_cut.checkpoint_gate = Some(Arc::clone(&gate));
    let pipeline = crate::WriterHandle::new(writer);
    pipeline.transact(put(1, 1, "frozen")).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        gate.wait().await;
        let frontier = pipeline.inspect(|db| db.state().cut.as_ref().unwrap().through()).await;
        pipeline.transact(put(2, 2, "later")).await.unwrap();
        assert_eq!(pipeline.inspect(|db| db.state().cut.as_ref().unwrap().through()).await, frontier);
        gate.wait().await;
        while pipeline.inspect(|db| db.state().cut.is_some()).await { tokio::task::yield_now().await; }
        assert_eq!(pipeline.job_root().await.unwrap().unwrap().through, frontier);
    }).await.unwrap();
    let mut follower = cell.reader(DATABASE).await;
    for key in [1, 2] {
        follower.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([(key).max(1); 16]).unwrap()).await.unwrap();
    }
}

#[tokio::test]
async fn checkpoint_preparation_is_cancelled_on_shutdown_and_resumed_by_the_successor() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    writer.flush_cut.checkpoint_gate = Some(Arc::clone(&gate));
    let pipeline = crate::WriterHandle::new(writer);
    pipeline.transact(put(1, 1, "frozen")).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        gate.wait().await;
        pipeline.shutdown().await.unwrap();
    }).await.unwrap();
    let mut successor = cell.writer(DATABASE, 2).await;
    successor.flush_writer().flush().await.unwrap();
    assert!(successor.state().cut.is_none());
    cell.reader(DATABASE).await.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.unwrap();
}

#[tokio::test]
async fn a_continuous_writer_through_the_pipeline_still_cuts_and_a_follower_has_every_write() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let pipeline = crate::WriterHandle::new(writer);
    for key in 1..=40u8 {
        pipeline.transact(put(key, i64::from(key), "continuous")).await.unwrap();
    }
    let published = tokio::time::timeout(Duration::from_secs(10), async {
        while pipeline.job_root().await.unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await;
    assert!(published.is_ok(), "cuts ran between the groups with no explicit flush");
    let mut follower = cell.reader(DATABASE).await;
    for key in 1..=40u8 {
        assert!(follower.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([(key).max(1); 16]).unwrap()).await.is_ok(), "the follower has write {key}");
    }
}

#[tokio::test]
async fn a_compaction_submitted_while_a_cut_uploads_under_a_continuous_writer_waits_in_the_slot_and_lands_within_two_cuts() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "compacted")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let root = writer.flush_read().job_root().expect("a published root");
    let request = cell.jobs.compaction_requests(DATABASE, root).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Compaction { table: offered, .. } if *offered == table()))
        .expect("the flushed L0 file is offered for compaction");
    let compaction = cell.jobs.build(&request, &tokio_util::sync::CancellationToken::new())
        .await.unwrap().expect("the root offers the job");

    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    writer.flush_cut.upload_gate = Some(Arc::clone(&gate));
    let pipeline = Arc::new(crate::WriterHandle::new(writer));
    let stop = tokio_util::sync::CancellationToken::new();
    let writes = {
        let pipeline = Arc::clone(&pipeline);
        let stop = stop.clone();
        tokio::spawn(async move {
            for key in 2..=200u8 {
                if stop.is_cancelled() { break; }
                pipeline.transact(put(key, i64::from(key), "continuous")).await.unwrap();
            }
        })
    };
    let cut = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(cut) = pipeline.inspect(|db| db.state().cut.clone()).await {
                break cut;
            }
            tokio::task::yield_now().await;
        }
    }).await.expect("the continuous writer's first group begins a cut");
    let head_at_cut = pipeline.inspect(|db| db.state().head).await;
    let outputs = compaction.publication().outputs.iter().map(|output| output.name).collect::<Vec<_>>();
    let published = async |pipeline: &crate::WriterHandle| {
        let catalog = Arc::clone(pipeline.applied_head().await.unwrap().catalog());
        catalog.tries(&table()).await.unwrap().files().iter().any(|file| outputs.contains(&file.meta.object.name))
    };
    let held = pipeline.inspect(|db| Arc::clone(&db.write_state.waiting_held)).await;

    let submitted = {
        let pipeline = Arc::clone(&pipeline);
        let planned = request.ledger.clone();
        tokio::spawn(async move { pipeline.publish_job(compaction, planned).await })
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while held.load(Ordering::SeqCst) == 0 || pipeline.inspect(|db| db.state().head).await <= head_at_cut {
            tokio::task::yield_now().await;
        }
    }).await.expect("the compaction reaches the waiting slot while writes commit");
    {
        assert_eq!(held.load(Ordering::SeqCst), 1, "the slot holds the compaction while the cut uploads");
        assert!(!published(&pipeline).await, "the compaction's Publish waits for the cut's RootPublish");
        let (pending, head) = pipeline.inspect(|db| (db.state().cut.as_ref().map(|pending| pending.at), db.state().head)).await;
        assert_eq!(pending, Some(cut.at), "the cut stays pending");
        assert!(head > head_at_cut, "writes go on committing while the cut uploads");
    }

    gate.add_permits(2);
    let decision = tokio::time::timeout(Duration::from_secs(10), submitted).await
        .expect("the compaction lands once the cut is published").unwrap().unwrap();
    assert_eq!(decision, rtdb_catalog::Decision::Applied);
    assert_eq!(held.load(Ordering::SeqCst), 0, "the gap after the RootPublish empties the slot");
    assert!(published(&pipeline).await, "the compaction's outputs are in the catalog");
    let root_published = pipeline.job_root().await.unwrap().unwrap().through;
    assert!(root_published >= cut.through(), "the cut the compaction waited for is published, with at most one more let through");

    stop.cancel();
    gate.add_permits(1 << 16);
    tokio::time::timeout(Duration::from_secs(30), writes).await.expect("the writer finishes").unwrap();
}

#[tokio::test]
async fn writer_and_worker_publish_a_compaction_under_the_horizon_the_writer_planned() {
    use rtdb_fold_persisted::census::Totals;
    use rtdb_value::canonical_size::document_bytes;
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    for key in 1..=3u8 {
        cell.at(i64::from(key) * 1_000_000);
        writer.apply_transaction(&put(key, 1, "superseded")).await.unwrap();
        writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    }
    let root = writer.flush_read().job_root().expect("a published root");
    assert_eq!(root.horizon, writer.state().compaction_horizon());
    assert!(root.compaction_horizon().is_some(), "the narrowed window put the floor above the first versions");
    let request = cell.jobs.compaction_requests(DATABASE, root).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Compaction { table: offered, .. } if *offered == table()))
        .expect("the flushed files are offered for compaction");
    let worker = &cell.jobs;
    let cancellation = tokio_util::sync::CancellationToken::new();
    let built = worker.build(&request, &cancellation).await.unwrap().expect("the root offers the job");
    let again = worker.build(&request, &cancellation).await.unwrap().expect("a second worker builds the same job");
    let planned = |record: &rtdb_catalog::PublishRecord| rtdb_catalog::publish::Publication { outputs: Vec::new(), ..record.publication().clone() };
    assert_eq!(planned(&built), planned(&again), "two builds of one request differ only in their fresh output names");
    assert_eq!(built.publication().horizon, root.compaction_horizon(), "the publication records the horizon it was planned under");
    let census_before = writer.head().meta.census_aggregate().clone();
    assert_eq!(writer.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap(), Some(rtdb_catalog::Decision::Applied));
    assert_eq!(writer.head().meta.census_aggregate(), &census_before);
    let rows = visible_docs(&writer).await;
    let document = StructFields::from([("text".into(), Value::Utf8("superseded".into()))]);
    let value_bytes = document_bytes(&document).unwrap();
    assert_eq!(writer.head().meta.census_aggregate().total().unwrap(), Totals {
        live_keys: rows, logical_key_bytes: rows * 9, logical_value_bytes: rows * value_bytes, index_bytes: 0,
    });
    assert_eq!(cell.reader(DATABASE).await.state().compaction_horizon(), writer.state().compaction_horizon(),
        "a follower folds the same horizon its writer checked the publication against");
}

#[tokio::test]
async fn census_native_secondary_index_bytes_match_the_live_recount_across_declarations_and_mutations() {
    use rtdb_fold_persisted::{
        census,
        meta::IndexDefinition,
        persisted::ReadKey,
    };
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    use rtdb_tx::transact::Declaration;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let put_doc = |key: u8, id: i64, fields: Vec<(&str, Value)>| {
        request(key, RowEffect::Put {
            table: table(),
            rows: vec![Row {
                id: EntityId::Integer(id),
                valid: None,
                cells: fields.into_iter().map(|(col, val)| (col.into(), TxCell::Value(val))).collect(),
            }],
            if_absent: false,
        })
    };
    async fn assert_recount(database: &WriterCore) {
        use rtdb_catalog::{Limits, UnpublishedBudget};

        let head = database.head();
        let cut = head.cut();
        let definition = head.meta.table(&table());
        let keys = BTreeSet::from([ReadKey::Range { table: table(), lo: Vec::new(), hi: Vec::new() }]);
        let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: u32::MAX })
            .unwrap().admit(0, 0).unwrap();
        let set = rtdb_fold_persisted::persisted::prefetch(&head, &database.buffers(), &keys, cut, &mut admission).await.unwrap();
        let mut expected = census::Totals::default();
        for (_, events) in set.range(&table(), &[], &[]).unwrap() {
            let mut active = None;
            for event in events {
                if event.system_from <= cut.system_time && event.valid_time.contains(cut.system_time) {
                    active = match &event.operation {
                        rtdb_format::event::StoredOperation::Put(cells) => Some(cells.clone()),
                        _ => None,
                    };
                    break;
                }
            }
            if let Some(cells) = active {
                let (_, size) = census::measure(&table(), definition, cells).unwrap();
                expected.live_keys += 1;
                expected.logical_key_bytes += size.key_bytes;
                expected.logical_value_bytes += size.value_bytes;
                expected.index_bytes += size.index_bytes;
            }
        }
        let id = census::table_id(head.snapshot().lineage_keys(), &table());
        assert_eq!(head.meta.census_aggregate().table(id), expected);
    }

    writer.apply_transaction(&put_doc(1, 1, vec![
        ("tag", Value::Utf8("alpha".into())), ("body", Value::Utf8("hello world".into())), ("extra", Value::I64(7)),
    ])).await.unwrap();
    writer.apply_transaction(&put_doc(2, 2, vec![
        ("tag", Value::Utf8("beta".into())), ("body", Value::Utf8("second".into())),
    ])).await.unwrap();
    assert_eq!(writer.head().meta.census_aggregate().total().unwrap().index_bytes, 0);
    assert_recount(&writer).await;

    // Adding ordered, compound, and ranked secondary indexes on a populated table updates index_bytes immediately.
    writer.apply_transaction(&request(3, CatalogEffect::Declare {
        table: table(),
        change: Declaration::Index(IndexDefinition { name: "by_tag".into(), column: "tag".into(), additional_columns: Vec::new() }),
    })).await.unwrap();
    assert!(writer.head().meta.census_aggregate().total().unwrap().index_bytes > 0);
    assert_recount(&writer).await;

    writer.apply_transaction(&request(4, CatalogEffect::Declare {
        table: table(),
        change: Declaration::Index(IndexDefinition { name: "by_tag_extra".into(), column: "tag".into(), additional_columns: vec!["extra".into()] }),
    })).await.unwrap();
    assert_recount(&writer).await;

    let mut create = request(5, CatalogEffect::Declare {
        table: table(),
        change: Declaration::SideIndex(rtdb_tx::transact::SideIndexDeclaration {
            prepare: None,
            name: "body_search".into(),
            kind: rtdb_schema_vocab::index_declaration::KindId::literal("search"),
            columns: vec!["body".into()],
            partition_columns: Vec::new(),
            spec: b"\x01\x00\x06simple".to_vec(),
        }),
    });
    create.then.rows.extend(put_doc(5, 3, vec![("body", Value::Utf8("release".into()))]).then.rows);
    let before = writer.head().cut();
    assert_eq!(writer.apply_transaction(&create).await.unwrap_err().code, rtdb_tx::errors::SQL_INDEX_BUILDING);
    assert_eq!(writer.head().cut(), before);
    let mut prepare = create.clone();
    prepare.key = rtdb_domain::retry_identity::RetryIdentity::perpetual([0x91; 16]).unwrap();
    prepare.then.rows.clear();
    let CatalogEffect::Declare { change: Declaration::SideIndex(side), .. } = &mut prepare.then.catalog[0] else { panic!("index") };
    side.prepare = Some(rtdb_index::lifecycle::StageLease { owner: b"builder".to_vec(), expires_at_micros: i64::MAX });
    let stage = writer.apply_transaction(&prepare).await.unwrap();
    assert_eq!(stage.outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then);
    let head = writer.head();
    let definition = head.meta.table(&table()).unwrap();
    assert!(definition.side_indexes.is_empty());
    assert!(definition.staged_side_indexes.contains_key("body_search"));
    assert_eq!(head.meta.census_aggregate().total().unwrap().live_keys, 2);
    assert_eq!(writer.apply_transaction(&create).await.unwrap_err().code, rtdb_tx::errors::SQL_INDEX_BUILDING);
    assert_eq!(writer.head().cut().basis, stage.basis);

    let authority = writer.authority().unwrap();
    writer.flush_writer().flush_as(authority, super::super::flush::Trigger::Park).await.unwrap().unwrap();
    // The two ordered indexes and the staged side index each maintain a section the flushed file was written without.
    let cancellation = tokio_util::sync::CancellationToken::new();
    let mut backfilled = std::collections::BTreeSet::new();
    loop {
        let root = writer.flush_read().job_root().unwrap();
        let requests = cell.jobs.section_requests(DATABASE, root).await.unwrap().complete().unwrap();
        let Some(backfill) = requests.first() else { break };
        let rtdb_maintenance::jobs::JobKind::Sections { key, .. } = &backfill.job else { panic!("a section backfill: {backfill:?}") };
        assert_eq!(key.table, table());
        assert!(backfilled.insert(key.identity), "each section is backfilled once: {requests:?}");
        let built = cell.jobs.build(backfill, &cancellation).await.unwrap().unwrap();
        let applied = writer.flush_writer().accept_job(backfill, JobReply::Built(built)).await.unwrap();
        assert_eq!(applied, Some(rtdb_catalog::Decision::Applied));
    }
    assert_eq!(backfilled.len(), 3, "by_tag, by_tag_extra and body_search");

    let activated = writer.apply_transaction(&create).await.unwrap();
    assert_eq!(activated.outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then);
    assert!(writer.apply_transaction(&create).await.unwrap().replayed);
    let head = writer.head();
    let definition = head.meta.table(&table()).unwrap();
    assert!(definition.side_indexes.contains_key("body_search"));
    assert!(definition.staged_side_indexes.is_empty());
    assert_eq!(head.meta.census_aggregate().total().unwrap().live_keys, 3);
    let before_drop = writer.head().cut().system_time;
    assert_recount(&writer).await;

    // Overwrites, deletes, and dropping an index all stay exact.
    writer.apply_transaction(&put_doc(6, 1, vec![
        ("tag", Value::Utf8("gamma-longer".into())), ("body", Value::Utf8("updated".into())),
    ])).await.unwrap();
    assert_recount(&writer).await;

    writer.apply_transaction(&request(7, RowEffect::Delete {
        table: table(), ids: vec![EntityId::Integer(2)], valid: None,
    })).await.unwrap();
    assert_recount(&writer).await;

    writer.apply_transaction(&request(8, CatalogEffect::Declare {
        table: table(), change: Declaration::DropIndex("by_tag".into()),
    })).await.unwrap();
    assert_recount(&writer).await;

    // Cold replay preserves the exact secondary-index bytes.
    writer.flush_writer().park().await.unwrap();
    assert_recount(&cell.reader(DATABASE).await).await;

    let mut writer = cell.writer(DATABASE, 2).await;
    writer.forks().restore_to(before_drop).await.unwrap();
    assert_recount(&writer).await;
}

/// A worker's output that is gone when the writer looks for it: the job is planned again and no record names it.
#[tokio::test]
async fn a_derived_job_whose_object_was_collected_appends_nothing() {
    use rtdb_maintenance::jobs::JobBuilder;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "compacted")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().unwrap();
    let request = cell.jobs.compaction_requests(DATABASE, writer.flush_read().job_root().unwrap()).await.unwrap().remove(0);
    let record = cell.jobs.build(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap().unwrap();
    let output = rtdb_value::object::published_object_key(record.publication().outputs[0].name).unwrap();
    cell.lose(&rtdb_blob::key::ObjectKey::new(output).unwrap()).await;
    let publication = rtdb_catalog::PublicationRequest::prepare(record, request.ledger.clone()).unwrap();
    let prepared = writer.flush_read().publication_basis().unwrap().prepare(publication, &writer.buffers).await.unwrap();
    let before = writer.state().head;
    let refused = writer.flush_writer().publish_derived(prepared).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::ROOT_OVERTAKEN);
    assert_eq!(writer.state().head, before);
}

/// A follower masks by the mark. A merge under an erase that the mark has not reached would leave out versions that the
/// follower still counts.
#[tokio::test]
async fn a_derived_file_is_published_only_after_the_mark_of_the_erase_that_it_applied() {
    use rtdb_catalog::Decision;
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let marks = cell.storage.masking_marks().cloned().unwrap();
    writer.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().unwrap();
    cell.marks.failing.store(true, Ordering::SeqCst);
    assert!(cell.erase(&mut writer, &erase(2, 1)).await.unwrap_err().prior_use_unknown());
    let position = writer.state().transactions.owed_notice().unwrap().at().0;
    let planned = async |writer: &WriterCore| {
        cell.jobs.compaction_requests(DATABASE, writer.flush_read().job_root().unwrap()).await.unwrap().into_iter()
            .find(|request| matches!(&request.job, JobKind::Compaction { table: offered, .. } if *offered == table())).unwrap()
    };
    let request = planned(&writer).await;
    assert_eq!(request.ledger.newest(*DATABASE.as_bytes()), Some(position), "the job applies the ledger of its own database whole");
    let record = cell.jobs.build(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap().unwrap();
    let publication = rtdb_catalog::PublicationRequest::prepare(record, request.ledger.clone()).unwrap();
    let prepare = async |writer: &WriterCore| {
        writer.flush_read().publication_basis().unwrap().prepare(publication.clone(), &writer.buffers).await.unwrap()
    };
    let before = writer.state().head;
    let refused = prepare(&writer).await;
    writer.flush_writer().publish_derived(refused).await.unwrap_err();
    assert_eq!(writer.state().head, before, "nothing is appended below the mark");
    cell.marks.failing.store(false, Ordering::SeqCst);

    let older = prepare(&writer).await;
    assert_eq!(writer.flush_writer().publish_derived(older).await.unwrap(), Decision::ErasedSincePlan(rtdb_value::coord::Version(position)),
        "a plan from below the erase does not name it");
    assert_eq!(marks.read(DATABASE).await.unwrap().erase, Some(position), "the publication finished the mark before it was judged");

    writer.flush_writer().flush().await.unwrap();
    let request = planned(&writer).await;
    let built = cell.jobs.build(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap().unwrap();
    assert_eq!(writer.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap(), Some(Decision::Applied));
}

#[tokio::test]
async fn two_prepared_compactions_cannot_both_retire_the_same_input() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "compacted")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().unwrap();
    let root = writer.flush_read().job_root().unwrap();
    let request = cell.jobs.compaction_requests(DATABASE, root).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Compaction { table: offered, .. } if *offered == table())).unwrap();
    let prepare = async |writer: &WriterCore| {
        let record = cell.jobs.build(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap().unwrap();
        let request = rtdb_catalog::PublicationRequest::prepare(record, request.ledger.clone()).unwrap();
        writer.flush_read().publication_basis().unwrap().prepare(request, &writer.buffers).await.unwrap()
    };
    writer.apply_transaction(&put(2, 2, "live")).await.unwrap();
    let first = prepare(&writer).await;
    let second = prepare(&writer).await;
    assert_eq!(writer.flush_writer().publish_derived(first).await.unwrap(), rtdb_catalog::Decision::Applied);
    let at = writer.state().head;
    assert!(matches!(writer.flush_writer().publish_derived(second).await.unwrap(), rtdb_catalog::Decision::InputNotLive(_)));
    assert_eq!(writer.state().head, at);
}

#[tokio::test]
async fn a_worker_builds_a_compaction_at_the_writers_root_and_a_lost_build_is_collected() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "compacted")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");

    let root = writer.flush_read().job_root().expect("a published root");
    let request = cell.jobs.compaction_requests(DATABASE, root).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Compaction { table: offered, .. } if *offered == table()))
        .expect("the flushed L0 file is offered for compaction");
    let worker = &cell.jobs;
    let cancellation = tokio_util::sync::CancellationToken::new();
    let mut unregistered = request.clone();
    unregistered.root.digest = [0; 32];
    assert!(worker.build(&unregistered, &cancellation).await.unwrap().is_none(), "a root no registry names offers no job");
    let built = worker.build(&request, &cancellation).await.unwrap().expect("the root offers the job");
    let lost = worker.build(&request, &cancellation).await.unwrap().expect("a second worker builds the same job");
    let objects = |record: &rtdb_catalog::PublishRecord| record.publication().outputs.iter()
        .map(|output| rtdb_blob::key::ObjectKey::new(rtdb_value::object::published_object_key(output.name).unwrap()).unwrap())
        .collect::<Vec<_>>();
    let (published, abandoned) = (objects(&built), objects(&lost));
    assert!(published.iter().all(|key| !abandoned.contains(key)), "each build writes under fresh names");

    assert_eq!(writer.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap(), Some(rtdb_catalog::Decision::Applied));
    let stale = writer.flush_writer().accept_job(&request, JobReply::Built(lost.clone())).await.unwrap();
    assert!(stale.as_ref().is_some_and(|decision| *decision != rtdb_catalog::Decision::Applied),
        "the same job's second result is an outcome, not a second publication: {stale:?}");
    assert_eq!(writer.flush_writer().accept_job(&request, JobReply::NotOffered).await.unwrap(), None);

    writer.apply_transaction(&put(2, 2, "publishes the compaction")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    collect_all(&cell).await;
    for key in &abandoned { assert!(cell.stored(key).await, "{key}'s writer epoch may still publish it"); }

    writer.flush_writer().park().await.unwrap();
    let successor = cell.writer(DATABASE, 2).await;
    for key in &published { assert!(cell.stored(key).await, "{key} is reachable from the new root"); }
    for key in &abandoned { assert!(!cell.stored(key).await, "{key} no root reaches goes once its writer epoch ends"); }
    let reader = cell.reader(DATABASE).await;
    assert_eq!(reader.head().cut(), successor.head().cut());
}

#[tokio::test]
async fn a_file_a_descendants_root_reaches_survives_its_parents_retirement() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
    parent.flush_writer().flush().await.unwrap().expect("live rows are due");
    let inherited = table_files(parent.state().transactions.head().catalog(), &table()).await;
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.apply_transaction(&put(3, 3, "child only")).await.unwrap();
    child.flush_writer().park().await.unwrap();
    parent.erasure_work().reclaim_keys().await.unwrap();

    let job_root = parent.flush_read().job_root().expect("a published root");
    let request = cell.jobs.compaction_requests(DATABASE, job_root).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Compaction { table: offered, .. } if *offered == table()))
        .expect("the inherited L0 file is offered for compaction");
    let built = cell.jobs.build(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap()
        .expect("the root offers the job");
    assert_eq!(parent.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap(), Some(rtdb_catalog::Decision::Applied));
    for key in 2..=3 {
        publish_root(&mut parent, key).await;
    }
    let named = current_files(&parent).await;
    assert!(inherited.iter().all(|file| !named.contains(file)), "the parent's roots retired the inherited file");

    collect_all(&cell).await;
    for file in &inherited {
        assert!(cell.stored(file).await, "the child's root reaches {file}");
    }
    let mut reader = cell.reader(CHILD).await;
    assert!(reader.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.is_ok(), "the child still reads what it inherited");

    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(CHILD), cell.end(CHILD).await).await.unwrap();
    for file in &inherited {
        assert!(!cell.stored(file).await, "once the child goes, nothing current reaches {file}");
    }
}

#[tokio::test]
async fn a_root_reads_as_registered_until_its_registration_is_gone() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let root = writer.flush_read().job_root().expect("a flushed writer has a published root");
    assert!(Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).root_registered(DATABASE, root.through, root.digest).await.unwrap());
    assert!(!Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).root_registered(DATABASE, root.through + 1, root.digest).await.unwrap(), "another position is another root");
    rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref()).withdraw_root_register(DATABASE).await.unwrap();
    assert!(!Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).root_registered(DATABASE, root.through, root.digest).await.unwrap());
}

#[tokio::test]
async fn concurrent_collectors_of_one_database_delete_nothing_reachable() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for key in 1..=4 {
        publish_root(&mut writer, key).await;
    }
    let reclamation = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement);
    let log = cell.logs.observer(DATABASE);
    let (first, second) = logkeeper_effects::join2(reclamation.collect_db(&log), reclamation.collect_db(&log)).await;
    first.unwrap();
    second.unwrap();
    let mut reader = cell.reader(DATABASE).await;
    for key in 1..=4 {
        assert!(reader.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([(key).max(1); 16]).unwrap()).await.is_ok(), "row {key}'s file and pages survive both passes");
    }
    for file in current_files(&writer).await {
        assert!(cell.stored(&file).await, "{file} the current root names survives both passes");
    }
}

/// Every published object `writer`'s head catalog names.
async fn current_files(writer: &WriterCore) -> Vec<rtdb_blob::key::ObjectKey> {
    catalog_files(writer.state().transactions.head().catalog()).await
}

/// The files `catalog` names.
async fn catalog_files(catalog: &rtdb_fold_persisted::catalog::BoundedCatalog) -> Vec<rtdb_blob::key::ObjectKey> {
    let mut files = Vec::new();
    let tables: Vec<_> = catalog.tables().cloned().collect();
    for table in tables {
        files.extend(table_files(catalog, &table).await);
    }
    files
}

/// The files `catalog` names for `table`.
async fn table_files(catalog: &rtdb_fold_persisted::catalog::BoundedCatalog, table: &TableRef) -> Vec<rtdb_blob::key::ObjectKey> {
    let mut files = Vec::new();
    for descriptor in catalog.tries(table).await.unwrap().files().iter().map(|entry| &entry.descriptor) {
        for name in descriptor.object_names() {
            files.push(rtdb_blob::key::ObjectKey::new(rtdb_value::object::published_object_key(name).unwrap()).unwrap());
        }
    }
    files
}

/// A writer whose one flushed root is registered, with the files that root reaches.
async fn flushed(cell: &Cell) -> (WriterCore, rtdb_reclaim_ledger::collection::RegisteredRoot, Vec<rtdb_blob::key::ObjectKey>) {
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "rooted")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let files = cell.store.list(Some(&rtdb_blob::key::ObjectKey::new("~objects").unwrap())).await.unwrap()
        .into_iter().map(|object| object.key).collect::<Vec<_>>();
    assert!(!files.is_empty(), "the cut wrote its files");
    let root_publish = writer.state().root_publishes.clone().unwrap().1.root_publish;
    (writer, (root_publish.through.0, root_publish.root), files)
}

async fn present(cell: &Cell, files: &[rtdb_blob::key::ObjectKey]) -> bool {
    for file in files {
        if !cell.stored(file).await { return false; }
    }
    true
}

async fn register(cell: &Cell, writer: &WriterCore, roots: Vec<rtdb_reclaim_ledger::collection::RegisteredRoot>) {
    let epoch = writer.authority().unwrap().epoch;
    rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref())
        .write_root_register(DATABASE, epoch.0, roots, None).await.unwrap();
}

#[tokio::test]
async fn pending_admission_fences_a_file_even_when_the_delta_omits_it() {
    use rtdb_unit_store::retirement::RetirementProbe;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, root, files) = flushed(&cell).await;
    let file = &files[0];
    let stale = RetirementProbe::begin(&cell.store, file).await.unwrap();
    writer.options.reclaim.admit_pending(DATABASE, root.0, root.1).await.unwrap();
    assert!(!stale.close(&cell.store).await.unwrap());
    assert!(RetirementProbe::begin(&cell.store, file).await.unwrap().close(&cell.store).await.unwrap());
    assert!(writer.options.reclaim.admit_pending(DATABASE, root.0, root.1).await.is_err());
}

#[tokio::test]
async fn a_deregistered_root_leaves_nothing_behind_in_the_registry() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, root, _files) = flushed(&cell).await;
    register(&cell, &writer, vec![root.clone()]).await;
    assert!(Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).root_registered(DATABASE, root.0, root.1).await.unwrap());

    register(&cell, &writer, Vec::new()).await;
    assert!(!Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).root_registered(DATABASE, root.0, root.1).await.unwrap());
}

#[tokio::test]
async fn the_history_floor_trails_the_newest_root_by_the_default_window_on_writer_and_follower() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    assert_eq!(writer.history_floor().unwrap(), Timestamp::MIN, "with no root, every version is live");
    let mut flushed_through = Vec::new();
    for key in [1, 2] {
        writer.apply_transaction(&put(key, i64::from(key), "flushed")).await.unwrap();
        writer.flush_writer().flush().await.unwrap().expect("live rows are due");
        flushed_through.push(writer.state().root_publishes.clone().unwrap().1.root_publish.t_through);
    }
    assert!(flushed_through[0] < flushed_through[1]);
    let window = i64::try_from(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW.as_micros()).unwrap();
    let floor = Timestamp(flushed_through[1].0 - window);
    assert_eq!(writer.history_floor().unwrap(), floor);
    assert_eq!(cell.reader(DATABASE).await.history_floor().unwrap(), floor, "a follower reads the same floor");
}

/// Puts a row and flushes it, publishing a root through it.
async fn publish_root(writer: &mut WriterCore, key: u8) {
    writer.apply_transaction(&put(key, i64::from(key), "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
}

#[tokio::test]
async fn narrowing_the_window_raises_the_floor_and_evicts_and_widening_never_lowers_it() {
    let limits = rtdb_fold_persisted::meta::HeadLimits { definitions_per_table: 2, ..Default::default() };
    let cell = Cell::with_fold_meta_limits(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 }, limits);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for key in [1, 2] {
        writer.apply_transaction(&ttl(key, u64::from(key) * 1_000_000)).await.unwrap();
        publish_root(&mut writer, key + 10).await;
    }
    let error = writer.apply_transaction(&ttl(3, 3_000_000)).await.unwrap_err();
    assert_eq!((error.category(), error.code.name), (AnomalyCategory::Busy, "rtdb/definition-history-full"),
        "under the default window no definition is below the floor");
    let wide = writer.history_floor().unwrap();

    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    assert_eq!(writer.history_floor().unwrap(), wide, "a window moves the floor only at the next root");
    publish_root(&mut writer, 13).await;
    let narrow = writer.history_floor().unwrap();
    assert!(narrow > wide, "narrowing the window raises the floor");
    let evicting = writer.apply_transaction(&ttl(4, 4_000_000)).await.unwrap();
    assert!(matches!(evicting.outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then), "{evicting:?}");
    assert_eq!(writer.head().meta.definition_at(&table(), narrow).and_then(|definition| definition.ttl_micros), Some(2_000_000),
        "the definition in force at the raised floor is kept");

    writer.set_history_window(rtdb_history::history_pin::MAX_HISTORY_WINDOW).await.unwrap();
    publish_root(&mut writer, 14).await;
    assert_eq!(writer.history_floor().unwrap(), narrow, "widening the window does not lower the floor");

    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.history_floor().unwrap(), narrow);
    assert_eq!(base_checkpoint(&follower.head()).fold_digest(rtdb_value::coord::Lsn(0)).unwrap(), base_checkpoint(&writer.head()).fold_digest(rtdb_value::coord::Lsn(0)).unwrap(),
        "a follower folds the same floor and the same definitions");
}

#[tokio::test]
async fn a_history_window_survives_failover_from_a_root_and_a_follower_reads_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut first = cell.writer(DATABASE, 1).await;
    assert_eq!(first.history_window().unwrap(), rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, "a database is born with its window");
    let refused = first.set_history_window(rtdb_history::history_pin::MAX_HISTORY_WINDOW + Duration::from_micros(1)).await.unwrap_err();
    assert_eq!(refused.code.name, "rtdb.multi/history-window");
    assert_eq!(first.history_window().unwrap(), rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, "a refused window appends nothing");

    let window = Duration::from_secs(60 * 60);
    first.set_history_window(window).await.unwrap();
    assert_eq!(first.history_window().unwrap(), window);
    let set_at = first.state().head;
    for key in [1, 2] {
        first.apply_transaction(&put(key, i64::from(key), "after")).await.unwrap();
        first.flush_writer().flush().await.unwrap().unwrap();
    }
    assert!(first.state().newest_root().is_some_and(|root| root.at > set_at), "a root covers the window's record");
    assert_eq!(cell.reader(DATABASE).await.history_window().unwrap(), window, "a follower reads the writer's window");

    let mut second = cell.writer(DATABASE, 2).await;
    assert_eq!(second.history_window().unwrap(), window, "the root carries the window across the failover");
    second.set_history_window(rtdb_history::history_pin::MAX_HISTORY_WINDOW).await.unwrap();
    let mut follower = cell.reader(DATABASE).await;
    follower.refresh().await.unwrap();
    assert_eq!(follower.history_window().unwrap(), rtdb_history::history_pin::MAX_HISTORY_WINDOW, "a follower replays the record past its root");
}

#[tokio::test]
async fn a_disposed_database_ids_files_go_in_the_next_pass() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (_writer, root, files) = flushed(&cell).await;
    collect_all(&cell).await;
    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), cell.end(DATABASE).await).await.unwrap();
    assert!(!Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).root_registered(DATABASE, root.0, root.1).await.unwrap());

    collect_all(&cell).await;
    assert!(!present(&cell, &files).await, "no grace keeps them; a read still on the root restarts or holds a lease");
    assert!(database_id_objects(&cell, DATABASE).await.is_empty(), "the same pass sweeps the database id's prefixes");
}

#[tokio::test]
async fn a_disposed_database_ids_kept_adapter_seals_go_with_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, _, _) = flushed(&cell).await;
    let retry = [7; 32];
    let publication = writer.flush_read().publications().unwrap().publication();
    rtdb_reclaim_ledger::receipt_seals::record_restore(publication.store.as_ref(), "test", DATABASE, &retry, bytes::Bytes::from_static(b"seal"))
        .await.unwrap();
    publication.keys.publish().await.unwrap();
    collect_all(&cell).await;
    assert!(rtdb_reclaim_ledger::receipt_seals::restore(cell.store.as_ref(), "test", DATABASE, &retry).await.unwrap().is_some());
    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), cell.end(DATABASE).await).await.unwrap();
    collect_all(&cell).await;
    assert!(rtdb_reclaim_ledger::receipt_seals::restore(cell.store.as_ref(), "test", DATABASE, &retry).await.unwrap().is_none(),
        "disposal sweeps the kept seals with the database's other prefixes");
}

async fn settled_disposal(cell: &Cell, db: Uuid) -> rtdb_reclaim_ledger::collection::DisposalSettled {
    let log = cell.logs.observer(db);
    let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref());
    let reclamation = Reclamation::over(&cell.passes, cell.keeper_time(db)).with_retirement(&cell.key_retirement);
    let progress = reclamation.collect_disposed(&log).await.unwrap();
    let Some(receipt) = records.disposal_settled(db).await.unwrap() else {
        let retirements = records.segment_retirements(db).await.unwrap();
        let tombstones = records.tombstones(db).await.unwrap();
        panic!("disposal of {db} has no receipt after {progress:?}; tombstones {tombstones:?}; retired segments {retirements:?}");
    };
    cell.reach(receipt.lease_deadline.as_micros() + CLOCK_BOUND);
    let progress = Reclamation::over(&cell.passes, cell.keeper_time(db)).with_retirement(&cell.key_retirement).collect_disposed(&log).await.unwrap();
    assert_eq!(progress, DisposalProgress::Gone(receipt));
    receipt
}

/// What is left under `db_id`'s own prefixes that disposal sweeps: its registry, catalog pages, log and database
/// objects.
async fn database_id_objects(cell: &Cell, db_id: Uuid) -> Vec<rtdb_blob::key::ObjectKey> {
    let database_id: String = rtdb_catalog::page_names::database_id(db_id).0.iter().map(|byte| format!("{byte:02x}")).collect();
    let mut left = Vec::new();
    for prefix in [format!("collection/roots/{}", db_id.simple()), format!("catalog/{database_id}"), format!("~rtdb-v1/{}", db_id.simple()),
        format!("db/{db_id}")]
    {
        left.extend(cell.store.list(Some(&rtdb_blob::key::ObjectKey::new(prefix).unwrap())).await.unwrap().into_iter().map(|object| object.key));
    }
    left
}

#[tokio::test]
async fn a_disposed_parents_birth_record_stays_while_its_fork_child_lives_and_goes_after_the_child() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.apply_transaction(&put(2, 2, "child")).await.unwrap();
    let parked = child.seat_lifecycle().park_cold().await.unwrap();
    child.seat_lifecycle().seal_parked(parked).await.unwrap();
    let parked = parent.seat_lifecycle().park_cold().await.unwrap();
    parent.seat_lifecycle().seal_parked(parked).await.unwrap();
    let births = |cell: &Cell| {
        let store = cell.store.clone();
        async move { store.list(Some(&rtdb_blob::key::ObjectKey::new("family").unwrap())).await.unwrap().len() }
    };
    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), cell.end(DATABASE).await).await.unwrap();
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_disposed(&cell.logs.observer(DATABASE)).await.unwrap();
    assert_eq!(births(&cell).await, 2, "the child still walks through its disposed parent's birth record");
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 2, "the child reads what it inherited and its own row");

    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(CHILD), cell.end(CHILD).await).await.unwrap();
    settled_disposal(&cell, CHILD).await;
    settled_disposal(&cell, DATABASE).await;
    assert_eq!(births(&cell).await, 0, "with no descendant left, both records go");
}

#[tokio::test]
async fn a_skewed_node_clock_cannot_delete_what_a_disposed_parents_live_fork_child_reads() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.apply_transaction(&put(2, 2, "child")).await.unwrap();
    child.flush_writer().park().await.unwrap();
    drop(parent);
    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), cell.end(DATABASE).await).await.unwrap();

    cell.time.store(i64::MAX / 2, Ordering::SeqCst);
    for _ in 0..3 {
        Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_disposed(&cell.logs.observer(DATABASE)).await.unwrap();
        Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(CHILD)).await.unwrap();
    }
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 2, "the child reads what it inherited and its own row");
}

#[tokio::test]
async fn the_family_lineage_secret_is_destroyed_with_its_last_member_and_never_created_again() {
    use rtdb_keys::lineage::{LineageSecret as _, LineageSecrets as _};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    let parked = child.seat_lifecycle().park_cold().await.unwrap();
    child.seat_lifecycle().seal_parked(parked).await.unwrap();
    let parked = parent.seat_lifecycle().park_cold().await.unwrap();
    parent.seat_lifecycle().seal_parked(parked).await.unwrap();
    let secret = || cell.passes.families().of(*CHILD.as_bytes());
    secret().lineage_secret().await.expect("a live family has its secret");

    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), cell.end(DATABASE).await).await.unwrap();
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_disposed(&cell.logs.observer(DATABASE)).await.unwrap();
    secret().lineage_secret().await.expect("the child still lives, so the family's secret stays");
    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(CHILD), cell.end(CHILD).await).await.unwrap();
    settled_disposal(&cell, CHILD).await;
    settled_disposal(&cell, DATABASE).await;

    rtdb_lineage::birth_records::write_birth(cell.passes.store(), DATABASE, DATABASE).await.unwrap();
    let refused = cell.passes.families().of(*DATABASE.as_bytes()).lineage_secret().await.unwrap_err();
    assert_eq!(refused.code.name, "rtdb/lineage-destroyed", "a destroyed lineage is never created again");
}

#[tokio::test]
async fn collecting_a_disposed_database_id_is_gone_once_no_child_needs_its_pins() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (_writer, _root, _files) = flushed(&cell).await;
    assert_eq!(Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_disposed(&cell.logs.observer(DATABASE)).await.unwrap_err().code.name, "rtdb/not-disposed");
    assert!(!database_id_objects(&cell, DATABASE).await.is_empty());

    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), cell.end(DATABASE).await).await.unwrap();
    settled_disposal(&cell, DATABASE).await;
    assert!(database_id_objects(&cell, DATABASE).await.is_empty());
    settled_disposal(&cell, DATABASE).await;
}

#[tokio::test]
async fn a_database_reads_as_disposed_once_disposed_while_a_live_fork_child_keeps_it_in_its_lineage() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    cell.writer(CHILD, 1).await.flush_writer().park().await.unwrap();
    drop(parent);
    assert!(!cell.storage.disposed(DATABASE).await.unwrap());
    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), cell.end(DATABASE).await).await.unwrap();
    assert!(cell.storage.disposed(DATABASE).await.unwrap(), "the tombstone stays while the child keeps its parent in the lineage");
}

/// The keys under `prefix` in the cell's store.
async fn listed(cell: &Cell, prefix: &str) -> Vec<rtdb_blob::key::ObjectKey> {
    cell.store.list(Some(&rtdb_blob::key::ObjectKey::new(prefix).unwrap())).await.unwrap().into_iter().map(|object| object.key).collect()
}

#[tokio::test]
async fn disposal_enrolls_the_terminal_segment_and_waits_for_its_key_lease() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, _, _) = flushed(&cell).await;
    let log = cell.logs.observer(DATABASE);
    let last = log.head().await.unwrap().value.segment().unwrap();
    let keys = cell.logs.segment_keys();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let ended = cell.end(DATABASE).await;

    let reclamation = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement);
    let unused = log.sibling(Uuid::new_v4());
    assert!(matches!(reclamation.collect_disposed(&unused).await.unwrap(), DisposalProgress::Remaining { .. }));
    let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref());
    assert!(records.disposal_settled(DATABASE).await.unwrap().is_none());
    assert!(keys.get(&last.genesis.log_ref, last.id).await.is_ok());

    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &log, ended).await.unwrap();
    assert!(matches!(reclamation.collect_disposed(&log).await.unwrap(), DisposalProgress::Remaining { .. }));
    let receipt = settled_disposal(&cell, DATABASE).await;
    assert_eq!(receipt.end, ended.end().0);
    assert!(matches!(keys.get(&last.genesis.log_ref, last.id).await, Err(logkeeper_contract::SegmentKeyError::Punctured)));
    assert!(records.segment_retirements(DATABASE).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_finished_disposal_keeps_its_receipt_and_a_repeat_writes_no_tombstone() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (_writer, _root, _files) = flushed(&cell).await;
    let ended = cell.end(DATABASE).await;
    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(ended.db()), ended).await.unwrap();
    settled_disposal(&cell, DATABASE).await;
    assert!(listed(&cell, "disposed").await.is_empty(), "the tombstone goes last");
    let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref());
    let receipt = records.disposal_settled(DATABASE).await.unwrap().unwrap();
    assert!(!cell.storage.disposed(DATABASE).await.unwrap());

    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(ended.db()), ended).await.unwrap();
    settled_disposal(&cell, DATABASE).await;
    assert_eq!(Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap(), Collected::default());
    assert!(listed(&cell, "disposed").await.is_empty(), "a repeat after the disposal finished writes no tombstone");
    assert_eq!(records.disposal_settled(DATABASE).await.unwrap(), Some(receipt));
}

#[tokio::test]
async fn a_disposed_leaf_releases_its_birth_reference_and_keeps_its_parents_rows() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    cell.child(DATABASE, at, root).await;

    let end = cell.end(CHILD).await;
    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(CHILD), end).await.unwrap();
    let receipt = settled_disposal(&cell, CHILD).await;
    assert_eq!(receipt.end, end.end().0);
    assert!(!cell.storage.disposed(CHILD).await.unwrap(), "the leaf tombstone has been removed");
    assert!(!rtdb_lineage::lineage::has_child(cell.store.as_ref(), DATABASE, CHILD).await.unwrap());
    assert!(rtdb_lineage::lineage::incoming_birth_catalog(cell.store.as_ref(), CHILD).await.unwrap().is_none());

    parent.erasure_work().reclaim_keys().await.unwrap();
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 1, "the parent still reads its row");
}

/// A pass that deletes what a retirement record retires and fails before puncturing it keeps the record, and the next
/// pass punctures those objects though they are gone: a copy taken before either pass no longer opens.
#[tokio::test]
async fn a_pass_that_failed_before_its_punctures_punctures_the_deleted_objects_on_the_next() {
    let (keyrings, failing) = failing_keyrings().await;
    let cell = Cell::with_keyrings(Arc::clone(&keyrings));
    cell.create(DATABASE).await;
    let (_writer, _root, files) = flushed(&cell).await;
    let unit = files.iter().find(|file| rtdb_unit_store::unit_name::is_unit(file)).expect("the flush sealed a data unit").clone();
    let copy = cell.copy_of(std::slice::from_ref(&unit)).await;
    let opened = || open_leaf(&copy, Arc::new(UnitKeyrings::new(Arc::clone(keyrings.lineages()))), rtdb_unit_store::unit_store::PlaintextTier::Off);
    assert!(opened().read_object(&unit, ObjectRead::Whole).await.is_ok(), "the copy opens while its object is live");
    let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref());

    let ended = cell.end(DATABASE).await;
    // Ending a hot database parks a second root that retires the pre-park catalog page; settle that pre-disposal
    // retirement while the key home is up so the outage hits the disposal record that retires `files`.
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    assert!(present(&cell, &files).await, "the pre-disposal pass keeps the live data files");
    assert!(records.retirements(DATABASE).await.unwrap().is_empty(), "the pre-park catalog retirement settled");
    failing.store(true, Ordering::SeqCst);
    assert!(Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(ended.db()), ended).await.is_err(), "the pass fails once the key home refuses its punctures");
    assert!(!present(&cell, &files).await, "the failed pass deleted what the record retires");
    let retained = records.final_retirement(DATABASE).await.unwrap().expect("the record stays until its punctures are done");
    assert!(retained.retired_keys().contains(&unit));

    failing.store(false, Ordering::SeqCst);
    settled_disposal(&cell, DATABASE).await;
    assert!(opened().read_object(&unit, ObjectRead::Whole).await.is_err(), "the rerun punctured the object the failed pass deleted");
    assert!(records.final_retirement(DATABASE).await.unwrap().is_none());
}

/// An orphan pass punctures an object before it deletes it, so one that fails at the puncture deletes nothing, and a
/// later pass punctures and deletes it: a copy taken before either pass no longer opens.
#[tokio::test]
async fn an_orphan_pass_that_cannot_puncture_deletes_nothing_and_the_next_pass_punctures_then_deletes() {
    use rtdb_keys::keyrings::PublicationKeys;
    use rtdb_unit_store::unit::UnitHeader;
    use rtdb_unit_store::unit_name::is_unit;
    let (keyrings, failing) = failing_keyrings().await;
    let cell = Cell::with_keyrings(Arc::clone(&keyrings));
    cell.create(DATABASE).await;
    let (_writer, _root, files) = flushed(&cell).await;
    let unit = files.iter().find(|file| is_unit(file)).expect("the flush sealed a data unit").clone();
    let lineage = UnitHeader::parse(&unit, &cell.raw(&unit).await.unwrap()).unwrap().seal.lineage;
    let keys = Arc::new(PublicationKeys::new(Arc::clone(&keyrings), lineage));
    let sealing = cell.domain
        .sealing(Arc::clone(&keys), rtdb_unit_store::publication::UploadTag::writer(cell.store.clone(), DATABASE, rtdb_value::coord::WriterEpoch::GENESIS));
    let orphan = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/0000", Uuid::new_v4().simple())).unwrap();
    sealing.put_unit(&rtdb_unit_store::unit_name::UnitName::new(orphan.clone()).unwrap(), &rtdb_value::page_layout::FIXED, bytes::Bytes::from_static(b"uploaded under an ended writer epoch")).await.unwrap();
    keys.publish().await.unwrap();
    let copy = cell.copy_of(std::slice::from_ref(&orphan)).await;
    let opened = || open_leaf(&copy, Arc::new(UnitKeyrings::new(Arc::clone(keyrings.lineages()))), rtdb_unit_store::unit_store::PlaintextTier::Off);
    assert!(opened().read_object(&orphan, ObjectRead::Whole).await.is_ok());
    failing.store(true, Ordering::SeqCst);
    assert!(Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.is_err(), "the pass fails once the key home refuses its punctures");
    assert!(cell.stored(&orphan).await, "the failed pass deleted nothing it had not punctured");
    assert!(opened().read_object(&orphan, ObjectRead::Whole).await.is_ok(), "nothing was punctured");

    failing.store(false, Ordering::SeqCst);
    cell.at(10 + 60_000_005);
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    assert!(opened().read_object(&orphan, ObjectRead::Whole).await.is_err(), "the next pass punctured the orphan's entry");
    assert!(!cell.stored(&orphan).await, "and deleted it");
    let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref());
    assert!(records.retirements(DATABASE).await.unwrap().iter().all(|(_, record)| !record.retired_keys().contains(&orphan)));
}

/// An orphan that is a byte copy of a live unit shares that unit's keyring entry, which the keyring records under the
/// live unit's name. Deleting the orphan leaves the entry unpunctured, so the live unit still opens.
#[tokio::test]
async fn deleting_an_object_that_shares_a_reachable_objects_keyring_entry_does_not_puncture_it() {
    use rtdb_unit_store::unit_name::is_unit;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (_writer, _root, files) = flushed(&cell).await;
    let unit = files.iter().find(|file| is_unit(file)).expect("the flush sealed a data unit").clone();
    let sealed = cell.raw(&unit).await.unwrap();
    let orphan = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/0000", Uuid::new_v4().simple())).unwrap();
    cell.plant(&orphan, sealed.clone()).await;
    rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref())
        .claim(DATABASE, rtdb_unit_store::publication::claims::Claimant::WriterEpoch { epoch: rtdb_value::coord::WriterEpoch(0), projected: rtdb_value::coord::Version(0), expires: 0 }, None, orphan.clone()).await.unwrap();
    let copy = cell.copy_of(std::slice::from_ref(&unit)).await;
    let opened = || open_leaf(&copy, Arc::new(UnitKeyrings::new(Arc::clone(cell.keyrings.lineages()))), rtdb_unit_store::unit_store::PlaintextTier::Off);

    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    assert!(!cell.stored(&orphan).await, "the orphan goes");
    assert!(opened().read_object(&unit, ObjectRead::Whole).await.is_ok(), "the live unit's entry was not punctured");
    assert!(cell.stored(&unit).await);
}

/// The first pass deletes the disposal record and the pages it retires, then fails on its keyring punctures, leaving the
/// root objects for the sweep: a second dispose completes from there, and a third changes nothing.
#[tokio::test]
async fn a_disposal_that_fails_part_way_completes_on_the_next_dispose_and_a_third_changes_nothing() {
    let (keyrings, failing) = failing_keyrings().await;
    let cell = Cell::with_keyrings(keyrings);
    cell.create(DATABASE).await;
    let (_writer, _root, files) = flushed(&cell).await;
    let all = |cell: &Cell| {
        let store: Arc<UnitStore> = cell.store.clone();
        async move { store.list(None).await.unwrap().into_iter().map(|object| object.key).collect::<Vec<_>>() }
    };

    let ended = cell.end(DATABASE).await;
    failing.store(true, Ordering::SeqCst);
    assert!(Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(ended.db()), ended).await.is_err(), "the pass fails once the key home refuses its punctures");
    assert!(!database_id_objects(&cell, DATABASE).await.is_empty(), "the failed pass left the database id's prefixes unswept");

    failing.store(false, Ordering::SeqCst);
    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), cell.end(DATABASE).await).await.unwrap();
    settled_disposal(&cell, DATABASE).await;
    assert!(!present(&cell, &files).await);
    assert!(database_id_objects(&cell, DATABASE).await.is_empty());

    let settled = all(&cell).await;
    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(DATABASE), cell.end(DATABASE).await).await.unwrap();
    settled_disposal(&cell, DATABASE).await;
    assert_eq!(all(&cell).await, settled, "a third dispose writes and deletes nothing");
}

async fn stored_keys(cell: &Cell) -> std::collections::BTreeSet<rtdb_blob::key::ObjectKey> {
    cell.store.list(None).await.unwrap().into_iter().map(|object| object.key).collect()
}

#[tokio::test]
async fn a_dropped_databases_unfinished_disposal_pages_only_within_the_margin_of_the_drops_deadline() {
    let cell = Cell::new();
    let unreadable_by = Timestamp(1_000_000_000_000_000);
    let margin = i64::try_from(Duration::from_secs(7 * 24 * 60 * 60).as_micros()).unwrap();
    let paging_from = unreadable_by.0 - margin;

    let latest = paging_from - CLOCK_LAG;
    cell.set_keeper_interval(latest - 2, latest - 1);
    let before = cell.incidents.count(rtdb_reclaim::physical::DROP_UNREADABLE_LATE_TOTAL);
    assert!(!Collector::over(&cell.passes, cell.keeper_time(DATABASE)).page_unfinished_drop(DATABASE, Some(unreadable_by)).await);
    assert_eq!(cell.incidents.count(rtdb_reclaim::physical::DROP_UNREADABLE_LATE_TOTAL), before, "an unfinished disposal clear of the margin waits without paging");
    cell.set_keeper_interval(latest, latest + 1);
    assert!(Collector::over(&cell.passes, cell.keeper_time(DATABASE)).page_unfinished_drop(DATABASE, Some(unreadable_by)).await);
    assert!(cell.incidents.count(rtdb_reclaim::physical::DROP_UNREADABLE_LATE_TOTAL) > before, "an unfinished disposal within the margin of the drop's deadline pages");
}

#[tokio::test]
async fn a_dropped_databases_unfinished_disposal_whose_drop_register_is_unreadable_pages_whatever_the_time() {
    let cell = Cell::new();
    cell.set_keeper_interval(10, 11);
    let before = cell.incidents.count(rtdb_reclaim::physical::DROP_UNREADABLE_LATE_TOTAL);
    assert!(Collector::over(&cell.passes, cell.keeper_time(DATABASE)).page_unfinished_drop(DATABASE, None).await);
    assert!(cell.incidents.count(rtdb_reclaim::physical::DROP_UNREADABLE_LATE_TOTAL) > before, "an unread deadline cannot be judged clear of the margin");
}

/// Bears the successor on a checkpoint shared with the Hot predecessor.
async fn bear_loss_successor(cell: &Cell, lost: &mut WriterCore) -> u64 {
    let (at, root) = lost.forks().retained_root(None).await.unwrap();
    cell.loss_successor(DATABASE, at, root).await;
    at
}

async fn a_lost_database_and_its_successor() -> (Cell, WriterCore, u64) {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut lost = cell.writer(DATABASE, 1).await;
    lost.writes().transact(&put(1, 1, "shared")).await.unwrap();
    let at = bear_loss_successor(&cell, &mut lost).await;
    (cell, lost, at)
}

/// Roots `CHILD`, the successor, on a root of its own, and closes the fork edge its birth opened.
async fn root_the_successor(cell: &Cell) {
    let mut successor = cell.writer(CHILD, 1).await;
    successor.writes().transact(&put(3, 3, "successor")).await.unwrap();
    successor.forks().retained_root(None).await.unwrap();
    let parked = successor.seat_lifecycle().park_cold().await.unwrap();
    successor.seat_lifecycle().seal_parked(parked).await.unwrap();
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).close_fork_edge(&cell.logs.observer(DATABASE), CHILD).await.unwrap();
}

/// A name can move to the successor of a declared loss. A key bound to the lost birth then asks that birth's receipts, and
/// they do not open. Its successor answers for the history that survived.
#[tokio::test]
async fn a_lost_database_opens_no_receipt_directory() {
    let (cell, _lost, at) = a_lost_database_and_its_successor().await;
    assert!(cell.storage.receipt_directory(cell.logs.observer(DATABASE)).await.is_ok());
    cell.logs.declare_loss(DATABASE, CHILD, at).await.unwrap();
    assert!(cell.storage.receipt_directory(cell.logs.observer(DATABASE)).await.is_err());
    assert!(cell.storage.receipt_directory(cell.logs.observer(CHILD)).await.is_ok());
}

#[tokio::test]
async fn a_successor_answers_only_the_receipts_that_survived_the_declared_loss() {
    use {rtdb_value::id::Place, rtdb_domain::scope::DecisionScope};

    let namespace = [4; 32];
    let visibility = DecisionScope::unrestricted();
    let order = || writer::TransactionOrder::Admitted(&visibility, Some(namespace));
    let key = |id: u8| rtdb_domain::retry_identity::RetryIdentity::perpetual([id; 16]).unwrap();
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut lost = cell.writer(DATABASE, 1).await;
    let kept = lost.apply_serial_transaction(&put(1, 1, "survived"), order(), rtdb_tx_contract::premises::FreshPremises::NONE).await.unwrap().into_receipt();
    let at = bear_loss_successor(&cell, &mut lost).await;
    lost.apply_serial_transaction(&put(2, 2, "lost"), order(), rtdb_tx_contract::premises::FreshPremises::NONE).await.unwrap();
    let pool = cell.logs.pool_log(Arc::new(cell.logs.handle(1)));
    assert!(pool.loss_chain(DATABASE).await.unwrap().is_none(), "no loss is declared yet");
    let unknown = pool.lost_end(uuid::Uuid::from_u128(0xabad)).await.unwrap_err();
    assert_eq!(unknown.code, rtdb_log::errors::UNKNOWN_DATABASE, "a database without a head is not known to be kept");
    cell.logs.declare_loss(DATABASE, CHILD, at).await.unwrap();

    let chain = pool.loss_chain(DATABASE).await.unwrap().unwrap();
    assert_eq!((chain.last_lost(), chain.successor()), (DATABASE, CHILD));
    let directory = cell.storage.receipt_directory(cell.logs.observer(CHILD)).await.unwrap();
    let replay = directory.inherited(&chain, &key(1), namespace, Place::Home, None).await.unwrap().unwrap();
    assert_eq!(replay.basis, kept.basis, "the receipt keeps the lost database as its issuer");
    assert!(directory.inherited(&chain, &key(2), namespace, Place::Home, None).await.unwrap().is_none());

    let mut successor = cell.writer(CHILD, 1).await;
    successor.apply_serial_transaction(&put(2, 2, "the successor's own"), order(), rtdb_tx_contract::premises::FreshPremises::NONE).await.unwrap();
    let directory = cell.storage.receipt_directory(cell.logs.observer(CHILD)).await.unwrap();
    assert!(directory.inherited(&chain, &key(2), namespace, Place::Home, None).await.is_err(),
        "the successor's own decision is not the lost database's");
}

#[tokio::test]
async fn a_released_lost_database_loses_the_files_only_it_reached_and_its_successor_reads_its_birth_cut() {
    let (cell, mut lost, at) = a_lost_database_and_its_successor().await;
    let birth = cell.reader(CHILD).await.head().cut();
    let shared = stored_keys(&cell).await;
    lost.writes().transact(&put(2, 2, "only the lost database")).await.unwrap();
    lost.forks().retained_root(None).await.unwrap();
    let witness = cell.logs.declare_loss(DATABASE, CHILD, at).await.unwrap();
    let only_lost: std::collections::BTreeSet<_> = stored_keys(&cell).await.difference(&shared)
        .filter(|key| key.as_str().starts_with("catalog/") || key.as_str().starts_with("~objects/")).cloned().collect();
    assert!(!only_lost.is_empty(), "the lost database's last root reaches files of its own");
    let reached: std::collections::BTreeSet<_> = shared.iter()
        .filter(|key| key.as_str().starts_with("~objects/")).cloned().collect();
    assert!(!reached.is_empty(), "the successor is born on the lost database's published files");

    let collection = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref());
    let refused = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).release_lost(witness).await.unwrap_err();
    assert_eq!(
        refused,
        LossReleaseRefusal::Await(rtdb_reclaim::AwaitReason::SuccessorUnrooted { successor: CHILD }),
        "no release before the successor has a root of its own",
    );
    assert!(!collection.has_final_retirement(DATABASE).await.unwrap());

    root_the_successor(&cell).await;
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).release_lost(witness).await.unwrap();
    assert!(!collection.has_registered_root(DATABASE).await.unwrap(), "the lost database's roots are deregistered");
    let tail: std::collections::BTreeSet<_> = collection.log_tail_claims(DATABASE).await.unwrap().into_iter()
        .filter(|claim| matches!(claim.claimant, rtdb_unit_store::publication::claims::Claimant::LogTail { position, .. } if position > at))
        .map(|claim| claim.object).filter(|object| only_lost.contains(object)).collect();
    let kept = stored_keys(&cell).await;
    assert!(tail.is_subset(&kept), "what a lost record can name stays until the cut is recorded: {:?}",
        tail.difference(&kept).collect::<Vec<_>>());
    cell.logs.record_loss(witness).await.unwrap();
    for at_micros in [10 + 120_000_011, 10 + 180_000_016, 10 + 240_000_021] {
        cell.at(at_micros);
        collect_all(&cell).await;
    }
    let left = stored_keys(&cell).await;
    assert!(only_lost.is_disjoint(&left), "what only the lost database reached is collected: {:?}", only_lost.intersection(&left).collect::<Vec<_>>());
    let successor = cell.reader(CHILD).await;
    assert_eq!(visible_docs_at(&successor, birth).await, 1, "the successor reads everything at its birth cut");
    assert_eq!(visible_docs(&successor).await, 2, "and its own row on top");
    assert!(reached.is_subset(&left), "the lost database's files the successor reaches are kept: {:?}",
        reached.difference(&left).collect::<Vec<_>>());
}

/// A released predecessor has no image for a pass to open, but its recorded answers stay until its disposal settles.
#[tokio::test]
async fn an_erase_settles_only_after_the_answers_of_a_released_lost_predecessor_are_retired() {
    use rtdb_index::read_token::AnswerHandle;
    use rtdb_reclaim_ledger::{collection::CollectionRecords, held_answers::HeldAnswers};

    let (cell, _lost, at) = a_lost_database_and_its_successor().await;
    let witness = cell.logs.declare_loss(DATABASE, CHILD, at).await.unwrap();
    root_the_successor(&cell).await;
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).release_lost(witness).await.unwrap();
    let records = CollectionRecords::new(cell.store.as_ref());
    assert!(!records.has_registered_root(DATABASE).await.unwrap(), "no root of the lost database is left to open");
    assert!(records.disposal_settled(DATABASE).await.unwrap().is_none(), "and its disposal still waits");

    let held = HeldAnswers::new(cell.store.ephemeral_custody(), DATABASE, cell.passes.object_names(DATABASE).await.unwrap());
    let body = b"an answer over the erased row".to_vec();
    let handle = AnswerHandle::from_body(at, &body);
    let mut batch = held.reserve(held.admit().await.unwrap(), [handle].into()).await.unwrap();
    held.hold(&mut batch, handle, body).await.unwrap();
    assert!(held.get(handle).await.is_ok());

    let mut successor = cell.writer(CHILD, 1).await;
    successor.writes().transact(&erase(4, 1)).await.unwrap();
    successor.forks().retained_root(None).await.unwrap();
    let outcomes = Collector::over(&cell.passes, cell.keeper_time(CHILD)).run_erasures(CHILD).await.unwrap();
    let (position, outcome) = outcomes.into_iter().next().unwrap();
    assert!(!outcome.reached.contains(&DATABASE), "the pass opened no image of the lost database: {outcome:?}");
    let evidence = rtdb_erasure::progress::EraseProgressRecords::new(cell.store.as_ref(), "test").evidence(CHILD, position).await.unwrap();
    assert!(evidence.covered.contains_key(&CHILD), "the pass settled");
    assert!(held.get(handle).await.is_err(), "so no answer of the lost database is left");
}

#[tokio::test]
async fn a_released_loss_is_collected_when_its_last_child_leaves_the_lineage() {
    use rtdb_history::lineage::restore::RestoreScopeChange;
    use rtdb_value::coord::TerminalCut;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut lost = cell.writer(DATABASE, 1).await;
    let kept = lost.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    lost.apply_transaction(&put(2, 2, "undone")).await.unwrap();
    let parked = lost.seat_lifecycle().park_cold().await.unwrap();
    let base = lost.seat_lifecycle().seal_parked(parked).await.unwrap();

    let log = cell.logs.database_log(Arc::new(cell.logs.handle(1)), DATABASE);
    let retry = [7; 32];
    let scope = RestoreScopeChange {
        database: DATABASE.into_bytes(), retry_digest: retry, kept_database: None,
        predecessor_epoch: base.version.0, successor_epoch: base.version.0 + 1,
        pool: log.db.pool.name.as_str().into(), cell: log.db.cell.as_str().into(),
        cut_time_micros: None, proof: None,
    };
    let to = TerminalCut { position: kept.basis.position(), time_micros: Some(kept.system_time.0) };
    let mut restorer = cell.reader(DATABASE).await;
    let (_, recorded) = restorer.forks().restore_cold_cut(&log, to, base.version, scope, None, None).await.unwrap();
    assert!(recorded.is_some());

    let durable = rtdb_fold_persisted::durable_roots::newest_root(cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
    cell.loss_successor(DATABASE, durable.through.0, durable.root_publish.root).await;
    let _lost = cell.writer(DATABASE, 1).await;
    let witness = cell.logs.declare_loss(DATABASE, CHILD, durable.through.0).await.unwrap();
    cell.logs.record_loss(witness).await.unwrap();
    root_the_successor(&cell).await;
    let store = cell.store.as_ref();
    let reclamation = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement);
    let collection = rtdb_reclaim_ledger::collection::CollectionRecords::new(store);
    reclamation.release_lost(witness).await.unwrap();
    assert!(collection.has_final_retirement(DATABASE).await.unwrap());
    assert_eq!(rtdb_lineage::birth_records::lineage_of(store, CHILD).await.unwrap(), DATABASE);
    assert_eq!(reclamation.lost_predecessor(CHILD).await.unwrap(), Some(DATABASE));
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 2);
    assert!(rtdb_reclaim_ledger::receipt_seals::restore(store, "test", DATABASE, &retry).await.unwrap().is_some());

    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(CHILD), cell.end(CHILD).await).await.unwrap();
    settled_disposal(&cell, CHILD).await;
    assert!(database_id_objects(&cell, DATABASE).await.is_empty());
    assert!(rtdb_reclaim_ledger::receipt_seals::restore(store, "test", DATABASE, &retry).await.unwrap().is_none());
    assert_eq!(rtdb_lineage::birth_records::lineage_of(store, DATABASE).await.unwrap_err().code.name, "rtdb/lineage-unresolved");
    assert!(!collection.has_final_retirement(DATABASE).await.unwrap());
    assert!(!cell.storage.disposed(DATABASE).await.unwrap());
    assert_eq!(reclamation.release_lost(witness).await.unwrap(), Collected::default());
    let mut lineage = listed(&cell, &format!("lineage/{}", DATABASE.simple())).await;
    // The spent id and the custody pages are permanent.
    let kept = format!("lineage/{}/", DATABASE.simple());
    lineage.retain(|key| !key.to_string().strip_prefix(&kept).is_some_and(|rest| rest == "manifest" || rest.starts_with("history/")));
    assert!(lineage.is_empty(), "{lineage:?}");
}

/// Unrun. The database is lost in the middle of a publication, whose fence instance gates every write of its descendants. A
/// collection pass frees the slot before the successor has a root and before the cut of the loss is recorded, and then the
/// successor writes. The hold on the lost log stays where it was.
#[tokio::test]
async fn a_successor_writes_after_its_predecessor_was_lost_in_the_middle_of_a_publication() {
    use rtdb_lineage::{errors::FENCE_ISSUER_ENDED, lineage::{fork_fence::ForkFence, owed_erase::OwedErase}};

    let (cell, _lost, at) = a_lost_database_and_its_successor().await;
    let store = cell.store.as_ref();
    ForkFence::publication(DATABASE, DATABASE, at + 1).open_publication(store, Vec::new()).await.unwrap();
    let mut early = cell.writer(CHILD, 1).await;
    assert_eq!(early.writes().transact(&put(3, 3, "too early")).await.unwrap_err().code, rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ErasureFenced).code());
    drop(early);

    let witness = cell.logs.declare_loss(DATABASE, CHILD, at).await.unwrap();
    let reclamation = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement);
    for _ in 0..2 {
        assert_eq!(
            reclamation.release_lost(witness).await.unwrap_err(),
            LossReleaseRefusal::Await(rtdb_reclaim::AwaitReason::SuccessorUnrooted { successor: CHILD }),
        );
        assert!(!ForkFence::stands(store, DATABASE, DATABASE).await.unwrap(), "the slot waits for no root of the successor");
        assert!(OwedErase::of(store, DATABASE).await.unwrap().is_some_and(|owed| owed.relatives.contains(&CHILD)));
        // A delayed writer of the lost database adds nothing any more.
        let late = ForkFence::publication(DATABASE, DATABASE, at + 1).open_publication(store, Vec::new()).await.unwrap_err();
        assert_eq!(late.code, FENCE_ISSUER_ENDED);
    }
    reclamation.release_lost(witness).await.unwrap_err();

    let mut successor = cell.writer(CHILD, 1).await;
    successor.writes().transact(&put(4, 4, "after the loss")).await.unwrap();
    assert!(!rtdb_reclaim_ledger::collection::CollectionRecords::new(store).has_final_retirement(DATABASE).await.unwrap());
}

/// Unrun. The database is lost while a retention hold of it stands in the slot. The hold is on record before it leaves the slot. A
/// stalled writer that wakes after the pass places none, and the successor can place a hold of its own at once. Whether the units
/// stay gated follows from what the End says. The cut of the loss names a hold that may have been told, and only then its units are free.
#[tokio::test]
async fn a_hold_of_a_lost_database_leaves_the_slot_on_record_and_ends_once_the_cut_names_it() {
    use rtdb_format::log_record::scope::FreezeAttempt;
    use rtdb_lineage::{errors::FENCE_ISSUER_ENDED, lineage::{fork_fence::{ForkFence, HoldOpen}, unconfirmed_holds::UnconfirmedHolds}};
    use rtdb_reclaim_ledger::collection::CollectionRecords;

    let (cell, _lost, at) = a_lost_database_and_its_successor().await;
    let store = cell.store.as_ref();
    let open = async |issuer: Uuid, request: u8, unit: u8| {
        let attempt = FreezeAttempt { coordinator: rtdb_value::coord::HOME_OWNER, epoch: 1, h: 0 };
        let captures = BTreeSet::from([(vec![request], BTreeSet::from([[unit; 32]]))]);
        ForkFence::hold(DATABASE, issuer, [request; 32], attempt, captures).open_hold(store, Vec::new(), None, None, || 0).await
    };
    assert!(matches!(open(DATABASE, 1, 7).await.unwrap(), HoldOpen::Opened(_)));
    let witness = cell.logs.declare_loss(DATABASE, CHILD, at).await.unwrap();
    let reclamation = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement);
    reclamation.settle_lost_issuer(witness).await.unwrap();
    assert!(!ForkFence::stands(store, DATABASE, DATABASE).await.unwrap());

    assert_eq!(open(DATABASE, 2, 8).await.unwrap_err().code, FENCE_ISSUER_ENDED);
    assert!(matches!(open(CHILD, 3, 9).await.unwrap(), HoldOpen::Opened(_)));

    let record = UnconfirmedHolds::of(store, DATABASE).await.unwrap().unwrap();
    assert_eq!((record.told, record.holds.len()), (!witness.sealed_at_end(), 1));
    assert_eq!(record.kept().count(), if record.told { 1 } else { 0 });
    let collection = CollectionRecords::new(store);
    collection.release_lost_pins(DATABASE).await.unwrap();
    assert_eq!(UnconfirmedHolds::of(store, DATABASE).await.unwrap(), Some(record.clone()), "no cut names it yet");
    cell.logs.record_loss(witness).await.unwrap();
    let lost = collection.lost_cut(DATABASE).await.unwrap().unwrap().pins_lost;
    assert_eq!((lost.pin_ids, lost.complete), (if record.told { BTreeSet::from([[1; 32]]) } else { BTreeSet::new() }, true));
    collection.release_lost_pins(DATABASE).await.unwrap();
    assert_eq!(UnconfirmedHolds::of(store, DATABASE).await.unwrap().unwrap().kept().count(), 0);
}

/// Unrun. A pass that stops at the flag, at the mark or at the slot leaves the instance, and the next one goes on from what
/// is stored.
#[tokio::test]
async fn a_pass_that_stops_while_it_frees_the_slot_of_a_lost_database_is_continued() {
    use rtdb_lineage::lineage::{fork_fence::ForkFence, owed_erase::OwedErase};

    let (cell, _lost, at) = a_lost_database_and_its_successor().await;
    let store = cell.store.as_ref();
    ForkFence::publication(DATABASE, DATABASE, at + 1).open_publication(store, Vec::new()).await.unwrap();
    let witness = cell.logs.declare_loss(DATABASE, CHILD, at).await.unwrap();
    let pass = async || {
        Reclamation::over(&cell.faulted_passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).settle_lost_issuer(witness).await
    };
    let stands = async || ForkFence::stands(store, DATABASE, DATABASE).await.unwrap();

    cell.faults.fail_next_write("/owed-erase");
    assert!(pass().await.is_err() && stands().await);
    assert!(OwedErase::of(store, DATABASE).await.unwrap().is_none(), "nobody closes a mark before each relative is flagged");
    cell.marks.failing.store(true, Ordering::SeqCst);
    assert!(pass().await.is_err() && stands().await, "the flags stand and the mark is open");
    cell.marks.failing.store(false, Ordering::SeqCst);
    cell.faults.fail_next_write("/fork-fence");
    assert!(pass().await.is_err() && stands().await, "the mark is closed and the instance stands");
    pass().await.unwrap();
    assert!(!stands().await);
}

/// Unrun. A fork of the lost database that is under way holds the release. The release closes the lost database first, so no
/// other fork can begin, and once the attempt is gone its birth is refused.
#[tokio::test]
async fn a_release_waits_for_a_fork_under_way_and_admits_no_other() {
    use rtdb_lineage::{errors::LINEAGE_UNLINKED, lineage};

    let (cell, _lost, at) = a_lost_database_and_its_successor().await;
    let witness = cell.logs.declare_loss(DATABASE, CHILD, at).await.unwrap();
    cell.logs.record_loss(witness).await.unwrap();
    root_the_successor(&cell).await;
    let store = cell.store.as_ref();
    let collection = rtdb_reclaim_ledger::collection::CollectionRecords::new(store);
    let reclamation = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement);
    let (pending, late, attempt) = (Uuid::from_u128(42), Uuid::from_u128(43), Uuid::from_u128(1));
    lineage::open_birth_edge(store, DATABASE, pending, 0, attempt, i64::MAX, None).await.unwrap();

    assert_eq!(reclamation.release_lost(witness).await.unwrap_err(), LossReleaseRefusal::Await(rtdb_reclaim::AwaitReason::LineageHoldsRemain));
    assert!(!collection.has_final_retirement(DATABASE).await.unwrap());
    assert_eq!(lineage::open_birth_edge(store, DATABASE, late, 0, attempt, i64::MAX, None).await.unwrap_err().code, LINEAGE_UNLINKED);

    lineage::withdraw_edge(store, DATABASE, pending).await.unwrap();
    reclamation.release_lost(witness).await.unwrap();
    let birth = lineage::Birth::fork(at, None, None);
    assert_eq!(lineage::record_child(store, DATABASE, pending, birth, None, lineage::BornOn::default()).await.unwrap_err().code, LINEAGE_UNLINKED);
    let owed = lineage::owed_erase::OwedErase::flagged(store, CHILD).await.unwrap();
    assert!(matches!(owed.as_slice(), [owed] if owed.database == DATABASE
        && matches!(owed.unreadable.as_slice(), [range] if range.from == at + 1
            && range.proof == lineage::unread::UnreadableProof::DeclaredLost { successor: CHILD })), "{owed:?}");

    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(CHILD), cell.end(CHILD).await).await.unwrap();
    settled_disposal(&cell, CHILD).await;
    assert!(!collection.has_final_retirement(DATABASE).await.unwrap());
}

#[tokio::test]
async fn dropping_an_unrooted_loss_successor_releases_and_collects_its_predecessor() {
    let (cell, _lost, at) = a_lost_database_and_its_successor().await;
    let witness = cell.logs.declare_loss(DATABASE, CHILD, at).await.unwrap();
    cell.logs.record_loss(witness).await.unwrap();
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).close_fork_edge(&cell.logs.observer(DATABASE), CHILD).await.unwrap();
    let store = cell.store.as_ref();
    let collection = rtdb_reclaim_ledger::collection::CollectionRecords::new(store);
    assert!(!collection.has_registered_root(CHILD).await.unwrap());
    let reclamation = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement);
    cell.create(OTHER).await;
    reclamation.release_lost_to_dropped(witness, cell.end(OTHER).await).await.unwrap();
    assert!(!collection.has_final_retirement(DATABASE).await.unwrap());

    let dropped = cell.end(CHILD).await;
    reclamation.release_lost_to_dropped(witness, dropped).await.unwrap();
    assert!(collection.has_final_retirement(DATABASE).await.unwrap());
    Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&cell.key_retirement, &cell.logs.observer(dropped.db()), dropped).await.unwrap();
    settled_disposal(&cell, CHILD).await;
    assert!(database_id_objects(&cell, DATABASE).await.is_empty());
    assert!(!collection.has_final_retirement(DATABASE).await.unwrap());
}

#[tokio::test]
async fn a_release_that_stopped_after_its_marker_deregisters_the_lost_roots_on_retry() {
    let (cell, _lost, at) = a_lost_database_and_its_successor().await;
    let witness = cell.logs.declare_loss(DATABASE, CHILD, at).await.unwrap();
    let mut successor = cell.writer(CHILD, 1).await;
    successor.writes().transact(&put(3, 3, "successor")).await.unwrap();
    successor.forks().retained_root(None).await.unwrap();
    let collection = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref());
    collection.write_final_retirement(&rtdb_reclaim_ledger::collection::FinalRetirement::new(DATABASE, rtdb_reclaim_ledger::collection::DisposalEnd::DeclaredLoss, rtdb_log::WitnessedDeadline::from_micros(0), Default::default())).await.unwrap();
    assert!(collection.has_registered_root(DATABASE).await.unwrap(), "the stop left its roots registered");
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).release_lost(witness).await.unwrap();
    assert!(!collection.has_registered_root(DATABASE).await.unwrap(), "the retry finishes the release");
}

#[test]
fn an_unreadable_admitted_schema_redirects_as_behind_schema() {
    let inventory = rtdb_fold_persisted::catalog::roots::base_inventory();
    let unknown = rtdb_history::admission::SchemaAdmitted::from_single(
        "rtdb.test.UnknownFamily",
        rtdb_value::schema::SchemaId([0xaa; 32]),
    );
    let refusal = inventory.require_reads(&unknown).unwrap_err();
    assert!(
        refusal.is(&rtdb_value::error::Kind::Unsupported(rtdb_value::error::UnsupportedKind::BehindSchema)),
        "{refusal:?}",
    );
    let current = rtdb_history::admission::AdmittedSchemas::default().admissions(&inventory).unwrap().unwrap();
    assert!(inventory.require_reads(&current).is_ok());
}

#[tokio::test]
async fn a_first_open_refuses_a_placed_schema_admitted_only_in_the_tail() {
    use rtdb_tx::log_entry::RecordLog;
    use rtdb_value::error::{Kind, UnsupportedKind};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let admission = rtdb_history::admission::SchemaAdmitted::from_single(
        "rtdb.fold.PlacedHeadSnapshot",
        rtdb_value::schema::SchemaId([0xaa; 32]),
    );
    let at = rtdb_log::segment_log::next(writer.db_log.head().await.unwrap()).unwrap();
    let mut entry = rtdb_log::segment_log::Entry {
        epoch: writer.authority().unwrap().epoch,
        record: Record::Beacon,
        witnessed: Vec::new(),
        fork: None,
        sections: rtdb_history::Entry::single(&admission).unwrap(),
        coordinates: Default::default(),
    };
    let frame = writer.db_log.encode(at, writer.state().stream, &mut entry).await.unwrap();
    assert_eq!(writer.db_log.append(rtdb_log::segment_log::SealedRows::one(at, frame.record)).await.unwrap(), at);

    let refusal = cell.logs.reader(DATABASE).await.err().expect("the base reader refuses the admitted family");
    assert!(refusal.is(&Kind::Unsupported(UnsupportedKind::BehindSchema)), "{refusal:?}");
}

#[tokio::test]
async fn lost_checkpoint_confirmation_requires_a_covering_root() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = WriterHandle::new(cell.writer(DATABASE, 1).await);
    writer.transact(put(1, 1, "old")).await.unwrap();
    let old = writer.retained_root(None).await.unwrap();
    let receipt = writer.transact(put(2, 2, "pending")).await.unwrap();
    assert!(old.0 < receipt.basis.position());
    let observed = writer.unanswered_checkpoint().await.unwrap();
    assert!(observed.0 >= receipt.basis.position());
    assert_eq!(writer.retained_root(Some(observed.0)).await.unwrap(), observed);
    assert_eq!(writer.tx_status(&receipt.key).await.unwrap().basis, receipt.basis);
}

#[tokio::test]
async fn a_single_log_reports_its_retirement_owner_before_and_after_root_publication() {
    use rtdb_maintenance::jobs::{JobWriter as _, RetirementOwner};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = WriterHandle::new(cell.writer(DATABASE, 1).await);
    assert!(matches!(writer.retirement_owners().await.unwrap().as_slice(),
        [RetirementOwner::Unavailable(HOME_OWNER)]));

    writer.transact(put(1, 1, "rooted")).await.unwrap();
    writer.flush().await.unwrap();
    let root = writer.job_root().await.unwrap().expect("the published job root");
    assert!(matches!(writer.retirement_owners().await.unwrap().as_slice(),
        [RetirementOwner::Local(local)] if *local == root));
}

#[tokio::test]
async fn an_admitted_schema_reaches_the_root() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.authority().unwrap();
    writer.writes().admit_schemas(epoch).await.unwrap();
    writer.forks().retained_root(None).await.unwrap();
    let reader = cell.reader(DATABASE).await;
    let inventory = rtdb_fold_persisted::catalog::roots::base_inventory();
    assert!(reader.head().meta.admitted_schemas().admissions(&inventory).unwrap().is_none());
}

fn ttl(key: u8, micros: u64) -> GuardedWrite {
    request(key, CatalogEffect::Declare { table: table(), change: rtdb_tx::transact::Declaration::Ttl(Some(micros)) })
}

/// A table `docs` placed by `column` (or unplaced, for `None`) with a TTL of one second, and a put of row 1 into it at
/// system time 1000 microseconds, which the TTL expires a second later.
async fn ttl_put_to_placed_table(column: Option<&str>) -> (crate::test_support::Cell, WriterCore) {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    cell.at(500);
    if let Some(column) = column {
        let place = CatalogEffect::Declare { table: table(), change: rtdb_tx::transact::Declaration::Place(
            rtdb_value::id::PlacementClass::PlaceBy { column: column.into() }) };
        writer.apply_transaction(&request(1, place)).await.unwrap();
    }
    writer.apply_transaction(&ttl(2, 1_000_000)).await.unwrap();
    cell.at(1_000);
    let put = writer.apply_transaction(&put(3, 1, "customer")).await.unwrap();
    assert!(matches!(put.outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then), "the put commits: {put:?}");
    (cell, writer)
}

#[tokio::test]
async fn a_ttl_put_to_a_table_placed_by_a_column_commits_and_its_delete_removes_the_row_at_its_place() {
    for column in [Some("text"), Some("_id"), None] {
        let (cell, mut writer) = ttl_put_to_placed_table(column).await;
        assert_eq!(visible_docs(&writer).await, 1, "the row is live before its TTL fires ({column:?})");
        cell.at(2_000_000);
        writer.apply_transaction(&put(4, 2, "customer")).await.unwrap();
        // Row 2 is unexpired; row 1's TTL delete, at the iid its put keyed, has removed it.
        assert_eq!(visible_docs(&writer).await, 1, "the TTL removed the row at its place ({column:?})");
    }
}

#[tokio::test]
async fn writer_and_follower_evict_the_same_definitions_from_the_folded_floor_whatever_the_clock() {
    let limits = rtdb_fold_persisted::meta::HeadLimits { definitions_per_table: 2, ..Default::default() };
    let cell = Cell::with_fold_meta_limits(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 }, limits);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    let mut key = 0u8;
    for round in 1..=5u64 {
        key += 1;
        let declared = writer.apply_transaction(&ttl(key, round * 1_000_000)).await.unwrap();
        assert!(matches!(declared.outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then), "{declared:?}");
        // The roots after each definition raise the folded floor past it, so the next definition may evict its predecessor.
        for _ in 0..2 {
            key += 1;
            writer.apply_transaction(&put(key, i64::from(key), "flushed")).await.unwrap();
            writer.flush_writer().flush().await.unwrap().expect("live rows are due");
        }
    }
    let floor = writer.history_floor().unwrap();
    let head = writer.head();
    assert_eq!(head.meta.definition_at(&table(), floor).and_then(|definition| definition.ttl_micros), Some(5_000_000),
        "a read at the floor resolves the definition in force there");

    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.history_floor().unwrap(), floor);
    assert_eq!(base_checkpoint(&follower.head()).fold_digest(rtdb_value::coord::Lsn(0)).unwrap(), base_checkpoint(&writer.head()).fold_digest(rtdb_value::coord::Lsn(0)).unwrap(),
        "a follower opened from the newest root folds the same image and the same definitions");

    let evicting = writer.apply_transaction(&ttl(key + 1, 6_000_000)).await.unwrap();
    assert!(matches!(evicting.outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then), "{evicting:?}");
    cell.at(1_000_000_000_000);
    let error = writer.apply_transaction(&ttl(key + 2, 7_000_000)).await.unwrap_err();
    assert_eq!((error.category(), error.code.name), (AnomalyCategory::Busy, "rtdb/definition-history-full"),
        "no clock moves the floor: only published roots do");
    assert_eq!(writer.history_floor().unwrap(), floor);
}

#[tokio::test]
async fn a_worker_builds_a_derived_artefact_at_the_writers_root_and_the_writer_records_it_once() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "history")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");

    let root = writer.flush_read().job_root().expect("a published root");
    let cancellation = tokio_util::sync::CancellationToken::new();
    let request = cell.jobs.artefact_requests(DATABASE, root, &cancellation).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Artefact { kind, table: offered, .. }
            if kind == rtdb_catalog::derived::entity_history::DESCRIPTOR.id.as_str() && *offered == table()))
        .expect("the flushed trie lacks its entity history");
    let built = cell.jobs.build(&request, &cancellation).await.unwrap()
        .expect("the root offers the artefact");
    assert!(built.is_derived(), "an artefact job publishes a derived file");
    assert_eq!(writer.flush_writer().accept_job(&request, JobReply::Built(built.clone())).await.unwrap(), Some(rtdb_catalog::Decision::Applied));
    let again = writer.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap();
    assert!(again.as_ref().is_some_and(|decision| *decision != rtdb_catalog::Decision::Applied), "{again:?}");
}

#[tokio::test]
async fn a_derived_job_reads_its_roots_definitions_through_the_read_law() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "defined")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");

    let root = writer.flush_read().job_root().expect("a published root");
    let value = cell.jobs.root_partition(DATABASE, root, None).await.unwrap().expect("the root is held");
    value.head().expect("a job's partition has its root installed");
    value.read(value.snapshot()).expect("a definition read goes through the read law under the root");
}

#[tokio::test]
async fn a_derived_job_reads_its_roots_definitions_under_the_chains_erasures() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    cell.erase(&mut writer, &erase(2, 1)).await.unwrap();
    writer.apply_transaction(&put(3, 2, "kept")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();

    let root = writer.flush_read().job_root().expect("a published root");
    let value = cell.jobs.root_partition(DATABASE, root, None).await.unwrap().expect("the root is held");
    let head = value.head().expect("a job's partition has its root installed");
    assert!(head.snapshot().lineage_erasures().subjects() > 0, "the job reads under the erase its ledger holds");
    value.read(value.snapshot()).expect("a definition read goes through the read law under the root");
}

#[tokio::test]
async fn a_node_that_cached_a_unit_reads_it_as_erased_within_a_key_lease_of_its_keyrings_retirement_on_another() {
    use rtdb_keys::keyrings::L_KEY;
    use rtdb_unit_store::plaintext_cache::{PageLock, PlaintextCacheConfig, PlaintextTier};
    struct Granted;
    impl PageLock for Granted {
        fn lock(&self, _: &[u8]) -> std::io::Result<()> { Ok(()) }
        fn unlock(&self, _: &[u8]) {}
    }
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut node_a = cell.writer(DATABASE, 1).await;
    node_a.apply_transaction(&put(1, 1, "retired")).await.unwrap();
    node_a.forks().retained_root(None).await.unwrap();

    let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
    let keyrings = Arc::new(UnitKeyrings::with_clock(Arc::clone(cell.keyrings.lineages()), clock.clone()));
    let config = PlaintextCacheConfig { hugepages: false, memory_bytes: 1 << 20, spill: None, swap_encrypted: false };
    let tier = PlaintextTier::On { config, budget: rtdb_budget::memory::MemoryBudget::new(1 << 20), page_lock: Arc::new(Granted) };
    let node_b = open_leaf(&cell.leaf, keyrings, tier);
    let rings = unit_rings(&cell).await;
    let (unit, ring) = rings.iter().find(|(name, _)| name.starts_with("~objects/")).expect("the flush sealed a data unit");
    let unit = rtdb_blob::key::ObjectKey::new(unit.clone()).unwrap();
    node_b.read_object(&unit, ObjectRead::Whole).await.unwrap();
    assert!(node_b.plaintext_resident_bytes() > 0, "node B caches the plaintext under its lease of the keyring");

    cell.keyrings.retire(*ring).await.unwrap();
    assert!(node_b.read_object(&unit, ObjectRead::Whole).await.is_ok(), "within its lease node B still serves what it cached");
    clock.advance(L_KEY);
    assert_eq!(Anomaly::from(node_b.read_object(&unit, ObjectRead::Whole).await.unwrap_err()).code.name, "rtdb/unit-unreadable",
        "once its lease ends node B reads the retired keyring afresh and refuses the unit");
}

#[test]
fn a_committed_head_agrees_with_the_log_until_any_record_passes_it() {
    use rtdb_log::segment_log::QuorumHead;
    let committed = Lsn(7);
    assert!(QuorumHead { head: committed }.agrees_through(committed).unwrap());
    assert!(!QuorumHead { head: Lsn(8) }.agrees_through(committed).unwrap(), "the keepers cannot say that the record hides nothing");
    let regressed = QuorumHead { head: Lsn(6) }.agrees_through(committed).unwrap_err();
    assert_eq!(regressed.code.name, "rtdb/log-regressed");
}

#[tokio::test]
async fn a_published_but_unrooted_file_survives_collection_until_a_root_covers_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "rooted")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let rooted = writer.state().root_publishes.clone().unwrap().1.root_publish.through.0;
    let file = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/{:016x}", Uuid::from_u128(7).simple(), 1)).unwrap();
    // Uploaded under a writer epoch that has since ended, so only the unrooted publication keeps it.
    let (keys, sealing) = writer.options.units.publication(rtdb_unit_store::publication::UploadTag::writer(cell.store.clone(), DATABASE, rtdb_value::coord::WriterEpoch::GENESIS));
    sealing.put_unit(&rtdb_unit_store::unit_name::UnitName::new(file.clone()).unwrap(), &rtdb_value::page_layout::FIXED, bytes::Bytes::from_static(b"published")).await.unwrap();
    keys.publish().await.unwrap();
    let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref());
    let stream = rtdb_frame_evidence::frame_header::FrameCoordinates::aligned(40);
    let losing_version = Version(rooted + 41);
    records.claim_log_tail(DATABASE, stream.own_lsn(losing_version).unwrap(), std::slice::from_ref(&file)).await.unwrap();

    collect_all(&cell).await;
    cell.at(10 + 60_000_005);
    collect_all(&cell).await;
    assert!(cell.stored(&file).await, "no root reaches the publication's position yet");
    assert!(records.log_tail_claims(DATABASE).await.unwrap().iter().any(|claim| claim.object == file));

    writer.apply_transaction(&put(2, 2, "past the publication")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let covered = writer.state().root_publishes.clone().unwrap().1.root_publish.through.0;
    assert!(rooted < covered && covered < losing_version.0);
    collect_all(&cell).await;
    cell.at(10 + 2 * 60_000_005);
    collect_all(&cell).await;
    assert!(!cell.stored(&file).await, "a root past the position names it or proves nothing does");
    assert!(!records.claims(DATABASE).await.unwrap().contains_key(&file));
}

#[tokio::test]
async fn a_pending_edge_pins_the_parents_newest_root_by_name_whatever_the_registry_says() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "under the newest root")).await.unwrap();
    parent.flush_writer().flush().await.unwrap();
    let (at, root) = parent.state().root_history.newest_covered(None).unwrap();
    rtdb_lineage::lineage::open_birth_edge(cell.store.as_ref(), DATABASE, COPY, 0, Uuid::from_u128(1), i64::MAX, Some((at, root))).await.unwrap();
    rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref()).withdraw_root_register(DATABASE).await.unwrap();
    collect_all(&cell).await;
    cell.at(10 + 60_000_005);
    collect_all(&cell).await;

    let refused = rtdb_fold_persisted::durable_roots::retained::RegisteredRetainedRoot::require(
        cell.store.as_ref(), DATABASE, Lsn(at), root,
    ).await.unwrap_err();
    assert_eq!(refused.code, rtdb_fold_persisted::errors::BASIS_RETIRED);
    rtdb_lineage::lineage::root_edge(cell.store.as_ref(), DATABASE, COPY, at, root).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.reader(CHILD).await;
    assert!(child.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.is_ok(), "the edge alone kept the root's files");
}

#[tokio::test]
async fn a_databases_newest_root_object_is_current_whatever_its_registry_holds() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "rooted")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let epoch = writer.authority().unwrap().epoch;
    let collection = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref());
    collection.write_root_register(DATABASE, epoch.0, [], None).await.unwrap();
    let files = current_files(&writer).await;
    assert!(!files.is_empty());
    // Claimed as though an ended writer epoch had uploaded them, so only a current root keeps them.
    for file in &files {
        collection.claim(DATABASE, rtdb_unit_store::publication::claims::Claimant::WriterEpoch { epoch: rtdb_value::coord::WriterEpoch(0), projected: rtdb_value::coord::Version(0), expires: 0 }, None, file.clone()).await.unwrap();
    }

    collect_all(&cell).await;
    for file in &files {
        assert!(cell.stored(file).await, "{file} the newest root object reaches stays");
    }
}

#[tokio::test]
async fn a_stale_newest_root_object_makes_collection_retire_less_never_more() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "older root")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    writer.apply_transaction(&put(2, 2, "newer root")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let current = current_files(&writer).await;

    let newest = rtdb_fold_persisted::durable_roots::newest_root(cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
    cell.lose(&crate::pipeline::test_support::root_object_key_at(cell.store.as_ref(), DATABASE, newest.through).await).await;
    let epoch = writer.authority().unwrap().epoch;
    rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref())
        .write_root_register(DATABASE, epoch.0, [], None).await.unwrap();
    assert!(rtdb_fold_persisted::durable_roots::newest_root(cell.store.as_ref(), DATABASE).await.unwrap().is_some_and(|root| root.through < newest.through));
    collect_all(&cell).await;

    for key in current {
        assert!(cell.stored(&key).await, "{key} the current root reaches survives a pass whose newest root object is stale");
    }
    writer.apply_transaction(&put(3, 3, "after the pass")).await.unwrap();
}

/// One fixed secret per database, as a key home gives each lineage its own.
struct Lineages(std::collections::BTreeMap<Uuid, [u8; 32]>);

struct Secret([u8; 32]);

impl rtdb_keys::lineage::LineageSecret for Secret {
    fn lineage_secret(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<rtdb_keys::DataKey>> + Send + '_>> {
        Box::pin(async move { Ok(rtdb_keys::DataKey::new(self.0)) })
    }
}

impl rtdb_keys::lineage::LineageSecrets for Lineages {
    fn of(&self, database: [u8; 16]) -> Arc<dyn rtdb_keys::lineage::LineageSecret> {
        Arc::new(Secret(self.0[&Uuid::from_bytes(database)]))
    }
}

/// Whether `database`'s live rows hold `id` of `table()` under the iid `secret` derives.
fn holds_under(database: &WriterCore, secret: [u8; 32], id: i64) -> bool {
    let iid = rtdb_keys::lineage::LineageKeys::derive(&secret).unwrap().table(&table()).of(&EntityId::Integer(id));
    !database.head().live().point(&table(), iid, &rtdb_budget::memory::MemoryBudget::new(1 << 20)).unwrap().is_empty()
}

#[tokio::test]
async fn databases_of_two_lineages_store_the_same_id_under_different_iids() {
    const OTHER: Uuid = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);
    let cell = Cell::with_lineage_secrets(Arc::new(Lineages([(DATABASE, [1; 32]), (OTHER, [2; 32])].into())));
    cell.create(DATABASE).await;
    cell.create(OTHER).await;
    let mut one = cell.writer(DATABASE, 1).await;
    let mut two = cell.writer(OTHER, 1).await;
    one.apply_transaction(&put(1, 1, "one")).await.unwrap();
    two.apply_transaction(&put(1, 1, "two")).await.unwrap();
    assert!(holds_under(&one, [1; 32], 1) && !holds_under(&one, [2; 32], 1));
    assert!(holds_under(&two, [2; 32], 1) && !holds_under(&two, [1; 32], 1));
}

#[tokio::test]
async fn a_fork_child_writes_an_inherited_entity_under_its_parents_iid() {
    let cell = Cell::with_lineage_secrets(Arc::new(Lineages([(DATABASE, [1; 32]), (CHILD, [1; 32])].into())));
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();

    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.apply_transaction(&put(2, 1, "the child's version")).await.unwrap();
    assert!(holds_under(&child, [1; 32], 1), "the child's version of the parent's entity has the parent's iid");
}

#[tokio::test]
async fn collection_keeps_every_catalog_page_of_registered_roots_of_two_lineages() {
    use futures::TryStreamExt as _;
    const OTHER: Uuid = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);
    let secrets = [(DATABASE, [1; 32]), (OTHER, [2; 32])];
    let cell = Cell::with_lineage_secrets(Arc::new(Lineages(secrets.into())));
    let store = cell.units();
    let mut reached = Vec::new();
    let mut tops = Vec::new();
    for (db_id, secret) in secrets {
        cell.create(db_id).await;
        let mut writer = cell.writer(db_id, 1).await;
        writer.apply_transaction(&put(1, 1, "rooted")).await.unwrap();
        writer.flush_writer().flush().await.unwrap().expect("live rows are due");
        let root_publish = writer.state().root_publishes.clone().unwrap().1.root_publish;
        let epoch = writer.authority().unwrap().epoch;
        rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref())
            .write_root_register(db_id, epoch.0, [(root_publish.through.0, root_publish.root)], None)
            .await.unwrap();
        let root = rtdb_value::object::ObjectRef {
            name: rtdb_catalog::page_names::root_name(rtdb_catalog::page_names::database_id(db_id), root_publish.through),
            digest: root_publish.root,
        };
        let names = rtdb_keys::lineage::ObjectNameKey::derive(&secret).unwrap();
        tops.push(rtdb_catalog::page_names::root_key(&root, &names).unwrap());
        let pages: Vec<rtdb_blob::key::ObjectKey> = rtdb_fold_persisted::catalog::reachable_pages(
            root, store.clone(), names, rtdb_fold_persisted::catalog::PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)), &rtdb_fold_persisted::BaseHead
        ).try_collect().await.unwrap();
        reached.extend(pages);
    }
    for (db_id, _) in secrets {
        Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(db_id)).await.unwrap();
    }
    for key in tops.iter().chain(&reached) {
        assert!(cell.stored(key).await, "{key}, which a registered root reaches under its own lineage, survives collection");
    }
}

mod adapter;
mod backstop;
mod deadline_pages;
mod differential;
mod erasure;
mod floor_raise;
mod log_pressure;
pub(super) mod seated;
mod suspension;

/// `db_id`'s root objects, oldest first, with the published position and top digest each names.
async fn root_objects(cell: &Cell, db_id: Uuid) -> Vec<(rtdb_blob::key::ObjectKey, u64, [u8; 32])> {
    rtdb_fold_persisted::durable_roots::root_objects(cell.store.as_ref(), db_id).await.unwrap().into_iter().filter_map(|(key, root)| match root.unwrap() {
        rtdb_fold_persisted::durable_roots::ColdRoot::Root(root) => Some((key, root.root_publish.through.0, root.root_publish.root)),
        _ => None,
    }).collect()
}

#[tokio::test]
async fn superseded_root_objects_are_retired_while_pinned_forked_and_newest_ones_survive() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    publish_root(&mut writer, 1).await;
    let (_, at, root) = root_objects(&cell, DATABASE).await.into_iter().next_back().unwrap();
    rtdb_lineage::lineage::open_birth_edge(cell.store.as_ref(), DATABASE, COPY, 0, Uuid::from_u128(1), i64::MAX, Some((at, root))).await.unwrap();
    publish_root(&mut writer, 2).await;
    let (_, at, root) = root_objects(&cell, DATABASE).await.into_iter().next_back().unwrap();
    // An edge that pins no root of its own leads collection to the child, whose birth root names this one.
    rtdb_lineage::lineage::open_birth_edge(cell.store.as_ref(), DATABASE, CHILD, 0, Uuid::from_u128(1), i64::MAX, None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    for key in 3..=6 {
        publish_root(&mut writer, key).await;
    }
    let before = root_objects(&cell, DATABASE).await;
    assert!(before.len() >= 5, "one root object per flush");

    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();

    let after = root_objects(&cell, DATABASE).await;
    let superseded = &before[2..before.len() - 2];
    assert!(!superseded.is_empty());
    let expected: Vec<_> = before.iter().filter(|object| !superseded.contains(object)).cloned().collect();
    assert_eq!(after, expected, "the edge's root, the child's birth root and the two newest survive; the rest go");
}

#[tokio::test]
async fn root_objects_inside_the_restorable_range_survive_collection() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for key in 1..=5 {
        publish_root(&mut writer, key).await;
    }
    let before = root_objects(&cell, DATABASE).await;

    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();

    assert_eq!(root_objects(&cell, DATABASE).await, before, "a restore anywhere above the default floor finds its root");
}

#[tokio::test]
async fn a_fork_child_born_on_an_old_root_keeps_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.set_history_window(Duration::from_micros(1)).await.unwrap();
    parent.apply_transaction(&put(1, 1, "under the old root")).await.unwrap();
    parent.flush_writer().flush().await.unwrap();
    let (old, at, root) = root_objects(&cell, DATABASE).await.into_iter().next_back().unwrap();
    rtdb_lineage::lineage::open_birth_edge(cell.store.as_ref(), DATABASE, CHILD, 0, Uuid::from_u128(1), i64::MAX, None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    for key in 2..=6 {
        publish_root(&mut parent, key).await;
    }

    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();

    assert!(cell.stored(&old).await, "the child's birth root names it");
    let mut child = cell.reader(CHILD).await;
    assert!(child.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.is_ok(), "the child reads through the old root");
}

/// Every object under `db`'s own prefixes.
async fn own_objects(cell: &Cell, db: Uuid) -> std::collections::BTreeSet<rtdb_blob::key::ObjectKey> {
    let database_id: String = rtdb_catalog::page_names::database_id(db).0.iter().map(|byte| format!("{byte:02x}")).collect();
    let mut objects = std::collections::BTreeSet::new();
    for prefix in [format!("catalog/{database_id}"), format!("db/{db}"), format!("collection/roots/{}", db.simple()),
        format!("collection/claims/{}", db.simple()), format!("collection/retired/{}", db.simple()), format!("lineage/{}", db.simple())]
    {
        objects.extend(cell.store.list(Some(&rtdb_blob::key::ObjectKey::new(prefix).unwrap())).await.unwrap().into_iter().map(|object| object.key));
    }
    objects
}

#[tokio::test]
async fn one_databases_collection_touches_no_other_databases_objects() {
    let cell = Cell::new();
    let mut files = std::collections::BTreeMap::new();
    for db in [DATABASE, OTHER] {
        cell.create(db).await;
        let mut writer = cell.writer(db, 1).await;
        writer.set_history_window(Duration::from_micros(1)).await.unwrap();
        for key in 1..=5 {
            publish_root(&mut writer, key).await;
        }
        files.insert(db, current_files(&writer).await);
    }
    let other = own_objects(&cell, OTHER).await;

    assert!(Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap().deleted > 0, "the database that cut roots collects its own");
    assert_eq!(root_objects(&cell, DATABASE).await.len(), 2, "the newest published root and the one before it");
    assert_eq!(own_objects(&cell, OTHER).await, other, "no other database's objects are retired");
    for file in &files[&OTHER] {
        assert!(cell.stored(file).await, "{file} of the other database stays");
    }
}

#[tokio::test]
async fn a_root_no_later_cut_supersedes_keeps_its_tags_below_the_newest_root() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    publish_root(&mut writer, 1).await;
    let landed = writer.state().root_publishes.clone().unwrap().1.root_publish.through.0;
    // A cut whose `RootPublish` never landed: its record and its tagged root object are written, then nothing names it.
    let unlanded = rtdb_fold_persisted::durable_roots::root_key(DATABASE, Lsn(landed + 1), writer.authority().unwrap().epoch.0, [0; 32], b"fixture").unwrap();
    let collection = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref());
    collection.claim(DATABASE, rtdb_unit_store::publication::claims::Claimant::WriterEpoch { epoch: writer.authority().unwrap().epoch, projected: rtdb_value::coord::Version(0), expires: 0 }, None, unlanded.clone()).await.unwrap();
    let record = rtdb_reclaim_ledger::collection::Retirement::from_keys(landed + 1, [9; 32], [], [unlanded.clone()]).unwrap();
    collection.write_retirement(DATABASE, &record).await.unwrap();
    publish_root(&mut writer, 2).await;
    publish_root(&mut writer, 3).await;

    collect_all(&cell).await;
    let tags = collection.claims(DATABASE).await.unwrap();
    assert!(tags.contains_key(&unlanded), "the unlanded root's object leaves through its writer epoch's claim");
    assert!(!tags.contains_key(&crate::pipeline::test_support::root_object_key_at(cell.store.as_ref(), DATABASE, Lsn(landed)).await),
        "the landed root a later cut superseded is governed by reachability");
}

/// Only the files a released root names wait for its object. Every other file goes in the same pass, so a live upload
/// claim on the object delays no unrelated deletion.
#[tokio::test]
async fn a_released_root_holds_only_the_files_it_names() {
    use rtdb_unit_store::publication::claims::Claimant;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    publish_root(&mut writer, 1).await;
    let publish = writer.state().root_publishes.clone().unwrap().1.root_publish;
    let epoch = writer.authority().unwrap().epoch.0;
    let root = rtdb_value::object::ObjectRef {
        name: rtdb_catalog::page_names::root_name(rtdb_catalog::page_names::database_id(DATABASE), publish.through),
        digest: publish.root,
    };
    let top = rtdb_catalog::page_names::root_key(&root, &cell.passes.object_names(DATABASE).await.unwrap()).unwrap();
    let object = crate::pipeline::test_support::root_object_key_at(cell.store.as_ref(), DATABASE, Lsn(publish.through.0)).await;
    let unrelated = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/unrelated", DATABASE.simple())).unwrap();
    let store = cell.units();
    let tag = rtdb_unit_store::publication::UploadTag::writer(std::sync::Arc::clone(&store), DATABASE, rtdb_value::coord::WriterEpoch(epoch));
    let (keys, publication) = store.as_ref().clone().confined_to(rtdb_keys::names::LineageId(*DATABASE.as_bytes())).publication(tag);
    publication.put_unit(&rtdb_unit_store::unit_name::UnitName::new(unrelated.clone()).unwrap(), &rtdb_value::page_layout::FIXED, bytes::Bytes::from_static(b"file")).await.unwrap();
    keys.publish().await.unwrap();

    let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref());
    // The writer gave the root up. The upload of its object is still under a live claim, and both files are retired.
    records.write_root_register(DATABASE, epoch, [], None).await.unwrap();
    for claims in records.claims(DATABASE).await.unwrap().into_values() {
        for claim in claims { records.release_claim_key(claim.key()).await.unwrap(); }
    }
    records.claim(DATABASE, Claimant::WriterEpoch { epoch: rtdb_value::coord::WriterEpoch(epoch), projected: rtdb_value::coord::Version(0), expires: u64::MAX >> 1 }, None, object.clone()).await.unwrap();
    let record = rtdb_reclaim_ledger::collection::Retirement::from_keys(publish.through.0 + 1, [9; 32], [top.clone(), unrelated.clone()], []).unwrap();
    records.write_retirement(DATABASE, &record).await.unwrap();

    let collected = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    assert!(collected.pending > 0, "the named file is still owed");
    assert!(cell.stored(&top).await && cell.stored(&object).await);
    assert!(!cell.stored(&unrelated).await, "a file no released root names does not wait");
}

#[tokio::test]
async fn each_root_cut_records_what_it_retires_until_a_pass_carries_it_out() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for key in 1..=3 {
        publish_root(&mut writer, key).await;
    }
    let pending = |audit: Audit| audit.retirements.get(&DATABASE).copied().unwrap_or(0);
    let before = pending(Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).audit_for_test(DATABASE).await.unwrap());
    assert!(before >= 2, "a record per root cut");
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    let after = pending(Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).audit_for_test(DATABASE).await.unwrap());
    assert_eq!(after, 0, "only the newest root is current, so a pass carries out every record");
}

#[tokio::test]
async fn a_pass_and_an_audit_over_one_database_read_none_of_the_idle_ones() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for key in 1..=3 {
        publish_root(&mut writer, key).await;
    }
    // State a domain-wide pass would read and refuse: a malformed record and root object for each idle database.
    for n in 0..32u128 {
        let idle = Uuid::from_u128(0x9000 + n);
        let record = rtdb_blob::key::ObjectKey::new(format!("collection/retired/{}/{:020}-00", idle.simple(), 1)).unwrap();
        cell.plant(&record, bytes::Bytes::from_static(b"not a record")).await;
        let root = rtdb_fold_persisted::durable_roots::root_key(idle, Lsn(1), 1, [0; 32], b"fixture").unwrap();
        cell.plant(&root, bytes::Bytes::from_static(b"not a root")).await;
    }

    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.expect("the pass reads only its own database's lineage");
    let audit = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).audit_for_test(DATABASE).await.unwrap();
    assert_eq!(audit.members, std::collections::BTreeSet::from([DATABASE]));
    assert!(audit.unreadable.is_empty() && audit.retirements.keys().all(|db| *db == DATABASE));
    assert!(Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(Uuid::from_u128(0x9000))).await.is_err(), "while a pass over an idle database reads its own");
}

#[tokio::test]
async fn the_audit_leaves_a_fork_child_and_its_retirement_records_unread() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    publish_root(&mut parent, 1).await;
    let (_, at, root) = root_objects(&cell, DATABASE).await.into_iter().next_back().unwrap();
    cell.child(DATABASE, at, root).await;
    let bad_record = rtdb_blob::key::ObjectKey::new(format!("collection/retired/{}/{:020}-00", CHILD.simple(), 1)).unwrap();
    cell.plant(&bad_record, bytes::Bytes::from_static(b"not a record")).await;

    let audit = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).audit_for_test(DATABASE).await.unwrap();
    assert_eq!(audit.members, std::collections::BTreeSet::from([DATABASE]));
    assert!(audit.unreadable.is_empty());
}

#[tokio::test]
async fn the_audit_names_an_object_nothing_accounts_for_as_a_stray_and_deletes_nothing() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for key in 1..=2 {
        publish_root(&mut writer, key).await;
    }
    let stray = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/stray", Uuid::from_u128(0xdead).simple())).unwrap();
    cell.plant(&stray, bytes::Bytes::from_static(b"untagged")).await;
    let tagged = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/tagged", Uuid::from_u128(0xdead).simple())).unwrap();
    rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref())
        .claim(DATABASE, rtdb_unit_store::publication::claims::Claimant::WriterEpoch { epoch: rtdb_value::coord::WriterEpoch(1), projected: rtdb_value::coord::Version(0), expires: 0 }, None, tagged.clone()).await.unwrap();
    cell.plant(&tagged, bytes::Bytes::from_static(b"tagged")).await;

    let audit = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).audit_for_test(DATABASE).await.unwrap();
    assert!(audit.unreadable.is_empty());
    assert_eq!(audit.strays, vec![stray.clone()], "only the untagged object no root reaches is a stray");
    assert!(cell.stored(&stray).await, "the audit deletes nothing");
}

#[tokio::test]
async fn a_childs_own_root_retires_the_root_it_was_born_on() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.set_history_window(Duration::from_micros(1)).await.unwrap();
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    parent.flush_writer().flush().await.unwrap();
    let (pinned, at, root) = root_objects(&cell, DATABASE).await.into_iter().next_back().unwrap();
    cell.child(DATABASE, at, root).await;
    for key in 2..=5 {
        publish_root(&mut parent, key).await;
    }
    parent.flush_read().collect().await.unwrap();
    assert!(cell.stored(&pinned).await, "the birth reference keeps the root it was born on");

    let mut child = cell.writer(CHILD, 1).await;
    child.apply_transaction(&put(3, 3, "child only")).await.unwrap();
    child.flush_writer().park().await.unwrap();
    // The first pass may only release the reference that the next one no longer finds.
    for _ in 0..2 { parent.flush_read().collect().await.unwrap(); }
    assert!(!cell.stored(&pinned).await, "the child's own root releases the root it was born on");
}

#[tokio::test]
async fn multiple_points_keep_distinct_histories_across_live_and_persisted_pages() {
    use rtdb_catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_persisted::persisted::ReadKey;
    use rtdb_value::id::EntityId;
    use std::collections::BTreeSet;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for id in 1..=10 {
        cell.reach(100 + id);
        let receipt = writer.apply_transaction(&put(id as u8, id, "persisted")).await.unwrap();
        assert!(matches!(receipt.outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then), "{receipt:?}");
    }
    writer.flush_writer().flush().await.unwrap().expect("the first versions are persisted");
    cell.reach(111);
    let updated = writer.apply_transaction(&put(11, 1, "updated")).await.unwrap();
    assert!(matches!(updated.outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then), "{updated:?}");
    cell.reach(112);
    let inserted = writer.apply_transaction(&put(12, 11, "live")).await.unwrap();
    assert!(matches!(inserted.outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then), "{inserted:?}");

    let table = table();
    let head = writer.head();
    let iids = head.snapshot().iids(&table);
    let point = |id| iids.of(&EntityId::Integer(id));
    let keys = (1..=12).map(|id| ReadKey::Point { table: table.clone(), iid: point(id) }).collect::<BTreeSet<_>>();
    let budget = UnpublishedBudget::new(Limits { unpublished_bytes: 1 << 20, l0_files_per_table: u32::MAX }).unwrap();
    let mut admission = budget.admit(0, 0).unwrap();
    let read = rtdb_fold_persisted::persisted::prefetch(&head, &writer.buffers, &keys, head.cut(), &mut admission).await.unwrap();
    let mut separate_bytes = 0;
    for key in keys {
        let ReadKey::Point { iid, .. } = &key else { unreachable!() };
        let iid = *iid;
        let mut admission = budget.admit(0, 0).unwrap();
        let individual = rtdb_fold_persisted::persisted::prefetch(&head, &writer.buffers, &BTreeSet::from([key]), head.cut(), &mut admission)
            .await.unwrap();
        separate_bytes += individual.bytes();
        assert_eq!(read.point(&table, iid).unwrap(), individual.point(&table, iid).unwrap(), "point {iid:?}");
    }
    assert_eq!(read.bytes(), separate_bytes, "prefetched histories retain their admission charges");
    let updated = read.point(&table, point(1)).unwrap();
    assert_eq!(updated.len(), 2);
    assert!(updated[0].system_from > updated[1].system_from);
    for id in 2..=11 {
        let iid = point(id);
        let history = read.point(&table, iid).unwrap();
        assert_eq!(history.len(), 1, "point {id} has a retained row");
        assert_eq!(history[0].iid, iid);
    }
    assert!(read.point(&table, point(12)).unwrap().is_empty());
}

#[tokio::test]
async fn multiple_byte_ranges_keep_their_own_keys_and_histories_at_one_cut() {
    use rtdb_catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_persisted::persisted::ReadKey;
    use std::collections::BTreeSet;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    put_adapter_key(&mut writer, 1, b"a").await;
    put_adapter_key(&mut writer, 2, b"b").await;
    writer.flush_writer().flush().await.unwrap().expect("the first two keys are persisted");
    put_adapter_key(&mut writer, 3, b"c").await;
    put_adapter_key(&mut writer, 4, b"b").await;

    let table = adapter_table().table_ref();
    let ranges = [(&b"a"[..], &b"c"[..]), (b"b", b"d"), (b"d", b"e")].map(|(lo, hi)| (adapter_key(lo), adapter_key(hi)));
    let keys = ranges.clone().map(|(lo, hi)| ReadKey::Range { table: table.clone(), lo, hi });
    let head = writer.head();
    let budget = UnpublishedBudget::new(Limits { unpublished_bytes: 1 << 20, l0_files_per_table: u32::MAX }).unwrap();
    let mut admission = budget.admit(0, 0).unwrap();
    let shared = rtdb_fold_persisted::persisted::prefetch(&head, &writer.buffers, &BTreeSet::from(keys.clone()), head.cut(), &mut admission)
        .await.unwrap();

    let mut separate_bytes = 0;
    for ((lo, hi), key) in ranges.into_iter().zip(keys) {
        let mut admission = budget.admit(0, 0).unwrap();
        let separate = rtdb_fold_persisted::persisted::prefetch(&head, &writer.buffers, &BTreeSet::from([key]), head.cut(), &mut admission)
            .await.unwrap();
        separate_bytes += separate.bytes();
        assert_eq!(shared.range(&table, &lo, &hi).unwrap(), separate.range(&table, &lo, &hi).unwrap());
    }
    assert_eq!(shared.bytes(), separate_bytes, "each copy of an overlapping history is charged");
    let matches = |lo: &[u8], hi: &[u8]| shared.range(&table, &adapter_key(lo), &adapter_key(hi)).unwrap().iter()
        .map(|(key, events)| (*key.last().unwrap(), events.len())).collect::<Vec<_>>();
    assert_eq!(matches(b"a", b"c"), [(b'a', 1), (b'b', 2)]);
    assert_eq!(matches(b"b", b"d"), [(b'b', 2), (b'c', 1)]);
    assert!(matches(b"d", b"e").is_empty());
}

#[tokio::test]
async fn late_feed_conflicts_survive_writer_restart_and_end_at_the_latest_rejected_expiry() {
    use rtdb_history::history_pin::{PinClass, PinSettling, PinTerms, SettlesOn, settling_key};

    for refused_request in [false, true] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        cell.at(10_000_000);
        let mut writer = cell.writer(DATABASE, 1).await;
        let first = writer.apply_transaction(&put(1, 1, "basis")).await.unwrap();
        let after = first.basis.position();
        let end = |seconds: i64| Timestamp(first.system_time.0 + seconds * 1_000_000);
        let class = PinClass::Durable;
        let terms = PinTerms {
            account: None,
            settling: refused_request.then(|| PinSettling {
                request: settling_key(b"refused"), on: SettlesOn::Refusal, fence: end(120),
            }),
        };
        if refused_request {
            writer.forks().pin_feed("placement", after, end(40), class, terms).await.unwrap();
            assert!(writer.forks().refuse_pin_request(b"refused").await.unwrap());
        } else {
            writer.forks().release_pin("late").await.unwrap();
        }
        for until in [50, 80, 50] {
            let conflict = writer.forks().pin_feed("late", after, end(until), class, terms).await.unwrap_err();
            assert_eq!(conflict.code.name, rtdb_value::error::PIN_CONFLICT);
            assert!(writer.head().meta.pin("late").is_none());
        }
        drop(writer);
        let mut reopened = cell.writer(DATABASE, 2).await;
        for (until, expected) in [(79, true), (80, false)] {
            let head = reopened.head().meta.witnessed(end(until));
            assert_eq!(head.pin_closed("late", None), !refused_request && expected);
            assert_eq!(head.pin_request_refused(b"refused", None), refused_request && expected);
        }
        let before = reopened.head().cut();
        let conflict = reopened.forks().pin_feed("late", after, end(80), class, terms).await.unwrap_err();
        assert_eq!(conflict.code.name, rtdb_value::error::PIN_CONFLICT);
        assert_eq!(reopened.head().cut(), before);
        cell.at(end(81).0 + CLOCK_BOUND);
        let epoch = reopened.authority().unwrap();
        reopened.writes().append_control(epoch, Record::Beacon).await.unwrap();
        reopened.forks().pin_feed("late", after, end(150), class, terms).await.unwrap();
        assert_eq!(reopened.head().meta.pin("late").unwrap().expires, end(150));
    }
}

#[tokio::test]
async fn a_feed_hold_pins_the_cursors_batch_and_is_recorded_after_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let first = writer.apply_transaction(&put(1, 1, "held")).await.unwrap();
    let after = first.basis.position();
    let recorded = writer.forks().pin_feed("feed", after, longest(first.system_time), rtdb_history::history_pin::PinClass::Read, rtdb_history::history_pin::PinTerms::default()).await.unwrap();
    assert!(recorded.basis.position() > after, "the hold is recorded after its cursor");
    assert_eq!(writer.head().meta.pin("feed").map(|pin| pin.time), Some(first.system_time));
    let beyond = writer.forks().pin_feed("late", after, Timestamp(longest(first.system_time).0 + 1), rtdb_history::history_pin::PinClass::Read, rtdb_history::history_pin::PinTerms::default()).await.unwrap_err();
    assert_eq!(beyond.code.name, rtdb_value::error::PIN_OUT_OF_WINDOW);
}

#[tokio::test]
async fn a_repeated_feed_hold_returns_its_original_cut_and_another_cursor_under_its_id_conflicts() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let first = writer.apply_transaction(&put(1, 1, "held")).await.unwrap();
    let recorded = writer.forks().pin_feed("feed", first.basis.position(), longest(first.system_time), rtdb_history::history_pin::PinClass::Read, rtdb_history::history_pin::PinTerms::default()).await.unwrap();
    let second = writer.apply_transaction(&put(2, 2, "later")).await.unwrap();
    let repeated = writer.forks().pin_feed("feed", first.basis.position(), longest(first.system_time), rtdb_history::history_pin::PinClass::Read, rtdb_history::history_pin::PinTerms::default()).await.unwrap();
    assert_eq!(repeated, recorded, "a retry answers with the cut of the hold's own record");
    assert_eq!(writer.head().cut().basis.position(), second.basis.position(), "a retry appends nothing");
    let moved = writer.forks().pin_feed("feed", second.basis.position(), longest(second.system_time), rtdb_history::history_pin::PinClass::Read, rtdb_history::history_pin::PinTerms::default()).await.unwrap_err();
    assert_eq!(moved.code.name, rtdb_value::error::PIN_CONFLICT);
    assert_eq!(moved.category(), rtdb_value::error::AnomalyCategory::Incorrect);
    drop(writer);

    let mut reopened = cell.writer(DATABASE, 2).await;
    assert_eq!(
        reopened.forks().pin_feed("feed", first.basis.position(), longest(first.system_time), rtdb_history::history_pin::PinClass::Read, rtdb_history::history_pin::PinTerms::default()).await.unwrap(), recorded,
        "replay folds the record's position into the pin",
    );
}

#[tokio::test]
async fn a_pin_that_expires_before_its_own_records_witness_is_refused_and_the_database_opens_again() {
    use rtdb_history::history_pin::{PIN_EXPIRY, PinClass, PinTerms, earliest_until};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    cell.at(1_000_000);
    let first = writer.apply_transaction(&put(1, 1, "idle")).await.unwrap();
    let until = Timestamp(first.system_time.0 + 1_000_000);
    cell.at(until.0 + 1_000_000 + CLOCK_BOUND);
    let epoch = writer.authority().unwrap();
    writer.writes().append_control(epoch, Record::Beacon).await.unwrap();
    assert!(writer.head().meta.witnessed_lo().unwrap() < until, "the head's witness has not reached the expiry");
    let ordered = writer.head().applied_version();

    let timed = writer.forks().pin_time("nightly", first.system_time, until).await.unwrap_err();
    assert_eq!(timed.code, PIN_EXPIRY);
    let earliest = earliest_until(&timed).unwrap();
    assert!(earliest > until, "the refusal names a later end");
    let fed = writer.forks().pin_feed("feed", first.basis.position(), until, PinClass::Read, PinTerms::default()).await.unwrap_err();
    assert_eq!(fed.code, PIN_EXPIRY);
    assert!(earliest_until(&fed).unwrap() >= earliest);
    assert_eq!(writer.head().applied_version(), ordered, "a refused pin orders nothing");

    let later = longest(first.system_time);
    writer.forks().pin_time("nightly", first.system_time, later).await.unwrap();
    let mut reopened = cell.writer(DATABASE, 2).await;
    assert_eq!(reopened.head().meta.pin("nightly").map(|pin| pin.expires), Some(later));
    reopened.apply_transaction(&put(2, 2, "after")).await.unwrap();
}

#[tokio::test]
async fn a_repeat_of_a_hold_that_the_next_witness_has_passed_names_a_later_end() {
    use rtdb_history::history_pin::{PIN_EXPIRY, PinClass, PinTerms, earliest_until};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    cell.at(1_000_000);
    let first = writer.apply_transaction(&put(1, 1, "held")).await.unwrap();
    let after = first.basis.position();
    let until = Timestamp(first.system_time.0 + 1_000_000);
    writer.forks().pin_feed("feed", after, until, PinClass::Read, PinTerms::default()).await.unwrap();
    cell.at(until.0 + 1_000_000 + CLOCK_BOUND);
    let epoch = writer.authority().unwrap();
    writer.writes().append_control(epoch, Record::Beacon).await.unwrap();

    let repeated = writer.forks().pin_feed("feed", after, until, PinClass::Read, PinTerms::default()).await.unwrap_err();
    assert_eq!(repeated.code, PIN_EXPIRY);
    assert!(earliest_until(&repeated).unwrap() > until);
    writer.forks().pin_feed("feed", after, longest(first.system_time), PinClass::Read, PinTerms::default()).await.unwrap();
}

#[tokio::test]
async fn a_renewed_feed_hold_survives_floor_advancement_past_its_original_expiry() {
    use rtdb_log::restorable_floor::RestorableFloor;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    cell.at(1_000_000);
    let first = writer.apply_transaction(&put(1, 1, "held")).await.unwrap();
    let after = first.basis.position();
    let first_until = Timestamp(first.system_time.0 + 1_000_000);
    let renewed_until = Timestamp(first.system_time.0 + 3_000_000);
    let recorded = writer.forks().pin_feed("feed", after, first_until, rtdb_history::history_pin::PinClass::Read, rtdb_history::history_pin::PinTerms::default()).await.unwrap();
    cell.at(first_until.0 + 1_000_000 + CLOCK_BOUND);
    let writer_epoch = writer.authority().unwrap();
    writer.writes().append_control(writer_epoch, Record::Beacon).await.unwrap();
    assert!(writer.head().meta.witnessed_lo().unwrap() < first_until);
    assert_eq!(writer.forks().pin_feed("feed", after, renewed_until, rtdb_history::history_pin::PinClass::Read, rtdb_history::history_pin::PinTerms::default()).await.unwrap(), recorded);
    let renewed_head = writer.head().applied_version();
    let witnessed = writer.head().meta.witnessed_lo().unwrap();
    assert!(first_until <= witnessed && witnessed < renewed_until);
    assert!(renewed_head > recorded.basis.version());
    assert_eq!(writer.head().cut().basis, first.basis);

    for until in [first_until, renewed_until] {
        assert_eq!(writer.forks().pin_feed("feed", after, until, rtdb_history::history_pin::PinClass::Read, rtdb_history::history_pin::PinTerms::default()).await.unwrap(), recorded);
        assert_eq!(writer.head().applied_version(), renewed_head);
    }
    let beyond = Timestamp(longest(first.system_time).0 + 1);
    let refused = writer.forks().pin_feed("feed", after, beyond, rtdb_history::history_pin::PinClass::Read, rtdb_history::history_pin::PinTerms::default()).await.unwrap_err();
    assert_eq!(refused.code.name, rtdb_value::error::PIN_OUT_OF_WINDOW);
    assert_eq!(writer.head().applied_version(), renewed_head);
    assert_eq!(writer.head().meta.pin("feed").unwrap().expires, renewed_until);

    let log = cell.logs.observer(DATABASE);
    let before = RestorableFloor::from_head(&log.head().await.unwrap()).unwrap();
    writer.apply_transaction(&put(2, 2, "between expiries")).await.unwrap();
    let watched = writer.watch_restorable_floor();
    let epoch = writer.authority().unwrap();
    writer.flush_read().advance_history_floor(epoch).await.unwrap();
    let floor = RestorableFloor::from_head(&log.head().await.unwrap()).unwrap();
    assert!(floor.position > before.position);
    assert_eq!(floor.position, after);
    assert!(watched.has_changed().unwrap(), "the raise wakes a change feed's floor watch");
    assert_eq!(*watched.borrow(), floor.position);
    assert_eq!(writer.forks().pin_feed("feed", after, renewed_until, rtdb_history::history_pin::PinClass::Read, rtdb_history::history_pin::PinTerms::default()).await.unwrap(), recorded);
}

#[tokio::test]
async fn writer_handle_exposes_metadata_progress_callback_and_lifecycle_controls() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use logkeeper_contract::{Head, Heads as _, Next, Sealed};
    use crate::recovery::Won;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let handle = cell.storage.writer_database(DATABASE).await.unwrap();
    assert_eq!(handle.database_id(), DATABASE.into_bytes());
    assert!(!handle.write_features().is_empty());

    let notified = Arc::new(AtomicUsize::new(0));
    let hits = Arc::clone(&notified);
    handle.on_local_progress(move || {
        hits.fetch_add(1, Ordering::SeqCst);
    });

    let log = cell.logs.database_log(Arc::new(cell.logs.handle(1)), DATABASE);
    let current = log.head().await.unwrap();
    let Head::Sealed { .. } = current.value else { panic!("expected cold head"); };
    let Sealed::Hot { head, writer } = log.heads().seal(logkeeper_contract::SealEnvelope::new(&log.log_ref(), current.version, Next::Open { checkpoint: None, last_allowed: None })).await.unwrap() else {
        panic!("expected hot seal");
    };
    let root = cell.logs.image_of(DATABASE, &current).await;
    let won = Won { log: log.clone(), writer, version: head.version, root, tail: Vec::new() };
    handle.open_writer(won).await.unwrap();

    let receipt = handle.transact(put(1, 1, "through-handle")).await.unwrap();
    assert!(receipt.basis.position() > 0);
    assert!(notified.load(Ordering::SeqCst) > 0);
    let confirmed = handle.confirmed_head().await.unwrap();
    assert!(confirmed.cut().basis.position() >= receipt.basis.position());
    let _mirror = handle.exact_mirror();
}

/// `write` under the bounded key its own key is the nonce of.
fn until(mut write: GuardedWrite, horizon: i64) -> GuardedWrite {
    write.key = rtdb_domain::retry_identity::RetryIdentity::bounded(Timestamp(horizon), write.key.as_bytes()).unwrap();
    write
}

#[tokio::test]
async fn a_bounded_key_refuses_a_window_too_long_without_clamping_and_a_horizon_already_reached() {
    use rtdb_domain::errors::KEY_EXPIRED;
    use rtdb_domain::errors::KEY_WINDOW_TOO_LONG;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    cell.at(10_000_000);
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_secs(60)).await.unwrap();
    let head_before = writer.db_log.head().await.unwrap();

    let too_long = until(put(1, 1, "too-long"), 10_000_000 + 60_000_001);
    let err = writer.apply_transaction(&too_long).await.unwrap_err();
    assert_eq!(err.code, KEY_WINDOW_TOO_LONG);
    assert_eq!(writer.db_log.head().await.unwrap(), head_before);
    assert!(writer.writes().tx_status(&too_long.key).await.is_err());

    let expired = until(put(2, 2, "expired"), 10_000_000 - CLOCK_BOUND);
    let err = writer.apply_transaction(&expired).await.unwrap_err();
    assert_eq!(err.code, KEY_EXPIRED);
    assert_eq!(writer.db_log.head().await.unwrap(), head_before);
    assert!(writer.writes().tx_status(&expired.key).await.is_err());

    let valid = until(put(3, 3, "valid"), 10_000_000 + 30_000_000);
    assert_eq!(writer.apply_transaction(&valid).await.unwrap().key, valid.key);
}

#[tokio::test]
async fn a_bounded_key_replays_until_its_horizon_and_no_other_horizon_names_it() {
    use rtdb_tx::errors::IDEMPOTENCY_KEY;
    use rtdb_domain::errors::KEY_EXPIRED;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    cell.at(1_000_000);
    let mut writer = cell.writer(DATABASE, 1).await;

    let first = until(put(1, 1, "original"), 5_000_000);
    let decided = writer.apply_transaction(&first).await.unwrap();
    cell.at(3_000_000);
    let replayed = writer.apply_transaction(&first).await.unwrap();
    assert_eq!(replayed, Receipt { replayed: true, ..decided.clone() });

    let mut different = put(1, 1, "different-body");
    different.key = first.key.clone();
    let conflict = writer.apply_transaction(&different).await.unwrap_err();
    assert_eq!(conflict.code, IDEMPOTENCY_KEY);
    assert_eq!(conflict.context.get("receipt-position").and_then(|v| v.as_u64()), Some(decided.basis.position()));
    assert_eq!(
        conflict.context.get("receipt-system-time-micros").and_then(|v| v.as_i64()),
        Some(decided.system_time.0)
    );
    assert_eq!(conflict.context.get("receipt-outcome").and_then(|v| v.as_str()), Some("then"));
    assert_eq!(conflict.context.get("receipt-not-after-micros").and_then(|v| v.as_i64()), Some(5_000_000));

    let later = until(put(1, 4, "another identity"), 9_000_000);
    assert!(!writer.apply_transaction(&later).await.unwrap().replayed, "another horizon is another key");

    cell.at(6_000_000 + CLOCK_BOUND);
    writer.apply_transaction(&put(2, 2, "witnessed")).await.unwrap();
    writer.apply_transaction(&put(3, 3, "folds the witness")).await.unwrap();
    let snapshot = writer.seat.phase.writer().unwrap().pipeline.decision_snapshot().unwrap();
    let mut admission = rtdb_catalog::Admission::read(&writer.options.memory).unwrap();
    let reads = snapshot.receipt_reads(&first, None, &writer.buffers, &mut admission).await.unwrap();
    assert!(!reads.contains(&rtdb_tx::transact::TransactState::receipt_read_key(&first.key, None)));
    let expired = writer.durable_transactions().unwrap().retry_receipt(&reads, &first, None).err().unwrap();
    assert_eq!(expired.code, KEY_EXPIRED);
    let head = writer.db_log.head().await.unwrap();
    for retry in [&first, &different] {
        let refused = writer.apply_transaction(retry).await.unwrap_err();
        assert_eq!(refused.code, KEY_EXPIRED);
        assert!(refused.prior_use_unknown(), "an expired key says nothing about what it decided");
    }
    let status = writer.writes().tx_status(&first.key).await.unwrap_err();
    assert_eq!(status.code, KEY_EXPIRED);
    assert!(status.prior_use_unknown());
    assert_eq!(writer.db_log.head().await.unwrap(), head, "no refusal decided anything");
}

#[tokio::test]
async fn a_key_whose_receipt_compaction_dropped_stays_refused_through_reopen_fork_and_restore() {
    use rtdb_domain::errors::KEY_EXPIRED;

    async fn refused(writer: &mut WriterCore, retry: &GuardedWrite) {
        let head = writer.db_log.head().await.unwrap();
        let error = writer.apply_transaction(retry).await.unwrap_err();
        assert_eq!(error.code, KEY_EXPIRED);
        assert!(error.prior_use_unknown());
        assert_eq!(writer.db_log.head().await.unwrap(), head);
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    cell.at(1_000_000);
    let mut writer = cell.writer(DATABASE, 1).await;
    let first = until(put(1, 1, "original"), 2_000_000);
    writer.apply_transaction(&first).await.unwrap();
    let kept = writer.apply_transaction(&put(2, 2, "under a perpetual key")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let cut = writer.head().cut().system_time;

    cell.at(2_000_000 + CLOCK_BOUND);
    writer.apply_transaction(&put(3, 3, "witnessed")).await.unwrap();
    writer.apply_transaction(&put(4, 4, "folds the witness")).await.unwrap();
    for key in [10, 20, 30] {
        drain(&cell, DATABASE, &mut writer, key).await;
    }
    refused(&mut writer, &first).await;
    let replay = writer.apply_transaction(&put(2, 2, "under a perpetual key")).await.unwrap();
    assert_eq!(replay, Receipt { replayed: true, ..kept }, "compaction keeps a perpetual key's receipt");

    // The cut precedes the horizon, yet the child and the restored database keep the bound the root had witnessed.
    let mut child = capped_fork(&cell, &mut writer, cut).await;
    refused(&mut child, &first).await;
    drop(child);

    writer.forks().restore_to(cut).await.unwrap();
    refused(&mut writer, &first).await;
    drop(writer);
    let mut reopened = cell.writer(DATABASE, 1).await;
    refused(&mut reopened, &first).await;
}

#[tokio::test]
async fn a_closed_native_key_never_takes_its_original_even_after_the_closing_receipt_is_dropped() {
    use rtdb_tx::errors::IDEMPOTENCY_KEY;
    use rtdb_domain::errors::KEY_EXPIRED;
    use rtdb_tx_contract::transaction_api::settlement::Outcome;

    let closing = |original: &GuardedWrite| {
        let mut request = original.clone();
        request.window = Window { not_before: None, before: Some(Timestamp(0)) };
        request
    };
    let cell = Cell::new();
    cell.create(DATABASE).await;
    cell.at(1_000_000);
    let mut writer = cell.writer(DATABASE, 1).await;

    let landed = until(put(1, 1, "landed first"), 2_000_000);
    let decided = writer.apply_transaction(&landed).await.unwrap();
    assert_eq!(writer.apply_transaction(&closing(&landed)).await.unwrap_err().code, IDEMPOTENCY_KEY);
    assert_eq!(writer.apply_transaction(&landed).await.unwrap(), Receipt { replayed: true, ..decided });

    let delayed = until(put(2, 2, "still on its way"), 2_000_000);
    let closed = writer.apply_transaction(&closing(&delayed)).await.unwrap();
    assert!(matches!(&closed.outcome, Outcome::Refused { error } if error.code.name == "rtdb/window-expired"), "{closed:?}");
    assert_eq!(writer.apply_transaction(&delayed).await.unwrap_err().code, IDEMPOTENCY_KEY);

    writer.flush_writer().flush().await.unwrap();
    cell.at(2_000_000 + CLOCK_BOUND);
    writer.apply_transaction(&put(3, 3, "witnessed")).await.unwrap();
    writer.apply_transaction(&put(4, 4, "folds the witness")).await.unwrap();
    for key in [10, 20, 30] {
        drain(&cell, DATABASE, &mut writer, key).await;
    }
    drop(writer);
    let mut writer = cell.writer(DATABASE, 1).await;
    let head = writer.db_log.head().await.unwrap();
    assert_eq!(writer.apply_transaction(&delayed).await.unwrap_err().code, KEY_EXPIRED);
    assert_eq!(writer.db_log.head().await.unwrap(), head, "the original decided nothing");
}

#[tokio::test]
async fn timed_write_deadline_is_judged_at_ordering_in_one_record_without_terminal_slot() {
    use rtdb_tx_contract::transaction_api::settlement::Outcome;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    cell.at(1_000_000);
    let mut writer = cell.writer(DATABASE, 1).await;
    let head_before = writer.db_log.head().await.unwrap();

    let mut in_time = put(1, 1, "before-deadline");
    in_time.window = Window {
        not_before: None,
        before: Some(Timestamp(2_000_000)),
    };
    let committed = writer.apply_transaction(&in_time).await.unwrap();
    assert_eq!(committed.outcome, Outcome::Then);
    assert!(committed.system_time < Timestamp(2_000_000));
    assert_eq!(
        writer.db_log.head().await.unwrap().0,
        head_before.0 + 1,
        "a timed write commits in one log record with no terminal slot"
    );

    let head_mid = writer.db_log.head().await.unwrap();
    cell.at(3_000_000);
    let mut late = put(2, 2, "past-deadline");
    late.window = Window {
        not_before: None,
        before: Some(Timestamp(3_000_000)),
    };
    let refused = writer.apply_transaction(&late).await.unwrap();
    match &refused.outcome {
        Outcome::Refused { error } => assert_eq!(error.code.name, "rtdb/window-expired"),
        other => panic!("expected receipted window-expired refusal, got {other:?}"),
    }
    assert_eq!(
        writer.db_log.head().await.unwrap().0,
        head_mid.0 + 1,
        "a deadline refusal records one receipted entry with no terminal slot"
    );
    let replayed = writer.apply_transaction(&late).await.unwrap();
    assert_eq!(replayed, Receipt { replayed: true, ..refused });
}

#[tokio::test]
async fn a_seated_grant_cannot_precede_its_seed_rounds_not_durable_before() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let db = cell.writer(DATABASE, 1).await;
    cell.set_keeper_interval(1_000_000, 2_000_000);
    let seat = db.db_log.seat().unwrap();
    let segment = seat.segment();
    let spec = db.seat.phase.writer().unwrap();
    let (witnessed, seed) = logkeeper_effects::join2(spec.keeper_time.witness(), seat.log.segments().stamp(&segment)).await;
    let (witnessed, seed) = (witnessed.unwrap(), seed.unwrap());
    let seed_upper = Timestamp(seed.latest().unwrap());
    assert!(seed_upper > witnessed.upper(), "one keeper signs the seed ahead of what the witness allows");
    assert!(seed_upper > spec.pipeline.grant_predecessor_time().unwrap_or(Timestamp::MIN));

    let grant = spec.grant_witnessed(
        db.state().stream, &witnessed, Timestamp::MIN, rtdb_tx::time_window::TimeWindow::OPEN,
    ).unwrap();
    let position = db.state().stream.lsn(grant.version).unwrap();
    let time = grant.time.assigned().unwrap();
    assert_eq!(position, spec.next);
    assert_eq!(time, witnessed.upper());
    assert!(time.0 >= seed.not_durable_before(position, logkeeper_contract::Replication::Standard, 0).unwrap());
}

#[tokio::test]
async fn witnessed_write_grant_advances_only_after_position_validation() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    cell.at(1_000_000);
    let mut db = cell.writer(DATABASE, 1).await;
    let stream = db.state().stream;
    let spec = db.seat.phase.writer_mut().expect("installed writer");
    let witnessed = spec.keeper_time.witness().await.unwrap();
    let before_next = spec.next;
    let before_last = spec.sequencer.last();

    use rtdb_tx::time_window::{TimeWindow, WindowFit};
    let census_floor = Timestamp(witnessed.upper().0 + 1);
    let window = TimeWindow { before: Some(census_floor), ..TimeWindow::OPEN };
    let grant = spec.grant_witnessed(stream, &witnessed, census_floor, window).unwrap();
    assert_eq!(grant.time.assigned(), Ok(census_floor));
    assert_eq!(grant.fit, WindowFit::Late);
    assert_eq!(grant.version, stream.version(before_next).unwrap());
    assert_eq!(grant.frame().position, grant.version);

    assert!(spec.after_grant(stream, grant, Version(grant.version.0 + 1)).is_err());
    assert_eq!(spec.next, before_next);
    assert_eq!(spec.sequencer.last(), before_last);

    let next = spec.after_grant(stream, grant, grant.version).unwrap();
    spec.take_grant(grant, next);
    assert_eq!(spec.sequencer.last(), grant.version);
    assert_eq!(spec.next, Lsn(before_next.0 + 1));

    spec.sequencer.resume(grant.version);
    spec.next = before_next;
    let err = spec.grant_witnessed(stream, &witnessed, census_floor, window).unwrap_err();
    assert_eq!(err.code.name, "rtdb/transaction-order");
}

#[tokio::test]
async fn a_page_between_two_restores_takes_its_time_from_its_own_incarnation() {
    use std::collections::BTreeMap;
    use rtdb_fold_persisted::history::{DbHead, RestoreRecord};
    use rtdb_frame_evidence::certificate::{ClientState, ReadKind, Selection, SingleLogTimeWitness, verify_single_log_owner_cut};
    use rtdb_value::coord::{Cut, TimedCut};
    use rtdb_domain::{cell::CellRange};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let authority = writer.authority().unwrap();
    let mut commits = BTreeMap::new();
    let begin = writer.db_log.head().await.unwrap().0 + 1;
    assert!(begin <= 10);
    for at in begin..=40 {
        if matches!(at, 10 | 11 | 25 | 30 | 31) {
            let receipt = writer.apply_transaction(&put(at as u8, at as i64, "timed commit")).await.unwrap();
            assert_eq!(receipt.basis.position(), at);
            commits.insert(at, receipt.system_time);
        } else {
            writer.writes().append_control(authority, Record::Beacon).await.unwrap();
            assert_eq!(writer.db_log.head().await.unwrap(), Lsn(at));
        }
    }

    let cut = |position, system_time| TimedCut { basis: Cut::new(DATABASE.into_bytes(), position), system_time };
    let meta = DbHead::genesis(DATABASE.into_bytes()).advance(cut(19, commits[&10])).unwrap()
        .restored(RestoreRecord {
            position: 10, cap: commits[&10], marker_commit: Some(Timestamp(commits[&10].0 + 1)), at: 20, through: 19, root: [19; 32],
            kept: None, scope_change: None, previous_marker: None,
        }).unwrap().advance(cut(39, commits[&30])).unwrap()
        .restored(RestoreRecord {
            position: 30, cap: commits[&30], marker_commit: Some(Timestamp(commits[&30].0 + 1)), at: 40, through: 39, root: [39; 32],
            kept: None, scope_change: None, previous_marker: Some(20),
        }).unwrap().advance(cut(40, commits[&31])).unwrap();
    assert!(meta.undone_restore(11).is_some());
    assert!(meta.check_not_undone(21).is_ok());
    let head = writer.head().with_meta(Arc::new(meta));
    let source = cell.storage.archive_source(DATABASE).await.unwrap();
    let archive = cut_evidence::HomeArchive::new(writer.db_log.seat().unwrap().log.clone(), source);
    let selection = Selection { tables: vec![1], windows: vec![CellRange::ALL] };
    let verified = |page: &cut_evidence::CertifiedHomePage, after, incarnation| {
        let kind = ReadKind::OwnerPage { after, owner: 0, witness: page.witness.clone() };
        verify_single_log_owner_cut(
            &page.frame, DATABASE.into_bytes(), page.version.0, &selection, &kind,
            &mut ClientState { incarnation_lsn: rtdb_value::coord::Lsn(incarnation) }, Some(archive.log().verifier.as_ref()),
        ).unwrap().owner_page.unwrap().time
    };
    let untimed = archive.certify(&head, Version(40), Version(20), Version(21), &selection, Some(0), false).await.unwrap();
    assert_eq!(untimed.version, Version(21));
    assert!(untimed.witness.is_none());
    assert_eq!(untimed.owner.time, None);
    assert_eq!(verified(&untimed, 20, 20), None);

    let timed = archive.certify(&head, Version(40), Version(21), Version(26), &selection, Some(0), false).await.unwrap();
    assert_eq!(timed.version, Version(26));
    let Some(SingleLogTimeWitness::OwnerFrame(frame)) = &timed.witness else {
        panic!("a timed commit of the same incarnation certifies the page");
    };
    assert_eq!(frame.open().unwrap().version, 25);
    assert_eq!(timed.owner.time, Some(commits[&25]));
    assert_eq!(verified(&timed, 21, 20), Some(commits[&25]));
}

#[tokio::test]
async fn persist_census_snapshot_refuses_expiring_or_expired_upload_lease_without_mutating_claims() {
    use rtdb_reclaim_ledger::collection::CollectionRecords;
    use rtdb_unit_store::publication::claims::Claimant;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "census-row")).await.unwrap();
    let authority = writer.authority().unwrap();
    let census = writer.head().meta.census_fold().clone();
    let records = CollectionRecords::new(cell.store.as_ref());

    // An expired upload lease (`1`) and an expiring lease within `UPLOAD_COMMIT_MARGIN` must both refuse
    // without creating a `LogTail` claim and while keeping the leased `WriterEpoch` claim intact.
    let now = writer.keeper_time().await.unwrap();
    let margin = rtdb_log::WitnessedDeadline::after(now, super::flush::UPLOAD_COMMIT_MARGIN)
        .unwrap()
        .as_micros();
    let expiring = u64::try_from(margin).unwrap();
    for bad_expires in [1u64, expiring] {
        let error = writer
            .persist_census_snapshot_leased(authority, Lsn(99), &census, bad_expires)
            .await
            .err()
            .expect("upload lease without margin must fail closed");
        assert_eq!(error.code, crate::errors::ROOT_OVERTAKEN);
        assert!(
            records.log_tail_claims(DATABASE).await.unwrap().is_empty(),
            "refused census snapshot must not write any LogTail claim",
        );
        let claims = records.claims(DATABASE).await.unwrap();
        assert!(
            claims.values().flatten().any(|claim| matches!(
                claim.claimant,
                Claimant::WriterEpoch { epoch, expires, .. } if epoch == authority.epoch && expires == bad_expires
            )),
            "refused census snapshot must keep its leased WriterEpoch tag for orphan collection",
        );
    }

    // A fresh upload lease succeeds, hands custody to `LogTail`, and releases its `WriterEpoch` tag.
    let stored = writer.persist_census_snapshot(authority, Lsn(100), &census).await.unwrap();
    assert!(!stored.keys.is_empty());
    let tail_claims = records.log_tail_claims(DATABASE).await.unwrap();
    for key in &stored.keys {
        assert!(tail_claims.iter().any(|claim| {
            claim.object == *key
                && matches!(claim.claimant, Claimant::LogTail { position: 100, projected: rtdb_value::coord::Version(0) })
        }));
    }
    let remaining = records.claims(DATABASE).await.unwrap();
    for key in &stored.keys {
        assert!(
            !remaining.get(key).into_iter().flatten().any(|claim| matches!(claim.claimant, Claimant::WriterEpoch { .. })),
            "committed census handoff releases the temporary WriterEpoch tag",
        );
    }
}
