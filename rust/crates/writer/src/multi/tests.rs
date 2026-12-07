use rtdb_fold_persisted::meta::FoldMetaView;
use futures::TryStreamExt;
use rtdb_store::hold::{StoreVersionHoldReply, StoreVersionHoldRequest};
use rtdb_store::ObjectStore as _;
use rtdb_store::ObjectRead;
use std::{collections::BTreeSet, sync::atomic::Ordering};

use rtdb_unit_store::keyrings::UnitKeyrings;
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_tx::transact::{Cell as TxCell, Op, Receipt, Row, Transact, Window};
use rtdb_reclaim::erase::settlement::Erasure;
use {rtdb_value::{id::{EntityId, TableRef}, ordered::StructFields, value::Value}, rtdb_log::selection::At};
use sha2::{Digest, Sha256};

use super::*;
use rtdb_erasure::{Collected, Collector, DisposalProgress, Reclamation};
use rtdb_fold_persisted::placed_roots::ForkCut;
use crate::{log_cell::LogCell, test_support::{Cell, CHILD, DATABASE, OTHER, SIBLING, collect_all}};

rtdb_testkit::writer_case_helpers!();

const COPY: Uuid = Uuid::from_u128(0x723456789abcdef0123456789abcdef0);
#[tokio::test]
async fn a_batch_over_the_unpublished_budget_is_refused_with_no_log_record() {
    let cell = Cell::with_limits(Limits { unpublished_bytes: 1, l0_files_per_table: 64 });
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let before = writer.db_log.head().await.unwrap();

    let refused = writer.apply_transaction(&put(1, 1, "too big")).await.unwrap_err();
    assert_eq!(refused.code, "rtdb/overloaded-unpublished-bytes");
    assert_eq!(writer.db_log.head().await.unwrap(), before);
}

#[tokio::test]
async fn a_parking_database_refuses_new_batches_with_no_log_record() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let before = writer.db_log.head().await.unwrap();
    writer.seat.seating = super::seat::Seating::Parking(writer.seat.seating.held().unwrap());
    assert_eq!(writer.apply_transaction(&put(1, 1, "late")).await.unwrap_err().code, "rtdb/parking");
    assert_eq!(writer.db_log.head().await.unwrap(), before);
}

#[tokio::test]
async fn placed_untimed_row_writes_assign_time_from_keepers_and_the_predecessor() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    cell.at(1_000);
    writer.clock = Arc::new(|| Timestamp(900_000_000));
    let predecessor = writer.durable_transactions().cut();
    let time = writer.write_state.writer.as_ref().unwrap().keeper_time.bounded().await.unwrap();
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
async fn placed_row_write_waits_for_the_witnessed_not_before_bound() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    cell.at(1_000);
    writer.clock = Arc::new(|| Timestamp(900_000_000));
    let mut request = put(1, 1, "ready");
    request.window.not_before = Some(Timestamp(2_000));
    let before = writer.db_log.head().await.unwrap();

    let pending = writer.apply_transaction(&request).await.unwrap_err();
    assert_eq!(pending.code, "rtdb/window-pending");
    assert_eq!(writer.db_log.head().await.unwrap(), before);
    assert_eq!(writer.writes().tx_status(&request.key).await.unwrap_err().code, "rtdb/unknown-transaction");

    cell.at(2_000);
    let applied = writer.apply_transaction(&request).await.unwrap();
    assert!(matches!(&applied.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then));
    let retry = writer.apply_transaction(&request).await.unwrap();
    assert_eq!(retry, Receipt { replayed: true, ..applied });
}

#[tokio::test]
async fn placed_writer_advances_the_replayed_system_time_after_clock_regression() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut first = cell.writer(DATABASE, 1).await;
    cell.at(1_000);
    let prior = first.apply_transaction(&put(1, 1, "first")).await.unwrap();

    cell.at(500);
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
        tx_id: rtdb_value::position::TxId(1),
        system_time: Timestamp(10),
    };
    let staged = rtdb_fold_persisted::live::StagedWrite::new(key, head.live().latest_completed_tx(), Default::default())
        .unwrap();
    let live = head.live().apply(&staged).unwrap();
    let head = HeadState::from_parts(head.catalog.as_ref().clone(), Arc::clone(&head.meta), live, head.snapshot.lineage_keys().clone()).unwrap();

    assert!(head.live().last_writes().is_empty());
    assert!(writer.flush_cut.due(&head, key.system_time, super::flush::Trigger::Park));
    let upload = super::flush::CutUpload::new(
        2,
        head.live().freeze(key).unwrap(),
        Arc::new(head.with_staged_allocations().unwrap()),
        head.snapshot.stats_seed(),
        writer.flush_read().publications(),
        rtdb_budget::memory::MemoryBudget::new(1 << 20),
        Arc::clone(&writer.store),
        DATABASE,
    );
    let uploaded = upload.upload().await.unwrap();
    let [Record::Publish(record)] = uploaded.publications.as_slice() else {
        panic!("expected one batch-time publication");
    };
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
    assert!(writer.seat.witnessed.latest().is_some_and(|append| append.lo < 5_000));

    cell.logs.log().lock().unwrap().set_time(5_000);
    let signed = rtdb_log::signed_time::fresh(writer.seat.keepers.as_ref()).await.unwrap();
    assert_eq!((signed.lower, signed.upper), (Timestamp(5_000), Timestamp(5_000)));

    let reader = cell.reader(DATABASE).await;
    assert!(rtdb_log::signed_time::fresh(reader.seat.keepers.as_ref()).await.is_err(), "an unseated database has no keepers to ask");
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
    assert!(!writer.seat.seating.parking(), "admission reopens once parking returns");

    let mut woken = cell.writer(DATABASE, 2).await;
    assert!(woken.head().live().last_writes().is_empty());
    assert_eq!(woken.head().cut().basis, last.basis);
    woken.apply_transaction(&put(2, 2, "after wake")).await.unwrap();
    assert!(woken.flush_writer().flush().await.unwrap().is_some());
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
    assert!(first.flush_read().last_masking().await.is_err());
    let log = first.db_log.seat().unwrap().log.clone();
    let probe = rtdb_log::FreshProbe::new(log);
    let head = probe.quorum_head().await.unwrap();
    assert!(head.head >= after.basis.position() && head.head > fenced_at.0, "the successor's head, never {fenced_at:?}");
}

#[tokio::test]
async fn store_read_turn_selects_exact_and_as_of_bases_at_the_bounded_head() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let first = writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    writer.writes().witness_beacon().await.unwrap();
    let control = Basis::new(first.basis.database_id(), writer.state().head.0);
    let second = writer.apply_transaction(&put(2, 2, "second")).await.unwrap();

    assert_eq!(writer.store_retention().enter_local_store_read(At::Exactly(first.basis)).await.unwrap().basis(), first.basis);
    assert_eq!(writer.store_retention().enter_local_store_read(At::AsOf(first.system_time)).await.unwrap().basis(), first.basis);
    assert_eq!(writer.store_retention().enter_local_store_read(At::AtLeast(first.basis)).await.unwrap().basis(), second.basis);
    assert!(writer.store_retention().enter_local_store_read(At::Exactly(control)).await.is_err());
}

#[tokio::test]
async fn a_fork_child_writes_from_the_pinned_parent_root_and_the_parent_is_unaffected() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let forked = parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    assert_eq!(at, forked.basis.position(), "the pinned root covers the committed tip, the write");
    assert_eq!(parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap(), (at, root));
    assert_eq!(parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap(), (at, root), "a repeat returns the first pin");
    parent.apply_transaction(&put(2, 2, "parent only")).await.unwrap();

    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    assert_eq!(child.state().forked.map(|(parent, pin)| (parent, pin.at, pin.root)), Some((DATABASE, at, root)));
    assert_eq!(child.head().cut().basis.position(), at);
    child.apply_transaction(&put(3, 3, "child only")).await.unwrap();
    child.flush_writer().park().await.unwrap();

    let mut reopened = cell.writer(CHILD, 2).await;
    assert!(reopened.writes().tx_status(&[1; 16]).await.is_ok(), "the inherited row survives the child's own cut");
    assert!(reopened.writes().tx_status(&[3; 16]).await.is_ok(), "the child's row is in its own root");
    assert!(reopened.writes().tx_status(&[2; 16]).await.is_err(), "the parent's later row is not the child's");
    assert!(parent.writes().tx_status(&[3; 16]).await.is_err(), "the child's row is not the parent's");
    assert!(parent.writes().tx_status(&[2; 16]).await.is_ok());

    // The parent goes, and only the child's registered roots name the inherited pages.
    Collector::over(cell.passes.storage()).dispose(cell.end(DATABASE).await).await.unwrap();
    collect_all(&cell).await;
    cell.at(10 + 60_000_005);
    collect_all(&cell).await;
    let mut reader = cell.reader(CHILD).await;
    assert!(reader.writes().tx_status(&[1; 16]).await.is_ok(), "collection kept the parent pages the child names");
}

#[tokio::test]
async fn a_fork_child_starts_from_the_parents_history_floor_at_the_pin() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.set_history_window(Duration::from_micros(1)).await.unwrap();
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    let floor = parent.history_floor();
    assert!(floor > Timestamp::MIN, "the narrowed window put the parent's floor just below its root");
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();

    cell.child(DATABASE, at, root).await;
    assert_eq!(cell.writer(CHILD, 1).await.history_floor(), floor);
    assert_eq!(cell.reader(CHILD).await.history_floor(), floor, "a follower of the child opens at the same floor");
}

#[tokio::test]
async fn a_fork_child_born_with_a_narrower_window_than_its_parents_publishes_under_its_own() {
    let day = Duration::from_secs(86_400);
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.set_history_window(rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW).await.unwrap();
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    let floor = parent.history_floor();
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();

    cell.logs.bear_fork(CHILD, DATABASE, at, root, ForkCut::Head, day).await.unwrap();
    let mut child = cell.writer(CHILD, 1).await;
    assert_eq!(child.history_window(), day, "the fork root's window, not the parent's folded 35 days");
    assert_eq!(child.history_floor(), floor, "the child opens at the parent's floor at the pin");
    child.apply_transaction(&put(2, 2, "child only")).await.unwrap();
    child.flush_writer().flush().await.unwrap().expect("live rows are due");
    let through = child.state().root_publishes.clone().unwrap().1.root_publish.t_through;
    let micros = |window: Duration| i64::try_from(window.as_micros()).unwrap();
    assert_eq!(child.history_floor(), Timestamp(through.0 - micros(day)),
        "the child's first root trails by its birth window, with no window record of its own");
}

#[tokio::test]
async fn a_database_born_with_a_one_day_window_has_a_one_day_floor_from_its_first_cut() {
    let day = Duration::from_secs(86_400);
    let cell = Cell::new();
    cell.logs.create_windowed(DATABASE, day).await.unwrap();
    let mut writer = cell.writer(DATABASE, 1).await;
    assert_eq!(writer.history_window(), day, "the window is folded before the first record");
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let through = writer.state().root_publishes.clone().unwrap().1.root_publish.t_through;
    assert_eq!(writer.history_floor(), Timestamp(through.0 - i64::try_from(day.as_micros()).unwrap()),
        "the first cut's floor trails by the birth window, not the 7-day default");
    assert_eq!(cell.reader(DATABASE).await.history_floor(), writer.history_floor(), "a follower folds the same birth window");
}

#[tokio::test]
async fn a_birth_window_out_of_bounds_is_refused_and_nothing_is_created() {
    let cell = Cell::new();
    for window in [Duration::ZERO, rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW + Duration::from_micros(1)] {
        let refused = cell.logs.create_windowed(DATABASE, window).await.unwrap_err();
        assert_eq!(refused.code, "rtdb.multi/history-window");
        assert!(cell.logs.head(DATABASE).await.is_err(), "no head was created");
        assert!(rtdb_fold_persisted::placed_roots::newest_cold(cell.store.as_ref(), DATABASE).await.unwrap().is_none(), "no root object was written");
    }
}

#[tokio::test]
async fn a_fork_at_a_position_no_root_publishes_refuses_as_basis_retired() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "a")).await.unwrap();
    let (old, _) = parent.forks().retained_root(None).await.unwrap();
    assert_eq!(parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), old + 1).await.unwrap_err().code, "rtdb/basis-retired");
}

#[tokio::test]
async fn a_grandchild_keeps_its_disposed_ancestors_keyrings_while_its_root_reaches_their_files() {
    const GRANDCHILD: Uuid = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);
    let cell = Cell::new();
    let live = |cell: &Cell, rings: std::collections::BTreeSet<rtdb_budget::kernel::KeyringId>| {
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
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.apply_transaction(&put(2, 2, "child")).await.unwrap();
    let (child_at, child_root) = child.forks().retained_root(None).await.unwrap();
    child.forks().fork(rtdb_value::lineage::LineageDbId(GRANDCHILD), child_at).await.unwrap();
    cell.child_for(GRANDCHILD, CHILD, child_at, child_root).await;
    let mut grandchild = cell.writer(GRANDCHILD, 1).await;
    grandchild.apply_transaction(&put(3, 3, "grandchild")).await.unwrap();
    grandchild.forks().retained_root(None).await.unwrap();

    Collector::over(cell.passes.storage()).dispose(cell.end(DATABASE).await).await.unwrap();
    Collector::over(cell.passes.storage()).dispose(cell.end(CHILD).await).await.unwrap();
    for step in 0..3 {
        cell.at(10 + step * 60_000_005);
        collect_all(&cell).await;
    }
    assert!(live(&cell, parents.clone()).await > 0, "the grandchild's root keeps the parent's keyrings");
    let mut reader = cell.reader(GRANDCHILD).await;
    assert!(reader.writes().tx_status(&[1; 16]).await.is_ok(), "the grandchild still reads the files sealed under its ancestor's keyrings");

    Collector::over(cell.passes.storage()).dispose(cell.end(GRANDCHILD).await).await.unwrap();
    for step in 3..6 {
        cell.at(10 + step * 60_000_005);
        collect_all(&cell).await;
    }
    assert_eq!(live(&cell, parents).await, 0, "once no walked root reaches their objects, the ancestor's keyrings are retired");
}

#[tokio::test]
async fn a_disposed_parent_keeps_what_a_live_child_pins_until_the_child_goes_and_collection_runs() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, _) = parent.forks().retained_root(None).await.unwrap();
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    let pages = |cell: &Cell| {
        let store = cell.store.clone();
        async move { store.list(Some(&rtdb_store::key::ObjectKey::new("catalog").unwrap())).await.unwrap().len() }
    };
    let before = pages(&cell).await;
    assert!(before > 0);

    Collector::over(cell.passes.storage()).dispose(cell.end(DATABASE).await).await.unwrap();
    Collector::over(cell.passes.storage()).dispose(cell.end(DATABASE).await).await.unwrap();
    assert_eq!(pages(&cell).await, before, "the child's pinned root keeps the parent's pages");

    Collector::over(cell.passes.storage()).dispose(cell.end(CHILD).await).await.unwrap();
    collect_all(&cell).await;
    cell.at(10 + 60_000_005);
    collect_all(&cell).await;
    cell.at(10 + 120_000_010);
    collect_all(&cell).await;
    assert_eq!(pages(&cell).await, 0, "once the child goes, collection reclaims the parent's pages");
}

#[tokio::test]
async fn a_disposed_child_cannot_be_forked() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, _) = parent.forks().retained_root(None).await.unwrap();
    Collector::over(cell.passes.storage()).dispose(cell.end(CHILD).await).await.unwrap();
    assert_eq!(parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap_err().code, "rtdb/fork-child-disposed");
}

#[tokio::test]
async fn a_database_woken_on_a_cold_cache_with_an_empty_tail_reads_its_receipts_and_rows() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().park().await.unwrap();

    let mut woken = cell.writer(DATABASE, 2).await;
    assert!(woken.writes().tx_status(&[1; 16]).await.is_ok(), "the receipt is read from the parked root's files");
    assert_eq!(visible_docs(&woken).await, 1, "and so is the row");
}

#[tokio::test]
async fn a_fork_childs_read_of_one_table_loads_only_that_tables_files() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let notes = TableRef::new("public", "notes");
    let mut note = put(2, 2, "a note");
    let Op::Put { table: noted, .. } = &mut note.ops[0] else { unreachable!() };
    *noted = notes.clone();
    parent.apply_transaction(&put(1, 1, "a doc")).await.unwrap();
    parent.apply_transaction(&note).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();

    cell.child(DATABASE, at, root).await;
    let child = cell.writer(CHILD, 1).await;
    let resident = |child: &MultiDatabase| (child.head().catalog.is_resident(&table()), child.head().catalog.is_resident(&notes));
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
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    assert!(cell.store.list(Some(&rtdb_store::key::ObjectKey::new("forks").unwrap())).await.unwrap().is_empty(), "no fork marker is written");

    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    assert_eq!(child.state().forked.map(|(parent, pin)| (parent, pin.at, pin.root)), Some((DATABASE, at, root)));
    assert!(child.writes().tx_status(&[1; 16]).await.is_ok(), "the child reads the parent's row through the basis its birth root names");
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
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();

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
async fn a_fork_pin_is_registered_and_keeps_the_parent_root_before_the_child_publishes() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    let pin = parent.state().transactions.head().meta.fork_pin(CHILD.as_bytes());
    assert_eq!(pin.map(|pin| (pin.at, pin.root)), Some((at, root)));
    assert!(Reclamation::over(cell.passes.storage()).root_registered(DATABASE, at, root).await.unwrap());

    parent.erasure_work().reclaim_keys().await.unwrap();
    assert!(parent.state().transactions.head().meta.fork_pin(CHILD.as_bytes()).is_some(), "a child with no root of its own keeps its pin");
    collect_all(&cell).await;
    cell.at(10 + 60_000_005);
    collect_all(&cell).await;
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    assert!(child.writes().tx_status(&[1; 16]).await.is_ok(), "collection kept the pinned parent root");
}

#[tokio::test]
async fn a_released_pin_lets_the_parent_files_go_once_the_child_has_published() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.apply_transaction(&put(3, 3, "child only")).await.unwrap();
    child.flush_writer().park().await.unwrap();

    parent.erasure_work().reclaim_keys().await.unwrap();
    assert!(parent.state().transactions.head().meta.fork_pin(CHILD.as_bytes()).is_none(), "the child's own root releases the pin");
    let database_id: String = rtdb_fold_persisted::pages::database_id(DATABASE).0.iter().map(|byte| format!("{byte:02x}")).collect();
    let pages = |cell: &Cell| {
        let (store, prefix) = (cell.store.clone(), format!("catalog/{database_id}"));
        async move { store.list(Some(&rtdb_store::key::ObjectKey::new(prefix).unwrap())).await.unwrap().len() }
    };
    let before = pages(&cell).await;
    Collector::over(cell.passes.storage()).dispose(cell.end(DATABASE).await).await.unwrap();
    assert!(!Reclamation::over(cell.passes.storage()).root_registered(DATABASE, at, root).await.unwrap(), "no needed pin keeps the parent's roots registered");
    collect_all(&cell).await;
    assert!(pages(&cell).await < before, "the parent's own pages go in the next pass");
    let mut reader = cell.reader(CHILD).await;
    assert!(reader.writes().tx_status(&[1; 16]).await.is_ok(), "the pages the child's root reaches stay");
}

#[tokio::test]
async fn a_disposed_childs_pin_is_released() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, _) = parent.forks().retained_root(None).await.unwrap();
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    Collector::over(cell.passes.storage()).dispose(cell.end(CHILD).await).await.unwrap();
    parent.erasure_work().reclaim_keys().await.unwrap();
    assert!(parent.state().transactions.head().meta.fork_pin(CHILD.as_bytes()).is_none());
}

#[tokio::test]
async fn a_parent_disposed_right_after_a_fork_keeps_the_childs_basis_until_the_child_publishes() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    Collector::over(cell.passes.storage()).dispose(cell.end(DATABASE).await).await.unwrap();

    let pages = |cell: &Cell| {
        let store = cell.store.clone();
        async move { store.list(Some(&rtdb_store::key::ObjectKey::new("catalog").unwrap())).await.unwrap().len() }
    };
    for at_micros in [10, 10 + 60_000_005, 10 + 120_000_010] {
        cell.at(at_micros);
        collect_all(&cell).await;
    }
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    assert!(child.writes().tx_status(&[1; 16]).await.is_ok(), "the registered pin keeps the basis though the parent never published it");
    child.apply_transaction(&put(3, 3, "child only")).await.unwrap();
    child.flush_writer().park().await.unwrap();

    let before = pages(&cell).await;
    for at_micros in [10 + 120_000_011, 10 + 180_000_016, 10 + 240_000_021] {
        cell.at(at_micros);
        collect_all(&cell).await;
    }
    assert!(pages(&cell).await < before, "once the child publishes, the pin goes and the parent's own pages follow");
    let mut reader = cell.reader(CHILD).await;
    assert!(reader.writes().tx_status(&[1; 16]).await.is_ok(), "the child's own root keeps what it inherited");
}

#[tokio::test]
async fn collection_leaves_an_object_no_record_retires_and_no_upload_tagged() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let stray = rtdb_store::key::ObjectKey::new(format!("~objects/{}/0000", Uuid::new_v4().simple())).unwrap();
    cell.store.put(&stray, bytes::Bytes::from_static(b"stray")).await.unwrap();

    assert_eq!(collect_all(&cell).await.deleted, 0, "no pass lists the domain for candidates");
    assert!(cell.store.read_object(&stray, ObjectRead::Whole).await.is_ok());
}

#[tokio::test]
async fn an_unrooted_upload_survives_collection_until_its_writer_epoch_is_fenced() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "rooted")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let upload = rtdb_store::key::ObjectKey::new(format!("~objects/{}/0000", Uuid::from_u128(9).simple())).unwrap();
    writer.flush_read().publications().publication().store.put_unit(&rtdb_unit_store::unit_name::UnitName::new(upload.clone()).unwrap(), rtdb_columnar::page_layout::ObjectForm::Opaque, bytes::Bytes::from_static(b"a worker's output, not yet published")).await.unwrap();
    assert_eq!(rtdb_unit_store::upload_tags::of(cell.store.as_ref(), DATABASE).await.unwrap()[&upload][0].db_writer,
        rtdb_unit_store::upload_tags::TagWriter::Epoch(writer.authority().unwrap().epoch.0),
        "tagged before it was uploaded");

    collect_all(&cell).await;
    assert!(cell.store.read_object(&upload, ObjectRead::Fresh).await.is_ok(), "its writer epoch may still publish it");

    writer.flush_writer().park().await.unwrap();
    let _successor = cell.writer(DATABASE, 2).await;
    assert!(cell.store.read_object(&upload, ObjectRead::Fresh).await.is_err(),
        "the successor's registration ends the writer epoch, and that event collects what nothing names");
    assert!(!rtdb_unit_store::upload_tags::of(cell.store.as_ref(), DATABASE).await.unwrap().contains_key(&upload), "its tag went with it");
}

#[tokio::test]
async fn a_tag_goes_once_a_root_reaches_its_object() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let tagged_pages = rtdb_unit_store::upload_tags::of(cell.store.as_ref(), DATABASE).await.unwrap();
    assert!(tagged_pages.keys().any(|key| key.as_str().starts_with("catalog/")), "the flush tagged its pages");

    collect_all(&cell).await;
    let after = rtdb_unit_store::upload_tags::of(cell.store.as_ref(), DATABASE).await.unwrap();
    assert!(tagged_pages.keys().all(|key| !after.contains_key(key)), "the published root's record adds them, so reachability governs them");
}

#[tokio::test]
async fn an_erase_taints_the_files_before_it_and_their_compaction_clears_the_taint_under_a_new_keyring() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let worker = crate::domain::DomainJobs(&cell.storage);
    let cancellation = tokio_util::sync::CancellationToken::new();
    writer.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    writer.apply_transaction(&put(2, 2, "kept")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let rollup = cell.storage.compaction_requests(DATABASE, writer.flush_read().job_root().unwrap()).await.unwrap().remove(0);
    let built = worker.build(&rollup, &cancellation).await.unwrap().expect("the L0 roll-up is offered");
    let rollup_keyrings = output_keyrings(&built);
    assert_eq!(writer.flush_writer().accept_job(&rollup, JobReply::Built(built)).await.unwrap(), Some(rtdb_fold_persisted::table_catalog::Decision::Applied));

    let erased = writer.apply_transaction(&request(3, Op::Erase { table: table(), ids: vec![EntityId::Integer(1)], permit_digest: None })).await.unwrap().basis.position();
    writer.apply_transaction(&put(4, 4, "after")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let tainted = |writer: &MultiDatabase| {
        let catalog = Arc::clone(&writer.state().transactions.head().catalog);
        async move { catalog.tries(&table()).await.unwrap().tainted().filter(|tainted| *tainted).count() }
    };
    assert_eq!(tainted(&writer).await, 1, "the level-1 file admitted before the erase may hold its rows");
    let root = writer.flush_read().job_root().unwrap();
    // The new L0 file rolls up with the tainted level-1 file, so the roll-up is its rewrite; alone, it would be
    // rewritten at its own level (`table_jobs`).
    let rewrite = cell.storage.compaction_requests(DATABASE, root).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Compaction { .. }))
        .expect("the tainted file is offered for compaction");
    let built = worker.build(&rewrite, &cancellation).await.unwrap().expect("offered");
    assert_eq!(built.publication().absorbs_erase, Some(rtdb_value::coord::Version(erased)),
        "the rewrite applies the erase's mask and witnesses it");
    let keyrings = output_keyrings(&built);
    assert_eq!(keyrings.len(), 1, "the rewrite seals its outputs under its own publication's keyring");
    assert!(keyrings.is_disjoint(&rollup_keyrings), "no output of the rewrite is sealed under the tainted file's keyring");
    assert_eq!(writer.flush_writer().accept_job(&rewrite, JobReply::Built(built)).await.unwrap(), Some(rtdb_fold_persisted::table_catalog::Decision::Applied));
    assert_eq!(tainted(&writer).await, 0);
    assert!(writer.writes().tx_status(&[2; 16]).await.is_ok(), "the rows the erase spared still read");
}

/// The keyring each unit in `cell`'s store is sealed under, read from its header.
async fn unit_rings(cell: &Cell) -> std::collections::BTreeMap<String, rtdb_budget::kernel::KeyringId> {
    let raw: Arc<dyn rtdb_unit_store::ObjectStore> = cell.store.clone();
    let mut rings = std::collections::BTreeMap::new();
    for name in unit_names(cell).await {
        let key = rtdb_store::key::ObjectKey::new(name.clone()).unwrap();
        let sealed = raw.read_object(&key, ObjectRead::Whole).await.unwrap();
        rings.insert(name, rtdb_unit_store::unit::UnitHeader::parse(&key, &sealed).unwrap().seal.ring());
    }
    rings
}

/// The keyrings `record`'s output objects are sealed under.
fn output_keyrings(record: &rtdb_format::PublishRecord) -> std::collections::BTreeSet<Vec<u8>> {
    record.wire().outputs.iter().flat_map(|file| [&file.data, &file.metadata]).flatten()
        .filter_map(|object| object.sealed.as_ref()?.keyring.clone()).collect()
}

/// A key-home bucket that refuses every write while `failing` is set.
struct FailingBucket {
    inner: keyhome::MemoryKeyBucket,
    failing: Arc<std::sync::atomic::AtomicBool>,
}

impl keyhome::KeyBucket for FailingBucket {
    fn name(&self) -> &str { keyhome::KeyBucket::name(&self.inner) }

    fn versioning(&self) -> futures::future::BoxFuture<'_, keyhome::Result<keyhome::Versioning>> { self.inner.versioning() }

    fn get<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, keyhome::Result<Option<(bytes::Bytes, keyhome::Tag)>>> {
        self.inner.get(path)
    }

    fn put<'a>(
        &'a self, path: &'a str, bytes: bytes::Bytes, condition: Option<keyhome::Precondition>,
    ) -> futures::future::BoxFuture<'a, keyhome::Result<keyhome::Tag>> {
        if self.failing.load(Ordering::SeqCst) {
            return Box::pin(async { Err(keyhome::Error::Unavailable("the key home refuses writes".into())) });
        }
        self.inner.put(path, bytes, condition)
    }

    fn delete<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, keyhome::Result<()>> {
        if self.failing.load(Ordering::SeqCst) {
            return Box::pin(async { Err(keyhome::Error::Unavailable("the key home refuses writes".into())) });
        }
        self.inner.delete(path)
    }
}

/// Keyrings in memory whose key home refuses every write while the returned flag is set.
async fn failing_keyrings() -> (Arc<UnitKeyrings>, Arc<std::sync::atomic::AtomicBool>) {
    let failing = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let bucket = |name: &str| -> Arc<dyn keyhome::KeyBucket> {
        Arc::new(FailingBucket { inner: keyhome::MemoryKeyBucket::new(name), failing: Arc::clone(&failing) })
    };
    let home = keyhome::KeyHome::open("test", bucket("primary"), bucket("secondary")).await.unwrap();
    let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::random().unwrap()));
    let lineages = Arc::new(keyhome::LineageSecrets::new(Arc::new(home), kms));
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
    let newest = |writer: &MultiDatabase| writer.state().root_publishes.clone().map(|(_, newest)| newest.root_publish.root);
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

    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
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

    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let child = cell.writer(CHILD, 1).await;
    let other = cell.writer(OTHER, 1).await;
    for name in parents {
        let key = rtdb_store::key::ObjectKey::new(name.clone()).unwrap();
        assert!(child.buffers().object_store().read_object(&key, ObjectRead::Whole).await.is_ok(), "the fork child reads its parent's {name}");
        let refused = other.buffers().object_store().read_object(&key, ObjectRead::Whole).await.unwrap_err();
        assert_eq!(Anomaly::from(refused).code, "rtdb/foreign-keyring", "another fork family is refused {name}");
    }
}

#[tokio::test]
async fn a_unit_copied_to_another_name_does_not_open() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "bound to its name")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let raw: Arc<dyn rtdb_unit_store::ObjectStore> = cell.store.clone();
    let units = rtdb_unit_store::unit_store::UnitStore::new(Arc::clone(&raw), Arc::clone(&cell.keyrings));
    let name = unit_names(&cell).await.into_iter().find(|name| name.starts_with("~objects/")).expect("a data unit");
    let (original, copy) = (rtdb_store::key::ObjectKey::new(name).unwrap(),
        rtdb_store::key::ObjectKey::new(format!("~objects/{}/0000", Uuid::from_u128(11).simple())).unwrap());
    assert!(units.read_object(&original, ObjectRead::Whole).await.is_ok());
    cell.store.put(&copy, raw.read_object(&original, ObjectRead::Whole).await.unwrap()).await.unwrap();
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
    let stats = head.catalog.table_catalog().metadata(&table()).expect("the flush counted the table").clone();
    assert_eq!(stats.row_count, 3);
    assert!(!stats.hlls.is_empty(), "the flush sketched the table's columns");
    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.head().catalog.table_catalog().metadata(&table()), Some(&stats));
    assert_eq!(follower.head().image().unwrap().top_digest().unwrap(), head.image().unwrap().top_digest().unwrap());
}

#[tokio::test]
async fn an_erase_leaves_no_sketch_of_the_erased_table_holding_its_values() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put_subject(1, 0)).await.unwrap();
    writer.apply_transaction(&put(2, 2, "kept")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let sketches = |writer: &MultiDatabase| writer.head().catalog.table_catalog().metadata(&table()).map(|meta| meta.hlls.clone());
    assert!(sketches(&writer).is_some_and(|hlls| !hlls.is_empty()), "the flush sketched the subject's values");

    writer.apply_transaction(&put(3, 3, "before the erase")).await.unwrap();
    writer.apply_transaction(&request(4, Op::Erase { table: table(), ids: vec![EntityId::String(SUBJECT.into())], permit_digest: None })).await.unwrap();
    assert_eq!(sketches(&writer).map(|hlls| hlls.len()), Some(0), "the erase dropped every sketch of its table");
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    assert_eq!(sketches(&writer).map(|hlls| hlls.len()), Some(0), "a tail from before the erase adds no sketch");
    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.head().catalog.table_catalog().metadata(&table()).map(|meta| meta.hlls.len()), Some(0));

    writer.apply_transaction(&put(5, 5, "after the erase")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    assert!(sketches(&writer).is_some_and(|hlls| !hlls.is_empty()), "rows written after the erase are sketched again");
}


/// Runs every compaction `writer`'s root offers until no file its fork caps name remains, flushing a write first.
async fn materialize(cell: &Cell, db_id: Uuid, writer: &mut MultiDatabase, key: u8) {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let worker = crate::domain::DomainJobs(&cell.storage);
    let cancellation = tokio_util::sync::CancellationToken::new();
    writer.apply_transaction(&put(key, i64::from(key), "materialize")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    for _ in 0..16 {
        if !writer.forks().settle_fork_caps().await.unwrap() { return; }
        for request in cell.storage.compaction_requests(db_id, writer.flush_read().job_root().unwrap()).await.unwrap() {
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
async fn written_past(cell: &Cell) -> (MultiDatabase, Timestamp, rtdb_value::coord::TimedCut) {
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
    let restored = writer.forks().restore_to(c, None).await.unwrap();
    assert_eq!((restored.cap, restored.kept.clone()), (c, None));
    assert_eq!(writer.fork_history().last_restored(), Some(restored.clone()), "the fold keeps the restore, so a repeat at the same time is done");
    assert_eq!(visible_docs(&writer).await, 1, "the write after the restore's time reads as never written");
    assert!(writer.writes().tx_status(&[2; 16]).await.is_err());
    writer.apply_transaction(&put(3, 3, "after the restore")).await.unwrap();
    assert_eq!(visible_docs(&writer).await, 2, "writes go on above the restore");
    let refused = rtdb_fold_persisted::read::read(&writer.head(), None, undone).unwrap_err();
    assert_eq!(refused.code, rtdb_value::error::CUT_UNDONE, "after the restore an undone position refuses Undone and never returns the cap state");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 2, "a follower folds the restore alike");
}

#[tokio::test]
async fn an_erase_between_the_restore_time_and_the_restore_stays_applied() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, c, _) = written_past(&cell).await;
    writer.apply_transaction(&erase(4, 1)).await.unwrap();
    writer.forks().restore_to(c, None).await.unwrap();
    assert_eq!(visible_docs(&writer).await, 0, "the erase is never undone, and the row after the restore's time is hidden");
}

#[tokio::test]
async fn a_compaction_planned_right_after_a_restore_publishes() {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, c, _) = written_past(&cell).await;
    writer.forks().restore_to(c, None).await.unwrap();
    let root = writer.flush_read().job_root().unwrap();
    let record = writer.head().meta.restores().last().unwrap().at;
    assert_eq!(root.through, record, "the root published after the restore runs through its record");
    let worker = crate::domain::DomainJobs(&cell.storage);
    let cancellation = tokio_util::sync::CancellationToken::new();
    let requests = cell.storage.compaction_requests(DATABASE, root).await.unwrap();
    let request = requests.first().expect("the files the restore caps are offered for rewrite");
    let built = worker.build(request, &cancellation).await.unwrap().expect("a job planned on the new root builds");
    assert_eq!(writer.flush_writer().accept_job(request, JobReply::Built(built)).await.unwrap(), Some(rtdb_fold_persisted::table_catalog::Decision::Applied),
        "a job planned at the restore's record read the files under its cap");
    let table = |request: &rtdb_maintenance::jobs::JobRequest| match &request.job {
        rtdb_maintenance::jobs::JobKind::Compaction { table, .. } => table.clone(),
        other => panic!("only compactions are planned here, not {other:?}"),
    };
    let offered: BTreeSet<_> = requests.iter().skip(1).map(table).collect();
    let mut applied = BTreeSet::new();
    for _ in 0..32 {
        let root = writer.flush_read().job_root().unwrap();
        let Some(request) = cell.storage.compaction_requests(DATABASE, root).await.unwrap().into_iter().next() else { break };
        let built = worker.build(&request, &cancellation).await.unwrap().expect("a job planned at the newest root builds");
        assert_eq!(writer.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap(), Some(rtdb_fold_persisted::table_catalog::Decision::Applied));
        applied.insert(table(&request));
    }
    assert!(cell.storage.compaction_requests(DATABASE, writer.flush_read().job_root().unwrap()).await.unwrap().is_empty(),
        "re-planning at each newer root runs the compaction out");
    assert!(offered.is_subset(&applied), "each table the restore's root offered a job for after the first is offered again and compacted");
}

#[tokio::test]
async fn a_fork_of_the_root_a_restore_publishes_opens_at_the_restored_state() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, c, _) = written_past(&cell).await;
    writer.forks().restore_to(c, None).await.unwrap();
    let (at, root) = writer.forks().retained_root(None).await.unwrap();
    assert!(at > writer.head().cut().basis.position(), "the root runs through the restore record, above the last batch");
    writer.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let child = cell.writer(CHILD, 1).await;
    assert_eq!(visible_docs(&child).await, 1, "the child reads the restored state, the undone write hidden");
}

#[tokio::test]
async fn keep_undone_forks_the_head_before_the_restore() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, c, _) = written_past(&cell).await;
    let restored = writer.forks().restore_to(c, Some("before-restore".into())).await.unwrap();
    let kept = restored.kept.clone().expect("keep_undone names the fork that keeps the undone head");
    assert_eq!(kept.name, "before-restore", "the kept fork comes with the name it is bound to");
    assert_eq!(writer.fork_history().last_restored(), Some(restored.clone()), "the record carries the kept fork and its name");
    let kept = kept.child;
    let pin = writer.head().meta.fork_pin(kept.as_bytes()).expect("the restore record pins the undone head for the kept fork");
    assert_eq!((pin.at, pin.root), (restored.at, restored.root));
    cell.child_for(kept, DATABASE, pin.at, pin.root).await;
    let child = cell.writer(kept, 1).await;
    assert_eq!(visible_docs(&child).await, 2, "the kept fork reads the head the restore undid");
    assert_eq!(visible_docs(&writer).await, 1);
    assert_eq!(writer.head().meta.census_aggregate().ungrouped().live_keys, visible_docs(&writer).await);
}


#[tokio::test]
async fn a_never_written_fork_childs_compaction_publishes_and_runs_out() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let worker = crate::domain::DomainJobs(&cell.storage);
    let cancellation = tokio_util::sync::CancellationToken::new();
    parent.apply_transaction(&put(1, 1, "before the cut")).await.unwrap();
    parent.flush_writer().flush().await.unwrap().expect("live rows are due");
    let cut = parent.head().cut().system_time;
    parent.apply_transaction(&put(2, 2, "after the cut")).await.unwrap();

    let mut child = capped_fork(&cell, &mut parent, cut).await;
    child.forks().retained_root(None).await.unwrap();
    let mut decisions = Vec::new();
    for _ in 0..8 {
        let requests = cell.storage.compaction_requests(CHILD, child.flush_read().job_root().unwrap()).await.unwrap();
        if requests.is_empty() { break; }
        for request in requests {
            let Some(built) = worker.build(&request, &cancellation).await.unwrap() else { continue };
            let JobKind::Compaction { table, output } = &request.job else { continue };
            decisions.push((table.table.clone(), output.clone(), child.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap()));
        }
    }
    assert!(cell.storage.compaction_requests(CHILD, child.flush_read().job_root().unwrap()).await.unwrap().is_empty(),
        "the child's compaction runs out: {decisions:?}");
    assert!(decisions.iter().all(|(_, _, decision)| *decision == Some(rtdb_fold_persisted::table_catalog::Decision::Applied)), "{decisions:?}");
    assert!(!child.forks().settle_fork_caps().await.unwrap(), "no file the cap names remains");
    assert_eq!(visible_docs(&child).await, 1);
}

#[tokio::test]
async fn a_fork_childs_cap_rewrite_of_an_inherited_file_is_offered_once_and_then_stops() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let worker = crate::domain::DomainJobs(&cell.storage);
    let cancellation = tokio_util::sync::CancellationToken::new();
    parent.apply_transaction(&put(1, 1, "before the cut")).await.unwrap();
    parent.flush_writer().flush().await.unwrap().expect("live rows are due");
    for _ in 0..8 {
        parent.forks().retained_root(None).await.unwrap();
        let requests = cell.storage.compaction_requests(DATABASE, parent.flush_read().job_root().unwrap()).await.unwrap();
        if requests.is_empty() { break; }
        for request in requests {
            if let Some(built) = worker.build(&request, &cancellation).await.unwrap() {
                parent.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap();
            }
        }
    }
    let cut = parent.head().cut().system_time;
    let mut elsewhere = put(2, 2, "after the cut, in another table");
    let Op::Put { table: written, .. } = &mut elsewhere.ops[0] else { unreachable!() };
    *written = TableRef::new("public", "other");
    parent.apply_transaction(&elsewhere).await.unwrap();

    let mut child = capped_fork(&cell, &mut parent, cut).await;
    child.forks().retained_root(None).await.unwrap();
    let mut offered = Vec::new();
    for _ in 0..8 {
        child.forks().retained_root(None).await.unwrap();
        let requests = cell.storage.compaction_requests(CHILD, child.flush_read().job_root().unwrap()).await.unwrap();
        if requests.is_empty() { break; }
        for request in requests {
            let JobKind::Compaction { table, output } = &request.job else { continue };
            let Some(built) = worker.build(&request, &cancellation).await.unwrap() else { continue };
            assert_eq!(child.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap(), Some(rtdb_fold_persisted::table_catalog::Decision::Applied));
            offered.push((table.table.clone(), output.clone()));
        }
    }
    assert!(cell.storage.compaction_requests(CHILD, child.flush_read().job_root().unwrap()).await.unwrap().is_empty(), "{offered:?}");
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
    assert!(child.writes().tx_status(&[1; 16]).await.is_ok() && child.writes().tx_status(&[2; 16]).await.is_err());
    child.apply_transaction(&put(3, 3, "the child's own")).await.unwrap();
    assert_eq!(visible_docs(&child).await, 2, "the child writes at once");
    materialize(&cell, CHILD, &mut child, 10).await;

    assert_eq!(child.head().meta.fork_depth(), 0);
    assert_eq!(child.head().meta.fork_edge(), None);
    assert!(child.head().meta.fork_caps().is_empty(), "the cap is gone once every inherited file is rewritten");
    assert_eq!(visible_docs(&child).await, 3, "the same rows after compaction, with the one it wrote while materializing");
    assert!(child.writes().tx_status(&[1; 16]).await.is_ok(), "the write before the cut is the child's");
    assert!(child.writes().tx_status(&[2; 16]).await.is_err(), "the write after the cut is not");
    assert!(child.writes().tx_status(&[3; 16]).await.is_ok(), "the child's own write survives its compaction");
    assert!(child.writes().tx_status(&[10; 16]).await.is_ok(), "and so does the one after its fork");
    assert!(parent.writes().tx_status(&[2; 16]).await.is_ok(), "the parent keeps its own");
}

/// The latest expiry a pin at `time` may take.
fn longest(time: Timestamp) -> Timestamp {
    Timestamp(time.0 + i64::try_from(rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW.as_micros()).unwrap())
}

/// A database whose one-microsecond window has passed the first of three flushed writes, a second apart, with a pin
/// at the first's time taken before the window passed it.
async fn pinned_past_the_window(cell: &Cell) -> (MultiDatabase, Timestamp) {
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
    assert!(writer.history_floor() <= time, "the pin holds the floor at its time");
    assert!(writer.state().compaction_horizon() <= time, "and the horizon");
    assert_eq!(writer.head().meta.pin("nightly").map(|pin| pin.time), Some(time));
    assert_eq!(writer.forks().pin_time("nightly", Timestamp(time.0 + 1), longest(Timestamp(time.0 + 1))).await.unwrap_err().code, "rtdb/pin-conflict");

    writer.forks().release_pin("nightly").await.unwrap();
    writer.forks().release_pin("nightly").await.unwrap();
    let raised = RestorableFloor::from_head(&log.head().await.unwrap()).unwrap();
    assert!(raised.position > held.position);
    assert_eq!(writer.forks().pin_time("late", time, longest(time)).await.unwrap_err().code, "rtdb/basis-retired");
    writer.set_history_window(rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW).await.unwrap();
    assert_eq!(RestorableFloor::from_head(&log.head().await.unwrap()).unwrap(), raised);
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    cell.at(4_000_000);
    writer.apply_transaction(&put(4, 4, "after the release")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    assert!(writer.history_floor() > time, "released, the floor rises with the window");
    assert!(writer.state().compaction_horizon() > time, "and so does the horizon");
    assert_eq!(writer.forks().pin_time("late", time, longest(time)).await.unwrap_err().code, "rtdb/basis-retired", "a pin below the floor is refused");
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
    cell.time_witnesses.sign(&[(expires.0, expires.0 + 1_000)]);
    let fault = Arc::new(FaultLog::new(cell.logs.handle(1)));
    let log = cell.logs.database_log(Arc::clone(&fault), DATABASE);
    let before = log.head().await.unwrap();
    let roots = root_objects(&cell, DATABASE).await;
    let reclaim = Reclamation::over(cell.passes.storage());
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
    cell.time_witnesses.sign(&[(expires.0 - 1, expires.0 + 1_000)]);
    Reclamation::over(cell.passes.storage()).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    let held = root_objects(&cell, DATABASE).await;
    let committed = cell.committed(DATABASE).await;

    cell.at(expires.0 + 1_000_000);
    assert!(root_objects(&cell, DATABASE).await.len() == held.len(), "a node's clock past the expiry expires nothing");
    cell.time_witnesses.sign(&[(expires.0, expires.0 + 1_000)]);
    Reclamation::over(cell.passes.storage()).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();

    assert!(root_objects(&cell, DATABASE).await.len() < held.len(), "a witness past its expiry lets the pin's roots go");
    assert_eq!(cell.committed(DATABASE).await, committed, "nothing was written to the log");
}

#[tokio::test]
async fn a_collector_judging_pins_on_its_own_logs_witness_retires_an_expired_pins_roots_on_a_parked_database() {
    let cell = Cell::new();
    let (_, expires) = parked_with_a_pin(&cell).await;
    let log = cell.logs.database_log(Arc::new(cell.logs.handle(0)), DATABASE);
    let collector = cell.passes.storage().clone().with_collection_witnesses(Arc::new(rtdb_log::KeeperWitness::new(&log)));
    let held = root_objects(&cell, DATABASE).await;
    let committed = cell.committed(DATABASE).await;

    cell.logs.log().lock().unwrap().set_time(expires.0 - 1);
    Reclamation::over(&collector).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    assert_eq!(root_objects(&cell, DATABASE).await.len(), held.len(), "the keepers have not passed the expiry");

    cell.logs.log().lock().unwrap().set_time(expires.0);
    Reclamation::over(&collector).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    assert!(root_objects(&cell, DATABASE).await.len() < held.len(), "the log's witness past the expiry lets the pin's roots go");
    assert_eq!(cell.committed(DATABASE).await, committed, "nothing was written to the log");
}

#[tokio::test]
async fn a_read_of_an_expired_pins_collected_files_refuses_missing_object() {
    use rtdb_fold_persisted::table_catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_persisted::persisted::{CountRange, ReadKey};
    let cell = Cell::new();
    let (_, expires) = parked_with_a_pin(&cell).await;
    let pinned = root_objects(&cell, DATABASE).await;
    let (_, at, _) = pinned[0].clone();
    let oldest = rtdb_fold_persisted::placed_roots::object_at(cell.store.as_ref(), DATABASE, Lsn(at)).await.unwrap().decode().unwrap();
    // A head at the pinned root itself: a reader opened from it would fold the log up to the newest root.
    let scratch = cell.storage.reader_database(DATABASE).await.unwrap();
    let head = rtdb_tx::replay::Committed::from_cold(DATABASE, &scratch.catalogs, scratch.options.adapter_receipt_retention, &oldest).await.unwrap().transactions.head().clone();
    let files = catalog_files(&head.catalog).await;

    cell.time_witnesses.sign(&[(expires.0, expires.0 + 1_000)]);
    Reclamation::over(cell.passes.storage()).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    let mut gone = false;
    for file in &files {
        gone |= cell.store.read_object(file, ObjectRead::Whole).await.is_err();
    }
    assert!(gone, "collection took a file only the expired pin held");

    let key = ReadKey::Count { table: table(), range: CountRange::Present { columns: vec!["text".into()], valid_at: None } };
    let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 1 << 20, l0_files_per_table: u32::MAX }).unwrap().admit(0, 0).unwrap();
    let refused = rtdb_fold_persisted::persisted::prefetch(&head, &scratch.buffers, &std::collections::BTreeSet::from([key]), head.cut(), &mut admission).await
        .err().expect("a read of a collected file never answers");
    assert!(refused.is(rtdb_value::error::AnomalyKind::MissingObject), "it refuses as a missing object: {refused:?}");
}

#[tokio::test]
async fn a_pin_beyond_the_maximum_window_is_refused_and_one_within_it_holds() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let first = writer.apply_transaction(&put(1, 1, "pinned")).await.unwrap();
    let beyond = writer.forks().pin_time("nightly", first.system_time, Timestamp(longest(first.system_time).0 + 1)).await.unwrap_err();
    assert_eq!(beyond.code, rtdb_value::error::PIN_OUT_OF_WINDOW, "a pin is not taken past the maximum window");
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
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.flush_writer().park().await.unwrap();
    let before = cell.logs.observer(CHILD).observe_head().await.unwrap();

    parent.apply_transaction(&erase(3, 2)).await.unwrap();
    let log = cell.logs.observer(CHILD);
    let mut stale_reader = cell.storage.recorded_reader_at_head(log, before.head.clone()).await.unwrap();
    assert!(!stale_reader.confirm_recorded_masks(before.head.value.recorded().0).await.unwrap(),
        "an inherited erase cannot change census totals at the child's unadvanced head version");

    let mut child = cell.writer(CHILD, 1).await;
    assert!(child.apply_lineage_masks().await.unwrap());
    child.flush_writer().park().await.unwrap();
    let after = cell.logs.observer(CHILD).observe_head().await.unwrap();
    assert!(after.head.version > before.head.version, "applying the inherited erase mask advances the child head version");

    let reader = cell.reader(CHILD).await;
    assert_eq!(visible_docs(&reader).await, expected.ungrouped().live_keys);
    drop(reader);
    cell.store.disable_row_reads();

    let log = cell.logs.observer(CHILD);
    let observed = log.observe_head().await.unwrap();
    let mut reader = cell.storage.recorded_reader_at_head(log, observed.head.clone()).await.unwrap();
    assert_eq!(reader.recorded_census(observed.cut.time_micros.map(Timestamp)).await.unwrap(), expected);
    assert!(reader.confirm_recorded_masks(observed.head.value.recorded().0).await.unwrap());
}

#[tokio::test]
async fn a_parked_fork_census_recounts_an_inherited_custody_revocation_with_row_reads_disabled() {
    let group = [5; 16];
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await.with_row_custody().unwrap();
    parent.token_authority().custody_vault().create(group).await.unwrap();
    parent.apply_transaction(&request(5, Op::CreateCustodyGroup { group })).await.unwrap();
    parent.apply_transaction(&put(1, 1, "kept")).await.unwrap();
    let expected = parent.head().meta.census_aggregate().clone();

    let sealed = parent.token_authority().custody_vault().seal(group, [9; 32], b"protected").await.unwrap();
    let mut parent_protected = put(2, 2, "revoked inherited");
    let Op::Put { rows, .. } = &mut parent_protected.ops[0] else { unreachable!() };
    rows[0].custody_group = Some(group);
    rows[0].protected_columns = vec!["sealed".into()];
    rows[0].custody_payload = Some(rtdb_format::protected_row::CustodyPayload { binding: [9; 32], envelope: sealed.clone() });
    parent.apply_transaction(&parent_protected).await.unwrap();
    assert_eq!(parent.head().meta.census_aggregate().ungrouped().live_keys, 2);

    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await.with_row_custody().unwrap();
    let mut child_protected = put(3, 3, "child row in inherited group");
    let Op::Put { rows, .. } = &mut child_protected.ops[0] else { unreachable!() };
    rows[0].custody_group = Some(group);
    rows[0].protected_columns = vec!["sealed".into()];
    rows[0].custody_payload = Some(rtdb_format::protected_row::CustodyPayload { binding: [9; 32], envelope: sealed });
    child.apply_transaction(&child_protected).await.unwrap();
    assert_eq!(child.head().meta.census_aggregate().ungrouped().live_keys, 3);
    child.flush_writer().park().await.unwrap();
    let before = cell.logs.observer(CHILD).observe_head().await.unwrap();

    let inventory_sha256 = parent.head().meta.custody_inventory(group).unwrap().sha256;
    parent.apply_transaction(&request(6, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();
    assert_eq!(parent.head().meta.census_aggregate(), &expected);

    let log = cell.logs.observer(CHILD);
    let mut stale_reader = cell.storage.recorded_reader_at_head(log, before.head.clone()).await.unwrap();
    assert!(!stale_reader.confirm_recorded_masks(before.head.value.recorded().0).await.unwrap(),
        "an inherited custody revocation cannot change census totals at the child's unadvanced head version");

    let mut child = cell.writer(CHILD, 1).await.with_row_custody().unwrap();
    assert!(child.apply_lineage_masks().await.unwrap());
    child.flush_writer().park().await.unwrap();
    let after = cell.logs.observer(CHILD).observe_head().await.unwrap();
    assert!(after.head.version > before.head.version, "applying the inherited custody revocation advances the child head version");

    cell.past_lease();
    let reader = cell.reader(CHILD).await;
    assert_eq!(visible_docs(&reader).await, expected.ungrouped().live_keys);
    drop(reader);
    cell.store.disable_row_reads();

    let log = cell.logs.observer(CHILD);
    let observed = log.observe_head().await.unwrap();
    let mut reader = cell.storage.recorded_reader_at_head(log, observed.head.clone()).await.unwrap();
    assert_eq!(reader.recorded_census(observed.cut.time_micros.map(Timestamp)).await.unwrap(), expected);
    assert!(reader.confirm_recorded_masks(observed.head.value.recorded().0).await.unwrap());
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
    writer.apply_transaction(&erase(3, 1)).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let child = capped_fork(&cell, &mut writer, time).await;
    assert_eq!(visible_docs(&child).await, 1, "before the rewrite, the erase is absent at the pin's time");
    drain(&cell, DATABASE, &mut writer, 10).await;
    let later = capped_fork_as(&cell, &mut writer, time, Uuid::from_u128(0xc2)).await;
    assert_eq!(visible_docs(&later).await, 1, "after the rewrite too");
    let catalog = Arc::clone(&writer.state().transactions.head().catalog);
    assert_eq!(catalog.tries(&table()).await.unwrap().tainted().filter(|tainted| *tainted).count(), 0,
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
    let floor = parent.state().store_purge_floor.max(parent.head().meta.store_history_floor());
    assert!(floor == 0 || range.from > Timestamp::MIN, "a store floor bounds the range from below");
    let cut = range.from.max(first.system_time);
    assert!(parent.forks().fork_point(Timestamp(range.from.0.saturating_sub(1))).await.is_err() || range.from == Timestamp::MIN,
        "a time below the range is refused");

    let mut child = capped_fork(&cell, &mut parent, cut).await;
    assert!(child.store_retention().enter_local_store_read(At::AsOf(cut)).await.is_ok(), "the child serves store reads at its restore point");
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
    child.forks().fork(rtdb_value::lineage::LineageDbId(GRANDCHILD), at).await.unwrap();
    cell.child_for(GRANDCHILD, CHILD, at, root).await;
    let mut grandchild = cell.writer(GRANDCHILD, 1).await;
    assert_eq!(visible_docs(&grandchild).await, 1);
    assert!(grandchild.writes().tx_status(&[1; 16]).await.is_ok() && grandchild.writes().tx_status(&[2; 16]).await.is_err());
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

    let point = child.forks().fork_point(child_cut).await.unwrap();
    child.forks().fork(rtdb_value::lineage::LineageDbId(GRANDCHILD), point.at).await.unwrap();
    cell.capped_child(GRANDCHILD, CHILD, point.at, point.root, child_cut).await;
    let mut grandchild = cell.writer(GRANDCHILD, 1).await;
    assert_eq!(visible_docs(&grandchild).await, 2);
    for (key, kept) in [(1, true), (2, false), (3, true), (4, false)] {
        assert_eq!(grandchild.writes().tx_status(&[key; 16]).await.is_ok(), kept, "write {key}");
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
    parent.apply_transaction(&put(2, 2, "between the cut and its publish")).await.unwrap();
    let uploaded = upload.upload().await.unwrap();
    parent.flush_writer().finish_cut(writer_epoch, uploaded).await.unwrap().expect("the cut publishes");
    let (_, at, root) = parent.fork_history().newest_retained_publish(None).unwrap();
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut at_cut = cell.writer(CHILD, 1).await;
    assert_eq!(visible_docs(&at_cut).await, 1, "the child born on the cut's root reads only the row under it");
    assert!(at_cut.writes().tx_status(&[2; 16]).await.is_err(), "the write between the cut and its publish is not the child's");

    cell.at(30);
    parent.apply_transaction(&put(3, 3, "above the later cap")).await.unwrap();
    let mut above = capped_fork_as(&cell, &mut parent, Timestamp(20), SIBLING).await;
    assert_eq!(visible_docs(&above).await, 2, "a fork capped above the write reads it");
    assert!(above.writes().tx_status(&[2; 16]).await.is_ok() && above.writes().tx_status(&[3; 16]).await.is_err());
}

#[tokio::test]
async fn a_capped_fork_keeps_an_inherited_file_straddling_its_cap_and_reads_only_its_rows_at_or_below_the_cap() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "under the cap")).await.unwrap();
    cell.at(20);
    parent.apply_transaction(&put(2, 2, "at the cap")).await.unwrap();
    cell.at(30);
    parent.apply_transaction(&put(3, 3, "above the cap")).await.unwrap();

    let child = capped_fork(&cell, &mut parent, Timestamp(20)).await;
    let head = child.head().make_resident(&[table()]).await.unwrap();
    let files = head.snapshot.trie_entries(&table()).into_iter().map(|trie| trie.fork_cap).collect::<Vec<_>>();
    assert_eq!(files, [Some(Timestamp(20))], "the one file holding all three rows is kept under the cap");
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

    let point = child.forks().fork_point(child_cut).await.unwrap();
    child.forks().fork(rtdb_value::lineage::LineageDbId(GRANDCHILD), point.at).await.unwrap();
    cell.capped_child(GRANDCHILD, CHILD, point.at, point.root, child_cut).await;
    let mut grandchild = cell.writer(GRANDCHILD, 1).await;
    assert_eq!(grandchild.head().meta.fork_caps().len(), 2);
    materialize(&cell, GRANDCHILD, &mut grandchild, 20).await;
    for (key, kept) in [(1, true), (2, false), (3, true), (4, false)] {
        assert_eq!(grandchild.writes().tx_status(&[key; 16]).await.is_ok(), kept, "write {key}");
    }
}

/// A durable stub of the control plane's due items: the last set armed for each database, which outlives any writer.
#[derive(Default)]
struct DueItems {
    armed: std::sync::Mutex<std::collections::BTreeMap<Uuid, rtdb_store::directory::obligations::ObligationSet>>,
    failing: std::sync::atomic::AtomicBool,
}

impl rtdb_store::directory::obligations::ObligationSink for DueItems {
    fn arm(&self, database: Uuid, set: &rtdb_store::directory::obligations::ObligationSet) -> futures::future::BoxFuture<'_, Result<()>> {
        let armed = if self.failing.load(Ordering::SeqCst) {
            Err(Anomaly::new(AnomalyCategory::Unavailable, "test/due-items", "The due items are unavailable"))
        } else {
            self.armed.lock().unwrap().insert(database, set.clone());
            Ok(())
        };
        Box::pin(async move { armed })
    }
}

impl DueItems {
    fn set(&self, database: Uuid) -> Option<rtdb_store::directory::obligations::ObligationSet> {
        self.armed.lock().unwrap().get(&database).cloned()
    }

    fn armed(&self, database: Uuid) -> Vec<rtdb_store::directory::obligations::Obligation> {
        self.set(database).map(|set| set.obligations).unwrap_or_default()
    }

    fn due(&self, database: Uuid, reason: rtdb_store::directory::obligations::ObligationReason) -> Option<rtdb_log::Due> {
        self.armed(database).into_iter().find(|obligation| obligation.reason == reason).map(|obligation| obligation.due)
    }
}

#[tokio::test]
async fn an_erase_is_acknowledged_only_after_the_control_plane_holds_its_erase_job() {
    use rtdb_store::directory::obligations::ObligationReason;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let due = Arc::new(DueItems::default());
    writer.options.obligation_sink = Some(due.clone());
    writer.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    writer.apply_transaction(&erase(2, 1)).await.unwrap();
    assert!(due.due(DATABASE, ObligationReason::Erase).is_some(), "the erase's reply waits for its armed job");
    assert_eq!(due.set(DATABASE), Some(writer.erasure().obligations().await.unwrap()), "the sink holds the full set, not a delta");
}

#[tokio::test]
async fn recovered_erase_acknowledgement_carries_the_advanced_masking_mark() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "erase first")).await.unwrap();
    writer.apply_transaction(&erase(2, 1)).await.unwrap();
    let visible = writer.apply_transaction(&put(3, 2, "erase on recovery")).await.unwrap();
    let cut = rtdb_value::coord::TimedCut { basis: visible.basis, system_time: visible.system_time };
    assert_eq!(visible_docs_at(&writer, cut).await, 1);
    let marks = cell.storage.masking_marks().unwrap();
    let before = marks.read(DATABASE).await.unwrap().erase.unwrap();

    cell.marks.failing.store(true, Ordering::SeqCst);
    assert!(writer.apply_transaction(&erase(4, 2)).await.is_err());
    let pending = writer.state().transactions.pending_erasure().unwrap().position();
    let [entries, ..] = rtdb_fold_persisted::ledger::erase_ledger::prefixes(cell.storage.domain_name(), DATABASE);
    let key = rtdb_store::key::ObjectKey::new(format!("{entries}/{pending:016x}")).unwrap();
    let seal = cell.storage.units().seal_of(&key).await.unwrap();
    let published = cell.keyrings.recorded_objects(seal.ring()).await.unwrap().unwrap();
    assert!(published.iter().any(|name| name == key.as_str()));
    assert_eq!(marks.read(DATABASE).await.unwrap().erase, Some(before));
    drop(writer);

    cell.marks.failing.store(false, Ordering::SeqCst);
    let successor = cell.writer(DATABASE, 2).await;
    assert_eq!(marks.read(DATABASE).await.unwrap().erase, Some(pending));
    assert!(successor.state().records.contains(&Record::EraseRecorded {
        at: rtdb_value::coord::Version(pending), ledger_at: pending, masked_through: pending,
    }));
    let history = cell.storage.placed_reclaim(DATABASE).unwrap().history().await.unwrap().unwrap();
    assert!(history.authorizes_ledger_entry(pending));
    assert_eq!(visible_docs_at(&cell.reader(DATABASE).await, cut).await, 0);
}

#[tokio::test]
async fn a_failed_custody_key_destroy_arms_a_revoke_due_item_now() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let due = Arc::new(DueItems::default());
    writer.options.obligation_sink = Some(due.clone());
    writer.erasure().arm_revocation().await;
    assert!(due.due(DATABASE, rtdb_store::directory::obligations::ObligationReason::Revoke).is_some(), "the retry is armed as a due item");
}

#[tokio::test]
async fn an_erase_whose_obligations_fail_to_arm_is_still_acknowledged_and_the_next_reclaim_pass_arms_them() {
    use rtdb_store::directory::obligations::ObligationReason;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let due = Arc::new(DueItems::default());
    due.failing.store(true, Ordering::SeqCst);
    writer.options.obligation_sink = Some(due.clone());
    writer.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    let receipt = writer.apply_transaction(&erase(2, 1)).await.expect("the committed erase is acknowledged");
    assert!(matches!(receipt.erasure, Some(Erasure::Armed { .. })), "the erase committed: {:?}", receipt.erasure);
    assert!(due.armed(DATABASE).is_empty());

    due.failing.store(false, Ordering::SeqCst);
    writer.erasure_work().reclaim_keys().await.unwrap();
    assert!(due.due(DATABASE, ObligationReason::Erase).is_some(), "the next reclaim pass arms what the erase owes");
    assert_eq!(due.set(DATABASE), Some(writer.erasure().obligations().await.unwrap()));
}

#[tokio::test]
async fn a_later_fold_of_the_obligations_has_a_through_no_lower_than_an_earlier_one_across_a_takeover() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let due = Arc::new(DueItems::default());
    writer.options.obligation_sink = Some(due.clone());
    writer.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    let before = writer.erasure().obligations().await.unwrap();
    writer.apply_transaction(&erase(2, 1)).await.unwrap();
    let armed = due.set(DATABASE).expect("the erase armed its set");
    assert!(armed.through > before.through, "the erase's set is folded at a later head");
    drop(writer);

    let folded = cell.reader(DATABASE).await.erasure().obligations().await.unwrap();
    assert!(folded.through >= armed.through, "storage folds at the head the writer left");
    let mut successor = cell.writer(DATABASE, 2).await;
    successor.options.obligation_sink = Some(due.clone());
    let taken = successor.erasure().obligations().await.unwrap();
    assert!(taken.through >= folded.through, "the successor's folds order after its predecessor's");
    successor.apply_transaction(&put(3, 3, "after the takeover")).await.unwrap();
    assert!(successor.erasure().obligations().await.unwrap().through > taken.through);
    successor.erasure_work().reclaim_keys().await.unwrap();
    assert!(due.set(DATABASE).expect("the reclaim pass armed").through >= taken.through);
}

#[tokio::test]
async fn a_park_right_after_an_erase_hands_over_its_erase_job() {
    use rtdb_store::directory::obligations::ObligationReason;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    writer.apply_transaction(&erase(2, 1)).await.unwrap();
    let parked = writer.flush_writer().park().await.unwrap();
    assert!(owed(&parked.obligations.obligations, ObligationReason::Erase).is_some());
}

#[tokio::test]
async fn a_follower_opened_from_the_root_cut_after_a_definition_folds_it_once() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let declared = writer.apply_transaction(&ttl(2, 1_000_000)).await.unwrap();
    assert!(matches!(declared.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then), "{declared:?}");
    assert!(!writer.head().live().last_writes().is_empty(), "the definition writes its receipt and catalog rows");
    let (at, _) = writer.forks().retained_root(None).await.unwrap();
    let (_, newest) = writer.state().root_publishes.clone().unwrap();
    assert_eq!(newest.root_publish.through.0, at);
    assert!(newest.root_publish.through.0 >= declared.basis.position(), "the newest root covers the definition");

    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.head().cut(), writer.head().cut());
    assert_eq!(follower.head().image().unwrap().fold_digest().unwrap(), writer.head().image().unwrap().fold_digest().unwrap(),
        "the follower folds the definition once, from the root alone");
    let ttl_at = |database: &MultiDatabase| database.head().meta
        .definition_at(&table(), database.head().cut().system_time).and_then(|definition| definition.ttl_micros);
    assert_eq!(ttl_at(&follower), Some(1_000_000));

    writer.apply_transaction(&put(3, 3, "after")).await.unwrap();
    let mut follower = cell.reader(DATABASE).await;
    assert!(follower.writes().tx_status(&[3; 16]).await.is_ok(), "the log after the root replays onto it");
    assert_eq!(follower.head().image().unwrap().fold_digest().unwrap(), writer.head().image().unwrap().fold_digest().unwrap());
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
    assert!(follower.writes().tx_status(&[3; 16]).await.is_ok(), "the write is in the root's files");
    assert_eq!(follower.head().image().unwrap().fold_digest().unwrap(), writer.head().image().unwrap().fold_digest().unwrap());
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
        writer.writes().witness_beacon().await.unwrap();
        writer.flush_writer().publish_root(writer_epoch, super::flush::RootCut::Head).await.unwrap();
        roots.push(writer.state().root_publishes.clone().unwrap().1.root_publish);
    }
    assert_eq!(roots[0].root, roots[1].root, "a beacon leaves the image unchanged");
    assert!(roots[0].through < roots[1].through);

    follower.refresh().await.unwrap();
    let newest = follower.state().root_publishes.clone().unwrap().1.root_publish;
    assert_eq!((newest.through, newest.root), (roots[1].through, roots[1].root), "the follower folds both as new roots");
    assert_eq!(follower.head().image().unwrap().fold_digest().unwrap(), writer.head().image().unwrap().fold_digest().unwrap());
    let mut reopened = cell.reader(DATABASE).await;
    assert!(reopened.writes().tx_status(&[1; 16]).await.is_ok(), "a database opens from the later root");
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
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();

    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    let head = child.head();
    assert_eq!(head.meta.definition_at(&table(), head.cut().system_time).and_then(|definition| definition.ttl_micros),
        Some(1_000_000));
    assert!(child.writes().tx_status(&[1; 16]).await.is_ok());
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
        rtdb_fold_core::digest::chain_seed(rtdb_fold_persisted::pages::database_id(DATABASE)),
        |chain, (_, bytes)| rtdb_fold_core::digest::chain_link(chain, rtdb_log::segment_log::commitment::frame_evidence(bytes).unwrap().0),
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
    assert!(writer.writes().tx_status(&[2; 16]).await.is_ok(), "the write after the cut stays live");
    writer.apply_transaction(&put(4, 4, "after")).await.unwrap();

    let mut follower = cell.reader(DATABASE).await;
    for key in [1u8, 2, 4] {
        assert!(follower.writes().tx_status(&[key; 16]).await.is_ok(), "the follower has write {key}");
    }
    let head = follower.head();
    assert_eq!(head.meta.definition_at(&table(), head.cut().system_time).and_then(|definition| definition.ttl_micros),
        Some(1_000_000), "the definition after the cut folds once, from the log");
    assert_eq!(head.image().unwrap().fold_digest().unwrap(), writer.head().image().unwrap().fold_digest().unwrap());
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
    writer.writes().append_group(writer_epoch, uploaded.publications).await.unwrap();
    drop(writer);

    let mut successor = cell.writer(DATABASE, 2).await;
    assert!(successor.state().cut.is_some(), "the successor replays the unpublished cut");
    successor.flush_writer().flush().await.unwrap().expect("the successor publishes the cut it resumed");
    assert!(successor.state().cut.is_none());
    let mut follower = cell.reader(DATABASE).await;
    assert!(follower.writes().tx_status(&[1; 16]).await.is_ok(), "the published row is in the root's files");
    assert!(follower.writes().tx_status(&[2; 16]).await.is_ok(), "the later row replays from the log");
}

#[tokio::test]
async fn a_derived_publication_waits_for_the_cut_in_progress_and_lands_after_its_publish() {
    use rtdb_maintenance::jobs::JobBuilder;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let request = cell.storage.compaction_requests(DATABASE, writer.flush_read().job_root().unwrap()).await.unwrap().remove(0);
    let record = crate::domain::DomainJobs(&cell.storage).build(&request, &tokio_util::sync::CancellationToken::new())
        .await.unwrap().expect("the root offers the roll-up");

    writer.apply_transaction(&put(2, 2, "cut")).await.unwrap();
    let writer_epoch = writer.authority().unwrap();
    let upload = writer.flush_writer().begin_cut(writer_epoch, flush::Trigger::Park).await.unwrap().expect("live rows are due");
    use rtdb_fold_persisted::table_catalog::PublicationRequest;
    assert_eq!(writer.flush_writer().publish_derived(PublicationRequest::new(record.clone(), request.ledger.clone())).await.unwrap_err().code, "rtdb/cut-in-progress");
    let uploaded = upload.upload().await.unwrap();
    writer.flush_writer().finish_cut(writer_epoch, uploaded).await.unwrap().expect("the cut is published");
    assert_eq!(writer.flush_writer().publish_derived(PublicationRequest::new(record, request.ledger.clone())).await.unwrap(), rtdb_fold_persisted::table_catalog::Decision::Applied);

    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.head().image().unwrap().fold_digest().unwrap(), writer.head().image().unwrap().fold_digest().unwrap());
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
                assert_eq!(error.code, "rtdb/overloaded-unpublished-bytes");
                break;
            }
        }
        assert!(key < 200, "admission refuses before U is exceeded");
    }
    let writer_epoch = writer.authority().unwrap();
    let _stalled = writer.flush_writer().begin_cut(writer_epoch, flush::Trigger::Park).await.unwrap().expect("live rows are due");
    assert_eq!(writer.apply_transaction(&put(key, i64::from(key), &text)).await.unwrap_err().code,
        "rtdb/overloaded-unpublished-bytes", "the frozen rows still count against U while their upload is stalled");
    assert!(writer.write_state.unpublished.unpublished() <= 256 << 10);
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
    assert!(!pipeline.scan_store_closure().await.unwrap());
    assert_eq!(applied.load(std::sync::atomic::Ordering::Relaxed), 0);

    let receipt = pipeline.transact(put(1, 1, "first write")).await.unwrap();
    assert_eq!(pipeline.confirmed_head().await.unwrap().cut().basis, receipt.basis);
    assert!(applied.load(std::sync::atomic::Ordering::Relaxed) > 0);
    pipeline.shutdown().await.unwrap();
    assert_eq!(pipeline.status().role, Role::Follower);
    assert_eq!(pipeline.tx_status(&[1; 16]).await.unwrap().basis, receipt.basis);
    assert!(pipeline.transact(put(2, 2, "after shutdown")).await.is_err());

    let follower = cell.reader(DATABASE).await;
    let following = crate::WriterHandle::new(follower);
    assert_eq!(following.tx_status(&[1; 16]).await.unwrap().basis, receipt.basis);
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
    request.ops.clear();
    let labels = rtdb_budget::kernel::LabelScope { read: BTreeSet::new(), write: BTreeSet::new() };

    let receipt = pipeline.transact_scoped(request, labels, [7; 32]).await.unwrap();
    assert_eq!(receipt.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then);
    assert_eq!(log.head().await.unwrap(), before);
}

#[tokio::test]
async fn the_actor_fences_a_move_at_its_settled_end() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let pipeline = crate::WriterHandle::new(cell.writer(DATABASE, 1).await);
    let receipt = pipeline.transact(put(1, 1, "before move")).await.unwrap();

    let end = pipeline.fence_for_move().await.unwrap();
    assert!(end.0 >= receipt.basis.position());
    assert_eq!(pipeline.status().role, Role::Follower);
    assert!(pipeline.transact(put(2, 2, "after fence")).await.is_err());
    let mut successor = cell.writer(DATABASE, 2).await;
    assert_eq!(successor.writes().tx_status(&[1; 16]).await.unwrap().basis, receipt.basis);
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
        while pipeline.job_root().await.is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await;
    assert!(published.is_ok(), "cuts ran between the groups with no explicit flush");
    let mut follower = cell.reader(DATABASE).await;
    for key in 1..=40u8 {
        assert!(follower.writes().tx_status(&[key; 16]).await.is_ok(), "the follower has write {key}");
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
    let request = cell.storage.compaction_requests(DATABASE, root).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Compaction { table: offered, .. } if *offered == table()))
        .expect("the flushed L0 file is offered for compaction");
    let compaction = crate::domain::DomainJobs(&cell.storage).build(&request, &tokio_util::sync::CancellationToken::new())
        .await.unwrap().expect("the root offers the job");

    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    writer.flush_cut.upload_gate = Some(Arc::clone(&gate));
    let pipeline = Arc::new(crate::WriterHandle::new(writer));
    let writes = {
        let pipeline = Arc::clone(&pipeline);
        tokio::spawn(async move {
            for key in 2..=200u8 {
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
        let catalog = pipeline.applied_head().await.unwrap().catalog;
        catalog.tries(&table()).await.unwrap().files().iter().any(|file| outputs.contains(&file.object.name))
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
    assert_eq!(decision, rtdb_fold_persisted::table_catalog::Decision::Applied);
    assert_eq!(held.load(Ordering::SeqCst), 0, "the gap after the RootPublish empties the slot");
    assert!(published(&pipeline).await, "the compaction's outputs are in the catalog");
    let root_published = pipeline.job_root().await.unwrap().through;
    assert!(root_published >= cut.through(), "the cut the compaction waited for is published, with at most one more let through");

    gate.add_permits(1 << 16);
    tokio::time::timeout(Duration::from_secs(30), writes).await.expect("the writer finishes").unwrap();
}

#[tokio::test]
async fn concurrent_store_leases_and_watch_turns_leave_the_log_unchanged() {
    use rtdb_store::hold::StoreWatchReceiver;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    cell.at(1_000_000);
    let mut writer = cell.writer(DATABASE, 1).await;
    let basis = writer.apply_transaction(&put(1, 1, "watched")).await.unwrap().basis;
    let log = writer.db_log.clone();
    let before = log.head().await.unwrap();
    let pipeline = Arc::new(crate::WriterHandle::new(writer));
    let mut readers = tokio::task::JoinSet::new();
    for _ in 0..384 {
        let pipeline = Arc::clone(&pipeline);
        readers.spawn(async move {
            let reader = [7; 32];
            let reply = pipeline.store_version_hold(reader, StoreVersionHoldRequest::Retain {
                basis, expires_at: Timestamp(601_000_000), change_history: true,
            }).await.unwrap();
            let StoreVersionHoldReply::Held(hold) = reply else { panic!("expected a lease") };
            let receiver = StoreWatchReceiver { session: [3; 16], drain_key: [4; 32] };
            let turn = pipeline.enter_held_store_watch(basis, reader, hold.key, receiver).await.unwrap();
            (hold.key, turn)
        });
    }
    let mut turns = Vec::new();
    while let Some(joined) = readers.join_next().await { turns.push(joined.unwrap()); }
    assert_eq!(turns.len(), 384);
    assert_eq!(log.head().await.unwrap(), before);
    for (key, turn) in turns {
        pipeline.store_version_hold([7; 32], StoreVersionHoldRequest::Release(key)).await.unwrap();
        drop(turn);
    }
    assert_eq!(log.head().await.unwrap(), before);
}

#[tokio::test]
async fn the_horizon_advances_to_the_next_live_lease_at_expiry() {
    use rtdb_store::hold::StoreWatchReceiver;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    cell.at(1_000_000);
    let first = writer.apply_transaction(&put(1, 1, "first")).await.unwrap().basis;
    writer.flush_writer().flush().await.unwrap().unwrap();
    let first_floor = writer.history_floor();
    let reply = writer.store_retention().store_version_hold([7; 32], StoreVersionHoldRequest::Retain {
        basis: first, expires_at: Timestamp(104_000_000), change_history: true,
    }).await.unwrap();
    let StoreVersionHoldReply::Held(first_lease) = reply else { panic!("expected a lease") };

    cell.at(2_000_000);
    let second = writer.apply_transaction(&put(2, 1, "second")).await.unwrap().basis;
    writer.flush_writer().flush().await.unwrap().unwrap();
    let second_floor = writer.history_floor();
    let receiver = StoreWatchReceiver { session: [3; 16], drain_key: [4; 32] };
    let watch = writer.store_retention().enter_held_store_turn(
        super::store_hold::StoreReadPoint::Watch(first), [7; 32], first_lease.key, receiver,
    ).await.unwrap();
    writer.store_retention().store_version_hold([7; 32], StoreVersionHoldRequest::Release(first_lease.key)).await.unwrap();
    writer.store_retention().store_version_hold([8; 32], StoreVersionHoldRequest::Retain {
        basis: second, expires_at: Timestamp(205_000_000), change_history: false,
    }).await.unwrap();

    cell.at(3_000_000);
    writer.apply_transaction(&put(3, 1, "third")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().unwrap();
    assert!(first_floor < second_floor && second_floor < writer.history_floor());
    assert_eq!(writer.flush_read().compaction_horizon(), first_floor);
    let before = writer.db_log.head().await.unwrap();
    cell.at(104_000_000);
    writer.observe_reader_leases().await;
    assert_eq!(writer.flush_read().compaction_horizon(), second_floor);
    assert!(writer.store_retention().require_local_store_turn(first, &watch).await.is_err());
    cell.at(205_000_000);
    writer.observe_reader_leases().await;
    assert_eq!(writer.flush_read().compaction_horizon(), writer.history_floor());
    assert_eq!(writer.db_log.head().await.unwrap(), before);
}

#[tokio::test]
async fn a_promoted_writer_keeps_the_flushed_reader_floor_for_the_lease_grace() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    cell.at(500_000);
    writer.apply_transaction(&put(9, 9, "before the hold")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    cell.at(1_000_000);
    let held = writer.apply_transaction(&put(1, 1, "held")).await.unwrap().basis;
    let reply = writer.store_retention().store_version_hold([7; 32], StoreVersionHoldRequest::Retain {
        basis: held, expires_at: Timestamp(1_000_000 + 600_000_000), change_history: false,
    }).await.unwrap();
    let StoreVersionHoldReply::Held(lease) = reply else { panic!("expected a lease") };
    for key in 2..=3u8 {
        cell.at(i64::from(key) * 1_000_000);
        writer.apply_transaction(&put(key, 1, "superseding")).await.unwrap();
        writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    }
    let horizon = writer.flush_read().compaction_horizon();
    assert!(horizon < Timestamp(2_000_000), "the hold keeps the horizon below the held version's successor");
    assert!(horizon < writer.history_floor());
    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.state().newest_root().unwrap().root_publish.reader_lease_floor, horizon);
    drop(follower);
    drop(writer);

    let mut promoted = cell.writer(DATABASE, 2).await;
    assert_eq!(promoted.flush_read().compaction_horizon(), horizon);
    let refused = promoted.store_retention().store_version_hold([7; 32], StoreVersionHoldRequest::Reopen(lease.key)).await.unwrap_err();
    assert_eq!(refused.code, "rtdb.store/hold-unavailable");
    assert!(promoted.reader_leases.check_floor(held.position() + 1).is_err());
    let root = promoted.flush_read().job_root().expect("a published root");
    let request = cell.storage.compaction_requests(DATABASE, root).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Compaction { table: offered, .. } if *offered == table()))
        .expect("the flushed files are offered for compaction");
    let built = crate::domain::DomainJobs(&cell.storage).build(&request, &tokio_util::sync::CancellationToken::new())
        .await.unwrap().expect("the root offers the job");
    assert!(built.publication().horizon.is_none_or(|planned| planned <= horizon),
        "the promoted writer's compaction keeps every version a read at the held basis sees");
    cell.at(3_000_000 + 3_600_000_000);
    promoted.observe_reader_leases().await;
    assert!(promoted.flush_read().compaction_horizon() > horizon);
    assert!(promoted.reader_leases.check_floor(held.position() + 1).is_ok());
}

#[tokio::test]
async fn writer_and_worker_publish_a_compaction_under_the_horizon_the_writer_planned() {
    use rtdb_fold_persisted::census::Totals;
    use rtdb_format::{transit::encode_msgpack, transit_cell::document_to_transit};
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
    let request = cell.storage.compaction_requests(DATABASE, root).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Compaction { table: offered, .. } if *offered == table()))
        .expect("the flushed files are offered for compaction");
    let worker = crate::domain::DomainJobs(&cell.storage);
    let cancellation = tokio_util::sync::CancellationToken::new();
    let built = worker.build(&request, &cancellation).await.unwrap().expect("the root offers the job");
    let again = worker.build(&request, &cancellation).await.unwrap().expect("a second worker builds the same job");
    let planned = |record: &rtdb_format::PublishRecord| rtdb_budget::kernel::Publication { outputs: Vec::new(), ..record.publication().clone() };
    assert_eq!(planned(&built), planned(&again), "two builds of one request differ only in their fresh output names");
    assert_eq!(built.publication().horizon, root.compaction_horizon(), "the publication records the horizon it was planned under");
    let census_before = writer.head().meta.census_aggregate().clone();
    assert_eq!(writer.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap(), Some(rtdb_fold_persisted::table_catalog::Decision::Applied));
    assert_eq!(writer.head().meta.census_aggregate(), &census_before);
    let rows = visible_docs(&writer).await;
    let document = StructFields::from([("text".into(), Value::Utf8("superseded".into()))]);
    let value_bytes = encode_msgpack(&document_to_transit(&document).unwrap()).unwrap().len() as u64;
    assert_eq!(writer.head().meta.census_aggregate().ungrouped(), Totals {
        live_keys: rows, logical_key_bytes: rows * 9, logical_value_bytes: rows * value_bytes, index_bytes: 0,
    });
    assert_eq!(cell.reader(DATABASE).await.state().compaction_horizon(), writer.state().compaction_horizon(),
        "a follower folds the same horizon its writer checked the publication against");
}

#[tokio::test]
async fn census_store_index_bytes_match_the_live_key_recount_before_and_after_erase() {
    use rtdb_fold_persisted::{census::Totals, meta::store_rows::store_table};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    put_store_keys(&mut writer, &[b"first", b"second-key", b"third"]).await;
    async fn assert_recount(database: &MultiDatabase) {
        let keys = store_keys_listed(database).await;
        let live_keys = keys.len() as u64;
        let key_bytes = keys.iter().map(|key| key.len() as u64).sum();
        assert_eq!(database.head().meta.census_aggregate().ungrouped(), Totals {
            live_keys, logical_key_bytes: key_bytes, logical_value_bytes: live_keys * b"kept".len() as u64,
            index_bytes: key_bytes,
        });
    }
    assert_recount(&writer).await;
    writer.apply_transaction(&request(6, Op::Erase {
        table: store_table(), ids: vec![EntityId::Binary(b"second-key".to_vec())], permit_digest: None,
    })).await.unwrap();
    assert_recount(&writer).await;
    writer.flush_writer().park().await.unwrap();
    assert_recount(&cell.reader(DATABASE).await).await;
}

#[tokio::test]
async fn census_native_secondary_index_bytes_match_the_live_recount_across_declarations_and_mutations() {
    use rtdb_fold_persisted::{
        census::{self, Aggregate},
        meta::{IndexDefinition, RankedIndexDefinition, RankedIndexKind},
        persisted::ReadKey,
    };
    use rtdb_format::census::{CensusGroup, CensusRegister};
    use rtdb_tx::transact::Declaration;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let put_doc = |key: u8, id: i64, fields: Vec<(&str, Value)>| {
        request(key, Op::Put {
            table: table(),
            rows: vec![Row {
                id: EntityId::Integer(id),
                valid: None,
                custody_group: None,
                protected_columns: Vec::new(),
                custody_payload: None,
                cells: fields.into_iter().map(|(col, val)| (col.into(), TxCell::Value(val))).collect(),
            }],
            if_absent: false,
        })
    };
    async fn assert_recount(database: &MultiDatabase) {
        use rtdb_fold_persisted::meta::store_rows::StoreReads as _;
        use rtdb_fold_persisted::table_catalog::{Limits, UnpublishedBudget};

        let head = database.head();
        let cut = head.cut();
        let definition = head.meta.table(&table());
        let keys = BTreeSet::from([ReadKey::Range { table: table(), lo: Vec::new(), hi: Vec::new() }]);
        let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: u32::MAX })
            .unwrap().admit(0, 0).unwrap();
        let set = rtdb_fold_persisted::persisted::prefetch(&head, &database.buffers(), &keys, cut, &mut admission).await.unwrap();
        let mut expected = Aggregate::empty(head.meta.census_register().clone());
        for (_, events) in set.range(&table(), &[], &[]).unwrap() {
            let mut active = None;
            for event in events {
                if event.system_from <= cut.system_time && event.valid_time.contains(cut.system_time) {
                    active = match &event.operation {
                        rtdb_format::data::StoredOperation::Put(cells) => Some(cells.clone()),
                        _ => None,
                    };
                    break;
                }
            }
            if let Some(cells) = active {
                let (key, size) = census::measure(&table(), definition, cells).unwrap();
                expected.replace(&key, None, Some(size)).unwrap();
            }
        }
        assert_eq!(head.meta.census_aggregate(), &expected);
    }

    writer.apply_transaction(&put_doc(1, 1, vec![
        ("tag", Value::Utf8("alpha".into())), ("body", Value::Utf8("hello world".into())), ("extra", Value::I64(7)),
    ])).await.unwrap();
    writer.apply_transaction(&put_doc(2, 2, vec![
        ("tag", Value::Utf8("beta".into())), ("body", Value::Utf8("second".into())),
    ])).await.unwrap();
    assert_eq!(writer.head().meta.census_aggregate().ungrouped().index_bytes, 0);
    assert_recount(&writer).await;

    // Adding ordered, compound, and ranked secondary indexes on a populated table updates index_bytes immediately.
    writer.apply_transaction(&request(3, Op::Declare {
        table: table(),
        change: Declaration::Index(IndexDefinition { name: "by_tag".into(), column: "tag".into(), additional_columns: Vec::new() }),
    })).await.unwrap();
    assert!(writer.head().meta.census_aggregate().ungrouped().index_bytes > 0);
    assert_recount(&writer).await;

    writer.apply_transaction(&request(4, Op::Declare {
        table: table(),
        change: Declaration::Index(IndexDefinition { name: "by_tag_extra".into(), column: "tag".into(), additional_columns: vec!["extra".into()] }),
    })).await.unwrap();
    assert_recount(&writer).await;

    writer.apply_transaction(&request(5, Op::Declare {
        table: table(),
        change: Declaration::RankedIndex {
            name: "body_search".into(),
            definition: RankedIndexDefinition {
                columns: vec!["body".into()],
                kind: RankedIndexKind::Search { analyzer: "simple".into(), history: false },
            },
        },
    })).await.unwrap();
    let before_drop = writer.head().cut().system_time;
    assert_recount(&writer).await;

    // Overwrites, deletes, and dropping an index all stay exact.
    writer.apply_transaction(&put_doc(6, 1, vec![
        ("tag", Value::Utf8("gamma-longer".into())), ("body", Value::Utf8("updated".into())),
    ])).await.unwrap();
    assert_recount(&writer).await;

    writer.apply_transaction(&request(7, Op::Delete {
        table: table(), ids: vec![EntityId::Integer(2)], valid: None,
    })).await.unwrap();
    assert_recount(&writer).await;

    writer.apply_transaction(&request(8, Op::Declare {
        table: table(), change: Declaration::DropIndex("by_tag".into()),
    })).await.unwrap();
    assert_recount(&writer).await;

    // Register edit and cold replay preserve the exact secondary-index bytes.
    let replacement = CensusRegister::new(2, vec![CensusGroup { name: "positive".into(), prefix: vec![0x80] }]).unwrap();
    writer.edit_census_register(replacement).await.unwrap();
    assert_recount(&writer).await;

    writer.flush_writer().park().await.unwrap();
    assert_recount(&cell.reader(DATABASE).await).await;

    let mut writer = cell.writer(DATABASE, 2).await;
    writer.forks().restore_to(before_drop, None).await.unwrap();
    assert_recount(&writer).await;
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
    let request = cell.storage.compaction_requests(DATABASE, root).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Compaction { table: offered, .. } if *offered == table()))
        .expect("the flushed L0 file is offered for compaction");
    let worker = crate::domain::DomainJobs(&cell.storage);
    let cancellation = tokio_util::sync::CancellationToken::new();
    let mut unregistered = request.clone();
    unregistered.root.digest = [0; 32];
    assert!(worker.build(&unregistered, &cancellation).await.unwrap().is_none(), "a root no registry names offers no job");
    let built = worker.build(&request, &cancellation).await.unwrap().expect("the root offers the job");
    let lost = worker.build(&request, &cancellation).await.unwrap().expect("a second worker builds the same job");
    let objects = |record: &rtdb_format::PublishRecord| record.publication().outputs.iter()
        .map(|output| rtdb_store::key::ObjectKey::new(rtdb_columnar::object_keys::published_object_key(output.name).unwrap()).unwrap())
        .collect::<Vec<_>>();
    let (published, abandoned) = (objects(&built), objects(&lost));
    assert!(published.iter().all(|key| !abandoned.contains(key)), "each build writes under fresh names");

    assert_eq!(writer.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap(), Some(rtdb_fold_persisted::table_catalog::Decision::Applied));
    let stale = writer.flush_writer().accept_job(&request, JobReply::Built(lost.clone())).await.unwrap();
    assert!(stale.as_ref().is_some_and(|decision| *decision != rtdb_fold_persisted::table_catalog::Decision::Applied),
        "the same job's second result is an outcome, not a second publication: {stale:?}");
    assert_eq!(writer.flush_writer().accept_job(&request, JobReply::NotOffered).await.unwrap(), None);

    writer.apply_transaction(&put(2, 2, "publishes the compaction")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    collect_all(&cell).await;
    for key in &abandoned { assert!(cell.store.read_object(key, ObjectRead::Whole).await.is_ok(), "{key}'s writer epoch may still publish it"); }

    writer.flush_writer().park().await.unwrap();
    let successor = cell.writer(DATABASE, 2).await;
    for key in &published { assert!(cell.store.read_object(key, ObjectRead::Whole).await.is_ok(), "{key} is reachable from the new root"); }
    for key in &abandoned { assert!(cell.store.read_object(key, ObjectRead::Whole).await.is_err(), "{key} no root reaches goes once its writer epoch ends"); }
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
    let inherited = table_files(&parent.state().transactions.head().catalog, &table()).await;
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.apply_transaction(&put(3, 3, "child only")).await.unwrap();
    child.flush_writer().park().await.unwrap();
    parent.erasure_work().reclaim_keys().await.unwrap();
    assert!(parent.state().transactions.head().meta.fork_pin(CHILD.as_bytes()).is_none(), "the child's own root released the pin");

    let job_root = parent.flush_read().job_root().expect("a published root");
    let request = cell.storage.compaction_requests(DATABASE, job_root).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Compaction { table: offered, .. } if *offered == table()))
        .expect("the inherited L0 file is offered for compaction");
    let built = crate::domain::DomainJobs(&cell.storage).build(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap()
        .expect("the root offers the job");
    assert_eq!(parent.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap(), Some(rtdb_fold_persisted::table_catalog::Decision::Applied));
    for key in 2..=3 {
        publish_root(&mut parent, key).await;
    }
    let named = current_files(&parent).await;
    assert!(inherited.iter().all(|file| !named.contains(file)), "the parent's roots retired the inherited file");

    collect_all(&cell).await;
    for file in &inherited {
        assert!(cell.store.read_object(file, ObjectRead::Whole).await.is_ok(), "the child's root reaches {file}");
    }
    let mut reader = cell.reader(CHILD).await;
    assert!(reader.writes().tx_status(&[1; 16]).await.is_ok(), "the child still reads what it inherited");

    Collector::over(cell.passes.storage()).dispose(cell.end(CHILD).await).await.unwrap();
    for file in &inherited {
        assert!(cell.store.read_object(file, ObjectRead::Whole).await.is_err(), "once the child goes, nothing current reaches {file}");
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
    assert!(Reclamation::over(cell.passes.storage()).root_registered(DATABASE, root.through, root.digest).await.unwrap());
    assert!(!Reclamation::over(cell.passes.storage()).root_registered(DATABASE, root.through + 1, root.digest).await.unwrap(), "another position is another root");
    rtdb_unit_store::root_registry::forget_roots(cell.store.as_ref(), DATABASE).await.unwrap();
    assert!(!Reclamation::over(cell.passes.storage()).root_registered(DATABASE, root.through, root.digest).await.unwrap());
}

#[tokio::test]
async fn concurrent_collectors_of_one_database_delete_nothing_reachable() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for key in 1..=4 {
        publish_root(&mut writer, key).await;
    }
    let reclamation = Reclamation::over(cell.passes.storage());
    let log = cell.logs.observer(DATABASE);
    let (first, second) = futures::join!(reclamation.collect_db(&log), reclamation.collect_db(&log));
    first.unwrap();
    second.unwrap();
    let mut reader = cell.reader(DATABASE).await;
    for key in 1..=4 {
        assert!(reader.writes().tx_status(&[key; 16]).await.is_ok(), "row {key}'s file and pages survive both passes");
    }
    for file in current_files(&writer).await {
        assert!(cell.store.read_object(&file, ObjectRead::Whole).await.is_ok(), "{file} the current root names survives both passes");
    }
}

/// Every published object `writer`'s head catalog names.
async fn current_files(writer: &MultiDatabase) -> Vec<rtdb_store::key::ObjectKey> {
    catalog_files(&writer.state().transactions.head().catalog).await
}

/// The files `catalog` names.
async fn catalog_files(catalog: &rtdb_fold_persisted::pages::BoundedCatalog) -> Vec<rtdb_store::key::ObjectKey> {
    let mut files = Vec::new();
    let tables: Vec<_> = catalog.tables().cloned().collect();
    for table in tables {
        files.extend(table_files(catalog, &table).await);
    }
    files
}

/// The files `catalog` names for `table`.
async fn table_files(catalog: &rtdb_fold_persisted::pages::BoundedCatalog, table: &TableRef) -> Vec<rtdb_store::key::ObjectKey> {
    let mut files = Vec::new();
    for descriptor in catalog.tries(table).await.unwrap().descriptors() {
        for name in descriptor.object_names() {
            files.push(rtdb_store::key::ObjectKey::new(rtdb_columnar::object_keys::published_object_key(name).unwrap()).unwrap());
        }
    }
    files
}

/// A writer whose one flushed root is registered, with the files that root reaches.
async fn flushed(cell: &Cell) -> (MultiDatabase, rtdb_unit_store::root_registry::RegisteredRoot, Vec<rtdb_store::key::ObjectKey>) {
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "rooted")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let files = cell.store.list(Some(&rtdb_store::key::ObjectKey::new("~objects").unwrap())).await.unwrap()
        .into_iter().map(|object| object.key).collect::<Vec<_>>();
    assert!(!files.is_empty(), "the cut wrote its files");
    let root_publish = writer.state().root_publishes.clone().unwrap().1.root_publish;
    (writer, (root_publish.through.0, root_publish.root), files)
}

async fn present(cell: &Cell, files: &[rtdb_store::key::ObjectKey]) -> bool {
    for file in files {
        if cell.store.read_object(file, ObjectRead::Whole).await.is_err() { return false; }
    }
    true
}

async fn register(cell: &Cell, writer: &MultiDatabase, roots: Vec<rtdb_unit_store::root_registry::RegisteredRoot>) {
    let epoch = writer.authority().unwrap().epoch;
    rtdb_unit_store::root_registry::register_roots(cell.store.as_ref(), DATABASE, epoch.0, roots, None, Vec::new(), 0).await.unwrap();
}

#[tokio::test]
async fn a_deregistered_root_leaves_nothing_behind_in_the_registry() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, root, _files) = flushed(&cell).await;
    register(&cell, &writer, vec![root.clone()]).await;
    assert!(Reclamation::over(cell.passes.storage()).root_registered(DATABASE, root.0, root.1).await.unwrap());

    register(&cell, &writer, Vec::new()).await;
    assert!(!Reclamation::over(cell.passes.storage()).root_registered(DATABASE, root.0, root.1).await.unwrap());
}

#[tokio::test]
async fn the_history_floor_trails_the_newest_root_by_the_default_window_on_writer_and_follower() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    assert_eq!(writer.history_floor(), Timestamp::MIN, "with no root, every version is live");
    let mut flushed_through = Vec::new();
    for key in [1, 2] {
        writer.apply_transaction(&put(key, i64::from(key), "flushed")).await.unwrap();
        writer.flush_writer().flush().await.unwrap().expect("live rows are due");
        flushed_through.push(writer.state().root_publishes.clone().unwrap().1.root_publish.t_through);
    }
    assert!(flushed_through[0] < flushed_through[1]);
    let window = i64::try_from(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW.as_micros()).unwrap();
    let floor = Timestamp(flushed_through[1].0 - window);
    assert_eq!(writer.history_floor(), floor);
    assert_eq!(cell.reader(DATABASE).await.history_floor(), floor, "a follower reads the same floor");
}

/// Puts a row and flushes it, publishing a root through it.
async fn publish_root(writer: &mut MultiDatabase, key: u8) {
    writer.apply_transaction(&put(key, i64::from(key), "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
}

#[tokio::test]
async fn narrowing_the_window_raises_the_floor_and_evicts_and_widening_never_lowers_it() {
    let limits = rtdb_fold_persisted::meta::FoldMetaLimits { definitions_per_table: 2, ..Default::default() };
    let cell = Cell::with_fold_meta_limits(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 }, limits);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for key in [1, 2] {
        writer.apply_transaction(&ttl(key, u64::from(key) * 1_000_000)).await.unwrap();
        publish_root(&mut writer, key + 10).await;
    }
    let error = writer.apply_transaction(&ttl(3, 3_000_000)).await.unwrap_err();
    assert_eq!((error.category, error.code.as_str()), (AnomalyCategory::Busy, "rtdb/definition-history-full"),
        "under the default window no definition is below the floor");
    let wide = writer.history_floor();

    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    assert_eq!(writer.history_floor(), wide, "a window moves the floor only at the next root");
    publish_root(&mut writer, 13).await;
    let narrow = writer.history_floor();
    assert!(narrow > wide, "narrowing the window raises the floor");
    let evicting = writer.apply_transaction(&ttl(4, 4_000_000)).await.unwrap();
    assert!(matches!(evicting.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then), "{evicting:?}");
    assert_eq!(writer.head().meta.definition_at(&table(), narrow).and_then(|definition| definition.ttl_micros), Some(2_000_000),
        "the definition in force at the raised floor is kept");

    writer.set_history_window(rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW).await.unwrap();
    publish_root(&mut writer, 14).await;
    assert_eq!(writer.history_floor(), narrow, "widening the window does not lower the floor");

    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.history_floor(), narrow);
    assert_eq!(follower.head().image().unwrap().fold_digest().unwrap(), writer.head().image().unwrap().fold_digest().unwrap(),
        "a follower folds the same floor and the same definitions");
}

#[tokio::test]
async fn a_history_window_survives_failover_from_a_root_and_a_follower_reads_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut first = cell.writer(DATABASE, 1).await;
    assert_eq!(first.history_window(), rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, "a database is born with its window");
    let refused = first.set_history_window(rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW + Duration::from_micros(1)).await.unwrap_err();
    assert_eq!(refused.code, "rtdb.multi/history-window");
    assert_eq!(first.history_window(), rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, "a refused window appends nothing");

    let window = Duration::from_secs(60 * 60);
    first.set_history_window(window).await.unwrap();
    assert_eq!(first.history_window(), window);
    let set_at = first.state().head;
    for key in [1, 2] {
        first.apply_transaction(&put(key, i64::from(key), "after")).await.unwrap();
        first.flush_writer().flush().await.unwrap().unwrap();
    }
    assert!(first.state().newest_root().is_some_and(|root| root.at > set_at), "a root covers the window's record");
    assert_eq!(cell.reader(DATABASE).await.history_window(), window, "a follower reads the writer's window");

    let mut second = cell.writer(DATABASE, 2).await;
    assert_eq!(second.history_window(), window, "the root carries the window across the failover");
    second.set_history_window(rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW).await.unwrap();
    let mut follower = cell.reader(DATABASE).await;
    follower.refresh().await.unwrap();
    assert_eq!(follower.history_window(), rtdb_fold_persisted::meta::MAX_HISTORY_WINDOW, "a follower replays the record past its root");
}

#[tokio::test]
async fn a_disposed_database_ids_files_go_in_the_next_pass() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (_writer, root, files) = flushed(&cell).await;
    collect_all(&cell).await;
    Collector::over(cell.passes.storage()).dispose(cell.end(DATABASE).await).await.unwrap();
    assert!(!Reclamation::over(cell.passes.storage()).root_registered(DATABASE, root.0, root.1).await.unwrap());

    collect_all(&cell).await;
    assert!(!present(&cell, &files).await, "no grace keeps them; a read still on the root restarts or holds a lease");
    assert!(database_id_objects(&cell, DATABASE).await.is_empty(), "the same pass sweeps the database id's prefixes");
}

#[tokio::test]
async fn a_disposed_database_ids_kept_adapter_seals_go_with_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (_writer, _, _) = flushed(&cell).await;
    let retry = [7; 32];
    rtdb_unit_store::receipt_seals::record_restore(cell.units().as_ref(), "test", DATABASE, &retry, bytes::Bytes::from_static(b"seal"))
        .await.unwrap();
    collect_all(&cell).await;
    Collector::over(cell.passes.storage()).dispose(cell.end(DATABASE).await).await.unwrap();
    collect_all(&cell).await;
    assert!(rtdb_unit_store::receipt_seals::restore(cell.store.as_ref(), "test", DATABASE, &retry).await.unwrap().is_none(),
        "disposal sweeps the kept seals with the database's other prefixes");
}

/// What is left under `db_id`'s own prefixes that disposal sweeps: its registry, catalog pages, log and database
/// objects.
async fn database_id_objects(cell: &Cell, db_id: Uuid) -> Vec<rtdb_store::key::ObjectKey> {
    let database_id: String = rtdb_fold_persisted::pages::database_id(db_id).0.iter().map(|byte| format!("{byte:02x}")).collect();
    let mut left = Vec::new();
    for prefix in [format!("roots/{}", db_id.simple()), format!("catalog/{database_id}"), format!("~rtdb-v1/{}", db_id.simple()),
        format!("db/{db_id}")]
    {
        left.extend(cell.store.list(Some(&rtdb_store::key::ObjectKey::new(prefix).unwrap())).await.unwrap().into_iter().map(|object| object.key));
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
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.apply_transaction(&put(2, 2, "child")).await.unwrap();
    child.flush_writer().park().await.unwrap();
    drop(parent);
    let births = |cell: &Cell| {
        let store = cell.store.clone();
        async move { store.list(Some(&rtdb_store::key::ObjectKey::new("family").unwrap())).await.unwrap().len() }
    };
    Collector::over(cell.passes.storage()).dispose(cell.end(DATABASE).await).await.unwrap();
    Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap();
    assert_eq!(births(&cell).await, 2, "the child still walks through its disposed parent's birth record");
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 2, "the child reads what it inherited and its own row");

    Collector::over(cell.passes.storage()).dispose(cell.end(CHILD).await).await.unwrap();
    assert_eq!(Reclamation::over(cell.passes.storage()).collect_disposed(CHILD).await.unwrap(), rtdb_erasure::DisposalProgress::Gone);
    assert_eq!(Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap(), rtdb_erasure::DisposalProgress::Gone);
    assert_eq!(births(&cell).await, 0, "with no descendant left, both records go");
}

#[tokio::test]
async fn a_skewed_node_clock_cannot_delete_what_a_disposed_parents_live_fork_child_reads() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.apply_transaction(&put(2, 2, "child")).await.unwrap();
    child.flush_writer().park().await.unwrap();
    drop(parent);
    Collector::over(cell.passes.storage()).dispose(cell.end(DATABASE).await).await.unwrap();

    cell.time.store(i64::MAX / 2, Ordering::SeqCst);
    for _ in 0..3 {
        Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap();
        Reclamation::over(cell.passes.storage()).collect_db(&cell.logs.observer(CHILD)).await.unwrap();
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
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    cell.writer(CHILD, 1).await.flush_writer().park().await.unwrap();
    drop(parent);
    let secret = || cell.storage.families().of(*CHILD.as_bytes());
    secret().lineage_secret().await.expect("a live family has its secret");

    Collector::over(cell.passes.storage()).dispose(cell.end(DATABASE).await).await.unwrap();
    Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap();
    secret().lineage_secret().await.expect("the child still lives, so the family's secret stays");
    Collector::over(cell.passes.storage()).dispose(cell.end(CHILD).await).await.unwrap();
    assert_eq!(Reclamation::over(cell.passes.storage()).collect_disposed(CHILD).await.unwrap(), rtdb_erasure::DisposalProgress::Gone);
    assert_eq!(Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap(), rtdb_erasure::DisposalProgress::Gone);

    cell.storage.families().found(DATABASE).await.unwrap();
    let refused = cell.storage.families().of(*DATABASE.as_bytes()).lineage_secret().await.unwrap_err();
    assert_eq!(refused.code, "rtdb/lineage-destroyed", "a destroyed lineage is never created again");
}

#[tokio::test]
async fn collecting_a_disposed_database_id_is_gone_once_no_child_needs_its_pins() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (_writer, _root, _files) = flushed(&cell).await;
    assert_eq!(Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap_err().code, "rtdb/not-disposed");
    assert!(!database_id_objects(&cell, DATABASE).await.is_empty());

    Collector::over(cell.passes.storage()).dispose(cell.end(DATABASE).await).await.unwrap();
    assert_eq!(Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap(), rtdb_erasure::DisposalProgress::Gone, "no tombstone to wait out");
    assert!(database_id_objects(&cell, DATABASE).await.is_empty());
    assert_eq!(Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap(), rtdb_erasure::DisposalProgress::Gone, "a repeat finds it gone");
}

#[tokio::test]
async fn a_database_reads_as_disposed_once_disposed_while_a_live_fork_child_keeps_it_in_its_lineage() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    cell.writer(CHILD, 1).await.flush_writer().park().await.unwrap();
    drop(parent);
    assert!(!cell.storage.disposed(DATABASE).await.unwrap());
    Collector::over(cell.passes.storage()).dispose(cell.end(DATABASE).await).await.unwrap();
    assert!(cell.storage.disposed(DATABASE).await.unwrap(), "the tombstone stays while the child keeps its parent in the lineage");
}

/// The keys under `prefix` in the cell's store.
async fn listed(cell: &Cell, prefix: &str) -> Vec<rtdb_store::key::ObjectKey> {
    cell.store.list(Some(&rtdb_store::key::ObjectKey::new(prefix).unwrap())).await.unwrap().into_iter().map(|object| object.key).collect()
}

#[tokio::test]
async fn a_finished_disposal_leaves_no_tombstone_and_a_repeat_writes_none() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (_writer, _root, _files) = flushed(&cell).await;
    let ended = cell.end(DATABASE).await;
    Collector::over(cell.passes.storage()).dispose(ended).await.unwrap();
    assert_eq!(Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap(), rtdb_erasure::DisposalProgress::Gone);
    assert!(listed(&cell, "disposed").await.is_empty(), "the tombstone goes last");
    assert!(listed(&cell, "collection").await.is_empty(), "no disposal record or marker outlives the disposal");
    assert!(!cell.storage.disposed(DATABASE).await.unwrap());

    Collector::over(cell.passes.storage()).dispose(ended).await.unwrap();
    assert_eq!(Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap(), rtdb_erasure::DisposalProgress::Gone);
    assert_eq!(Reclamation::over(cell.passes.storage()).collect_db(&cell.logs.observer(DATABASE)).await.unwrap(), rtdb_erasure::Collected::default());
    assert!(listed(&cell, "disposed").await.is_empty(), "a repeat after the disposal finished writes no tombstone");
    assert!(listed(&cell, "collection").await.is_empty());
}

#[tokio::test]
async fn a_disposed_childs_tombstone_stays_while_its_parents_registry_pins_it_and_goes_with_the_pin() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;

    Collector::over(cell.passes.storage()).dispose(cell.end(CHILD).await).await.unwrap();
    assert_eq!(Reclamation::over(cell.passes.storage()).collect_disposed(CHILD).await.unwrap(), rtdb_erasure::DisposalProgress::Gone);
    assert!(!rtdb_unit_store::crypt::lineage::has_child(cell.store.as_ref(), DATABASE, CHILD).await.unwrap(), "the child has left the lineage");
    assert!(cell.storage.disposed(CHILD).await.unwrap(), "the parent's registered pin still reads the child's tombstone");

    parent.erasure_work().reclaim_keys().await.unwrap();
    assert!(!cell.storage.disposed(CHILD).await.unwrap(), "the release of the pin takes the tombstone");
    assert_eq!(Reclamation::over(cell.passes.storage()).collect_disposed(CHILD).await.unwrap(), rtdb_erasure::DisposalProgress::Gone);
}

/// A pass that deletes what a retirement record retires and fails before puncturing it keeps the record, and the next
/// pass punctures those objects though they are gone: a copy taken before either pass no longer opens.
#[tokio::test]
async fn a_pass_that_failed_before_its_punctures_punctures_the_deleted_objects_on_the_next() {
    use rtdb_unit_store::unit_store::UnitStore;
    let (keyrings, failing) = failing_keyrings().await;
    let cell = Cell::with_keyrings(Arc::clone(&keyrings));
    cell.create(DATABASE).await;
    let (_writer, _root, files) = flushed(&cell).await;
    let unit = files.iter().find(|file| rtdb_unit_store::unit_name::is_unit(file)).expect("the flush sealed a data unit").clone();
    let copy = Arc::new(MemoryStore::default());
    copy.put(&unit, cell.store.read_object(&unit, ObjectRead::Whole).await.unwrap()).await.unwrap();
    let opened = || UnitStore::new(Arc::clone(&copy) as Arc<dyn rtdb_unit_store::ObjectStore>,
        Arc::new(UnitKeyrings::new(Arc::clone(keyrings.lineages()))));
    assert!(opened().read_object(&unit, ObjectRead::Whole).await.is_ok(), "the copy opens while its object is live");
    let records = rtdb_store::key::ObjectKey::new(format!("collection/retired/{}", DATABASE.simple())).unwrap();

    let ended = cell.end(DATABASE).await;
    failing.store(true, Ordering::SeqCst);
    assert!(Collector::over(cell.passes.storage()).dispose(ended).await.is_err(), "the pass fails once the key home refuses its punctures");
    assert!(!present(&cell, &files).await, "the failed pass deleted what the record retires");
    assert!(!cell.store.list(Some(&records)).await.unwrap().is_empty(), "the record stays until its punctures are done");

    failing.store(false, Ordering::SeqCst);
    assert_eq!(Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap(), rtdb_erasure::DisposalProgress::Gone);
    assert!(opened().read_object(&unit, ObjectRead::Whole).await.is_err(), "the rerun punctured the object the failed pass deleted");
    assert!(cell.store.list(Some(&records)).await.unwrap().is_empty());
}

/// An orphan pass punctures an object before it deletes it, so one that fails at the puncture deletes nothing, and a
/// later pass punctures and deletes it: a copy taken before either pass no longer opens.
#[tokio::test]
async fn an_orphan_pass_that_cannot_puncture_deletes_nothing_and_the_next_pass_punctures_then_deletes() {
    use rtdb_unit_store::{keyrings::PublicationKeys, unit::UnitHeader};
    use rtdb_unit_store::unit_store::UnitStore;
    use rtdb_unit_store::unit_name::is_unit;
    let (keyrings, failing) = failing_keyrings().await;
    let cell = Cell::with_keyrings(Arc::clone(&keyrings));
    cell.create(DATABASE).await;
    let (_writer, _root, files) = flushed(&cell).await;
    let unit = files.iter().find(|file| is_unit(file)).expect("the flush sealed a data unit").clone();
    let lineage = UnitHeader::parse(&unit, &cell.store.read_object(&unit, ObjectRead::Whole).await.unwrap()).unwrap().seal.lineage;
    let raw: Arc<dyn rtdb_unit_store::ObjectStore> = cell.store.clone();
    let keys = Arc::new(PublicationKeys::new(Arc::clone(&keyrings), lineage));
    let sealing = UnitStore::new(Arc::clone(&raw), Arc::clone(&keyrings))
        .sealing(Arc::clone(&keys), rtdb_unit_store::upload_tags::WriterUploadTag::new(Arc::clone(&raw), DATABASE, Some(0)));
    let orphan = rtdb_store::key::ObjectKey::new(format!("~objects/{}/0000", Uuid::new_v4().simple())).unwrap();
    sealing.put_unit(&rtdb_unit_store::unit_name::UnitName::new(orphan.clone()).unwrap(), rtdb_columnar::page_layout::ObjectForm::Opaque, bytes::Bytes::from_static(b"uploaded under an ended writer epoch")).await.unwrap();
    keys.publish().await.unwrap();
    let copy = Arc::new(MemoryStore::default());
    copy.put(&orphan, cell.store.read_object(&orphan, ObjectRead::Whole).await.unwrap()).await.unwrap();
    let opened = || UnitStore::new(Arc::clone(&copy) as Arc<dyn rtdb_unit_store::ObjectStore>,
        Arc::new(UnitKeyrings::new(Arc::clone(keyrings.lineages()))));
    assert!(opened().read_object(&orphan, ObjectRead::Whole).await.is_ok());
    failing.store(true, Ordering::SeqCst);
    assert!(Reclamation::over(cell.passes.storage()).collect_db(&cell.logs.observer(DATABASE)).await.is_err(), "the pass fails once the key home refuses its punctures");
    assert!(cell.store.read_object(&orphan, ObjectRead::Whole).await.is_ok(), "the failed pass deleted nothing it had not punctured");
    assert!(opened().read_object(&orphan, ObjectRead::Whole).await.is_ok(), "nothing was punctured");

    failing.store(false, Ordering::SeqCst);
    cell.at(10 + 60_000_005);
    Reclamation::over(cell.passes.storage()).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    assert!(opened().read_object(&orphan, ObjectRead::Whole).await.is_err(), "the next pass punctured the orphan's entry");
    assert!(cell.store.read_object(&orphan, ObjectRead::Whole).await.is_err(), "and deleted it");
    let leftovers = rtdb_store::key::ObjectKey::new(format!("collection/punctures/{}/orphan-", DATABASE.simple())).unwrap();
    assert!(cell.store.list(Some(&leftovers)).await.unwrap().is_empty(), "no pass writes an intent");
}

/// An orphan that is a byte copy of a live unit shares that unit's keyring entry, which the keyring records under the
/// live unit's name. Deleting the orphan leaves the entry unpunctured, so the live unit still opens.
#[tokio::test]
async fn deleting_an_object_that_shares_a_reachable_objects_keyring_entry_does_not_puncture_it() {
    use rtdb_unit_store::unit_store::UnitStore;
    use rtdb_unit_store::unit_name::is_unit;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (_writer, _root, files) = flushed(&cell).await;
    let unit = files.iter().find(|file| is_unit(file)).expect("the flush sealed a data unit").clone();
    let sealed = cell.store.read_object(&unit, ObjectRead::Whole).await.unwrap();
    let orphan = rtdb_store::key::ObjectKey::new(format!("~objects/{}/0000", Uuid::new_v4().simple())).unwrap();
    cell.store.put(&orphan, sealed.clone()).await.unwrap();
    rtdb_unit_store::upload_tags::tag(cell.store.as_ref(), DATABASE, 0, &orphan).await.unwrap();
    let copy = Arc::new(MemoryStore::default());
    copy.put(&unit, sealed).await.unwrap();
    let opened = || UnitStore::new(Arc::clone(&copy) as Arc<dyn rtdb_unit_store::ObjectStore>,
        Arc::new(UnitKeyrings::new(Arc::clone(cell.keyrings.lineages()))));

    Reclamation::over(cell.passes.storage()).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    assert!(cell.store.read_object(&orphan, ObjectRead::Whole).await.is_err(), "the orphan goes");
    assert!(opened().read_object(&unit, ObjectRead::Whole).await.is_ok(), "the live unit's entry was not punctured");
    assert!(cell.store.read_object(&unit, ObjectRead::Whole).await.is_ok());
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
        let store: Arc<dyn rtdb_unit_store::ObjectStore> = cell.store.clone();
        async move { store.list(None).await.unwrap().into_iter().map(|object| object.key).collect::<Vec<_>>() }
    };

    let ended = cell.end(DATABASE).await;
    failing.store(true, Ordering::SeqCst);
    assert!(Collector::over(cell.passes.storage()).dispose(ended).await.is_err(), "the pass fails once the key home refuses its punctures");
    assert!(!database_id_objects(&cell, DATABASE).await.is_empty(), "the failed pass left the database id's prefixes unswept");

    failing.store(false, Ordering::SeqCst);
    Collector::over(cell.passes.storage()).dispose(cell.end(DATABASE).await).await.unwrap();
    assert_eq!(Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap(), rtdb_erasure::DisposalProgress::Gone);
    assert!(!present(&cell, &files).await);
    assert!(database_id_objects(&cell, DATABASE).await.is_empty());

    let settled = all(&cell).await;
    Collector::over(cell.passes.storage()).dispose(cell.end(DATABASE).await).await.unwrap();
    assert_eq!(Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap(), rtdb_erasure::DisposalProgress::Gone);
    assert_eq!(all(&cell).await, settled, "a third dispose writes and deletes nothing");
}

#[tokio::test]
async fn a_timed_store_decision_is_admitted_only_while_signed_time_precedes_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let cutoff = rtdb_value::time::TimedLogCutoff::new(Timestamp(120), [9; 32]).unwrap();
    let signed = |lower, upper| cell.time_witnesses.sign(&[(lower, upper)]);

    signed(95, 100);
    assert!(writer.write_view().admit_timed(Timestamp(100), cutoff).await.is_ok(), "only the decision's own witness can find it late");
    signed(100, 110);
    assert_eq!(writer.write_view().admit_timed(Timestamp(100), cutoff).await.unwrap_err().code, "rtdb.clock/decision-late");
    signed(90, 99);
    assert_eq!(writer.write_view().admit_timed(Timestamp(130), cutoff).await.unwrap_err().code, "rtdb.clock/decision-late");
}

#[tokio::test]
async fn a_revoked_custody_groups_key_is_gone_once_the_revocation_commits_and_a_reclaim_pass_finds_nothing_left() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await.with_row_custody().unwrap();
    let group = [5; 16];
    let vault = writer.token_authority().custody_vault();
    vault.create(group).await.unwrap();
    writer.apply_transaction(&request(5, Op::CreateCustodyGroup { group })).await.unwrap();
    let sealed = vault.seal(group, [9; 32], b"protected").await.unwrap();
    let inventory_sha256 = writer.head().meta.custody_inventory(group).unwrap().sha256;
    writer.apply_transaction(&request(6, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();

    assert_eq!(vault.check_readable(group).await.unwrap_err().code, "rtdb/erased-under-view");
    let refused = custody_vault(&writer).open(group, [9; 32], &sealed).await.err().expect("the writer refuses the revoked key");
    assert_eq!(refused.code, "rtdb/erased-under-view");
    assert_eq!(writer.erasure_work().reclaim_keys().await.unwrap(), crate::ReclaimedKeys::default());
    assert!(vault.create(group).await.is_err(), "a revoked group is never created again");
}

/// A key-home bucket whose custody key reads fail as unavailable while `failing` is set.
struct CustodyReadOutage {
    inner: keyhome::MemoryKeyBucket,
    failing: Arc<std::sync::atomic::AtomicBool>,
}

impl keyhome::KeyBucket for CustodyReadOutage {
    fn name(&self) -> &str { keyhome::KeyBucket::name(&self.inner) }

    fn versioning(&self) -> futures::future::BoxFuture<'_, keyhome::Result<keyhome::Versioning>> { self.inner.versioning() }

    fn get<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, keyhome::Result<Option<(bytes::Bytes, keyhome::Tag)>>> {
        if self.failing.load(Ordering::SeqCst) && path.contains("/custody/") {
            return Box::pin(async { Err(keyhome::Error::Unavailable("the key home cannot read custody keys".into())) });
        }
        self.inner.get(path)
    }

    fn put<'a>(
        &'a self, path: &'a str, bytes: bytes::Bytes, condition: Option<keyhome::Precondition>,
    ) -> futures::future::BoxFuture<'a, keyhome::Result<keyhome::Tag>> {
        self.inner.put(path, bytes, condition)
    }

    fn delete<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, keyhome::Result<()>> { self.inner.delete(path) }
}

/// Every obligation set armed for a database, in order, as the control plane's due items keep each one armed.
#[derive(Default)]
struct ArmedSets(std::sync::Mutex<Vec<rtdb_store::directory::obligations::ObligationSet>>);

impl rtdb_store::directory::obligations::ObligationSink for ArmedSets {
    fn arm(&self, _database: Uuid, set: &rtdb_store::directory::obligations::ObligationSet) -> futures::future::BoxFuture<'_, Result<()>> {
        self.0.lock().unwrap().push(set.clone());
        Box::pin(async { Ok(()) })
    }
}

impl ArmedSets {
    /// Whether the newest set armed owes a revoked key's destroy.
    fn revoke_armed(&self) -> bool {
        self.0.lock().unwrap().last().is_some_and(|set| owed(&set.obligations, rtdb_store::directory::obligations::ObligationReason::Revoke).is_some())
    }
}

/// A cell whose key home fails custody key reads while the returned flag is set.
async fn custody_outage() -> (Cell, Arc<std::sync::atomic::AtomicBool>) {
    let failing = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let bucket = |name: &str| -> Arc<dyn keyhome::KeyBucket> {
        Arc::new(CustodyReadOutage { inner: keyhome::MemoryKeyBucket::new(name), failing: Arc::clone(&failing) })
    };
    let home = keyhome::KeyHome::open("test", bucket("primary"), bucket("secondary")).await.unwrap();
    let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::random().unwrap()));
    let cell = Cell::with_keyrings(Arc::new(UnitKeyrings::new(Arc::new(keyhome::LineageSecrets::new(Arc::new(home), kms)))));
    cell.create(DATABASE).await;
    (cell, failing)
}

#[tokio::test]
async fn a_revocation_the_key_home_cannot_read_arms_its_retry_and_a_later_pass_destroys_the_key() {
    let (cell, failing) = custody_outage().await;
    let mut writer = cell.writer(DATABASE, 1).await.with_row_custody().unwrap();
    let armed = Arc::new(ArmedSets::default());
    writer.options.obligation_sink = Some(armed.clone());
    let group = [5; 16];
    let vault = writer.token_authority().custody_vault();
    vault.create(group).await.unwrap();
    writer.apply_transaction(&request(5, Op::CreateCustodyGroup { group })).await.unwrap();
    let inventory_sha256 = writer.head().meta.custody_inventory(group).unwrap().sha256;

    failing.store(true, Ordering::SeqCst);
    writer.apply_transaction(&request(6, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.expect("the revocation commits");
    assert!(armed.revoke_armed(), "the failed destroy armed its retry");
    assert_eq!(writer.erasure_work().reclaim_keys().await.unwrap_err().code, "rtdb/key-home", "a pass that cannot read the key does not report it done");
    assert!(armed.revoke_armed(), "the retry stays armed");

    failing.store(false, Ordering::SeqCst);
    vault.check_readable(group).await.expect("the key outlived the outage");
    assert_eq!(writer.erasure_work().reclaim_keys().await.unwrap().custody_groups, vec![group]);
    assert_eq!(vault.check_readable(group).await.unwrap_err().code, "rtdb/erased-under-view");
    assert!(!armed.revoke_armed(), "a pass that destroyed the key owes no retry");
}

#[tokio::test]
async fn a_revocation_still_owed_when_its_writer_parks_is_handed_over_and_the_next_open_destroys_the_key() {
    use rtdb_store::directory::obligations::ObligationReason;
    let (cell, failing) = custody_outage().await;
    let mut writer = cell.writer(DATABASE, 1).await.with_row_custody().unwrap();
    let group = [5; 16];
    let vault = writer.token_authority().custody_vault();
    vault.create(group).await.unwrap();
    writer.apply_transaction(&request(5, Op::CreateCustodyGroup { group })).await.unwrap();
    assert!(!writer.erasure().revocation_owed());
    let inventory_sha256 = writer.head().meta.custody_inventory(group).unwrap().sha256;

    failing.store(true, Ordering::SeqCst);
    writer.apply_transaction(&request(6, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.expect("the revocation commits");
    assert!(writer.erasure().revocation_owed(), "the fold owes the key's destroy");
    let parked = writer.flush_writer().park().await.unwrap();
    assert!(owed(&parked.obligations.obligations, ObligationReason::Revoke).is_some(), "the park hands the destroy over as a due item");

    failing.store(false, Ordering::SeqCst);
    vault.check_readable(group).await.expect("the key outlived the park");
    let reopened = cell.writer(DATABASE, 2).await.with_row_custody().unwrap();
    assert_eq!(vault.check_readable(group).await.unwrap_err().code, "rtdb/erased-under-view", "the woken writer destroyed the key");
    assert!(!reopened.erasure().revocation_owed());
    assert!(owed(&reopened.erasure().obligations().await.unwrap().obligations, ObligationReason::Revoke).is_none());
}

/// A database whose revocation of its own group `[5; 16]` was acknowledged while the key home could not read the key,
/// so no writer destroyed it, with the vault that reads the key.
async fn a_revocation_left_owed() -> (Cell, rtdb_unit_store::crypt::CustodyVault) {
    let (cell, vault, _failing) = a_revocation_left_owed_with_outage().await;
    (cell, vault)
}

/// [`a_revocation_left_owed`], with the flag that makes the key home fail custody key reads again.
async fn a_revocation_left_owed_with_outage() -> (Cell, rtdb_unit_store::crypt::CustodyVault, Arc<std::sync::atomic::AtomicBool>) {
    let (cell, failing) = custody_outage().await;
    let mut writer = cell.writer(DATABASE, 1).await.with_row_custody().unwrap();
    let group = [5; 16];
    let vault = writer.token_authority().custody_vault();
    vault.create(group).await.unwrap();
    writer.apply_transaction(&request(5, Op::CreateCustodyGroup { group })).await.unwrap();
    let inventory_sha256 = writer.head().meta.custody_inventory(group).unwrap().sha256;
    failing.store(true, Ordering::SeqCst);
    writer.apply_transaction(&request(6, Op::RevokeCustodyGroup { group, inventory_sha256 })).await
        .expect("the revocation is acknowledged once its key's destroy is owed");
    drop(writer);
    failing.store(false, Ordering::SeqCst);
    vault.check_readable(group).await.expect("no writer destroyed the key");
    (cell, vault, failing)
}

#[tokio::test]
async fn a_revocation_acknowledged_serially_or_amid_a_batched_group_has_its_owed_destroy_durable_at_ack() {
    let (cell, failing) = custody_outage().await;
    let mut writer = cell.writer(DATABASE, 1).await.with_row_custody().unwrap();
    let vault = writer.token_authority().custody_vault();
    for (key, group) in [(5, [5; 16]), (6, [6; 16])] {
        vault.create(group).await.unwrap();
        writer.apply_transaction(&request(key, Op::CreateCustodyGroup { group })).await.unwrap();
    }
    let inventory = |writer: &MultiDatabase, group: [u8; 16]| writer.head().meta.custody_inventory(group).unwrap().sha256;
    failing.store(true, Ordering::SeqCst);

    let inventory_sha256 = inventory(&writer, [5; 16]);
    writer.apply_transaction(&request(7, Op::RevokeCustodyGroup { group: [5; 16], inventory_sha256 })).await.unwrap();
    assert_eq!(owed_destroys(&cell).await.len(), 1, "the serial route owes the destroy before it acknowledges");

    let inventory_sha256 = inventory(&writer, [6; 16]);
    let pipeline = Arc::new(crate::WriterHandle::new(writer));
    let puts: Vec<_> = (20..60u8).map(|key| {
        let pipeline = Arc::clone(&pipeline);
        tokio::spawn(async move { pipeline.transact(put(key, i64::from(key), "grouped")).await })
    }).collect();
    pipeline.transact(request(8, Op::RevokeCustodyGroup { group: [6; 16], inventory_sha256 })).await.unwrap();
    assert_eq!(owed_destroys(&cell).await.len(), 2, "a revocation submitted amid a group owes its destroy before it acknowledges");
    for put in puts {
        put.await.unwrap().unwrap();
    }
}

/// A writer over a key home that fails custody key reads, so no revoked key is destroyed and every owed destroy stays
/// due, holding live custody groups `[5; 16]` and `[6; 16]`.
async fn two_live_groups_whose_destroys_stay_owed() -> (Cell, MultiDatabase) {
    let (cell, failing) = custody_outage().await;
    let mut writer = cell.writer(DATABASE, 1).await.with_row_custody().unwrap();
    let vault = writer.token_authority().custody_vault();
    for (key, group) in [(5, [5; 16]), (6, [6; 16])] {
        vault.create(group).await.unwrap();
        writer.apply_transaction(&request(key, Op::CreateCustodyGroup { group })).await.unwrap();
    }
    failing.store(true, Ordering::SeqCst);
    (cell, writer)
}

fn revoke(writer: &MultiDatabase, group: [u8; 16]) -> Op {
    Op::RevokeCustodyGroup { group, inventory_sha256: writer.head().meta.custody_inventory(group).unwrap().sha256 }
}

#[tokio::test]
async fn one_transaction_revoking_two_groups_owes_both_destroys_at_ack() {
    let (cell, mut writer) = two_live_groups_whose_destroys_stay_owed().await;
    let mut both = request(7, revoke(&writer, [5; 16]));
    both.ops.push(revoke(&writer, [6; 16]));
    writer.apply_transaction(&both).await.unwrap();
    assert_eq!(owed_destroys(&cell).await.len(), 2, "each group the transaction revoked has its destroy owed at ack");
}

#[tokio::test]
async fn a_revocation_retried_after_a_later_one_still_owes_its_own_destroy() {
    let (cell, mut writer) = two_live_groups_whose_destroys_stay_owed().await;
    let first = request(7, revoke(&writer, [5; 16]));
    writer.apply_transaction(&first).await.unwrap();
    for owed in owed_destroys(&cell).await {
        cell.store.delete(&owed.key).await.unwrap();
    }
    let second = request(8, revoke(&writer, [6; 16]));
    writer.apply_transaction(&second).await.unwrap();
    assert_eq!(owed_destroys(&cell).await.len(), 1);

    writer.apply_transaction(&first).await.unwrap();
    assert_eq!(owed_destroys(&cell).await.len(), 2, "the retry answered from its receipt owes the destroy of the group it revoked");
}

#[tokio::test]
async fn a_retried_revocation_of_a_destroyed_key_is_discharged_cleanly_and_its_disposal_proceeds() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await.with_row_custody().unwrap();
    let vault = writer.token_authority().custody_vault();
    for (key, group) in [(5, [5; 16]), (6, [6; 16])] {
        vault.create(group).await.unwrap();
        writer.apply_transaction(&request(key, Op::CreateCustodyGroup { group })).await.unwrap();
    }
    let first = request(7, revoke(&writer, [5; 16]));
    writer.apply_transaction(&first).await.unwrap();
    let second = request(8, revoke(&writer, [6; 16]));
    writer.apply_transaction(&second).await.unwrap();
    assert_eq!(vault.check_readable([5; 16]).await.unwrap_err().code, "rtdb/erased-under-view");
    assert!(owed_destroys(&cell).await.is_empty());

    writer.apply_transaction(&first).await.expect("a retry over a destroyed key is acknowledged");
    assert!(owed_destroys(&cell).await.is_empty(), "the destroy the retry owed again is discharged");

    let revocation = writer.head().meta.custody_revocation([5; 16]).unwrap().position();
    cell.storage.owe_custody_destroy(DATABASE, DATABASE, [5; 16], revocation, Timestamp::MIN).await.unwrap();
    let discharged = cell.passes.discharge_custody_destroys(DATABASE).await
        .expect("a destroy of a key already gone succeeds");
    assert_eq!(discharged, vec![[5; 16]]);
    assert!(owed_destroys(&cell).await.is_empty());

    cell.storage.owe_custody_destroy(DATABASE, DATABASE, [5; 16], revocation, Timestamp::MIN).await.unwrap();
    drop(writer);
    Collector::over(cell.passes.storage()).dispose(cell.end(DATABASE).await).await
        .expect("a disposal owing the destroy of a key already gone executes it and proceeds");
    assert!(owed_destroys(&cell).await.is_empty());
    let mut progress = Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap();
    for _ in 0..8 {
        if progress == rtdb_erasure::DisposalProgress::Gone { break; }
        progress = Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap();
    }
    assert_eq!(progress, rtdb_erasure::DisposalProgress::Gone);
}

#[tokio::test]
async fn a_disposal_with_an_owed_destroy_executes_it_before_the_lineage_key_goes_and_a_crash_between_them_leaves_it_due() {
    let (cell, vault, failing) = a_revocation_left_owed_with_outage().await;
    let ended = cell.end(DATABASE).await;
    failing.store(true, Ordering::SeqCst);
    assert!(Collector::over(cell.passes.storage()).dispose(ended).await.is_err(), "a disposal that cannot execute the owed destroy stops before the family ends");
    failing.store(false, Ordering::SeqCst);
    assert_eq!(owed_destroys(&cell).await.len(), 1, "the destroy is still due");
    vault.check_readable([5; 16]).await.expect("neither the key nor its lineage key went");

    for _ in 0..8 {
        if Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap() == rtdb_erasure::DisposalProgress::Gone { break; }
    }
    assert!(owed_destroys(&cell).await.is_empty());
    assert!(vault.check_readable([5; 16]).await.is_err());
}

#[tokio::test]
async fn a_key_destroy_owed_by_a_database_that_never_wakes_again_is_executed_by_collection() {
    let (cell, vault) = a_revocation_left_owed().await;
    assert_eq!(owed_destroys(&cell).await.len(), 1);
    Reclamation::over(cell.passes.storage()).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    assert!(owed_destroys(&cell).await.is_empty());
    assert_eq!(vault.check_readable([5; 16]).await.unwrap_err().code, "rtdb/erased-under-view");
    Reclamation::over(cell.passes.storage()).collect_db(&cell.logs.observer(DATABASE)).await.expect("a discharged destroy leaves nothing owed");
}

#[tokio::test]
async fn a_dropped_database_still_owing_a_key_destroy_has_it_executed_by_its_disposal() {
    let (cell, vault) = a_revocation_left_owed().await;
    Collector::over(cell.passes.storage()).dispose(cell.end(DATABASE).await).await.unwrap();
    let refused = vault.check_readable([5; 16]).await.unwrap_err();
    assert!(matches!(refused.code.as_str(), "rtdb/erased-under-view" | "rtdb/lineage-unresolved" | "rtdb/lineage-destroyed"),
        "the key is destroyed, or its whole family with it: {refused:?}");
    assert!(owed_destroys(&cell).await.is_empty(), "the disposal executed the owed destroy rather than leave it");
}

#[tokio::test]
async fn a_key_destroy_whose_revocation_no_masking_mark_names_yet_is_deferred_and_stays_owed() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await.with_row_custody().unwrap();
    let group = [5; 16];
    let vault = writer.token_authority().custody_vault();
    vault.create(group).await.unwrap();
    cell.storage.owe_custody_destroy(DATABASE, DATABASE, group, 99, Timestamp::MIN).await.unwrap();

    assert!(cell.passes.discharge_custody_destroys(DATABASE).await.unwrap().is_empty());
    vault.check_readable(group).await.expect("no reader could yet explain the key's absence, so it stays");
    assert_eq!(owed_destroys(&cell).await.len(), 1, "the destroy stays owed until the mark names its revocation");
}

/// An ended founder whose family owes the destroy of group `[6; 16]` at a revocation no masking mark will name, due by
/// `deadline`, with its log's end.
async fn an_ended_founder_owing_a_stuck_destroy(deadline: Timestamp) -> (Cell, rtdb_store::directory::log_ended::LogEnded, rtdb_unit_store::custody_due::OwedDestroy) {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "kept")).await.unwrap();
    drop(writer);
    cell.storage.owe_custody_destroy(DATABASE, DATABASE, [6; 16], u64::MAX, deadline).await.unwrap();
    let lineage = rtdb_unit_store::crypt::lineage_secrets::lineage_of(cell.store.as_ref(), DATABASE).await.unwrap();
    let ended = cell.end(DATABASE).await;
    (cell, ended, rtdb_unit_store::custody_due::OwedDestroy { lineage, origin: DATABASE, group: [6; 16] })
}

#[tokio::test]
async fn a_childs_disposal_does_not_wait_on_its_parents_owed_destroy_and_the_founders_last_disposal_does() {
    use rtdb_keys::lineage::{LineageSecret as _, LineageSecrets as _};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    cell.writer(CHILD, 1).await.flush_writer().park().await.unwrap();
    drop(parent);
    cell.storage.owe_custody_destroy(DATABASE, DATABASE, [6; 16], u64::MAX, Timestamp(i64::MAX)).await.unwrap();
    let lineage = rtdb_unit_store::crypt::lineage_secrets::lineage_of(cell.store.as_ref(), DATABASE).await.unwrap();

    Collector::over(cell.passes.storage()).dispose(cell.end(CHILD).await).await.expect("the child's disposal waits on no destroy it did not originate");
    let mut progress = Reclamation::over(cell.passes.storage()).collect_disposed(CHILD).await.unwrap();
    for _ in 0..8 {
        if progress == rtdb_erasure::DisposalProgress::Gone { break; }
        progress = Reclamation::over(cell.passes.storage()).collect_disposed(CHILD).await.unwrap();
    }
    assert_eq!(progress, rtdb_erasure::DisposalProgress::Gone);

    let refused = Collector::over(cell.passes.storage()).dispose(cell.end(DATABASE).await).await.unwrap_err();
    assert_eq!(refused.code, rtdb_erasure::DISPOSAL_AWAITS_DESTROY, "the family's last disposal waits on every owed destroy");
    cell.storage.families().of(*DATABASE.as_bytes()).lineage_secret().await.expect("the lineage key outlives the owed destroy");

    rtdb_unit_store::custody_due::discharged(cell.store.as_ref(), rtdb_unit_store::custody_due::OwedDestroy { lineage, origin: DATABASE, group: [6; 16] })
        .await.unwrap();
    let mut progress = Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap();
    for _ in 0..8 {
        if progress == rtdb_erasure::DisposalProgress::Gone { break; }
        progress = Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap();
    }
    assert_eq!(progress, rtdb_erasure::DisposalProgress::Gone);
}

async fn stored_keys(cell: &Cell) -> std::collections::BTreeSet<rtdb_store::key::ObjectKey> {
    rtdb_store::ObjectStore::list(cell.store.as_ref(), None).await.unwrap().into_iter().map(|object| object.key).collect()
}

#[tokio::test]
async fn a_disposal_whose_family_owes_a_destroy_deletes_nothing_and_defers() {
    let (cell, ended, _) = an_ended_founder_owing_a_stuck_destroy(Timestamp(i64::MAX)).await;
    let before = stored_keys(&cell).await;
    let refused = Collector::over(cell.passes.storage()).dispose(ended).await.unwrap_err();
    assert_eq!((refused.code.as_str(), refused.category), (rtdb_erasure::DISPOSAL_AWAITS_DESTROY, rtdb_value::error::AnomalyCategory::Busy));
    let refused = Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap_err();
    assert_eq!(refused.code, rtdb_erasure::DISPOSAL_AWAITS_DESTROY);
    let after = stored_keys(&cell).await;
    assert!(before.is_subset(&after), "nothing was deleted: {:?}", before.difference(&after).collect::<Vec<_>>());
    rtdb_unit_store::crypt::lineage_secrets::lineage_of(cell.store.as_ref(), DATABASE).await.expect("the birth record that finds the lineage key stays");
    assert_eq!(owed_destroys(&cell).await.len(), 1);
}

#[tokio::test]
async fn a_disposal_deferred_on_an_owed_destroy_raises_an_incident_within_the_margin_of_its_deadline() {
    use rtdb_maintenance::gc::erasure_incidents;
    let deadline = Timestamp(1_000_000_000_000_000);
    let (cell, ended, _) = an_ended_founder_owing_a_stuck_destroy(deadline).await;
    let margin = i64::try_from(Duration::from_secs(7 * 24 * 60 * 60).as_micros()).unwrap();
    let paging_from = deadline.0 - margin;

    cell.time_witnesses.sign(&[(paging_from - 2, paging_from - 1)]);
    let before = erasure_incidents::disposal_awaits_destroy();
    assert_eq!(Collector::over(cell.passes.storage()).dispose(ended).await.unwrap_err().code, rtdb_erasure::DISPOSAL_AWAITS_DESTROY);
    assert_eq!(erasure_incidents::disposal_awaits_destroy(), before, "a deferral clear of the margin waits without paging");
    cell.time_witnesses.sign(&[(paging_from, paging_from + 1)]);
    assert_eq!(Collector::over(cell.passes.storage()).dispose(ended).await.unwrap_err().code, rtdb_erasure::DISPOSAL_AWAITS_DESTROY);
    assert!(erasure_incidents::disposal_awaits_destroy() > before, "a deferral within the margin of the deadline pages");
}

#[tokio::test]
async fn a_dropped_databases_unfinished_disposal_pages_only_within_the_margin_of_the_drops_deadline() {
    use rtdb_maintenance::gc::erasure_incidents;
    let (cell, ended, _) = an_ended_founder_owing_a_stuck_destroy(Timestamp(i64::MAX)).await;
    assert_eq!(Collector::over(cell.passes.storage()).dispose(ended).await.unwrap_err().code, rtdb_erasure::DISPOSAL_AWAITS_DESTROY);
    let unreadable_by = Timestamp(1_000_000_000_000_000);
    let margin = i64::try_from(Duration::from_secs(7 * 24 * 60 * 60).as_micros()).unwrap();
    let paging_from = unreadable_by.0 - margin;

    cell.time_witnesses.sign(&[(paging_from - 2, paging_from - 1)]);
    let before = erasure_incidents::drop_unreadable_late();
    assert!(!Collector::over(cell.passes.storage()).page_unfinished_drop(DATABASE, Some(unreadable_by)).await);
    assert_eq!(erasure_incidents::drop_unreadable_late(), before, "an unfinished disposal clear of the margin waits without paging");
    cell.time_witnesses.sign(&[(paging_from, paging_from + 1)]);
    assert!(Collector::over(cell.passes.storage()).page_unfinished_drop(DATABASE, Some(unreadable_by)).await);
    assert!(erasure_incidents::drop_unreadable_late() > before, "an unfinished disposal within the margin of the drop's deadline pages");
}

#[tokio::test]
async fn a_dropped_databases_unfinished_disposal_whose_drop_register_is_unreadable_pages_whatever_the_time() {
    use rtdb_maintenance::gc::erasure_incidents;
    let (cell, ended, _) = an_ended_founder_owing_a_stuck_destroy(Timestamp(i64::MAX)).await;
    assert_eq!(Collector::over(cell.passes.storage()).dispose(ended).await.unwrap_err().code, rtdb_erasure::DISPOSAL_AWAITS_DESTROY);
    cell.time_witnesses.sign(&[(0, 1)]);
    let before = erasure_incidents::drop_unreadable_late();
    assert!(Collector::over(cell.passes.storage()).page_unfinished_drop(DATABASE, None).await);
    assert!(erasure_incidents::drop_unreadable_late() > before, "an unread deadline cannot be judged clear of the margin");
}

#[tokio::test]
async fn a_disposal_deferred_on_an_owed_destroy_completes_once_the_destroy_is_discharged() {
    let (cell, ended, stuck) = an_ended_founder_owing_a_stuck_destroy(Timestamp(i64::MAX)).await;
    assert_eq!(Collector::over(cell.passes.storage()).dispose(ended).await.unwrap_err().code, rtdb_erasure::DISPOSAL_AWAITS_DESTROY);
    rtdb_unit_store::custody_due::discharged(cell.store.as_ref(), stuck).await.unwrap();
    let mut progress = Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap();
    for _ in 0..8 {
        if progress == rtdb_erasure::DisposalProgress::Gone { break; }
        progress = Reclamation::over(cell.passes.storage()).collect_disposed(DATABASE).await.unwrap();
    }
    assert_eq!(progress, rtdb_erasure::DisposalProgress::Gone);
    assert_eq!(rtdb_unit_store::crypt::lineage_secrets::lineage_of(cell.store.as_ref(), DATABASE).await.unwrap_err().code, "rtdb/lineage-unresolved");
}

/// `DATABASE` with one row rooted at the root its declared-loss successor `CHILD` is born on, and `DATABASE`'s writer.
async fn a_lost_database_and_its_successor() -> (Cell, MultiDatabase, rtdb_value::coord::TimedCut) {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut lost = cell.writer(DATABASE, 1).await;
    lost.writes().transact(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = lost.forks().retained_root(None).await.unwrap();
    lost.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    cell.loss_successor(DATABASE, at, root).await;
    let birth = cell.reader(CHILD).await.head().cut();
    (cell, lost, birth)
}

/// Roots `CHILD`, the successor, on a root of its own, and closes the fork edge its birth opened.
async fn root_the_successor(cell: &Cell) {
    let mut successor = cell.writer(CHILD, 1).await;
    successor.writes().transact(&put(3, 3, "successor")).await.unwrap();
    successor.forks().retained_root(None).await.unwrap();
    successor.flush_writer().park().await.unwrap();
    Reclamation::over(cell.passes.storage()).close_fork_edge(&cell.logs.observer(DATABASE), CHILD).await.unwrap();
}

#[tokio::test]
async fn a_released_lost_database_loses_the_files_only_it_reached_and_its_successor_reads_its_birth_cut() {
    let (cell, mut lost, birth) = a_lost_database_and_its_successor().await;
    let shared = stored_keys(&cell).await;
    lost.writes().transact(&put(2, 2, "only the lost database")).await.unwrap();
    lost.forks().retained_root(None).await.unwrap();
    lost.flush_writer().park().await.unwrap();
    let only_lost: std::collections::BTreeSet<_> = stored_keys(&cell).await.difference(&shared)
        .filter(|key| key.as_str().starts_with("catalog/") || key.as_str().starts_with("~objects/")).cloned().collect();
    assert!(!only_lost.is_empty(), "the lost database's last root reaches files of its own");
    let reached: std::collections::BTreeSet<_> = shared.iter()
        .filter(|key| key.as_str().starts_with("~objects/")).cloned().collect();
    assert!(!reached.is_empty(), "the successor is born on the lost database's published files");

    let refused = Reclamation::over(cell.passes.storage()).release_lost(lost_to(DATABASE, CHILD)).await.unwrap_err();
    assert_eq!(refused.code, rtdb_erasure::LOSS_SUCCESSOR_UNROOTED, "no release before the successor has a root of its own");
    assert!(!rtdb_unit_store::disposal::released(cell.store.as_ref(), DATABASE).await.unwrap());

    root_the_successor(&cell).await;
    Reclamation::over(cell.passes.storage()).release_lost(lost_to(DATABASE, CHILD)).await.unwrap();
    assert!(!rtdb_unit_store::root_registry::has_registered_root(cell.store.as_ref(), DATABASE).await.unwrap(), "the lost database's roots are deregistered");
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

#[tokio::test]
async fn a_released_loss_is_collected_when_its_last_child_leaves_the_lineage() {
    let (cell, mut lost, _) = a_lost_database_and_its_successor().await;
    lost.flush_writer().park().await.unwrap();
    root_the_successor(&cell).await;
    let store = cell.store.as_ref();
    let reclamation = Reclamation::over(cell.passes.storage());
    let witness = lost_to(DATABASE, CHILD);
    let retry = [7; 32];
    rtdb_unit_store::receipt_seals::record_restore(cell.units().as_ref(), "test", DATABASE, &retry, bytes::Bytes::from_static(b"seal"))
        .await.unwrap();

    reclamation.release_lost(witness).await.unwrap();
    assert!(rtdb_unit_store::disposal::released(store, DATABASE).await.unwrap());
    assert_eq!(rtdb_unit_store::crypt::lineage_secrets::lineage_of(store, CHILD).await.unwrap(), DATABASE);
    assert_eq!(reclamation.lost_predecessor(CHILD).await.unwrap(), Some(DATABASE));
    assert_eq!(visible_docs(&cell.reader(CHILD).await).await, 2);
    assert!(rtdb_unit_store::receipt_seals::restore(store, "test", DATABASE, &retry).await.unwrap().is_some());

    Collector::over(cell.passes.storage()).dispose(cell.end(CHILD).await).await.unwrap();
    assert_eq!(reclamation.collect_disposed(CHILD).await.unwrap(), DisposalProgress::Gone);
    assert!(database_id_objects(&cell, DATABASE).await.is_empty());
    assert!(listed(&cell, &format!("lineage/{}", DATABASE.simple())).await.is_empty());
    assert!(rtdb_unit_store::receipt_seals::restore(store, "test", DATABASE, &retry).await.unwrap().is_none());
    assert_eq!(rtdb_unit_store::crypt::lineage_secrets::lineage_of(store, DATABASE).await.unwrap_err().code, "rtdb/lineage-unresolved");
    assert!(!rtdb_unit_store::disposal::released(store, DATABASE).await.unwrap());
    assert!(!cell.storage.disposed(DATABASE).await.unwrap());
    assert_eq!(reclamation.release_lost(witness).await.unwrap(), Collected::default());
}

#[tokio::test]
async fn a_disposal_retries_the_released_predecessor_while_a_fork_edge_keeps_it() {
    let (cell, mut lost, _) = a_lost_database_and_its_successor().await;
    lost.flush_writer().park().await.unwrap();
    root_the_successor(&cell).await;
    let store = cell.store.as_ref();
    let reclamation = Reclamation::over(cell.passes.storage());
    reclamation.release_lost(lost_to(DATABASE, CHILD)).await.unwrap();
    let pending = Uuid::from_u128(42);
    rtdb_unit_store::crypt::lineage::open_edge(store, DATABASE, pending, 0, None).await.unwrap();

    Collector::over(cell.passes.storage()).dispose(cell.end(CHILD).await).await.unwrap();
    assert!(matches!(reclamation.collect_disposed(CHILD).await.unwrap(), DisposalProgress::Remaining { .. }));
    assert_eq!(reclamation.lost_predecessor(CHILD).await.unwrap(), Some(DATABASE));
    assert!(rtdb_unit_store::disposal::released(store, DATABASE).await.unwrap());

    rtdb_unit_store::crypt::lineage::close_edge(store, DATABASE, pending).await.unwrap();
    assert_eq!(reclamation.collect_disposed(CHILD).await.unwrap(), DisposalProgress::Gone);
    assert!(!rtdb_unit_store::disposal::released(store, DATABASE).await.unwrap());
    assert_eq!(reclamation.lost_predecessor(CHILD).await.unwrap(), None);
}

#[tokio::test]
async fn dropping_an_unrooted_loss_successor_releases_and_collects_its_predecessor() {
    let (cell, mut lost, _) = a_lost_database_and_its_successor().await;
    lost.flush_writer().park().await.unwrap();
    Reclamation::over(cell.passes.storage()).close_fork_edge(&cell.logs.observer(DATABASE), CHILD).await.unwrap();
    let store = cell.store.as_ref();
    assert!(!rtdb_unit_store::root_registry::has_registered_root(store, CHILD).await.unwrap());
    let dropped = cell.end(CHILD).await;
    let reclamation = Reclamation::over(cell.passes.storage());
    reclamation.release_lost_to_dropped(lost_to(DATABASE, OTHER), dropped).await.unwrap();
    assert!(!rtdb_unit_store::disposal::released(store, DATABASE).await.unwrap());

    reclamation.release_lost_to_dropped(lost_to(DATABASE, CHILD), dropped).await.unwrap();
    assert!(rtdb_unit_store::disposal::released(store, DATABASE).await.unwrap());
    Collector::over(cell.passes.storage()).dispose(dropped).await.unwrap();
    assert_eq!(reclamation.collect_disposed(CHILD).await.unwrap(), DisposalProgress::Gone);
    assert!(database_id_objects(&cell, DATABASE).await.is_empty());
    assert!(!rtdb_unit_store::disposal::released(store, DATABASE).await.unwrap());
}

#[tokio::test]
async fn a_release_whose_family_owes_a_destroy_releases_nothing_and_defers() {
    let (cell, lost, _) = a_lost_database_and_its_successor().await;
    drop(lost);
    root_the_successor(&cell).await;
    cell.storage.owe_custody_destroy(DATABASE, DATABASE, [6; 16], u64::MAX, Timestamp(i64::MAX)).await.unwrap();
    let before = stored_keys(&cell).await;
    let refused = Reclamation::over(cell.passes.storage()).release_lost(lost_to(DATABASE, CHILD)).await.unwrap_err();
    assert_eq!((refused.code.as_str(), refused.category), (rtdb_erasure::DISPOSAL_AWAITS_DESTROY, rtdb_value::error::AnomalyCategory::Busy));
    assert!(!rtdb_unit_store::disposal::released(cell.store.as_ref(), DATABASE).await.unwrap());
    assert!(rtdb_unit_store::root_registry::has_registered_root(cell.store.as_ref(), DATABASE).await.unwrap(), "its roots stay registered while it owes");
    let after = stored_keys(&cell).await;
    assert!(before.is_subset(&after), "nothing was deleted: {:?}", before.difference(&after).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_release_that_stopped_after_its_marker_deregisters_the_lost_roots_on_retry() {
    let (cell, lost, _) = a_lost_database_and_its_successor().await;
    drop(lost);
    root_the_successor(&cell).await;
    rtdb_unit_store::disposal::loss_released(DATABASE).unwrap().write(cell.store.as_ref(), bytes::Bytes::new()).await.unwrap();
    assert!(rtdb_unit_store::root_registry::has_registered_root(cell.store.as_ref(), DATABASE).await.unwrap(), "the stop left its roots registered");
    Reclamation::over(cell.passes.storage()).release_lost(lost_to(DATABASE, CHILD)).await.unwrap();
    assert!(!rtdb_unit_store::root_registry::has_registered_root(cell.store.as_ref(), DATABASE).await.unwrap(), "the retry finishes the release");
}

async fn owed_destroys(cell: &Cell) -> Vec<rtdb_store::StoredObject> {
    rtdb_store::ObjectStore::list(cell.store.as_ref(), Some(&rtdb_store::key::ObjectKey::new("collection/custody-due").unwrap())).await.unwrap()
}

/// A parent with custody group `[5; 16]` and rows, and the fork child of its retained root.
async fn custody_after_a_fork() -> (Cell, MultiDatabase, MultiDatabase, Vec<u8>) {
    let group = [5; 16];
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await.with_row_custody().unwrap();
    parent.token_authority().custody_vault().create(group).await.unwrap();
    parent.apply_transaction(&request(5, Op::CreateCustodyGroup { group })).await.unwrap();
    parent.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
    let sealed = parent.token_authority().custody_vault().seal(group, [9; 32], b"protected").await.unwrap();
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let child = cell.writer(CHILD, 1).await.with_row_custody().unwrap();
    (cell, parent, child, sealed)
}

fn custody_vault(writer: &MultiDatabase) -> rtdb_unit_store::crypt::CustodyVault {
    writer.token_authority().custody_vault().with_origins(writer.head().meta.custody_origins())
}

#[tokio::test]
async fn a_fork_child_reads_the_custody_rows_it_inherits_under_its_parents_key() {
    let (_cell, _parent, child, sealed) = custody_after_a_fork().await;
    let opened = custody_vault(&child).open([5; 16], [9; 32], &sealed).await.unwrap();
    assert_eq!(&opened.bytes[..], b"protected");
}

#[tokio::test]
async fn a_childs_revocation_of_an_inherited_group_drops_its_own_copies_and_leaves_the_parents_key() {
    use rtdb_maintenance::jobs::JobBuilder;

    let group = [5; 16];
    let (cell, parent, mut child, sealed) = custody_after_a_fork().await;
    child.apply_transaction(&put(2, 2, "child")).await.unwrap();
    child.flush_writer().flush().await.unwrap().expect("live rows are due");
    let inventory_sha256 = child.head().meta.custody_inventory(group).unwrap().sha256;
    child.apply_transaction(&request(6, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();
    assert!(!child.head().meta.custody_group_live(group).unwrap(), "the child's reads refuse the group's rows at once");

    child.forks().retained_root(None).await.unwrap();
    assert!(child.erasure_work().reclaim_keys().await.unwrap().custody_groups.is_empty(), "the child does not own the key");
    assert_eq!(&custody_vault(&parent).open(group, [9; 32], &sealed).await.unwrap().bytes[..], b"protected");
    assert!(parent.head().meta.custody_group_live(group).unwrap());

    let revoked = |writer: &MultiDatabase| {
        let catalog = Arc::clone(&writer.state().transactions.head().catalog);
        async move {
            let tries = catalog.tries(&table()).await.unwrap();
            (tries.revoked().iter().filter(|revoked| **revoked).count(), tries.files().len())
        }
    };
    let (tainted, files) = revoked(&child).await;
    assert!(tainted > 0, "the revocation taints the child's files that may hold the group's rows");
    assert!(tainted < files, "the child's own file, of no protected row, is not tainted");
    assert_eq!(child.head().meta.revoked_inherited_custody().collect::<Vec<_>>(), [group]);
    let worker = crate::domain::DomainJobs(&cell.storage);
    let cancellation = tokio_util::sync::CancellationToken::new();
    for request in cell.storage.compaction_requests(CHILD, child.flush_read().job_root().unwrap()).await.unwrap() {
        if let Some(built) = worker.build(&request, &cancellation).await.unwrap() {
            child.flush_writer().accept_job(&request, rtdb_maintenance::jobs::JobReply::Built(built)).await.unwrap();
        }
    }
    assert_eq!(revoked(&child).await.0, 0, "the rewrite wrote the group's versions in the child's files as deletes");
}

#[tokio::test]
async fn a_parents_revocation_after_the_fork_hides_the_childs_unplaced_rows_and_the_childs_rewrite_drops_them() {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};

    const CLEAR: &str = "x-ancestor-revoked-clear-9b04d2e6";
    let group = [5; 16];
    let (cell, mut parent, mut child, sealed) = custody_after_a_fork().await;
    let mut protected = put(7, 7, CLEAR);
    let Op::Put { rows, .. } = &mut protected.ops[0] else { unreachable!() };
    rows[0].custody_group = Some(group);
    rows[0].protected_columns = vec!["sealed".into()];
    rows[0].custody_payload = Some(rtdb_format::protected_row::CustodyPayload { binding: [9; 32], envelope: sealed });
    child.apply_transaction(&protected).await.unwrap();
    child.flush_writer().flush().await.unwrap().expect("live rows are due");
    assert_eq!(visible_docs(&child).await, 2, "the inherited row and the child's own");
    let units = cell.units();
    let holds_clear = |writer: &MultiDatabase| {
        let catalog = Arc::clone(&writer.state().transactions.head().catalog);
        let units = Arc::clone(&units);
        async move {
            let mut held = false;
            for file in catalog_files(&catalog).await {
                let bytes = units.read_object(&file, ObjectRead::Whole).await.unwrap();
                held |= bytes.windows(CLEAR.len()).any(|window| window == CLEAR.as_bytes());
            }
            held
        }
    };
    assert!(holds_clear(&child).await, "the child's flushed file holds the row's clear column");

    let inventory_sha256 = parent.head().meta.custody_inventory(group).unwrap().sha256;
    parent.apply_transaction(&request(8, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();
    cell.past_lease();
    child.erasure_work().refresh_ledgers().await.unwrap();
    assert_eq!(visible_docs(&child).await, 1, "the child reads its row of the revoked group as absent before any job");
    assert!(child.erasure().revocation_owed(), "the child owes the revocation of the group its fold holds live");

    child.erasure_work().reclaim_keys().await.unwrap();
    assert!(!child.head().meta.custody_group_live(group).unwrap(), "the child revoked the group in its own fold");
    assert!(!child.erasure().revocation_owed());
    child.forks().retained_root(None).await.unwrap();
    let worker = crate::domain::DomainJobs(&cell.storage);
    let cancellation = tokio_util::sync::CancellationToken::new();
    for request in cell.storage.compaction_requests(CHILD, child.flush_read().job_root().unwrap()).await.unwrap() {
        if let Some(built) = worker.build(&request, &cancellation).await.unwrap() {
            child.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap();
        }
    }
    assert!(!holds_clear(&child).await, "the child's rewrite wrote the group's version as a delete");
    assert_eq!(visible_docs(&child).await, 1);
}

#[tokio::test]
async fn a_parked_child_discovers_its_parents_revocation_on_reopen_and_rewrites_its_rows() {
    use rtdb_store::directory::obligations::ObligationReason;
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};

    const CLEAR: &str = "x-parked-revoked-clear-51c8e0a3";
    let group = [5; 16];
    let (cell, mut parent, mut child, sealed) = custody_after_a_fork().await;
    let due = Arc::new(DueItems::default());
    parent.options.obligation_sink = Some(due.clone());
    let mut protected = put(7, 7, CLEAR);
    let Op::Put { rows, .. } = &mut protected.ops[0] else { unreachable!() };
    rows[0].custody_group = Some(group);
    rows[0].protected_columns = vec!["sealed".into()];
    rows[0].custody_payload = Some(rtdb_format::protected_row::CustodyPayload { binding: [9; 32], envelope: sealed });
    child.apply_transaction(&protected).await.unwrap();
    let parked = child.flush_writer().park().await.unwrap();
    assert!(owed(&parked.obligations.obligations, ObligationReason::Revoke).is_none());

    let inventory_sha256 = parent.head().meta.custody_inventory(group).unwrap().sha256;
    parent.apply_transaction(&request(8, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();
    assert!(custody_vault(&parent).destroyed(group).await.unwrap());
    assert_eq!(parent.erasure_work().reclaim_keys().await.unwrap(), crate::ReclaimedKeys::default());
    assert!(due.due(CHILD, ObligationReason::Revoke).is_none());

    let mut child = cell.writer(CHILD, 2).await.with_row_custody().unwrap();
    assert!(custody_vault(&child).destroyed(group).await.unwrap());
    assert_eq!(visible_docs(&child).await, 1);
    assert!(owed(&child.erasure().obligations().await.unwrap().obligations, ObligationReason::Revoke).is_some());
    child.erasure_work().reclaim_keys().await.unwrap();
    assert!(!child.head().meta.custody_group_live(group).unwrap());
    assert!(owed(&child.erasure().obligations().await.unwrap().obligations, ObligationReason::Revoke).is_none());
    child.forks().retained_root(None).await.unwrap();
    let worker = crate::domain::DomainJobs(&cell.storage);
    let cancellation = tokio_util::sync::CancellationToken::new();
    for request in cell.storage.compaction_requests(CHILD, child.flush_read().job_root().unwrap()).await.unwrap() {
        if let Some(built) = worker.build(&request, &cancellation).await.unwrap() {
            child.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap();
        }
    }
    let units = cell.units();
    let catalog = Arc::clone(&child.state().transactions.head().catalog);
    for file in catalog_files(&catalog).await {
        let bytes = units.read_object(&file, ObjectRead::Whole).await.unwrap();
        assert!(!bytes.windows(CLEAR.len()).any(|window| window == CLEAR.as_bytes()), "{file:?} holds the revoked row's clear column");
    }
    assert_eq!(visible_docs(&child).await, 1);
}

#[tokio::test]
async fn an_idle_childs_obligations_list_no_revocation_record_until_it_refreshes_its_ledgers() {
    use rtdb_store::directory::obligations::ObligationReason;
    let group = [5; 16];
    let (cell, mut parent, mut child, _) = custody_after_a_fork().await;
    let lists = || cell.ledger_lists();
    let due = Arc::new(DueItems::default());
    parent.options.obligation_sink = Some(due.clone());
    child.erasure().obligations().await.unwrap();
    let idle = lists();
    for _ in 0..10 {
        assert!(owed(&child.erasure().obligations().await.unwrap().obligations, ObligationReason::Revoke).is_none());
    }
    assert_eq!(lists() - idle, 0, "an idle child's obligations list no revocation record");

    let inventory_sha256 = parent.head().meta.custody_inventory(group).unwrap().sha256;
    parent.apply_transaction(&request(8, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();
    assert!(due.due(CHILD, ObligationReason::Revoke).is_none());
    let armed = lists();
    child.erasure_work().refresh_ledgers_now().await.unwrap();
    assert_eq!(lists() - armed, 1);
    let refreshed = lists();
    for _ in 0..10 {
        assert!(owed(&child.erasure().obligations().await.unwrap().obligations, ObligationReason::Revoke).is_some());
    }
    assert_eq!(lists() - refreshed, 0);
}

#[tokio::test]
async fn a_revoked_groups_plain_put_leaves_no_clear_column_in_the_files_once_rewritten() {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};

    const CLEAR: &str = "x-revoked-clear-3e8a51c7";
    let group = [5; 16];
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await.with_row_custody().unwrap();
    writer.token_authority().custody_vault().create(group).await.unwrap();
    writer.apply_transaction(&request(1, Op::CreateCustodyGroup { group })).await.unwrap();
    let sealed = writer.token_authority().custody_vault().seal(group, [9; 32], b"protected").await.unwrap();
    let mut protected = put(2, 1, CLEAR);
    let Op::Put { rows, .. } = &mut protected.ops[0] else { unreachable!() };
    rows[0].custody_group = Some(group);
    rows[0].protected_columns = vec!["sealed".into()];
    rows[0].custody_payload = Some(rtdb_format::protected_row::CustodyPayload { binding: [9; 32], envelope: sealed });
    writer.apply_transaction(&protected).await.unwrap();
    writer.apply_transaction(&put(3, 2, "kept")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let units = cell.units();
    let holds_clear = |writer: &MultiDatabase| {
        let catalog = Arc::clone(&writer.state().transactions.head().catalog);
        let units = Arc::clone(&units);
        async move {
            let mut held = false;
            for file in catalog_files(&catalog).await {
                let bytes = units.read_object(&file, ObjectRead::Whole).await.unwrap();
                held |= bytes.windows(CLEAR.len()).any(|window| window == CLEAR.as_bytes());
            }
            held
        }
    };
    assert!(holds_clear(&writer).await, "the flushed file holds the row's clear column");

    let inventory_sha256 = writer.head().meta.custody_inventory(group).unwrap().sha256;
    writer.apply_transaction(&request(4, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();
    writer.forks().retained_root(None).await.unwrap();
    let worker = crate::domain::DomainJobs(&cell.storage);
    let cancellation = tokio_util::sync::CancellationToken::new();
    for request in cell.storage.compaction_requests(DATABASE, writer.flush_read().job_root().unwrap()).await.unwrap() {
        if let Some(built) = worker.build(&request, &cancellation).await.unwrap() {
            writer.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap();
        }
    }
    assert!(!holds_clear(&writer).await, "the erasure rewrite wrote the group's version as a delete");
    assert_eq!(visible_docs(&writer).await, 1);
}

#[tokio::test]
async fn a_put_if_absent_writes_over_a_revoked_groups_plain_put() {
    let group = [5; 16];
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await.with_row_custody().unwrap();
    writer.token_authority().custody_vault().create(group).await.unwrap();
    writer.apply_transaction(&request(1, Op::CreateCustodyGroup { group })).await.unwrap();
    let sealed = writer.token_authority().custody_vault().seal(group, [9; 32], b"protected").await.unwrap();
    let mut protected = put(2, 1, "revoked");
    let Op::Put { rows, .. } = &mut protected.ops[0] else { unreachable!() };
    rows[0].custody_group = Some(group);
    rows[0].protected_columns = vec!["sealed".into()];
    rows[0].custody_payload = Some(rtdb_format::protected_row::CustodyPayload { binding: [9; 32], envelope: sealed });
    writer.apply_transaction(&protected).await.unwrap();
    let inventory_sha256 = writer.head().meta.custody_inventory(group).unwrap().sha256;
    writer.apply_transaction(&request(3, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();

    let mut fresh = put(4, 1, "fresh");
    let Op::Put { rows, if_absent, .. } = &mut fresh.ops[0] else { unreachable!() };
    *if_absent = true;
    rows[0].cells = StructFields::from([("fresh".into(), TxCell::Value(Value::Bool(true)))]);
    writer.apply_transaction(&fresh).await.unwrap();
    assert_eq!(present_at(&writer, writer.head().cut(), "fresh").await, 1);
}

#[tokio::test]
async fn a_parents_revocation_leaves_no_fork_descendant_able_to_read_what_it_inherited() {
    const GRANDCHILD: Uuid = Uuid::from_u128(0x523456789abcdef0123456789abcdef0);
    let group = [5; 16];
    let (cell, mut parent, mut child, sealed) = custody_after_a_fork().await;
    let (child_at, child_root) = child.forks().retained_root(None).await.unwrap();
    child.forks().fork(rtdb_value::lineage::LineageDbId(GRANDCHILD), child_at).await.unwrap();
    cell.child_for(GRANDCHILD, CHILD, child_at, child_root).await;
    let grandchild = cell.writer(GRANDCHILD, 1).await.with_row_custody().unwrap();
    assert_eq!(&custody_vault(&grandchild).open(group, [9; 32], &sealed).await.unwrap().bytes[..], b"protected");

    let inventory_sha256 = parent.head().meta.custody_inventory(group).unwrap().sha256;
    parent.apply_transaction(&request(6, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();
    for descendant in [&child, &grandchild] {
        let refused = custody_vault(descendant).open(group, [9; 32], &sealed).await.err().expect("the descendant refuses the revoked key");
        assert_eq!(refused.code, "rtdb/erased-under-view");
    }
}

#[test]
fn a_log_format_floor_above_this_node_redirects() {
    let above = u64::from(rtdb_format::FORMAT_VERSION) + 1;
    let refusal = rtdb_fold_persisted::catalog::roots::FormatFloor::require(above).unwrap_err();
    assert_eq!(rtdb_fold_persisted::catalog::roots::InstallRefusal::of(&refusal).map(rtdb_fold_persisted::catalog::roots::InstallRefusal::code), Some("rtdb.fold/format-unsupported"));
    assert_eq!(refusal.context.get("format-floor"), Some(&above.into()));
    assert!(rtdb_fold_persisted::catalog::roots::FormatFloor::require(u64::MAX).is_err(), "a floor past u32 is above every build");
    assert!(rtdb_fold_persisted::catalog::roots::FormatFloor::require(rtdb_format::FORMAT_VERSION.into()).is_ok());
}

#[tokio::test]
async fn an_accepted_format_floor_reaches_the_root() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let version = u64::from(rtdb_format::FORMAT_VERSION);
    let epoch = writer.authority().unwrap();
    writer.writes().append_control(epoch, Record::FormatFloor { version }).await.unwrap();
    writer.forks().retained_root(None).await.unwrap();
    let reader = cell.reader(DATABASE).await;
    assert_eq!(u64::from(reader.head().meta.format_floor()), version);
}

fn ttl(key: u8, micros: u64) -> Transact {
    request(key, Op::Declare { table: table(), change: rtdb_tx::transact::Declaration::Ttl(Some(micros)) })
}

#[tokio::test]
async fn writer_and_follower_evict_the_same_definitions_from_the_folded_floor_whatever_the_clock() {
    let limits = rtdb_fold_persisted::meta::FoldMetaLimits { definitions_per_table: 2, ..Default::default() };
    let cell = Cell::with_fold_meta_limits(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 }, limits);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    let mut key = 0u8;
    for round in 1..=5u64 {
        key += 1;
        let declared = writer.apply_transaction(&ttl(key, round * 1_000_000)).await.unwrap();
        assert!(matches!(declared.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then), "{declared:?}");
        // The roots after each definition raise the folded floor past it, so the next definition may evict its predecessor.
        for _ in 0..2 {
            key += 1;
            writer.apply_transaction(&put(key, i64::from(key), "flushed")).await.unwrap();
            writer.flush_writer().flush().await.unwrap().expect("live rows are due");
        }
    }
    let floor = writer.history_floor();
    let head = writer.head();
    assert_eq!(head.meta.definition_at(&table(), floor).and_then(|definition| definition.ttl_micros), Some(5_000_000),
        "a read at the floor resolves the definition in force there");

    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.history_floor(), floor);
    assert_eq!(follower.head().image().unwrap().fold_digest().unwrap(), writer.head().image().unwrap().fold_digest().unwrap(),
        "a follower opened from the newest root folds the same image and the same definitions");

    let evicting = writer.apply_transaction(&ttl(key + 1, 6_000_000)).await.unwrap();
    assert!(matches!(evicting.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then), "{evicting:?}");
    cell.at(1_000_000_000_000);
    let error = writer.apply_transaction(&ttl(key + 2, 7_000_000)).await.unwrap_err();
    assert_eq!((error.category, error.code.as_str()), (AnomalyCategory::Busy, "rtdb/definition-history-full"),
        "no clock moves the floor: only published roots do");
    assert_eq!(writer.history_floor(), floor);
}

async fn tls_identity(authority: &Arc<rtdb_testkit::identity::FakeAuthority>, cell: &str) -> rtdb_identity::NodeIdentity {
    let subject = rtdb_identity::NodeSubject {
        node: rtdb_identity::NodeId(Uuid::new_v4()), scope: rtdb_identity::Scope::new(cell, "pool").unwrap(),
    };
    rtdb_identity::NodeIdentity::obtain(&authority.caller(subject), authority.trust(), std::time::SystemTime::now()).await.unwrap()
}

struct Workers(Vec<(rtdb_identity::NodeId, std::net::SocketAddr)>);
#[async_trait::async_trait]
impl crate::WorkerDirectory for Workers {
    async fn workers(&self, _: &crate::DomainId) -> Result<Vec<(rtdb_identity::NodeId, std::net::SocketAddr)>> { Ok(self.0.clone()) }
}

#[tokio::test]
async fn a_writer_reaches_a_worker_over_mutual_tls_and_a_peer_of_another_cell_is_refused() {
    use rtdb_identity::{Scope, admit_any, admit_pool};
    use rtdb_maintenance::jobs::{JobKind, JobReply, JobRequest, JobRoot};
    let cell = Cell::new();
    let authority = rtdb_testkit::identity::FakeAuthority::new(Arc::new(rtdb_identity::SystemClock), Duration::from_secs(3600), rtdb_identity::UrnSubjectCodec::rtdb()).unwrap();
    let (worker, db_writer, stranger) = (tls_identity(&authority, "cell").await, tls_identity(&authority, "cell").await,
        tls_identity(&authority, "other").await);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let workers = || Arc::new(Workers(vec![(worker.node(), listener.local_addr().unwrap())]));
    let (writer_jobs, stranger_jobs) = (
        crate::JobDispatcher::new(cell.storage.clone(), workers(), db_writer.client_config(admit_pool(Scope::new("cell", "pool").unwrap())).unwrap()),
        crate::JobDispatcher::new(cell.storage.clone(), workers(), stranger.client_config(admit_any()).unwrap()),
    );
    let cancellation = tokio_util::sync::CancellationToken::new();
    let served = tokio::spawn({
        let (storage, cancellation) = (cell.storage.clone(), cancellation.clone());
        let tls = worker.server_config(admit_pool(Scope::new("cell", "pool").unwrap())).unwrap();
        async move { storage.serve_jobs(listener, tls, cancellation).await }
    });
    let request = JobRequest {
        database_id: *DATABASE.as_bytes(), root: JobRoot::covering(1, 1, [0; 32], Timestamp::MIN, 1),
        ledger: rtdb_fold_core::erase_mask::LedgerMark::default(), job: JobKind::Compaction { table: table(), output: "unplanned".into() },
    };
    assert!(matches!(writer_jobs.dispatch(request.clone()).await.unwrap(), Some(JobReply::NotOffered)),
        "the worker answers a writer of its cell");
    assert!(stranger_jobs.dispatch(request).await.unwrap().is_none(), "the worker refuses a peer of another cell");
    cancellation.cancel();
    served.await.unwrap().unwrap();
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
    let request = cell.storage.artefact_requests(DATABASE, root, &cancellation).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Artefact { kind, table: offered, .. }
            if kind == rtdb_columnar::object_keys::ENTITY_HISTORY_KIND && *offered == table()))
        .expect("the flushed trie lacks its entity history");
    let built = crate::domain::DomainJobs(&cell.storage).build(&request, &cancellation).await.unwrap()
        .expect("the root offers the artefact");
    assert!(built.is_derived(), "an artefact job publishes a derived file");
    assert_eq!(writer.flush_writer().accept_job(&request, JobReply::Built(built.clone())).await.unwrap(), Some(rtdb_fold_persisted::table_catalog::Decision::Applied));
    let again = writer.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap();
    assert!(again.as_ref().is_some_and(|decision| *decision != rtdb_fold_persisted::table_catalog::Decision::Applied), "{again:?}");
}

#[tokio::test]
async fn a_derived_job_reads_its_roots_definitions_through_the_read_law() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "defined")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");

    let root = writer.flush_read().job_root().expect("a published root");
    let value = cell.storage.root_partition(DATABASE, root, None).await.unwrap().expect("the root is held");
    value.head().expect("a job's partition has its root installed");
    value.read(value.snapshot()).expect("a definition read goes through the read law under the root");
}

#[tokio::test]
async fn a_derived_job_reads_its_roots_definitions_under_the_chains_erasures() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    writer.apply_transaction(&erase(2, 1)).await.unwrap();
    writer.apply_transaction(&put(3, 2, "kept")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();

    let root = writer.flush_read().job_root().expect("a published root");
    let value = cell.storage.root_partition(DATABASE, root, None).await.unwrap().expect("the root is held");
    let head = value.head().expect("a job's partition has its root installed");
    assert!(head.snapshot.lineage_erasures().subjects() > 0, "the job reads under the erase its ledger holds");
    value.read(value.snapshot()).expect("a definition read goes through the read law under the root");
}

fn owed(obligations: &[rtdb_store::directory::obligations::Obligation], reason: rtdb_store::directory::obligations::ObligationReason) -> Option<rtdb_log::Due> {
    obligations.iter().find(|obligation| obligation.reason == reason).map(|obligation| obligation.due)
}

#[tokio::test]
async fn a_node_that_cached_a_unit_reads_it_as_erased_within_a_key_lease_of_its_keyrings_retirement_on_another() {
    use rtdb_unit_store::keyrings::L_KEY;
    use rtdb_unit_store::{plaintext_cache::{PageLock, PlaintextCache, PlaintextCacheConfig}, unit_store::UnitStore};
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

    let raw: Arc<dyn rtdb_unit_store::ObjectStore> = cell.store.clone();
    let clock = Arc::new(rtdb_testkit::keyrings::ManualClock::default());
    let keyrings = Arc::new(UnitKeyrings::with_clock(Arc::clone(cell.keyrings.lineages()), clock.clone()));
    let config = PlaintextCacheConfig { memory_bytes: 1 << 20, spill: None, swap_encrypted: false };
    let cache = PlaintextCache::enable(&config, rtdb_budget::memory::MemoryBudget::new(1 << 20), Arc::new(Granted)).unwrap()
        .expect("the lock is granted");
    let node_b = UnitStore::new(Arc::clone(&raw), keyrings).with_plaintext_cache(Arc::clone(&cache));
    let rings = unit_rings(&cell).await;
    let (unit, ring) = rings.iter().find(|(name, _)| name.starts_with("~objects/")).expect("the flush sealed a data unit");
    let unit = rtdb_store::key::ObjectKey::new(unit.clone()).unwrap();
    node_b.read_object(&unit, ObjectRead::Whole).await.unwrap();
    assert!(cache.resident_bytes() > 0, "node B caches the plaintext under its lease of the keyring");

    cell.keyrings.retire(*ring).await.unwrap();
    assert!(node_b.read_object(&unit, ObjectRead::Whole).await.is_ok(), "within its lease node B still serves what it cached");
    clock.advance(L_KEY);
    assert_eq!(Anomaly::from(node_b.read_object(&unit, ObjectRead::Whole).await.unwrap_err()).code, "rtdb/unit-unreadable",
        "once its lease ends node B reads the retired keyring afresh and refuses the unit");
}

#[tokio::test]
async fn a_declared_loss_root_requires_a_lost_end_naming_it() {
    use rtdb_fold_persisted::placed_roots::{ColdRoot, ForkCut, ForkRoot};

    let cell = Cell::new();
    let fork = ForkRoot {
        parent: DATABASE, at: 7, root: [1; 32], cut: ForkCut::Head, depth: 1,
        window: rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW,
        birth_time: Timestamp(0), filtered: None, shared: None,
    };
    let ordinary = ColdRoot::Fork(fork.clone());
    let loss = ColdRoot::Fork(ForkRoot { cut: ForkCut::DeclaredLoss { lost: fork.parent }, ..fork });
    assert!(cell.storage.admits_cold_root(CHILD, &ordinary, None));
    assert!(!cell.storage.admits_cold_root(CHILD, &loss, None), "an aborted declaration leaves no lost End");
    assert!(cell.storage.admits_cold_root(CHILD, &loss, Some(CHILD)));
    assert!(!cell.storage.admits_cold_root(CHILD, &loss, Some(SIBLING)), "the End names another successor");
}


#[test]
fn a_committed_head_agrees_with_the_log_until_a_masking_record_passes_it() {
    use rtdb_log::segment_log::QuorumHead;
    let committed = 7;
    assert!(QuorumHead { head: 7, last_masking: 3 }.agrees_through(committed).unwrap());
    assert!(QuorumHead { head: 12, last_masking: 7 }.agrees_through(committed).unwrap(), "rows written past it");
    assert!(!QuorumHead { head: 12, last_masking: 8 }.agrees_through(committed).unwrap());
    let regressed = QuorumHead { head: 6, last_masking: 0 }.agrees_through(committed).unwrap_err();
    assert_eq!(regressed.code, "rtdb/log-regressed");
}

#[tokio::test]
async fn a_published_but_unrooted_file_survives_collection_until_a_root_covers_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "rooted")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let rooted = writer.state().root_publishes.clone().unwrap().1.root_publish.through.0;
    let file = rtdb_store::key::ObjectKey::new(format!("~objects/{}/{:016x}", Uuid::from_u128(7).simple(), 1)).unwrap();
    // Uploaded under a writer epoch that has since ended, so only the unrooted publication keeps it.
    let (keys, sealing) = writer.options.units.publication(rtdb_unit_store::upload_tags::WriterUploadTag::new(cell.store.clone(), DATABASE, Some(0)));
    sealing.put_unit(&rtdb_unit_store::unit_name::UnitName::new(file.clone()).unwrap(), rtdb_columnar::page_layout::ObjectForm::Opaque, bytes::Bytes::from_static(b"published")).await.unwrap();
    keys.publish().await.unwrap();
    rtdb_unit_store::unrooted::record(cell.store.as_ref(), DATABASE, rooted + 1, std::slice::from_ref(&file)).await.unwrap();

    collect_all(&cell).await;
    cell.at(10 + 60_000_005);
    collect_all(&cell).await;
    assert!(cell.store.read_object(&file, ObjectRead::Fresh).await.is_ok(), "no root reaches the publication's position yet");

    writer.apply_transaction(&put(2, 2, "past the publication")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    assert!(writer.state().root_publishes.clone().unwrap().1.root_publish.through.0 > rooted);
    collect_all(&cell).await;
    cell.at(10 + 2 * 60_000_005);
    collect_all(&cell).await;
    assert!(cell.store.read_object(&file, ObjectRead::Fresh).await.is_err(), "a root past the position names it or proves nothing does");
}

#[tokio::test]
async fn a_pending_edge_pins_the_parents_newest_root_by_name_whatever_the_registry_says() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.apply_transaction(&put(1, 1, "under the newest root")).await.unwrap();
    parent.flush_writer().flush().await.unwrap();
    let (at, root) = parent.fork_history().newest_retained_publish(None).map(|(_, through, root)| (through, root)).unwrap();
    rtdb_unit_store::crypt::lineage::open_edge(cell.store.as_ref(), DATABASE, COPY, 0, Some((at, root))).await.unwrap();
    rtdb_unit_store::root_registry::forget_roots(cell.store.as_ref(), DATABASE).await.unwrap();
    collect_all(&cell).await;
    cell.at(10 + 60_000_005);
    collect_all(&cell).await;

    cell.child(DATABASE, at, root).await;
    let mut child = cell.reader(CHILD).await;
    assert!(child.writes().tx_status(&[1; 16]).await.is_ok(), "the edge alone kept the root's files");
}

#[tokio::test]
async fn a_databases_newest_root_object_is_current_whatever_its_registry_holds() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "rooted")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let epoch = writer.authority().unwrap().epoch;
    rtdb_unit_store::root_registry::register_roots(cell.store.as_ref(), DATABASE, epoch.0, [], None, Vec::new(), 0).await.unwrap();
    let files = current_files(&writer).await;
    assert!(!files.is_empty());
    // Tagged as though an ended writer epoch had uploaded them, so only a current root keeps them.
    for file in &files {
        rtdb_unit_store::upload_tags::tag(cell.store.as_ref(), DATABASE, 0, file).await.unwrap();
    }

    collect_all(&cell).await;
    for file in &files {
        assert!(cell.store.read_object(file, ObjectRead::Whole).await.is_ok(), "{file} the newest root object reaches stays");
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

    let newest = rtdb_fold_persisted::placed_roots::newest_root(cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
    cell.store.delete(&rtdb_fold_persisted::placed_roots::root_key(DATABASE, newest.through).unwrap()).await.unwrap();
    let epoch = writer.authority().unwrap().epoch;
    rtdb_unit_store::root_registry::register_roots(cell.store.as_ref(), DATABASE, epoch.0, [], None, Vec::new(), 0).await.unwrap();
    assert!(rtdb_fold_persisted::placed_roots::newest_root(cell.store.as_ref(), DATABASE).await.unwrap().is_some_and(|root| root.through < newest.through));
    collect_all(&cell).await;

    for key in current {
        assert!(cell.store.read_object(&key, ObjectRead::Whole).await.is_ok(), "{key} the current root reaches survives a pass whose newest root object is stale");
    }
    writer.apply_transaction(&put(3, 3, "after the pass")).await.unwrap();
}

/// One fixed secret per database, as a key home gives each lineage its own.
struct Lineages(std::collections::BTreeMap<Uuid, [u8; 32]>);

struct Secret([u8; 32]);

impl rtdb_keys::lineage::LineageSecret for Secret {
    fn lineage_secret(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<[u8; 32]>> + Send + '_>> {
        Box::pin(async move { Ok(self.0) })
    }
}

impl rtdb_keys::lineage::LineageSecrets for Lineages {
    fn of(&self, database: [u8; 16]) -> Arc<dyn rtdb_keys::lineage::LineageSecret> {
        Arc::new(Secret(self.0[&Uuid::from_bytes(database)]))
    }
}

/// Whether `database`'s live rows hold `id` of `table()` under the iid `secret` derives.
fn holds_under(database: &MultiDatabase, secret: [u8; 32], id: i64) -> bool {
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
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();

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
    let store: Arc<dyn rtdb_unit_store::ObjectStore> =
        Arc::new(rtdb_unit_store::unit_store::UnitStore::new(cell.store.clone(), Arc::clone(&cell.keyrings)));
    let mut reached = Vec::new();
    let mut tops = Vec::new();
    for (db_id, secret) in secrets {
        cell.create(db_id).await;
        let mut writer = cell.writer(db_id, 1).await;
        writer.apply_transaction(&put(1, 1, "rooted")).await.unwrap();
        writer.flush_writer().flush().await.unwrap().expect("live rows are due");
        let root_publish = writer.state().root_publishes.clone().unwrap().1.root_publish;
        let epoch = writer.authority().unwrap().epoch;
        rtdb_unit_store::root_registry::register_roots(cell.store.as_ref(), db_id, epoch.0, vec![(root_publish.through.0, root_publish.root)], None, Vec::new(), 0)
            .await.unwrap();
        let root = rtdb_budget::kernel::ObjectRef {
            name: rtdb_fold_persisted::pages::root_name(rtdb_fold_persisted::pages::database_id(db_id), root_publish.through),
            digest: root_publish.root,
        };
        let names = rtdb_keys::lineage::ObjectNameKey::derive(&secret).unwrap();
        tops.push(rtdb_fold_persisted::pages::root_key(&root, &names).unwrap());
        let pages: Vec<rtdb_store::key::ObjectKey> = rtdb_fold_persisted::pages::reachable_pages(
            root, store.clone(), names, rtdb_fold_persisted::pages::PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
        ).try_collect().await.unwrap();
        reached.extend(pages);
    }
    for (db_id, _) in secrets {
        Reclamation::over(cell.passes.storage()).collect_db(&cell.logs.observer(db_id)).await.unwrap();
    }
    for key in tops.iter().chain(&reached) {
        assert!(cell.store.read_object(key, ObjectRead::Whole).await.is_ok(), "{key}, which a registered root reaches under its own lineage, survives collection");
    }
}

mod adapter;
mod erasure;
mod seated;
mod source;
mod suspension;

/// `db_id`'s root objects, oldest first, with the published position and top digest each names.
async fn root_objects(cell: &Cell, db_id: Uuid) -> Vec<(rtdb_store::key::ObjectKey, u64, [u8; 32])> {
    rtdb_fold_persisted::placed_roots::root_objects(cell.store.as_ref(), db_id).await.unwrap().into_iter().filter_map(|(key, root)| match root {
        rtdb_fold_persisted::placed_roots::ColdRoot::Root(root) => Some((key, root.root_publish.through.0, root.root_publish.root)),
        _ => None,
    }).collect()
}

#[tokio::test]
async fn superseded_root_objects_are_retired_while_pinned_forked_and_newest_ones_survive() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    for key in 1..=6 {
        publish_root(&mut writer, key).await;
    }
    let before = root_objects(&cell, DATABASE).await;
    assert!(before.len() >= 5, "one root object per flush");
    let (_, at, root) = before[0].clone();
    rtdb_unit_store::crypt::lineage::open_edge(cell.store.as_ref(), DATABASE, COPY, 0, Some((at, root))).await.unwrap();
    let (_, at, root) = before[1].clone();
    // An edge that pins no root of its own leads collection to the child, whose birth root names this one.
    rtdb_unit_store::crypt::lineage::open_edge(cell.store.as_ref(), DATABASE, CHILD, 0, None).await.unwrap();
    cell.child(DATABASE, at, root).await;

    Reclamation::over(cell.passes.storage()).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();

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

    Reclamation::over(cell.passes.storage()).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();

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
    rtdb_unit_store::crypt::lineage::open_edge(cell.store.as_ref(), DATABASE, CHILD, 0, None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    for key in 2..=6 {
        publish_root(&mut parent, key).await;
    }

    Reclamation::over(cell.passes.storage()).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();

    assert!(cell.store.read_object(&old, ObjectRead::Whole).await.is_ok(), "the child's birth root names it");
    let mut child = cell.reader(CHILD).await;
    assert!(child.writes().tx_status(&[1; 16]).await.is_ok(), "the child reads through the old root");
}

fn funded(key: u8) -> Transact {
    let mut request = put(key, i64::from(key), "funded");
    request.require.push(rtdb_tx::transaction_api::DECISION_CLOCK_OFFER.into());
    request
}

#[tokio::test]
async fn a_funded_write_without_the_cells_limits_is_refused_as_unavailable() {
    use rtdb_tx::transact::FundingCommand;
    let cell = unlimited();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    assert!(!writer.write_view().supports_funded_transact() && !writer.write_view().supports_timed_store_append());
    let predecessor = writer.apply_transaction(&put(1, 1, "predecessor")).await.unwrap().basis;
    let head = writer.state().head;

    let book = FundingCommand::Book { predecessor, booking: [7; 16] };
    let refused = writer.writes().execute_funded(&funded(2), None, [3; 32], book, None).await.unwrap_err();
    assert_eq!((refused.category, refused.code.as_str()), (AnomalyCategory::Unavailable, rtdb_log::segment_log::CELL_LIMITS_UNSET));
    assert_eq!(writer.state().head, head, "nothing was appended without caps");
}

/// Every object under `db`'s own prefixes.
async fn own_objects(cell: &Cell, db: Uuid) -> std::collections::BTreeSet<rtdb_store::key::ObjectKey> {
    let database_id: String = rtdb_fold_persisted::pages::database_id(db).0.iter().map(|byte| format!("{byte:02x}")).collect();
    let mut objects = std::collections::BTreeSet::new();
    for prefix in [format!("catalog/{database_id}"), format!("db/{db}"), format!("roots/{}", db.simple()),
        format!("tags/{}", db.simple()), format!("collection/retired/{}", db.simple()), format!("lineage/{}", db.simple())]
    {
        objects.extend(cell.store.list(Some(&rtdb_store::key::ObjectKey::new(prefix).unwrap())).await.unwrap().into_iter().map(|object| object.key));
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

    assert!(Reclamation::over(cell.passes.storage()).collect_db(&cell.logs.observer(DATABASE)).await.unwrap().deleted > 0, "the database that cut roots collects its own");
    assert_eq!(root_objects(&cell, DATABASE).await.len(), 2, "the newest published root and the one before it");
    assert_eq!(own_objects(&cell, OTHER).await, other, "no other database's objects are retired");
    for file in &files[&OTHER] {
        assert!(cell.store.read_object(file, ObjectRead::Whole).await.is_ok(), "{file} of the other database stays");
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
    let unlanded = rtdb_fold_persisted::placed_roots::root_key(DATABASE, Lsn(landed + 1)).unwrap();
    rtdb_unit_store::upload_tags::tag(cell.store.as_ref(), DATABASE, writer.authority().unwrap().epoch.0, &unlanded).await.unwrap();
    let record = rtdb_unit_store::retirements::Retirement::new(landed + 1, [9; 32], Default::default(), [unlanded.clone()].into());
    rtdb_unit_store::retirements::record(cell.store.as_ref(), DATABASE, &record).await.unwrap();
    publish_root(&mut writer, 2).await;
    publish_root(&mut writer, 3).await;

    collect_all(&cell).await;
    let tags = rtdb_unit_store::upload_tags::of(cell.store.as_ref(), DATABASE).await.unwrap();
    assert!(tags.contains_key(&unlanded), "the unlanded root's object leaves through its writer epoch's tag");
    assert!(!tags.contains_key(&rtdb_fold_persisted::placed_roots::root_key(DATABASE, Lsn(landed)).unwrap()),
        "the landed root a later cut superseded is governed by reachability");
}

#[tokio::test]
async fn each_root_cut_records_what_it_retires_until_a_pass_carries_it_out() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for key in 1..=3 {
        publish_root(&mut writer, key).await;
    }
    let pending = |audit: rtdb_erasure::Audit| audit.retirements.get(&DATABASE).copied().unwrap_or(0);
    let before = pending(Reclamation::over(cell.passes.storage()).audit(DATABASE).await.unwrap());
    assert!(before >= 2, "a record per root cut");
    Reclamation::over(cell.passes.storage()).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    let after = pending(Reclamation::over(cell.passes.storage()).audit(DATABASE).await.unwrap());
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
        let record = rtdb_store::key::ObjectKey::new(format!("collection/retired/{}/{:020}-00", idle.simple(), 1)).unwrap();
        cell.store.put(&record, bytes::Bytes::from_static(b"not a record")).await.unwrap();
        let root = rtdb_fold_persisted::placed_roots::root_key(idle, Lsn(1)).unwrap();
        cell.store.put(&root, bytes::Bytes::from_static(b"not a root")).await.unwrap();
    }

    Reclamation::over(cell.passes.storage()).collect_db(&cell.logs.observer(DATABASE)).await.expect("the pass reads only its own database's lineage");
    let audit = Reclamation::over(cell.passes.storage()).audit(DATABASE).await.unwrap();
    assert_eq!(audit.members, std::collections::BTreeSet::from([DATABASE]));
    assert!(audit.unreadable.is_empty() && audit.retirements.keys().all(|db| *db == DATABASE));
    assert!(Reclamation::over(cell.passes.storage()).collect_db(&cell.logs.observer(Uuid::from_u128(0x9000))).await.is_err(), "while a pass over an idle database reads its own");
}

#[tokio::test]
async fn the_audit_leaves_a_fork_child_and_its_retirement_records_unread() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    publish_root(&mut parent, 1).await;
    let (_, at, root) = root_objects(&cell, DATABASE).await.into_iter().next_back().unwrap();
    cell.child(DATABASE, at, root).await;
    let bad_record = rtdb_store::key::ObjectKey::new(format!("collection/retired/{}/{:020}-00", CHILD.simple(), 1)).unwrap();
    cell.store.put(&bad_record, bytes::Bytes::from_static(b"not a record")).await.unwrap();

    let audit = Reclamation::over(cell.passes.storage()).audit(DATABASE).await.unwrap();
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
    let stray = rtdb_store::key::ObjectKey::new(format!("~objects/{}/stray", Uuid::from_u128(0xdead).simple())).unwrap();
    cell.store.put(&stray, bytes::Bytes::from_static(b"untagged")).await.unwrap();
    let tagged = rtdb_store::key::ObjectKey::new(format!("~objects/{}/tagged", Uuid::from_u128(0xdead).simple())).unwrap();
    rtdb_unit_store::upload_tags::tag(cell.store.as_ref(), DATABASE, 1, &tagged).await.unwrap();
    cell.store.put(&tagged, bytes::Bytes::from_static(b"tagged")).await.unwrap();

    let audit = Reclamation::over(cell.passes.storage()).audit(DATABASE).await.unwrap();
    assert!(audit.unreadable.is_empty());
    assert_eq!(audit.strays, vec![stray.clone()], "only the untagged object no root reaches is a stray");
    assert!(cell.store.read_object(&stray, ObjectRead::Whole).await.is_ok(), "the audit deletes nothing");
}

#[tokio::test]
async fn a_pin_release_retires_the_root_that_pin_protected() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.set_history_window(Duration::from_micros(1)).await.unwrap();
    parent.apply_transaction(&put(1, 1, "shared")).await.unwrap();
    parent.flush_writer().flush().await.unwrap();
    let (pinned, at, root) = root_objects(&cell, DATABASE).await.into_iter().next_back().unwrap();
    parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.apply_transaction(&put(3, 3, "child only")).await.unwrap();
    child.flush_writer().park().await.unwrap();
    for key in 2..=5 {
        publish_root(&mut parent, key).await;
    }
    parent.flush_read().collect().await.unwrap();
    assert!(cell.store.read_object(&pinned, ObjectRead::Whole).await.is_ok(), "the child's fork pin keeps the root it was born on");

    parent.erasure_work().reclaim_keys().await.unwrap();

    assert!(parent.state().transactions.head().meta.fork_pin(CHILD.as_bytes()).is_none());
    assert!(cell.store.read_object(&pinned, ObjectRead::Whole).await.is_err(), "the release retires the root the pin protected");
}

/// A cell whose head register names no cell limits.
fn unlimited() -> Cell {
    let mut cell = Cell::new();
    cell.logs = cell.logs.clone().with_limits(None);
    cell
}

/// The offer a booking issues runs from the signed reading 2s to its cutoff 3s.
const OFFER_CUTOFF: i64 = 3_000_000;
const IN_OFFER: (i64, i64) = (2_100_000, 2_100_010);

/// A booking of `funded(2)` against a fresh predecessor, at signed and witnessed time 1s.
async fn booked(cell: &Cell, writer: &mut MultiDatabase) -> rtdb_tx::transact::FundingCommand {
    use rtdb_tx::transact::FundingCommand;
    let predecessor = writer.apply_transaction(&put(1, 1, "predecessor")).await.unwrap().basis;
    cell.at(1_000_000);
    cell.time_witnesses.sign(&[(1_000_000, 1_000_010)]);
    cell.logs.log().lock().unwrap().set_time(1_000_010);
    let booking = writer.writes().execute_funded(&funded(2), None, [3; 32], FundingCommand::Book { predecessor, booking: [7; 16] }, None)
        .await.unwrap();
    assert!(matches!(booking.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then), "{booking:?}");
    assert!(booking.decision_clock.is_some_and(|offer| offer.before() == Timestamp(OFFER_CUTOFF)));
    cell.at(IN_OFFER.0);
    FundingCommand::Consume { booking: [7; 16] }
}

#[tokio::test]
async fn a_funded_booking_settles_when_witnessed_time_places_it_within_the_cutoff() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    assert!(writer.write_view().supports_funded_transact() && writer.write_view().supports_funded_appointment());
    let consume = booked(&cell, &mut writer).await;

    cell.time_witnesses.sign(&[IN_OFFER]);
    cell.logs.log().lock().unwrap().set_time(IN_OFFER.1);
    let head = writer.state().head;
    let receipt = writer.writes().execute_funded(&funded(2), None, [3; 32], consume, None).await.unwrap();
    assert!(matches!(receipt.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then), "{receipt:?}");
    assert_eq!(writer.state().head, Lsn(head.0 + 2), "the original and its terminal");
    assert_eq!(writer.writes().tx_status(&[2; 16]).await.unwrap().basis, receipt.basis, "the receipt publishes at the terminal");
}

#[tokio::test]
async fn a_funded_original_durable_too_late_is_refused_and_not_booked() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let consume = booked(&cell, &mut writer).await;

    // Observed and admitted in time; the keepers witness the original's own append at the cutoff.
    cell.time_witnesses.sign(&[IN_OFFER]);
    cell.logs.log().lock().unwrap().set_time(OFFER_CUTOFF);
    let receipt = writer.writes().execute_funded(&funded(2), None, [3; 32], consume, None).await.unwrap();
    let rtdb_tx::transaction_api::settlement::Outcome::Refused { error } = &receipt.outcome else { panic!("{receipt:?}") };
    assert_eq!(error.code, rtdb_tx::transaction_api::LATE_DURABILITY);

    let again = writer.writes().execute_funded(&funded(2), None, [3; 32], consume, None).await.unwrap();
    assert_eq!(again.basis, receipt.basis, "the refused booking replays its refusal rather than booking again");
}

#[tokio::test]
async fn a_funded_original_left_pending_by_a_crash_is_refused_by_the_next_term() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let consume = booked(&cell, &mut writer).await;

    cell.time_witnesses.sign(&[IN_OFFER]);
    cell.logs.log().lock().unwrap().set_time(IN_OFFER.1);
    let ordered = writer.writes().order_funded(&funded(2), None, [3; 32], consume, None).await.unwrap();
    assert!(matches!(ordered, super::funded::Ordered::Pending(_)), "a consumption waits for its terminal");
    drop(writer);

    let mut successor = cell.writer(DATABASE, 2).await;
    let receipt = successor.writes().tx_status(&[2; 16]).await.unwrap();
    let rtdb_tx::transaction_api::settlement::Outcome::Refused { error } = &receipt.outcome else { panic!("{receipt:?}") };
    assert_eq!(error.code, rtdb_tx::transaction_api::LATE_DURABILITY);
}

#[tokio::test]
async fn multiple_points_keep_distinct_histories_across_live_and_persisted_pages() {
    use rtdb_fold_persisted::meta::store_rows::StoreReads as _;
    use rtdb_fold_persisted::table_catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_persisted::persisted::ReadKey;
    use rtdb_value::id::EntityId;
    use std::collections::BTreeSet;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for id in 1..=10 {
        cell.reach(100 + id);
        let receipt = writer.apply_transaction(&put(id as u8, id, "persisted")).await.unwrap();
        assert!(matches!(receipt.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then), "{receipt:?}");
    }
    writer.flush_writer().flush().await.unwrap().expect("the first versions are persisted");
    cell.reach(111);
    let updated = writer.apply_transaction(&put(11, 1, "updated")).await.unwrap();
    assert!(matches!(updated.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then), "{updated:?}");
    cell.reach(112);
    let inserted = writer.apply_transaction(&put(12, 11, "live")).await.unwrap();
    assert!(matches!(inserted.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then), "{inserted:?}");

    let table = table();
    let head = writer.head();
    let iids = head.snapshot.iids(&table);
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
    use rtdb_fold_persisted::meta::store_rows::StoreReads as _;
    use rtdb_fold_persisted::table_catalog::{Limits, UnpublishedBudget};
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

    let table = table();
    let ranges = [(&b"a"[..], &b"c"[..]), (b"b", b"d"), (b"d", b"e")];
    let keys = ranges.map(|(lo, hi)| ReadKey::Range { table: table.clone(), lo: lo.to_vec(), hi: hi.to_vec() });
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
        assert_eq!(shared.range(&table, lo, hi).unwrap(), separate.range(&table, lo, hi).unwrap());
    }
    assert_eq!(shared.bytes(), separate_bytes, "each copy of an overlapping history is charged");
    let matches = |lo: &[u8], hi: &[u8]| shared.range(&table, lo, hi).unwrap().iter()
        .map(|(key, events)| (key[0], events.len())).collect::<Vec<_>>();
    assert_eq!(matches(b"a", b"c"), [(b'a', 1), (b'b', 2)]);
    assert_eq!(matches(b"b", b"d"), [(b'b', 2), (b'c', 1)]);
    assert!(matches(b"d", b"e").is_empty());
}

#[tokio::test]
async fn a_feed_hold_pins_the_cursors_batch_and_is_recorded_after_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let first = writer.apply_transaction(&put(1, 1, "held")).await.unwrap();
    let after = first.basis.position();
    let recorded = writer.forks().hold_feed("feed", after, longest(first.system_time)).await.unwrap();
    assert!(recorded.basis.position() > after, "the hold is recorded after its cursor");
    assert_eq!(writer.head().meta.pin("feed").map(|pin| pin.time), Some(first.system_time));
    let beyond = writer.forks().hold_feed("late", after, Timestamp(longest(first.system_time).0 + 1)).await.unwrap_err();
    assert_eq!(beyond.code, rtdb_value::error::PIN_OUT_OF_WINDOW);
}

#[tokio::test]
async fn a_repeated_feed_hold_returns_its_original_cut_and_another_cursor_under_its_id_conflicts() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let first = writer.apply_transaction(&put(1, 1, "held")).await.unwrap();
    let recorded = writer.forks().hold_feed("feed", first.basis.position(), longest(first.system_time)).await.unwrap();
    let second = writer.apply_transaction(&put(2, 2, "later")).await.unwrap();
    let repeated = writer.forks().hold_feed("feed", first.basis.position(), longest(first.system_time)).await.unwrap();
    assert_eq!(repeated, recorded, "a retry answers with the cut of the hold's own record");
    assert_eq!(writer.head().cut().basis.position(), second.basis.position(), "a retry appends nothing");
    let moved = writer.forks().hold_feed("feed", second.basis.position(), longest(second.system_time)).await.unwrap_err();
    assert_eq!(moved.code, rtdb_value::error::PIN_CONFLICT);
    assert_eq!(moved.category, rtdb_value::error::AnomalyCategory::Incorrect);
    drop(writer);

    let mut reopened = cell.writer(DATABASE, 2).await;
    assert_eq!(
        reopened.forks().hold_feed("feed", first.basis.position(), longest(first.system_time)).await.unwrap(), recorded,
        "replay folds the record's position into the pin",
    );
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
    let recorded = writer.forks().hold_feed("feed", after, first_until).await.unwrap();
    cell.at(first_until.0 + 1_000_000);
    writer.writes().witness_beacon().await.unwrap();
    assert!(writer.head().meta.witnessed_lo().unwrap() < first_until);
    assert_eq!(writer.forks().hold_feed("feed", after, renewed_until).await.unwrap(), recorded);
    let renewed_head = writer.head().cut();
    let witnessed = writer.head().meta.witnessed_lo().unwrap();
    assert!(first_until <= witnessed && witnessed < renewed_until);
    assert!(renewed_head.basis.position() > recorded.basis.position());

    for until in [first_until, renewed_until] {
        assert_eq!(writer.forks().hold_feed("feed", after, until).await.unwrap(), recorded);
        assert_eq!(writer.head().cut(), renewed_head);
    }
    let beyond = Timestamp(longest(first.system_time).0 + 1);
    let refused = writer.forks().hold_feed("feed", after, beyond).await.unwrap_err();
    assert_eq!(refused.code, rtdb_value::error::PIN_OUT_OF_WINDOW);
    assert_eq!(writer.head().cut(), renewed_head);
    assert_eq!(writer.head().meta.pin("feed").unwrap().expires, renewed_until);

    let log = cell.logs.observer(DATABASE);
    let before = RestorableFloor::from_head(&log.head().await.unwrap()).unwrap();
    writer.apply_transaction(&put(2, 2, "between expiries")).await.unwrap();
    let epoch = writer.authority().unwrap();
    writer.flush_read().advance_history_floor(epoch).await.unwrap();
    let floor = RestorableFloor::from_head(&log.head().await.unwrap()).unwrap();
    assert!(floor.position > before.position);
    assert_eq!(floor.position, after);
    assert_eq!(writer.forks().hold_feed("feed", after, renewed_until).await.unwrap(), recorded);
}

#[tokio::test]
async fn a_store_append_under_a_claimed_writer_is_staged_and_its_keys_read_back() {
    let cell = Cell::new();
    cell.at(1_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    put_store_keys(&mut writer, &[b"one", b"two"]).await;
    assert_eq!(store_keys_listed(&writer).await, vec![b"one".to_vec(), b"two".to_vec()]);
    writer.forks().retained_root(None).await.unwrap();
    assert_eq!(store_keys_listed(&writer).await, vec![b"one".to_vec(), b"two".to_vec()], "the writer reads its flushed key index");
    assert_eq!(store_keys_listed(&cell.reader(DATABASE).await).await, vec![b"one".to_vec(), b"two".to_vec()]);
}

/// At N = 2 a funded booking and the consume that spends its offer run on home's writer, which verifies the funding at
/// its own head and settles the consume at its terminal, decided by the witness of home's append, as today's writer
/// does at N = 1.
#[tokio::test]
async fn a_database_of_two_shards_books_and_consumes_a_funded_offer_on_home_s_writer() {
    use rtdb_tx::transact::FundingCommand;
    use rtdb_tx::transaction_api::settlement::Outcome;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let predecessor = writer.apply_transaction(&put(1, 1, "predecessor")).await.unwrap().basis;
    writer.options.shards = std::num::NonZeroU32::new(2).unwrap();
    writer.start_shards().await.unwrap();
    assert_eq!(writer.role(), Role::Follower, "home appends for every shard");
    cell.at(1_000_000);
    cell.time_witnesses.sign(&[(1_000_000, 1_000_010)]);
    cell.logs.log().lock().unwrap().set_time(1_000_010);
    let pipeline = crate::WriterHandle::new(writer);

    let booking = pipeline.transact_funded(funded(2), None, [3; 32], FundingCommand::Book { predecessor, booking: [7; 16] })
        .await.unwrap();
    assert!(matches!(booking.outcome, Outcome::Then), "{booking:?}");
    assert!(booking.decision_clock.is_some_and(|offer| offer.before() == Timestamp(OFFER_CUTOFF)));

    cell.at(IN_OFFER.0);
    cell.time_witnesses.sign(&[IN_OFFER]);
    cell.logs.log().lock().unwrap().set_time(IN_OFFER.1);
    let consumed = pipeline.transact_funded(funded(2), None, [3; 32], FundingCommand::Consume { booking: [7; 16] }).await.unwrap();
    assert!(matches!(consumed.outcome, Outcome::Then), "{consumed:?}");
    assert!(consumed.basis.position() > booking.basis.position() + 1, "the consume's receipt publishes at its terminal");
    let again = pipeline.transact_funded(funded(2), None, [3; 32], FundingCommand::Consume { booking: [7; 16] }).await.unwrap();
    assert_eq!(again.basis, consumed.basis, "a retry replays the settled consume");
}

/// At N = 2 home's writer prepares a workload request at its own head and answers it as today's writer answers it at
/// N = 1; an expired one is refused by the route as today's writer refuses it.
#[tokio::test]
async fn a_database_of_two_shards_answers_a_workload_request_on_home_s_writer_as_one_shard_does() {
    use rtdb_tx::transact::workload;
    use rtdb_tx::transaction_api::workload::{Family, Point};
    let status = |expires_at| workload::Request {
        point: Point { table: table(), id: EntityId::Integer(1), valid_at: Timestamp(0) },
        namespace: [5; 32],
        expires_at,
        operation: workload::Operation::Status { key: vec![1], family: Family::Write },
    };
    let outcome = |reply: Result<workload::Reply>| match reply {
        Ok(workload::Reply::Receipt(receipt)) => Ok(Some(receipt.basis.position())),
        Ok(_) => Ok(None),
        Err(error) => Err(error.code),
    };
    let mut answers = Vec::new();
    for shards in [1, 2] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.apply_transaction(&put(1, 1, "row")).await.unwrap();
        if shards > 1 {
            writer.options.shards = std::num::NonZeroU32::new(shards).unwrap();
            writer.start_shards().await.unwrap();
        }
        let pipeline = crate::WriterHandle::new(writer);
        let current = outcome(pipeline.workload(status(Timestamp::MAX)).await);
        let expired = outcome(pipeline.workload(status(Timestamp::MIN)).await);
        assert!(expired.is_err(), "an expired workload request is refused");
        answers.push((current, expired));
    }
    assert_eq!(answers[0], answers[1], "N = 2 answers the workload request as N = 1 does");
}

/// At N = 2 a scoped transaction, funded or not, is refused definitely before any shard decides it: its receipt is
/// projected by counting the `rtdb$batches` rows that write a label the scope reads up to its cut, which at N > 1 are
/// every shard's, so it is never inside one place, and §6, which reads rows rather than batches, does not count them
/// across streams. Nothing reaches home's
/// log, and the shards go on writing.
#[tokio::test]
async fn a_database_of_two_shards_refuses_a_scoped_transaction_definitely_and_appends_nothing() {
    use rtdb_tx::transact::FundingCommand;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "row")).await.unwrap();
    writer.options.shards = std::num::NonZeroU32::new(2).unwrap();
    writer.start_shards().await.unwrap();
    let log = writer.db_log.clone();
    let before = log.head().await.unwrap();
    let pipeline = crate::WriterHandle::new(writer);
    let labels = || rtdb_budget::kernel::LabelScope { read: BTreeSet::new(), write: BTreeSet::new() };

    let scoped = pipeline.transact_scoped(put(2, 2, "scoped"), labels(), [7; 32]).await.unwrap_err();
    assert_eq!(scoped.code, super::shard::SHARD_UNSUPPORTED, "{scoped:?}");
    let funded = pipeline.transact_funded(put(3, 3, "funded"), Some((labels(), [7; 32])), [3; 32],
        FundingCommand::Consume { booking: [7; 16] }).await.unwrap_err();
    assert_eq!(funded.code, super::shard::SHARD_UNSUPPORTED, "{funded:?}");
    assert_eq!(log.head().await.unwrap(), before, "neither reached home's log");

    let unscoped = pipeline.transact(put(4, 4, "unscoped")).await.unwrap();
    assert!(unscoped.basis.position() > 0, "the refusals left the shards writing");
}
