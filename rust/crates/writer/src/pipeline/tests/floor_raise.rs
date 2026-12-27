//! Raising a database's history floor (spec/history.allium `RaiseFloor`): reads below it refused on the writer, its
//! followers and its next writer, collection below it, monotone, clamped by what still reads, one advance per raise.

use rtdb_erasure::Reclamation;
use rtdb_log::restorable_floor::RestorableFloor;
use rtdb_value::coord::TimedCut;

use super::*;
use rtdb_history::history_pin::{FloorClamp, FloorHolder};

/// Four writes a second apart, each flushed into its own root; returns their receipts.
async fn four_rooted_writes(cell: &Cell, writer: &mut WriterCore) -> Vec<Receipt> {
    let mut receipts = Vec::new();
    for key in 1..=4u8 {
        cell.at(i64::from(key) * 1_000_000);
        receipts.push(writer.apply_transaction(&put(key, i64::from(key), "raised over")).await.unwrap());
        writer.flush_writer().flush().await.unwrap();
    }
    receipts
}

fn cut(receipt: &Receipt) -> TimedCut { TimedCut { basis: receipt.basis, system_time: receipt.system_time } }

fn refused_below_the_floor(writer: &WriterCore, receipt: &Receipt) -> bool {
    rtdb_fold_persisted::read::read(&writer.head(), None, cut(receipt))
        .is_err_and(|refusal| refusal.code.name == rtdb_value::error::HISTORY_WINDOW)
}

#[tokio::test]
async fn indexed_floor_finds_the_same_first_batch_after_restart_and_window_changes() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    for epoch in 1..=2 {
        if epoch == 2 {
            drop(writer);
            writer = cell.writer(DATABASE, epoch).await;
        }
        for index in [0, 0, 2, 1, 3] {
            let receipt = &receipts[index];
            let floor = writer.fork_history().project_floor(receipt.system_time, Duration::ZERO, None).await.unwrap();
            assert_eq!(floor, RestorableFloor { position: receipt.basis.position(), time_micros: Some(receipt.system_time.0) });
        }
    }
}

#[tokio::test]
async fn policy_retention_reprojects_a_pin_admitted_after_the_search_while_writes_continue() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    cell.at(1_000_000);
    let first = writer.apply_transaction(&put(1, 1, "held")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    let log = cell.logs.observer(DATABASE);
    let prior = RestorableFloor::from_head(&log.head().await.unwrap()).unwrap();
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    writer.flush_cut.retention_gate = Some(Arc::clone(&gate));
    let pipeline = crate::WriterHandle::new(writer);
    cell.at(2_000_000);
    pipeline.transact(put(2, 2, "frozen")).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        gate.wait().await;
        let frontier = pipeline.inspect(|db| db.state().cut.as_ref().unwrap().through()).await;
        cell.at(3_000_000);
        pipeline.transact(put(3, 3, "later")).await.unwrap();
        pipeline.pin_time("held", first.system_time, longest(first.system_time)).await.unwrap();
        assert_eq!(RestorableFloor::from_head(&log.head().await.unwrap()).unwrap(), prior);
        gate.wait().await;
        while pipeline.inspect(|db| db.state().cut.is_some()).await { tokio::task::yield_now().await; }
        assert_eq!(pipeline.job_root().await.unwrap().unwrap().through, frontier);
        let held = pipeline.inspect(|db| db.state().newest_root().unwrap().root_publish.reader_lease_floor).await;
        assert_eq!(held, first.system_time);
        assert_eq!(RestorableFloor::from_head(&log.head().await.unwrap()).unwrap(), prior);
    }).await.unwrap();
    let reader = cell.reader(DATABASE).await;
    assert!(reader.history_floor().unwrap() <= first.system_time);
    assert_eq!(reader.head().meta.pin("held").unwrap().time, first.system_time);
}

#[tokio::test]
async fn policy_retention_rechecks_the_read_lease_before_publishing_its_certificate() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    cell.at(1_000_000);
    let first = writer.apply_transaction(&put(1, 1, "read")).await.unwrap();
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    writer.flush_cut.retention_gate = Some(Arc::clone(&gate));
    let pipeline = crate::WriterHandle::new(writer);
    cell.at(2_000_000);
    pipeline.transact(put(2, 2, "frozen")).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        gate.wait().await;
        let pin = pipeline.inspect(move |db| db.pin_read(first.basis.version()).unwrap().0).await;
        gate.wait().await;
        while pipeline.inspect(|db| db.state().cut.is_some()).await { tokio::task::yield_now().await; }
        let lease = pipeline.inspect(|db| db.state().newest_root().unwrap().root_publish.reader_lease_floor).await;
        assert_eq!(lease, pin.time());
    }).await.unwrap();
}

#[tokio::test]
async fn withdrawing_during_retention_leaves_the_floor_and_logged_cut_for_the_successor() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    let log = cell.logs.observer(DATABASE);
    let prior = RestorableFloor::from_head(&log.head().await.unwrap()).unwrap();
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    writer.flush_cut.retention_gate = Some(Arc::clone(&gate));
    let pipeline = crate::WriterHandle::new(writer);
    cell.at(1_000_000);
    pipeline.transact(put(1, 1, "interrupted")).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        gate.wait().await;
        pipeline.shutdown().await.unwrap();
    }).await.unwrap();
    assert_eq!(RestorableFloor::from_head(&log.head().await.unwrap()).unwrap(), prior);
    let mut successor = cell.writer(DATABASE, 2).await;
    successor.flush_writer().flush().await.unwrap();
    assert!(successor.state().cut.is_none());
    cell.reader(DATABASE).await.writes().tx_status(&rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()).await.unwrap();
}

#[tokio::test]
async fn a_displaced_policy_floor_cannot_overwrite_a_newer_interest_directory() {
    use rtdb_history::row_deadline::RowDeadlineRoots;
    use rtdb_log::{restorable_floor::DeadlineTrim};
    use rtdb_row_deadline_store::RowDeadlineIndex;
    use rtdb_store::register::Db;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let log = cell.logs.observer(DATABASE);
    let objects = writer.options.row_deadline_store.as_ref().unwrap();
    let index = RowDeadlineIndex::new(objects, &writer.options.memory, log.db.cell.as_str(), Db(DATABASE));
    let [older, anchor, floor, newer] = std::array::from_fn(|i| receipts[i].basis.version());
    let mut roots = RowDeadlineRoots::default();
    for at in [older, anchor] {
        roots = index.record_interest_cut(roots, at).await.unwrap();
    }
    log.compare_row_deadline_roots(log.head().await.unwrap(), roots).await.unwrap();
    let stale = log.observe_head().await.unwrap();
    let prior = RestorableFloor::from_head(&stale.head).unwrap();
    let candidate = RestorableFloor { position: floor.0, time_micros: Some(receipts[2].system_time.0) };
    let at = writer.state().floor_lsn(floor).unwrap();
    let trim = DeadlineTrim { over: stale.head.version, to: index.trim_interest_cuts_below(roots, floor).await.unwrap().slots };
    let latest = index.record_interest_cut(roots, newer).await.unwrap();
    log.compare_row_deadline_roots(stale.head.clone(), latest).await.unwrap();
    assert!(matches!(log.compare_hot_retention(stale, candidate, at, Some(&trim)).await,
        Err(logkeeper_contract::WriteError::Definite(logkeeper_contract::Refusal::HeadMoved { .. }))));
    let current = log.observe_head().await.unwrap();
    assert_eq!(RestorableFloor::from_head(&current.head).unwrap(), prior);
    assert_eq!(log.read_annex(&current.head).await.unwrap().row_deadlines, latest);
    let trimmed = index.trim_interest_cuts_below(latest, floor).await.unwrap();
    let trim = DeadlineTrim { over: current.head.version, to: trimmed.slots };
    // A head that moved with the same roots ends the trim too: a sweep moves it so, and deletes what the trim staged.
    log.compare_row_deadline_roots(current.into_head(), latest).await.unwrap();
    assert!(matches!(log.compare_hot_retention(log.observe_head().await.unwrap(), candidate, at, Some(&trim)).await,
        Err(logkeeper_contract::WriteError::Definite(logkeeper_contract::Refusal::HeadMoved { .. }))));
    let current = log.observe_head().await.unwrap();
    let trim = DeadlineTrim { over: current.head.version, to: trimmed.slots };
    let committed = log.compare_hot_retention(current, candidate, at, Some(&trim)).await.unwrap();
    assert_eq!(RestorableFloor::from_head(&committed).unwrap(), candidate);
    assert_eq!(RestorableFloor::recorded_lsn(&committed).unwrap(), Some(at));
    assert_eq!(log.read_annex(&committed).await.unwrap().row_deadlines, trimmed);
    assert!(index.interest_cut(trimmed, older).await.unwrap().is_none());
    assert_eq!(index.interest_cut(trimmed, newer).await.unwrap().unwrap().0, newer);
}

#[tokio::test]
async fn floor_raise_prunes_interest_checkpoints_from_the_published_root() {
    use rtdb_history::row_deadline::RowDeadlineRoots;
    use rtdb_log::deadline::{RowDeadlineHead};
    use rtdb_row_deadline_store::RowDeadlineIndex;
    use rtdb_store::register::Db;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let log = cell.logs.observer(DATABASE);
    let objects = writer.options.row_deadline_store.clone().unwrap();
    let memory = Arc::clone(&writer.options.memory);
    let index = RowDeadlineIndex::new(&objects, &memory, log.db.cell.as_str(), Db(DATABASE));
    let [older, anchor, floor, newer] = std::array::from_fn(|i| receipts[i].basis.version());
    let mut roots = RowDeadlineRoots::default();
    for at in [older, anchor, newer] {
        roots = index.record_interest_cut(roots, at).await.unwrap();
    }
    let at_anchor = index.interest_cut(roots, floor).await.unwrap();
    assert_eq!(at_anchor.unwrap().0, anchor);
    let at_newer = index.interest_cut(roots, newer).await.unwrap();
    log.compare_row_deadline_roots(log.head().await.unwrap(), roots).await.unwrap();

    let raised = writer.raise_floor(floor.0).await.unwrap();
    let in_force = Version(raised.floor.position);
    assert!((anchor..=floor).contains(&in_force));
    let head = log.head().await.unwrap();
    let RowDeadlineHead::Open(trimmed) = log.read_row_deadline_head(&head).await.unwrap() else { panic!("expected an open head"); };
    assert!(index.interest_cut(trimmed, older).await.unwrap().is_none());
    assert_eq!(index.interest_cut(trimmed, in_force).await.unwrap(), at_anchor);
    assert_eq!(index.interest_cut(trimmed, newer).await.unwrap(), at_newer);

    writer.raise_floor(floor.0).await.unwrap();
    assert_eq!(log.read_row_deadline_head(&log.head().await.unwrap()).await.unwrap(), RowDeadlineHead::Open(trimmed));
}

#[tokio::test]
async fn the_projected_floor_is_bounded_by_the_offset_heads_version() {
    use rtdb_fold_persisted::sections::HistoryFloorRaised;
    use rtdb_frame_evidence::frame_header::FrameCoordinates;
    use rtdb_value::schema::Framed;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let written = writer.apply_transaction(&put(1, 1, "before the floor")).await.unwrap();
    let state = writer.seat.phase.ready_mut().unwrap();
    let version = Version(state.head.0 + 40);
    state.stream = FrameCoordinates::aligned_at(state.head, version).unwrap();
    let raise = Framed::encode(&HistoryFloorRaised { position: version, time: written.system_time.0 }).unwrap();
    state.transactions.fold_control(|head| head.fold_control(&raise, version.0)).unwrap();

    assert_eq!(writer.fork_history().retention_floor(None).await.unwrap().position, version.0);
}

#[tokio::test]
async fn a_replayed_fork_pin_holds_the_authenticated_version_instead_of_its_root_lsn() {
    use rtdb_history::lineage::ForkPinned;
    use rtdb_reclaim_ledger::collection::CollectionRecords;
    use rtdb_value::{coord::{DatabaseId, Lsn}, schema::Framed};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipt = writer.apply_transaction(&put(1, 1, "pending fork")).await.unwrap();
    let head = writer.head();
    let physical = Lsn(cell.committed(DATABASE).await.0);
    let version = Version(physical.0 + 40);
    let image = head.catalog().with_frontier(Version(version.0 - 1), physical);
    let publication = writer.flush_read().publications().unwrap().publication();
    let (root, image) = rtdb_fold_persisted::catalog::roots::write_root(&image, head.catalog(), physical, &publication.store).await.unwrap();
    publication.keys.publish().await.unwrap();
    let publish = rtdb_catalog::publish::RootPublish {
        frontier: version, through: physical, root: root.digest,
        chain: [0; 32], fold: image.fold_digest(physical).unwrap(), t_through: receipt.system_time,
        reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
    };
    let authority = writer.authority().unwrap();
    writer.flush_read().put_root_object(authority, publish, 0).await.unwrap();
    CollectionRecords::new(writer.unit_store().as_ref())
        .write_root_register(DATABASE, authority.epoch.0, [(physical.0, root.digest)], None).await.unwrap();

    let child = DatabaseId::from(CHILD);
    let record = Framed::encode(&ForkPinned::new(child, physical, root.digest)).unwrap();
    let meta = head.meta.fold_control(&record, head.cut().basis.position()).unwrap();
    let head = head.with_meta(Arc::new(meta));
    assert_eq!(head.meta.fork_pin(&child.0).unwrap().at, physical);
    assert_eq!(writer.floor_clamp(&head).await.unwrap(), Some(FloorClamp { holder: FloorHolder::ForkBirth, at: version.0 }));
}

#[tokio::test]
async fn a_raise_refuses_reads_below_it_on_the_writer_its_followers_and_its_next_writer() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let (below, at) = (&receipts[1], &receipts[2]);
    rtdb_fold_persisted::read::read(&writer.head(), None, cut(below)).unwrap();

    let raised = writer.raise_floor(at.basis.position()).await.unwrap();

    assert_eq!((raised.requested, raised.raised_to, raised.clamp), (at.basis.position(), at.basis.position(), None));
    assert!((below.basis.position() + 1..=at.basis.position()).contains(&raised.floor.position),
        "the restorable floor rose to the raised batch");
    assert_eq!(writer.history_floor().unwrap(), at.system_time, "the catalog's read floor moved in the same act");
    assert!(refused_below_the_floor(&writer, below), "a read below the floor is refused CutRetired");
    rtdb_fold_persisted::read::read(&writer.head(), None, cut(at)).unwrap();
    let observed = RestorableFloor::from_head(&cell.logs.observer(DATABASE).head().await.unwrap()).unwrap();
    assert_eq!(observed, raised.floor);
    assert_eq!(writer.state().newest_root().unwrap().root_publish.writer_history_floor, raised.floor.position,
        "the root the raise published records it");

    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.history_floor().unwrap(), at.system_time, "replay folds the same floor");
    assert_eq!(follower.head().meta.raised_floor(), writer.head().meta.raised_floor());
    assert!(refused_below_the_floor(&follower, below));
    for seat in [&writer, &follower] {
        let register = seat.seat_status().floor_register().expect("a seat opened at a head keeps its head register");
        assert_eq!(crate::pipeline::flush::history_floor_in_force(&register).await.unwrap(), raised.floor.position,
            "the floor in force comes from the register, for a writer and a reader alike");
    }
    let unopened = cell.storage.writer_state(DATABASE).await.unwrap();
    assert!(unopened.seat_status().floor_register().is_none(), "a database opened at no head has no floor to admit under");
    drop(writer);
    let next = cell.writer(DATABASE, 2).await;
    assert_eq!(next.history_floor().unwrap(), at.system_time, "the next writer opens from the root at the raised floor");
    assert!(refused_below_the_floor(&next, below));
}

#[tokio::test]
async fn a_raise_is_monotone_and_a_raise_at_or_below_the_floor_logs_nothing() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let raised = writer.raise_floor(receipts[2].basis.position()).await.unwrap();
    let committed = cell.committed(DATABASE).await;

    for lower in [receipts[0].basis.position(), receipts[2].basis.position()] {
        let again = writer.raise_floor(lower).await.unwrap();
        assert_eq!(again.floor, raised.floor, "the floor never falls");
    }
    assert_eq!(cell.committed(DATABASE).await, committed, "a raise at or below the floor appends nothing");
    assert_eq!(writer.history_floor().unwrap(), receipts[2].system_time);
    assert!(refused_below_the_floor(&writer, &receipts[1]));

    let higher = writer.raise_floor(receipts[3].basis.position()).await.unwrap();
    assert!(higher.floor.position > raised.floor.position);
    assert_eq!(writer.history_floor().unwrap(), receipts[3].system_time);
    let past_head = writer.head().cut().basis.position() + 1;
    let refused = writer.raise_floor(past_head).await.unwrap_err();
    assert_eq!(refused.code.name, "rtdb.multi/floor-past-head");
    assert_eq!(refused.remedy(), Some(rtdb_value::error::Remedy::CutPastHead { greatest: Some(past_head - 1) }));
}

#[tokio::test]
async fn a_raise_is_clamped_by_a_live_hold() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let held = receipts[1].basis.position();
    writer.forks().pin_feed("feed", held, longest(receipts[1].system_time), rtdb_history::history_pin::PinClass::Read, rtdb_history::history_pin::PinTerms::default()).await.unwrap();

    let raised = writer.raise_floor(receipts[3].basis.position()).await.unwrap();

    assert_eq!(raised.clamp, Some(FloorClamp { holder: FloorHolder::Hold, at: held }));
    let pins = raised.pins.expect("the pin that holds is named");
    assert_eq!((pins.name.as_str(), pins.time, pins.expires, pins.pins), ("feed", receipts[1].system_time, longest(receipts[1].system_time), 1));
    assert_eq!(raised.raised_to, held);
    rtdb_fold_persisted::read::read(&writer.head(), None, cut(&receipts[1])).unwrap();
    assert!(refused_below_the_floor(&writer, &receipts[0]), "the raise went as far as the hold");

    writer.forks().release_pin("feed").await.unwrap();
    let released = writer.raise_floor(receipts[3].basis.position()).await.unwrap();
    assert_eq!(released.clamp, None, "released, the hold clamps nothing");
    assert!(refused_below_the_floor(&writer, &receipts[2]));
}

#[tokio::test]
async fn a_release_stands_when_the_floor_can_not_advance_past_it() {
    use logkeeper_contract::{Refusal, WriteError};
    use logkeeper_testkit::{FaultLog, LogCall};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let faults = Arc::new(FaultLog::new(cell.logs.handle(1)));
    let mut writer = cell.logs.writer_on(DATABASE, 1, Arc::clone(&faults)).await.unwrap();
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let held = receipts[0].basis.position();
    writer.forks().pin_feed("feed", held, longest(receipts[0].system_time), rtdb_history::history_pin::PinClass::Read, rtdb_history::history_pin::PinTerms::default()).await.unwrap();
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    writer.flush_read().collect().await.unwrap();
    let floor = async || RestorableFloor::from_head(&cell.logs.observer(DATABASE).head().await.unwrap()).unwrap().position;
    let before = floor().await;
    assert!(before <= held);

    faults.inject(LogCall::SetAnnex, WriteError::Definite(Refusal::Busy));
    writer.forks().release_pin("feed").await.unwrap();
    assert_eq!(faults.pending(LogCall::SetAnnex), 0, "the advance was refused");
    assert!(writer.head().meta.pin("feed").is_none());
    writer.flush_read().collect().await.unwrap();
    assert!(floor().await > before, "a collection advances the floor");
}

#[tokio::test]
async fn a_cursor_renewal_across_two_reseats_keeps_one_account_slot() {
    use rtdb_history::history_pin::{CursorPinCommand::{Acknowledge, Enroll}, PinAccount, refused_account};
    use rtdb_value::coord::Version;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let after = Version(receipts[1].basis.position());
    let account = PinAccount::of(b"cursor", 1);
    let enroll = Enroll { after, account: Some(account) };
    let old = writer.forks().update_cursor_pin("cursor".into(), enroll).await.unwrap();
    drop(writer);

    cell.at(old.window.warn_at.0 + 1_000_000);
    let mut writer = cell.writer(DATABASE, 2).await;
    let renewed = writer.forks().update_cursor_pin("cursor".into(), Enroll { after, account: None }).await.unwrap();
    assert!(renewed.enrollment > old.enrollment);
    assert!(renewed.window.expires > old.window.expires);
    drop(writer);

    let mut writer = cell.writer(DATABASE, 3).await;
    let stale = Acknowledge { enrollment: old.enrollment, after };
    assert!(writer.forks().update_cursor_pin("cursor".into(), stale).await.is_err());
    let retry = writer.forks().update_cursor_pin("cursor".into(), enroll).await.unwrap();
    assert_eq!((retry.enrollment, retry.window), (renewed.enrollment, renewed.window));
    let refused = writer.forks().update_cursor_pin("second".into(), enroll).await.unwrap_err();
    assert_eq!(refused_account(&refused), Some(account.id));
    let separate = Enroll { after, account: Some(PinAccount::of(b"other", 1)) };
    writer.forks().update_cursor_pin("second".into(), separate).await.unwrap();
}

#[tokio::test]
async fn a_cursor_pin_clamps_retention_at_its_acknowledged_commit_after_reseat() {
    use rtdb_history::history_pin::CursorPinCommand::{Acknowledge, Enroll};
    use rtdb_log::restorable_floor::RetainedHistory;
    use rtdb_value::coord::Version;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let position = |index: usize| Version(receipts[index].basis.position());
    let [first, second, third, fourth] = [position(0), position(1), position(2), position(3)];
    let account = Some(rtdb_history::history_pin::PinAccount::of(b"reader", 1));
    let grant = writer.forks().update_cursor_pin("cursor".into(), Enroll { after: first, account }).await.unwrap();
    assert_eq!(writer.raise_floor(fourth.0).await.unwrap().raised_to, first.0);
    let log = cell.logs.observer(DATABASE);
    let retained = || async { RetainedHistory::from_head(&log.observe_head().await.unwrap().head).unwrap() };
    assert!(retained().await.collected_before <= first.0);
    drop(writer);

    let mut writer = cell.writer(DATABASE, 2).await;
    assert_eq!(writer.raise_floor(fourth.0).await.unwrap().raised_to, first.0);
    let reopened = writer.forks().update_cursor_pin("cursor".into(), Enroll { after: first, account: None }).await.unwrap();
    assert_eq!((reopened.enrollment, reopened.window), (grant.enrollment, grant.window));
    let switched = Enroll { after: first, account: Some(rtdb_history::history_pin::PinAccount::of(b"other", 1)) };
    assert!(writer.forks().update_cursor_pin("cursor".into(), switched).await.is_err());
    let refused = writer.forks().update_cursor_pin("extra".into(), Enroll { after: first, account }).await.unwrap_err();
    assert_eq!(rtdb_history::history_pin::refused_account(&refused), account.map(|a| a.id));
    let stale = Acknowledge { enrollment: Version(grant.enrollment.0 - 1), after: third };
    assert!(writer.forks().update_cursor_pin("cursor".into(), stale).await.is_err());
    let ack = Acknowledge { enrollment: grant.enrollment, after: third };
    for _ in 0..2 {
        let moved = writer.forks().update_cursor_pin("cursor".into(), ack).await.unwrap();
        assert_eq!((moved.enrollment, moved.window), (grant.enrollment, grant.window));
    }
    let keeper_position = log.observe_head().await.unwrap().head.value.recorded();
    let earlier = Acknowledge { enrollment: grant.enrollment, after: second };
    let replayed = writer.forks().update_cursor_pin("cursor".into(), earlier).await.unwrap();
    assert_eq!((replayed.enrollment, replayed.window), (grant.enrollment, grant.window));
    let ahead = Acknowledge { enrollment: grant.enrollment, after: Version(u64::MAX) };
    let refusal = writer.forks().update_cursor_pin("cursor".into(), ahead).await.unwrap_err();
    assert!(refusal.is(&rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)));
    assert_eq!(refusal.remedy(), Some(rtdb_value::error::Remedy::CutPastHead { greatest: None }));
    assert_eq!(log.observe_head().await.unwrap().head.value.recorded(), keeper_position);
    let pin = writer.head().meta.pin("cursor").unwrap();
    assert_eq!((pin.after, pin.expires), (Some(third.0), grant.window.expires));
    assert_eq!(writer.raise_floor(fourth.0).await.unwrap().raised_to, third.0);
    assert!(retained().await.collected_before <= third.0);
    assert!(refused_below_the_floor(&writer, &receipts[1]));
    let keeper_position = log.observe_head().await.unwrap().head.value.recorded();
    for retried in [earlier, ack] {
        let replayed = writer.forks().update_cursor_pin("cursor".into(), retried).await.unwrap();
        assert_eq!((replayed.enrollment, replayed.window), (grant.enrollment, grant.window));
    }
    assert_eq!(log.observe_head().await.unwrap().head.value.recorded(), keeper_position);
    let pin = writer.head().meta.pin("cursor").unwrap();
    assert_eq!((pin.after, pin.expires), (Some(third.0), grant.window.expires));
    assert!(writer.forks().update_cursor_pin("cursor".into(), Enroll { after: second, account }).await.is_err());

    cell.at(grant.window.expires.0 + 1_000_000);
    for retried in [earlier, ack] {
        assert!(writer.forks().update_cursor_pin("cursor".into(), retried).await.is_err());
    }
    let epoch = writer.authority().unwrap();
    writer.writes().append_control(epoch, Record::Beacon).await.unwrap();
    writer.writes().append_control(epoch, Record::Beacon).await.unwrap();
    assert_eq!(writer.raise_floor(fourth.0).await.unwrap().raised_to, fourth.0);
}

#[tokio::test]
async fn a_raise_is_clamped_by_a_fork_childs_birth_cut() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut parent).await;
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    cell.at(5_000_000);
    parent.apply_transaction(&put(5, 5, "after the fork")).await.unwrap();
    parent.flush_writer().flush().await.unwrap();

    cell.child(DATABASE, at, root).await;
    let linked = parent.raise_floor(parent.head().cut().basis.position()).await.unwrap();
    assert_eq!(linked.clamp, Some(FloorClamp { holder: FloorHolder::ForkBirth, at }), "a linked child's birth clamps it");
    assert!(linked.floor.position <= at, "the parent keeps every cut the child was born from");
    let born_over = receipts.iter().rev().find(|receipt| receipt.basis.position() <= at).unwrap();
    rtdb_fold_persisted::read::read(&parent.head(), None, cut(born_over)).unwrap();
}

#[tokio::test]
async fn collection_reaps_the_roots_below_a_raised_floor() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for key in 1..=5 {
        publish_root(&mut writer, key).await;
    }
    let before = root_objects(&cell, DATABASE).await;
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    assert_eq!(root_objects(&cell, DATABASE).await, before, "under the default window every root is restorable");

    let raised = writer.raise_floor(writer.head().cut().basis.position()).await.unwrap();
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();

    let after = root_objects(&cell, DATABASE).await;
    assert!(after.len() < before.len(), "the roots below the raised floor are collected");
    assert!(after.iter().filter(|(_, through, _)| *through < raised.floor.position).count() <= 1,
        "at most the newest root at or below the floor stays");
}

#[tokio::test]
async fn a_takeover_resumes_a_floor_raise_interrupted_before_collection() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let target = &receipts[2];
    let position = target.basis.position();
    let authority = writer.authority().unwrap();
    let section = rtdb_history::Entry::single(&rtdb_fold_persisted::sections::HistoryFloorRaised {
        position: rtdb_value::coord::Version(position),
        time: target.system_time.0,
    }).unwrap();
    writer.writes().append_sections(authority, section).await.unwrap();
    let log = cell.logs.observer(DATABASE);
    assert!(RestorableFloor::from_head(&log.head().await.unwrap()).unwrap().position < position);
    let before = root_objects(&cell, DATABASE).await.len();
    drop(writer);

    let mut successor = cell.writer(DATABASE, 2).await;
    let boundary = successor.db_log.seat().unwrap().segment().genesis.predecessor_end().0;
    successor.flush_writer().flush().await.unwrap();
    let floor = RestorableFloor::from_head(&log.head().await.unwrap()).unwrap();
    assert_eq!(floor.position, position);
    assert!(refused_below_the_floor(&successor, &receipts[1]));
    assert!(successor.state().newest_root().unwrap().root_publish.writer_history_floor >= position);
    let all = root_objects(&cell, DATABASE).await;
    let retained = all.into_iter().filter(|(_, through, _)| *through != boundary).count();
    assert!(retained < before, "the resumed raise collects root objects below the floor, beside the claim's boundary root");
}

#[tokio::test]
async fn parking_preserves_the_due_for_an_unpruned_raise() {
    use rtdb_dues::Disposition;
    use rtdb_attachment::due::DueKey;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    writer.raise_floor(receipts[2].basis.position()).await.unwrap();

    let (_, due) = writer.erasure().due_report(false, Disposition::Parked).await.unwrap();
    assert!(due.by_key().contains_key(&DueKey::Collect));
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let cold = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let log = cell.logs.observer(DATABASE);
    let collector = rtdb_erasure::ByReachability::without_retirement();
    assert_eq!(collector.history_writer_needed(&cell.passes, &log, &cold, &rtdb_log::unread::NoneDestroyed).await.unwrap(), rtdb_erasure::HistoryWriter::Prune);
}

#[tokio::test]
async fn a_retired_park_without_a_journal_tile_still_needs_the_history_writer() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    writer.raise_floor(receipts[2].basis.position()).await.unwrap();
    drop(writer);
    let mut successor = cell.writer(DATABASE, 2).await;
    cell.logs.compact_all(DATABASE, &mut successor).await.unwrap();
    let active = successor.db_log.seat().unwrap().segment();
    let parked = successor.seat_lifecycle().park_cold().await.unwrap();
    let cold = successor.seat_lifecycle().seal_parked(parked).await.unwrap();
    let log = cell.logs.observer(DATABASE);
    let checkpoint = cold.value.checkpoint().unwrap();
    // A direct admitted Logkeeper drop supplies no RTDB journal entry.
    let roots = cell.storage.parent_roots();
    let root = rtdb_log::ProvenRoot::of_checkpoint(roots.as_ref(), checkpoint).await.unwrap();
    let named = log.name_checkpoint(checkpoint, &root).await.unwrap();
    log.drop_segment_fixture(&active, &named).await.unwrap();
    log.release_fixture(&active).await.unwrap();
    assert!(matches!(log.probe_parked_retirement(checkpoint, Some(&root)).await.unwrap(),
        Some(rtdb_log::SegmentRetirementProbe::Tombstoned { opened: None })));
    let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref());
    let rows = records.segment_retirements(DATABASE).await.unwrap();
    assert!(!rtdb_reclaim_ledger::collection::journal_tiles_predecessor_prefix(
        &rows, uuid::Uuid::from_u128(active.id.0), active.genesis.base.0, checkpoint.through.0,
    ));
    let collector = rtdb_erasure::ByReachability::without_retirement();
    assert_eq!(collector.history_writer_needed(&cell.passes, &log, &cold, &rtdb_log::unread::NoneDestroyed).await.unwrap(), rtdb_erasure::HistoryWriter::Prune);
}

/// Unrun. A due wakes the writer over a parked segment that lost every keeper only once the loss of their stores is recorded.
/// Before that no writer could drop the segment, so the collection stays owed and wakes nobody.
#[tokio::test]
async fn a_parked_segment_without_keepers_needs_the_history_writer_once_their_stores_are_stated_lost() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    writer.raise_floor(receipts[2].basis.position()).await.unwrap();
    drop(writer);
    let mut successor = cell.writer(DATABASE, 2).await;
    cell.logs.compact_all(DATABASE, &mut successor).await.unwrap();
    let parked = successor.seat_lifecycle().park_cold().await.unwrap();
    let cold = successor.seat_lifecycle().seal_parked(parked).await.unwrap();
    drop(successor);
    let log = cell.logs.observer(DATABASE);
    let lost = cold.value.checkpoint().unwrap().genesis().id();
    cell.logs.keepers().replace_keepers(cell.logs.keepers().interval().1);

    let collector = rtdb_erasure::ByReachability::without_retirement();
    let silent = collector.history_writer_needed(&cell.passes, &log, &cold, &rtdb_log::unread::NoneDestroyed).await.unwrap();
    assert_eq!(silent, rtdb_erasure::HistoryWriter::NotNeeded, "a silent keeper can come back");
    let stated = collector.history_writer_needed(&cell.passes, &log, &cold, &super::seated::EveryStoreDestroyed).await.unwrap();
    assert_eq!(stated, rtdb_erasure::HistoryWriter::Prune);
    assert!(!log.segment_key_state(&log.db, lost).await.is_tombstoned(), "the question drops nothing");
}

#[tokio::test]
async fn retained_floor_certifies_only_after_pruning_root_release_and_key_leases() {
    use rtdb_log::restorable_floor::RetainedHistory;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let raised = writer.raise_floor(receipts[2].basis.position()).await.unwrap();
    let log = cell.logs.observer(DATABASE);
    let read = || async {
        RetainedHistory::from_head(&log.observe_head().await.unwrap().head).unwrap()
    };
    assert_eq!(read().await.in_force, raised.floor);
    assert_eq!(read().await.collected_before, 0);

    drop(writer);
    let mut successor = cell.writer(DATABASE, 2).await;
    cell.logs.compact_all(DATABASE, &mut successor).await.unwrap();
    let active = successor.db_log.seat().unwrap().segment();
    let parked = successor.seat_lifecycle().park_cold().await.unwrap();
    let cold = successor.seat_lifecycle().seal_parked(parked).await.unwrap();
    successor.write_view().drop_parked_history(&log, &active, cold.value.checkpoint().unwrap()).await.unwrap();
    drop(successor);
    assert_eq!(read().await.collected_before, 0);

    cell.at(200_000_000_000);
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&log).await.unwrap();
    assert_eq!(read().await.collected_before, 0);
    let roots = root_objects(&cell, DATABASE).await;
    assert!(roots.iter().all(|(_, through, _)| *through >= raised.floor.position));

    cell.at(200_060_000_000);
    assert_eq!(Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&log).await.unwrap().pending, 0);
    assert_eq!(read().await.collected_before, raised.floor.position);
}

/// The archive holds the version of row 1 that the later floor retired, and no pruning rewrite replaces an archived
/// run. So the same passes that certify that floor without the archive certify nothing beside it. A floor that retired
/// nothing of the archive is certified beside it.
#[tokio::test]
async fn an_archived_run_holds_back_the_certificate_of_a_floor_only_if_it_starts_below_it() {
    use rtdb_log::restorable_floor::RetainedHistory;

    const DAY: i64 = 86_400_000_000;
    for (archived, retires) in [(false, true), (true, true), (true, false)] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.set_history_window(Duration::from_secs(90 * 86_400)).await.unwrap();
        cell.at(10 * DAY);
        let first = writer.apply_transaction(&put(1, 1, "v1")).await.unwrap();
        cell.at(11 * DAY);
        writer.apply_transaction(&put(2, 1, "v2")).await.unwrap();
        writer.flush_writer().flush().await.unwrap().unwrap();
        cell.at(40 * DAY);
        let fresh = writer.apply_transaction(&put(3, 2, "fresh")).await.unwrap();
        cell.at(40 * DAY + 120_000_000);
        writer.flush_writer().flush().await.unwrap().unwrap();
        if archived {
            crate::pipeline::flush::publication_tests::archive_aged_runs(&cell, &mut writer).await;
        }
        assert_eq!(writer.head().cold_archive(&table()).is_some(), archived);

        let floor = if retires { &fresh } else { &first };
        let raised = writer.raise_floor(floor.basis.position()).await.unwrap();
        assert_eq!(raised.floor.position, floor.basis.position());
        drop(writer);
        let log = cell.logs.observer(DATABASE);
        let mut successor = cell.writer(DATABASE, 2).await;
        cell.logs.compact_all(DATABASE, &mut successor).await.unwrap();
        assert_eq!(successor.head().cold_archive(&table()).is_some(), archived);
        let active = successor.db_log.seat().unwrap().segment();
        let parked = successor.seat_lifecycle().park_cold().await.unwrap();
        let cold = successor.seat_lifecycle().seal_parked(parked).await.unwrap();
        successor.write_view().drop_parked_history(&log, &active, cold.value.checkpoint().unwrap()).await.unwrap();
        drop(successor);

        let mut pending = 0;
        for later in [200_000_000_000, 200_060_000_000] {
            cell.at(40 * DAY + later);
            pending = Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(&cell.key_retirement).collect_db(&log).await.unwrap().pending;
        }
        let history = RetainedHistory::from_head(&log.observe_head().await.unwrap().head).unwrap();
        assert_eq!(history.in_force, raised.floor);
        if archived && retires {
            assert_eq!(history.collected_before, 0, "the archive still holds the retired version");
            assert_ne!(pending, 0, "the raise stays owed");
        } else {
            assert_eq!(history.collected_before, raised.floor.position);
            assert_eq!(pending, 0);
        }
    }
}

/// Unrun. The offload is built at a root of the wider history, and the raise is recorded before the writer decides on it.
/// The archive would keep the version that the raise retired, so the writer refuses the offload and keeps its hot runs.
#[tokio::test]
async fn an_offload_that_a_raise_of_the_floor_overtook_is_refused() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind};

    const DAY: i64 = 86_400_000_000;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_secs(90 * 86_400)).await.unwrap();
    for (key, day, text) in [(1, 10, "v1"), (2, 11, "v2")] {
        cell.at(day * DAY);
        writer.apply_transaction(&put(key, 1, text)).await.unwrap();
    }
    writer.flush_writer().flush().await.unwrap().unwrap();
    cell.at(40 * DAY);
    let fresh = writer.apply_transaction(&put(3, 2, "fresh")).await.unwrap();
    cell.at(40 * DAY + 120_000_000);
    writer.flush_writer().flush().await.unwrap().unwrap();
    for _ in 0..4 { cell.logs.compact_all(DATABASE, &mut writer).await.unwrap(); }
    let request = cell.jobs.cold_offload_requests(DATABASE, writer.flush_read().job_root().unwrap()).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::ColdOffload { table: offered } if *offered == table())).unwrap();
    let reply = cell.jobs.build_reply(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap();

    let section = rtdb_history::Entry::single(&rtdb_fold_persisted::sections::HistoryFloorRaised {
        position: fresh.basis.version(), time: fresh.system_time.0,
    }).unwrap();
    let authority = writer.authority().unwrap();
    writer.writes().append_sections(authority, section).await.unwrap();
    let refused = writer.flush_writer().accept_job(&request, reply).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::ROOT_OVERTAKEN);
    assert!(refused.to_string().contains("history floor was raised"), "the root itself did not move: {refused}");
    assert!(writer.head().cold_archive(&table()).is_none());
}

fn two_places() -> Vec<rtdb_format::log_record::scope::PlaceRange> {
    vec![rtdb_format::log_record::scope::PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }]
}

#[tokio::test]
async fn a_raise_advances_the_restorable_floor_once() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let mut floors = writer.watch_restorable_floor();
    floors.borrow_and_update();

    let raised = writer.raise_floor(receipts[2].basis.position()).await.unwrap();

    assert!(floors.has_changed().unwrap(), "the raise advances the floor");
    assert_eq!(*floors.borrow_and_update(), raised.floor.position);
    writer.raise_floor(receipts[2].basis.position()).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    assert!(!floors.has_changed().unwrap(), "a repeat raise advances nothing more");
}

/// Unrun. The first commit after a quiet time, or one whose time leaps ahead under wrong clocks, retires nothing that stood
/// while the window was open. The state before it goes once a whole window has run past that commit.
#[tokio::test]
async fn the_state_before_a_leap_is_kept_until_a_window_has_passed_the_leap() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    const SECOND: i64 = 1_000_000;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_secs(60)).await.unwrap();
    let write = async |writer: &mut WriterCore, key: u8, second: i64| {
        cell.at(second * SECOND);
        let receipt = writer.apply_transaction(&put(key, 1, "a state")).await.unwrap();
        writer.flush_writer().flush().await.unwrap();
        receipt
    };
    let first = write(&mut writer, 1, 1).await;
    let before = write(&mut writer, 2, 2).await;
    let leap = write(&mut writer, 3, 100_000).await;
    let after = write(&mut writer, 4, 100_001).await;

    assert_eq!(writer.history_floor().unwrap(), before.system_time, "it stood until the leap");
    assert!(writer.flush_read().compaction_horizon().unwrap() <= before.system_time, "a merge follows the same floor");
    assert_eq!(cell.reader(DATABASE).await.history_floor().unwrap(), before.system_time, "and so does a follower");
    assert!(refused_below_the_floor(&writer, &first), "it was replaced before the window opened");
    assert!(!refused_below_the_floor(&writer, &before));
    let between = Timestamp(50_000 * SECOND);
    writer.forks().fork_root(CHILD, ForkFrom::AsOf(between)).await.expect("the database is still cut before the leap");

    write(&mut writer, 5, 100_070).await;
    assert_eq!(writer.history_floor().unwrap(), after.system_time, "this one stood as the window opened");
    assert!(refused_below_the_floor(&writer, &before) && refused_below_the_floor(&writer, &leap));
}

/// The window ends an answer at the first collection after the head stopped reading its cut, and never before that.
#[tokio::test]
async fn the_history_window_ends_a_held_answer_once_the_head_refuses_its_cut() {
    use rtdb_index::read_token::AnswerHandle;
    use rtdb_reclaim_ledger::held_answers::HeldAnswers;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let names = cell.passes.object_names(DATABASE).await.unwrap();
    let held = HeldAnswers::new(cell.store.ephemeral_custody(), DATABASE, names.clone());
    let mut handles = Vec::new();
    for receipt in &receipts {
        let body = b"an answer of this cut".to_vec();
        let handle = AnswerHandle::from_body(receipt.basis.position(), &body);
        let mut batch = held.reserve(held.admit().await.unwrap(), [handle].into()).await.unwrap();
        held.hold(&mut batch, handle, body).await.unwrap();
        held.confirm(&batch).await.unwrap();
        handles.push(handle);
    }
    writer.flush_read().collect().await.unwrap();
    for handle in &handles { assert!(held.get(*handle).await.is_ok(), "the default window still reads every cut"); }

    // The floor in force passes the older cuts before a root moves the head's read floor.
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    writer.flush_read().collect().await.unwrap();
    let in_force = RestorableFloor::from_head(&cell.logs.observer(DATABASE).head().await.unwrap()).unwrap().position;
    assert!(in_force > receipts[0].basis.position());
    assert!(!refused_below_the_floor(&writer, &receipts[0]));
    assert!(held.get(handles[0]).await.is_ok(), "the judge still admits this cut, so its answer stays");

    cell.at(5_000_000);
    let last = writer.apply_transaction(&put(5, 5, "past the window")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    writer.flush_read().collect().await.unwrap();
    assert!(!refused_below_the_floor(&writer, &last));
    let home = rtdb_reclaim_ledger::held_answers::AnswerHome::new(DATABASE, names);
    for (receipt, handle) in receipts.iter().zip(&handles) {
        assert!(refused_below_the_floor(&writer, receipt), "no guard at this cut can be judged any more");
        assert!(held.get(*handle).await.is_err());
        let left = cell.store.head_fresh(&home.key(*handle).unwrap()).await;
        assert!(matches!(left, Err(rtdb_blob::error::Error::MissingObject(_))), "the collection deleted its object");
    }
}

/// Nothing moves the history floor here. An answer ends a day after the commit that replaced its cut, however old the cut
/// is, so an answer of the head stays while nobody commits.
#[tokio::test]
async fn a_held_answer_ends_a_day_after_the_commit_that_replaced_its_cut() {
    use rtdb_index::read_token::AnswerHandle;
    use rtdb_reclaim_ledger::held_answers::HeldAnswers;

    const DAY: i64 = 86_400_000_000;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let names = cell.passes.object_names(DATABASE).await.unwrap();
    let held = HeldAnswers::new(cell.store.ephemeral_custody(), DATABASE, names);
    let hold = async |position: u64| {
        let body = b"an answer of this cut".to_vec();
        let handle = AnswerHandle::from_body(position, &body);
        let mut batch = held.reserve(held.admit().await?, [handle].into()).await?;
        held.hold(&mut batch, handle, body).await?;
        held.confirm(&batch).await?;
        rtdb_value::error::Result::Ok(handle)
    };
    let (replaced, last) = (receipts[0].basis.position(), receipts[3].basis.position());
    let old = hold(replaced).await.unwrap();

    cell.at(DAY / 2);
    writer.flush_read().collect().await.unwrap();
    assert!(held.get(old).await.is_ok(), "its cut was replaced less than a day ago");

    cell.at(30 * DAY);
    let newest = hold(last).await.unwrap();
    writer.flush_read().collect().await.unwrap();
    assert_eq!(held.get(old).await.unwrap_err().answer_floor(), Some(last));
    assert_eq!(hold(replaced).await.unwrap_err().answer_floor(), Some(last), "nothing is recorded at a cut that has passed");
    assert!(held.get(newest).await.is_ok(), "nothing has replaced the head");
    assert!(!refused_below_the_floor(&writer, &receipts[0]), "the history itself stays");

    let next = writer.apply_transaction(&put(5, 5, "after a quiet month")).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    writer.flush_read().collect().await.unwrap();
    assert!(held.get(newest).await.is_ok(), "a commit gives the answers of the cut before it a whole day");

    cell.at(32 * DAY);
    writer.flush_read().collect().await.unwrap();
    assert_eq!(held.get(newest).await.unwrap_err().answer_floor(), Some(next.basis.position()));
}

/// The keepers' floor is raised and its writer stops before the answers held below it end.
#[tokio::test]
async fn a_new_writer_ends_the_held_answers_of_a_raise_its_predecessor_did_not_finish() {
    use rtdb_unit_store::ephemeral::WitnessFence;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let requested = receipts[2].basis.position();
    let key = WitnessFence::key(DATABASE).unwrap();
    let held_floor = async || {
        let bytes = cell.store.get_tagged(&key).await.unwrap().map(|(bytes, _)| bytes);
        WitnessFence::decode(&key, bytes.as_deref()).unwrap().floor
    };

    cell.faults.fail_next_write(key.as_str());
    let unfinished = writer.raise_floor(requested).await.unwrap_err();
    assert_eq!(unfinished.effect(), rtdb_value::error::OutcomeEffect::MayHaveApplied, "the raise is recorded");
    assert_eq!(cell.faults.failures(), 1);
    let in_force = RestorableFloor::from_head(&cell.logs.observer(DATABASE).head().await.unwrap()).unwrap().position;
    assert!(in_force > receipts[0].basis.position(), "the keepers' floor is already raised");
    assert_eq!(held_floor().await, 0);
    let (ended, kept) = (receipts[0].basis.position(), in_force);
    assert!(writer.answer_floor.passed(ended), "an answer that a request opened before is refused before it can be gone");
    assert!(!writer.answer_floor.passed(kept));
    // A writer that raised nothing accepts it: the stored floor has not passed the answer, and the refusal is on no record.
    assert!(!rtdb_tx::transact::AnswerFloor::default().passed(ended));
    drop(writer);

    let mut successor = cell.writer(DATABASE, 2).await;
    assert_eq!(held_floor().await, in_force, "no answer below the floor in force is served again");
    assert!(successor.answer_floor.passed(ended));
    assert_eq!(successor.raise_floor(requested).await.unwrap().floor.position, in_force);
}

#[tokio::test]
async fn a_floor_above_the_newest_registered_root_keeps_the_checkpoint_that_a_loss_would_read() {
    use rtdb_history::row_deadline::RowDeadlineRoots;
    use rtdb_row_deadline_store::RowDeadlineIndex;
    use rtdb_store::register::Db;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let rooted = receipts[3].basis.version();
    cell.at(5_000_000);
    let tail = writer.apply_transaction(&put(5, 5, "above every root")).await.unwrap();
    assert_eq!(writer.loss_start().await.unwrap(), Some(rooted), "a commit without a root moves no start");

    let log = cell.logs.observer(DATABASE);
    let objects = writer.options.row_deadline_store.clone().unwrap();
    let memory = Arc::clone(&writer.options.memory);
    let index = RowDeadlineIndex::new(&objects, &memory, log.db.cell.as_str(), Db(DATABASE));
    let (older, newer) = (receipts[0].basis.version(), tail.basis.version());
    let mut roots = RowDeadlineRoots::default();
    for at in [older, newer] {
        roots = index.record_interest_cut(roots, at).await.unwrap();
    }
    log.compare_row_deadline_roots(log.head().await.unwrap(), roots).await.unwrap();
    let floor = RestorableFloor { position: newer.0, time_micros: Some(tail.system_time.0) };
    let at = writer.state().floor_lsn(newer).unwrap();
    let raised = log.compare_hot_retention(log.observe_head().await.unwrap(), floor, at, None).await.unwrap();

    let head = writer.trim_row_deadline_history(&log, raised).await.unwrap();
    let kept = log.read_annex(&head).await.unwrap().row_deadlines;
    assert_eq!(index.interest_cut(kept, rooted).await.unwrap().unwrap().0, older);
    // Control: a trim at the floor alone leaves the successor of a loss no interest.
    let past = index.trim_interest_cuts_below(kept, newer).await.unwrap();
    assert!(index.interest_cut(past, rooted).await.unwrap().is_none());
}

/// Unrun.
#[tokio::test]
async fn no_floor_passes_the_fence_of_a_standing_suspension() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let (fence, later) = (&receipts[1], &receipts[2]);
    let through = writer.head().cut().system_time;
    let passed = writer.fork_history().project_floor(through, Duration::ZERO, None).await.unwrap();
    assert!(passed.position > fence.basis.position(), "without a suspension the window alone decides");

    let epoch = writer.authority().unwrap().epoch.0;
    writer.seat.admission.suspension = crate::WriterAdmission::Suspended {
        scope: rtdb_log::ScopeRef { database_id: rtdb_store::register::Db(DATABASE), writer_epoch: epoch },
        fence: Some(rtdb_value::coord::SuspensionFence { at: rtdb_value::coord::Lsn(fence.basis.position()), version: rtdb_value::coord::Version(fence.basis.position()), time_micros: Some(fence.system_time.0) }),
        retired_through: 0,
    };
    let held = writer.fork_history().project_floor(through, Duration::ZERO, None).await.unwrap();
    assert!(held.position <= fence.basis.position(), "the fence stays readable: {held:?}");

    let refused = writer.raise_floor(later.basis.position()).await.unwrap_err();
    assert_eq!(refused.code.name, rtdb_value::error::SUSPENDED);
    assert!(!refused_below_the_floor(&writer, fence));
    assert_eq!(writer.history_lane(through, Duration::ZERO).await.unwrap(), Some(fence.basis.version()));
}
